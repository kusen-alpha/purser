"""Lease renewal, release and end-of-life callbacks."""

from __future__ import annotations

import logging
from typing import TYPE_CHECKING, Any, cast

from purser.backends.base import ResourcePatch
from purser.core.meta import ResourceMeta
from purser.core.resource import (
    AcquireRequest,
    Lease,
    Resource,
    StatelessLease,
    UsageOutcome,
)
from purser.core.state import ResourceState
from purser.errors import (
    BackendUnavailable,
    BadConfig,
    LeaseConflict,
    LeaseExpired,
    LeaseLimitReached,
    LeaseLost,
    LeaseRevoked,
)
from purser.facade._helpers import _now, coerce_usage_outcome
from purser.pool.context import coordination_degraded

if TYPE_CHECKING:
    from purser.pool.leases import LeaseService

logger = logging.getLogger("purser")


class ReleaseService:
    """Returns slots, settles usage and handles expired/lost leases."""

    def __init__(self, leases: LeaseService) -> None:
        self.leases = leases
        self.ctx = leases.ctx
        self.state = leases.state
        self.usage = leases.usage
        self.validation = leases.validation
        self.consumer_holds = leases.consumer_holds

    @property
    def _stateless_leases(self) -> Any:
        return self.leases._stateless_leases

    @property
    def _degraded_tokens(self) -> Any:
        return self.leases._degraded_tokens

    async def serve_waiters(self, limit: int = 64) -> int:
        # Queued allocations bypass ResourcePool.acquire(), so enforce the
        # same DB-head/adapter admission gate before every serving batch.
        if self.ctx.ensure_acquire_allowed is not None:
            await self.ctx.ensure_acquire_allowed()
        return await self.leases.serve_waiters(limit)

    def _degraded(self, action: str, error: Exception) -> bool:
        return coordination_degraded(self.ctx, action, error)

    async def renew(self, lease: Lease, used: int | None = None) -> bool:
        if self.ctx.leases.is_revoked(lease.token):
            raise LeaseRevoked(f"lease {lease.token} was revoked")
        if used is not None:
            if used < 0:
                raise BadConfig("used must be >= 0")
            # Usage counters only grow; a stale retry must not roll them back.
            if used > lease.used:
                lease.used = used
        # At the cap the lease may still renew (the holder has done its N
        # uses); only a report past the cap, or a zero-use lease, is refused.
        if lease.use_limit is not None and (
            lease.use_limit == 0 or lease.used > lease.use_limit
        ):
            raise LeaseLimitReached(
                f"lease {lease.token} reached use_limit={lease.use_limit}"
            )
        if not lease.tracked:
            # A stateless borrow holds no coordination claim or slot and is not
            # reaped; renew only refreshes the deadline the caller observes.
            lease.expires_at = _now() + self.ctx.cfg.lease_ttl
            lease.heartbeat_at = _now()
            try:
                await self.ctx.adapter.on_renew(lease.resource, lease)
            except Exception as exc:
                self.ctx.guard_error("on_renew", exc)
            return True
        if self.ctx.cfg.max_lease_duration is not None:
            hard_cap = lease.started_at + self.ctx.cfg.max_lease_duration
            if hard_cap <= _now():
                raise LeaseLimitReached(
                    f"lease {lease.token} reached max_lease_duration="
                    f"{self.ctx.cfg.max_lease_duration}"
                )
        if lease._expired():
            raise LeaseExpired(f"lease {lease.token} expired at {lease.expires_at}")
        if await self.leases.control_enabled():
            if not await self.leases.control.renew(lease, used):
                raise LeaseLost(f"lease {lease.token} could not be renewed")
            try:
                await self.ctx.adapter.on_renew(lease.resource, lease)
            except Exception as exc:
                self.ctx.guard_error("on_renew", exc)
            return True
        expires_at = _now() + self.ctx.cfg.lease_ttl
        if self.ctx.cfg.max_lease_duration is not None:
            expires_at = min(expires_at, lease.started_at + self.ctx.cfg.max_lease_duration)
        try:
            ok = await self.ctx.coordination.renew_lease(
                self.ctx.name, lease.rid, lease.token, expires_at
            )
        except BackendUnavailable as exc:
            if not self._degraded("renew_lease", exc):
                raise
            ok = True
        if not ok:
            raise LeaseLost(
                f"lease {lease.token} is no longer registered in coordination"
            )
        lease.expires_at = expires_at
        lease.heartbeat_at = _now()
        try:
            await self.ctx.adapter.on_renew(lease.resource, lease)
        except Exception as exc:
            self.ctx.guard_error("on_renew", exc)
        return True

    async def release(
        self,
        lease: Lease,
        *,
        outcome: UsageOutcome | str | None = None,
        used: int | None = None,
        latency_ms: float | None = None,
    ) -> bool:
        if used is not None and used < 0:
            raise BadConfig("used must be >= 0")
        if latency_ms is not None and latency_ms < 0:
            raise BadConfig("latency_ms must be >= 0")
        outcome = cast(UsageOutcome, coerce_usage_outcome(outcome))
        if lease.token in self._stateless_leases:
            return await self._release_stateless(
                cast(StatelessLease, lease), outcome, used, latency_ms=latency_ms
            )
        if await self.leases.control_enabled():
            return await self._release_control(
                lease, outcome, used, latency_ms=latency_ms
            )
        before = await self.ctx.storage.get(self.ctx.name, lease.rid)
        before_state = before.state if before is not None else None
        if before is not None:
            try:
                await self.ctx.adapter.before_release(before, lease)
            except Exception as exc:
                self.ctx.guard_error("before_release", exc)
        # A waiter must not observe the gap between coordination removal and
        # the durable slot return, otherwise a lower-priority waiter can take
        # the slot while the higher-priority head is still being served.
        async with self.leases._serve_lock:
            if lease.token in self._degraded_tokens:
                self._degraded_tokens.discard(lease.token)
                removed: Lease | None = lease
            else:
                try:
                    removed = await self.ctx.coordination.unregister_lease(
                        self.ctx.name, lease.token
                    )
                except BackendUnavailable as exc:
                    if not self._degraded("unregister_lease", exc):
                        raise
                    removed = lease
            if removed is not None:
                try:
                    result = await self.ctx.storage.transition_release(
                        self.ctx.name, lease.rid, lease.slots
                    )
                except BaseException:
                    # The token is already gone from coordination.  Put it back when
                    # storage still counts our slots, otherwise the retry path would
                    # see no token and leave the slot orphaned until reconcile.
                    try:
                        await self._restore_release_claim(lease, removed)
                    except BaseException:
                        logger.exception(
                            "failed to restore lease %s after storage release error",
                            lease.token,
                        )
                    raise
                if not result.ok:
                    # Put the token back only if the resource still counts our slots.
                    # If used_slots already dropped to zero, a concurrent revoke or
                    # reconcile returned them; re-registering would leave a ghost lease
                    # in ``active()`` that the storage plane no longer backs.
                    await self._restore_release_claim(lease, removed)
                    raise LeaseConflict(
                        f"token {lease.token} could not return {lease.rid} slots"
                    )
        if removed is None:
            # A revoke, expiry, concurrent retry or coordination wipe already
            # removed our token.  Never decrement storage here: the busy slot
            # may now belong to a fresh lease from another instance, and a
            # blind decrement would steal it.  Orphaned slots are recovered by
            # _reconcile_leases() on the next start(), which is the designated
            # restart path.
            self.ctx.leases.unregister(lease.token)
            if lease.consumer:
                self.consumer_holds.get(lease.consumer, set()).discard(
                    lease.rid
                )
            self.ctx.purser.metrics.inc(f"pool.{self.ctx.name}.release_total")
            await self.serve_waiters()
            return True
        self.ctx.leases.unregister(lease.token)
        if lease.consumer:
            self.consumer_holds.get(lease.consumer, set()).discard(lease.rid)
        if before_state is not None and result.state is not None and before_state != result.state:
            await self.state.notify_state_changed(
                lease.rid, before_state, result.state, "release"
            )
        outcome = outcome or lease.outcome or UsageOutcome.OK
        lease.outcome = outcome
        self.ctx.bus.publish(
            "lease_released",
            self.ctx.name,
            rid=lease.rid,
            data={
                "outcome": outcome.value,
                "consumer": lease.consumer,
            },
            trace_id=lease.trace_id,
        )
        await self.usage.apply_outcome(
            lease.rid, outcome, used, lease, latency_ms=latency_ms
        )
        self.ctx.purser.usage.record(
            ts=_now(),
            pool=self.ctx.name,
            kind=self.ctx.cfg.kind,
            rid=lease.rid,
            consumer=lease.consumer,
            target=lease.target,
            outcome=outcome.value,
            used=used if used is not None else (lease.used or 1),
            slots=lease.slots,
        )
        await self.serve_waiters()
        self.ctx.purser.metrics.inc(f"pool.{self.ctx.name}.release_total")
        return True

    async def _release_control(
        self,
        lease: Lease,
        outcome: UsageOutcome,
        used: int | None,
        *,
        latency_ms: float | None,
    ) -> bool:
        outcome = outcome or lease.outcome or UsageOutcome.OK
        before = await self.ctx.storage.get(self.ctx.name, lease.rid)
        before_state = before.state if before is not None else None
        if before is not None:
            try:
                await self.ctx.adapter.before_release(before, lease)
            except Exception as exc:
                self.ctx.guard_error("before_release", exc)
        result = await self.leases.control.release_holding(
            lease, outcome=outcome, used=used
        )
        self.ctx.leases.unregister(lease.token)
        if lease.consumer:
            self.consumer_holds.get(lease.consumer, set()).discard(lease.rid)
        if result.get("already_terminal"):
            await self.serve_waiters()
            return True
        resource = result.get("resource")
        if (
            before_state is not None
            and isinstance(resource, Resource)
            and before_state != resource.state
        ):
            await self.state.notify_state_changed(
                lease.rid, before_state, resource.state, "release"
            )
        lease.outcome = outcome
        self.ctx.bus.publish(
            "lease_released",
            self.ctx.name,
            rid=lease.rid,
            data={"outcome": outcome.value, "consumer": lease.consumer},
            trace_id=lease.trace_id,
        )
        await self.usage.apply_outcome(
            lease.rid, outcome, used, lease, latency_ms=latency_ms
        )
        self.ctx.purser.usage.record(
            ts=_now(),
            pool=self.ctx.name,
            kind=self.ctx.cfg.kind,
            rid=lease.rid,
            consumer=lease.consumer,
            target=lease.target,
            outcome=outcome.value,
            used=used if used is not None else (lease.used or 1),
            slots=lease.slots,
        )
        await self.serve_waiters()
        self.ctx.purser.metrics.inc(f"pool.{self.ctx.name}.release_total")
        return True

    async def _release_stateless(
        self,
        lease: StatelessLease,
        outcome: UsageOutcome | None,
        used: int | None,
        *,
        latency_ms: float | None = None,
    ) -> bool:
        """Finish a stateless borrow: feedback only, no slot to return."""

        self._stateless_leases.pop(lease.token, None)
        resource = await self.ctx.storage.get(self.ctx.name, lease.rid)
        if resource is not None:
            try:
                await self.ctx.adapter.before_release(resource, lease)
            except Exception as exc:
                self.ctx.guard_error("before_release", exc)
        outcome = outcome or lease.outcome or UsageOutcome.OK
        lease.outcome = outcome
        self.ctx.bus.publish(
            "lease_released",
            self.ctx.name,
            rid=lease.rid,
            data={
                "outcome": outcome.value,
                "consumer": lease.consumer,
                "tracked": False,
            },
            trace_id=lease.trace_id,
        )
        await self.usage.apply_outcome(
            lease.rid, outcome, used, lease, latency_ms=latency_ms
        )
        self.ctx.purser.usage.record(
            ts=_now(),
            pool=self.ctx.name,
            kind=self.ctx.cfg.kind,
            rid=lease.rid,
            consumer=lease.consumer,
            target=lease.target,
            outcome=outcome.value,
            used=used if used is not None else (lease.used or 1),
            slots=lease.slots,
        )
        await self.serve_waiters()
        self.ctx.purser.metrics.inc(f"pool.{self.ctx.name}.release_total")
        return True

    async def _restore_release_claim(self, lease: Lease, removed: Lease) -> None:
        """Put a failed release's token back without resurrecting a freed slot."""

        try:
            current = await self.ctx.storage.get(self.ctx.name, lease.rid)
        except Exception:
            # Storage state is unknown: keep the coordination claim rather than
            # letting another instance treat a possibly-live slot as free.
            logger.exception(
                "could not verify %s after failed release; restoring token",
                lease.rid,
            )
            await self.ctx.coordination.register_lease(self.ctx.name, removed)
            return
        if (
            current is not None
            and current.slots.used_slots >= lease.slots
        ):
            await self.ctx.coordination.register_lease(self.ctx.name, removed)

    async def release_consumer(
        self,
        consumer: str,
        *,
        outcome: UsageOutcome | str = UsageOutcome.OK,
        operator: str = "system",
    ) -> list[Lease]:
        """Return every live lease held by ``consumer`` (logout / teardown)."""

        if not consumer:
            raise BadConfig("consumer must be non-empty")
        outcome = cast(UsageOutcome, coerce_usage_outcome(outcome)) or UsageOutcome.OK
        released: list[Lease] = []
        if await self.leases.control_enabled():
            for holding in await self.leases.control.holdings():
                if holding.get("consumer") != consumer:
                    continue
                lease = await self.leases.control.lease_for_holding(holding)
                await self.release(lease, outcome=outcome)
                released.append(lease)
        else:
            for lease in await self.ctx.coordination.active(self.ctx.name):
                if lease.consumer != consumer:
                    continue
                await self.release(lease, outcome=outcome)
                released.append(lease)
        if released:
            self.ctx.purser.audit.record(
                operator=operator,
                action="release_consumer",
                pool=self.ctx.name,
                reason=f"consumer {consumer}",
                detail={
                    "consumer": consumer,
                    "outcome": outcome.value,
                    "tokens": [lease.token for lease in released],
                },
            )
        return released

    async def on_expired(self, lease: Lease) -> None:
        """Watchdog path: a lease passed its deadline while still held."""

        if await self.leases.control_enabled():
            holding = await self.leases.control.store.get_holding(
                self.ctx.name, lease.token
            )
            if holding is not None and holding["status"] in {
                "prepared", "active", "releasing"
            }:
                current = await self.leases.control.lease_for_holding(holding)
                await self.leases.control.release_holding(
                    current, status="expired", outcome=UsageOutcome.TIMEOUT
                )
            self.ctx.leases.unregister(lease.token)
            if lease.consumer:
                self.consumer_holds.get(lease.consumer, set()).discard(lease.rid)
            self.ctx.bus.publish(
                "lease_expired",
                self.ctx.name,
                rid=lease.rid,
                data={"consumer": lease.consumer},
                trace_id=lease.trace_id,
            )
            await self.serve_waiters()
            return
        if lease.token in self._degraded_tokens:
            self._degraded_tokens.discard(lease.token)
            removed: Lease | None = lease
        else:
            removed = await self.ctx.coordination.unregister_lease(
                self.ctx.name, lease.token
            )
        self.ctx.leases.unregister(lease.token)
        if lease.consumer:
            self.consumer_holds.get(lease.consumer, set()).discard(lease.rid)
        if removed is None:
            # The token was already gone (revoked elsewhere or Redis TTL fired).
            # Its slots may now belong to a fresh holder, so never decrement
            # storage here; reconcile on the next start() cleans up orphans.
            self.ctx.bus.publish(
                "lease_lost",
                self.ctx.name,
                rid=lease.rid,
                data={"reason": "token already gone"},
                trace_id=lease.trace_id,
            )
            self.ctx.purser.metrics.inc(f"pool.{self.ctx.name}.lease_lost_total")
            await self.serve_waiters()
            return
        result = await self.ctx.storage.transition_release(
            self.ctx.name, lease.rid, lease.slots
        )
        if result.ok:
            self.ctx.bus.publish(
                "lease_expired",
                self.ctx.name,
                rid=lease.rid,
                data={"consumer": lease.consumer},
                trace_id=lease.trace_id,
            )
        else:
            self.ctx.bus.publish(
                "lease_lost",
                self.ctx.name,
                rid=lease.rid,
                data={},
                trace_id=lease.trace_id,
            )
        await self.serve_waiters()

    async def on_lost(self, lease: Lease) -> None:
        if await self.leases.control_enabled():
            holding = await self.leases.control.store.get_holding(
                self.ctx.name, lease.token
            )
            if holding is not None and holding["status"] in {
                "prepared", "active", "releasing"
            }:
                current = await self.leases.control.lease_for_holding(holding)
                await self.leases.control.release_holding(
                    current, status="revoked", outcome=UsageOutcome.PREEMPTED
                )
            self.ctx.leases.unregister(lease.token)
            if lease.consumer:
                self.consumer_holds.get(lease.consumer, set()).discard(lease.rid)
            self.ctx.bus.publish(
                "lease_lost",
                self.ctx.name,
                rid=lease.rid,
                data={"reason": "heartbeat rejected"},
                trace_id=lease.trace_id,
            )
            self.ctx.purser.metrics.inc(f"pool.{self.ctx.name}.lease_lost_total")
            await self.serve_waiters()
            return
        # The heartbeat gave up on this lease (e.g. max_lease_duration
        # exhausted or the coordination token vanished).  Stop tracking it in
        # the manager and
        # return the slots if we still own the token; a token that is already
        # gone may now belong to a fresh holder, so leave those slots to
        # _reconcile_leases() instead of stealing them.
        if lease.token in self._degraded_tokens:
            self._degraded_tokens.discard(lease.token)
            removed: Lease | None = lease
        else:
            removed = await self.ctx.coordination.unregister_lease(
                self.ctx.name, lease.token
            )
        self.ctx.leases.unregister(lease.token)
        if lease.consumer:
            self.consumer_holds.get(lease.consumer, set()).discard(lease.rid)
        if removed is not None:
            await self.ctx.storage.transition_release(
                self.ctx.name, lease.rid, lease.slots
            )
        self.ctx.bus.publish(
            "lease_lost",
            self.ctx.name,
            rid=lease.rid,
            data={"reason": "heartbeat rejected"},
            trace_id=lease.trace_id,
        )
        self.ctx.purser.metrics.inc(f"pool.{self.ctx.name}.lease_lost_total")
        try:
            resource = await self.ctx.storage.get(self.ctx.name, lease.rid)
            if resource is not None:
                await self.ctx.adapter.on_lease_lost(resource, lease)
        except Exception as exc:
            self.ctx.guard_error("on_lease_lost", exc)
        await self.serve_waiters()

    async def on_ban_verdict(self, resource: Resource, req: AcquireRequest) -> None:
        site_failures = dict(resource.site_failures)
        if req.target:
            self.state.record_site_failure(site_failures, req.target, _now())
        await self.validation.on_failure(
            resource.id,
            f"request-level BAN for {req.target or 'target'}",
            from_states={resource.state},
            site_failures=site_failures if req.target else None,
        )

    async def on_expiration(self, resource: Resource) -> None:
        """S18: absolute expiry flips the resource off."""

        policy = self.ctx.cfg.expire_policy
        target = (
            ResourceState.QUOTA_EXHAUSTED
            if policy == "quota"
            else ResourceState.SUSPENDED
        )
        expired = ResourceMeta(resource.meta)
        expired.expired_at = _now()
        patch = ResourcePatch(state=target, meta_patch=expired)
        await self.state.apply_state(resource.id, patch, expect_state=resource.state, reason="expired")
        self.ctx.bus.publish("expired", self.ctx.name, rid=resource.id)
