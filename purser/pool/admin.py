"""Administrative operations: state overrides, bans, migrations, recall."""

from __future__ import annotations

import asyncio
import json
import logging
import uuid
from collections.abc import Awaitable, Callable
from typing import TYPE_CHECKING, Any

from purser._sentinel import MISSING
from purser.backends.base import ResourcePatch
from purser.control.contracts import CONTROL_PROTOCOL_VERSION
from purser.control.intent_service import IntentService
from purser.core.health import HealthReport
from purser.core.meta import ResourceMeta
from purser.core.resource import (
    Lease,
    Quota,
    Resource,
    Slots,
    UsageOutcome,
)
from purser.core.state import (
    ADMIN_ALLOWED,
    Event,
    ResourceState,
    StateContext,
    StateMachine,
)
from purser.errors import (
    BadConfig,
    BadState,
    LeaseConflict,
    VersionConflict,
)
from purser.facade._helpers import _now
from purser.facade._imports import _optional_int, _schedule_window
from purser.pool.context import PoolContext, require_resource
from purser.pool.state_ops import StateOps

if TYPE_CHECKING:
    from purser.pool.pool import ResourcePool

logger = logging.getLogger("purser")


class AdminService:
    def __init__(
        self,
        ctx: PoolContext,
        state: StateOps,
        *,
        consumer_holds: dict[str, set[str]],
        validate: Callable[..., Awaitable[Any]],
        validation_fail: Callable[..., Awaitable[None]],
        serve_waiters: Callable[[], Awaitable[Any]],
        spawn: Callable[[Awaitable[Any]], Any],
    ) -> None:
        self.ctx = ctx
        self.state = state
        self._consumer_holds = consumer_holds
        self._validate = validate
        self._validation_fail = validation_fail
        self._serve_waiters = serve_waiters
        self._spawn = spawn

    async def start_ban(
        self,
        rid: str,
        *,
        reason: str,
        operator: str = "system",
    ) -> str | None:
        pool_state = await self.ctx.storage.control_pool_state(self.ctx.name)
        if int(pool_state.get("protocol_version") or 1) < CONTROL_PROTOCOL_VERSION:
            await self.ban(rid, reason=reason, operator=operator)
            return None
        await require_resource(self.ctx, rid)
        request_json = json.dumps(
            {"action": "ban", "rid": rid, "reason": reason, "operator": operator},
            sort_keys=True,
            separators=(",", ":"),
        )
        now = _now()
        intent = await self.ctx.storage.control_store.ensure_intent(
            self.ctx.name,
            "maintenance",
            f"ban:{rid}:{uuid.uuid4().hex}",
            IntentService._hash(request_json),
            request_json,
            str(self.ctx.purser.instance_id),
            now,
            now + 300.0,
        )
        self._spawn(
            self._run_ban_intent(
                str(intent["id"]),
                rid,
                reason=reason,
                operator=operator,
                owner_generation=int(intent["owner_generation"]),
            )
        )
        return str(intent["id"])

    async def _run_ban_intent(
        self,
        intent_id: str,
        rid: str,
        *,
        reason: str,
        operator: str,
        owner_generation: int,
    ) -> None:
        store = self.ctx.storage.control_store
        owner_id = str(self.ctx.purser.instance_id)
        try:
            await store.set_intent_status(
                intent_id,
                "dispatched",
                owner_id,
                owner_generation,
                now=_now(),
            )
            await self.ban(rid, reason=reason, operator=operator)
            await store.set_intent_status(
                intent_id,
                "succeeded",
                owner_id,
                owner_generation,
                finished=True,
                now=_now(),
            )
        except BaseException as exc:
            if isinstance(exc, asyncio.CancelledError):
                raise
            await store.set_intent_status(
                intent_id,
                "failed",
                owner_id,
                owner_generation,
                error=str(exc),
                finished=True,
                now=_now(),
            )
            logger.exception("background ban failed for %s", rid)

    async def ban(
        self, rid: str, *, reason: str, operator: str = "system"
    ) -> None:
        resource = await require_resource(self.ctx, rid)
        if resource.state in (ResourceState.BANNED, ResourceState.ARCHIVED):
            raise BadState(f"resource {rid} is already {resource.state.value}")
        pool_state = await self.ctx.storage.control_pool_state(self.ctx.name)
        if int(pool_state.get("protocol_version") or 1) >= CONTROL_PROTOCOL_VERSION:
            banned = ResourceMeta(resource.meta)
            banned.banned_at = _now()
            banned.banned_reason = reason
            patch = ResourcePatch(
                state=ResourceState.BANNED,
                meta_patch=banned,
            )
            if not await self.state.apply_state(
                rid, patch, expect_state=resource.state, reason="ban"
            ):
                raise VersionConflict(f"resource {rid} changed before ban")
            control = IntentService(self.ctx)
            for holding in await control.holdings(rid):
                await self._force_revoke_control(
                    rid,
                    operator=operator,
                    reason=reason,
                    token=str(holding["token"]),
                )
            self.ctx.audit.record(
                operator=operator, action="ban", pool=self.ctx.name, rid=rid, reason=reason
            )
            self.ctx.bus.publish(
                "banned", self.ctx.name, rid=rid, data={"reason": reason}
            )
            return
        # Flip the state first: once BANNED, the allocator skips the resource so
        # no new acquire can slip in while the leases below are revoked.  The
        # revoke loop returns slots without leaving BANNED, so in-flight
        # releases and this loop cannot strand the state machine.
        banned = ResourceMeta(resource.meta)
        banned.banned_at = _now()
        banned.banned_reason = reason
        patch = ResourcePatch(
            state=ResourceState.BANNED,
            meta_patch=banned,
        )
        if not await self.state.apply_state(
            rid, patch, expect_state=resource.state, reason="ban"
        ):
            raise VersionConflict(f"resource {rid} changed before ban")
        while True:
            leases = await self.ctx.coordination.leases_for(self.ctx.name, rid)
            if not leases:
                resource = await require_resource(self.ctx, rid)
                if resource.slots.used_slots > 0:
                    await self.ctx.storage.reset_usage(self.ctx.name, rid)
                break
            lease = leases[0]
            removed = await self.ctx.coordination.unregister_lease(
                self.ctx.name, lease.token
            )
            if removed is None:
                # A concurrent release already claimed this slot.
                continue
            self.ctx.leases.unregister(lease.token)
            if lease.consumer:
                self._consumer_holds.get(lease.consumer, set()).discard(rid)
            await self.ctx.storage.transition_release(self.ctx.name, rid, lease.slots)
        self.ctx.audit.record(
            operator=operator, action="ban", pool=self.ctx.name, rid=rid, reason=reason
        )
        self.ctx.bus.publish(
            "banned", self.ctx.name, rid=rid, data={"reason": reason}
        )

    async def unban(
        self,
        rid: str,
        *,
        operator: str = "system",
        reason: str = "manual unban",
        revalidate: bool = True,
        auto: bool = False,
    ) -> None:
        resource = await require_resource(self.ctx, rid)
        if resource.state is not ResourceState.BANNED:
            raise BadState(f"resource {rid} is not banned")
        meta = ResourceMeta(resource.meta)
        meta["unbanned_at"] = _now()
        meta["unban_reason"] = reason
        # A manual unban is an operator decision: reset the backoff counter so
        # the next ban starts from the base TTL again.
        meta.unban_attempts = meta.unban_attempts + 1 if auto else 0
        patch = ResourcePatch(
            state=ResourceState.VALIDATING,
            meta_patch=meta,
        )
        await self.state.apply_state(
            rid, patch, expect_state=ResourceState.BANNED, reason="unban"
        )
        self.ctx.audit.record(
            operator=operator, action="unban", pool=self.ctx.name, rid=rid, reason=reason
        )
        self.ctx.bus.publish(
            "unbanned", self.ctx.name, rid=rid, data={"reason": reason}
        )
        if revalidate:
            await self._validate(rid, operator=operator)

    async def suspend(
        self, rid: str, *, operator: str = "system", reason: str
    ) -> None:
        resource = await require_resource(self.ctx, rid)
        if resource.state is not ResourceState.IDLE:
            raise BadState(
                f"only IDLE resources can be suspended, got {resource.state.value}"
            )
        await self.state.cas(
            rid,
            ResourcePatch(
                state=ResourceState.SUSPENDED,
                meta_patch={
                    **resource.meta,
                    "suspended_at": _now(),
                    "suspend_reason": reason,
                },
            ),
        )
        self.ctx.audit.record(
            operator=operator,
            action="suspend",
            pool=self.ctx.name,
            rid=rid,
            reason=reason,
        )

    async def resume(
        self,
        rid: str,
        *,
        operator: str = "system",
        reason: str = "manual resume",
        revalidate: bool = False,
    ) -> None:
        resource = await require_resource(self.ctx, rid)
        if resource.state is not ResourceState.SUSPENDED:
            raise BadState(f"resource {rid} is not suspended")
        target = ResourceState.VALIDATING if revalidate else ResourceState.IDLE
        await self.state.apply_state(
            rid,
            ResourcePatch(
                state=target,
                meta_patch={
                    **resource.meta,
                    "resumed_at": _now(),
                    "resume_reason": reason,
                },
            ),
            expect_state=ResourceState.SUSPENDED,
            reason="resume",
        )
        self.ctx.audit.record(
            operator=operator, action="resume", pool=self.ctx.name, rid=rid, reason=reason
        )
        await self._serve_waiters()

    async def top_up(
        self,
        rid: str,
        *,
        operator: str = "system",
        amount: int | None = None,
        reason: str = "manual top_up",
    ) -> None:
        resource = await require_resource(self.ctx, rid)
        quota = resource.quota
        if quota is None and resource.usage_quota is None:
            raise BadState(f"resource {rid} has no quota to top up")
        if amount is not None and amount <= 0:
            raise BadConfig("amount must be > 0")
        if quota is not None:
            quota.top_up(amount)
        meta = ResourceMeta(resource.meta)
        meta.top_ups = meta.top_ups + 1
        new_used_count = resource.used_count
        if amount is not None and resource.usage_quota is not None:
            new_used_count = max(0, resource.used_count - amount)
        patch = ResourcePatch(
            state=(
                ResourceState.IDLE
                if resource.state is ResourceState.QUOTA_EXHAUSTED
                else resource.state
            ),
            quota=quota,
            used_count=new_used_count,
            meta_patch=meta,
        )
        await self.state.cas(rid, patch)
        self.ctx.audit.record(
            operator=operator, action="top_up", pool=self.ctx.name, rid=rid, reason=reason
        )
        self.ctx.bus.publish("quota_reset", self.ctx.name, rid=rid)
        await self._serve_waiters()

    async def drain(
        self, rid: str, *, operator: str = "system", reason: str
    ) -> None:
        """Retire a resource: no new leases, archived once leases return."""

        resource = await require_resource(self.ctx, rid)
        if resource.state is ResourceState.DRAINING:
            return
        await self.state.cas(
            rid,
            ResourcePatch(
                state=ResourceState.DRAINING,
                meta_patch={
                    **resource.meta,
                    "drained_at": _now(),
                    "drain_reason": reason,
                },
            ),
        )
        self.ctx.audit.record(
            operator=operator, action="drain", pool=self.ctx.name, rid=rid, reason=reason
        )

    async def cancel_drain(
        self,
        rid: str,
        *,
        operator: str = "system",
        reason: str = "cancel drain",
    ) -> None:
        """Undo a drain before the resource is archived (back online)."""

        resource = await require_resource(self.ctx, rid)
        if resource.state is not ResourceState.DRAINING:
            raise BadState(f"resource {rid} is not draining")
        target = StateMachine.trigger(
            resource.state,
            Event.UNDRAIN,
            ctx=StateContext(
                used_slots=resource.slots.used_slots,
                slots=0,
                max_slots=resource.slots.max_slots,
            ),
        )
        meta = ResourceMeta(
            {
                key: value
                for key, value in resource.meta.items()
                if key not in ("drained_at", "drain_reason")
            }
        )
        meta.drain_cancelled_at = _now()
        await self.state.apply_state(
            rid,
            ResourcePatch(state=target, meta_patch=meta),
            expect_state=ResourceState.DRAINING,
            reason="cancel_drain",
        )
        self.ctx.audit.record(
            operator=operator,
            action="cancel_drain",
            pool=self.ctx.name,
            rid=rid,
            reason=reason,
            detail={"target": target.value},
        )
        await self._serve_waiters()

    async def restore(
        self,
        rid: str,
        *,
        operator: str = "system",
        reason: str = "manual restore",
    ) -> None:
        resource = await require_resource(self.ctx, rid)
        if resource.state is not ResourceState.ARCHIVED:
            raise BadState(f"resource {rid} is not archived")
        await self.state.apply_state(
            rid,
            ResourcePatch(
                state=ResourceState.VALIDATING,
                meta_patch={
                    **resource.meta,
                    "restored_at": _now(),
                    "restore_reason": reason,
                },
            ),
            expect_state=ResourceState.ARCHIVED,
            reason="restore",
        )
        self.ctx.audit.record(
            operator=operator, action="restore", pool=self.ctx.name, rid=rid, reason=reason
        )
        await self._validate(rid, operator=operator)

    async def set_state(
        self,
        rid: str,
        *,
        target: ResourceState,
        operator: str = "system",
        reason: str,
    ) -> None:
        if target not in ADMIN_ALLOWED:
            raise BadState(f"set_state disallows {target.value}") from None
        resource = await require_resource(self.ctx, rid)
        if resource.slots.used_slots > 0:
            raise BadState(f"cannot force-set state while {rid} is busy")
        StateMachine.trigger(
            resource.state,
            Event.ADMIN_SET_STATE,
            ctx=StateContext(target_state=target),
        )
        ok = await self.state.apply_state(
            rid,
            ResourcePatch(
                state=target,
                meta_patch={
                    **resource.meta,
                    "admin_set_at": _now(),
                    "admin_reason": reason,
                    "admin_operator": operator,
                },
            ),
            expect_unused=True,
            reason="set_state",
        )
        if not ok:
            raise BadState(f"cannot force-set state while {rid} is busy or changed")
        self.ctx.audit.record(
            operator=operator,
            action="set_state",
            pool=self.ctx.name,
            rid=rid,
            reason=reason,
            detail={"target": target.value},
        )
        await self._serve_waiters()

    async def force_revoke(
        self,
        rid: str,
        *,
        operator: str = "system",
        reason: str,
        token: str | None = None,
    ) -> Lease:
        """Administrative kick: returns and releases the lease."""

        pool_state = await self.ctx.storage.control_pool_state(self.ctx.name)
        if int(pool_state.get("protocol_version") or 1) >= CONTROL_PROTOCOL_VERSION:
            return await self._force_revoke_control(
                rid, operator=operator, reason=reason, token=token
            )
        leases = await self.ctx.coordination.leases_for(self.ctx.name, rid)
        if not leases:
            raise BadState(f"no active lease on {rid}")
        selected = (
            next((item for item in leases if item.token == token), None)
            if token
            else next(iter(leases))
        )
        if selected is None:
            raise LeaseConflict(f"lease token {token} not found on {rid}")
        lease: Lease = selected
        removed = await self.ctx.coordination.unregister_lease(
            self.ctx.name, lease.token
        )
        if removed is None:
            # A concurrent release/reaper removed it first and owns the storage
            # decrement.  Revoking again would return the same slot twice.
            raise LeaseConflict(
                f"lease token {lease.token} is no longer active on {rid}"
            )
        self.ctx.leases.mark_revoked(lease.token)
        self.ctx.leases.unregister(lease.token)
        result = await self.ctx.storage.transition_release(
            self.ctx.name, rid, lease.slots
        )
        if not result.ok:
            raise LeaseConflict(f"failed to revoke {rid}:{lease.token}")
        if lease.consumer:
            self._consumer_holds.get(lease.consumer, set()).discard(rid)
            await self._kick_cooldown(rid, lease.consumer)
        try:
            resource = await self.ctx.storage.get(self.ctx.name, rid)
            if resource is not None:
                await self.ctx.adapter.on_revoke(resource, lease, reason)
        except Exception as exc:
            self.ctx.guard_error("on_revoke", exc)
        self.ctx.audit.record(
            operator=operator,
            action="force_revoke",
            pool=self.ctx.name,
            rid=rid,
            reason=reason,
            detail={"token": lease.token, "consumer": lease.consumer},
        )
        self.ctx.bus.publish(
            "lease_revoked",
            self.ctx.name,
            rid=rid,
            data={"reason": reason},
            trace_id=lease.trace_id,
        )
        self.ctx.purser.usage.record(
            ts=_now(),
            pool=self.ctx.name,
            kind=self.ctx.cfg.kind,
            rid=rid,
            consumer=lease.consumer,
            target=lease.target,
            outcome=UsageOutcome.PREEMPTED.value,
            used=0,
            slots=lease.slots,
        )
        await self._serve_waiters()
        return lease

    async def _force_revoke_control(
        self,
        rid: str,
        *,
        operator: str,
        reason: str,
        token: str | None,
    ) -> Lease:
        control = IntentService(self.ctx)
        holdings = [
            item
            for item in await control.holdings(rid)
            if item["status"] in {"prepared", "active", "releasing"}
        ]
        if not holdings:
            raise BadState(f"no active lease on {rid}")
        holding = next((item for item in holdings if item["token"] == token), None)
        if holding is None:
            if token:
                raise LeaseConflict(f"lease token {token} not found on {rid}")
            holding = holdings[0]
        lease: Lease = await control.lease_for_holding(holding)
        await control.release_holding(
            lease, status="revoked", outcome=UsageOutcome.PREEMPTED
        )
        self.ctx.leases.mark_revoked(lease.token)
        self.ctx.leases.unregister(lease.token)
        if lease.consumer:
            self._consumer_holds.get(lease.consumer, set()).discard(rid)
            await self._kick_cooldown(rid, lease.consumer)
        resource = await self.ctx.storage.get(self.ctx.name, rid)
        if resource is not None:
            try:
                await self.ctx.adapter.on_revoke(resource, lease, reason)
            except Exception as exc:
                self.ctx.guard_error("on_revoke", exc)
        self.ctx.audit.record(
            operator=operator,
            action="force_revoke",
            pool=self.ctx.name,
            rid=rid,
            reason=reason,
            detail={"token": lease.token, "consumer": lease.consumer},
        )
        self.ctx.bus.publish(
            "lease_revoked",
            self.ctx.name,
            rid=rid,
            data={"reason": reason},
            trace_id=lease.trace_id,
        )
        self.ctx.purser.usage.record(
            ts=_now(),
            pool=self.ctx.name,
            kind=self.ctx.cfg.kind,
            rid=lease.rid,
            consumer=lease.consumer,
            target=lease.target,
            outcome=UsageOutcome.PREEMPTED.value,
            used=0,
            slots=lease.slots,
        )
        await self._serve_waiters()
        return lease

    async def _kick_cooldown(self, rid: str, consumer: str) -> None:
        """The kicked consumer cools down on this resource."""

        resource = await self.ctx.storage.get(self.ctx.name, rid)
        if resource is None:
            return
        meta = dict(resource.meta)
        meta[f"cooldown:{consumer}"] = _now() + 10.0
        await self.state.apply_state(
            rid,
            ResourcePatch(meta_patch=meta),
            expect_state=resource.state,
            reason="kick_cooldown",
        )

    async def update(
        self,
        rid: str,
        *,
        payload: dict[str, Any] | None = None,
        tags: frozenset[str] | None = None,
        max_slots: int | None = None,
        usage_quota: Any = MISSING,
        quota_limit: Any = MISSING,
        expires_at: Any = MISSING,
        next_available_at: Any = MISSING,
        mutex_group: Any = MISSING,
        schedule_window: Any = MISSING,
        priority: Any = MISSING,
        preference: Any = MISSING,
        operator: str = "system",
        reason: str,
    ) -> Resource:
        """Mutate metadata/payload/slots; busy resources are rejected.

        ``usage_quota`` / ``quota_limit`` / ``expires_at`` /
        ``next_available_at`` / ``mutex_group`` / ``schedule_window`` /
        ``priority`` / ``preference`` accept ``None`` to clear the value and
        ``MISSING`` (omitted) to keep it.
        """

        resource = await require_resource(self.ctx, rid)
        if resource.slots.used_slots > 0:
            raise BadState("cannot update a resource with active leases")
        if max_slots is not None and max_slots <= 0:
            raise BadConfig("max_slots must be > 0")
        clear: set[str] = set()
        extra: dict[str, Any] = {}
        if usage_quota is not MISSING:
            if usage_quota is None:
                clear.add("usage_quota")
            else:
                extra["usage_quota"] = _optional_int(usage_quota, "usage_quota")
        if quota_limit is not MISSING:
            if quota_limit is None:
                clear.add("quota")
            else:
                limit = _optional_int(quota_limit, "quota_limit", minimum=1)
                if limit is not None:
                    extra["quota"] = Quota(limit=limit)
        if expires_at is not MISSING:
            if expires_at is None:
                clear.add("expires_at")
            else:
                if isinstance(expires_at, bool) or not isinstance(
                    expires_at, (int, float)
                ):
                    raise BadConfig("expires_at must be an epoch number or null")
                extra["expires_at"] = float(expires_at)
        if next_available_at is not MISSING:
            if next_available_at is None:
                clear.add("next_available_at")
            else:
                if isinstance(next_available_at, bool) or not isinstance(
                    next_available_at, (int, float)
                ):
                    raise BadConfig("next_available_at must be an epoch number or null")
                extra["next_available_at"] = float(next_available_at)
        if mutex_group is not MISSING:
            if mutex_group in (None, ""):
                clear.add("mutex_group")
            else:
                extra["mutex_group"] = str(mutex_group)
        if schedule_window is not MISSING:
            if schedule_window is None:
                clear.add("schedule_window")
            else:
                extra["schedule_window"] = _schedule_window(schedule_window)
        meta_patch = ResourceMeta(resource.meta)
        meta_patch.updated_by = operator
        meta_patch.update_reason = reason
        meta_clear: set[str] = set()
        if priority is not MISSING:
            if priority is None:
                meta_patch.priority = None
                meta_clear.add("priority")
            else:
                if isinstance(priority, bool) or not isinstance(priority, int):
                    raise BadConfig("priority must be an integer or null")
                meta_patch.priority = priority
        if preference is not MISSING:
            if preference is None:
                meta_patch.preference = None
                meta_clear.add("preference")
            else:
                if isinstance(preference, bool) or not isinstance(
                    preference, (int, float)
                ):
                    raise BadConfig("preference must be a number or null")
                meta_patch.preference = float(preference)
        patch = ResourcePatch(
            payload=payload,
            tags=tags if tags is not None else resource.tags,
            slots=(
                Slots(max_slots=max_slots)
                if max_slots is not None
                else resource.slots
            ),
            meta_patch=meta_patch,
            meta_clear=frozenset(meta_clear),
            clear_fields=frozenset(clear),
            **extra,
        )
        ok = await self.state.cas(rid, patch, expect_unused=True)
        if not ok:
            raise BadState("cannot update a resource with active leases")
        self.ctx.audit.record(
            operator=operator,
            action="update",
            pool=self.ctx.name,
            rid=rid,
            reason=reason,
        )
        return await require_resource(self.ctx, rid)

    async def switch(
        self,
        rid: str,
        *,
        operator: str = "system",
        reason: str = "manual switch",
    ) -> Resource | None:
        """Type-driven switch (reserved extension point).

        Calls ``ResourceAdapter.switch`` and persists whatever it returns: a
        same-id result (typically the mutated old resource) updates the row in
        place; a new-id result is imported and the old row is archived.
        ``None`` leaves the resource untouched and returns ``None``.
        """

        resource = await require_resource(self.ctx, rid)
        if resource.slots.used_slots > 0:
            raise BadState("cannot switch a resource with active leases")
        if resource.state in (
            ResourceState.ARCHIVED,
            ResourceState.DRAINING,
            ResourceState.BANNED,
            ResourceState.LOST,
        ):
            raise BadState(f"cannot switch {rid} in state {resource.state.value}")
        replacement = await self.ctx.adapter.switch(resource)
        if replacement is None:
            return None
        replacement = self.ctx.adapter.adopt(replacement)
        now = _now()
        if replacement.id == rid:
            ok = await self.state.apply_state(
                rid,
                ResourcePatch(
                    payload=dict(replacement.payload),
                    tags=replacement.tags,
                    meta_patch={
                        **resource.meta,
                        **replacement.meta,
                        "switched_at": now,
                        "updated_at": now,
                    },
                ),
                expect_state=resource.state,
                reason="switch",
            )
            if not ok:
                raise VersionConflict(f"switch lost the race on {rid}")
            new_id = rid
        else:
            replacement.version = 0
            replacement.meta = ResourceMeta(
                {
                    **replacement.meta,
                    "switched_from": rid,
                    "switched_at": now,
                    "created_at": now,
                    "updated_at": now,
                }
            )
            try:
                await self.ctx.storage.put(
                    self.ctx.name, replacement, expected_version=0
                )
            except VersionConflict:
                raise VersionConflict(
                    f"switch target {replacement.id!r} already exists"
                ) from None
            await self.state.apply_state(
                rid,
                ResourcePatch(
                    state=ResourceState.ARCHIVED,
                    meta_patch={
                        **resource.meta,
                        "switched_to": replacement.id,
                        "switched_at": now,
                    },
                ),
                expect_state=resource.state,
                reason="switch",
            )
            new_id = replacement.id
        self.ctx.audit.record(
            operator=operator,
            action="switch",
            pool=self.ctx.name,
            rid=rid,
            reason=reason,
            detail={"old_id": rid, "new_id": new_id},
        )
        self.ctx.bus.publish(
            "resource_switched",
            self.ctx.name,
            rid=new_id,
            data={"old_id": rid, "new_id": new_id, "reason": reason},
        )
        return await require_resource(self.ctx, new_id)

    async def move(
        self,
        rid: str,
        target_pool: ResourcePool[Any],
        *,
        operator: str = "system",
        reason: str,
    ) -> Resource:
        """Cross-pool migration; busy resources are rejected."""

        resource = await require_resource(self.ctx, rid)
        if resource.slots.used_slots > 0:
            raise BadState("cannot move a resource with active leases")
        if target_pool.cfg.kind != self.ctx.cfg.kind:
            raise BadState(
                f"cannot move {self.ctx.cfg.kind} resource into "
                f"{target_pool.cfg.kind} pool {target_pool.name!r}"
            )
        existing = await target_pool.storage.get(target_pool.name, rid)
        if existing is not None:
            raise BadState(f"target pool {target_pool.name} already contains {rid}")
        await target_pool.storage.put(target_pool.name, resource)
        await self.ctx.storage.delete(self.ctx.name, rid)
        self.ctx.audit.record(
            operator=operator,
            action="move",
            pool=self.ctx.name,
            rid=rid,
            reason=reason,
            detail={"target": target_pool.name},
        )
        return resource

    async def recall(
        self,
        batch_id: str,
        *,
        action: str = "requalify",
        operator: str = "system",
        reason: str,
    ) -> dict[str, Any]:
        """Requalify / isolate / retire every resource of a batch."""

        if not isinstance(batch_id, str) or not batch_id:
            raise BadConfig("batch_id must be a non-empty string")
        if action not in ("requalify", "isolate", "retire"):
            raise BadConfig(f"unknown recall action {action!r}")
        report: dict[str, Any] = {
            "action": action,
            "batch_id": batch_id,
            "processed": 0,
            "errors": [],
        }
        async for resource in self.ctx.storage.scan(self.ctx.name):
            if resource.meta.batch_id != batch_id:
                continue
            try:
                if action == "requalify":
                    await self._validate(resource.id, operator=operator)
                elif action == "isolate":
                    await self._validation_fail(
                        resource.id,
                        reason,
                        operator=operator,
                        from_states={resource.state},
                    )
                elif action == "retire":
                    await self.drain(resource.id, operator=operator, reason=reason)
                report["processed"] += 1
            except Exception as exc:
                report["errors"].append({"rid": resource.id, "error": str(exc)})
        return report


class PoolAdminView:
    """Operator namespace exposed as ``pool.admin``.

    Lifecycle, repair and maintenance actions live here so the pool's
    data-plane surface (acquire / lease / release / renew) stays small.
    """

    def __init__(self, pool: ResourcePool[Any]) -> None:
        self._pool = pool

    # -- validation --------------------------------------------------------

    async def validate(
        self,
        rid: str,
        *,
        operator: str = "system",
    ) -> HealthReport:
        """Validate one resource immediately and apply the verdict."""

        return await self._pool._validation.validate(rid, operator=operator)

    async def validate_check(self, rid: str, check: str) -> HealthReport:
        """Run one named check without changing the resource state."""

        return await self._pool._validation.validate_check(rid, check)

    async def apply_defaults(
        self,
        *,
        operator: str = "system",
        reason: str = "apply pool defaults",
    ) -> dict[str, int]:
        """Backfill pool defaults onto resources that lack them."""

        return await self._pool._catalog.apply_defaults(operator=operator, reason=reason)

    # -- lifecycle operations ----------------------------------------------

    async def ban(self, rid: str, *, reason: str, operator: str = "system") -> None:
        """Ban one resource after a hard failure or operator decision."""

        await self._pool._admin.ban(rid, reason=reason, operator=operator)

    async def unban(
        self,
        rid: str,
        *,
        operator: str = "system",
        reason: str = "manual unban",
        revalidate: bool = True,
    ) -> None:
        """Lift a ban; ``revalidate=True`` parks it in VALIDATING first."""

        await self._pool._admin.unban(
            rid, operator=operator, reason=reason, revalidate=revalidate
        )

    async def suspend(
        self, rid: str, *, operator: str = "system", reason: str
    ) -> None:
        """Temporarily remove a resource from allocation without banning it."""

        await self._pool._admin.suspend(rid, operator=operator, reason=reason)

    async def resume(
        self,
        rid: str,
        *,
        operator: str = "system",
        reason: str = "manual resume",
        revalidate: bool = False,
    ) -> None:
        """Return a suspended resource to allocation (optionally re-validating)."""

        await self._pool._admin.resume(
            rid, operator=operator, reason=reason, revalidate=revalidate
        )

    async def top_up(
        self,
        rid: str,
        *,
        operator: str = "system",
        amount: int | None = None,
        reason: str = "manual top_up",
    ) -> None:
        """Replenish a quota-exhausted resource and return it to IDLE."""

        await self._pool._admin.top_up(rid, operator=operator, amount=amount, reason=reason)

    async def drain(
        self, rid: str, *, operator: str = "system", reason: str
    ) -> None:
        """Stop new acquires; the resource archives once its leases drain."""

        await self._pool._admin.drain(rid, operator=operator, reason=reason)

    async def cancel_drain(
        self,
        rid: str,
        *,
        operator: str = "system",
        reason: str = "cancel drain",
    ) -> None:
        """Undo a drain and return the resource to allocation."""

        await self._pool._admin.cancel_drain(rid, operator=operator, reason=reason)

    async def restore(
        self,
        rid: str,
        *,
        operator: str = "system",
        reason: str = "manual restore",
    ) -> None:
        """Restore an archived resource through VALIDATING."""

        await self._pool._admin.restore(rid, operator=operator, reason=reason)

    async def set_state(
        self,
        rid: str,
        *,
        target: ResourceState,
        operator: str = "system",
        reason: str,
    ) -> None:
        """Force a state the operator chooses; only safe targets are accepted."""

        await self._pool._admin.set_state(
            rid, target=target, operator=operator, reason=reason
        )

    async def start_ban(
        self,
        rid: str,
        *,
        reason: str,
        operator: str = "system",
    ) -> str | None:
        if not await self._pool._lease.control_enabled():
            await self._pool._admin.ban(rid, reason=reason, operator=operator)
            return None
        return await self._pool._admin.start_ban(
            rid, reason=reason, operator=operator
        )

    async def force_revoke(
        self,
        rid: str,
        *,
        operator: str = "system",
        reason: str,
        token: str | None = None,
    ) -> Lease:
        """Revoke one live lease immediately and return the released snapshot."""

        return await self._pool._admin.force_revoke(
            rid, operator=operator, reason=reason, token=token
        )

    async def update(
        self,
        rid: str,
        *,
        payload: dict[str, Any] | None = None,
        tags: frozenset[str] | None = None,
        max_slots: int | None = None,
        usage_quota: Any = MISSING,
        quota_limit: Any = MISSING,
        expires_at: Any = MISSING,
        next_available_at: Any = MISSING,
        mutex_group: Any = MISSING,
        schedule_window: Any = MISSING,
        priority: Any = MISSING,
        preference: Any = MISSING,
        operator: str = "system",
        reason: str,
    ) -> Resource:
        """Patch scheduling fields; omitted fields keep their value."""

        return await self._pool._admin.update(
            rid,
            payload=payload,
            tags=tags,
            max_slots=max_slots,
            usage_quota=usage_quota,
            quota_limit=quota_limit,
            expires_at=expires_at,
            next_available_at=next_available_at,
            mutex_group=mutex_group,
            schedule_window=schedule_window,
            priority=priority,
            preference=preference,
            operator=operator,
            reason=reason,
        )

    async def switch(
        self,
        rid: str,
        *,
        operator: str = "system",
        reason: str = "manual switch",
    ) -> Resource | None:
        """Switch an ACTIVE resource to its alternate endpoint/payload."""

        return await self._pool._admin.switch(
            rid, operator=operator, reason=reason
        )

    async def move(
        self,
        rid: str,
        target_pool: ResourcePool[Any],
        *,
        operator: str = "system",
        reason: str,
    ) -> Resource:
        """Move a resource to another pool owned by the same Purser."""

        return await self._pool._admin.move(
            rid, target_pool, operator=operator, reason=reason
        )

    async def recall(
        self,
        batch_id: str,
        *,
        action: str = "requalify",
        operator: str = "system",
        reason: str,
    ) -> dict[str, Any]:
        """Re-quarantine or archive resources from one import batch."""

        return await self._pool._admin.recall(
            batch_id, action=action, operator=operator, reason=reason
        )

    # -- maintenance ---------------------------------------------------------

    async def maintain(self, name: str) -> dict[str, int]:
        """Run one named maintenance sweep now and return its counters."""

        return await self._pool._maintenance.run(name)
