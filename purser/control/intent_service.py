"""Durable intent orchestration for the shared control plane."""

from __future__ import annotations

import json
import logging
import time
import uuid
from dataclasses import asdict
from typing import TYPE_CHECKING, Any, cast

from purser.control.admission import AdmissionService
from purser.control.contracts import CONTROL_PROTOCOL_VERSION
from purser.core.resource import AcquireRequest, Lease, Resource, UsageOutcome
from purser.errors import (
    BackendUnavailable,
    BadConfig,
    IntentConflict,
    LeaseConflict,
    LeaseExpired,
    LeaseLost,
    LeaseRevoked,
)

if TYPE_CHECKING:
    from purser.pool.context import PoolContext

logger = logging.getLogger("purser")


class IntentService:
    def __init__(self, ctx: PoolContext) -> None:
        self.ctx = ctx
        self.store = ctx.storage.control_store
        self.admission = AdmissionService(self.store)
        self.owner_id = str(ctx.purser.instance_id)

    async def enabled(self) -> bool:
        state = await self.ctx.storage.control_pool_state(self.ctx.name)
        if int(state.get("protocol_version") or 1) < CONTROL_PROTOCOL_VERSION:
            return False
        if self.ctx.cfg.fail_open:
            raise BadConfig("control-plane v2 does not support fail_open")
        return True

    async def operation(self, intent_id: str) -> dict[str, Any] | None:
        return cast(dict[str, Any] | None, await self.store.get_intent(intent_id))

    async def acquire(
        self,
        request: AcquireRequest,
        resource: Resource,
        *,
        intent_id: str | None = None,
    ) -> Lease | None:
        if request.idempotency_key is not None:
            idem_key = f"acquire:{request.idempotency_key}"
        else:
            idem_key = uuid.uuid4().hex
        now = time.time()
        lease_until = now + max(30.0, self.ctx.cfg.lease_ttl * 2.0)
        payload = asdict(request)
        payload["tags"] = sorted(request.tags)
        hash_payload = dict(payload)
        hash_payload.pop("trace_id", None)
        request_hash = self._hash(
            json.dumps(hash_payload, sort_keys=True, separators=(",", ":"))
        )
        if intent_id is None and request.idempotency_key is not None:
            existing = await self.store.get_intent_by_idem(
                self.ctx.name, "acquire", idem_key
            )
            if existing is not None:
                if existing["request_hash"] != request_hash:
                    raise IntentConflict(
                        f"intent {existing['id']!r} already uses a different request hash"
                    )
                intent_id = str(existing["id"])
        if intent_id is None:
            token = uuid.uuid4().hex
            payload.update({"rid": resource.id})
            payload.update(
                {
                    "token": token,
                    "idem_key": idem_key,
                    "expected_version": resource.version,
                }
            )
            request_json = json.dumps(payload, sort_keys=True, separators=(",", ":"))
            intent = await self.store.ensure_intent(
                self.ctx.name,
                "acquire",
                idem_key,
                request_hash,
                request_json,
                self.owner_id,
                now,
                lease_until,
            )
        else:
            existing = await self.store.get_intent(intent_id)
            if existing is None:
                raise IntentConflict(f"intent {intent_id} is missing")
            intent = existing
        stored = json.loads(intent["request_json"])
        token = str(stored.get("token") or uuid.uuid4().hex)
        stored_rid = str(stored.get("rid") or resource.id)
        if stored_rid != resource.id:
            resource = await self.ctx.storage.get(self.ctx.name, stored_rid)
            if resource is None:
                await self._fail(intent, "resource is missing")
                return None
        if intent["status"] == "succeeded":
            replayed_holding = await self.store.get_holding(self.ctx.name, token)
            if replayed_holding is None and intent["result_json"]:
                replayed_holding = await self.store.get_holding(
                    self.ctx.name,
                    str(json.loads(intent["result_json"])["token"]),
                )
            if (
                replayed_holding is not None
                and replayed_holding["status"] == "active"
            ):
                return await self.lease_for_holding(replayed_holding)
            return None
        intent = await self._claim(intent)
        status = intent["status"]
        if status not in {"prepared", "db_committed", "coord_confirmed", "dispatched"}:
            return None
        holding: dict[str, Any] | None = None
        if status == "prepared":
            prepared = {
                "token": token,
                "intent_id": intent["id"],
                "rid": resource.id,
                "status": "prepared",
                "fence": 0,
                "owner_generation": intent["owner_generation"],
                "expires_at": now + self.ctx.cfg.lease_ttl,
            }
            if not await self.ctx.coordination.prepare_control_lease(
                self.ctx.name, prepared
            ):
                await self._fail(intent, "redis token prepare conflict")
                raise LeaseConflict(f"token {token} is already prepared")
            result = await self.admission.acquire(
                intent["id"],
                token=token,
                rid=resource.id,
                consumer=request.consumer,
                slots=request.slots,
                started_at=now,
                expires_at=now + self.ctx.cfg.lease_ttl,
                heartbeat_at=now,
                priority=request.priority,
                use_limit=request.use_limit,
                target=request.target,
                trace_id=request.trace_id,
                affinity_key=request.affinity or request.consumer,
                consumer_limit=self.ctx.cfg.max_leases_per_consumer,
                allow_duplicate=request.allow_duplicate,
                expected_version=int(stored.get("expected_version") or resource.version),
                owner_id=self.owner_id,
                owner_generation=int(intent["owner_generation"]),
                now=now,
            )
            if not result.get("ok"):
                await self._fail(intent, str(result.get("reason") or "admission failed"))
                await self._unregister(token, 0)
                return None
            holding = cast(dict[str, Any], result["holding"])
        elif status in {"db_committed", "coord_confirmed", "dispatched"}:
            holding = await self.store.get_holding(self.ctx.name, token)
            if holding is None and intent["result_json"]:
                result_json = json.loads(intent["result_json"])
                holding = await self.store.get_holding(
                    self.ctx.name, str(result_json.get("token") or token)
                )
            if holding is None:
                await self._fail(intent, "committed acquire has no holding")
                await self._unregister(token, 0)
                return None
            token = str(holding["token"])
        if holding is None:
            await self._fail(intent, "acquire has no holding")
            return None
        lease = await self.lease_for_holding(holding, resource=resource)
        if status in {"prepared", "db_committed"}:
            confirmed = await self.ctx.coordination.confirm_control_lease(
                self.ctx.name,
                token,
                intent["id"],
                int(holding["resource_fence"]),
                int(holding["owner_generation"]),
                float(holding["expires_at"]),
            )
            if not confirmed:
                raise LeaseConflict(f"token {token} failed coordination confirmation")
            await self._status(
                intent, "coord_confirmed", result_json=self._lease_result(lease)
            )
        try:
            await self.ctx.adapter.on_acquire(lease.resource or resource, lease)
        except Exception as exc:
            self.ctx.guard_error("on_acquire", exc)
        activated = await self.store.activate_holding(
            self.ctx.name,
            token,
            intent["id"],
            int(holding["owner_generation"]),
            time.time(),
        )
        if not activated:
            raise LeaseLost(f"holding {token} changed before activation")
        await self._status(intent, "dispatched")
        await self._status(
            intent,
            "succeeded",
            result_json=self._lease_result(lease),
            finished=True,
        )
        self.ctx.leases.register(lease, self._renew_with_hook)
        self.ctx.bus.publish(
            "lease_acquired",
            self.ctx.name,
            rid=resource.id,
            data={
                "consumer": lease.consumer,
                "slots": lease.slots,
                "target": lease.target,
            },
            trace_id=lease.trace_id,
        )
        self.ctx.purser.metrics.inc(f"pool.{self.ctx.name}.lease_total")
        return lease

    async def renew(
        self,
        lease: Lease,
        used: int | None = None,
        *,
        intent_id: str | None = None,
    ) -> bool:
        now = time.time()
        holding = await self.store.get_holding(self.ctx.name, lease.token)
        if holding is None:
            raise LeaseLost(f"holding {lease.token} is missing")
        if holding["status"] == "revoked":
            raise LeaseRevoked(f"lease {lease.token} was revoked")
        if holding["status"] in {"released", "expired"}:
            raise LeaseExpired(f"lease {lease.token} is {holding['status']}")
        if holding["status"] != "active" or float(holding["expires_at"]) <= now:
            raise LeaseExpired(f"lease {lease.token} expired at {holding['expires_at']}")
        if used is not None and used < 0:
            raise BadConfig("used must be >= 0")
        new_used = max(int(holding["used"]), int(lease.used), used or 0)
        expires_at = now + self.ctx.cfg.lease_ttl
        if self.ctx.cfg.max_lease_duration is not None:
            hard_cap = float(holding["started_at"]) + self.ctx.cfg.max_lease_duration
            if hard_cap <= now:
                from purser.errors import LeaseLimitReached

                raise LeaseLimitReached(
                    f"lease {lease.token} reached max_lease_duration="
                    f"{self.ctx.cfg.max_lease_duration}"
                )
            expires_at = min(expires_at, hard_cap)
        if intent_id is None:
            request_json = json.dumps(
                {
                    "token": lease.token,
                    "expires_at": expires_at,
                    "used": new_used,
                },
                sort_keys=True,
                separators=(",", ":"),
            )
            idem_key = f"renew:{lease.token}:{new_used}:{expires_at:.6f}"
            intent = await self.store.ensure_intent(
                self.ctx.name,
                "renew",
                idem_key,
                self._hash(request_json),
                request_json,
                self.owner_id,
                now,
                now + max(30.0, self.ctx.cfg.lease_ttl * 2.0),
            )
        else:
            existing = await self.store.get_intent(intent_id)
            if existing is None or existing["operation"] != "renew":
                raise IntentConflict(f"renew intent {intent_id} is invalid")
            intent = existing
            request = json.loads(intent["request_json"])
            if request.get("token") != lease.token:
                raise IntentConflict(f"renew intent {intent_id} targets another token")
            expires_at = max(expires_at, float(request["expires_at"]))
            new_used = max(new_used, int(request["used"]))
        if intent["status"] == "succeeded":
            return True
        intent = await self._claim(intent)
        if intent["status"] not in {"prepared", "db_committed", "dispatched"}:
            return False
        if lease.use_limit is not None and (
            lease.use_limit == 0 or new_used > lease.use_limit
        ):
            from purser.errors import LeaseLimitReached

            await self._fail(
                intent,
                f"lease {lease.token} reached use_limit={lease.use_limit}",
            )
            raise LeaseLimitReached(
                f"lease {lease.token} reached use_limit={lease.use_limit}"
            )
        if intent["status"] == "prepared":
            await self._status(intent, "db_committed")
        if not await self.ctx.coordination.renew_control_lease(
            self.ctx.name,
            lease.token,
            int(holding["resource_fence"]),
            int(holding["owner_generation"]),
            expires_at,
        ):
            await self._fail(intent, "coordination renewal rejected")
            raise LeaseLost(f"lease {lease.token} is no longer registered")
        ok = await self.store.renew_holding(
            self.ctx.name,
            lease.token,
            expires_at=expires_at,
            heartbeat_at=now,
            used=new_used,
            owner_generation=int(holding["owner_generation"]),
            now=now,
        )
        if not ok:
            await self._fail(intent, "holding changed during renewal")
            raise LeaseLost(f"lease {lease.token} changed during renewal")
        await self._status(
            intent,
            "succeeded",
            result_json=self._lease_result(lease),
            finished=True,
        )
        lease.expires_at = expires_at
        lease.heartbeat_at = now
        lease.used = new_used
        return True

    async def _renew_with_hook(self, lease: Lease, used: int | None = None) -> bool:
        renewed = await self.renew(lease, used)
        if renewed:
            try:
                await self.ctx.adapter.on_renew(lease.resource, lease)
            except Exception as exc:
                self.ctx.guard_error("on_renew", exc)
        return renewed

    async def release_holding(
        self,
        lease: Lease,
        *,
        status: str = "released",
        outcome: UsageOutcome | str = UsageOutcome.OK,
        used: int | None = None,
    ) -> dict[str, Any]:
        now = time.time()
        holding = await self.store.get_holding(self.ctx.name, lease.token)
        if holding is None:
            raise LeaseConflict(f"holding {lease.token} is missing")
        if holding["status"] in {"released", "revoked", "expired"}:
            return {
                "ok": True,
                "already_terminal": True,
                "holding": holding,
                "resource": await self.ctx.storage.get(self.ctx.name, lease.rid),
                "event": None,
            }
        value = outcome.value if isinstance(outcome, UsageOutcome) else str(outcome)
        idem_key = f"{status}:{lease.token}"
        request_json = json.dumps(
            {"token": lease.token, "status": status, "outcome": value},
            sort_keys=True,
            separators=(",", ":"),
        )
        intent = await self.store.ensure_intent(
            self.ctx.name,
            "revoke" if status == "revoked" else "release" if status == "released" else "expire",
            idem_key,
            self._hash(request_json),
            request_json,
            self.owner_id,
            now,
            now + max(30.0, self.ctx.cfg.lease_ttl * 2.0),
        )
        if intent["status"] == "succeeded":
            current = await self.store.get_holding(self.ctx.name, lease.token)
            return {
                "ok": True,
                "already_terminal": True,
                "holding": current,
                "resource": await self.ctx.storage.get(self.ctx.name, lease.rid),
                "event": None,
            }
        intent = await self._claim(intent)
        result = await self.admission.release(
            self.ctx.name,
            lease.token,
            status=status,
            outcome=value,
            used=max(int(holding["used"]), int(lease.used), used or 0),
            released_at=now,
            intent_id=intent["id"],
            owner_id=self.owner_id,
            owner_generation=int(intent["owner_generation"]),
            kind=self.ctx.cfg.kind,
            now=now,
        )
        if not result.get("ok"):
            reason = str(result.get("reason") or "release failed")
            await self._fail(intent, reason)
            raise LeaseConflict(f"token {lease.token} could not be released: {reason}")
        await self._unregister(lease.token, int(holding["resource_fence"]))
        return result

    async def abandon(self, lease: Lease) -> None:
        await self.release_holding(lease, outcome=UsageOutcome.OK)
        self.ctx.leases.unregister(lease.token)

    async def lease_for_holding(
        self, holding: dict[str, Any], *, resource: Resource | None = None
    ) -> Lease:
        resource = resource or await self.ctx.storage.get(
            self.ctx.name, str(holding["rid"])
        )
        if resource is None:
            raise LeaseLost(f"resource {holding['rid']} is missing")
        lease = Lease(
            token=str(holding["token"]),
            pool=self.ctx.name,
            rid=str(holding["rid"]),
            consumer=holding.get("consumer"),
            slots=int(holding["slots"]),
            started_at=float(holding["started_at"]),
            expires_at=float(holding["expires_at"]),
            heartbeat_at=float(holding["heartbeat_at"]),
            priority=int(holding["priority"]),
            use_limit=holding.get("use_limit"),
            used=int(holding["used"]),
            trace_id=holding.get("trace_id"),
            target=holding.get("target"),
            payload=resource._payload_view(),
            resource=resource,
        )
        return lease

    async def affinity_stats(
        self, affinity_key: str, *, limit: int = 64
    ) -> dict[str, float]:
        rows = await self.store.list_affinity_stats(
            self.ctx.name, affinity_key, limit=limit
        )
        return {str(row["rid"]): float(row["score"]) for row in rows}

    async def holdings(
        self, rid: str | None = None, *, limit: int | None = 1000
    ) -> list[dict[str, Any]]:
        items: list[dict[str, Any]] = await self.store.list_holdings(
            self.ctx.name,
            statuses={"prepared", "active", "releasing"},
            limit=limit,
        )
        if rid is not None:
            return [item for item in items if item["rid"] == rid]
        return items

    async def _claim(self, intent: dict[str, Any]) -> dict[str, Any]:
        if intent["owner_id"] == self.owner_id:
            return intent
        claimed = await self.store.claim_intent(
            str(intent["id"]),
            self.owner_id,
            time.time(),
            time.time() + max(30.0, self.ctx.cfg.lease_ttl * 2.0),
        )
        if claimed is None:
            raise IntentConflict(f"intent {intent['id']} is owned by another instance")
        return cast(dict[str, Any], claimed)

    async def _status(
        self,
        intent: dict[str, Any],
        status: str,
        *,
        result_json: str | None = None,
        error: str | None = None,
        finished: bool = False,
    ) -> None:
        ok = await self.store.set_intent_status(
            str(intent["id"]),
            status,
            self.owner_id,
            int(intent["owner_generation"]),
            result_json=result_json,
            error=error,
            finished=finished,
            now=time.time(),
        )
        if not ok:
            raise IntentConflict(f"intent {intent['id']} lost ownership")
        intent["status"] = cast(Any, status)

    async def _fail(self, intent: dict[str, Any], error: str) -> None:
        try:
            await self._status(intent, "failed", error=error, finished=True)
        except IntentConflict:
            logger.exception("failed to record intent failure %s", intent["id"])

    async def _unregister(self, token: str, fence: int) -> None:
        try:
            await self.ctx.coordination.unregister_control_lease(
                self.ctx.name, token, fence
            )
        except BackendUnavailable:
            logger.warning("delayed redis cleanup for token %s", token)

    @staticmethod
    def _hash(value: str) -> str:
        import hashlib

        return hashlib.sha256(value.encode("utf-8")).hexdigest()

    @staticmethod
    def _lease_result(lease: Lease) -> str:
        return json.dumps(
            {
                "token": lease.token,
                "rid": lease.rid,
                "consumer": lease.consumer,
                "slots": lease.slots,
            },
            sort_keys=True,
            separators=(",", ":"),
        )
