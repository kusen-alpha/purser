"""Leaderless repair and recovery for durable control-plane state."""

from __future__ import annotations

import json
import logging
import time
from dataclasses import fields
from typing import TYPE_CHECKING, Any

from purser.control.intent_service import IntentService
from purser.core.resource import AcquireRequest, UsageOutcome

if TYPE_CHECKING:
    from purser.pool.context import PoolContext

logger = logging.getLogger("purser")


class Reconciler:
    def __init__(self, ctx: PoolContext, intents: IntentService) -> None:
        self.ctx = ctx
        self.intents = intents
        self.store = intents.store

    async def reconcile(self, *, grace: float = 0.0) -> int:
        repaired = 0
        now = time.time()
        holdings = await self.store.list_holdings(self.ctx.name)
        for holding in holdings:
            if holding["status"] not in {"prepared", "active", "releasing"}:
                continue
            if float(holding["expires_at"]) <= now:
                lease = await self.intents.lease_for_holding(holding)
                await self.intents.release_holding(
                    lease, status="expired", outcome=UsageOutcome.TIMEOUT
                )
                repaired += 1
                continue
            if grace and now - float(holding["heartbeat_at"]) < grace:
                continue
            projected = dict(holding)
            projected["fence"] = holding["resource_fence"]
            await self.ctx.coordination.rebuild_control_lease(
                self.ctx.name, projected
            )
        repaired += int(await self.store.repair_accounting(self.ctx.name))
        for intent in await self.store.pending_intents(self.ctx.name, limit=200):
            if float(intent["lease_until"]) > now:
                continue
            try:
                await self._resume(intent)
            except Exception:
                logger.exception("failed to recover intent %s", intent["id"])
        return repaired

    async def _resume(self, intent: dict[str, Any]) -> None:
        intent = await self.intents._claim(intent)
        operation = intent["operation"]
        request = json.loads(intent["request_json"])
        if operation == "acquire":
            names = {item.name for item in fields(AcquireRequest)}
            values = {key: value for key, value in request.items() if key in names}
            values["tags"] = frozenset(values.get("tags") or ())
            values["idempotency_key"] = None
            resource = await self.ctx.storage.get(self.ctx.name, str(request["rid"]))
            if resource is None:
                await self.intents._fail(intent, "resource is missing")
                return
            await self.intents.acquire(
                AcquireRequest(**values), resource, intent_id=str(intent["id"])
            )
            return
        if operation in {"release", "revoke", "expire"}:
            token = str(request["token"])
            holding = await self.store.get_holding(self.ctx.name, token)
            if holding is None:
                await self.intents._fail(intent, "holding is missing")
                return
            if holding["status"] in {"released", "revoked", "expired"}:
                await self.intents._status(
                    intent, "succeeded", finished=True, result_json=intent["result_json"]
                )
                return
            lease = await self.intents.lease_for_holding(holding)
            status = {
                "release": "released",
                "revoke": "revoked",
                "expire": "expired",
            }[operation]
            await self.intents.release_holding(
                lease,
                status=status,
                outcome=UsageOutcome(str(request.get("outcome") or "ok")),
            )
            return
        if operation == "renew":
            holding = await self.store.get_holding(
                self.ctx.name, str(request["token"])
            )
            if holding is None:
                await self.intents._fail(intent, "holding is missing")
                return
            lease = await self.intents.lease_for_holding(holding)
            await self.intents.renew(
                lease, int(request["used"]), intent_id=str(intent["id"])
            )
            return
        if operation == "maintenance" and request.get("action") == "ban":
            from purser.core.state import ResourceState

            pool = await self.ctx.purser.get_pool(self.ctx.name)
            resource = await self.ctx.storage.get(
                self.ctx.name, str(request["rid"])
            )
            if resource is None:
                await self.intents._fail(intent, "resource is missing")
                return
            if resource.state not in (ResourceState.BANNED, ResourceState.ARCHIVED):
                await pool._admin.ban(
                    resource.id,
                    reason=str(request.get("reason") or "recovered ban"),
                    operator=str(request.get("operator") or "system"),
                )
            else:
                for holding in await self.intents.holdings(resource.id):
                    await pool._admin.force_revoke(
                        resource.id,
                        operator=str(request.get("operator") or "system"),
                        reason=str(request.get("reason") or "recovered ban"),
                        token=str(holding["token"]),
                    )
            await self.intents._status(intent, "succeeded", finished=True)
            return
        await self.intents._fail(intent, f"unsupported recovery operation {operation}")
