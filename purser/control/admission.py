"""Atomic admission boundary for durable holdings."""

from __future__ import annotations

from typing import Any, cast


class AdmissionService:
    def __init__(self, store: Any) -> None:
        self.store = store

    async def acquire(self, intent_id: str, **values: Any) -> dict[str, Any]:
        return cast(
            dict[str, Any], await self.store.commit_acquire(intent_id, **values)
        )

    async def release(
        self,
        pool: str,
        token: str,
        *,
        status: str,
        outcome: str,
        used: int,
        released_at: float,
        intent_id: str,
        owner_id: str,
        owner_generation: int,
        kind: str,
        now: float,
    ) -> dict[str, Any]:
        return cast(
            dict[str, Any],
            await self.store.commit_release(
                pool,
                token,
                status=status,
                outcome=outcome,
                used=used,
                released_at=released_at,
                intent_id=intent_id,
                owner_id=owner_id,
                owner_generation=owner_generation,
                kind=kind,
                now=now,
            ),
        )
