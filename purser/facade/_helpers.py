"""Shared value types and small helpers for the facade layer.

Wait-queue entries, batch-lease results and the per-consumer admission bucket
live here next to the wall-clock and outcome-coercion helpers every facade
module uses.  Import-spec parsing lives in :mod:`purser.facade._imports`.
"""

from __future__ import annotations

import asyncio
import logging
import time
from collections.abc import (
    Iterator,
)
from dataclasses import dataclass, field
from typing import TYPE_CHECKING, Any, Generic, TypeVar

from purser.core.resource import (
    AcquireRequest,
    Lease,
    ResourceT,
    UsageOutcome,
)
from purser.core.state import (
    ResourceState,
)
from purser.errors import (
    BadConfig,
)

if TYPE_CHECKING:
    from purser.pool.pool import ResourcePool

logger = logging.getLogger("purser")

_T = TypeVar("_T")

# Shared coordination has no push channel; general waiters poll storage on this
# interval so a release on another instance can wake them (V03).
WAITER_POLL_INTERVAL = 0.1

BACKUP_FORMAT = "purser-backup"
BACKUP_VERSION = 2

# Operational states cannot survive a restore: leases are not migrated, so
# anything that implies occupancy comes back as IDLE and reconciles normally.
_RESTORE_IDLE_STATES = frozenset(
    {
        ResourceState.NEW,
        ResourceState.VALIDATING,
        ResourceState.ACTIVE,
        ResourceState.FULL,
        ResourceState.DRAINING,
        ResourceState.LOST,
    }
)
_RESTORE_TRANSIENT_META = ("drain_reason", "drained_at", "drain_cancelled_at")


def _now() -> float:
    return time.time()


def coerce_usage_outcome(
    value: UsageOutcome | str | None,
) -> UsageOutcome | None:
    """Accept the enum or its wire value; reject everything else."""

    if value is None or isinstance(value, UsageOutcome):
        return value
    try:
        return UsageOutcome(value)
    except ValueError as exc:
        raise BadConfig(f"unknown usage outcome {value!r}") from exc


@dataclass(slots=True)
class _WaitHandle:
    seq: int
    priority: int
    future: asyncio.Future[Any]
    req: AcquireRequest
    cancelled: bool = False
    serving: bool = False
    enqueued_at: float = 0.0  # loop.time() when the waiter joined the heap

    def __lt__(self, other: _WaitHandle) -> bool:
        if self.priority != other.priority:
            return self.priority > other.priority  # higher priority first
        return self.seq < other.seq

    def age_boost(self, now: float, *, step: float, cap: int) -> int:
        """Priority points earned by waiting; bounds priority starvation."""

        if step <= 0 or cap <= 0:
            return 0
        waited = max(0.0, now - self.enqueued_at)
        return min(int(waited / step), cap)

    def cancel_pending(self) -> None:
        """Mark the waiter as gone and cancel its future so the fair queue
        sweeps it instead of handing a lease to a dead waiter."""

        if not self.future.done():
            self.future.cancel()
            self.cancelled = True


@dataclass(slots=True)
class BatchLease(Generic[ResourceT]):
    """Result of ``acquire_many``: a list of leases released together."""

    leases: list[Lease[ResourceT]] = field(default_factory=list)

    def __len__(self) -> int:
        return len(self.leases)

    def __iter__(self) -> Iterator[Lease[ResourceT]]:
        return iter(self.leases)

    async def release_all(
        self,
        pool: ResourcePool[Any],
        outcome: UsageOutcome | str = UsageOutcome.OK,
    ) -> None:
        for lease in self.leases:
            await pool.release(lease, outcome=outcome)
        self.leases.clear()


class _TokenBucket:
    """Per-consumer admission bucket that refills continuously."""

    __slots__ = ("rate", "burst", "tokens", "updated")

    def __init__(self, rate: float, burst: int) -> None:
        self.rate = rate
        self.burst = float(burst)
        self.tokens = float(burst)
        self.updated = time.monotonic()

    def _refresh(self, now: float) -> None:
        elapsed = max(0.0, now - self.updated)
        if elapsed:
            self.tokens = min(self.burst, self.tokens + elapsed * self.rate)
            self.updated = now

    def ready(self, now: float) -> bool:
        self._refresh(now)
        return self.tokens >= 1.0

    def consume(self, now: float) -> None:
        self._refresh(now)
        self.tokens = max(0.0, self.tokens - 1.0)

    def wait_time(self, now: float) -> float:
        self._refresh(now)
        if self.tokens >= 1.0:
            return 0.0
        return (1.0 - self.tokens) / self.rate


@dataclass(slots=True)
class _FairWaiter:
    """One bundle fairness admission waiter (priority heap entry payload)."""

    seq: int
    priority: int
    event: Any = field(default=None, repr=False, compare=False)
    cancelled: bool = False

