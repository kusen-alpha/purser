"""Fair waiter heap plus the in-flight counters that guard teardown."""

from __future__ import annotations

import asyncio
import heapq

from purser.facade._helpers import _WaitHandle


class WaitQueue:
    """Priority heap of waiters with a monotonic tie-breaker.

    ``heap`` stays a plain list so callers can keep using :mod:`heapq`
    directly during the incremental facade split.
    """

    def __init__(self) -> None:
        self.heap: list[_WaitHandle] = []
        self.seq = 0
        self.active_polls = 0
        self.active_acquires = 0
        self.idle = asyncio.Event()
        self.idle.set()
        # Set whenever a waiter joins the heap so an idle serve loop wakes up
        # instead of sleeping out its backoff interval.
        self.wake = asyncio.Event()

    def __len__(self) -> int:
        return len(self.heap)

    def next_seq(self) -> int:
        self.seq += 1
        return self.seq

    def push(self, handle: _WaitHandle) -> None:
        heapq.heappush(self.heap, handle)
        self.wake.set()

    @property
    def busy(self) -> bool:
        """True while a serve poll or a caller-side acquire phase is running."""

        return bool(self.active_polls or self.active_acquires)

    def begin_poll(self) -> None:
        self.active_polls += 1
        self.idle.clear()

    def end_poll(self) -> None:
        self.active_polls -= 1
        if not self.busy:
            self.idle.set()

    def begin_acquire(self) -> None:
        self.active_acquires += 1
        self.idle.clear()

    def end_acquire(self) -> None:
        self.active_acquires -= 1
        if not self.busy:
            self.idle.set()

    def fail_all(self, exc: BaseException) -> None:
        while self.heap:
            handle = heapq.heappop(self.heap)
            if not handle.future.done():
                handle.future.set_exception(exc)
        self.heap.clear()
