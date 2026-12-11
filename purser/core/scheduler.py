"""PeriodicScheduler: eight idempotent maintenance tasks."""

from __future__ import annotations

import asyncio
import logging
from collections.abc import Awaitable, Callable
from dataclasses import dataclass
from typing import TYPE_CHECKING, Any

logger = logging.getLogger("purser.scheduler")

if TYPE_CHECKING:
    RunFn = Callable[[], Awaitable[None]]


@dataclass(slots=True)
class PeriodicTask:
    name: str
    interval: float
    run: RunFn
    enabled: bool = True
    last_run: float = 0.0


class PeriodicScheduler:
    """Runs registered async tasks on independent runners.  Tasks are
    idempotent by contract; a distributed lock can be layered on top for
    multi-instance.  Each task keeps its own cadence, so a slow task never
    delays the others."""

    def __init__(self) -> None:
        self._tasks: dict[str, PeriodicTask] = {}
        self._runners: dict[str, asyncio.Task[Any]] = {}
        self._retiring: set[asyncio.Task[Any]] = set()
        self._running = False

    def add(
        self,
        name: str,
        interval: float,
        run: RunFn,
        *,
        enabled: bool = True,
    ) -> PeriodicTask:
        task = PeriodicTask(name=name, interval=interval, run=run, enabled=enabled)
        old = self._runners.pop(name, None)
        if old is not None:
            old.cancel()
            if not old.done():
                self._retiring.add(old)
        self._tasks[name] = task
        if self._running and enabled:
            self._start_runner(task)
        return task

    def get(self, name: str) -> PeriodicTask | None:
        return self._tasks.get(name)

    def names(self) -> list[str]:
        return list(self._tasks)

    async def run_once(self, name: str) -> None:
        task = self._tasks.get(name)
        if task is None or not task.enabled:
            return
        try:
            await task.run()
            task.last_run = asyncio.get_running_loop().time()
        except asyncio.CancelledError:
            raise
        except Exception:
            logger.exception("periodic task %s failed", name)

    async def start(self) -> None:
        self._running = True
        for task in list(self._tasks.values()):
            if task.enabled and task.name not in self._runners:
                self._start_runner(task)

    async def stop(self) -> None:
        self._running = False
        runners = list(self._runners.values())
        self._runners.clear()
        retiring = list(self._retiring)
        self._retiring.clear()
        for runner in runners:
            runner.cancel()
        pending = runners + retiring
        if pending:
            await asyncio.gather(*pending, return_exceptions=True)

    def _start_runner(self, task: PeriodicTask) -> None:
        self._runners[task.name] = asyncio.create_task(self._task_loop(task))

    async def _task_loop(self, task: PeriodicTask) -> None:
        # A replaced runner is cancelled but may still be inside ``run``; wait
        # for it to finish so two incarnations never overlap.
        retiring = list(self._retiring)
        self._retiring.clear()
        if retiring:
            await asyncio.gather(*retiring, return_exceptions=True)
        while True:
            await asyncio.sleep(task.interval)
            if not task.enabled:
                continue
            try:
                await task.run()
                task.last_run = asyncio.get_running_loop().time()
            except asyncio.CancelledError:
                raise
            except Exception:
                logger.exception("periodic task %s failed", task.name)
