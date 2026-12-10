"""Blocking HTTP facade backed by one dedicated event-loop thread."""

from __future__ import annotations

import asyncio
import concurrent.futures
import inspect
import threading
from collections.abc import AsyncGenerator, Callable, Iterator
from contextlib import contextmanager
from typing import Any, cast

from purser.http.client import (
    _MISSING,
    HttpBundleLease,
    HttpLease,
    HttpPool,
    HttpPurser,
)


class SyncHttpLease:
    def __init__(self, lease: HttpLease, owner: SyncHttpPurser) -> None:
        self._lease = lease
        self._owner = owner

    def __getattr__(self, name: str) -> Any:
        return getattr(self._lease, name)

    def expired(self, now: float | None = None) -> bool:
        return cast(bool, self._owner._sync_call(self._lease.expired, now))

    def mark_used(self, n: int = 1) -> int:
        return cast(int, self._owner._sync_call(self._lease.mark_used, n))

    def renew(self, *, used: int | None = None) -> float:
        return cast(float, self._owner._sync_call(self._lease.renew, used=used))

    def release(
        self,
        *,
        outcome: Any = None,
        used: int | None = None,
        latency_ms: float | None = None,
    ) -> bool:
        return cast(
            bool,
            self._owner._sync_call(
                self._lease.release, outcome=outcome, used=used, latency_ms=latency_ms
            ),
        )

    def ban(self, *, reason: str) -> bool:
        raise NotImplementedError(
            "HTTP leases do not support ban; call pool.admin.ban(rid, reason=...)"
        )

    def __enter__(self) -> SyncHttpLease:
        return self

    def __exit__(self, *_exc: Any) -> None:
        self.release(outcome=self.outcome)


class _SyncAsyncIterator:
    def __init__(
        self, iterator: AsyncGenerator[Any, None], owner: SyncHttpPurser
    ) -> None:
        self._iterator = iterator
        self._owner = owner

    def __iter__(self) -> _SyncAsyncIterator:
        return self

    def __next__(self) -> Any:
        try:
            return self._owner._call_sync(lambda: self._iterator.__anext__(), timeout=None)
        except StopAsyncIteration as exc:
            raise StopIteration from exc

    def close(self) -> None:
        self._owner._call_sync(lambda: self._iterator.aclose())

    def __enter__(self) -> _SyncAsyncIterator:
        return self

    def __exit__(self, *_exc: Any) -> None:
        self.close()


class _SyncBatchLease:
    def __init__(self, leases: list[SyncHttpLease]) -> None:
        self.leases = leases

    def __len__(self) -> int:
        return len(self.leases)

    def __iter__(self) -> Iterator[SyncHttpLease]:
        return iter(self.leases)

    def release_all(self, *, outcome: Any = None) -> None:
        for lease in self.leases:
            lease.release(outcome=outcome)
        self.leases.clear()

    def __enter__(self) -> _SyncBatchLease:
        return self

    def __exit__(self, *_exc: Any) -> None:
        self.release_all()


class SyncHttpPool:
    def __init__(self, pool: HttpPool, owner: SyncHttpPurser) -> None:
        self._pool = pool
        self._owner = owner
        self.name = pool.name
        self.admin = _SyncHttpAdmin(pool, owner)

    def _wrap(self, lease: HttpLease) -> SyncHttpLease:
        return SyncHttpLease(lease, self._owner)

    def __getattr__(self, name: str) -> Any:
        attr = getattr(self._pool, name)
        if not callable(attr):
            return attr
        if name == "events":
            return lambda **kwargs: _SyncEvents(self._owner, self._pool, **kwargs)

        def call(*args: Any, **kwargs: Any) -> Any:
            result = self._owner._sync_call(attr, *args, **kwargs)
            if name in {"acquire", "lease_by_token"} and result is not None:
                return self._wrap(result)
            if name == "acquire_many":
                return _SyncBatchLease([self._wrap(lease) for lease in result.leases])
            if name == "iter_resources":
                return _SyncAsyncIterator(result, self._owner)
            if name == "leases":
                return [self._wrap(lease) for lease in result]
            return result

        return call

    @contextmanager
    def lease(self, req: Any = None, **kwargs: Any) -> Iterator[SyncHttpLease]:
        context = self._owner._sync_call(lambda: self._pool.lease(req, **kwargs))
        lease = self._owner._sync_call(context.__aenter__)
        try:
            yield self._wrap(lease)
        finally:
            self._owner._sync_call(context.__aexit__, None, None, None)


class _SyncHttpAdmin:
    def __init__(self, pool: HttpPool, owner: SyncHttpPurser) -> None:
        self._pool = pool
        self._owner = owner

    def __getattr__(self, name: str) -> Any:
        return lambda *args, **kwargs: self._owner._sync_call(
            getattr(self._pool.admin, name), *args, **kwargs
        )


class _SyncEvents:
    def __init__(
        self,
        owner: SyncHttpPurser,
        pool: HttpPool | None,
        callback: Callable[[dict[str, Any]], Any] | None = None,
        *,
        after_seq: int | str = 0,
    ) -> None:
        self._owner = owner
        self._iterator = owner._async.events(
            pool, callback, after_seq=after_seq
        ).__aiter__()

    def __iter__(self) -> _SyncEvents:
        return self

    def __next__(self) -> dict[str, Any]:
        try:
            return cast(
                dict[str, Any],
                self._owner._call_sync(lambda: self._iterator.__anext__(), timeout=None),
            )
        except StopAsyncIteration as exc:
            raise StopIteration from exc

    _owner: SyncHttpPurser

    def close(self) -> None:
        self._owner._call_sync(lambda: self._iterator.aclose())


class SyncHttpPurser:
    def __init__(self, base_url: str, **kwargs: Any) -> None:
        self._loop = asyncio.new_event_loop()
        self._thread = threading.Thread(
            target=self._run, name="purser-http-sync-loop", daemon=True
        )
        self._ready = threading.Event()
        self._closed = False
        self._callback_tasks: set[asyncio.Task[None]] = set()
        self._callback_local = threading.local()
        self._callbacks = concurrent.futures.ThreadPoolExecutor(
            max_workers=4, thread_name_prefix="purser-http-sync-callback"
        )
        self._thread.start()
        if not self._ready.wait(10):
            raise TimeoutError("HTTP sync loop did not start")
        self._async = self._call_sync(lambda: HttpPurser(base_url, **kwargs))

    def _run(self) -> None:
        asyncio.set_event_loop(self._loop)
        self._ready.set()
        self._loop.run_forever()

    @property
    def started(self) -> bool:
        return not self._closed

    def _call_sync(self, fn: Callable[[], Any], timeout: float | None = 30.0) -> Any:
        async def invoke() -> Any:
            result = fn()
            return await result if inspect.isawaitable(result) else result

        future = asyncio.run_coroutine_threadsafe(invoke(), self._loop)
        try:
            return future.result(timeout)
        except concurrent.futures.TimeoutError:
            future.cancel()
            raise

    def _sync_call(self, fn: Callable[..., Any], *args: Any, **kwargs: Any) -> Any:
        return self._call_sync(lambda: fn(*args, **kwargs))

    def __getattr__(self, name: str) -> Any:
        attr = getattr(self._async, name)
        if not callable(attr):
            return attr

        def call(*args: Any, **kwargs: Any) -> Any:
            result = self._sync_call(attr, *args, **kwargs)
            if name in {"create_pool", "ensure_pool", "get_pool"} and result is not None:
                return SyncHttpPool(result, self)
            if name == "acquire_bundle":
                return _SyncHttpBundle(result, self)
            return result

        return call

    def get_pool(self, name: str, *, default: Any = _MISSING) -> Any:
        result = self._call_sync(
            lambda: self._async.get_pool(name, default=default)
        )
        return SyncHttpPool(result, self) if isinstance(result, HttpPool) else result

    def events(
        self,
        pool: str | HttpPool | None = None,
        callback: Callable[[dict[str, Any]], Any] | None = None,
        *,
        after_seq: int | str = 0,
    ) -> _SyncEvents:
        events = _SyncEvents.__new__(_SyncEvents)
        events._owner = self
        selected = pool if isinstance(pool, (str, HttpPool)) or pool is None else pool._pool
        wrapped = self._wrap_callback(callback) if callback is not None else None
        events._iterator = self._async.events(selected, wrapped, after_seq=after_seq).__aiter__()
        return events

    def _wrap_callback(
        self, callback: Callable[[dict[str, Any]], Any]
    ) -> Callable[[dict[str, Any]], Any]:
        def invoke(event: dict[str, Any]) -> Any:
            self._callback_local.active = True
            try:
                return callback(event)
            finally:
                self._callback_local.active = False

        async def dispatch(event: dict[str, Any]) -> None:
            result = await asyncio.get_running_loop().run_in_executor(
                self._callbacks, invoke, event
            )
            if inspect.isawaitable(result):
                await result

        return dispatch

    def subscribe(self, callback: Callable[[dict[str, Any]], Any], **kwargs: Any) -> None:
        self._sync_call(self._async.subscribe, self._wrap_callback(callback), **kwargs)

    def on_events(
        self, callback: Callable[[dict[str, Any]], Any], **kwargs: Any
    ) -> asyncio.Task[None]:
        async def create() -> asyncio.Task[None]:
            return cast(
                asyncio.Task[None],
                self._async.on_events(self._wrap_callback(callback), **kwargs),
            )

        return cast(asyncio.Task[None], self._call_sync(create))

    def close(self) -> None:
        if self._closed:
            return
        if getattr(self._callback_local, "active", False):
            threading.Thread(target=self.close, name="purser-http-sync-close", daemon=True).start()
            return
        self._closed = True
        self._call_sync(self._async.close)
        self._loop.call_soon_threadsafe(self._loop.stop)
        self._thread.join(5)
        self._loop.close()
        self._callbacks.shutdown(wait=True)

    def __enter__(self) -> SyncHttpPurser:
        self.start()
        return self

    def __exit__(self, *_exc: Any) -> None:
        self.close()


class _SyncHttpBundle:
    def __init__(self, bundle: HttpBundleLease, owner: SyncHttpPurser) -> None:
        self._bundle = bundle
        self._owner = owner
        self.members = {
            name: SyncHttpLease(lease, owner) for name, lease in bundle.members.items()
        }

    def member(self, name: str) -> SyncHttpLease:
        return self.members[name]

    def __getattr__(self, name: str) -> Any:
        attr = getattr(self._bundle, name)
        if not callable(attr):
            return attr
        return lambda *args, **kwargs: self._owner._sync_call(attr, *args, **kwargs)

    def __enter__(self) -> _SyncHttpBundle:
        return self

    def __exit__(self, *_exc: Any) -> None:
        self.release()
