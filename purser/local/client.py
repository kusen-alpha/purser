"""Client side of the local IPC scheduler.

Workers should create one client per process (``get_client()`` or
``init_worker(address)``).  Connection objects are never pickled or shared
between processes; only :class:`~purser.local.protocol.SchedulerAddress` is.
"""

from __future__ import annotations

import asyncio
import contextlib
import itertools
import os
import threading
import time
from collections.abc import Iterator, Mapping
from contextlib import contextmanager
from multiprocessing.connection import Client
from typing import Any, Generic, cast

from purser.adapter_spec import AdapterSpec
from purser.core.resource import (
    AcquireRequest,
    HealthStats,
    Quota,
    Resource,
    ResourceT,
    SiteFailure,
    Slots,
    UsageOutcome,
    _check_usage_step,
    _check_use_limit,
)
from purser.core.state import ResourceState
from purser.errors import BadConfig
from purser.local.errors import (
    SchedulerProtocolError,
    SchedulerTimeout,
    SchedulerUnavailable,
    remote_error,
)
from purser.local.protocol import (
    SchedulerAddress,
    recv_message,
    send_message,
)

_DEFAULT_RESPONSE_TIMEOUT = 300.0
_ACQUIRE_RESPONSE_GRACE = 10.0


def _config_payload(config: Any, overrides: Mapping[str, Any]) -> dict[str, Any]:
    """Flatten a PoolConfig/dict plus keyword overrides for the IPC hop."""

    data: dict[str, Any] = {}
    if config is not None:
        if hasattr(config, "to_dict"):
            data.update(config.to_dict())
        elif isinstance(config, Mapping):
            data.update(config)
        else:
            raise BadConfig("config must be an object or PoolConfig")
    data.update(overrides)
    return data


def _build_dataclass(cls: Any, raw: Any) -> Any:
    if not isinstance(raw, dict):
        return None
    fields = getattr(cls, "__dataclass_fields__", {})
    return cls(**{key: value for key, value in raw.items() if key in fields})


def _optional_dataclass(cls: Any, raw: Any) -> Any:
    return None if raw is None else _build_dataclass(cls, raw)


def resource_from_dict(
    data: Any,
    cls: type[Resource] | None = None,
) -> Resource | None:
    """Rebuild a resource from its IPC/REST snapshot, preserving every field."""

    if not isinstance(data, dict):
        return None
    try:
        state = ResourceState(str(data.get("state", ResourceState.NEW.value)))
    except ValueError:
        state = ResourceState.NEW
    site_failures = data.get("site_failures")
    schedule_window = data.get("schedule_window")
    kwargs: dict[str, Any] = {
        "id": str(data["id"]),
        "kind": str(data["kind"]),
        "payload": dict(data.get("payload") or {}),
        "state": state,
        "version": int(data.get("version", 0)),
        "tags": frozenset(data.get("tags") or ()),
        "slots": _build_dataclass(Slots, data.get("slots"))
        or Slots(),
        "health": _build_dataclass(HealthStats, data.get("health")) or HealthStats(),
        "site_failures": {
            str(name): _build_dataclass(SiteFailure, item)
            for name, item in (site_failures.items() if isinstance(site_failures, dict) else ())
            if item is not None
        },
        "quota": _optional_dataclass(Quota, data.get("quota")),
        "usage_quota": data.get("usage_quota"),
        "used_count": int(data.get("used_count", 0)),
        "expires_at": data.get("expires_at"),
        "next_available_at": data.get("next_available_at"),
        "mutex_group": data.get("mutex_group"),
        "schedule_window": (
            tuple(schedule_window)
            if isinstance(schedule_window, (list, tuple)) and schedule_window
            else None
        ),
        "meta": dict(data.get("meta") or {}),
    }
    if cls is None:
        return Resource(**kwargs)
    return cls(**kwargs)


class _RemoteLeaseSnapshot(Generic[ResourceT]):
    """State and reads shared by the async and blocking worker-side leases.

    The scheduler renews the lease independently; ``expires_at`` here is the
    value returned by the last acquire/renew, so ``expired()`` on the concrete
    lease is advisory unless you renew the snapshot yourself.
    """

    __slots__ = (
        "_client",
        "_token",
        "_pool",
        "_rid",
        "_consumer",
        "_slots",
        "_started_at",
        "_expires_at",
        "_heartbeat_at",
        "_priority",
        "_use_limit",
        "_used",
        "_trace_id",
        "_target",
        "_tracked",
        "_outcome",
        "_payload",
        "_resource",
        "_released",
        "_replayed",
    )

    def __init__(
        self,
        client: LocalSchedulerClient,
        data: dict[str, Any],
        resource_cls: type[Resource] | None = None,
    ) -> None:
        self._client = client
        self._token = str(data["token"])
        self._pool = str(data["pool"])
        self._rid = str(data["rid"])
        self._consumer = data.get("consumer")
        self._slots = int(data.get("slots", 1))
        self._started_at = float(data.get("started_at", time.time()))
        self._expires_at = float(data.get("expires_at", time.time()))
        self._heartbeat_at = float(data.get("heartbeat_at", self._started_at))
        self._priority = int(data.get("priority", 0))
        self._use_limit = data.get("use_limit")
        self._used = int(data.get("used", 0))
        self._trace_id = data.get("trace_id")
        self._target = data.get("target")
        self._tracked = bool(data.get("tracked", True))
        self._outcome = UsageOutcome(str(data.get("outcome", UsageOutcome.OK.value)))
        self._payload = data.get("payload")
        self._resource = cast(
            ResourceT, resource_from_dict(data.get("resource"), resource_cls)
        )
        if self._payload is None and self._resource is not None:
            # The scheduler omits the lease-level copy when it ships the
            # resource snapshot, which embeds the same payload.
            self._payload = self._resource.payload
        self._released = False
        self._replayed = bool(data.get("replayed"))

    @classmethod
    def from_dict(
        cls,
        client: LocalSchedulerClient,
        data: dict[str, Any],
        *,
        resource_cls: type[Resource] | None = None,
    ) -> _RemoteLeaseSnapshot[ResourceT]:
        """Build a worker-side lease from its IPC payload."""

        return cls(client, dict(data), resource_cls)

    # -- identity ---------------------------------------------------------
    @property
    def token(self) -> str:
        return self._token

    @property
    def pool(self) -> str:
        return self._pool

    @property
    def rid(self) -> str:
        return self._rid

    @property
    def consumer(self) -> str | None:
        return self._consumer

    @property
    def slots(self) -> int:
        return self._slots

    @property
    def started_at(self) -> float:
        return self._started_at

    @property
    def expires_at(self) -> float:
        return self._expires_at

    @property
    def heartbeat_at(self) -> float:
        return self._heartbeat_at

    @property
    def priority(self) -> int:
        return self._priority

    @property
    def use_limit(self) -> int | None:
        return self._use_limit

    @property
    def trace_id(self) -> str | None:
        return self._trace_id

    @property
    def target(self) -> str | None:
        return self._target

    @property
    def tracked(self) -> bool:
        return self._tracked

    @property
    def payload(self) -> dict[str, Any] | None:
        return self._payload

    @payload.setter
    def payload(self, value: dict[str, Any] | None) -> None:
        self._payload = value

    @property
    def resource(self) -> ResourceT:
        return self._resource

    @property
    def released(self) -> bool:
        return self._released

    @property
    def replayed(self) -> bool:
        return self._replayed

    @property
    def used(self) -> int:
        return self._used

    @used.setter
    def used(self, value: int) -> None:
        if not isinstance(value, int) or isinstance(value, bool) or value < 0:
            raise ValueError("used must be a non-negative integer")
        self._used = value

    @property
    def outcome(self) -> UsageOutcome:
        return self._outcome

    @outcome.setter
    def outcome(self, value: UsageOutcome | str) -> None:
        self._outcome = value if isinstance(value, UsageOutcome) else UsageOutcome(value)

    # -- local bookkeeping ------------------------------------------------
    def _expired(self, now: float | None = None) -> bool:
        return (now or time.time()) >= self._expires_at

    def _mark_used(self, n: int = 1) -> int:
        _check_usage_step(n)
        _check_use_limit(self._used, n, self._use_limit, self._token)
        self._used += n
        return self._used

    def __repr__(self) -> str:
        return (
            f"{type(self).__name__}(pool={self._pool!r}, rid={self._rid!r}, "
            f"token={self._token!r}, used={self._used}, outcome={self._outcome.value!r})"
        )


class RemoteLease(_RemoteLeaseSnapshot[ResourceT]):
    """Worker-side lease for async facades (``RemotePool``).

    Every lifecycle method is a coroutine: the blocking IPC round-trip runs in
    a worker thread, so the calling event loop is never stalled.  Renewing
    refreshes the local ``used`` snapshot from the scheduler's reply.
    """

    __slots__ = ()

    async def expired(self, now: float | None = None) -> bool:
        return self._expired(now)

    async def mark_used(self, n: int = 1) -> int:
        return self._mark_used(n)

    async def renew(self, *, used: int | None = None) -> float:
        expires_at = await asyncio.to_thread(
            self._client.renew,
            self._pool,
            self._token,
            used=self._used if used is None else used,
        )
        self._expires_at = float(expires_at)
        self._heartbeat_at = time.time()
        return self._expires_at

    async def release(
        self,
        *,
        outcome: UsageOutcome | None = None,
        used: int | None = None,
        latency_ms: float | None = None,
        idempotency_key: str | None = None,
    ) -> bool:
        if self._released:
            return True
        result = await asyncio.to_thread(
            self._client.release,
            self._pool,
            self._token,
            outcome=self._outcome if outcome is None else outcome,
            used=self._used if used is None else used,
            latency_ms=latency_ms,
            idempotency_key=idempotency_key,
        )
        self._released = True
        return bool(result)

    async def ban(self, *, reason: str) -> bool:
        banned = await asyncio.to_thread(
            self._client.ban,
            self._pool,
            self._token,
            self._rid,
            reason=reason,
        )
        self._released = True
        return bool(banned)

    async def __aenter__(self) -> RemoteLease[ResourceT]:
        return self

    async def __aexit__(self, *exc: Any) -> None:
        await self.release()


class SyncRemoteLease(_RemoteLeaseSnapshot[ResourceT]):
    """Blocking worker-side lease for ``SyncRemotePool`` and sync workers."""

    __slots__ = ()

    def expired(self, now: float | None = None) -> bool:
        return self._expired(now)

    def mark_used(self, n: int = 1) -> int:
        return self._mark_used(n)

    def renew(self, *, used: int | None = None) -> float:
        expires_at = self._client.renew(
            self._pool, self._token, used=self._used if used is None else used
        )
        self._expires_at = float(expires_at)
        self._heartbeat_at = time.time()
        return self._expires_at

    def release(
        self,
        *,
        outcome: UsageOutcome | None = None,
        used: int | None = None,
        latency_ms: float | None = None,
        idempotency_key: str | None = None,
    ) -> bool:
        if self._released:
            return True
        result = self._client.release(
            self._pool,
            self._token,
            outcome=self._outcome if outcome is None else outcome,
            used=self._used if used is None else used,
            latency_ms=latency_ms,
            idempotency_key=idempotency_key,
        )
        self._released = True
        return result

    def ban(self, *, reason: str) -> bool:
        banned = self._client.ban(
            self._pool, self._token, self._rid, reason=reason
        )
        self._released = True
        return bool(banned)

    def __enter__(self) -> SyncRemoteLease[ResourceT]:
        return self

    def __exit__(self, *exc: Any) -> None:
        self.release()


class LocalSchedulerClient:
    """Blocking client for one local scheduler process.

    Each calling thread gets its own connection, so a long ``acquire`` does not
    serialize other threads.  The client itself is process-local; forked
    children detect the PID change and reconnect lazily.
    """

    def __init__(
        self,
        address: SchedulerAddress,
        *,
        resource_types: dict[str, type[Resource]] | None = None,
    ) -> None:
        self.address = address
        self._local = threading.local()
        self._conns: list[Any] = []
        self._conns_lock = threading.Lock()
        self._ids = itertools.count(1)
        self._ids_lock = threading.Lock()
        self._pid = os.getpid()
        self._closed = False
        self._shutdown_sent = False
        self._resource_types = dict(resource_types or {})

    def register_resource_type(self, kind: str, cls: type[Resource]) -> None:
        """Restore ``cls`` for resources of ``kind`` acquired by this client."""

        if not kind:
            raise BadConfig("resource kind must be non-empty")
        if not isinstance(cls, type) or not issubclass(cls, Resource):
            raise BadConfig("resource type must be a Resource subclass")
        self._resource_types[str(kind)] = cls

    def resource_class(self, kind: str) -> type[Resource] | None:
        """The ``Resource`` subclass registered for ``kind``, if any."""

        return self._resource_types.get(str(kind))

    def _resource_cls_for(
        self,
        lease: dict[str, Any] | None,
        resource_cls: type[Resource] | None,
    ) -> type[Resource] | None:
        if resource_cls is not None:
            return resource_cls
        resource = (lease or {}).get("resource")
        if isinstance(resource, dict):
            return self._resource_types.get(str(resource.get("kind", "")))
        return None

    # -- transport --------------------------------------------------------
    def _ensure_pid(self) -> None:
        if os.getpid() == self._pid:
            return
        # A forked child inherited the parent's sockets.  Drop the references
        # without closing them: the parent still owns its copies.
        self._local = threading.local()
        self._conns = []
        self._pid = os.getpid()
        self._closed = False
        self._shutdown_sent = False

    def _conn(self) -> Any:
        self._ensure_pid()
        conn = getattr(self._local, "conn", None)
        if conn is not None:
            return conn
        try:
            conn = Client(
                self.address.address,
                family=self.address.family,
                authkey=self.address.authkey,
            )
        except (OSError, EOFError) as exc:
            raise SchedulerUnavailable(
                f"cannot connect to local scheduler at {self.address.address!r}"
            ) from exc
        self._local.conn = conn
        with self._conns_lock:
            self._conns.append(conn)
        return conn

    def _drop_conn(self, conn: Any) -> None:
        with contextlib.suppress(Exception):
            conn.close()
        if getattr(self._local, "conn", None) is conn:
            self._local.conn = None
        with self._conns_lock, contextlib.suppress(ValueError):
            self._conns.remove(conn)

    def _request(
        self,
        op: str,
        *,
        timeout: float | None = None,
        **payload: Any,
    ) -> dict[str, Any]:
        if self._closed:
            raise SchedulerUnavailable("local scheduler client is closed")
        conn = self._conn()
        with self._ids_lock:
            request_id = next(self._ids)
        message = {"id": request_id, "op": op, **payload}
        try:
            send_message(conn, message)
            response = recv_message(conn, timeout)
        except (SchedulerTimeout, SchedulerUnavailable, SchedulerProtocolError):
            self._drop_conn(conn)
            raise
        if response.get("id") != request_id:
            self._drop_conn(conn)
            raise SchedulerProtocolError("scheduler response id does not match request")
        if not response.get("ok"):
            error = response.get("error")
            if not isinstance(error, dict):
                raise SchedulerProtocolError("scheduler error response is malformed")
            raise remote_error(
                str(error.get("code", "purser_error")),
                str(error.get("message", "scheduler operation failed")),
                error.get("details"),
            )
        result = response.get("result")
        if not isinstance(result, dict):
            raise SchedulerProtocolError("scheduler result must be a JSON object")
        return result

    # -- data plane -------------------------------------------------------
    def acquire(
        self,
        pool: str,
        req: AcquireRequest | dict[str, Any] | None = None,
        *,
        timeout: float | None = None,
        idempotency_key: str | None = None,
        resource_cls: type[Resource] | None = None,
        lease_cls: type[_RemoteLeaseSnapshot] = SyncRemoteLease,
        **kwargs: Any,
    ) -> _RemoteLeaseSnapshot:
        request = _request_payload(req)
        request.update(kwargs)
        if timeout is not None:
            request["timeout"] = timeout
        response_timeout = None
        if request.get("timeout") is not None:
            response_timeout = float(request["timeout"]) + _ACQUIRE_RESPONSE_GRACE
        else:
            response_timeout = _DEFAULT_RESPONSE_TIMEOUT
        result = self._request(
            "acquire",
            pool=pool,
            request=request,
            idempotency_key=idempotency_key,
            timeout=response_timeout,
        )
        lease = result.get("lease")
        if not isinstance(lease, dict):
            raise SchedulerProtocolError("scheduler did not return a lease")
        return lease_cls(self, lease, self._resource_cls_for(lease, resource_cls))

    def release(
        self,
        pool: str,
        lease: _RemoteLeaseSnapshot | str,
        *,
        outcome: UsageOutcome | str | None = None,
        used: int | None = None,
        latency_ms: float | None = None,
        idempotency_key: str | None = None,
    ) -> bool:
        token = lease.token if isinstance(lease, _RemoteLeaseSnapshot) else str(lease)
        if outcome is None and isinstance(lease, _RemoteLeaseSnapshot):
            outcome = lease.outcome
        if used is None and isinstance(lease, _RemoteLeaseSnapshot):
            used = lease.used
        if outcome is not None and not isinstance(outcome, UsageOutcome):
            try:
                outcome = UsageOutcome(outcome)
            except ValueError as exc:
                raise BadConfig(f"unknown usage outcome {outcome!r}") from exc
        if latency_ms is not None and latency_ms < 0:
            raise BadConfig("latency_ms must be >= 0")
        result = self._request(
            "release",
            pool=pool,
            token=token,
            outcome=None if outcome is None else outcome.value,
            used=used,
            latency_ms=latency_ms,
            idempotency_key=idempotency_key,
            timeout=30.0,
        )
        return bool(result.get("ok", False))

    def renew(
        self,
        pool: str,
        lease: _RemoteLeaseSnapshot | str,
        *,
        used: int | None = None,
    ) -> float:
        token = lease.token if isinstance(lease, _RemoteLeaseSnapshot) else str(lease)
        if used is None and isinstance(lease, _RemoteLeaseSnapshot):
            used = lease.used
        result = self._request(
            "renew", pool=pool, token=token, used=used, timeout=30.0
        )
        return float(result["expires_at"])

    def ban(self, pool: str, token: str, rid: str, *, reason: str) -> bool:
        """Release with BANNED feedback and retire the resource in one step."""

        result = self._request(
            "ban",
            pool=pool,
            token=token,
            rid=rid,
            reason=reason,
            timeout=30.0,
        )
        return bool(result.get("banned", False))

    @contextmanager
    def lease(
        self,
        pool: str,
        req: AcquireRequest | dict[str, Any] | None = None,
        **kwargs: Any,
    ) -> Iterator[SyncRemoteLease]:
        lease = cast(SyncRemoteLease, self.acquire(pool, req, **kwargs))
        try:
            yield lease
        finally:
            lease.release()

    # -- pool / resource management --------------------------------------
    def health(self) -> dict[str, Any]:
        return self._request("health", timeout=10.0)

    def pool_names(self) -> list[str]:
        result = self._request("pool_names", timeout=10.0)
        names = result.get("pools")
        if not isinstance(names, list):
            raise SchedulerProtocolError("scheduler did not return a pool list")
        return [str(name) for name in names]

    def register_adapter(
        self, spec: AdapterSpec | Mapping[str, Any]
    ) -> dict[str, Any]:
        """Register an adapter in the scheduler process from an importable spec."""

        if isinstance(spec, AdapterSpec):
            payload = spec.to_dict()
        elif isinstance(spec, Mapping):
            payload = dict(spec)
        else:
            raise BadConfig("spec must be an AdapterSpec or mapping")
        return self._request("register_adapter", spec=payload, timeout=30.0)

    def create_pool(
        self,
        name: str,
        kind: str,
        *,
        config: Any = None,
        profile: Any = None,
        **overrides: Any,
    ) -> dict[str, Any]:
        result = self._request(
            "create_pool",
            name=name,
            kind=kind,
            config=_config_payload(config, overrides),
            profile=profile,
            timeout=30.0,
        )
        pool = result.get("pool")
        if not isinstance(pool, dict):
            raise SchedulerProtocolError("scheduler did not return pool stats")
        return pool

    def update_pool(
        self,
        name: str,
        *,
        config: Any = None,
        **overrides: Any,
    ) -> dict[str, Any]:
        result = self._request(
            "update_pool",
            name=name,
            config=_config_payload(config, overrides),
            timeout=30.0,
        )
        updated = result.get("config")
        if not isinstance(updated, dict):
            raise SchedulerProtocolError("scheduler did not return the new config")
        return updated

    def delete_pool(
        self,
        name: str,
        *,
        force: bool = False,
        operator: str = "system",
    ) -> dict[str, Any]:
        return self._request(
            "delete_pool",
            name=name,
            force=force,
            operator=operator,
            timeout=30.0,
        )

    def stats(self, pool: str) -> dict[str, Any]:
        result = self._request("stats", pool=pool, timeout=10.0)
        stats = result.get("stats")
        if not isinstance(stats, dict):
            raise SchedulerProtocolError("scheduler did not return pool stats")
        return stats

    def pool_call(
        self,
        pool: str,
        method: str,
        *args: Any,
        **kwargs: Any,
    ) -> Any:
        """Invoke a whitelisted ``SyncPool`` method in the scheduler process."""

        result = self._request(
            "pool_call",
            pool=pool,
            method=method,
            args=list(args),
            kwargs=dict(kwargs),
        )
        return result.get("value")

    def upsert(
        self,
        pool: str,
        records: Any,
        *,
        dedup_key: str = "id",
        source: str = "manual",
        operator: str = "system",
        fail_fast: bool = False,
        import_validate: str | None = None,
        batch_id: str | None = None,
    ) -> dict[str, Any]:
        payload = [_record_payload(record) for record in records]
        return self._request(
            "upsert",
            pool=pool,
            records=payload,
            dedup_key=dedup_key,
            source=source,
            operator=operator,
            fail_fast=fail_fast,
            import_validate=import_validate,
            batch_id=batch_id,
            timeout=120.0,
        )

    def generate(
        self,
        pool: str,
        specs: Any,
        *,
        source: str = "builtin",
        operator: str = "system",
    ) -> dict[str, Any]:
        payload = [_record_payload(spec) for spec in specs]
        return self._request(
            "generate",
            pool=pool,
            specs=payload,
            source=source,
            operator=operator,
            timeout=120.0,
        )

    # -- lifecycle --------------------------------------------------------
    def shutdown(self) -> None:
        if self._closed or self._shutdown_sent:
            return
        self._request("shutdown", timeout=10.0)
        self._shutdown_sent = True

    def close(self) -> None:
        if self._closed:
            return
        self._closed = True
        with self._conns_lock:
            conns, self._conns = self._conns, []
        for conn in conns:
            with contextlib.suppress(Exception):
                conn.close()
        self._local = threading.local()

    def __enter__(self) -> LocalSchedulerClient:
        return self

    def __exit__(self, *exc: Any) -> None:
        self.close()


def _request_payload(req: AcquireRequest | dict[str, Any] | None) -> dict[str, Any]:
    if req is None:
        return {}
    if isinstance(req, dict):
        return dict(req)
    if isinstance(req, AcquireRequest):
        data: dict[str, Any] = {}
        for name in AcquireRequest.__dataclass_fields__:
            value = getattr(req, name)
            if name == "tags":
                data[name] = sorted(value)
            else:
                data[name] = value
        return data
    raise TypeError("req must be AcquireRequest, dict or None")


def _record_payload(record: Any) -> dict[str, Any]:
    if isinstance(record, Resource):
        return record.to_dict()
    if isinstance(record, dict):
        return dict(record)
    raise TypeError("records must contain dict or Resource values")


# -- process-wide worker convenience -------------------------------------
_default_address: SchedulerAddress | None = None
_client: LocalSchedulerClient | None = None
_client_pid: int | None = None
_client_lock = threading.Lock()


def _coerce_address(value: Any) -> SchedulerAddress | None:
    if value is None:
        return None
    if isinstance(value, SchedulerAddress):
        return value
    if isinstance(value, Mapping):
        return SchedulerAddress.from_dict(dict(value))
    if isinstance(value, str):
        return SchedulerAddress.from_env(value)
    raise TypeError("address must be SchedulerAddress, mapping, str or None")


def resolve_address(
    address: SchedulerAddress | Mapping[str, Any] | str | None,
) -> SchedulerAddress:
    resolved = SchedulerAddress.from_env() if address is None else _coerce_address(address)
    if resolved is None:
        raise BadConfig(
            "no scheduler address; pass address or set "
            "PURSER_LOCAL_SCHEDULER"
        )
    return resolved


def set_default_address(address: SchedulerAddress) -> None:
    global _default_address
    _default_address = address


def init_worker(address: SchedulerAddress | dict[str, Any] | str | None = None) -> LocalSchedulerClient:
    """Pool/executor initializer: bind this process to one scheduler."""

    resolved = _coerce_address(address) or SchedulerAddress.from_env()
    if resolved is None:
        raise BadConfig(
            "no scheduler address; pass SchedulerAddress or set "
            "PURSER_LOCAL_SCHEDULER"
        )
    set_default_address(resolved)
    return get_client(resolved)


def get_client(
    address: SchedulerAddress | dict[str, Any] | str | None = None,
) -> LocalSchedulerClient:
    global _client, _client_pid
    resolved = _coerce_address(address) or _default_address
    if resolved is None:
        resolved = SchedulerAddress.from_env()
    if resolved is None:
        raise BadConfig(
            "no local scheduler address; call init_worker(address), "
            "set_default_address(address), or set PURSER_LOCAL_SCHEDULER"
        )
    with _client_lock:
        pid = os.getpid()
        if _client is None or _client_pid != pid or _client.address != resolved:
            _client = LocalSchedulerClient(resolved)
            _client_pid = pid
        return _client


def close_client() -> None:
    global _client, _client_pid
    with _client_lock:
        client, _client = _client, None
        _client_pid = None
    if client is not None:
        client.close()
