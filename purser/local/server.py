"""Scheduler process for same-host multiprocessing.

The process owns the only ``SyncPurser`` and serves workers over a
``multiprocessing.connection`` listener.  It has no HTTP dependency.
"""

from __future__ import annotations

import contextlib
import dataclasses
import logging
import os
import threading
import time
import traceback
from collections.abc import Callable, Mapping
from concurrent.futures import Future
from enum import Enum
from multiprocessing.connection import Listener
from typing import Any

from purser.adapter_spec import load_adapter
from purser.config import PoolConfig, parse_pool_config
from purser.core.resource import AcquireRequest, Resource, UsageOutcome
from purser.errors import BadConfig, BadState, LeaseLost, PurserError
from purser.local.errors import SchedulerProtocolError
from purser.local.protocol import (
    SchedulerAddress,
    cleanup_address,
    recv_message,
    send_message,
)
from purser.sync import SyncLease, SyncPool, SyncPurser

logger = logging.getLogger("purser.local")

_IDEMPOTENCY_TTL = 600.0
_RELEASE_TOMBSTONE_TTL = 600.0

_POOL_CALL_METHODS = frozenset(
    {
        "stats",
        "counts",
        "leases",
        "describe",
        "query",
        "get",
        "require",
        "count_matching",
        "batches",
        "validate_jobs",
        "validate_job",
        "cancel_validate_job",
        "validate",
        "upsert",
        "generate",
        "reconfigure",
        "ban",
        "unban",
        "suspend",
        "resume",
        "top_up",
        "drain",
        "cancel_drain",
        "restore",
        "set_state",
        "force_revoke",
        "update",
        "switch",
        "move",
        "recall",
        "release_consumer",
        "maintain",
    }
)

# Admin methods resolve against ``pool.admin`` instead of the pool itself.
_POOL_ADMIN_METHODS = frozenset(
    {
        "validate",
        "ban",
        "unban",
        "suspend",
        "resume",
        "top_up",
        "drain",
        "cancel_drain",
        "restore",
        "set_state",
        "force_revoke",
        "update",
        "switch",
        "move",
        "recall",
        "maintain",
    }
)


def _scheduler_main(
    address: SchedulerAddress,
    config: dict[str, Any],
    ready_event: Any,
    error_queue: Any,
    adapters: tuple[Any, ...] = (),
) -> None:
    """Module-level entry point (spawn-safe) for the scheduler process."""

    purser: SyncPurser | None = None
    listener: Listener | None = None
    service: _Service | None = None
    try:
        purser = SyncPurser(**config)
        for adapter in adapters:
            purser.register_adapter(adapter)
        purser.start()
        listener = Listener(
            address.address, family=address.family, authkey=address.authkey
        )
        service = _Service(purser, listener)
        thread = threading.Thread(
            target=service.accept_loop, name="purser-local-accept", daemon=True
        )
        thread.start()
        ready_event.set()
        service.wait()
        service.shutdown_ack.wait(1.0)
        service.stop()
        service.join_handlers(5.0)
        purser.close()
    except BaseException:
        error_queue.put(traceback.format_exc())
        ready_event.set()
        if service is not None:
            with contextlib.suppress(BaseException):
                service.stop()
        if listener is not None:
            with contextlib.suppress(BaseException):
                listener.close()
        if purser is not None:
            with contextlib.suppress(BaseException):
                purser.close()
    finally:
        cleanup_address(address)


class _Service:
    def __init__(self, purser: SyncPurser, listener: Listener) -> None:
        self._purser = purser
        self._listener = listener
        self._stop = threading.Event()
        self.shutdown_ack = threading.Event()
        self._lock = threading.Lock()
        self._results: dict[str, tuple[float, dict[str, Any]]] = {}
        self._inflight: dict[str, Future[dict[str, Any]]] = {}
        self._released: dict[str, tuple[float, dict[str, Any]]] = {}
        # token -> (pool, connections that know about it).  A crashed worker's
        # connection closes, so its leases are returned instead of being
        # heartbeated forever by the scheduler process.
        self._lease_owners: dict[str, tuple[str, set[Any]]] = {}
        self._conns: set[Any] = set()
        self._handlers: set[threading.Thread] = set()
        self._started_at = time.time()

    # -- lifecycle --------------------------------------------------------
    def accept_loop(self) -> None:
        while not self._stop.is_set():
            try:
                conn = self._listener.accept()
            except (OSError, EOFError):
                break
            if self._stop.is_set():
                with contextlib.suppress(Exception):
                    conn.close()
                break
            with self._lock:
                self._conns.add(conn)
            thread = threading.Thread(
                target=self._serve_connection,
                args=(conn,),
                name="purser-local-conn",
                daemon=True,
            )
            with self._lock:
                self._handlers.add(thread)
            thread.start()

    def wait(self) -> None:
        self._stop.wait()

    def stop(self) -> None:
        self._stop.set()
        with contextlib.suppress(OSError):
            self._listener.close()
        with self._lock:
            conns = list(self._conns)
        for conn in conns:
            with contextlib.suppress(Exception):
                conn.close()

    def join_handlers(self, timeout: float) -> None:
        deadline = time.monotonic() + timeout
        with self._lock:
            handlers = list(self._handlers)
        for thread in handlers:
            remaining = deadline - time.monotonic()
            if remaining <= 0:
                return
            thread.join(remaining)

    # -- connection -------------------------------------------------------
    def _serve_connection(self, conn: Any) -> None:
        try:
            while not self._stop.is_set():
                try:
                    request = recv_message(conn)
                except SchedulerProtocolError as exc:
                    with contextlib.suppress(Exception):
                        send_message(
                            conn,
                            {
                                "id": None,
                                "ok": False,
                                "error": {
                                    "code": "scheduler_protocol",
                                    "message": str(exc),
                                },
                            },
                        )
                    break
                except Exception:
                    break
                response = self._handle_request(request, conn)
                try:
                    send_message(conn, response)
                except SchedulerProtocolError as exc:
                    self._discard_response(response)
                    with contextlib.suppress(Exception):
                        send_message(
                            conn,
                            {
                                "id": response.get("id"),
                                "ok": False,
                                "error": {
                                    "code": "scheduler_protocol",
                                    "message": str(exc),
                                },
                            },
                        )
                    break
                except Exception:
                    self._discard_response(response)
                    break
                if request.get("op") == "shutdown":
                    self.shutdown_ack.set()
                    break
        finally:
            with contextlib.suppress(Exception):
                conn.close()
            self._release_conn_leases(conn)
            with self._lock:
                self._conns.discard(conn)
                self._handlers.discard(threading.current_thread())

    def _discard_response(self, response: dict[str, Any]) -> None:
        result = response.get("result")
        if not isinstance(result, dict):
            return
        lease = result.get("lease")
        if not isinstance(lease, dict):
            return
        pool_name = lease.get("pool")
        token = lease.get("token")
        if not isinstance(pool_name, str) or not isinstance(token, str):
            return
        with contextlib.suppress(Exception):
            self._release_token(pool_name, token, None, None)

    def _track_lease(self, conn: Any, pool_name: str, token: str) -> None:
        with self._lock:
            entry = self._lease_owners.get(token)
            if entry is None:
                self._lease_owners[token] = (pool_name, {conn})
            else:
                entry[1].add(conn)

    def _untrack_lease(self, token: str) -> None:
        with self._lock:
            self._lease_owners.pop(token, None)

    def _release_conn_leases(self, conn: Any) -> None:
        """Return leases no live connection can still use (worker crash/exit)."""

        pending: list[tuple[str, str]] = []
        with self._lock:
            for token, (pool_name, conns) in list(self._lease_owners.items()):
                if conn not in conns:
                    continue
                conns.discard(conn)
                if not conns:
                    self._lease_owners.pop(token, None)
                    pending.append((pool_name, token))
        for pool_name, token in pending:
            with contextlib.suppress(Exception):
                self._release_token(pool_name, token, None, None)

    # -- dispatch ---------------------------------------------------------
    def _handle_request(
        self, request: dict[str, Any], conn: Any = None
    ) -> dict[str, Any]:
        request_id = request.get("id")
        op = request.get("op")
        try:
            if not isinstance(op, str):
                raise BadConfig("request is missing a string 'op'")
            if op == "health":
                result = self._health()
            elif op == "shutdown":
                self._stop.set()
                result = {"ok": True}
            elif op == "pool_names":
                result = {"pools": self._purser.pool_names()}
            elif op == "register_adapter":
                result = self._register_adapter(request)
            elif op == "create_pool":
                result = {"pool": self._create_pool(request)}
            elif op == "update_pool":
                result = self._update_pool(request)
            elif op == "delete_pool":
                result = self._purser.delete_pool(
                    str(request["name"]),
                    force=bool(request.get("force", False)),
                    operator=str(request.get("operator", "system")),
                )
            elif op == "stats":
                result = {"stats": self._stats(str(request["pool"]))}
            elif op == "upsert":
                result = self._upsert(request)
            elif op == "generate":
                result = self._generate(request)
            elif op == "acquire":
                result = self._acquire(request, conn)
            elif op == "release":
                result = self._release(request)
            elif op == "renew":
                result = self._renew(request)
            elif op == "ban":
                result = self._ban(request)
            elif op == "pool_call":
                result = self._pool_call(request)
            else:
                raise BadConfig(f"unknown scheduler operation {op!r}")
            return {"id": request_id, "ok": True, "result": result}
        except BaseException as exc:
            if isinstance(exc, (KeyboardInterrupt, SystemExit)):
                raise
            if not isinstance(exc, PurserError):
                logger.exception("local scheduler operation %r failed", op)
            return {
                "id": request_id,
                "ok": False,
                "error": {
                    "code": _error_code(exc),
                    "message": str(exc),
                    "details": (
                        exc.details() if isinstance(exc, PurserError) else None
                    ),
                },
            }

    # -- operations -------------------------------------------------------
    def _health(self) -> dict[str, Any]:
        from purser import __version__

        return {
            "version": __version__,
            "pid": os.getpid(),
            "started_at": self._started_at,
            "uptime_s": round(time.time() - self._started_at, 1),
            "storage": self._purser.storage_kind,
            "coordination": self._purser.coordination_kind,
            "pools": self._purser.pool_names(),
        }

    def _register_adapter(self, request: dict[str, Any]) -> dict[str, Any]:
        spec = request.get("spec")
        if not isinstance(spec, dict):
            raise BadConfig("register_adapter requires an adapter spec object")
        adapter = load_adapter(spec)
        self._purser.register_adapter(adapter)
        return {"kind": str(getattr(adapter, "kind", ""))}

    def _create_pool(self, request: dict[str, Any]) -> dict[str, Any]:
        name = str(request["name"])
        kind = str(request["kind"])
        raw_config = request.get("config") or {}
        if not isinstance(raw_config, dict):
            raise BadConfig("config must be an object")
        config = dict(raw_config)
        profile = request.get("profile")
        embedded = config.pop("profile", None)
        if profile is None:
            profile = embedded
        pool = self._purser.create_pool(
            name,
            kind,
            config=_clean_pool_config(config),
            profile=profile,
        )
        return self._pool_stats(pool)

    def _update_pool(self, request: dict[str, Any]) -> dict[str, Any]:
        pool = self._purser.get_pool(str(request["name"]))
        config = request.get("config") or {}
        if not isinstance(config, dict):
            raise BadConfig("config must be an object")
        base = pool.config
        if not isinstance(base, PoolConfig):
            base = PoolConfig.from_dict(base)
        updates = parse_pool_config(config, mode="patch", base=base)
        cfg = pool.reconfigure(**updates)
        return {"pool": self._pool_stats(pool), "config": cfg.to_dict()}

    def _stats(self, name: str) -> dict[str, Any]:
        return self._pool_stats(self._purser.get_pool(name))

    @staticmethod
    def _pool_stats(pool: SyncPool) -> dict[str, Any]:
        stats = pool.stats()
        if not isinstance(stats, dict):
            raise SchedulerProtocolError("pool stats are not a mapping")
        return dict(stats)

    def _pool_call(self, request: dict[str, Any]) -> dict[str, Any]:
        pool = self._purser.get_pool(str(request["pool"]))
        method = str(request.get("method") or "")
        target = pool.admin if method in _POOL_ADMIN_METHODS else pool
        if method not in _POOL_CALL_METHODS or not hasattr(target, method):
            raise BadConfig(
                f"pool method {method!r} is not exposed over the local scheduler"
            )
        args = request.get("args") or []
        kwargs = request.get("kwargs") or {}
        if not isinstance(args, list) or not isinstance(kwargs, dict):
            raise BadConfig("args must be a list and kwargs an object")
        if method == "describe" and args and isinstance(args[0], dict):
            # Workers send resource snapshots because live objects cannot
            # cross the IPC boundary; rebuild a generic Resource for describe.
            from purser.local.client import resource_from_dict

            args[0] = resource_from_dict(args[0])
        value = getattr(target, method)(*args, **kwargs)
        return {"value": _pool_value(value, pool)}

    def _upsert(self, request: dict[str, Any]) -> dict[str, Any]:
        pool = self._purser.get_pool(str(request["pool"]))
        records = request.get("records")
        if not isinstance(records, list):
            raise BadConfig("records must be a list")
        report = pool.upsert(
            records,
            dedup_key=str(request.get("dedup_key", "id")),
            source=str(request.get("source", "manual")),
            operator=str(request.get("operator", "system")),
            fail_fast=bool(request.get("fail_fast", False)),
            import_validate=request.get("import_validate"),
            batch_id=request.get("batch_id"),
        )
        return report.to_dict()

    def _generate(self, request: dict[str, Any]) -> dict[str, Any]:
        pool = self._purser.get_pool(str(request["pool"]))
        specs = request.get("specs")
        if not isinstance(specs, list):
            raise BadConfig("specs must be a list")
        report = pool.generate(
            specs,
            source=str(request.get("source", "builtin")),
            operator=str(request.get("operator", "system")),
        )
        return report.to_dict()

    def _acquire(self, request: dict[str, Any], conn: Any = None) -> dict[str, Any]:
        pool_name = str(request["pool"])
        raw_request = request.get("request") or {}
        if not isinstance(raw_request, dict):
            raise BadConfig("request must be an object")
        key = request.get("idempotency_key")
        idem_key = f"acquire:{pool_name}:{key}" if key else None

        def run() -> dict[str, Any]:
            pool = self._purser.get_pool(pool_name)
            lease = pool.acquire(_acquire_request(raw_request))
            return {"lease": _lease_payload(lease)}

        result = self._idempotent(idem_key, run, mark_replayed=True)
        lease_data = result.get("lease")
        if conn is not None and isinstance(lease_data, dict):
            token = lease_data.get("token")
            if isinstance(token, str):
                self._track_lease(conn, pool_name, token)
        return result

    def _release(self, request: dict[str, Any]) -> dict[str, Any]:
        pool_name = str(request["pool"])
        token = str(request["token"])
        now = time.time()
        with self._lock:
            cached = self._released.get(token)
        if cached is not None and cached[0] >= now:
            return dict(cached[1])
        key = request.get("idempotency_key")
        idem_key = f"release:{pool_name}:{key}" if key else None

        def run() -> dict[str, Any]:
            raw_outcome = request.get("outcome")
            used = request.get("used")
            latency = request.get("latency_ms")
            if raw_outcome is None:
                outcome = None
            else:
                try:
                    outcome = UsageOutcome(str(raw_outcome))
                except ValueError as exc:
                    raise BadConfig(
                        f"unknown usage outcome {raw_outcome!r}"
                    ) from exc
            if latency is None:
                latency_ms = None
            else:
                try:
                    latency_ms = float(latency)
                except (TypeError, ValueError) as exc:
                    raise BadConfig("latency_ms must be a number") from exc
                if latency_ms < 0:
                    raise BadConfig("latency_ms must be >= 0")
            result = self._release_token(
                pool_name,
                token,
                outcome,
                None if used is None else int(used),
                latency_ms=latency_ms,
            )
            with self._lock:
                self._released[token] = (
                    time.time() + _RELEASE_TOMBSTONE_TTL,
                    result,
                )
                self._prune_locked()
            return result

        return self._idempotent(idem_key, run)

    def _release_token(
        self,
        pool_name: str,
        token: str,
        outcome: UsageOutcome | None,
        used: int | None,
        *,
        latency_ms: float | None = None,
    ) -> dict[str, Any]:
        pool = self._purser.get_pool(pool_name)
        lease = _find_lease(pool, token)
        if lease is None:
            # Same contract as the in-process facade: releasing a token that a
            # revoke, expiry or retry already removed is a success.
            self._untrack_lease(token)
            return {
                "ok": True,
                "token": token,
                "outcome": (outcome or UsageOutcome.OK).value,
            }
        pool.release(lease, outcome=outcome, used=used, latency_ms=latency_ms)
        self._untrack_lease(token)
        return {
            "ok": True,
            "token": token,
            "outcome": (outcome or lease.outcome).value,
        }

    def _renew(self, request: dict[str, Any]) -> dict[str, Any]:
        pool_name = str(request["pool"])
        token = str(request["token"])
        pool = self._purser.get_pool(pool_name)
        lease = _find_lease(pool, token)
        if lease is None:
            raise LeaseLost(
                f"lease {token!r} is not active on pool {pool_name!r}"
            )
        used = request.get("used")
        if used is not None and (
            isinstance(used, bool) or not isinstance(used, int) or used < 0
        ):
            raise BadConfig("used must be a non-negative integer")
        pool.renew(lease, used=used)
        return {
            "ok": True,
            "token": token,
            "expires_at": lease.expires_at,
            "used": lease.used,
        }

    def _ban(self, request: dict[str, Any]) -> dict[str, Any]:
        pool_name = str(request["pool"])
        token = str(request["token"])
        reason = str(request.get("reason") or "")
        pool = self._purser.get_pool(pool_name)
        lease = _find_lease(pool, token)
        if lease is not None:
            banned = lease.ban(reason=reason)
        else:
            # The token is already gone (revoked, expired or released twice);
            # retire the resource itself and keep the call idempotent.
            rid = request.get("rid")
            if not isinstance(rid, str) or not rid:
                raise BadConfig("ban requires 'rid' when the token is gone")
            try:
                pool.admin.ban(rid, reason=reason)
                banned = True
            except BadState:
                banned = False
        self._untrack_lease(token)
        return {"ok": True, "token": token, "banned": bool(banned)}

    # -- idempotency ------------------------------------------------------
    def _idempotent(
        self,
        key: str | None,
        fn: Callable[[], dict[str, Any]],
        *,
        mark_replayed: bool = False,
    ) -> dict[str, Any]:
        if not key:
            return fn()
        with self._lock:
            self._prune_locked()
            cached = self._results.get(key)
            if cached is not None and cached[0] >= time.time():
                result = dict(cached[1])
                if mark_replayed:
                    lease = result.get("lease")
                    if isinstance(lease, dict):
                        result["lease"] = {**lease, "replayed": True}
                return result
            future = self._inflight.get(key)
            owner = future is None
            if owner:
                future = Future()
                self._inflight[key] = future
        assert future is not None
        if not owner:
            return future.result()
        try:
            result = fn()
        except BaseException as exc:
            with self._lock:
                self._inflight.pop(key, None)
            future.set_exception(exc)
            future.exception()
            raise
        with self._lock:
            self._inflight.pop(key, None)
            self._results[key] = (time.time() + _IDEMPOTENCY_TTL, dict(result))
        future.set_result(result)
        return result

    def _prune_locked(self) -> None:
        now = time.time()
        stale = [key for key, (expires, _) in self._results.items() if expires < now]
        for key in stale:
            self._results.pop(key, None)
        stale = [key for key, (expires, _) in self._released.items() if expires < now]
        for key in stale:
            self._released.pop(key, None)


def _find_lease(pool: SyncPool, token: str) -> SyncLease | None:
    return pool.lease_by_token(token)


def _acquire_request(raw: dict[str, Any]) -> AcquireRequest:
    fields = AcquireRequest.__dataclass_fields__
    unknown = set(raw) - set(fields)
    if unknown:
        names = ", ".join(sorted(unknown))
        raise BadConfig(f"acquire() got unexpected field(s): {names}")
    data = dict(raw)
    if "tags" in data and data["tags"] is not None:
        tags = data["tags"]
        if isinstance(tags, str) or not isinstance(tags, (list, tuple, set, frozenset)):
            raise BadConfig("tags must be a list of strings")
        data["tags"] = frozenset(str(tag) for tag in tags)
    return AcquireRequest(**data)


def _clean_pool_config(raw: dict[str, Any]) -> dict[str, Any]:
    """Single parser shared with REST and direct Python construction."""

    return parse_pool_config(raw, mode="create")


def _lease_payload(lease: SyncLease) -> dict[str, Any]:
    resource = lease.resource
    data: dict[str, Any] = {
        "token": lease.token,
        "pool": lease.pool,
        "rid": lease.rid,
        "consumer": lease.consumer,
        "slots": lease.slots,
        "started_at": lease.started_at,
        "expires_at": lease.expires_at,
        "heartbeat_at": lease.heartbeat_at,
        "priority": lease.priority,
        "use_limit": lease.use_limit,
        "used": lease.used,
        "trace_id": lease.trace_id,
        "target": lease.target,
        "tracked": lease.tracked,
        "outcome": lease.outcome.value,
    }
    if resource is None:
        data["payload"] = lease.payload
    else:
        # The resource snapshot already carries the payload; sending both
        # doubles the wire size of every acquire response.
        data["resource"] = resource.to_dict()
    return data


def _pool_value(value: Any, pool: SyncPool) -> Any:
    """Normalize a ``SyncPool`` result into JSON-safe data."""

    if value is None or isinstance(value, (bool, int, float, str)):
        return value
    if isinstance(value, Enum):
        return value.value
    if isinstance(value, Mapping):
        return {
            (key.value if isinstance(key, Enum) else str(key)): _pool_value(item, pool)
            for key, item in value.items()
        }
    if isinstance(value, (list, tuple, set, frozenset)):
        return [_pool_value(item, pool) for item in value]
    if isinstance(value, SyncLease):
        return _lease_payload(value)
    if isinstance(value, Resource):
        return _pool_value(pool.describe(value), pool)
    to_dict = getattr(value, "to_dict", None)
    if callable(to_dict):
        return _pool_value(to_dict(), pool)
    if dataclasses.is_dataclass(value) and not isinstance(value, type):
        return _pool_value(dataclasses.asdict(value), pool)
    return str(value)


def _error_code(exc: BaseException) -> str:
    code = getattr(exc, "code", None)
    if isinstance(code, str) and code:
        return code
    if isinstance(exc, TimeoutError):
        return "scheduler_timeout"
    if isinstance(exc, (TypeError, ValueError)):
        return "config_error"
    return "internal_error"
