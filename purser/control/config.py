"""Immutable pool config versions and multi-instance config delivery.

SQLite/MySQL are the only authority.  Redis notifications contain just a
version hint; every poll loads the head, immutable snapshot and manifest from
the database.  Publication and instance acknowledgement are monotonic CAS
operations, so delayed or duplicate notifications cannot roll a pool back.
"""

from __future__ import annotations

import asyncio
import importlib
import json
import logging
import math
import random
import re
import time
from collections.abc import Awaitable, Callable, Mapping
from dataclasses import asdict, dataclass
from typing import Any, Literal, TypeVar, cast

from purser.adapters.base import AdapterManifest, ResourceAdapter
from purser.backends.mysql import MySqlStorage
from purser.backends.sqlite import SqliteStorage
from purser.config import (
    PoolConfig,
    deserialize_pool_config,
    pool_config_hash,
    serialize_pool_config,
)
from purser.control.contracts import (
    AdapterManifestView,
    ConfigHeadView,
    ConfigStatus,
    ConfigVersionView,
    InstanceStatus,
)
from purser.control.unit_of_work import MySqlUnitOfWork, SqliteUnitOfWork
from purser.errors import ConfigError, VersionConflict

logger = logging.getLogger("purser.control.config")

DEFAULT_POLL_INTERVAL = 5.0
DEFAULT_POLL_JITTER = 0.5
CONFIG_HASH_RE = re.compile(r"[0-9a-f]{64}\Z")
_SEMVER_RE = re.compile(r"(\d+)\.(\d+)\.(\d+)\Z")
_CLASS_PATH_RE = re.compile(r"[A-Za-z_]\w*(?:\.[A-Za-z_]\w*)+\Z")
_REQUIRED_V2_CAPABILITIES = frozenset(
    {"control_v2", "idempotent_hooks", "fenced_hooks"}
)

_T = TypeVar("_T")
ConfigApply = Callable[["ConfigSnapshot"], Awaitable[None]]


@dataclass(frozen=True, slots=True)
class ConfigVersion:
    """One immutable row from ``pool_config_versions``."""

    pool: str
    version: int
    base_version: int | None
    config_json: str
    config_hash: str
    adapter_manifest_id: str | None
    status: ConfigStatus
    created_by: str
    created_at: float
    published_at: float | None

    @property
    def config(self) -> PoolConfig:
        """Return a fresh validated config; callers cannot mutate the snapshot."""

        return deserialize_pool_config(self.config_json, expected_hash=self.config_hash)

    def to_view(self) -> ConfigVersionView:
        return cast(ConfigVersionView, asdict(self))


@dataclass(frozen=True, slots=True)
class ConfigSnapshot:
    """Authoritative published config and its optional adapter identity."""

    head: ConfigHeadView
    version: ConfigVersion
    manifest: AdapterManifest | None

    @property
    def config(self) -> PoolConfig:
        return self.version.config

    @property
    def current_version(self) -> int:
        return int(self.head["current_version"])

    def __post_init__(self) -> None:
        head = self.head
        version = self.version
        if head["pool"] != version.pool or head["current_version"] != version.version:
            raise ConfigError("config head and version identity do not match")
        # A new draft changes the head target/status but must not hide the
        # already-published current version from readers and pollers.
        if head["status"] not in ("draft", "published") or version.status != "published":
            raise ConfigError("config snapshot must reference a published version")
        if version.published_at is None:
            raise ConfigError("published config version has no publication timestamp")
        if head["adapter_manifest_id"] != version.adapter_manifest_id:
            raise ConfigError("config head and version adapter manifests do not match")
        config = version.config
        if config.kind != head["kind"]:
            raise ConfigError("config kind does not match the pool head")
        if version.adapter_manifest_id is None:
            raise ConfigError("control-plane v2 config requires an adapter manifest")
        if self.manifest is None:
            raise ConfigError("published config references a missing adapter manifest")
        validate_manifest(self.manifest)
        if self.manifest.manifest_id != version.adapter_manifest_id:
            raise ConfigError("adapter manifest identity does not match the config version")
        if self.manifest.kind != config.kind:
            raise ConfigError("adapter manifest kind does not match the pool config")


def _nonempty(value: str, name: str, *, maximum: int = 128) -> str:
    if not isinstance(value, str) or not value.strip():
        raise ConfigError(f"{name} must be a non-empty string")
    if len(value) > maximum:
        raise ConfigError(f"{name} must be at most {maximum} characters")
    return value


def _hash(value: str, name: str) -> str:
    if not isinstance(value, str) or not CONFIG_HASH_RE.fullmatch(value):
        raise ConfigError(f"{name} must be a lowercase SHA-256 hex digest")
    return value


def _semver(value: str, name: str) -> tuple[int, int, int]:
    match = _SEMVER_RE.fullmatch(value) if isinstance(value, str) else None
    if match is None:
        raise ConfigError(f"{name} must be a kernel version such as '0.6.0'")
    return cast(tuple[int, int, int], tuple(int(part) for part in match.groups()))


def _kernel_version() -> str:
    # Imported lazily to avoid a package-init cycle.
    from purser import __version__

    return str(__version__)


def validate_manifest(
    manifest: AdapterManifest, *, require_active: bool = True
) -> None:
    """Validate persisted manifest shape without guessing adapter capabilities."""

    if not isinstance(manifest, AdapterManifest):
        raise ConfigError("manifest must be an AdapterManifest")
    _nonempty(manifest.kind, "manifest.kind", maximum=64)
    _nonempty(manifest.version, "manifest.version", maximum=64)
    if _SEMVER_RE.fullmatch(manifest.version) is None:
        raise ConfigError("manifest.version must be a semantic version such as '1.2.3'")
    _nonempty(manifest.class_path, "manifest.class_path", maximum=512)
    if _CLASS_PATH_RE.fullmatch(manifest.class_path) is None:
        raise ConfigError("manifest.class_path must be an importable dotted class path")
    _hash(manifest.artifact_hash, "manifest.artifact_hash")
    _hash(manifest.schema_hash, "manifest.schema_hash")
    if isinstance(manifest.protocol_version, bool) or (
        manifest.protocol_version != 2
    ):
        raise ConfigError("manifest.protocol_version must be 2")
    if not isinstance(manifest.capabilities, tuple) or any(
        not isinstance(item, str) or not item for item in manifest.capabilities
    ):
        raise ConfigError("manifest.capabilities must be a tuple of non-empty strings")
    if len(set(manifest.capabilities)) != len(manifest.capabilities):
        raise ConfigError("manifest.capabilities must not contain duplicates")
    if manifest.status not in ("active", "retired"):
        raise ConfigError("manifest.status must be 'active' or 'retired'")
    if require_active and manifest.status != "active":
        raise ConfigError("retired adapter manifests cannot be published")
    minimum = _semver(manifest.min_kernel, "manifest.min_kernel")
    maximum = _semver(manifest.max_kernel, "manifest.max_kernel")
    if minimum > maximum:
        raise ConfigError("manifest.min_kernel must not exceed max_kernel")


def validate_adapter_class_path(
    class_path: str, adapter: ResourceAdapter | None = None
) -> type[ResourceAdapter]:
    """Resolve a manifest path and ensure it names the loaded adapter class."""

    if not isinstance(class_path, str) or _CLASS_PATH_RE.fullmatch(class_path) is None:
        raise ConfigError("manifest.class_path must be an importable dotted class path")
    parts = class_path.split(".")
    value: Any = None
    for split in range(len(parts) - 1, 0, -1):
        try:
            value = importlib.import_module(".".join(parts[:split]))
        except ImportError:
            continue
        for part in parts[split:]:
            try:
                value = getattr(value, part)
            except AttributeError as exc:
                raise ConfigError(
                    f"adapter class path {class_path!r} is not importable"
                ) from exc
        break
    else:
        raise ConfigError(f"adapter class path {class_path!r} is not importable")
    if not isinstance(value, type) or not issubclass(value, ResourceAdapter):
        raise ConfigError(f"adapter class path {class_path!r} is not a ResourceAdapter")
    if adapter is not None and value is not type(adapter):
        raise ConfigError("adapter class path does not match the loaded adapter")
    return value


def _validate_kernel_range(manifest: AdapterManifest, kernel_version: str) -> None:
    current = _semver(kernel_version, "kernel_version")
    if not _semver(manifest.min_kernel, "manifest.min_kernel") <= current:
        raise ConfigError("adapter requires a newer Purser kernel")
    if current > _semver(manifest.max_kernel, "manifest.max_kernel"):
        raise ConfigError("adapter does not support this Purser kernel")


def validate_local_manifest(
    manifest: AdapterManifest,
    adapter: ResourceAdapter,
    *,
    kernel_version: str | None = None,
) -> None:
    """Fail closed unless the loaded adapter explicitly proves v2 eligibility.

    Python cannot prove arbitrary side effects are idempotent.  Therefore the
    adapter must override ``on_control_event`` and affirm both guarantees via
    class flags and manifest capabilities.  Legacy hooks or empty defaults are
    never assumed safe.
    """

    validate_manifest(manifest)
    if not isinstance(adapter, ResourceAdapter):
        raise ConfigError("adapter must be a ResourceAdapter")
    declared = adapter.manifest()
    validate_manifest(declared)
    if manifest != declared:
        raise ConfigError("manifest does not match the loaded adapter declaration")
    validate_adapter_class_path(manifest.class_path, adapter)
    missing = _REQUIRED_V2_CAPABILITIES - set(manifest.capabilities)
    if missing:
        raise ConfigError(
            "v2 adapter manifest lacks capability(s): " + ", ".join(sorted(missing))
        )
    if (
        adapter.control_hooks_idempotent is not True
        or adapter.control_hooks_fenced is not True
    ):
        raise ConfigError(
            "v2 adapter must explicitly declare idempotent and fenced control hooks"
        )
    if type(adapter).on_control_event is ResourceAdapter.on_control_event:
        raise ConfigError("v2 adapter must override on_control_event")
    _validate_kernel_range(manifest, kernel_version or _kernel_version())


def validate_compatible_manifest(
    manifest: AdapterManifest,
    adapter: ResourceAdapter,
    *,
    kernel_version: str | None = None,
) -> None:
    """Allow rolling artifact versions only across one stable implementation.

    A rolling deploy may have old and new adapter artifacts online at once.
    Both can serve a head when they resolve to the same class and declare the
    same payload schema/control protocol, and the loaded artifact supports at
    least the head's capabilities.  Artifact/version hashes may differ; class,
    schema, protocol and kernel compatibility may not.
    """

    validate_manifest(manifest)
    local = adapter.manifest()
    validate_local_manifest(local, adapter, kernel_version=kernel_version)
    validate_adapter_class_path(manifest.class_path, adapter)
    required_missing = _REQUIRED_V2_CAPABILITIES - set(manifest.capabilities)
    if required_missing:
        raise ConfigError(
            "v2 adapter manifest lacks capability(s): "
            + ", ".join(sorted(required_missing))
        )
    if manifest.kind != local.kind:
        raise ConfigError("adapter manifest kind does not match the loaded adapter")
    if manifest.schema_hash != local.schema_hash:
        raise ConfigError("adapter manifest schema is incompatible with the loaded adapter")
    if manifest.protocol_version != local.protocol_version:
        raise ConfigError("adapter manifest protocol is incompatible with the loaded adapter")
    missing = set(manifest.capabilities) - set(local.capabilities)
    if missing:
        raise ConfigError(
            "loaded adapter lacks capability(s): " + ", ".join(sorted(missing))
        )
    _validate_kernel_range(manifest, kernel_version or _kernel_version())


def _head_view(row: Mapping[str, Any]) -> ConfigHeadView:
    target = row["target_version"]
    return cast(
        ConfigHeadView,
        {
            "pool": str(row["pool"]),
            "kind": str(row["kind"]),
            "current_version": int(row["current_version"]),
            "target_version": int(target) if target is not None else None,
            "status": cast(ConfigStatus, str(row["status"])),
            "adapter_manifest_id": row["adapter_manifest_id"],
            "updated_at": float(row["updated_at"]),
        },
    )


def _version_view(row: Mapping[str, Any]) -> ConfigVersionView:
    published = row["published_at"]
    return cast(
        ConfigVersionView,
        {
            "pool": str(row["pool"]),
            "version": int(row["version"]),
            "base_version": (
                int(row["base_version"]) if row["base_version"] is not None else None
            ),
            "config_json": str(row["config_json"]),
            "config_hash": str(row["config_hash"]),
            "adapter_manifest_id": row["adapter_manifest_id"],
            "status": cast(ConfigStatus, str(row["status"])),
            "created_by": str(row["created_by"]),
            "created_at": float(row["created_at"]),
            "published_at": float(published) if published is not None else None,
        },
    )


def _version(row: Mapping[str, Any]) -> ConfigVersion:
    view = _version_view(row)
    # Validate content on every authoritative read; a modified JSON blob must
    # never be applied merely because its status still says published.
    deserialize_pool_config(view["config_json"], expected_hash=view["config_hash"])
    return ConfigVersion(**view)


def _manifest_view(row: Mapping[str, Any]) -> AdapterManifestView:
    return cast(
        AdapterManifestView,
        {
            "kind": str(row["kind"]),
            "version": str(row["version"]),
            "artifact_hash": str(row["artifact_hash"]),
            "schema_hash": str(row["schema_hash"]),
            "protocol_version": int(row["protocol_version"]),
            "capabilities_json": str(row["capabilities_json"]),
            "min_kernel": str(row["min_kernel"]),
            "max_kernel": str(row["max_kernel"]),
            "status": cast(Literal["active", "retired"], str(row["status"])),
            "class_path": str(row["class_path"]),
            "created_at": float(row["created_at"]),
        },
    )


def _manifest(row: Mapping[str, Any]) -> AdapterManifest:
    view = _manifest_view(row)
    try:
        raw = json.loads(view["capabilities_json"])
    except (TypeError, ValueError) as exc:
        raise ConfigError("stored adapter capabilities are invalid JSON") from exc
    if not isinstance(raw, list) or any(not isinstance(item, str) for item in raw):
        raise ConfigError("stored adapter capabilities must be a string array")
    manifest = AdapterManifest(
        kind=view["kind"],
        version=view["version"],
        artifact_hash=view["artifact_hash"],
        schema_hash=view["schema_hash"],
        protocol_version=view["protocol_version"],
        capabilities=tuple(raw),
        min_kernel=view["min_kernel"],
        max_kernel=view["max_kernel"],
        status=view["status"],
        class_path=view["class_path"],
    )
    validate_manifest(manifest, require_active=False)
    return manifest


def _same_manifest(left: AdapterManifest, right: AdapterManifest) -> bool:
    return left == right


class ConfigStore:
    """Versioned config API over a SQLite/MySQL ``UnitOfWork``.

    ``create_draft`` freezes content but leaves ``current_version`` untouched.
    ``publish`` requires the exact current version and atomically supersedes the
    previous published row.  A repeated publish of the already-current version
    is idempotent only when its expected current version also matches.
    """

    def __init__(
        self,
        storage: SqliteStorage | MySqlStorage,
        coordination: Any | None = None,
    ) -> None:
        if not isinstance(storage, (SqliteStorage, MySqlStorage)):
            raise ConfigError("config control plane requires SQLite or MySQL storage")
        self.storage = storage
        self.coordination = coordination
        self._sqlite = isinstance(storage, SqliteStorage)

    async def _sqlite_run(self, fn: Callable[..., _T], *args: Any) -> _T:
        uow = cast(SqliteUnitOfWork, self.storage.control_store)
        return cast(_T, await uow._run(fn, *args))

    async def _mysql_run(self, fn: Callable[..., Awaitable[_T]], *args: Any) -> _T:
        uow = cast(MySqlUnitOfWork, self.storage.control_store)
        return cast(_T, await uow._run(fn, *args))

    @staticmethod
    def _check_binding_sqlite(storage: SqliteStorage, pool: str) -> None:
        row = storage._conn.execute(
            "SELECT protocol_version FROM pool_bindings WHERE pool = ?", (pool,)
        ).fetchone()
        if row is None:
            raise ConfigError(f"pool {pool!r} is not bound")
        if int(row["protocol_version"] or 1) < 2:
            raise ConfigError(f"pool {pool!r} must enable control-plane v2 first")

    @staticmethod
    async def _check_binding_mysql(storage: MySqlStorage, pool: str) -> None:
        async with storage._conn.cursor(storage._dict_cursor()) as cur:
            await cur.execute(
                "SELECT protocol_version FROM pool_bindings WHERE pool = %s FOR UPDATE",
                (pool,),
            )
            row = await cur.fetchone()
        if row is None:
            raise ConfigError(f"pool {pool!r} is not bound")
        if int(row["protocol_version"] or 1) < 2:
            raise ConfigError(f"pool {pool!r} must enable control-plane v2 first")

    @staticmethod
    def _find_manifest_sqlite(
        storage: SqliteStorage, manifest_id: str
    ) -> AdapterManifest | None:
        rows = storage._conn.execute("SELECT * FROM adapter_manifests").fetchall()
        for row in rows:
            manifest = _manifest(row)
            if manifest.manifest_id == manifest_id:
                return manifest
        return None

    @staticmethod
    async def _find_manifest_mysql(
        storage: MySqlStorage, manifest_id: str
    ) -> AdapterManifest | None:
        async with storage._conn.cursor(storage._dict_cursor()) as cur:
            await cur.execute("SELECT * FROM adapter_manifests")
            rows = await cur.fetchall()
        for row in rows:
            manifest = _manifest(row)
            if manifest.manifest_id == manifest_id:
                return manifest
        return None

    def _register_sync(
        self, manifest: AdapterManifest, now: float
    ) -> AdapterManifest:
        storage = cast(SqliteStorage, self.storage)
        storage._conn.execute(
            """
            INSERT OR IGNORE INTO adapter_manifests (
                kind, version, artifact_hash, schema_hash, protocol_version,
                capabilities_json, min_kernel, max_kernel, status, class_path, created_at
            ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
            """,
            (
                manifest.kind,
                manifest.version,
                manifest.artifact_hash,
                manifest.schema_hash,
                manifest.protocol_version,
                manifest.capabilities_json,
                manifest.min_kernel,
                manifest.max_kernel,
                manifest.status,
                manifest.class_path,
                now,
            ),
        )
        row = storage._conn.execute(
            "SELECT * FROM adapter_manifests WHERE kind = ? AND version = ?",
            (manifest.kind, manifest.version),
        ).fetchone()
        if row is None:
            raise ConfigError(
                "adapter artifact/schema hash is already registered under another version"
            )
        stored = _manifest(row)
        if not _same_manifest(stored, manifest):
            raise ConfigError("adapter manifest identity conflicts with the stored record")
        return stored

    async def _register_mysql(
        self, manifest: AdapterManifest, now: float
    ) -> AdapterManifest:
        storage = cast(MySqlStorage, self.storage)
        async with storage._conn.cursor() as cur:
            await cur.execute(
                """
                INSERT INTO adapter_manifests (
                    kind, version, artifact_hash, schema_hash, protocol_version,
                    capabilities_json, min_kernel, max_kernel, status, class_path, created_at
                ) VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
                ON DUPLICATE KEY UPDATE kind = adapter_manifests.kind
                """,
                (
                    manifest.kind,
                    manifest.version,
                    manifest.artifact_hash,
                    manifest.schema_hash,
                    manifest.protocol_version,
                    manifest.capabilities_json,
                    manifest.min_kernel,
                    manifest.max_kernel,
                    manifest.status,
                    manifest.class_path,
                    now,
                ),
            )
        async with storage._conn.cursor(storage._dict_cursor()) as cur:
            await cur.execute(
                "SELECT * FROM adapter_manifests WHERE kind = %s AND version = %s",
                (manifest.kind, manifest.version),
            )
            row = await cur.fetchone()
        if row is None:
            raise ConfigError(
                "adapter artifact/schema hash is already registered under another version"
            )
        stored = _manifest(row)
        if not _same_manifest(stored, manifest):
            raise ConfigError("adapter manifest identity conflicts with the stored record")
        return stored

    async def register_manifest(
        self, manifest: AdapterManifest, *, adapter: ResourceAdapter
    ) -> AdapterManifest:
        """Register an immutable manifest only after validating the local adapter."""

        validate_local_manifest(manifest, adapter)
        now = time.time()
        if self._sqlite:
            return await self._sqlite_run(self._register_sync, manifest, now)
        return await self._mysql_run(self._register_mysql, manifest, now)

    def _create_draft_sync(
        self,
        pool: str,
        config: PoolConfig,
        created_by: str,
        manifest_id: str | None,
        now: float,
    ) -> ConfigVersion:
        storage = cast(SqliteStorage, self.storage)
        self._check_binding_sqlite(storage, pool)
        config_json = serialize_pool_config(config)
        digest = pool_config_hash(config)
        head_row = storage._conn.execute(
            "SELECT * FROM pool_config_heads WHERE pool = ?", (pool,)
        ).fetchone()
        if head_row is not None and str(head_row["kind"]) != config.kind:
            raise ConfigError(f"pool {pool!r} is bound to kind {head_row['kind']!r}")
        existing = storage._conn.execute(
            "SELECT * FROM pool_config_versions "
            "WHERE pool = ? AND config_hash = ? AND adapter_manifest_id IS ?",
            (pool, digest, manifest_id),
        ).fetchone()
        if existing is not None:
            if existing["adapter_manifest_id"] != manifest_id:
                raise ConfigError(
                    "identical config already exists with a different adapter manifest"
                )
            return _version(existing)
        if manifest_id is not None:
            manifest = self._find_manifest_sqlite(storage, manifest_id)
            if manifest is None:
                raise ConfigError(f"unknown adapter manifest {manifest_id!r}")
            validate_manifest(manifest)
        current = int(head_row["current_version"]) if head_row is not None else 0
        row = storage._conn.execute(
            "SELECT COALESCE(MAX(version), 0) + 1 FROM pool_config_versions WHERE pool = ?",
            (pool,),
        ).fetchone()
        version = int(row[0])
        storage._conn.execute(
            """
            INSERT INTO pool_config_versions (
                pool, version, base_version, config_json, config_hash,
                adapter_manifest_id, status, created_by, created_at, published_at
            ) VALUES (?, ?, ?, ?, ?, ?, 'draft', ?, ?, NULL)
            """,
            (
                pool,
                version,
                current if head_row is not None else None,
                config_json,
                digest,
                manifest_id,
                created_by,
                now,
            ),
        )
        if head_row is None:
            storage._conn.execute(
                """
                INSERT INTO pool_config_heads (
                    pool, kind, current_version, target_version, status,
                    adapter_manifest_id, updated_at
                ) VALUES (?, ?, 0, ?, 'draft', NULL, ?)
                """,
                (pool, config.kind, version, now),
            )
        else:
            storage._conn.execute(
                """
                UPDATE pool_config_heads
                SET target_version = ?, status = 'draft', updated_at = ?
                WHERE pool = ?
                """,
                (version, now, pool),
            )
        row = storage._conn.execute(
            "SELECT * FROM pool_config_versions WHERE pool = ? AND version = ?",
            (pool, version),
        ).fetchone()
        assert row is not None
        return _version(row)

    async def _create_draft_mysql(
        self,
        pool: str,
        config: PoolConfig,
        created_by: str,
        manifest_id: str | None,
        now: float,
    ) -> ConfigVersion:
        storage = cast(MySqlStorage, self.storage)
        await self._check_binding_mysql(storage, pool)
        config_json = serialize_pool_config(config)
        digest = pool_config_hash(config)
        async with storage._conn.cursor(storage._dict_cursor()) as cur:
            await cur.execute(
                "SELECT * FROM pool_config_heads WHERE pool = %s FOR UPDATE", (pool,)
            )
            head_row = await cur.fetchone()
        if head_row is not None and str(head_row["kind"]) != config.kind:
            raise ConfigError(f"pool {pool!r} is bound to kind {head_row['kind']!r}")
        async with storage._conn.cursor(storage._dict_cursor()) as cur:
            await cur.execute(
                "SELECT * FROM pool_config_versions "
                "WHERE pool = %s AND config_hash = %s AND adapter_manifest_id IS %s",
                (pool, digest, manifest_id),
            )
            existing = await cur.fetchone()
        if existing is not None:
            if existing["adapter_manifest_id"] != manifest_id:
                raise ConfigError(
                    "identical config already exists with a different adapter manifest"
                )
            return _version(existing)
        if manifest_id is not None:
            manifest = await self._find_manifest_mysql(storage, manifest_id)
            if manifest is None:
                raise ConfigError(f"unknown adapter manifest {manifest_id!r}")
            validate_manifest(manifest)
        current = int(head_row["current_version"]) if head_row is not None else 0
        async with storage._conn.cursor() as cur:
            await cur.execute(
                "SELECT COALESCE(MAX(version), 0) + 1 FROM pool_config_versions "
                "WHERE pool = %s FOR UPDATE",
                (pool,),
            )
            version = int((await cur.fetchone())[0])
            await cur.execute(
                """
                INSERT INTO pool_config_versions (
                    pool, version, base_version, config_json, config_hash,
                    adapter_manifest_id, status, created_by, created_at, published_at
                ) VALUES (%s, %s, %s, %s, %s, %s, 'draft', %s, %s, NULL)
                """,
                (
                    pool,
                    version,
                    current if head_row is not None else None,
                    config_json,
                    digest,
                    manifest_id,
                    created_by,
                    now,
                ),
            )
            if head_row is None:
                await cur.execute(
                    """
                    INSERT INTO pool_config_heads (
                        pool, kind, current_version, target_version, status,
                        adapter_manifest_id, updated_at
                    ) VALUES (%s, %s, 0, %s, 'draft', NULL, %s)
                    """,
                    (pool, config.kind, version, now),
                )
            else:
                await cur.execute(
                    """
                    UPDATE pool_config_heads
                    SET target_version = %s, status = 'draft', updated_at = %s
                    WHERE pool = %s
                    """,
                    (version, now, pool),
                )
        async with storage._conn.cursor(storage._dict_cursor()) as cur:
            await cur.execute(
                "SELECT * FROM pool_config_versions WHERE pool = %s AND version = %s",
                (pool, version),
            )
            row = await cur.fetchone()
        assert row is not None
        return _version(row)

    async def create_draft(
        self,
        pool: str,
        config: PoolConfig,
        *,
        created_by: str,
        adapter: ResourceAdapter | None = None,
        manifest_id: str | None = None,
    ) -> ConfigVersion:
        """Freeze a new draft without changing the authoritative current version.

        Repeating identical content returns the existing immutable version and
        does not retarget the head.  Pass ``adapter`` to validate and register
        its manifest atomically before the draft is created.
        """

        _nonempty(pool, "pool", maximum=64)
        _nonempty(created_by, "created_by")
        if not isinstance(config, PoolConfig):
            raise ConfigError("config must be a PoolConfig")
        if adapter is not None:
            if manifest_id is not None:
                raise ConfigError("pass adapter or manifest_id, not both")
            manifest = adapter.manifest()
            await self.register_manifest(manifest, adapter=adapter)
            manifest_id = manifest.manifest_id
        now = time.time()
        if self._sqlite:
            return await self._sqlite_run(
                self._create_draft_sync, pool, config, created_by, manifest_id, now
            )
        return await self._mysql_run(
            self._create_draft_mysql, pool, config, created_by, manifest_id, now
        )

    def _snapshot_sync(self, pool: str) -> ConfigSnapshot | None:
        storage = cast(SqliteStorage, self.storage)
        row = storage._conn.execute(
            "SELECT * FROM pool_config_heads WHERE pool = ?", (pool,)
        ).fetchone()
        if row is None:
            return None
        head = _head_view(row)
        version_row = storage._conn.execute(
            "SELECT * FROM pool_config_versions WHERE pool = ? AND version = ?",
            (pool, head["current_version"]),
        ).fetchone()
        if version_row is None:
            if head["current_version"] == 0:
                return None
            raise ConfigError("published config head references a missing version")
        version = _version(version_row)
        if version.status != "published":
            raise ConfigError("current config head does not reference a published version")
        if version.config.kind != head["kind"]:
            raise ConfigError("published config kind does not match the pool head")
        manifest = (
            self._find_manifest_sqlite(storage, version.adapter_manifest_id)
            if version.adapter_manifest_id is not None
            else None
        )
        if version.adapter_manifest_id is not None and manifest is None:
            raise ConfigError("published config references a missing adapter manifest")
        return ConfigSnapshot(head=head, version=version, manifest=manifest)

    async def _snapshot_mysql(self, pool: str) -> ConfigSnapshot | None:
        storage = cast(MySqlStorage, self.storage)
        async with storage._conn.cursor(storage._dict_cursor()) as cur:
            await cur.execute(
                "SELECT * FROM pool_config_heads WHERE pool = %s", (pool,)
            )
            row = await cur.fetchone()
        if row is None:
            return None
        head = _head_view(row)
        async with storage._conn.cursor(storage._dict_cursor()) as cur:
            await cur.execute(
                "SELECT * FROM pool_config_versions WHERE pool = %s AND version = %s",
                (pool, head["current_version"]),
            )
            version_row = await cur.fetchone()
        if version_row is None:
            if head["current_version"] == 0:
                return None
            raise ConfigError("published config head references a missing version")
        version = _version(version_row)
        if version.status != "published":
            raise ConfigError("current config head does not reference a published version")
        if version.config.kind != head["kind"]:
            raise ConfigError("published config kind does not match the pool head")
        manifest = (
            await self._find_manifest_mysql(storage, version.adapter_manifest_id)
            if version.adapter_manifest_id is not None
            else None
        )
        if version.adapter_manifest_id is not None and manifest is None:
            raise ConfigError("published config references a missing adapter manifest")
        return ConfigSnapshot(head=head, version=version, manifest=manifest)

    def _publish_sync(
        self,
        pool: str,
        version_number: int,
        expected_current: int,
        now: float,
    ) -> ConfigSnapshot:
        storage = cast(SqliteStorage, self.storage)
        self._check_binding_sqlite(storage, pool)
        head_row = storage._conn.execute(
            "SELECT * FROM pool_config_heads WHERE pool = ?", (pool,)
        ).fetchone()
        if head_row is None:
            raise ConfigError(f"pool {pool!r} has no config draft")
        head = _head_view(head_row)
        if head["current_version"] != expected_current:
            raise VersionConflict(
                f"config head is at {head['current_version']}, expected {expected_current}"
            )
        version_row = storage._conn.execute(
            "SELECT * FROM pool_config_versions WHERE pool = ? AND version = ?",
            (pool, version_number),
        ).fetchone()
        if version_row is None:
            raise ConfigError(f"config version {version_number} does not exist")
        version = _version(version_row)
        if head["current_version"] == version_number and version.status == "published":
            snapshot = self._snapshot_sync(pool)
            assert snapshot is not None
            return snapshot
        if head["target_version"] != version_number:
            raise ConfigError(f"config version {version_number} is not the current draft")
        if version.status != "draft":
            raise ConfigError("only draft config versions can be published")
        expected_base = expected_current if expected_current > 0 else None
        if version.base_version != expected_base:
            raise VersionConflict(
                f"draft base version is {version.base_version}, expected {expected_base}"
            )
        if version.adapter_manifest_id is not None:
            manifest = self._find_manifest_sqlite(storage, version.adapter_manifest_id)
            if manifest is None:
                raise ConfigError("draft references a missing adapter manifest")
            validate_manifest(manifest)
        storage._conn.execute(
            """
            UPDATE pool_config_versions SET status = 'superseded'
            WHERE pool = ? AND status = 'published' AND version <> ?
            """,
            (pool, version_number),
        )
        storage._conn.execute(
            """
            UPDATE pool_config_versions
            SET status = 'published', published_at = ?
            WHERE pool = ? AND version = ? AND status = 'draft'
            """,
            (now, pool, version_number),
        )
        cursor = storage._conn.execute(
            """
            UPDATE pool_config_heads
            SET current_version = ?, target_version = ?, status = 'published',
                adapter_manifest_id = ?, updated_at = ?
            WHERE pool = ? AND current_version = ?
            """,
            (
                version_number,
                version_number,
                version.adapter_manifest_id,
                now,
                pool,
                expected_current,
            ),
        )
        if cursor.rowcount != 1:
            raise VersionConflict("config head changed during publication")
        snapshot = self._snapshot_sync(pool)
        assert snapshot is not None
        return snapshot

    async def _publish_mysql(
        self,
        pool: str,
        version_number: int,
        expected_current: int,
        now: float,
    ) -> ConfigSnapshot:
        storage = cast(MySqlStorage, self.storage)
        await self._check_binding_mysql(storage, pool)
        async with storage._conn.cursor(storage._dict_cursor()) as cur:
            await cur.execute(
                "SELECT * FROM pool_config_heads WHERE pool = %s FOR UPDATE", (pool,)
            )
            head_row = await cur.fetchone()
        if head_row is None:
            raise ConfigError(f"pool {pool!r} has no config draft")
        head = _head_view(head_row)
        if head["current_version"] != expected_current:
            raise VersionConflict(
                f"config head is at {head['current_version']}, expected {expected_current}"
            )
        async with storage._conn.cursor(storage._dict_cursor()) as cur:
            await cur.execute(
                "SELECT * FROM pool_config_versions WHERE pool = %s AND version = %s "
                "FOR UPDATE",
                (pool, version_number),
            )
            version_row = await cur.fetchone()
        if version_row is None:
            raise ConfigError(f"config version {version_number} does not exist")
        version = _version(version_row)
        if head["current_version"] == version_number and version.status == "published":
            snapshot = await self._snapshot_mysql(pool)
            assert snapshot is not None
            return snapshot
        if head["target_version"] != version_number:
            raise ConfigError(f"config version {version_number} is not the current draft")
        if version.status != "draft":
            raise ConfigError("only draft config versions can be published")
        expected_base = expected_current if expected_current > 0 else None
        if version.base_version != expected_base:
            raise VersionConflict(
                f"draft base version is {version.base_version}, expected {expected_base}"
            )
        if version.adapter_manifest_id is not None:
            manifest = await self._find_manifest_mysql(storage, version.adapter_manifest_id)
            if manifest is None:
                raise ConfigError("draft references a missing adapter manifest")
            validate_manifest(manifest)
        async with storage._conn.cursor() as cur:
            await cur.execute(
                """
                UPDATE pool_config_versions SET status = 'superseded'
                WHERE pool = %s AND status = 'published' AND version <> %s
                """,
                (pool, version_number),
            )
            await cur.execute(
                """
                UPDATE pool_config_versions
                SET status = 'published', published_at = %s
                WHERE pool = %s AND version = %s AND status = 'draft'
                """,
                (now, pool, version_number),
            )
            await cur.execute(
                """
                UPDATE pool_config_heads
                SET current_version = %s, target_version = %s, status = 'published',
                    adapter_manifest_id = %s, updated_at = %s
                WHERE pool = %s AND current_version = %s
                """,
                (
                    version_number,
                    version_number,
                    version.adapter_manifest_id,
                    now,
                    pool,
                    expected_current,
                ),
            )
            if cur.rowcount != 1:
                raise VersionConflict("config head changed during publication")
        snapshot = await self._snapshot_mysql(pool)
        assert snapshot is not None
        return snapshot

    async def publish(
        self,
        pool: str,
        version: int,
        *,
        expected_current_version: int,
        adapter: ResourceAdapter | None = None,
    ) -> ConfigSnapshot:
        """CAS-publish a targeted draft, then emit a version-only Redis hint."""

        if isinstance(version, bool) or not isinstance(version, int) or version < 1:
            raise ConfigError("version must be a positive integer")
        if (
            isinstance(expected_current_version, bool)
            or not isinstance(expected_current_version, int)
            or expected_current_version < 0
        ):
            raise ConfigError("expected_current_version must be a non-negative integer")
        if adapter is not None:
            manifest = adapter.manifest()
            validate_local_manifest(manifest, adapter)
            stored = await self.get_manifest(manifest.manifest_id)
            if stored != manifest:
                raise ConfigError("local adapter manifest is not registered")
            draft = await self.version(pool, version)
            if draft is not None and draft.adapter_manifest_id != manifest.manifest_id:
                raise ConfigError("draft is bound to a different adapter manifest")
        now = time.time()
        if self._sqlite:
            snapshot = await self._sqlite_run(
                self._publish_sync, pool, version, expected_current_version, now
            )
        else:
            snapshot = await self._mysql_run(
                self._publish_mysql, pool, version, expected_current_version, now
            )
        await self._publish_hint(snapshot)
        return snapshot

    async def _publish_hint(self, snapshot: ConfigSnapshot) -> None:
        publish = getattr(self.coordination, "publish_control", None)
        if not callable(publish):
            return
        try:
            await publish(
                snapshot.head["pool"],
                "config",
                {
                    "pool": snapshot.head["pool"],
                    "version": snapshot.current_version,
                    "config_hash": snapshot.version.config_hash,
                },
            )
        except Exception:
            # The committed database row is authoritative; jittered polling
            # repairs a lost/failed hint within one interval.
            logger.warning(
                "failed to publish config version hint for %s",
                snapshot.head["pool"],
                exc_info=True,
            )

    def _head_sync(self, pool: str) -> ConfigHeadView | None:
        row = cast(SqliteStorage, self.storage)._conn.execute(
            "SELECT * FROM pool_config_heads WHERE pool = ?", (pool,)
        ).fetchone()
        return _head_view(row) if row is not None else None

    async def _head_mysql(self, pool: str) -> ConfigHeadView | None:
        storage = cast(MySqlStorage, self.storage)
        async with storage._conn.cursor(storage._dict_cursor()) as cur:
            await cur.execute(
                "SELECT * FROM pool_config_heads WHERE pool = %s", (pool,)
            )
            row = await cur.fetchone()
        return _head_view(row) if row is not None else None

    async def head(self, pool: str) -> ConfigHeadView | None:
        if self._sqlite:
            return await self._sqlite_run(self._head_sync, pool)
        return await self._mysql_run(self._head_mysql, pool)

    def _get_version_sync(self, pool: str, version: int) -> ConfigVersion | None:
        row = cast(SqliteStorage, self.storage)._conn.execute(
            "SELECT * FROM pool_config_versions WHERE pool = ? AND version = ?",
            (pool, version),
        ).fetchone()
        return _version(row) if row is not None else None

    async def _get_version_mysql(
        self, pool: str, version: int
    ) -> ConfigVersion | None:
        storage = cast(MySqlStorage, self.storage)
        async with storage._conn.cursor(storage._dict_cursor()) as cur:
            await cur.execute(
                "SELECT * FROM pool_config_versions WHERE pool = %s AND version = %s",
                (pool, version),
            )
            row = await cur.fetchone()
        return _version(row) if row is not None else None

    async def version(self, pool: str, version: int) -> ConfigVersion | None:
        if self._sqlite:
            return await self._sqlite_run(self._get_version_sync, pool, version)
        return await self._mysql_run(self._get_version_mysql, pool, version)

    async def current(self, pool: str) -> ConfigSnapshot | None:
        """Read the authoritative published snapshot, never a Redis payload."""

        if self._sqlite:
            return await self._sqlite_run(self._snapshot_sync, pool)
        return await self._mysql_run(self._snapshot_mysql, pool)

    def _get_manifest_sync(self, manifest_id: str) -> AdapterManifest | None:
        return self._find_manifest_sqlite(cast(SqliteStorage, self.storage), manifest_id)

    async def _get_manifest_mysql(self, manifest_id: str) -> AdapterManifest | None:
        return await self._find_manifest_mysql(
            cast(MySqlStorage, self.storage), manifest_id
        )

    async def get_manifest(self, manifest_id: str) -> AdapterManifest | None:
        _hash(manifest_id, "manifest_id")
        if self._sqlite:
            return await self._sqlite_run(self._get_manifest_sync, manifest_id)
        return await self._mysql_run(self._get_manifest_mysql, manifest_id)

    def _record_applied_sync(
        self,
        pool: str,
        instance_id: str,
        version: int,
        manifest_id: str | None,
        status: InstanceStatus,
        now: float,
    ) -> bool:
        storage = cast(SqliteStorage, self.storage)
        head_row = storage._conn.execute(
            "SELECT * FROM pool_config_heads WHERE pool = ?", (pool,)
        ).fetchone()
        if head_row is None:
            raise ConfigError(f"pool {pool!r} has no config head")
        head = _head_view(head_row)
        if version > head["current_version"]:
            raise ConfigError("cannot acknowledge a config version newer than the head")
        version_row = storage._conn.execute(
            "SELECT * FROM pool_config_versions WHERE pool = ? AND version = ?",
            (pool, version),
        ).fetchone()
        if version_row is None:
            if version != 0:
                raise ConfigError("config version does not exist")
            version_manifest_id = None
            version_status = "published"
        else:
            stored_version = _version(version_row)
            version_manifest_id = stored_version.adapter_manifest_id
            version_status = stored_version.status
        if version_status not in ("published", "superseded"):
            raise ConfigError("only published config versions can be acknowledged")
        if manifest_id is not None and version_manifest_id != manifest_id:
            raise ConfigError("instance acknowledged the wrong adapter manifest")
        previous = storage._conn.execute(
            "SELECT config_version FROM control_instances WHERE pool = ? AND instance_id = ?",
            (pool, instance_id),
        ).fetchone()
        previous_version = int(previous["config_version"]) if previous is not None else -1
        cursor = storage._conn.execute(
            """
            INSERT INTO control_instances (
                pool, instance_id, config_version, adapter_manifest_id, status,
                last_seen_at
            ) VALUES (?, ?, ?, ?, ?, ?)
            ON CONFLICT(pool, instance_id) DO UPDATE SET
                config_version = MAX(
                    control_instances.config_version, excluded.config_version
                ),
                adapter_manifest_id = CASE
                    WHEN excluded.config_version > control_instances.config_version
                    THEN excluded.adapter_manifest_id
                    ELSE control_instances.adapter_manifest_id
                END,
                status = CASE
                    WHEN excluded.config_version >= control_instances.config_version
                    THEN excluded.status ELSE control_instances.status
                END,
                last_seen_at = excluded.last_seen_at
            """,
            (pool, instance_id, version, manifest_id, status, now),
        )
        return bool(cursor.rowcount == 1 and version > previous_version)

    async def _record_applied_mysql(
        self,
        pool: str,
        instance_id: str,
        version: int,
        manifest_id: str | None,
        status: InstanceStatus,
        now: float,
    ) -> bool:
        storage = cast(MySqlStorage, self.storage)
        async with storage._conn.cursor(storage._dict_cursor()) as cur:
            await cur.execute(
                "SELECT * FROM pool_config_heads WHERE pool = %s FOR UPDATE", (pool,)
            )
            head_row = await cur.fetchone()
        if head_row is None:
            raise ConfigError(f"pool {pool!r} has no config head")
        head = _head_view(head_row)
        if version > head["current_version"]:
            raise ConfigError("cannot acknowledge a config version newer than the head")
        async with storage._conn.cursor(storage._dict_cursor()) as cur:
            await cur.execute(
                "SELECT * FROM pool_config_versions WHERE pool = %s AND version = %s "
                "FOR UPDATE",
                (pool, version),
            )
            version_row = await cur.fetchone()
        if version_row is None:
            if version != 0:
                raise ConfigError("config version does not exist")
            version_manifest_id = None
            version_status = "published"
        else:
            stored_version = _version(version_row)
            version_manifest_id = stored_version.adapter_manifest_id
            version_status = stored_version.status
        if version_status not in ("published", "superseded"):
            raise ConfigError("only published config versions can be acknowledged")
        if manifest_id is not None and version_manifest_id != manifest_id:
            raise ConfigError("instance acknowledged the wrong adapter manifest")
        async with storage._conn.cursor(storage._dict_cursor()) as cur:
            await cur.execute(
                "SELECT config_version FROM control_instances "
                "WHERE pool = %s AND instance_id = %s FOR UPDATE",
                (pool, instance_id),
            )
            previous = await cur.fetchone()
        previous_version = int(previous["config_version"]) if previous is not None else -1
        async with storage._conn.cursor() as cur:
            await cur.execute(
                """
                INSERT INTO control_instances (
                    pool, instance_id, config_version, adapter_manifest_id,
                    status, last_seen_at
                ) VALUES (%s, %s, %s, %s, %s, %s)
                ON DUPLICATE KEY UPDATE
                    adapter_manifest_id = IF(
                        VALUES(config_version) > config_version,
                        VALUES(adapter_manifest_id), adapter_manifest_id
                    ),
                    status = IF(
                        VALUES(config_version) >= config_version,
                        VALUES(status), status
                    ),
                    last_seen_at = VALUES(last_seen_at),
                    config_version = IF(
                        VALUES(config_version) > config_version,
                        VALUES(config_version), config_version
                    )
                """,
                (pool, instance_id, version, manifest_id, status, now),
            )
            return bool(cur.rowcount == 1 and version > previous_version)

    async def record_applied(
        self,
        pool: str,
        instance_id: str,
        version: int,
        *,
        manifest_id: str | None = None,
        status: InstanceStatus = "ready",
    ) -> bool:
        """Monotonically record an applied version; stale acknowledgements lose."""

        _nonempty(pool, "pool", maximum=64)
        _nonempty(instance_id, "instance_id")
        if isinstance(version, bool) or not isinstance(version, int) or version < 0:
            raise ConfigError("version must be a non-negative integer")
        if status not in ("starting", "ready", "draining", "stopped"):
            raise ConfigError("invalid control instance status")
        if manifest_id is not None:
            _hash(manifest_id, "manifest_id")
        now = time.time()
        if self._sqlite:
            return await self._sqlite_run(
                self._record_applied_sync,
                pool,
                instance_id,
                version,
                manifest_id,
                status,
                now,
            )
        return await self._mysql_run(
            self._record_applied_mysql,
            pool,
            instance_id,
            version,
            manifest_id,
            status,
            now,
        )


class ConfigPoller:
    """Serialize applies and provide a five-second jittered database fallback."""

    def __init__(
        self,
        store: ConfigStore,
        pool: str,
        instance_id: str,
        *,
        applied_version: int = 0,
        interval: float = DEFAULT_POLL_INTERVAL,
        jitter: float = DEFAULT_POLL_JITTER,
        adapter: ResourceAdapter | None = None,
    ) -> None:
        if (
            isinstance(interval, bool)
            or isinstance(jitter, bool)
            or not isinstance(interval, (int, float))
            or not isinstance(jitter, (int, float))
            or not math.isfinite(interval)
            or not math.isfinite(jitter)
            or interval <= 0
            or jitter < 0
            or jitter > interval
        ):
            raise ConfigError("poll interval must be finite and > 0; 0 <= jitter <= interval")
        if (
            isinstance(applied_version, bool)
            or not isinstance(applied_version, int)
            or applied_version < 0
        ):
            raise ConfigError("applied_version must be a non-negative integer")
        self.store = store
        self.pool = pool
        self.instance_id = instance_id
        self.applied_version = applied_version
        self.interval = min(float(interval), DEFAULT_POLL_INTERVAL)
        self.jitter = min(float(jitter), self.interval)
        self.adapter = adapter
        self._apply_lock = asyncio.Lock()
        self._wake = asyncio.Event()
        self._task: asyncio.Task[None] | None = None

    def next_delay(self) -> float:
        # The production fallback must never exceed five seconds.  Custom
        # shorter test/deployment intervals retain their own symmetric jitter.
        upper = min(self.interval + self.jitter, DEFAULT_POLL_INTERVAL)
        return random.uniform(max(0.001, self.interval - self.jitter), upper)

    def wake(self) -> None:
        """Wake the fallback loop after a Redis version hint (no payload trusted)."""

        self._wake.set()

    def _validate_snapshot(self, snapshot: ConfigSnapshot) -> None:
        if snapshot.manifest is None:
            return
        if self.adapter is None:
            raise ConfigError(
                "applying a manifest-bound config requires a local ResourceAdapter"
            )
        validate_compatible_manifest(snapshot.manifest, self.adapter)

    async def poll_once(self, hint_version: int | None = None) -> ConfigSnapshot | None:
        """Return only a database snapshot newer than the last applied version.

        ``hint_version`` is intentionally not compared with the database and
        never used as a fast path: stale, duplicate and forged hints all take
        the same authoritative read.
        """

        _ = hint_version
        async with self._apply_lock:
            snapshot = await self.store.current(self.pool)
            if snapshot is None or snapshot.current_version <= self.applied_version:
                return None
            self._validate_snapshot(snapshot)
            return snapshot

    async def acknowledge(self, snapshot: ConfigSnapshot) -> bool:
        if snapshot.head["pool"] != self.pool:
            raise ConfigError("cannot acknowledge a config snapshot for another pool")
        async with self._apply_lock:
            self._validate_snapshot(snapshot)
            applied = await self.store.record_applied(
                self.pool,
                self.instance_id,
                snapshot.current_version,
                manifest_id=(
                    snapshot.manifest.manifest_id if snapshot.manifest is not None else None
                ),
            )
            self.applied_version = max(self.applied_version, snapshot.current_version)
            return applied

    async def poll_and_apply(
        self, apply: ConfigApply, *, hint_version: int | None = None
    ) -> ConfigSnapshot | None:
        """Apply at most one newer snapshot; callback failures do not advance."""

        async with self._apply_lock:
            snapshot = await self.store.current(self.pool)
            if snapshot is None or snapshot.current_version <= self.applied_version:
                return None
            # ``hint_version`` is accepted for a uniform pub/sub call site but
            # cannot authorize, order, or populate this apply.
            _ = hint_version
            self._validate_snapshot(snapshot)
            await apply(snapshot)
            await self.store.record_applied(
                self.pool,
                self.instance_id,
                snapshot.current_version,
                manifest_id=(
                    snapshot.manifest.manifest_id
                    if snapshot.manifest is not None
                    else None
                ),
            )
            self.applied_version = snapshot.current_version
            return snapshot

    async def run(self, apply: ConfigApply) -> None:
        """Poll immediately, then with jitter never exceeding five seconds."""

        while True:
            self._wake.clear()
            try:
                await self.poll_and_apply(apply)
            except asyncio.CancelledError:
                raise
            except Exception:
                logger.warning(
                    "config poll/apply failed for %s", self.pool, exc_info=True
                )
            try:
                await asyncio.wait_for(self._wake.wait(), timeout=self.next_delay())
            except asyncio.TimeoutError:
                pass

    def start(self, apply: ConfigApply) -> asyncio.Task[None]:
        if self._task is not None and not self._task.done():
            raise ConfigError("config poller is already running")
        self._task = asyncio.create_task(self.run(apply), name=f"config-{self.pool}")
        return self._task

    async def stop(self) -> None:
        task = self._task
        self._task = None
        if task is not None:
            task.cancel()
            try:
                await task
            except asyncio.CancelledError:
                pass
