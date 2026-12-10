from __future__ import annotations

import asyncio
import json
import os
import uuid
from dataclasses import FrozenInstanceError, dataclass
from types import SimpleNamespace
from typing import Any

import pytest

from purser.adapters.base import AdapterManifest, ControlEvent, ResourceAdapter
from purser.backends.mysql import MySqlStorage
from purser.backends.sqlite import SqliteStorage
from purser.config import (
    PoolConfig,
    deserialize_pool_config,
    pool_config_hash,
    serialize_pool_config,
)
from purser.control.config import (
    DEFAULT_POLL_INTERVAL,
    ConfigPoller,
    ConfigStore,
    validate_local_manifest,
    validate_manifest,
)
from purser.core.resource import Resource
from purser.crypto import SecretCodec
from purser.errors import BadConfig, VersionConflict
from purser.ui.persistence import _pool_specs

MYSQL_URL = os.environ.get("PURSER_TEST_MYSQL_URL")
BACKENDS = ["sqlite", "mysql"] if MYSQL_URL else ["sqlite"]


@dataclass(slots=True)
class V2Resource(Resource):
    kind: str = "v2test"


@dataclass(slots=True)
class LegacyResource(Resource):
    kind: str = "legacy"


class V2Adapter(ResourceAdapter):
    resource_class = V2Resource
    adapter_version = "1.2.3"
    artifact_hash = "a" * 64
    schema_hash = "b" * 64
    protocol_version = 2
    capabilities = ("control_v2", "idempotent_hooks", "fenced_hooks")
    min_kernel = "0.7.0"
    max_kernel = "0.9.1"
    control_hooks_idempotent = True
    control_hooks_fenced = True

    async def on_control_event(self, event: ControlEvent) -> None:
        return None


class LegacyAdapter(ResourceAdapter):
    resource_class = LegacyResource


class MissingCapabilitiesAdapter(V2Adapter):
    capabilities = ("control_v2",)


class UnsafeFlagsAdapter(V2Adapter):
    control_hooks_fenced = False


class NoHookAdapter(V2Adapter):
    on_control_event = ResourceAdapter.on_control_event


class FakeCoordination:
    def __init__(self, *, fail: bool = False) -> None:
        self.messages: list[tuple[str, str, dict[str, Any]]] = []
        self.fail = fail

    async def publish_control(
        self, pool: str, channel: str, message: dict[str, Any]
    ) -> None:
        if self.fail:
            raise OSError("redis unavailable")
        self.messages.append((pool, channel, message))


@pytest.fixture(params=BACKENDS)
async def control(request, tmp_path):
    pool = f"config-{uuid.uuid4().hex}"
    if request.param == "sqlite":
        storage = SqliteStorage(
            path=str(tmp_path / "config.db"), codec=SecretCodec(b"k" * 32)
        )
    else:
        storage = MySqlStorage(url=MYSQL_URL)
        await storage._ensure_conn()
    try:
        if isinstance(storage, SqliteStorage):
            storage._conn.execute(
                """
                INSERT INTO pool_bindings (
                    pool, storage_kind, coordination_kind, coordination_id,
                    claim_token, updated_at, protocol_version
                ) VALUES (?, 'sqlite', 'memory', ?, 'claim', 1.0, 1)
                """,
                (pool, uuid.uuid4().hex),
            )
            storage._conn.commit()
        else:
            async with storage._conn.cursor() as cur:
                await cur.execute(
                    """
                    INSERT INTO pool_bindings (
                        pool, storage_kind, coordination_kind, coordination_id,
                        claim_token, updated_at, protocol_version
                    ) VALUES (%s, 'mysql', 'redis', %s, 'claim', 1.0, 1)
                    """,
                    (pool, uuid.uuid4().hex),
                )
        await storage.control_store.enable_control_plane(pool)
        coordination = FakeCoordination()
        yield ConfigStore(storage, coordination), pool, storage, coordination
    finally:
        await storage.close()


def _config(*, slots: int = 2, ttl: float = 60.0) -> PoolConfig:
    return PoolConfig(kind="v2test", max_slots=slots, lease_ttl=ttl)


async def _row(storage, pool: str, instance_id: str) -> dict[str, Any]:
    sql = (
        "SELECT * FROM control_instances WHERE pool = %s AND instance_id = %s"
    )
    params = (pool, instance_id)
    if isinstance(storage, SqliteStorage):
        row = storage._conn.execute(sql.replace("%s", "?"), params).fetchone()
        return dict(row) if row is not None else {}
    async with storage._conn.cursor(storage._dict_cursor()) as cur:
        await cur.execute(sql, params)
        return dict(await cur.fetchone() or {})


def test_config_snapshot_is_canonical_hashed_and_tamper_checked():
    config = _config(ttl=90)
    config.meta = {"z": [1, {"b": 2, "a": 1}], "a": "值"}
    encoded = serialize_pool_config(config)
    assert encoded == serialize_pool_config(config)
    assert json.loads(encoded)["kind"] == "v2test"
    assert len(pool_config_hash(config)) == 64
    assert deserialize_pool_config(encoded).to_dict() == config.to_dict()
    with pytest.raises(BadConfig, match="hash"):
        deserialize_pool_config(encoded, expected_hash="0" * 64)
    with pytest.raises(BadConfig, match="JSON"):
        serialize_pool_config(_config().with_overrides(meta={"bad": object()}))


async def test_draft_publish_cas_and_status_lifecycle(control):
    store, pool, _, _ = control
    adapter = V2Adapter()
    first = await store.create_draft(pool, _config(), created_by="alice", adapter=adapter)
    assert first.status == "draft" and first.base_version is None
    assert first.config_hash == pool_config_hash(first.config)
    assert first.adapter_manifest_id == adapter.manifest().manifest_id
    assert await store.current(pool) is None
    head = await store.head(pool)
    assert head is not None and head["current_version"] == 0
    assert head["target_version"] == first.version and head["status"] == "draft"

    published = await store.publish(
        pool, first.version, expected_current_version=0, adapter=adapter
    )
    assert published.current_version == 1
    assert (await store.version(pool, 1)).status == "published"
    with pytest.raises(FrozenInstanceError):
        first.status = "published"  # type: ignore[misc]

    # Identical content is idempotent and cannot retarget or mutate version 1.
    replay = await store.create_draft(pool, _config(), created_by="bob", adapter=adapter)
    assert replay.version == first.version
    assert replay.config_json == first.config_json
    assert replay.config_hash == first.config_hash
    assert replay.status == "published"
    assert (await store.head(pool))["target_version"] == 1

    second = await store.create_draft(
        pool, _config(slots=4), created_by="bob", adapter=adapter
    )
    assert second.version == 2 and second.base_version == 1
    assert (await store.current(pool)).current_version == 1
    with pytest.raises(VersionConflict):
        await store.publish(pool, 2, expected_current_version=0, adapter=adapter)
    current = await store.publish(
        pool, 2, expected_current_version=1, adapter=adapter
    )
    assert current.current_version == 2
    assert (await store.version(pool, 1)).status == "superseded"
    assert (await store.version(pool, 2)).published_at is not None
    assert await store.publish(
        pool, 2, expected_current_version=2, adapter=adapter
    ) == current
    with pytest.raises(VersionConflict):
        await store.publish(pool, 2, expected_current_version=1, adapter=adapter)


async def test_same_config_can_roll_to_a_compatible_adapter_version(control):
    store, pool, _, _ = control
    old_adapter = V2Adapter()
    first = await store.create_draft(
        pool, _config(), created_by="a", adapter=old_adapter
    )
    await store.publish(pool, first.version, expected_current_version=0, adapter=old_adapter)

    next_adapter = V2Adapter()
    next_adapter.adapter_version = "1.2.4"
    next_adapter.artifact_hash = "c" * 64
    second = await store.create_draft(
        pool, _config(), created_by="b", adapter=next_adapter
    )
    assert second.version == 2
    assert second.config_hash == first.config_hash
    assert second.adapter_manifest_id != first.adapter_manifest_id
    snapshot = await store.publish(
        pool, second.version, expected_current_version=1, adapter=next_adapter
    )

    poller = ConfigPoller(store, pool, "rolling-instance", adapter=old_adapter)
    applied = await poller.poll_and_apply(lambda _: asyncio.sleep(0))
    assert applied == snapshot
    assert applied.current_version == 2


async def test_authoritative_read_rejects_modified_snapshot(control):
    store, pool, storage, _ = control
    adapter = V2Adapter()
    draft = await store.create_draft(pool, _config(), created_by="a", adapter=adapter)
    await store.publish(pool, draft.version, expected_current_version=0, adapter=adapter)
    tampered = draft.config_json.replace('"max_slots":2', '"max_slots":9')
    assert tampered != draft.config_json
    sql = "UPDATE pool_config_versions SET config_json = %s WHERE pool = %s"
    params = (tampered, pool)
    if isinstance(storage, SqliteStorage):
        storage._conn.execute(sql.replace("%s", "?"), params)
        storage._conn.commit()
    else:
        async with storage._conn.cursor() as cur:
            await cur.execute(sql, params)
    with pytest.raises(BadConfig, match="hash"):
        await store.current(pool)


async def test_only_one_concurrent_head_cas_can_win(control):
    store, pool, _, _ = control
    adapter = V2Adapter()
    one = await store.create_draft(pool, _config(), created_by="a", adapter=adapter)
    await store.publish(pool, one.version, expected_current_version=0, adapter=adapter)
    left = await store.create_draft(
        pool, _config(slots=3), created_by="a", adapter=adapter
    )
    right = await store.create_draft(
        pool, _config(slots=4), created_by="b", adapter=adapter
    )
    outcomes = await asyncio.gather(
        store.publish(pool, left.version, expected_current_version=1, adapter=adapter),
        store.publish(pool, right.version, expected_current_version=1, adapter=adapter),
        return_exceptions=True,
    )
    assert sum(not isinstance(item, Exception) for item in outcomes) == 1
    assert sum(isinstance(item, (BadConfig, VersionConflict)) for item in outcomes) == 1


async def test_poll_hints_are_untrusted_and_applies_are_monotonic(control):
    store, pool, storage, coordination = control
    adapter = V2Adapter()
    one = await store.create_draft(pool, _config(), created_by="a", adapter=adapter)
    await store.publish(pool, one.version, expected_current_version=0, adapter=adapter)
    poller = ConfigPoller(store, pool, "instance-a", adapter=adapter)
    assert DEFAULT_POLL_INTERVAL == 5.0
    assert 4.5 <= poller.next_delay() <= DEFAULT_POLL_INTERVAL

    # A forged future hint neither authorizes a version nor bypasses SQL.
    snapshot = await poller.poll_once(hint_version=999)
    assert snapshot is not None and snapshot.current_version == 1
    await poller.acknowledge(snapshot)
    assert await poller.poll_once(hint_version=1) is None

    two = await store.create_draft(
        pool, _config(slots=7), created_by="b", adapter=adapter
    )
    await store.publish(pool, two.version, expected_current_version=1, adapter=adapter)
    applied: list[int] = []

    async def apply(item) -> None:
        applied.append(item.current_version)

    # An older duplicate hint still discovers the newer database head.
    result = await poller.poll_and_apply(apply, hint_version=1)
    assert result is not None and result.current_version == 2
    assert await poller.poll_and_apply(apply, hint_version=2) is None
    assert applied == [2]
    assert not await store.record_applied(pool, "instance-a", 1)
    row = await _row(storage, pool, "instance-a")
    assert row["config_version"] == 2
    assert row["adapter_manifest_id"] == adapter.manifest().manifest_id

    assert coordination.messages
    for _, channel, message in coordination.messages:
        assert channel == "config"
        assert set(message) == {"pool", "version", "config_hash"}
        assert "config" not in message and "config_json" not in message

    with pytest.raises(BadConfig, match="requires a local ResourceAdapter"):
        await ConfigPoller(store, pool, "unsafe-instance").poll_once(hint_version=2)


async def test_failed_redis_hint_does_not_roll_back_publication(control):
    store, pool, _, coordination = control
    coordination.fail = True
    adapter = V2Adapter()
    draft = await store.create_draft(pool, _config(), created_by="a", adapter=adapter)
    snapshot = await store.publish(
        pool, draft.version, expected_current_version=0, adapter=adapter
    )
    assert snapshot.current_version == 1
    assert (await store.current(pool)).current_version == 1


async def test_wake_poll_loop_applies_without_waiting_for_fallback(control):
    store, pool, _, _ = control
    adapter = V2Adapter()
    draft = await store.create_draft(pool, _config(), created_by="a", adapter=adapter)
    await store.publish(pool, draft.version, expected_current_version=0, adapter=adapter)
    poller = ConfigPoller(store, pool, "instance-a", adapter=adapter)
    applied = asyncio.Event()

    async def apply(snapshot) -> None:
        applied.set()

    task = poller.start(apply)
    try:
        await asyncio.wait_for(applied.wait(), timeout=1)
        second = await store.create_draft(
            pool, _config(slots=5), created_by="b", adapter=adapter
        )
        await store.publish(pool, second.version, expected_current_version=1, adapter=adapter)
        applied.clear()
        poller.wake()
        await asyncio.wait_for(
            _wait_for_version(poller, 2),
            timeout=1,
        )
    finally:
        await poller.stop()
    assert task.done()


async def _wait_for_version(poller: ConfigPoller, version: int) -> None:
    while poller.applied_version < version:
        await asyncio.sleep(0.005)


def test_local_manifest_validation_fails_closed():
    adapter = V2Adapter()
    manifest = adapter.manifest()
    validate_manifest(manifest)
    validate_local_manifest(manifest, adapter, kernel_version="0.7.0")
    with pytest.raises(BadConfig, match="manifest.version"):
        validate_local_manifest(LegacyAdapter().manifest(), LegacyAdapter())
    with pytest.raises(BadConfig, match="capabilit"):
        missing = MissingCapabilitiesAdapter()
        validate_local_manifest(missing.manifest(), missing)
    with pytest.raises(BadConfig, match="does not match"):
        validate_local_manifest(
            AdapterManifest(
                kind=manifest.kind,
                version=manifest.version,
                artifact_hash="c" * 64,
                schema_hash=manifest.schema_hash,
                protocol_version=2,
                capabilities=manifest.capabilities,
                min_kernel=manifest.min_kernel,
                max_kernel=manifest.max_kernel,
                class_path=manifest.class_path,
            ),
            adapter,
        )
    with pytest.raises(BadConfig, match="newer"):
        validate_local_manifest(manifest, adapter, kernel_version="0.5.9")

    unsafe = UnsafeFlagsAdapter()
    with pytest.raises(BadConfig, match="explicitly declare"):
        validate_local_manifest(unsafe.manifest(), unsafe)

    no_hook = NoHookAdapter()
    with pytest.raises(BadConfig, match="override on_control_event"):
        validate_local_manifest(no_hook.manifest(), no_hook)

    reordered = AdapterManifest(
        kind=manifest.kind,
        version=manifest.version,
        artifact_hash=manifest.artifact_hash,
        schema_hash=manifest.schema_hash,
        protocol_version=manifest.protocol_version,
        capabilities=tuple(reversed(manifest.capabilities)),
        min_kernel=manifest.min_kernel,
        max_kernel=manifest.max_kernel,
        class_path=manifest.class_path,
    )
    assert reordered.manifest_id == manifest.manifest_id


async def test_default_v2_hook_rejects_and_manifest_registration_is_idempotent(control):
    store, pool, _, _ = control
    adapter = V2Adapter()
    manifest = adapter.manifest()
    assert await store.register_manifest(manifest, adapter=adapter) == manifest
    assert await store.register_manifest(manifest, adapter=adapter) == manifest
    assert await store.get_manifest(manifest.manifest_id) == manifest
    assert (await store.get_manifest(manifest.manifest_id)).class_path == V2Adapter.class_path
    with pytest.raises(BadConfig, match="manifest.version"):
        await store.register_manifest(LegacyAdapter().manifest(), adapter=LegacyAdapter())
    event = ControlEvent(
        event_id="event",
        pool=pool,
        type="lease_prepared",
        aggregate_version=1,
        rid="r1",
        intent_id="intent",
        fence=1,
        owner_generation=0,
        config_version=1,
        payload_json="{}",
    )
    with pytest.raises(BadConfig, match="does not support"):
        await LegacyAdapter().on_control_event(event)


def test_ui_pool_specs_include_config_fingerprint():
    config = _config()
    pool = SimpleNamespace(
        cfg=config,
        profile=None,
        _config_version=3,
        _adapter_manifest_id="d" * 64,
    )
    [entry] = _pool_specs(SimpleNamespace(pools={"p": pool}))
    assert entry["config_hash"] == pool_config_hash(config)
    assert entry["config_version"] == 3
    assert entry["adapter_manifest_id"] == "d" * 64
