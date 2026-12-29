from __future__ import annotations

import asyncio
import uuid
from dataclasses import replace
from types import SimpleNamespace

import pytest
from test_control_config import (
    LegacyAdapter,
    V2Adapter,
    _config,
)

from purser.backends.sqlite import SqliteStorage
from purser.control.config import (
    ConfigPoller,
    ConfigStore,
    _manifest,
    validate_adapter_class_path,
    validate_compatible_manifest,
    validate_local_manifest,
    validate_manifest,
)
from purser.errors import BadConfig, VersionConflict

pytest_plugins = ["test_control_config"]


class VersionBumpAdapter(V2Adapter):
    adapter_version = "1.2.4"


class CollisionAdapter(V2Adapter):
    pass


class UnregisteredAdapter(V2Adapter):
    adapter_version = "9.9.9"
    artifact_hash = "9" * 64
    schema_hash = "8" * 64


class PeerAdapter(V2Adapter):
    adapter_version = "2.0.0"
    artifact_hash = "7" * 64


class ManifestConflictA(V2Adapter):
    adapter_version = "8.8.8"
    artifact_hash = "1" * 64
    schema_hash = "2" * 64


class ManifestConflictB(V2Adapter):
    adapter_version = "8.8.8"
    artifact_hash = "1" * 64
    schema_hash = "2" * 64


class ManifestConflictBump(V2Adapter):
    adapter_version = "8.8.9"
    artifact_hash = "1" * 64
    schema_hash = "2" * 64


async def _exec(storage, sql: str, params=()) -> None:
    if isinstance(storage, SqliteStorage):
        storage._conn.execute(sql.replace("%s", "?"), params)
        storage._conn.commit()
        return
    async with storage._conn.cursor() as cur:
        await cur.execute(sql, params)


def test_manifest_validation_rejects_malformed_shapes() -> None:
    base = V2Adapter().manifest()
    cases = [
        (object(), "AdapterManifest"),
        (replace(base, kind=""), "manifest.kind"),
        (replace(base, kind="k" * 65), "at most 64"),
        (replace(base, version="1.2"), "semantic version"),
        (replace(base, class_path="nodot"), "dotted"),
        (replace(base, class_path=""), "manifest.class_path"),
        (replace(base, artifact_hash="A" * 64), "artifact_hash"),
        (replace(base, schema_hash="x"), "schema_hash"),
        (replace(base, protocol_version=3), "protocol_version"),
        (replace(base, protocol_version=True), "protocol_version"),
        (replace(base, capabilities=("",)), "capabilities"),
        (replace(base, capabilities=("a", "a")), "duplicates"),
        (replace(base, status="dead"), "status"),
        (replace(base, status="retired"), "retired"),
        (replace(base, min_kernel="bad"), "min_kernel"),
        (replace(base, max_kernel="bad"), "max_kernel"),
        (replace(base, min_kernel="0.9.0", max_kernel="0.7.0"), "min_kernel must not exceed"),
    ]
    for manifest, message in cases:
        with pytest.raises(BadConfig, match=message):
            validate_manifest(manifest)  # type: ignore[arg-type]
    validate_manifest(replace(base, status="retired"), require_active=False)


def test_local_manifest_and_class_path_fail_closed() -> None:
    adapter = V2Adapter()
    manifest = adapter.manifest()
    with pytest.raises(BadConfig, match="adapter must be a ResourceAdapter"):
        validate_local_manifest(manifest, object())  # type: ignore[arg-type]
    with pytest.raises(BadConfig, match="kernel_version"):
        validate_local_manifest(manifest, adapter, kernel_version="bad")
    with pytest.raises(BadConfig, match="does not support"):
        validate_local_manifest(manifest, adapter, kernel_version="1.0.0")

    with pytest.raises(BadConfig, match="dotted class path"):
        validate_adapter_class_path("bad path")
    with pytest.raises(BadConfig, match="not importable"):
        validate_adapter_class_path("no_such_pkg_xyz.mod.Cls")
    with pytest.raises(BadConfig, match="not importable"):
        validate_adapter_class_path("purser.adapters.base.NoSuchClass")
    with pytest.raises(BadConfig, match="not a ResourceAdapter"):
        validate_adapter_class_path("builtins.str")
    with pytest.raises(BadConfig, match="does not match"):
        validate_adapter_class_path(V2Adapter.class_path, LegacyAdapter())
    assert validate_adapter_class_path(V2Adapter.class_path, adapter) is V2Adapter


def test_compatible_manifest_rejects_identity_drift() -> None:
    adapter = V2Adapter()
    local = adapter.manifest()
    validate_compatible_manifest(local, adapter)

    missing = replace(local, capabilities=("control_v2",))
    with pytest.raises(BadConfig, match="lacks capability"):
        validate_compatible_manifest(missing, adapter)
    with pytest.raises(BadConfig, match="kind does not match"):
        validate_compatible_manifest(replace(local, kind="other"), adapter)
    with pytest.raises(BadConfig, match="schema is incompatible"):
        validate_compatible_manifest(replace(local, schema_hash="c" * 64), adapter)
    extra = replace(local, capabilities=local.capabilities + ("extra",))
    with pytest.raises(BadConfig, match="loaded adapter lacks capability"):
        validate_compatible_manifest(extra, adapter)


def test_stored_manifest_rejects_corrupt_capabilities_json() -> None:
    row = {
        "kind": "v2test",
        "version": "1.2.3",
        "artifact_hash": "a" * 64,
        "schema_hash": "b" * 64,
        "protocol_version": 2,
        "capabilities_json": "not-json",
        "min_kernel": "0.7.0",
        "max_kernel": "0.9.1",
        "status": "active",
        "class_path": V2Adapter.class_path,
        "created_at": 1.0,
    }
    with pytest.raises(BadConfig, match="invalid JSON"):
        _manifest(row)
    with pytest.raises(BadConfig, match="string array"):
        _manifest({**row, "capabilities_json": '{"a": 1}'})
    with pytest.raises(BadConfig, match="string array"):
        _manifest({**row, "capabilities_json": "[1]"})


async def test_config_snapshot_rejects_inconsistent_shapes(control) -> None:
    store, pool, _, _ = control
    adapter = V2Adapter()
    draft = await store.create_draft(pool, _config(), created_by="a", adapter=adapter)
    snap = await store.publish(pool, draft.version, expected_current_version=0, adapter=adapter)
    assert snap.version.to_view()["pool"] == pool

    with pytest.raises(BadConfig, match="identity"):
        replace(snap, head={**snap.head, "pool": pool + "-x"})
    with pytest.raises(BadConfig, match="published version"):
        replace(snap, version=replace(snap.version, status="draft"))
    with pytest.raises(BadConfig, match="publication timestamp"):
        replace(snap, version=replace(snap.version, published_at=None))
    with pytest.raises(BadConfig, match="adapter manifests"):
        replace(snap, head={**snap.head, "adapter_manifest_id": "0" * 64})
    with pytest.raises(BadConfig, match="kind does not match"):
        replace(snap, head={**snap.head, "kind": "other"})
    with pytest.raises(BadConfig, match="requires an adapter manifest"):
        replace(
            snap,
            head={**snap.head, "adapter_manifest_id": None},
            version=replace(snap.version, adapter_manifest_id=None),
        )
    with pytest.raises(BadConfig, match="missing adapter manifest"):
        replace(snap, manifest=None)
    other = replace(snap.manifest, version="1.2.4", artifact_hash="c" * 64)
    with pytest.raises(BadConfig, match="identity does not match"):
        replace(snap, manifest=other)
    other_kind = replace(snap.manifest, kind="other-kind")
    with pytest.raises(BadConfig, match="manifest kind does not match"):
        replace(
            snap,
            head={**snap.head, "adapter_manifest_id": other_kind.manifest_id},
            version=replace(snap.version, adapter_manifest_id=other_kind.manifest_id),
            manifest=other_kind,
        )


def test_poller_rejects_invalid_timing_and_version() -> None:
    bad_kwargs = [
        {"interval": 0},
        {"interval": -1},
        {"interval": float("nan")},
        {"interval": True},
        {"jitter": -0.1},
        {"jitter": 2.0, "interval": 1.0},
        {"jitter": float("inf")},
    ]
    for kwargs in bad_kwargs:
        with pytest.raises(BadConfig, match="poll interval"):
            ConfigPoller(object(), "p", "i", **kwargs)
    with pytest.raises(BadConfig, match="applied_version"):
        ConfigPoller(object(), "p", "i", applied_version=-1)
    with pytest.raises(BadConfig, match="applied_version"):
        ConfigPoller(object(), "p", "i", applied_version=True)


async def test_store_rejects_bad_inputs_and_unbound_pools(control) -> None:
    store, pool, storage, _ = control
    adapter = V2Adapter()
    with pytest.raises(BadConfig, match="SQLite or MySQL"):
        ConfigStore(object())
    with pytest.raises(BadConfig, match="non-empty"):
        await store.create_draft(" ", _config(), created_by="a")
    with pytest.raises(BadConfig, match="at most 64"):
        await store.create_draft("x" * 65, _config(), created_by="a")
    with pytest.raises(BadConfig, match="created_by"):
        await store.create_draft(pool, _config(), created_by=" ")
    with pytest.raises(BadConfig, match="PoolConfig"):
        await store.create_draft(pool, object(), created_by="a")
    with pytest.raises(BadConfig, match="not both"):
        await store.create_draft(
            pool, _config(), created_by="a", adapter=adapter, manifest_id="0" * 64
        )
    with pytest.raises(BadConfig, match="manifest_id"):
        await store.get_manifest("UPPER")
    assert await store.get_manifest("0" * 64) is None
    unknown = f"unbound-{uuid.uuid4().hex}"
    with pytest.raises(BadConfig, match="not bound"):
        await store.create_draft(unknown, _config(), created_by="a", adapter=adapter)
    with pytest.raises(BadConfig, match="unknown adapter manifest"):
        await store.create_draft(
            pool, _config(), created_by="a", manifest_id="0" * 64
        )
    await _exec(
        storage,
        "UPDATE pool_bindings SET protocol_version = %s WHERE pool = %s",
        (1, pool),
    )
    with pytest.raises(BadConfig, match="enable control-plane v2 first"):
        await store.create_draft(pool, _config(), created_by="a", adapter=adapter)


async def test_register_manifest_conflicts(control) -> None:
    store, _, _, _ = control
    first = ManifestConflictA()
    await store.register_manifest(first.manifest(), adapter=first)
    peer = ManifestConflictB()
    with pytest.raises(BadConfig, match="identity conflicts"):
        await store.register_manifest(peer.manifest(), adapter=peer)
    bump = ManifestConflictBump()
    with pytest.raises(BadConfig, match="already registered"):
        await store.register_manifest(bump.manifest(), adapter=bump)


async def test_snapshot_reports_corrupt_head_and_manifest(control) -> None:
    store, pool, storage, _ = control
    adapter = V2Adapter()
    draft = await store.create_draft(pool, _config(), created_by="a", adapter=adapter)
    await store.publish(pool, draft.version, expected_current_version=0, adapter=adapter)

    await _exec(
        storage,
        "UPDATE pool_config_heads SET current_version = %s WHERE pool = %s",
        (99, pool),
    )
    with pytest.raises(BadConfig, match="missing version"):
        await store.current(pool)
    await _exec(
        storage,
        "UPDATE pool_config_heads SET current_version = %s WHERE pool = %s",
        (draft.version, pool),
    )

    await _exec(
        storage,
        "UPDATE pool_config_versions SET status = %s WHERE pool = %s AND version = %s",
        ("draft", pool, draft.version),
    )
    with pytest.raises(BadConfig, match="does not reference a published version"):
        await store.current(pool)
    await _exec(
        storage,
        "UPDATE pool_config_versions SET status = %s WHERE pool = %s AND version = %s",
        ("published", pool, draft.version),
    )

    await _exec(
        storage,
        "UPDATE pool_config_heads SET kind = %s WHERE pool = %s",
        ("other-kind", pool),
    )
    with pytest.raises(BadConfig, match="kind does not match"):
        await store.current(pool)
    await _exec(
        storage,
        "UPDATE pool_config_heads SET kind = %s WHERE pool = %s",
        ("v2test", pool),
    )

    missing_id = "f" * 64
    await _exec(
        storage,
        "UPDATE pool_config_versions SET adapter_manifest_id = %s "
        "WHERE pool = %s AND version = %s",
        (missing_id, pool, draft.version),
    )
    await _exec(
        storage,
        "UPDATE pool_config_heads SET adapter_manifest_id = %s WHERE pool = %s",
        (missing_id, pool),
    )
    with pytest.raises(BadConfig, match="missing adapter manifest"):
        await store.current(pool)


async def test_create_draft_rejects_kind_change(control) -> None:
    from purser.config import PoolConfig

    store, pool, _, _ = control
    await store.create_draft(pool, _config(), created_by="a")
    other = PoolConfig(kind="other-kind", max_slots=2, lease_ttl=60.0)
    with pytest.raises(BadConfig, match="bound to kind"):
        await store.create_draft(pool, other, created_by="a")


async def test_publish_rejects_invalid_state_transitions(control) -> None:
    store, pool, storage, _ = control
    adapter = V2Adapter()
    with pytest.raises(BadConfig, match="positive integer"):
        await store.publish(pool, 0, expected_current_version=0)
    with pytest.raises(BadConfig, match="non-negative integer"):
        await store.publish(pool, 1, expected_current_version=-1)
    with pytest.raises(BadConfig, match="no config draft"):
        await store.publish(pool, 1, expected_current_version=0)
    draft = await store.create_draft(pool, _config(), created_by="a", adapter=adapter)
    with pytest.raises(BadConfig, match="does not exist"):
        await store.publish(pool, 99, expected_current_version=0)

    await _exec(
        storage,
        "UPDATE pool_config_versions SET status = %s WHERE pool = %s AND version = %s",
        ("superseded", pool, draft.version),
    )
    with pytest.raises(BadConfig, match="only draft config versions"):
        await store.publish(pool, draft.version, expected_current_version=0)
    await _exec(
        storage,
        "UPDATE pool_config_versions SET status = %s WHERE pool = %s AND version = %s",
        ("draft", pool, draft.version),
    )

    await _exec(
        storage,
        "UPDATE pool_config_versions SET base_version = %s WHERE pool = %s AND version = %s",
        (5, pool, draft.version),
    )
    with pytest.raises(VersionConflict, match="draft base version"):
        await store.publish(pool, draft.version, expected_current_version=0)
    await _exec(
        storage,
        "UPDATE pool_config_versions SET base_version = NULL "
        "WHERE pool = %s AND version = %s",
        (pool, draft.version),
    )

    await _exec(
        storage,
        "UPDATE pool_config_versions SET adapter_manifest_id = %s "
        "WHERE pool = %s AND version = %s",
        ("e" * 64, pool, draft.version),
    )
    with pytest.raises(BadConfig, match="missing adapter manifest"):
        await store.publish(pool, draft.version, expected_current_version=0)
    await _exec(
        storage,
        "UPDATE pool_config_versions SET adapter_manifest_id = %s "
        "WHERE pool = %s AND version = %s",
        (draft.adapter_manifest_id, pool, draft.version),
    )
    snap = await store.publish(pool, draft.version, expected_current_version=0)
    assert snap.current_version == draft.version


async def test_publish_validates_adapter_identity_and_hint(control) -> None:
    store, pool, storage, _ = control
    with pytest.raises(BadConfig, match="not registered"):
        await store.publish(
            pool, 1, expected_current_version=0, adapter=UnregisteredAdapter()
        )
    adapter = V2Adapter()
    draft = await store.create_draft(pool, _config(), created_by="a", adapter=adapter)
    peer = PeerAdapter()
    await store.register_manifest(peer.manifest(), adapter=peer)
    with pytest.raises(BadConfig, match="different adapter manifest"):
        await store.publish(
            pool, draft.version, expected_current_version=0, adapter=peer
        )

    plain = ConfigStore(storage)
    snap = await plain.publish(
        pool, draft.version, expected_current_version=0, adapter=adapter
    )
    assert snap.current_version == draft.version


async def test_record_applied_rejects_inconsistent_acknowledgements(control) -> None:
    store, pool, storage, _ = control
    with pytest.raises(BadConfig, match="non-empty"):
        await store.record_applied(pool, " ", 0)
    for bad_version in (-1, True, "1"):
        with pytest.raises(BadConfig, match="non-negative integer"):
            await store.record_applied(pool, "i", bad_version)  # type: ignore[arg-type]
    with pytest.raises(BadConfig, match="invalid control instance status"):
        await store.record_applied(pool, "i", 0, status="bogus")  # type: ignore[arg-type]
    with pytest.raises(BadConfig, match="manifest_id"):
        await store.record_applied(pool, "i", 0, manifest_id="short")
    with pytest.raises(BadConfig, match="no config head"):
        await store.record_applied(f"nohead-{uuid.uuid4().hex}", "i", 0)

    draft = await store.create_draft(pool, _config(), created_by="a")
    with pytest.raises(BadConfig, match="newer than the head"):
        await store.record_applied(pool, "i", 2)
    assert await store.record_applied(pool, "i", 0) is True

    await _exec(
        storage,
        "UPDATE pool_config_heads SET current_version = %s WHERE pool = %s",
        (50, pool),
    )
    with pytest.raises(BadConfig, match="config version does not exist"):
        await store.record_applied(pool, "i", 10)
    await _exec(
        storage,
        "UPDATE pool_config_heads SET current_version = %s WHERE pool = %s",
        (1, pool),
    )

    with pytest.raises(BadConfig, match="only published config versions"):
        await store.record_applied(pool, "i", draft.version)
    await _exec(
        storage,
        "UPDATE pool_config_versions SET status = %s, published_at = %s "
        "WHERE pool = %s AND version = %s",
        ("published", 1.0, pool, draft.version),
    )
    with pytest.raises(BadConfig, match="wrong adapter manifest"):
        await store.record_applied(
            pool, "i", draft.version, manifest_id="0" * 64
        )
    assert await store.record_applied(pool, "i", draft.version) is True


async def test_poller_acknowledge_pool_and_run_error_paths(control) -> None:
    store, pool, _, _ = control
    adapter = V2Adapter()
    draft = await store.create_draft(pool, _config(), created_by="a", adapter=adapter)
    await store.publish(pool, draft.version, expected_current_version=0, adapter=adapter)
    poller = ConfigPoller(store, pool, "p1", interval=5.0, jitter=0, adapter=adapter)
    with pytest.raises(BadConfig, match="another pool"):
        await poller.acknowledge(SimpleNamespace(head={"pool": "other"}))
    poller._validate_snapshot(SimpleNamespace(manifest=None))

    attempts = 0
    failed = asyncio.Event()
    applied = asyncio.Event()

    async def apply(snapshot) -> None:
        nonlocal attempts
        attempts += 1
        if attempts == 1:
            failed.set()
            raise RuntimeError("transient apply failure")
        applied.set()

    task = poller.start(apply)
    try:
        with pytest.raises(BadConfig, match="already running"):
            poller.start(apply)
        await asyncio.wait_for(failed.wait(), timeout=2)
        poller.wake()
        await asyncio.wait_for(applied.wait(), timeout=2)
        for _ in range(200):
            if poller.applied_version == draft.version:
                break
            await asyncio.sleep(0.01)
    finally:
        await poller.stop()
    assert task.done() and attempts >= 2
    assert poller.applied_version == draft.version

    cancelling = ConfigPoller(
        store, pool, "p2", interval=0.01, jitter=0, adapter=adapter
    )
    started = asyncio.Event()

    async def forever(snapshot) -> None:
        started.set()
        await asyncio.Event().wait()

    task2 = cancelling.start(forever)
    try:
        await asyncio.wait_for(started.wait(), timeout=2)
    finally:
        await cancelling.stop()
    assert task2.done()
