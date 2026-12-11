from __future__ import annotations

import pytest

from purser.backends.sqlite import SqliteStorage
from purser.control.contracts import CONTROL_PROTOCOL_VERSION, SCHEMA_VERSION
from purser.control.migrations import MIGRATIONS
from purser.control.readiness import ReadinessChecker
from purser.crypto import SecretCodec
from purser.errors import BackendUnavailable, SchemaMismatch


def _storage(path: str) -> SqliteStorage:
    return SqliteStorage(path=path, codec=SecretCodec(b"k" * 32))


async def test_sqlite_control_migration_is_idempotent(tmp_path):
    path = str(tmp_path / "control.sqlite")
    storage = _storage(path)
    assert storage.control_plane_version == CONTROL_PROTOCOL_VERSION
    assert storage._conn.execute(
        "SELECT COUNT(*) FROM schema_migrations WHERE backend = 'sqlite'"
    ).fetchone()[0] == len(MIGRATIONS)
    assert storage._conn.execute(
        "SELECT MAX(version) FROM schema_migrations WHERE backend = 'sqlite'"
    ).fetchone()[0] == SCHEMA_VERSION
    assert storage._conn.execute(
        "SELECT allocation_seq FROM resources LIMIT 1"
    ).fetchall() == []
    await storage.close()

    reopened = _storage(path)
    assert reopened._conn.execute(
        "SELECT COUNT(*) FROM schema_migrations WHERE backend = 'sqlite'"
    ).fetchone()[0] == len(MIGRATIONS)
    await reopened.close()


async def test_sqlite_migration_rejects_checksum_drift(tmp_path):
    path = str(tmp_path / "control.sqlite")
    storage = _storage(path)
    storage._conn.execute(
        "UPDATE schema_migrations SET checksum = ? WHERE backend = 'sqlite'",
        ("0" * 64,),
    )
    storage._conn.commit()
    await storage.close()

    with pytest.raises(SchemaMismatch):
        _storage(path)


async def test_sqlite_migration_upgrades_existing_v1_tables(tmp_path):
    path = str(tmp_path / "control.sqlite")
    storage = _storage(path)
    storage._conn.execute("ALTER TABLE resources DROP COLUMN allocation_seq")
    storage._conn.execute("ALTER TABLE pool_bindings DROP COLUMN protocol_version")
    storage._conn.execute("DELETE FROM schema_migrations")
    storage._conn.commit()
    await storage.close()

    upgraded = _storage(path)
    columns = {
        str(row[1])
        for row in upgraded._conn.execute("PRAGMA table_info(resources)")
    }
    binding_columns = {
        str(row[1])
        for row in upgraded._conn.execute("PRAGMA table_info(pool_bindings)")
    }
    assert "allocation_seq" in columns
    assert "protocol_version" in binding_columns
    assert upgraded._conn.execute(
        "SELECT protocol_version FROM pool_bindings LIMIT 1"
    ).fetchall() == []
    await upgraded.close()


async def test_readiness_without_pools_is_ready():
    from purser import Purser

    ps = Purser(maintenance_enabled=False)
    await ps.start()
    try:
        report = await ReadinessChecker(ps).check(force=True)
    finally:
        await ps.close()
    assert report["status"] == "ready"
    assert {item["name"] for item in report["checks"]} == {
        "process",
        "storage",
        "coordination",
    }


async def test_readiness_reports_coordination_failure(purser, make_pool, monkeypatch):
    pool = (await make_pool())

    async def fail() -> bool:
        raise BackendUnavailable("injected coordination outage")

    monkeypatch.setattr(pool._coordination, "ping", fail)
    report = await ReadinessChecker(purser).check(force=True)
    assert report["status"] == "not_ready"
    check = next(
        item
        for item in report["checks"]
        if item["name"].startswith("coordination.")
    )
    assert check["status"] == "error"
    assert "injected coordination outage" in check["detail"]["error"]


async def test_sqlite_readiness_records_instance_heartbeat(purser, make_pool):
    pool = (await make_pool())
    await pool._ensure_started("readiness")
    if not isinstance(pool.storage, SqliteStorage):
        pytest.skip("SQLite-only heartbeat assertion")
    report = await ReadinessChecker(purser).check(force=True)
    assert report["status"] == "ready", report
    row = pool.storage._conn.execute(
        "SELECT status, config_version FROM control_instances "
        "WHERE pool = ? AND instance_id = ?",
        (pool.name, purser.instance_id),
    ).fetchone()
    assert row is not None
    assert row[0] == "ready"
    assert row[1] == 0


async def test_sqlite_control_tables_include_global_event_sequence():
    storage = _storage(":memory:")
    try:
        row = storage._conn.execute(
            "SELECT sql FROM sqlite_master WHERE name = 'pool_events'"
        ).fetchone()
        assert "AUTOINCREMENT" in row[0]
        assert storage._conn.execute(
            "SELECT COUNT(*) FROM operation_intents"
        ).fetchone()[0] == 0
    finally:
        await storage.close()
