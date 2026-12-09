from __future__ import annotations

import time

import pytest

from purser.backends.sqlite import SqliteStorage
from purser.control.reporting import ControlSql
from purser.control.retention import RetentionService

DAY = 86400


@pytest.fixture
async def storage(tmp_path):
    backend = SqliteStorage(path=str(tmp_path / "retention.db"))
    yield backend
    await backend.close()


async def _intent(storage, ident, status, finished_at):
    async with ControlSql(storage).transaction(write=True) as tx:
        await tx.execute(
            "INSERT INTO operation_intents "
            "(id, pool, operation, idem_key, request_hash, request_json, status, "
            "owner_id, lease_until, next_attempt_at, created_at, updated_at, finished_at) "
            "VALUES (?, 'p', 'acquire', ?, 'hash', '{}', ?, 'owner', 0, 0, ?, ?, ?)",
            (ident, ident, status, finished_at, finished_at, finished_at),
        )


async def _holding(storage, token, status, released_at, consumer=None):
    async with ControlSql(storage).transaction(write=True) as tx:
        await tx.execute(
            "INSERT INTO consumer_holdings "
            "(pool, rid, token, consumer, slots, status, started_at, expires_at, "
            "heartbeat_at, intent_id, resource_fence, released_at) "
            "VALUES ('p', 'r', ?, ?, 1, ?, 1, 2, 1, 'intent', 1, ?)",
            (token, consumer, status, released_at),
        )


async def _fact(storage, ident, released_at, rolled_up):
    async with ControlSql(storage).transaction(write=True) as tx:
        await tx.execute(
            "INSERT INTO usage_facts "
            "(id, pool, token, kind, rid, outcome, used, slots, started_at, "
            "released_at, duration_ms, intent_id, rolled_up_at) "
            "VALUES (?, 'p', ?, 'fake', 'r', 'ok', 1, 1, ?, ?, 1, 'intent', ?)",
            (ident, ident, released_at, released_at, rolled_up),
        )


async def _ids(storage, table, column="id"):
    async with ControlSql(storage).transaction() as tx:
        rows = await tx.fetch_all(f"SELECT {column} FROM {table} ORDER BY {column}")
    return [row[column] for row in rows]


async def test_retention_preserves_live_records_and_batches_terminal_rows(storage):
    now = 2_000_000_000.0
    old = now - 8 * DAY
    await _intent(storage, "done", "succeeded", old)
    await _intent(storage, "live", "dispatched", old)
    await _holding(storage, "done", "released", old, "alice")
    await _holding(storage, "live", "active", None, "alice")
    await _holding(storage, "free", "released", old, "bob")
    async with ControlSql(storage).transaction(write=True) as tx:
        await tx.execute(
            "INSERT INTO consumer_counters (pool, consumer, active_count, updated_at) "
            "VALUES ('p', 'alice', 1, ?), ('p', 'bob', 0, ?), ('p', 'recent', 0, ?)",
            (old, old, now),
        )
        await tx.execute(
            "INSERT INTO pool_events (event_id, pool, type, data, created_at) "
            "VALUES ('old', 'p', 'probe', '{}', ?), ('new', 'p', 'probe', '{}', ?)",
            (now - 31 * DAY, now),
        )
        await tx.execute(
            "INSERT INTO usage_rollups "
            "(grain, bucket_start, pool, kind, dimension, dimension_key, "
            "outcomes_json, updated_at) VALUES "
            "('hour', ?, 'p', 'fake', 'consumer', 'alice', '{}', ?), "
            "('hour', ?, 'p', 'fake', 'consumer', 'alice', '{}', ?)",
            (int(now - 401 * DAY), now, int(now - DAY), now),
        )

    result = await RetentionService(storage).prune(now=now)

    assert result["intents"] == 1 and result["holdings"] == 2
    assert result["counters"] == 1
    assert result["events"] == result["usage_rollups"] == 1
    assert await _ids(storage, "operation_intents") == ["live"]
    assert await _ids(storage, "consumer_holdings", "token") == ["live"]
    assert await _ids(storage, "consumer_counters", "consumer") == ["alice", "recent"]
    assert await _ids(storage, "pool_events", "event_id") == ["new"]

    assert (await RetentionService(storage).prune(now=now))["intents"] == 0


async def test_retention_prunes_stale_and_hotspot_affinity(storage):
    now = 2_000_000_000.0
    async with ControlSql(storage).transaction(write=True) as tx:
        await tx.execute(
            "INSERT INTO affinity_stats (pool, affinity_key, rid, last_used_at) "
            "VALUES ('p', 'stale', 'r', ?)",
            (now - 31 * DAY,),
        )
        for index in range(10):
            await tx.execute(
                "INSERT INTO affinity_stats (pool, affinity_key, rid, last_used_at) "
                "VALUES ('p', 'hot', ?, ?)",
                (f"r-{index}", now - index),
            )

    service = RetentionService(storage)
    assert (await service.prune(now=now, affinity_hotspots=3))["affinity"] == 8
    assert (await service.prune(now=now, affinity_hotspots=3))["affinity"] == 0
    assert (await service.prune(now=now, affinity_hotspots=3))["affinity"] == 0
    async with ControlSql(storage).transaction() as tx:
        rows = await tx.fetch_all(
            "SELECT rid FROM affinity_stats WHERE affinity_key = 'hot' ORDER BY rid"
        )
    assert [row["rid"] for row in rows] == ["r-0", "r-1", "r-2"]


async def test_retention_never_deletes_facts_past_the_aggregation_watermark(storage):
    now = 2_000_000_000.0
    old = now - 40 * DAY
    pending = now - 30 * DAY
    newer = now - 10 * DAY
    await _fact(storage, "old", old, 1.0)
    await _fact(storage, "pending", pending, None)
    await _fact(storage, "new", newer, 1.0)
    service = RetentionService(storage)

    assert (await service.prune(now=now))["usage_facts"] == 1
    assert await _ids(storage, "usage_facts") == ["new", "pending"]

    async with ControlSql(storage).transaction(write=True) as tx:
        await tx.execute(
            "UPDATE usage_facts SET rolled_up_at = 2 WHERE id = 'pending'"
        )
    assert (await service.prune(now=now))["usage_facts"] == 2
    assert await _ids(storage, "usage_facts") == []


async def test_retention_prunes_only_old_terminal_validation_jobs(storage):
    old = time.time() - 31 * DAY
    async with ControlSql(storage).transaction(write=True) as tx:
        for index in range(3):
            await tx.execute(
                "INSERT INTO validation_jobs "
                "(pool, job_id, status, total, done, operator, created_at, updated_at, "
                "finished_at) VALUES ('p', ?, 'completed', 0, 0, 'test', ?, ?, ?)",
                (f"job-{index}", old, old, old),
            )
        await tx.execute(
            "INSERT INTO validation_jobs "
            "(pool, job_id, status, total, done, operator, created_at, updated_at) "
            "VALUES ('p', 'live', 'running', 1, 0, 'test', ?, ?)",
            (old, old),
        )
    result = await RetentionService(storage).prune(validation_keep=2)
    assert result["validation_jobs"] == 1
    assert await _ids(storage, "validation_jobs", "job_id") == ["job-0", "job-1", "live"]
