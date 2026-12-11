from __future__ import annotations

import asyncio
from dataclasses import dataclass

import fakeredis
import pytest

from purser import Purser
from purser.adapters.base import ControlEvent, ResourceAdapter
from purser.core.resource import Resource
from purser.errors import BadConfig


@dataclass(slots=True)
class RuntimeResource(Resource):
    kind: str = "runtime-config"


class RuntimeAdapter(ResourceAdapter):
    resource_class = RuntimeResource
    adapter_version = "1.0.0"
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


def _purser(db: str, server) -> Purser:
    ps = Purser(
        maintenance_enabled=False,
        storage="sqlite",
        coordination="redis",
        sqlite_path=db,
        redis_client=fakeredis.aioredis.FakeRedis(server=server),
        default_adapters="none",
    )
    ps._register_adapter(RuntimeAdapter())
    return ps


async def _wait_for(predicate, timeout: float = 2.0) -> None:
    async def _poll() -> None:
        while not predicate():
            await asyncio.sleep(0.005)

    await asyncio.wait_for(_poll(), timeout)


@pytest.fixture
async def instances(tmp_path, monkeypatch):
    monkeypatch.setenv("PURSER_ALLOW_SHARED_BACKENDS", "1")
    db = str(tmp_path / "runtime.db")
    server = fakeredis.FakeServer()
    first = _purser(db, server)
    second = _purser(db, server)
    pools = []
    try:
        for ps in (first, second):
            pools.append(
                await ps.ensure_pool("shared", "runtime-config", max_slots=2, lease_ttl=60)
            )
        monkeypatch.delenv("PURSER_ALLOW_SHARED_BACKENDS")
        await asyncio.gather(first.start(), second.start())
        await pools[0].enable_control_plane()
        await pools[1].enable_control_plane()
        yield first, second, pools[0], pools[1], db, server
    finally:
        for ps in (first, second):
            if ps.started:
                await ps.close()


async def test_publish_applies_to_peer_from_redis_hint(instances):
    first, second, left, right, _, _ = instances
    snapshot = await first.publish_config("shared", max_slots=5, lease_ttl=90)
    assert snapshot.current_version == 1
    assert left.cfg.max_slots == 5
    await _wait_for(lambda: right._config_version == 1)
    assert right.cfg.max_slots == 5
    assert right.cfg.lease_ttl == 90
    assert right._adapter_manifest_id == snapshot.manifest.manifest_id
    assert await second.config_store("shared") is right.config_store


async def test_polling_fallback_applies_without_pubsub(instances):
    first, _, left, right, _, _ = instances
    await right._stop_config_runtime()
    poller = right._config_poller
    assert poller is None
    snapshot = await left.publish_config(max_slots=6)
    assert snapshot.current_version == 1
    # A stopped listener has no hint task; an explicit authoritative poll still
    # applies the head, and a stale hint cannot select a different version.
    from purser.control.config import ConfigPoller

    poller = ConfigPoller(
        right.config_store,
        right.name,
        right.purser.instance_id,
        interval=0.01,
        jitter=0,
        adapter=right.adapter,
    )
    right._config_poller = poller
    applied = await poller.poll_and_apply(right._apply_config_snapshot, hint_version=999)
    assert applied is not None and applied.current_version == 1
    assert right.cfg.max_slots == 6
    assert await poller.poll_and_apply(right._apply_config_snapshot, hint_version=1) is None
    await right._stop_config_runtime()


async def test_startup_loads_head_before_control_readiness(instances):
    first, second, left, _, db, server = instances
    await left.publish_config(max_slots=8)
    await second.close()

    restarted = _purser(db, server)
    try:
        pool = await restarted.ensure_pool("shared", "runtime-config", max_slots=2)
        await restarted.start()
        assert pool._control_ready
        assert pool._config_version == 1
        assert pool.cfg.max_slots == 8
        assert left._config_version == 1
    finally:
        if restarted.started:
            await restarted.close()


async def test_incompatible_peer_fails_closed_on_acquire_and_waiter_serve(instances):
    first, _, left, right, _, _ = instances
    publisher_adapter = left.adapter
    publisher_adapter.schema_hash = "c" * 64
    publisher_adapter.adapter_version = "2.0.0"
    publisher_adapter.artifact_hash = "d" * 64
    await left.publish_config(max_slots=4)
    await _wait_for(lambda: right._config_version == 0)

    with pytest.raises(BadConfig, match="schema"):
        await right.acquire(timeout=0)
    with pytest.raises(BadConfig, match="schema"):
        await right._notify_waiters()
    assert right._config_version == 0
    assert right._adapter_manifest_id is None


async def test_rolling_artifact_version_is_compatible(instances):
    _, _, left, right, _, _ = instances
    await left.publish_config(max_slots=3)
    await _wait_for(lambda: right._config_version == 1)
    left.adapter.adapter_version = "1.0.1"
    left.adapter.artifact_hash = "e" * 64
    snapshot = await left.publish_config(max_slots=3)
    assert snapshot.current_version == 2
    await _wait_for(lambda: right._config_version == 2)
    assert right._adapter_manifest_id == snapshot.manifest.manifest_id
    assert right.adapter.manifest().artifact_hash == "a" * 64


async def test_acquire_rejects_local_head_skew(instances):
    _, _, left, right, _, _ = instances
    await left.publish_config(max_slots=3)
    right._config_version = 99
    right._adapter_manifest_id = "f" * 64
    with pytest.raises(BadConfig, match="local config identity|authoritative pool head"):
        await right.acquire(timeout=0)
