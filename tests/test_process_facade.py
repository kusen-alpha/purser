"""ProcessPurser: owned/attach lifecycles, pickling, remote adapter specs."""

from __future__ import annotations

import multiprocessing as mp
import os
import pickle
from concurrent.futures import ProcessPoolExecutor

import pytest
from facade_adapters import FacadeAdapter, FacadeResource, NeedsArgsAdapter

from purser import AdapterSpec, ProcessPurser, SyncProcessPurser, SyncRemotePool
from purser.errors import BadConfig, IsolationConflict, PoolNotFound
from purser.local import SchedulerUnavailable
from purser.local.protocol import ENV_VAR, default_address


async def test_owned_process_facade_round_trip():
    async with ProcessPurser() as ps:
        assert ps.owned
        await ps.register_adapter(AdapterSpec.of(FacadeAdapter))
        pool = await ps.create_pool("devices", "facade")
        assert await ps.pool_names() == ["devices"]
        assert ps.pools == {"devices": pool}
        assert await ps.get_pool("devices") is pool
        assert await ps.get_pool("missing", default=None) is None

        report = await pool.upsert([{"id": "a", "host": "10.1.1.1"}])
        assert report["imported"] == 1, report
        async with pool.lease(consumer="tests") as lease:
            assert lease.payload["host"] == "10.1.1.1"
        stats = await pool.stats()
        assert stats["total"] == 1, stats

        removed = await ps.delete_pool("devices", force=True)
        assert removed["removed"] == 1, removed
        assert await ps.pool_names() == []
        assert ps.pools == {}
        assert await ps.get_pool("devices", default=None) is None

    assert ps.closed
    assert ps.pools == {}
    with pytest.raises(SchedulerUnavailable):
        await ps.pool_names()


async def test_process_facade_pool_is_read_only():
    async with ProcessPurser() as ps:
        with pytest.raises(PoolNotFound):
            await ps.get_pool("missing")
        assert await ps.get_pool("missing", default=None) is None
        with pytest.raises(TypeError):
            await ps.get_pool("missing", "facade")


async def test_owned_process_facade_refuses_pickle():
    ps = ProcessPurser()
    try:
        await ps.start()
        with pytest.raises(IsolationConflict):
            pickle.dumps(ps)
    finally:
        await ps.close()


async def test_attach_mode_pickles_and_does_not_own():
    async with ProcessPurser() as ps:
        await ps.register_adapter(AdapterSpec.of(FacadeAdapter))
        await ps.create_pool("devices", "facade")

        attached = ProcessPurser(address=ps.address)
        assert not attached.owned
        restored = pickle.loads(pickle.dumps(attached))
        assert restored.address.address == ps.address.address

        await restored.start()
        assert await restored.pool_names() == ["devices"]
        reused = await restored.ensure_pool("devices", "facade")
        assert reused.name == "devices"
        assert await restored.get_pool("devices") is reused
        second = await restored.create_pool("more", "facade")
        await second.upsert([{"id": "c"}])
        await restored.close()

        # Closing an attached handle leaves the owner's scheduler alive.
        assert await ps.pool_names() == ["devices", "more"]


async def test_owned_env_publishes_and_restores(monkeypatch):
    monkeypatch.setenv(ENV_VAR, "previous")
    ps = ProcessPurser()
    try:
        with ps.env():
            assert os.environ[ENV_VAR] == ps.address.to_env()
        assert os.environ[ENV_VAR] == "previous"

        ps.install_env()
        assert os.environ[ENV_VAR] == ps.address.to_env()
    finally:
        await ps.close()
    assert os.environ[ENV_VAR] == "previous"


async def test_attach_env_publishes_and_restores(monkeypatch):
    owner = ProcessPurser()
    try:
        monkeypatch.setenv(ENV_VAR, "previous")
        attached = ProcessPurser(address=owner.address)
        with attached.env():
            assert os.environ[ENV_VAR] == owner.address.to_env()
        assert os.environ[ENV_VAR] == "previous"

        attached.install_env()
        assert os.environ[ENV_VAR] == owner.address.to_env()
        await attached.close()
        assert os.environ[ENV_VAR] == "previous"
    finally:
        await owner.close()


async def test_attach_classmethod_uses_env(monkeypatch):
    async with ProcessPurser() as owner:
        monkeypatch.setenv(ENV_VAR, owner.address.to_env())
        attached = ProcessPurser.attach()
        assert not attached.owned
        assert attached.address.address == owner.address.address
        await attached.close()


async def test_register_adapter_requires_importable_spec():
    async with ProcessPurser() as ps:
        with pytest.raises(BadConfig):
            await ps.register_adapter(NeedsArgsAdapter("x"))
        await ps.register_adapter(AdapterSpec.of(NeedsArgsAdapter, prefix="y"))
        pool = await ps.create_pool("needs", "needsargs")
        report = await pool.upsert([{"id": "n1"}])
        assert report["imported"] == 1, report


# -- SyncProcessPurser: blocking twin --------------------------------------


def test_sync_owned_process_facade_round_trip():
    with SyncProcessPurser() as ps:
        assert ps.owned and ps.started
        ps.register_adapter(AdapterSpec.of(FacadeAdapter))
        pool = ps.create_pool("devices", "facade")
        assert isinstance(pool, SyncRemotePool)
        assert ps.pool_names() == ["devices"]
        assert ps.pools == {"devices": pool}
        assert ps.get_pool("devices") is pool
        assert ps.get_pool("missing", default=None) is None

        report = pool.upsert([{"id": "a", "host": "10.1.1.1"}])
        assert report["imported"] == 1, report
        with pool.lease(consumer="tests") as lease:
            assert lease.payload["host"] == "10.1.1.1"
        assert pool.stats()["total"] == 1

        removed = ps.delete_pool("devices", force=True)
        assert removed["removed"] == 1, removed
        assert ps.pool_names() == []
        assert ps.pools == {}
        assert ps.get_pool("devices", default=None) is None

    assert ps.closed
    assert ps.pools == {}
    with pytest.raises(SchedulerUnavailable):
        ps.pool_names()
    with pytest.raises(BadConfig):
        ps.start()


def test_sync_process_facade_pool_is_read_only():
    with SyncProcessPurser() as ps:
        with pytest.raises(PoolNotFound):
            ps.get_pool("missing")
        assert ps.get_pool("missing", default=None) is None


def test_sync_owned_process_facade_refuses_pickle():
    ps = SyncProcessPurser()
    try:
        ps.start()
        with pytest.raises(IsolationConflict):
            pickle.dumps(ps)
    finally:
        ps.close()


def test_sync_attach_pickles_and_does_not_own():
    with SyncProcessPurser() as owner:
        owner.register_adapter(AdapterSpec.of(FacadeAdapter))
        owner.create_pool("devices", "facade")

        attached = SyncProcessPurser(address=owner.address)
        assert not attached.owned
        restored = pickle.loads(pickle.dumps(attached))
        assert restored.address.address == owner.address.address

        restored.start()
        assert restored.pool_names() == ["devices"]
        reused = restored.ensure_pool("devices", "facade")
        assert reused.name == "devices"
        assert restored.get_pool("devices") is reused
        second = restored.create_pool("more", "facade")
        assert second.upsert([{"id": "c"}])["imported"] == 1
        restored.close()

        # Closing an attached handle leaves the owner's scheduler alive.
        assert owner.pool_names() == ["devices", "more"]


def test_sync_attach_classmethod_uses_env(monkeypatch):
    owner = SyncProcessPurser()
    try:
        monkeypatch.setenv(ENV_VAR, owner.address.to_env())
        attached = SyncProcessPurser.attach()
        assert not attached.owned
        assert attached.address.address == owner.address.address
        attached.close()
    finally:
        owner.close()


def test_sync_owned_env_publishes_and_restores(monkeypatch):
    monkeypatch.setenv(ENV_VAR, "previous")
    ps = SyncProcessPurser()
    try:
        with ps.env():
            assert os.environ[ENV_VAR] == ps.address.to_env()
        assert os.environ[ENV_VAR] == "previous"

        ps.install_env()
        assert os.environ[ENV_VAR] == ps.address.to_env()
    finally:
        ps.close()
    assert os.environ[ENV_VAR] == "previous"


# -- worker(): process-cached attach handles -------------------------------


def _worker_task(seed: int, address) -> tuple[int, str]:
    ps = SyncProcessPurser.worker(address)
    pool = ps.ensure_pool("devices", "facade")
    with pool.lease(consumer=f"w{seed}") as lease:
        return os.getpid(), lease.rid


def test_worker_reuses_one_handle_per_address():
    address = default_address()
    first = SyncProcessPurser.worker(address)
    try:
        assert not first.owned
        assert first.address == address
        # Every address form resolves to the same cache key.
        assert SyncProcessPurser.worker(address.to_dict()) is first
        assert SyncProcessPurser.worker(address.to_env()) is first
    finally:
        first.close()
    rebuilt = SyncProcessPurser.worker(address)
    try:
        assert rebuilt is not first and not rebuilt.closed
    finally:
        SyncProcessPurser.close_worker()
    assert rebuilt.closed


def test_worker_defaults_to_the_env_address(monkeypatch):
    address = default_address()
    monkeypatch.setenv(ENV_VAR, address.to_env())
    try:
        handle = SyncProcessPurser.worker()
        assert handle.address == address
        assert SyncProcessPurser.worker(address) is handle
    finally:
        SyncProcessPurser.close_worker()


def test_worker_separates_resource_type_maps():
    address = default_address()
    try:
        plain = SyncProcessPurser.worker(address)
        typed = SyncProcessPurser.worker(
            address, resource_types={"facade": FacadeResource}
        )
        assert typed is not plain
        assert typed._resource_types == {"facade": FacadeResource}
    finally:
        SyncProcessPurser.close_worker()
    assert plain.closed and typed.closed


def test_worker_handles_are_pid_scoped(monkeypatch):
    address = default_address()
    parent = SyncProcessPurser.worker(address)
    fork_pid = os.getpid() + 1
    with monkeypatch.context() as patch:
        patch.setattr("purser.process.os.getpid", lambda: fork_pid)
        child = SyncProcessPurser.worker(address)
        assert child is not parent
        SyncProcessPurser.close_worker()
        # Closing in the "child" must leave the inherited handle untouched.
        assert child.closed and not parent.closed
    SyncProcessPurser.close_worker()
    assert parent.closed


async def test_async_worker_reuses_one_handle_per_address():
    address = default_address()
    first = ProcessPurser.worker(address)
    try:
        assert ProcessPurser.worker(address) is first
        await first.close()
        rebuilt = ProcessPurser.worker(address)
        assert rebuilt is not first and not rebuilt.closed
    finally:
        await ProcessPurser.close_worker()
    assert rebuilt.closed


async def test_worker_handles_are_not_shared_between_facades():
    address = default_address()
    sync_handle = SyncProcessPurser.worker(address)
    async_handle = ProcessPurser.worker(address)
    try:
        assert sync_handle is not async_handle
    finally:
        SyncProcessPurser.close_worker()
        await ProcessPurser.close_worker()
    assert sync_handle.closed and async_handle.closed


def test_worker_handle_is_usable_from_spawned_pool_tasks():
    with SyncProcessPurser() as owner:
        owner.register_adapter(AdapterSpec.of(FacadeAdapter))
        pool = owner.create_pool(
            "devices",
            "facade",
            config={"acquire_mode": "lease", "max_slots": 2},
        )
        rids = {f"d{index}" for index in range(4)}
        pool.upsert([{"id": rid} for rid in sorted(rids)])

        ctx = mp.get_context("spawn")
        with ProcessPoolExecutor(max_workers=2, mp_context=ctx) as executor:
            futures = [
                executor.submit(_worker_task, seed, owner.address)
                for seed in range(4)
            ]
            outcomes = [future.result(60) for future in futures]

        pids = {pid for pid, _ in outcomes}
        assert len(pids) <= 2 and os.getpid() not in pids
        assert {rid for _, rid in outcomes} <= rids
        assert pool.stats()["active_leases"] == 0

        lease = pool.acquire(consumer="main", timeout=5)
        try:
            assert lease.rid in rids
        finally:
            lease.release()
