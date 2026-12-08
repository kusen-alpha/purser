"""ProcessPurser: owned/attach lifecycles, pickling, remote adapter specs."""

from __future__ import annotations

import os
import pickle

import pytest
from facade_adapters import FacadeAdapter, NeedsArgsAdapter

from purser import AdapterSpec, ProcessPurser, SyncProcessPurser, SyncRemotePool
from purser.errors import BadConfig, IsolationConflict, PoolNotFound
from purser.local import SchedulerUnavailable
from purser.local.protocol import ENV_VAR


async def test_owned_process_facade_round_trip():
    async with ProcessPurser() as ps:
        assert ps.owned
        ps.register_adapter(AdapterSpec.of(FacadeAdapter))
        pool = ps.create_pool("devices", "facade")
        assert ps.pool_names() == ["devices"]
        assert ps.pools == {"devices": pool}
        assert ps.get_pool("devices") is pool
        assert ps.get_pool("missing", default=None) is None

        report = await pool.upsert([{"id": "a", "host": "10.1.1.1"}])
        assert report["imported"] == 1, report
        async with pool.lease(consumer="tests") as lease:
            assert lease.payload["host"] == "10.1.1.1"
        stats = await pool.stats()
        assert stats["total"] == 1, stats

        removed = await ps.delete_pool("devices", force=True)
        assert removed["removed"] == 1, removed
        assert ps.pool_names() == []
        assert ps.pools == {}
        assert ps.get_pool("devices", default=None) is None

    assert ps.closed
    assert ps.pools == {}
    with pytest.raises(SchedulerUnavailable):
        ps.pool_names()


async def test_process_facade_pool_is_read_only():
    async with ProcessPurser() as ps:
        with pytest.raises(PoolNotFound):
            ps.get_pool("missing")
        assert ps.get_pool("missing", default=None) is None
        with pytest.raises(TypeError):
            ps.get_pool("missing", "facade")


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
        ps.register_adapter(AdapterSpec.of(FacadeAdapter))
        ps.create_pool("devices", "facade")

        attached = ProcessPurser(address=ps.address)
        assert not attached.owned
        restored = pickle.loads(pickle.dumps(attached))
        assert restored.address.address == ps.address.address

        await restored.start()
        assert restored.pool_names() == ["devices"]
        reused = restored.ensure_pool("devices", "facade")
        assert reused.name == "devices"
        assert restored.get_pool("devices") is reused
        second = restored.create_pool("more", "facade")
        await second.upsert([{"id": "c"}])
        await restored.close()

        # Closing an attached handle leaves the owner's scheduler alive.
        assert ps.pool_names() == ["devices", "more"]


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
            ps.register_adapter(NeedsArgsAdapter("x"))
        ps.register_adapter(AdapterSpec.of(NeedsArgsAdapter, prefix="y"))
        pool = ps.create_pool("needs", "needsargs")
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
