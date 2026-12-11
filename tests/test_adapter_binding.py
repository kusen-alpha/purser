"""ResourceAdapter <-> Resource binding: one class, one kind, derived everywhere."""

from __future__ import annotations

from dataclasses import dataclass
from typing import Annotated

import pytest

from purser import AcquireRequest, ProcessPurser, Purser, Resource, ResourceAdapter
from purser.adapters.base import ResourceAdapterRegistry
from purser.config import PoolConfig, parse_pool_config
from purser.core.resource import PayloadField
from purser.errors import BadConfig


@dataclass(slots=True)
class DeviceResource(Resource):
    kind: str = "device"
    serial: Annotated[str | None, PayloadField(required=True)] = None


class DeviceAdapter(ResourceAdapter):
    resource_class = DeviceResource


class WrongKindAdapter(ResourceAdapter):
    """Custom generate() that violates the bound kind."""

    resource_class = DeviceResource

    async def generate(self, spec):
        return Resource(id="bad-1", kind="wrong", payload={})


@dataclass(slots=True)
class OtherDeviceResource(Resource):
    kind: str = "device"


class OtherDeviceAdapter(ResourceAdapter):
    resource_class = OtherDeviceResource


# -- class creation -------------------------------------------------------


def test_missing_resource_class_is_rejected():
    with pytest.raises(BadConfig, match="must declare resource_class"):

        class Missing(ResourceAdapter):
            pass


def test_resource_class_must_be_a_resource_subclass():
    with pytest.raises(BadConfig, match="Resource subclass"):

        class NotAResource(ResourceAdapter):
            resource_class = int


def test_resource_class_must_declare_kind():
    @dataclass(slots=True)
    class NoKind(Resource):
        pass

    with pytest.raises(BadConfig, match="declaring"):

        class NoKindAdapter(ResourceAdapter):
            resource_class = NoKind


def test_adapter_body_must_not_declare_kind():
    with pytest.raises(BadConfig, match="Resource subclass"):

        class BodyKind(ResourceAdapter):
            resource_class = DeviceResource
            kind = "device"


def test_same_resource_class_cannot_serve_two_kinds():
    @dataclass(slots=True)
    class Switchable(Resource):
        kind: str = "first"

    class First(ResourceAdapter):
        resource_class = Switchable

    Switchable.__dataclass_fields__["kind"].default = "second"
    try:
        with pytest.raises(BadConfig, match="already bound"):
            class Second(ResourceAdapter):
                resource_class = Switchable
    finally:
        Switchable.__dataclass_fields__["kind"].default = "first"

    assert First.kind == "first"


# -- derived kind ---------------------------------------------------------


def test_kind_is_derived_and_read_only():
    assert DeviceAdapter.kind == "device"
    assert DeviceAdapter().kind == "device"
    with pytest.raises(AttributeError):
        DeviceAdapter.kind = "other"
    with pytest.raises(AttributeError):
        DeviceAdapter().kind = "other"


# -- registry -------------------------------------------------------------


def test_registry_rejects_rebinding_kind_to_another_class():
    registry = ResourceAdapterRegistry()
    registry.register(DeviceAdapter())
    with pytest.raises(BadConfig, match="already bound"):
        registry.register(OtherDeviceAdapter())
    assert registry.get("device").__class__ is DeviceAdapter
    assert registry._bindings["device"] is DeviceResource


def test_registry_allows_same_class_under_same_kind():
    registry = ResourceAdapterRegistry()
    first = DeviceAdapter()
    second = DeviceAdapter()
    registry.register(first)
    registry.register(second)
    assert registry.get("device") is second


# -- typed construction ---------------------------------------------------


def test_typed_resource_rejects_kind_mismatch():
    resource = DeviceResource(id="d1", serial="s1")
    assert resource.kind == "device"
    with pytest.raises(ValueError, match="kind must be"):
        DeviceResource(id="d1", kind="other", serial="s1")
    with pytest.raises(ValueError, match="kind must be"):
        resource.copy_with(kind="other")


def test_hydrate_ignores_stored_kind():
    adapter = DeviceAdapter()
    stored = Resource(id="d1", kind="stale", payload={"serial": "s1"})
    typed = adapter.hydrate(stored)
    assert isinstance(typed, DeviceResource)
    assert typed.kind == "device"
    assert typed.serial == "s1"


# -- import boundary ------------------------------------------------------


async def test_custom_generate_output_goes_through_adopt():
    ps = Purser(maintenance_enabled=False)
    try:
        (await ps.register_adapter(WrongKindAdapter()))
        pool = (await ps.create_pool("devices", "device"))
        report = await pool.upsert([{"id": "d1", "serial": "s1"}])
        assert report.imported == 0
        assert report.errors and "does not match type" in report.errors[0]["error"]
    finally:
        await ps.close()


# -- facade strictness ----------------------------------------------------


async def test_register_adapter_rejects_kind_with_live_pool():
    ps = Purser(maintenance_enabled=False)
    try:
        (await ps.register_adapter(DeviceAdapter()))
        (await ps.create_pool("devices", "device"))
        with pytest.raises(BadConfig, match="devices"):
            (await ps.register_adapter(DeviceAdapter()))
        await ps.delete_pool("devices", force=True)
        (await ps.register_adapter(DeviceAdapter()))
    finally:
        await ps.close()


async def test_ensure_pool_rejects_kind_mismatch():
    ps = Purser(maintenance_enabled=False)
    try:
        (await ps.register_adapter(DeviceAdapter()))
        (await ps.ensure_pool("devices", "device"))
        with pytest.raises(BadConfig, match="device"):
            (await ps.ensure_pool("devices", "other"))
    finally:
        await ps.close()


async def test_create_pool_adapter_class_registers_and_binds_kind():
    ps = Purser(maintenance_enabled=False)
    try:
        pool = (await ps.create_pool("devices", DeviceAdapter))
        assert pool.kind == "device"
        assert "device" in ps.adapters
        string_pool = (await ps.create_pool("devices-string", "device"))
        assert string_pool.adapter is pool.adapter
    finally:
        await ps.close()


async def test_create_pool_adapter_class_rejects_conflicting_kind():
    ps = Purser(maintenance_enabled=False)
    try:
        (await ps.create_pool("devices", DeviceAdapter))
        with pytest.raises(BadConfig, match="served by"):
            (await ps.create_pool("devices-other", OtherDeviceAdapter))
    finally:
        await ps.close()


async def test_ensure_pool_adapter_class_is_idempotent():
    ps = Purser(maintenance_enabled=False)
    try:
        first = (await ps.ensure_pool("devices", DeviceAdapter))
        second = (await ps.ensure_pool("devices", DeviceAdapter))
        assert first is second
        assert "device" in ps.adapters
    finally:
        await ps.close()


async def test_acquire_by_class_pool_hydrates_bound_resource():
    ps = Purser(maintenance_enabled=False)
    try:
        pool = (await ps.create_pool("devices", DeviceAdapter))
        await pool.upsert([{"id": "d1", "serial": "s1"}])
        lease = await pool.acquire(AcquireRequest(consumer="c"))
        assert isinstance(lease.resource, DeviceResource)
        assert lease.resource.serial == "s1"
        await pool.release(lease)
    finally:
        await ps.close()


def test_kind_is_immutable_in_config():
    base = PoolConfig(kind="device")
    with pytest.raises(BadConfig, match="kind"):
        base.with_overrides(kind="other")
    assert parse_pool_config({"kind": "device"}, mode="patch", base=base) == {}
    with pytest.raises(BadConfig, match="kind"):
        parse_pool_config({"kind": "other"}, mode="patch", base=base)


async def test_reconfigure_rejects_kind_change():
    ps = Purser(maintenance_enabled=False)
    try:
        (await ps.register_adapter(DeviceAdapter()))
        pool = (await ps.create_pool("devices", "device"))
        with pytest.raises(BadConfig, match="kind"):
            pool.reconfigure(kind="other")
    finally:
        await ps.close()


# -- process facade -------------------------------------------------------


async def test_process_purser_derives_and_updates_resource_types():
    async with ProcessPurser(
        default_adapters="none", maintenance_enabled=False
    ) as ps:
        assert ps._resource_types == {}
        await ps.register_adapter(DeviceAdapter)
        assert ps._resource_types == {"device": DeviceResource}
        pool = await ps.create_pool("devices", "device", max_slots=1)
        report = await pool.upsert([{"id": "d1", "serial": "s1"}])
        assert report["imported"] == 1, report
        lease = await pool.acquire(consumer="t")
        try:
            assert isinstance(lease.resource, DeviceResource)
            assert lease.resource.serial == "s1"
            fetched = await pool.get("d1")
            assert isinstance(fetched, DeviceResource)
        finally:
            await pool.release(lease)


def test_process_purser_rejects_conflicting_resource_types():
    with pytest.raises(BadConfig, match="resource_types"):
        ProcessPurser(
            adapters=[DeviceAdapter()],
            resource_types={"device": OtherDeviceResource},
        )


async def test_process_purser_attach_keeps_explicit_mapping():
    async with ProcessPurser(default_adapters="none") as owner:
        attached = ProcessPurser(
            address=owner.address,
            resource_types={"device": DeviceResource},
        )
        try:
            assert attached._resource_types == {"device": DeviceResource}
            assert "proxy" not in attached._resource_types
        finally:
            await attached.close()
