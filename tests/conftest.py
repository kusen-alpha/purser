from __future__ import annotations

import asyncio
import contextlib
import os
import urllib.parse
import uuid
from dataclasses import dataclass
from pathlib import Path

import fakeredis
import pytest
from fastapi.testclient import TestClient
from redis import asyncio as aioredis

from purser import Purser
from purser.adapters.base import ResourceAdapter
from purser.core.health import HealthReport
from purser.core.resource import Resource
from purser.ui.server import create_app

# Spawned scheduler/worker processes are fresh interpreters: expose a
# sitecustomize that calls coverage.process_startup() so their lines count.
if os.environ.get("COVERAGE_PROCESS_START"):
    _cov_boot = str(Path(__file__).with_name("_coverage_boot"))
    os.environ["PYTHONPATH"] = os.pathsep.join(
        [_cov_boot, os.environ.get("PYTHONPATH", "")]
    ).rstrip(os.pathsep)


@dataclass(slots=True)
class FakeResource(Resource):
    kind: str = "fakecheck"


class FakeChecker(ResourceAdapter):
    """Deterministic checker: alive unless programmed to fail."""

    resource_class = FakeResource
    default_slots = 1

    def __init__(
        self,
        *,
        alive: bool = True,
        latency_ms: float = 10.0,
        fail_until: int = 0,
        delay: float = 0.0,
    ) -> None:
        self.alive_ok = alive
        self.latency_ms = latency_ms
        self.fail_until = fail_until
        self.delay = delay

    async def generate(self, spec: dict):
        rid = spec.get("id") or f"r-{uuid.uuid4().hex[:8]}"
        return self.resource_class(
            id=rid,
            payload={"host": spec.get("host", "127.0.0.1"), "port": int(spec.get("port", 80))},
            tags=frozenset(spec.get("tags") or ()),
            mutex_group=spec.get("mutex_group"),
            meta={},
        )

    async def validate(self, resource: Resource) -> HealthReport:
        if self.delay:
            await asyncio.sleep(self.delay)
        if not self.alive_ok:
            return HealthReport.fail("checker programmed dead")
        if self.fail_until > 0:
            self.fail_until -= 1
            return HealthReport.fail("transient failure")
        return HealthReport.ok(latency_ms=self.latency_ms)


def _isolate_worker_redis() -> None:
    """Give each xdist worker its own Redis DB so per-test flushes do not race."""
    url = os.environ.get("PURSER_TEST_REDIS_URL")
    worker = os.environ.get("PYTEST_XDIST_WORKER", "")
    if not url or not worker.startswith("gw"):
        return
    if os.environ.get("PURSER_TEST_REDIS_SCOPED") == worker:
        return
    try:
        index = int(worker[2:])
    except ValueError:
        return
    parts = urllib.parse.urlsplit(url)
    db = parts.path.lstrip("/")
    if not db.isdigit():
        return
    scoped = (int(db) - index) % 16
    os.environ["PURSER_TEST_REDIS_URL"] = urllib.parse.urlunsplit(
        parts._replace(path=f"/{scoped}")
    )
    os.environ["PURSER_TEST_REDIS_SCOPED"] = worker


_isolate_worker_redis()
REAL_REDIS_URL = os.environ.get("PURSER_TEST_REDIS_URL")

# PURSUER_TEST_MATRIX=fast keeps one in-process combination; the default runs
# the full storage x coordination matrix.
_FAST_MATRIX = os.environ.get("PURSUER_TEST_MATRIX", "").lower() == "fast"
STORAGE_KINDS = ["memory"] if _FAST_MATRIX else ["memory", "sqlite"]
COORDINATION_KINDS = ["memory"] if _FAST_MATRIX else ["memory", "redis"]


@pytest.fixture
def shared_backend_harness(monkeypatch):
    """Let one process model several hosts for multi-instance backend checks.

    Production runs each host in its own process; these tests deliberately keep
    two ``Purser`` instances in one process to exercise cross-host semantics.
    """

    monkeypatch.setenv("PURSER_ALLOW_SHARED_BACKENDS", "1")


@pytest.fixture(autouse=True)
async def _real_redis_isolation():
    """Flush the dedicated Redis DB around every test when a real server is set.

    Coordination state is transient, so a shared real Redis cannot leak state
    between tests.  Point ``PURSER_TEST_REDIS_URL`` at a dedicated DB such as
    ``redis://127.0.0.1:7001/15``, never at a shared instance.
    """
    if not REAL_REDIS_URL:
        yield
        return
    client = aioredis.Redis.from_url(REAL_REDIS_URL, protocol=2)
    try:
        await client.flushdb()
    finally:
        await client.aclose()
    yield
    client = aioredis.Redis.from_url(REAL_REDIS_URL, protocol=2)
    try:
        await client.flushdb()
    finally:
        await client.aclose()


@pytest.fixture(autouse=True)
def _lease_mode_for_suite(monkeypatch, request):
    """Pin lease mode as the merge base for pools created in this process.

    The library default is stateless sampling; this suite was written against
    lease semantics (slots, mutex groups, consumer caps, release validation),
    so tests that do not choose a mode keep exercising lease behavior.
    Explicit ``acquire_mode`` in config/overrides or a profile such as
    ``one_shot`` still wins.  Mark a test with ``stateless_default`` to
    exercise the real library default.
    """

    if request.node.get_closest_marker("stateless_default"):
        return

    import purser.config as config_module
    import purser.facade.purser as facade_module

    real = config_module.resolve_pool_config

    def resolve(kind, *, profile=None, config=None, overrides=None, defaults=None):
        merged = {"acquire_mode": "lease"}
        if defaults:
            merged.update(defaults)
        return real(
            kind,
            profile=profile,
            config=config,
            overrides=overrides,
            defaults=merged,
        )

    monkeypatch.setattr(config_module, "resolve_pool_config", resolve)
    monkeypatch.setattr(facade_module, "resolve_pool_config", resolve)


@pytest.fixture(params=STORAGE_KINDS)
def storage_kind(request: pytest.FixtureRequest) -> str:
    return request.param


@pytest.fixture(params=COORDINATION_KINDS)
def coordination_kind(request: pytest.FixtureRequest) -> str:
    return request.param


@pytest.fixture
async def purser(storage_kind: str, coordination_kind: str):
    kwargs: dict = dict(
        maintenance_enabled=False,
        storage=storage_kind,
        coordination=coordination_kind,
    )
    if storage_kind == "sqlite":
        kwargs["sqlite_path"] = ":memory:"
    if coordination_kind == "redis":
        if REAL_REDIS_URL:
            kwargs["redis_url"] = REAL_REDIS_URL
        else:
            kwargs["redis_client"] = fakeredis.aioredis.FakeRedis()
    ps = Purser(
        **kwargs,
    )
    await ps.register_adapter(FakeChecker())
    await ps.start()
    yield ps
    await ps.close()


@pytest.fixture
def make_pool(purser: Purser):
    created: list = []

    async def factory(name: str = "pool", **cfg):
        # Most suite tests exercise lease/slot semantics; the library default
        # is stateless sampling, so opt into lease unless the test says otherwise.
        cfg.setdefault("acquire_mode", "lease")
        pool = await purser.ensure_pool(name, "fakecheck", **cfg)
        created.append(pool)
        return pool

    return factory


@pytest.fixture
def make_client():
    """REST client whose TestClient context runs the app lifespan (ps.start())."""

    with contextlib.ExitStack() as stack:

        def factory(
            api_key: str | None = "admin-key",
            readonly_key: str | None = "ro-key",
            checker: ResourceAdapter | None = None,
            loopback: bool = True,
        ):
            ps = Purser(maintenance_enabled=False)
            ps._register_adapter(checker or FakeChecker())
            app = create_app(ps, api_key=api_key, readonly_key=readonly_key)
            client = ("127.0.0.1", 12345) if loopback else ("203.0.113.10", 12345)
            return stack.enter_context(TestClient(app, client=client)), ps

        yield factory


async def seed(pool, n: int = 3, *, tags=None, prefix="r") -> list[str]:
    records = [
        {"id": f"{prefix}-{i}", "host": "127.0.0.1", "port": 8000 + i, "tags": list(tags or ())}
        for i in range(n)
    ]
    await pool.upsert(records, import_validate="on_import")
    return [r["id"] for r in records]
