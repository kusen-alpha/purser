# Purser

**General-purpose resource scheduling for Python.** Turn anything you can lease—proxies, accounts, browser sessions, API keys, connections—into a managed pool with explicit lifecycle states, health validation, quotas, fair allocation, and leases.

[![CI](https://github.com/kusen-alpha/purser/actions/workflows/ci.yml/badge.svg)](https://github.com/kusen-alpha/purser/actions/workflows/ci.yml)
[![Python](https://img.shields.io/badge/python-3.10%2B-3776AB)](https://www.python.org/)
[![License: MIT](https://img.shields.io/badge/license-MIT-green.svg)](LICENSE)
[![Docs](https://img.shields.io/badge/docs-kusen--alpha.github.io%2Fpurser-0f766e)](https://kusen-alpha.github.io/purser/)

[English](README.md) | [简体中文](README.zh-CN.md)

## Why Purser

- **Generic core, adapter plugins.** The kernel owns the state machine, scheduling, leases, and backend consistency. Resource-specific behavior lives in a `ResourceAdapter`.
- **Async-first.** The full data path is built on `asyncio`, with one event loop and no lock contention in the common path.
- **Pluggable backends.** Choose the storage plane (`memory`, `sqlite`, `mysql`) and coordination plane (`memory`, `redis`) independently. Start in-memory and switch to persistent or multi-instance deployment without changing business code.
- **One clear vocabulary.** Resources move through explicit states (`NEW`, `IDLE`, `IN_USE`, `BANNED`, …); callers `acquire`, `validate`, `ban`, and `release` leases.

## Quickstart

```bash
python -m venv .venv
.venv/Scripts/pip install pypurser   # distribution: pypurser, import: purser
```

From a source checkout:

```bash
pip install -e .
```

The following offline example registers a custom adapter with a deterministic health check and leases a typed resource:

```python
import asyncio
from dataclasses import dataclass
from typing import Annotated

from purser import (
    AcquireRequest,
    HealthReport,
    PayloadField,
    Purser,
    Resource,
    ResourceAdapter,
)


@dataclass
class LocalResource(Resource):
    kind: str = "local"
    host: Annotated[str | None, PayloadField(default="127.0.0.1")] = None
    port: Annotated[int | None, PayloadField(coerce=int, default=80)] = None


class LocalAdapter(ResourceAdapter[LocalResource]):
    resource_class = LocalResource
    default_slots = 2

    async def validate(self, resource: Resource) -> HealthReport:
        return HealthReport.ok(latency_ms=1.0)


async def main() -> None:
    ps = Purser(maintenance_enabled=False)
    pool = await ps.create_pool(name="demo", kind=LocalAdapter)
    await pool.upsert(
        records=[
            {"id": "r1", "tags": ["us-east"], "host": "10.0.0.1", "port": 9001},
            {"id": "r2", "tags": ["eu-west"], "host": "10.0.0.2"},
        ]
    )

    async with pool.lease(AcquireRequest(consumer="worker-a", tags=["us-east"])) as lease:
        print(lease.rid, lease.resource.host, lease.resource.port)

    print(await pool.counts(by_name=True))
    await ps.close()


asyncio.run(main())
```

`acquire()` and `lease()` start the runtime on first use; call `await ps.close()` (or use `async with ps:`) to clean up. Pools default to `acquire_mode="stateless"`, where leases do not occupy slots and the context manager only reports usage and outcome. Use `acquire_mode="lease"` when you need slot limits, mutual exclusion, or per-consumer concurrency caps.

Administrative operations live under `pool.admin`, keeping the data plane focused on `acquire`, `lease`, `release`, and `renew`:

```python
await pool.admin.ban(rid="r2", reason="dead upstream")
await pool.admin.drain(rid="r3", reason="rotate")
await pool.admin.maintain(name="validating_gc")
```

## Typed Resources

`host`, `port`, `country`, `province`, `city`, and other declared fields are typed attributes merged into `payload`. Undeclared keys are preserved as custom payload and exposed through `resource.extra`.

Import validation defaults to `auto`: small batches are validated synchronously during import, while larger batches validate in the background. Set `import_validate="on_import" | "batch" | "none"` for deterministic behavior; `none` stores resources in `NEW` until you call `await pool.admin.validate(rid=...)`.

```python
from purser import AcquireRequest

async with pool.lease(req=AcquireRequest(consumer="crawler-a", tags=["http"])) as lease:
    res = lease.resource
    print(res.host, res.port, res.country, res.extra)
```

## Multi-Process

A scheduler process owns the single `Purser`; worker processes obtain a cached process-level facade via `ProcessPurser.worker(address)` or `SyncProcessPurser.worker(address)` and use `ensure_pool()` to access pools. Pool objects cover both the data plane and read-only catalog (`acquire`, `lease`, `release`, `renew`, `stats`, `query`, `counts`, `get`), and IPC calls run in a thread pool so they do not block the event loop.

```python
import asyncio
import functools
from concurrent.futures import ProcessPoolExecutor
from multiprocessing import freeze_support

from purser import AcquireRequest, ProcessPurser, SyncProcessPurser


def task(seed: int, address) -> str:
    ps = SyncProcessPurser.worker(address)
    pool = ps.ensure_pool(name="proxies", kind="proxy")
    with pool.lease(req=AcquireRequest(consumer=f"w{seed}")) as lease:
        return lease.rid


async def main() -> None:
    async with ProcessPurser() as ps:
        pool = await ps.create_pool(name="proxies", kind="proxy")
        await pool.upsert(records=[{"host": "1.2.3.4", "port": 8080}])
        handle = functools.partial(task, address=ps.address)
        with ProcessPoolExecutor(max_workers=2) as ex:
            print(list(ex.map(handle, range(2))))


if __name__ == "__main__":
    freeze_support()  # required on Windows / spawn
    asyncio.run(main())
```

`worker(address, resource_types={"proxy": ProxyResource})` restores `lease.resource` to the registered typed class across processes. All lease views satisfy the `LeaseView` protocol (`token`, `pool`, `rid`, `payload`, `resource`, `used`, `outcome`, `expired()`, and more), so async, sync, and remote code can share the same read-only logic.

Errors expose `code` and `retryable`; import `is_retryable` to drive retry loops. `release(..., outcome=...)` accepts both `UsageOutcome` and string values such as `"banned"`.

## Service Mode

```bash
pip install pypurser
pip install fastapi uvicorn   # optional server dependencies
purser serve --host 0.0.0.0 --port 8000
# or
python -m purser.launcher serve
```

Open `http://127.0.0.1:8000` for the built-in console. Create pools, import and validate resources, inspect leases and audits, and manage backups from the UI. Automation can call the REST API directly; OpenAPI documentation is served at `/docs`.

## Deployment & Configuration

`purser serve` is configured through environment variables and CLI flags:

```bash
# Single host: SQLite persistence + in-memory scheduling
export PURSER_STORAGE=sqlite
export PURSER_SQLITE_PATH=/var/lib/purser/purser.db
export PURSER_AUDIT_PATH=/var/lib/purser/audit.db
purser serve --host 0.0.0.0 --port 8000

# Multi-instance: SQLite/MySQL storage + Redis coordination
export PURSER_COORDINATION=redis
export PURSER_REDIS_URL=redis://localhost:6379
# add PURSER_STORAGE=mysql PURSER_MYSQL_URL=mysql://user:pass@host/db for MySQL

# CLI flags override environment variables
purser serve --storage sqlite --sqlite-path ./purser.db --coordination redis --redis-url redis://localhost:6379
```

The embedded API accepts the same configuration:

```python
ps = Purser(
    storage="sqlite",
    coordination="redis",
    sqlite_path="/var/lib/purser/purser.db",
    redis_url="redis://localhost:6379",
)
```

Purser separates two planes: the **storage plane** (resource catalog, states, audit; `sqlite` / `mysql`, durable) and the **coordination plane** (runtime leases, heartbeats, wakeups; `memory` / `redis`). Pool-level scheduling parameters can be passed as fields or selected through profiles such as `profile="validated"`:

```python
await ps.create_pool(
    name="demo",
    kind="local",
    acquire_mode="lease",
    lease_ttl=120,
    profile="validated",
)
```

For multi-instance deployments, enable persistence on Redis rather than using it as a pure cache. See the [configuration reference](docs/reference/configuration.md) for all fields and merge order.

## Documentation

- [Documentation home](https://kusen-alpha.github.io/purser/) — installation, quickstarts, and role-based guides
- Guides: [availability](docs/guides/availability.md), [lease lifecycle](docs/guides/lease-lifecycle.md), [import and validation](docs/guides/import-and-validate.md), [multi-instance deployment](docs/guides/multi-instance.md), [facades](docs/guides/facades.md)
- Reference: [Python API](docs/reference/python-api/index.md), [REST API](docs/reference/rest-api/index.md), [configuration](docs/reference/configuration.md), [resource adapters](docs/reference/resource-adapters.md), [errors](docs/reference/errors.md), [state machine](docs/reference/state-machine.md)
- Examples: [examples/quickstart.py](examples/quickstart.py)

To build the docs locally:

```bash
pip install -r requirements-docs.txt
mkdocs serve -a 127.0.0.1:8001   # http://127.0.0.1:8001
```

## Ecosystem

- [pcrawl](https://github.com/kusen-alpha/pcrawl) — Scrapy-inspired crawling runtime with native purser leases
- [crawlflow](https://github.com/kusen-alpha/crawlflow) — embeddable workflow orchestration with durable state and a REST control plane

## License

MIT
