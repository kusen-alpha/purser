# Purser

**General-purpose resource scheduling for Python.**

Turn anything you can lease—proxies, accounts, browser sessions, API keys, connections—into a managed pool with explicit lifecycle states, health validation, quotas, fair allocation, and leases. Purser keeps the scheduling kernel generic; resource-specific behavior lives in pluggable adapters.

[![CI](https://github.com/kusen-alpha/purser/actions/workflows/ci.yml/badge.svg)](https://github.com/kusen-alpha/purser/actions/workflows/ci.yml)
[![Python](https://img.shields.io/badge/python-3.10%2B-3776AB)](https://www.python.org/)
[![License: MIT](https://img.shields.io/badge/license-MIT-green.svg)](LICENSE)
[![Docs](https://img.shields.io/badge/docs-kusen--alpha.github.io%2Fpurser-0f766e)](https://kusen-alpha.github.io/purser/)

[English](README.md) | [简体中文](README.zh-CN.md)

## Why Purser

- **Generic core, adapter plugins.** The kernel owns the state machine, scheduling, leases, and backend consistency. Resource-specific behavior lives in a `ResourceAdapter`.
- **Async-first.** The full data path is built on `asyncio`, with one event loop and no lock contention in the common path.
- **Pluggable backends.** Choose the storage plane (`memory`, `sqlite`, `mysql`) and coordination plane (`memory`, `redis`) independently. Start in-memory and switch to persistent or multi-instance deployment without changing business code.
- **One clear vocabulary.** Resources move through explicit states; callers `acquire`, `validate`, `ban`, and `release` leases.
- **Safe by default.** Lease TTLs, heartbeats, quotas, health checks, and audit trails make failures recoverable instead of silent.

## Quickstart

Requires Python 3.10+.

```bash
pip install pypurser   # distribution: pypurser, import: purser
```

From a source checkout, use `pip install -e .`.

The core install includes payload encryption support and works offline with the `memory` backends. Optional capabilities load their own dependencies on demand:

| Capability | Install |
| --- | --- |
| Redis coordination | `pip install "redis>=5"` |
| MySQL storage | `pip install aiomysql` |
| REST API and web console | `pip install fastapi uvicorn` |
| HTTP facade | `pip install httpx` |

The following example creates an account pool, imports two resources, and leases one:

```python
import asyncio

from purser import AcquireRequest, Purser


async def main() -> None:
    ps = Purser()
    pool = await ps.create_pool(name="accounts", kind="account")
    await pool.upsert(
        records=[
            {"id": "a1", "username": "alice"},
            {"id": "a2", "username": "bob"},
        ]
    )

    async with pool.lease(AcquireRequest(consumer="worker-a")) as lease:
        print(lease.rid, lease.resource.username)

    print(await pool.counts(by_name=True))
    await ps.close()


asyncio.run(main())
```

Built-in `account` resources validate manually by default and work offline; built-in `proxy` resources run real network probes. `acquire()` and `lease()` start the runtime on first use. Call `await ps.close()` (or use `async with ps:`) to clean up.

Pools default to `acquire_mode="stateless"`, where leases do not occupy slots and the context manager only reports usage and outcome. Use `acquire_mode="lease"` when you need slot limits, mutual exclusion, or per-consumer concurrency caps.

## Core Model

| Concern | What Purser provides |
| --- | --- |
| Resource model | Typed `Resource` subclasses and `ResourceAdapter` plugins with custom validation and generation hooks. |
| Lifecycle | Explicit states (`NEW`, `VALIDATING`, `IDLE`, `ACTIVE`, `FULL`, `QUARANTINED`, `SUSPENDED`, `QUOTA_EXHAUSTED`, `BANNED`, `LOST`, `DRAINING`, `ARCHIVED`). |
| Scheduling | Tags, slots, quotas, health, priority and fairness controls, isolation, cool-downs, and expiration. |
| Leases | TTL, heartbeat renewal, usage outcomes, forced revocation, and automatic recovery after abnormal exits. |
| Operations | `pool.admin` for ban, drain, validation, maintenance, reporting, backup, and audit. |

Purser separates two independent planes:

| Plane | Purpose | Backends |
| --- | --- | --- |
| Storage plane | Durable resource catalog, lifecycle state, audit data | `memory`, `sqlite`, `mysql` |
| Coordination plane | In-flight leases, heartbeats, wake-ups | `memory`, `redis` |

## Custom Resources

Declare typed fields on a `Resource` subclass and implement a matching adapter. This offline adapter returns a deterministic health result so the example runs without network access:

```python
from dataclasses import dataclass
from typing import Annotated

from purser import HealthReport, PayloadField, Resource, ResourceAdapter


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
```

Register the adapter with `await ps.register_adapter(LocalAdapter())` or pass the class directly to `create_pool(name="local", kind=LocalAdapter)`. Then lease the typed resource:

```python
ps = Purser(maintenance_enabled=False)
pool = await ps.create_pool(name="local", kind=LocalAdapter)
await pool.upsert(
    records=[
        {"id": "r1", "tags": ["us-east"], "host": "10.0.0.1", "port": 9001},
        {"id": "r2", "tags": ["eu-west"], "host": "10.0.0.2"},
    ]
)

async with pool.lease(AcquireRequest(consumer="worker-a", tags=["us-east"])) as lease:
    print(lease.rid, lease.resource.host, lease.resource.port)

await ps.close()
```

`host`, `port`, `country`, `province`, `city`, and other declared fields are typed attributes merged into `payload`. Undeclared keys are preserved as custom payload and exposed through `resource.extra`.

Import validation defaults to `auto`: small batches are validated synchronously during import, while larger batches validate in the background. Set `import_validate="on_import" | "batch" | "none"` for deterministic behavior; `none` stores resources in `NEW` until you call `await pool.admin.validate(rid=...)`.

## Leases & Administration

Administrative operations live under `pool.admin`, keeping the data plane focused on `acquire`, `lease`, `release`, and `renew`:

```python
await pool.admin.ban(rid="r2", reason="dead upstream")
await pool.admin.drain(rid="r3", reason="rotate")
await pool.admin.maintain(name="validating_gc")
```

Errors expose `code` and `retryable`; import `is_retryable` to drive retry loops. `release(..., outcome=...)` accepts both `UsageOutcome` and string values such as `"banned"`.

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

Pool-level scheduling parameters can be passed as fields or selected through profiles such as `profile="validated"`:

```python
await ps.create_pool(
    name="demo",
    kind="local",
    acquire_mode="lease",
    lease_ttl=120,
    profile="validated",
)
```

For multi-instance deployments, enable persistence on Redis rather than using it as a pure cache. See the [configuration reference](docs/reference/configuration.md) for all fields and merge order, and the [production checklist](docs/guides/production-checklist.md) for deployment hardening.

## Documentation

Full documentation: **https://kusen-alpha.github.io/purser/**

| Goal | Start here |
| --- | --- |
| First steps | [Install](docs/getting-started/install.md) -> [Async quickstart](docs/getting-started/quickstart-async.md) |
| Tutorials | [Proxy pool](docs/tutorials/proxy-pool.md), [Account + proxy bundles](docs/tutorials/account-proxy-bundle.md), [Script to service](docs/tutorials/script-to-service.md) |
| Core semantics | [Availability](docs/guides/availability.md), [Lease lifecycle](docs/guides/lease-lifecycle.md), [Import and validation](docs/guides/import-and-validate.md), [State machine](docs/reference/state-machine.md) |
| Service and operations | [Service quickstart](docs/getting-started/quickstart-service.md), [Web console](docs/guides/web-console.md), [Operations](docs/guides/operations.md), [Multi-instance](docs/guides/multi-instance.md) |
| Integration | [Facades](docs/guides/facades.md), [Sync facade](docs/guides/sync-facade.md), [Multiprocessing](docs/guides/multiprocessing.md), [Custom adapters](docs/guides/custom-resource-adapter.md) |
| Reference | [Python API](docs/reference/python-api/index.md), [REST API](docs/reference/rest-api/index.md), [Configuration](docs/reference/configuration.md), [Errors](docs/reference/errors.md), [Error codes](docs/reference/error-codes.md) |
| Security | [Security guide](docs/guides/security.md), [Security policy](SECURITY.md) |

## Development & Contributing

```bash
pip install -e . -r requirements-dev.txt

ruff check .
mypy purser
pytest -q

pip install -r requirements-docs.txt
mkdocs build --strict
```

See [CONTRIBUTING.md](CONTRIBUTING.md) and [docs/contributing/](docs/contributing/index.md) for conventions, matrix testing, and the release process.

## Ecosystem

- [pcrawl](https://github.com/kusen-alpha/pcrawl) — Scrapy-inspired crawling runtime with native purser leases
- [crawlflow](https://github.com/kusen-alpha/crawlflow) — embeddable workflow orchestration with durable state and a REST control plane

## License

MIT
