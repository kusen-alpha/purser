[English](README.md) | 简体中文

# Purser

**面向 Python 的通用资源调度库。**

将任意可租用对象——代理、账号、浏览器会话、API 密钥、连接——纳入受管资源池，统一提供显式生命周期状态、健康验证、配额、公平分配与租约。Purser 保持调度内核通用，资源差异由可插拔适配器承载。

[![CI](https://github.com/kusen-alpha/purser/actions/workflows/ci.yml/badge.svg)](https://github.com/kusen-alpha/purser/actions/workflows/ci.yml)
[![Python](https://img.shields.io/badge/python-3.10%2B-3776AB)](https://www.python.org/)
[![License: MIT](https://img.shields.io/badge/license-MIT-green.svg)](LICENSE)
[![Docs](https://img.shields.io/badge/docs-kusen--alpha.github.io%2Fpurser-0f766e)](https://kusen-alpha.github.io/purser/)

## 为什么选择 Purser

- **通用内核，适配器插件。** 内核负责状态机、调度、租约与后端一致性；资源特定的行为收敛在 `ResourceAdapter` 中。
- **异步优先。** 完整数据路径构建在 `asyncio` 之上，单事件循环、常见路径无锁竞争。
- **后端可插拔。** 存储面（`memory`、`sqlite`、`mysql`）与协调面（`memory`、`redis`）可独立选择；从内存演进到持久化或多实例部署无需修改业务代码。
- **词汇清晰统一。** 资源按显式状态流转；调用方通过 `acquire`、`validate`、`ban` 与 `release` 操作租约。
- **默认安全。** 租约 TTL、心跳、配额、健康检查与审计轨迹让故障可恢复、可追踪。

## 快速开始

要求 Python 3.10+。

```bash
pip install pypurser   # 分发名：pypurser；导入名：purser
```

从源码检出安装时使用 `pip install -e .`。

核心安装已包含载荷加密支持，并可使用 `memory` 后端离线运行。可选能力按需安装依赖：

| 能力 | 安装方式 |
| --- | --- |
| Redis 协调 | `pip install "redis>=5"` |
| MySQL 存储 | `pip install aiomysql` |
| REST API 与 Web 控制台 | `pip install fastapi uvicorn` |
| HTTP 门面 | `pip install httpx` |

下面的示例创建账号池、导入两个资源并租用一个：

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

内置 `account` 资源默认采用人工验活，可离线使用；内置 `proxy` 资源会执行真实网络探测。`acquire()` 与 `lease()` 首次调用时自动启动运行时；使用 `await ps.close()`（或 `async with ps:`）完成清理。

池默认使用 `acquire_mode="stateless"`：租约不占用槽位，上下文管理器只反馈用量与结果。需要槽位上限、互斥或消费者并发上限时，使用 `acquire_mode="lease"`。

## 核心模型

| 关注点 | Purser 提供的能力 |
| --- | --- |
| 资源模型 | 类型化 `Resource` 子类与 `ResourceAdapter` 插件，支持自定义验活与生成钩子。 |
| 生命周期 | 显式状态：`NEW`、`VALIDATING`、`IDLE`、`ACTIVE`、`FULL`、`QUARANTINED`、`SUSPENDED`、`QUOTA_EXHAUSTED`、`BANNED`、`LOST`、`DRAINING`、`ARCHIVED`。 |
| 调度 | 标签、槽位、配额、健康度、优先级与公平性控制、隔离、冷却与过期策略。 |
| 租约 | TTL、心跳续租、用量结果分类、强制撤销以及异常退出后的自动回收。 |
| 运维 | `pool.admin` 提供封禁、退役、验活、维护任务、报表、备份与审计。 |

Purser 区分两个独立平面：

| 面 | 职责 | 后端 |
| --- | --- | --- |
| 存储面 | 持久化资源目录、生命周期状态与审计数据 | `memory`、`sqlite`、`mysql` |
| 协调面 | 在途租约、心跳与唤醒 | `memory`、`redis` |

## 自定义资源

在 `Resource` 子类上声明类型化字段，并实现对应适配器。下面的离线适配器返回确定性验活结果，无需网络即可运行：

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

通过 `await ps.register_adapter(LocalAdapter())` 注册适配器，或将类直接传入 `create_pool(name="local", kind=LocalAdapter)`。随后获取类型化资源：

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

`host`、`port`、`country`、`province`、`city` 等声明字段会合并进 `payload` 并作为类型属性暴露；未声明键作为自定义载荷保留，可通过 `resource.extra` 访问。

导入验活默认使用 `auto`：小批量在导入时同步验活，大批量转入后台验活。可显式设置 `import_validate="on_import" | "batch" | "none"` 获得确定行为；`none` 会将资源保留在 `NEW`，直到调用 `await pool.admin.validate(rid=...)`。

## 租约与管理

管理操作位于 `pool.admin`，使数据面聚焦于 `acquire`、`lease`、`release` 与 `renew`：

```python
await pool.admin.ban(rid="r2", reason="dead upstream")
await pool.admin.drain(rid="r3", reason="rotate")
await pool.admin.maintain(name="validating_gc")
```

错误对象提供 `code` 与 `retryable` 属性；可导入 `is_retryable` 驱动重试循环。`release(..., outcome=...)` 同时接受 `UsageOutcome` 与字符串值（如 `"banned"`）。

## 多进程

调度进程持有唯一的 `Purser`；工作进程通过 `ProcessPurser.worker(address)` 或 `SyncProcessPurser.worker(address)` 获取缓存的进程级门面，并用 `ensure_pool()` 访问资源池。池对象覆盖数据面与只读目录（`acquire`、`lease`、`release`、`renew`、`stats`、`query`、`counts`、`get`），IPC 调用在线程池中执行，不阻塞事件循环。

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
    freeze_support()  # Windows / spawn 必需
    asyncio.run(main())
```

`worker(address, resource_types={"proxy": ProxyResource})` 会在跨进程时把 `lease.resource` 恢复为已注册的类型类。所有租约视图都满足 `LeaseView` 协议（`token`、`pool`、`rid`、`payload`、`resource`、`used`、`outcome`、`expired()` 等），异步、同步与远程代码可共享同一套只读逻辑。

## 服务模式

```bash
pip install pypurser
pip install fastapi uvicorn   # 可选服务端依赖
purser serve --host 0.0.0.0 --port 8000
# 或
python -m purser.launcher serve
```

浏览器打开 `http://127.0.0.1:8000` 使用内置控制台：创建资源池、导入与验活资源、查看租约与审计、管理备份。自动化程序可直接调用 REST API；OpenAPI 文档位于 `/docs`。

## 部署与配置

`purser serve` 通过环境变量与 CLI 参数配置：

```bash
# 单机：SQLite 持久化 + 内存调度
export PURSER_STORAGE=sqlite
export PURSER_SQLITE_PATH=/var/lib/purser/purser.db
export PURSER_AUDIT_PATH=/var/lib/purser/audit.db
purser serve --host 0.0.0.0 --port 8000

# 多实例：SQLite/MySQL 存储 + Redis 协调
export PURSER_COORDINATION=redis
export PURSER_REDIS_URL=redis://localhost:6379
# MySQL 存储追加：PURSER_STORAGE=mysql PURSER_MYSQL_URL=mysql://user:pass@host/db

# CLI 参数优先于环境变量
purser serve --storage sqlite --sqlite-path ./purser.db --coordination redis --redis-url redis://localhost:6379
```

嵌入式 API 接受相同配置：

```python
ps = Purser(
    storage="sqlite",
    coordination="redis",
    sqlite_path="/var/lib/purser/purser.db",
    redis_url="redis://localhost:6379",
)
```

池级调度参数可作为字段传入，也可通过 `profile="validated"` 等预设选择：

```python
await ps.create_pool(
    name="demo",
    kind="local",
    acquire_mode="lease",
    lease_ttl=120,
    profile="validated",
)
```

多实例部署应为 Redis 启用持久化，而非仅作为纯缓存使用。全部字段与合并顺序见[配置参考](docs/reference/configuration.md)；部署加固见[生产检查清单](docs/guides/production-checklist.md)。

## 文档导航

完整文档：**https://kusen-alpha.github.io/purser/**

| 目标 | 入口 |
| --- | --- |
| 首次上手 | [安装](docs/getting-started/install.md) -> [嵌入式快速开始](docs/getting-started/quickstart-async.md) |
| 教程 | [代理池](docs/tutorials/proxy-pool.md)、[账号 + 代理组合租约](docs/tutorials/account-proxy-bundle.md)、[从脚本到服务](docs/tutorials/script-to-service.md) |
| 核心语义 | [资源可用性](docs/guides/availability.md)、[租约生命周期](docs/guides/lease-lifecycle.md)、[导入与验活](docs/guides/import-and-validate.md)、[状态机](docs/reference/state-machine.md) |
| 服务与运维 | [服务快速开始](docs/getting-started/quickstart-service.md)、[Web 控制台](docs/guides/web-console.md)、[运维操作](docs/guides/operations.md)、[多实例部署](docs/guides/multi-instance.md) |
| 集成方式 | [门面](docs/guides/facades.md)、[同步门面](docs/guides/sync-facade.md)、[多进程](docs/guides/multiprocessing.md)、[自定义适配器](docs/guides/custom-resource-adapter.md) |
| 参考 | [Python API](docs/reference/python-api/index.md)、[REST API](docs/reference/rest-api/index.md)、[配置](docs/reference/configuration.md)、[错误](docs/reference/errors.md)、[错误码](docs/reference/error-codes.md) |
| 安全 | [安全指南](docs/guides/security.md)、[安全策略](SECURITY.md) |

## 开发与贡献

```bash
pip install -e . -r requirements-dev.txt

ruff check .
mypy purser
pytest -q

pip install -r requirements-docs.txt
mkdocs build --strict
```

代码约定、矩阵测试与发布流程见 [CONTRIBUTING.md](CONTRIBUTING.md) 与 [docs/contributing/](docs/contributing/index.md)。

## 生态

- [pcrawl](https://github.com/kusen-alpha/pcrawl) — 原生支持 purser 租约的 Scrapy 风格采集运行时
- [crawlflow](https://github.com/kusen-alpha/crawlflow) — 支持持久化状态与 REST 控制面的可嵌入工作流编排

## 许可证

MIT
