[English](README.md) | 简体中文

# Purser

通用资源调度库：把任意可租用对象统一为资源，按状态、健康度、配额与公平性规则完成**获取（acquire）、验活（validate）、封禁（ban）与归还（release）**。

遵循三条设计原则：

- **通用内核 + 适配器插件**：内核只关心状态机、调度、租约与后端一致性，不同资源的类型差异全部收敛到 `ResourceAdapter` 插件。
- **异步优先**：全链路 `asyncio`，单事件循环内零锁竞争。
- **后端可插拔**：存储面（`memory` / `sqlite` / `mysql`）与协调面（`memory` / `redis`）独立选择；`memory` 开箱即用，`redis` 提供多进程共享租约与唤醒，切换后端不需要修改业务代码。

## 快速开始（嵌入式）

```bash
python -m venv .venv
.venv/Scripts/pip install pypurser   # 分发名 pypurser，导入名 purser
```

安装会自动带上 `cryptography`（密文字段）、`typing_extensions`（Python < 3.13）与 Windows 下的 `tzdata`；嵌入式内核与 `memory` 后端开箱即用。
其余能力所需库按需自行安装（Redis 协调 `pip install "redis>=5"`、MySQL 存储 `pip install aiomysql`、
HTTP 门面 `pip install httpx`、服务端 `pip install fastapi uvicorn`），未安装且未使用不受影响。

```python
import asyncio
from purser import Purser

async def main():
    ps = Purser()
    pool = await ps.create_pool(name="proxies", kind="proxy")
    await pool.upsert(
        records=[{"host": "1.2.3.4", "port": 8080, "country": "US", "tags": ["http"]}]
    )

    async with pool.lease(consumer="crawler-a", tags=["http"]) as lease:
        res = lease.resource  # acquire 时加载的类型化快照，无需再次读取存储
        print(res.host, res.port, res.country, res.extra)  # 8080 已是 int

asyncio.run(main())
```

> 示例会真实探测 `example.com`：`1.2.3.4:8080` 无法通过验活。想离线验证流程，
> 参照 [examples/quickstart.py](examples/quickstart.py) 注册一个 `validate()`
> 恒为 OK 的自定义 `ResourceAdapter`。

至此完成：首次 `acquire` 会自动启动运行时，结束时用 `await ps.close()`（或
`async with ps:`）做清理。池默认 `acquire_mode="stateless"`：`acquire()` 返回
`StatelessLease`（`Lease` 子类，`tracked=False`），取样不占槽位，`lease()` 退出时只反馈
用量与 `outcome`，无需归还；需要槽位、互斥或消费者上限时建池传 `acquire_mode="lease"`，
返回 `Lease`（`tracked=True`）。手动路径用 `await pool.acquire(consumer=...)` +
`await pool.release(lease)`（stateless 下 `release` 可省略，只用于反馈）。

低频管理操作（封禁、排空、强制撤销、维护任务）统一放在 `pool.admin` 命名空间，
让数据面只保留 acquire / lease / release / renew 几个动词：

```python
await pool.admin.ban(rid="p2", reason="dead upstream")
await pool.admin.drain(rid="p3", reason="rotate")
await pool.admin.maintain(name="validating_gc")
```

> `tags` 是用户标签，只用于调度筛选；`host` / `port` / `country` / `province` /
> `city` / `district` 等是类型化字段，读取时自动合并进 `payload`。字典导入中未
> 声明的键不会丢弃，而是作为自定义 payload 保存，可通过 `Resource.extra` 读取。
> 字段声明与规范化规则见 [Python API 契约](docs/reference/python-api/resources.md)。

> 导入验活默认 `auto`：≤10 条记录在导入时同步验活（导入返回即可用），更多记录
> 自动转后台任务（导入立即返回，首次 `acquire()` 等待验活完成）。需要固定行为时
> 显式传 `import_validate="on_import" | "batch" | "none"`；`none` 只入库，
> 资源停在 `NEW`，要用 `await pool.admin.validate(rid=<id>)` 手动验活。详见
> [导入与验活](docs/guides/import-and-validate.md)。

> `close()` 之后再 acquire 会抛 `NotStarted`（可从顶层导入）；同一进程内重启
> 不受支持，新建一个 `Purser` 即可。

### 同机多进程：`ProcessPurser`

调度进程持有唯一的 `Purser`；worker 进程用 `SyncProcessPurser.worker(address)` /
`ProcessPurser.worker(address)` 取得进程级缓存的门面，再 `ensure_pool()` 取池。池对象覆盖数据面与
只读目录（`acquire`/`lease`/`release`/`renew`/`stats`/`query`/`counts`/`get` 等；IPC 调用在线程池中
执行，不阻塞事件循环）：

```python
import asyncio
import functools
from concurrent.futures import ProcessPoolExecutor
from multiprocessing import freeze_support

from purser import AcquireRequest, ProcessPurser, SyncProcessPurser


def task(seed: int, address) -> str:            # worker 进程
    ps = SyncProcessPurser.worker(address)
    pool = ps.ensure_pool(name="proxies", kind="proxy")
    with pool.lease(req=AcquireRequest(consumer=f"w{seed}")) as lease:
        return lease.rid


async def main() -> None:                       # 父进程
    async with ProcessPurser() as ps:
        pool = await ps.create_pool(name="proxies", kind="proxy")
        await pool.upsert(records=[{"host": "1.2.3.4", "port": 8080}])
        handle = functools.partial(task, address=ps.address)
        with ProcessPoolExecutor(max_workers=2) as ex:
            print(list(ex.map(handle, range(2))))


if __name__ == "__main__":
    freeze_support()                            # Windows / spawn 必需
    asyncio.run(main())
```

`worker(address, resource_types={"proxy": ProxyResource})` 后，跨进程的 `lease.resource` 会恢复为
类型化对象（未注册时是通用 `Resource`）。所有租约对象都满足 `LeaseView` 协议的核心成员
（`token` / `pool` / `rid` / `payload` / `resource` / `used` / `outcome` / `expired()`，
另有 `consumer` / `slots` / `started_at` / `expires_at` / `priority` / `trace_id` / `target` / `tracked` 等），
异步、同步、远端三种视图可以共用同一段只读代码。

`release(..., outcome=...)` 同时接受 `UsageOutcome` 与字符串值（如 `"banned"`）。异常对象带
`code` 与 `retryable`，可直接用 `from purser import is_retryable` 驱动重试。

## 服务模式（REST API + Web UI）

```bash
pip install pypurser
pip install fastapi uvicorn   # 服务端依赖，按需自行安装
purser serve --host 0.0.0.0 --port 8000
# 或
python -m purser.launcher serve
```

打开 http://127.0.0.1:8000 进入控制台。建池、导入、验活、租约、审计、报表与备份都在控制台完成；
自动化任务直接调用 REST API（`/docs` 为 OpenAPI 文档）。

## 部署与配置

`purser serve` 由环境变量与命令行参数驱动，无需手写 FastAPI 装配：

```bash
# 单机持久化：sqlite 存主数据 + 内存做调度
export PURSER_STORAGE=sqlite
export PURSER_SQLITE_PATH=/var/lib/purser/purser.db
export PURSER_AUDIT_PATH=/var/lib/purser/audit.db
purser serve --host 0.0.0.0 --port 8000

# 多实例：sqlite/mysql 存主数据 + redis 做跨实例调度
export PURSER_COORDINATION=redis
export PURSER_REDIS_URL=redis://localhost:6379
# mysql 另加：PURSER_STORAGE=mysql PURSER_MYSQL_URL=mysql://user:pass@host/db

# 也可以用命令行参数覆盖环境变量
purser serve --storage sqlite --sqlite-path ./purser.db --coordination redis --redis-url redis://localhost:6379
```

嵌入式用法一致：

```python
# 单机持久化：sqlite 存主数据 + 内存做调度
ps = Purser(storage="sqlite", coordination="memory",
            sqlite_path="/var/lib/purser/purser.db", audit_path="/var/lib/purser/purser.db")

# 多实例：sqlite/mysql 存主数据 + redis 做跨实例调度
ps = Purser(storage="sqlite", coordination="redis",
            sqlite_path="/var/lib/purser/purser.db",
            redis_url="redis://localhost:6379")
```

库分两个平面：**存储层**（资源主数据、状态、审计，sqlite/mysql，重启不丢）与**协调层**
（运行期租约、心跳、唤醒，memory/redis）。池级调度参数可按需传字段
（`await ps.create_pool(name="proxies", kind="proxy", acquire_mode="lease", lease_ttl=120)`），也可用 `profile="validated"`
等场景预设；完整字段与合并顺序见[配置](docs/reference/configuration.md)。注意多实例下 Redis 必须开启持久化，不能当纯缓存使用。

## 更多文档

文档站按“上手 / 教程 / 指南 / 参考”组织：

- [文档首页](docs/index.md)：安装、两个快速开始与按角色划分的文档地图。
- 指南：[资源可用性判定](docs/guides/availability.md)、[租约生命周期](docs/guides/lease-lifecycle.md)、[导入与验活](docs/guides/import-and-validate.md)、[多实例部署](docs/guides/multi-instance.md)、[门面选择](docs/guides/facades.md)。
- 参考：[Python API](docs/reference/python-api/index.md)、[REST API](docs/reference/rest-api/index.md)、[配置](docs/reference/configuration.md)、[内置资源适配器](docs/reference/resource-adapters.md)、[错误处理](docs/reference/errors.md)、[状态机](docs/reference/state-machine.md)。

本地构建：

```bash
pip install -r requirements-docs.txt
mkdocs serve -a 127.0.0.1:8001   # http://127.0.0.1:8001，避免与 purser serve 的 8000 端口冲突
```
