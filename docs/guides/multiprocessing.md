# 多进程使用

跨进程共享资源集合有两条路：**同主机多进程**用 `ProcessPurser`（IPC，不经过 HTTP），**跨主机或大规模**用 `purser serve` + Redis 多实例。共同的红线是：`Purser` / `SyncPurser` 实例**不可 pickle、不可跨进程传递**，每个进程必须自建实例，或用客户端连接共享的调度进程。

## 为什么实例不能跨进程

- `Purser` / `SyncPurser` / `SyncPool` 不可 pickle，尝试序列化抛 `IsolationConflict`；
- `fork` 继承的实例在子进程首次调用时报错；
- 同一进程内的两个实例不能共享同一 SQLite 文件、MySQL 库、Redis DB 或适配器实例（装配时抛 `IsolationConflict`）；半共享会产生无法对账的租约 / 槽位视图。

## 两条路径的选择

| 需求 | 方案 | 入口 |
| --- | --- | --- |
| 同主机多 worker 共享一批资源，不想引 Redis | `ProcessPurser` | `purser.ProcessPurser` |
| 跨主机、多实例横向扩容，需要 REST / Web UI | `purser serve` + Redis | [多实例部署](multi-instance.md) |
| 仅单进程内多线程 | `SyncPurser` | [同步 Purser](sync-facade.md#threadpool) |

## 同主机：ProcessPurser

调度进程持有唯一一个 `SyncPurser`、存储与协调；worker 进程不建内核实例，只通过地址连接。`ProcessPurser` 有两种生命周期：

- **owned**（默认）：父进程构造并启动调度进程，`close()` 关闭它；
- **attach**（`address=`）：worker 连接已存在的调度进程，`close()` 只关闭自己的连接。

父进程 owned、进程池 worker 通过地址连接的完整示例：

```python
# main.py
import asyncio
from concurrent.futures import ProcessPoolExecutor
from multiprocessing import freeze_support

from purser import AcquireRequest, ProcessPurser, SyncProcessPurser

_purser: SyncProcessPurser | None = None


def worker_init() -> None:
    global _purser
    _purser = SyncProcessPurser.attach()   # 地址取自 PURSER_LOCAL_SCHEDULER


def task(seed: int) -> str:
    assert _purser is not None
    pool = _purser.ensure_pool(name="proxies", kind="proxy")
    with pool.lease(req=AcquireRequest(consumer=f"p{seed}")) as lease:
        return lease.rid


async def main() -> None:
    async with ProcessPurser(storage="sqlite", sqlite_path="purser.db") as ps:
        pool = ps.create_pool(name="proxies", kind="proxy")
        await pool.upsert(records=[
            {"id": "p1", "host": "1.2.3.4", "port": 8080},
            {"id": "p2", "host": "5.6.7.8", "port": 3128},
        ])
        with ps.env():                  # 子进程继承 PURSER_LOCAL_SCHEDULER
            with ProcessPoolExecutor(
                max_workers=4, initializer=worker_init
            ) as ex:
                print(list(ex.map(task, range(8))))


if __name__ == "__main__":
    freeze_support()                   # Windows / spawn 必需
    asyncio.run(main())
```

worker 侧统一为“先获取 Purser，再从 Purser 获取池”，之后的 `lease` / `upsert` / `stats` / `admin` 调用与本地池完全一致：

```text
SyncProcessPurser(...) / ProcessPurser(...)
        ↓  ensure_pool(name, kind) / get_pool(name)
     池对象（SyncRemotePool / RemotePool）
        ↓
lease / release / upsert / stats / admin...
```

| worker 类型 | 入口 | 池对象 |
| --- | --- | --- |
| 同步（进程池 / 回调） | `SyncProcessPurser.attach()` 或 `SyncProcessPurser(address=...)` | `SyncRemotePool` |
| 异步 | `ProcessPurser.attach()` 或 `ProcessPurser(address=...)` | `RemotePool` |

`attach()` 从 `PURSER_LOCAL_SCHEDULER` 读取地址（由 `ps.env()` 发布）；需要显式交接时传 `address=ps.address`。异步 worker 的完整写法：

```python
# 异步 worker：attach 一个已存在的调度进程
ps = ProcessPurser(address=address)
await ps.start()
pool = ps.ensure_pool(name="proxies", kind="proxy")
async with pool.lease(req=AcquireRequest(consumer="w1")) as lease:
    ...
```

要点：

- `ps.env()` 把地址发布为 `PURSER_LOCAL_SCHEDULER`，子进程中的 `ProcessPurser.attach()` / `SyncProcessPurser.attach()` 自动读取，退出或 `close()` 时恢复；需要显式交接时用 `ps.address.to_env()` 或直接传 `ps.address`；
- owned 的 `close()` 会关闭调度进程，必须放在所有 worker 退出之后；attach 的 `close()` 只关闭自己的连接，worker 不得关闭调度进程；
- 自定义 `ResourceAdapter` 在 owned 构造时用 `adapters=[MyResourceAdapter()]` 传入，或经 `register_adapter(adapter=AdapterSpec.of(MyAdapter))` 远程注册；带 live 状态的实例只能走构造参数；
- `coordination="memory"` 也成立：协调状态始终在调度进程内，worker 只需地址；
- `task` / `worker_init` 必须在模块顶层定义，导入时不创建任何 purser 对象。

## 底层等价物：LocalScheduler

`ProcessPurser` owned 内部持有一个 `LocalScheduler`；后者负责进程启停并提供阻塞客户端。以下情况直接使用 `LocalScheduler`：

- 同步代码，不使用事件循环，希望阻塞式 `with sched.lease(...)`；
- 需要直接使用 `LocalSchedulerClient` / `SchedulerAddress` 做底层接入；
- 已有进程监督框架，只需要调度进程的启停封装。

```python
from concurrent.futures import ProcessPoolExecutor
from multiprocessing import freeze_support

from purser import AcquireRequest, LocalScheduler, SyncProcessPurser

_purser: SyncProcessPurser | None = None


def worker_init() -> None:
    global _purser
    _purser = SyncProcessPurser.attach()   # 读取 PURSER_LOCAL_SCHEDULER


def task(seed: int) -> str:
    assert _purser is not None
    pool = _purser.ensure_pool(name="proxies", kind="proxy")
    with pool.lease(req=AcquireRequest(consumer=f"p{seed}")) as lease:
        return lease.rid


if __name__ == "__main__":
    freeze_support()
    with LocalScheduler(storage="sqlite", sqlite_path="purser.db") as sched:
        sched.create_pool(name="proxies", kind="proxy")
        sched.upsert(pool="proxies", records=[
            {"id": "p1", "host": "1.2.3.4", "port": 8080},
        ])
        with sched.env():
            with ProcessPoolExecutor(max_workers=4, initializer=worker_init) as ex:
                print(list(ex.map(task, range(8))))
```

补充：

- `LocalScheduler` 默认 `start_method="spawn"`，worker 不继承任何 purser 状态，地址经 `PURSER_LOCAL_SCHEDULER` 传入；
- `SchedulerAddress` 可 pickle，也可直接作为子进程参数传给 `SyncProcessPurser(address=address)` 或 `ProcessPurser(address=address)`；
- worker 侧仍按“Purser → 池”的顺序使用；需要直接操作底层连接（多池共享一个 socket、自定义重连）时，才用 `LocalSchedulerClient`（见 [LocalScheduler 参考](../reference/local-scheduler.md)）；
- 阻塞客户端 API、错误表与协议细节见 [LocalScheduler 参考](../reference/local-scheduler.md)。

## 跨主机：服务多实例

多实例部署见 [多实例部署](multi-instance.md)：每个实例连同一套 `sqlite` / `mysql` + `redis`，通过 REST API 或各实例自己的客户端共享同一资源集合。仅配置后端不会自动启用控制面。此时注意：

- `PURSER_REDIS_URL` 只提供连接串，**不会**自动切换协调层；必须同时设置 `PURSER_COORDINATION=redis`。这些配置也不会自动启用控制面；启用控制面仍需显式调用 `enable_control_plane()`，默认要求停写排空，迁移现存租约时必须显式使用 `backfill=True` 并保证精确一致。
- 默认协调路径的 Redis 必须按持久化组件部署（AOF），丢失在途租约会导致同一资源被并发使用；启用控制面后以 SQL 为权威，Redis 投影可从 SQL 重建；
- worker 与实例之间不传 purser 对象，只通过服务地址交互。

## 常见问题

| 现象 | 原因 | 处理 |
| --- | --- | --- |
| `IsolationConflict`（pickle / 跨进程） | 传递了实例对象 | 每进程独立创建，共享走 `ProcessPurser` / 服务 |
| 子进程首次调用报错（fork 继承） | fork 继承了实例 | 用 `spawn`，子进程内重新构造或连客户端 |
| `SchedulerUnavailable` | 连不上调度进程 / 已关闭 | 检查进程存活与传入的地址 |
| worker 获取的数据不刷新 | `RemoteLease` 是快照 | 需要最新状态时重新 `acquire` / `stats` |
