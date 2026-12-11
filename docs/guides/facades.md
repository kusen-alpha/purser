# 门面族与运行时选择

purser 只有一个内核，但内核可运行在三种本地运行时中：当前事件循环、专属线程、专属进程；同一内核也可以通过 HTTP 门面连接远端服务。门面族把不同运行时包装成相近的调用约定，让你按部署形态换一个类，业务代码不用改。

日常只需要两个入口：单进程用 `Purser`，同主机跨进程共享用 `ProcessPurser`（同步 worker 用 `SyncProcessPurser`）。`SyncPurser` 供同步代码使用，`ThreadPurser` 供 async 代码跨线程共享同一内核；`SyncThreadPurser` 是 `SyncPurser` 的子类，用来声明「`ThreadPurser` 的阻塞视图」这层配对（同一实现，行为一致）。

## 为什么没有 `AsyncPurser`

`Purser` 本身就是异步的：它的池数据面全是 `async`，直接在当前事件循环里运行。

需要换的从来不是“同步/异步”，而是内核放在哪里：

| 门面 | 内核位置 | 管理方法 | 池数据面 | 适用场景 |
| --- | --- | --- | --- | --- |
| `Purser` | 当前事件循环 | `async` | `async` | 纯异步应用、单进程 |
| `SyncPurser` | 专属事件循环线程 | 同步（阻塞） | 同步（阻塞） | 同步代码、线程池 |
| `SyncThreadPurser` | 专属事件循环线程 | 同步（阻塞） | 同步（阻塞） | `SyncPurser` 的子类；`ThreadPurser` 的阻塞视图，行为与 `SyncPurser` 相同 |
| `ThreadPurser` | 专属事件循环线程 | `async` | `async`（自动转线程） | 异步业务代码，但需要在线程间共享同一内核 |
| `ProcessPurser` | 本机子进程（调度进程） | `async`（IPC） | `async`（IPC） | 异步 worker 共享资源池 |
| `SyncProcessPurser` | 本机子进程（调度进程） | 同步（IPC） | 同步（IPC） | 同步 worker 共享资源池 |

本地门面遵循同一约定：

- 语法只由门面前缀决定：不带 `Sync` 的 `Purser` / `ThreadPurser` / `ProcessPurser` / `HttpPurser` 的管理方法（`register_adapter`、`create_pool`、`ensure_pool`、`get_pool`、`pool_names`、`delete_pool`、`start`、`close`）全部是协程，调用处一律用 `await`；`Sync*` 门面（`SyncPurser` / `SyncThreadPurser` / `SyncProcessPurser` / `SyncHttpPurser`）的同名方法全部阻塞。只读属性 `pools` 保持同步读写；
- `create_pool()` / `ensure_pool()` 的 `kind` 可传 kind 字符串或 `ResourceAdapter` 子类：传类时池对象绑定该资源类型（如 `SyncPool[Account]`），`lease.resource` 与 `get` / `require` / `query` 都保持该类型；进程门面传类时向调度进程隐式注册适配器；
- `delete_pool()` 同样遵循前缀约定：非 `Sync` 门面用 `await`，`SyncPurser` / `SyncProcessPurser` 直接调用；
- 池对象都提供同一套数据方法（`acquire` / `release` / `renew` / `stats` / `upsert` / `generate`、以及 `lease()` 上下文）；运维操作统一放在 `pool.admin` 命名空间（`ResourcePool` 19 项，同步门面 18 项）；
- 所有租约对象都自带完整的生命周期方法（`mark_used` / `expired` / `renew` / `release` / `ban`），语法跟随租约类型：`Lease` / `HttpLease` / `RemoteLease` / `ThreadLease` 为协程（用 `await`），`SyncLease` / `SyncHttpLease` / `SyncRemoteLease` 为阻塞调用。`Purser` 交出 `Lease`，`ProcessPurser` 交出 `RemoteLease`，`SyncProcessPurser` 交出 `SyncRemoteLease`；`ThreadPurser` 交出 `ThreadLease`（协程包装，语义同 `SyncLease`），`SyncPurser` / `SyncThreadPurser` 交出 `SyncLease`。调用点只写一种语法，属性读写保持同步；
- `RemotePool` 经 IPC 在调度进程中执行数据面与只读目录方法（`query` / `counts` / `get` / `require` / `count_matching` / `batches` / `leases` / `describe`），并在 `connect()` 时做一次 `stats` 往返以填充 `kind` / `profile`；
- 同步 worker 用 `SyncProcessPurser.worker(address)` 取得 `SyncRemotePool`（进程级缓存，可跨任务复用），阻塞数据面与 `SyncPool` 同名同语义，同样提供只读目录与 `admin.ban` / `admin.unban`；
- `ResourcePool` 提供 `async start()` / `async close()`；门面对象（`Purser` / `ThreadPurser` / `ProcessPurser`）用 `async with`，池对象不经由 `async with`，`ThreadPool` 的生命周期由所属门面托管；`RemotePool` / `SyncRemotePool` 的池生命周期归调度进程，客户端只负责关闭连接（`await pool.aclose()` / `pool.close()`，或 `async with` / `with`）。

### 能力矩阵

| 能力 | `ResourcePool` / `ThreadPool` | `SyncPool` | `RemotePool` / `SyncRemotePool` |
| --- | --- | --- | --- |
| 数据面（`acquire` / `release` / `renew` / `lease`） | 支持 | 支持（阻塞） | 支持（IPC；`SyncRemotePool` 阻塞） |
| 导入（`upsert` / `generate`） | 支持 | 支持 | 支持（IPC） |
| 只读目录（`query` / `counts` / `get` / `require` / `count_matching` / `leases` / `batches` / `describe`） | 支持（`ThreadPool` 未暴露 `batches` / `describe`） | 支持 | 支持（IPC） |
| 运维（`pool.admin`） | `ResourcePool` 19 项；`ThreadPool` 仅 `ban` / `unban` | 18 项 | 仅 `ban` / `unban`（其余经 `pool_call` 路由） |
| 批量获取（`acquire_many`） | `ResourcePool` / `ThreadPool` 支持 | 支持 | 未暴露 |
| 令牌与消费者运维（`lease_by_token` / `release_consumer`） | 支持 | 支持 | 未暴露 |
| 报告 / 备份 / 事件（`report_usage` / `backup` / `restore` / `events`） | 属 `Purser` 管理层 | 属 `SyncPurser` 管理层 | 未提供 |

组合租约只在门面层提供：`Purser.bundle()` / `acquire_bundle()`，同步侧 `SyncPurser.acquire_bundle()`；池对象不暴露组合入口。

`Report/backup/event` 能力不随池对象暴露：`ThreadPurser` / `ProcessPurser` 目前只对齐池管理（`register_adapter` / `create_pool` / `ensure_pool` / `get_pool` / `pool_names` / `delete_pool`）。需要这些能力时直接使用 `Purser` 或 `SyncPurser`。

```python
from purser import AcquireRequest

async with ProcessPurser() as ps:
    await ps.register_adapter(adapter=AdapterSpec.of(MyAdapter, region="cn"))
    pool = await ps.create_pool(name="accounts", kind="myadapter")
    await pool.upsert(records=[{"id": "a1"}])
    async with pool.lease(req=AcquireRequest(consumer="worker-1")) as lease:
        ...
```

## HTTP 门面 {#http-facades}

`HttpPurser` 连接 `purser serve`，不在客户端进程内运行内核。安装可选依赖：

```bash
pip install httpx
```

```python
from purser import AcquireRequest, HttpPurser

async with HttpPurser("http://127.0.0.1:8000", api_key="...") as ps:
    pool = await ps.ensure_pool("proxies", "proxy")
    await pool.generate([{"host": "1.2.3.4", "port": 8080}])
    async with pool.lease(AcquireRequest(consumer="crawler")) as lease:
        print(lease.rid, lease.payload)
```

同步代码使用 `SyncHttpPurser`；它在专属事件循环线程中运行同一个异步客户端，公开方法均为阻塞调用：

```python
from purser import SyncHttpPurser

with SyncHttpPurser("http://127.0.0.1:8000", api_key="...") as ps:
    pool = ps.ensure_pool("proxies", "proxy")
    with pool.lease(consumer="crawler") as lease:
        print(lease.payload)
```

HTTP 门面与本地协议的有意差异：

- 管理面涉及网络 I/O，因此异步门面的 `create_pool` / `ensure_pool` / `get_pool` /
  `pool_names` / `delete_pool` 都是 `async`；同步门面全部阻塞。HTTP 门面不提供
  需要同步网络 I/O 的 `pools` 属性，请用 `await pool_names()` 或 `pool_names()` 枚举。
- 任意 Python 适配器仍在服务端本地 `register_adapter()`；HTTP 只查询 `/adapters`
  并调用 generate，不上传或执行适配器代码。
- `start()` / `close()` 只管理客户端连接和订阅，不启动或关闭远端池；池生命周期由服务端管理。
- 资源目录返回 JSON 视图字典，而不是服务端内存中的 `Resource` 实例；租约返回
  `HttpLease` / `SyncHttpLease`，提供 `mark_used()`、`expired()`、`renew()`、`release()`
  和上下文管理器。HTTP 租约没有租约级封禁（`ban()` 抛 `NotImplementedError`），
  封禁资源请用 `pool.admin.ban(rid, reason=...)`。
- HTTP 租约由服务端 `LeaseManager` 续约，客户端不启动第二条心跳。长任务仍需按 TTL
  主动续约，并在退出时归还。
- 写请求默认不重试；显式 `retry_writes=True` 时，单次调用及内部重试复用同一个
  `Idempotency-Key`。读取默认有限重试，`409` 等业务冲突不会自动重试。

事件同时支持异步迭代与回调；同步门面提供阻塞迭代器：

```python
async for event in ps.events(pool="proxies", after_seq=0):
    print(event)

await ps.subscribe(lambda event: print(event), pool="proxies")
```

池级游标是整数；全局 `/events` 使用带版本的多池游标，每池 `v` 标识当前事件来源，避免直接合并进程内池级与 SQL 全局数据库的不同序号空间。两类游标不能混用。服务端返回 `410` 表示游标已过期，客户端使用 `resume_from` 重新订阅。

## ThreadPurser

`ThreadPurser` 复用 `SyncThreadPurser`（即 `SyncPurser` 的子类）：内核运行在 `purser-sync-loop` 线程里，每个数据面调用通过 `asyncio.to_thread` 落到内核线程。适合“业务是 async，但内核要跨线程共享”的场景——例如一个事件循环在运行业务负载、另一个线程在做运维操作。

- 多个调用线程 / 事件循环可以安全共享同一个 `ThreadPurser`；
- 管理方法与数据面都是协程，`await` 语法与 `Purser` 完全一致；获取的是 `ThreadLease`，生命周期方法同样是协程，底层经 `asyncio.to_thread` 落到内核线程；
- 事件回调仍在线程池里执行，规则与 [同步 Purser](sync-facade.md) 相同；
- `ThreadPurser` 与 `ThreadPool` 不可 pickle；`close()` 只会关闭自己创建的 `SyncThreadPurser`，attach 模式（`ThreadPurser(sync=...)`）不会关闭外部内核。

```python
async with ThreadPurser() as ps:
    await ps.register_adapter(adapter=MyAdapter())
    pool = await ps.create_pool(name="accounts", kind="myadapter")
    await pool.upsert(records=records)
    async with pool.lease(consumer="worker") as lease:
        print(lease.payload)
```

## ProcessPurser

`ProcessPurser` 是多进程场景的默认入口：把本地调度进程包成 Purser 形状，调度进程是唯一权威；`SyncProcessPurser` 是其阻塞版，供同步 worker 使用。两者共享同一套生命周期：

- **owned**（默认）：构造并启动自己的调度进程，`close()` 会关掉它；
- **attach**（`address=` 或 `attach()`）：连接一个已存在的调度进程，`close()` 只关自己的 client；
- **worker**（`worker(address)`）：进程级缓存的 attach 门面，worker 进程内第一次调用时建连，之后的任务复用同一个门面、连接与池句柄。

```python
# 父进程：owned
async with ProcessPurser(storage="sqlite", sqlite_path="purser.db") as ps:
    await ps.register_adapter(adapter=AdapterSpec.of(MyAdapter))
    await ps.create_pool(name="accounts", kind="myadapter")
    address = ps.address.to_env()      # 交给子进程

# 子进程：attach（只含 address，可 pickle）
ps = ProcessPurser(address=address)
await ps.start()
pool = await ps.ensure_pool(name="accounts", kind="myadapter")   # 已存在则接上，未存在则创建
```

同步 worker 用阻塞版，语法同 `SyncPurser`：

```python
from purser import SyncProcessPurser

ps = SyncProcessPurser.worker(address)   # 每进程缓存；缺省读 PURSER_LOCAL_SCHEDULER
pool = ps.ensure_pool(name="accounts", kind="myadapter")
with pool.lease(consumer="worker-1") as lease:
    print(lease.payload)
# 不要在任务内 close；进程结束时 SyncProcessPurser.close_worker()
```

要点：

- `ProcessPurser.create_pool()` 返回 `purser.RemotePool`，`SyncProcessPurser` 返回 `purser.SyncRemotePool`；数据面都与本地池同名同语义；
- attach 模式只持有地址与资源类型，因此可以 pickle 后传给子进程或线程池；owned 模式与 `Purser` 一样拒绝 pickle（`IsolationConflict`）；
- 管理调用会按需启动 owned 调度进程，因此可以在 `start()` 之前先 `create_pool()`；`start()` 本身是一次健康检查；
- `register_adapter` 只能传可跨 IPC 的描述：`AdapterSpec`、`{"path": ..., "kwargs": ...}` 映射、零参类，或零参可构造的实例。带 live 状态的 adapters 请在构造时用 `adapters=` 传入；
- `with ps.env():` 在块内把地址写入 `PURSER_LOCAL_SCHEDULER`，供子进程零参 `ProcessPurser.worker()` / `SyncProcessPurser.worker()` 自动读取，退出块或 `close()` 时恢复原值；需要长期发布用 `ps.install_env()`。也可以跳过 env，直接把 `ps.address` 作为任务参数传给 `worker(address)`；
- worker 进程用 `worker(address)` 共享一条连接与一组池句柄；`close_worker()`（异步 `await ProcessPurser.close_worker()`）在进程结束时统一关闭。需要独立连接句柄时，用 `attach()` / `address=` 直接构造 attach 门面。

### AdapterSpec 与远程注册

```python
from purser import AdapterSpec

await ps.register_adapter(adapter=AdapterSpec.of(MyAdapter, region="cn"))
```

`AdapterSpec.of(Cls, **kwargs)` 要求：

- 类是模块顶层可导入的（`module:qualname`，不允许 `<locals>`）；
- 构造参数可 JSON 序列化。

调度进程收到后会在自己的进程内 `import` 并实例化。IPC 已有 authkey，视为可信通道；不要用它加载不受信任的路径。

## 如何选择

```text
内核在本进程，业务是 async              → Purser（默认选择）
内核在本机子进程，多个 worker 共享      → ProcessPurser（异步 worker）/ SyncProcessPurser（同步 worker）
内核在本进程，业务是同步代码            → SyncPurser
内核在本进程，但要跨线程给 async 用     → ThreadPurser
```

pcrawl 是这套约定的一个使用者：`PurserRuntime` 做运行模式选择（inline/async → `Purser`，thread/process → `ProcessPurser`），并把 `purser_runtime` 以统一门面交给 Spiders。多线程模式仍走 `ProcessPurser`，以保证与多进程一致的行为；`ThreadPurser` 目前不接入 pcrawl。

## 进程边界 {#process-boundary}

- **同进程内的两个 `Purser` 实例不能共享** SQLite 文件、MySQL 库、Redis DB 或适配器实例；半共享会产生无法对账的租约/槽位视图，库在装配时抛 `IsolationConflict`。同线程共享一个实例是推荐用法。
- **一个实例不能跨进程共享**：不可 pickle；`fork` 继承的实例在子进程首次调用时报错。
- 需要跨进程共享同一资源集合时，用 `ProcessPurser` / `SyncProcessPurser`（worker 侧 attach 后 `ensure_pool`），不要传递 `Purser` 对象。
- `PURSER_ALLOW_SHARED_BACKENDS=1` 只对“一个进程内模拟多主机”的测试脚手架放宽后端身份校验，不改变跨进程隔离。

相关页面：[同步 Purser](sync-facade.md#threadpool)、[多进程使用](multiprocessing.md)。
