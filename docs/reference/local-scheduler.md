# LocalScheduler

`LocalScheduler` 是 [`ProcessPurser`](../guides/facades.md) 的底层进程管理器：负责启动、关闭同机调度进程，并提供阻塞客户端与地址发布。日常多进程共享优先使用 `ProcessPurser`——owned 模式内部即为 `LocalScheduler`，attach 模式可直接在 worker 侧使用；本页保留给需要阻塞 API、底层客户端或自定义进程监督的场景。

调度进程通过 `multiprocessing.connection`（Windows 命名管道 / POSIX Unix socket）通信，不经过 HTTP，与 `purser serve` 是两套独立入口。

## 适用场景

- 同步代码需要阻塞式租约（`with sched.lease(...)`），不引入事件循环；
- 需要直接使用 `LocalSchedulerClient` / `SchedulerAddress` 做底层接入；
- 已有进程监督框架，只需要调度进程的启停封装。

普通多进程共享优先用 `ProcessPurser`；跨主机共享用 `purser serve` + Redis，需要 REST/UI 用服务模式。

## 结构

```text
父进程
  └─ LocalScheduler            # 创建并管理调度子进程
       └─ 调度子进程            # 唯一持有 SyncPurser、存储与协调
            ▲
            │ JSON over multiprocessing.connection
            │（长度前缀、单条上限 32 MB）
       ┌────┴────┐
     worker 1  worker 2 ...     # 各自持有 LocalSchedulerClient
```

默认 `start_method="spawn"`，因此调度进程不会继承父进程的 `Purser` 实例；适配器通过 `adapters=[...]` 显式传入并在子进程内注册。

## 启动调度进程

```python
from purser import AcquireRequest, LocalScheduler

with LocalScheduler(
    storage="sqlite",
    coordination="memory",      # 协调状态始终在调度进程内
    sqlite_path="/var/lib/purser/purser.db",
    adapters=[MyResourceAdapter()],
) as sched:
    sched.create_pool(name="workers", kind="my-resource", acquire_mode="lease", lease_ttl=120)
    sched.upsert(pool="workers", records=[{"id": "r1"}, {"id": "r2"}])
    print(sched.stats(pool="workers"))

    with sched.lease(pool="workers", req=AcquireRequest(consumer="parent")) as lease:
        print(lease.rid, lease.payload)
```

构造参数：

```python
LocalScheduler(
    *, storage="memory", coordination="memory",
    sqlite_path=None, mysql_url=None, redis_url=None, audit_path=None,
    secret_key=None, authkey=None,
    start_method="spawn", startup_timeout=30.0, close_timeout=30.0,
    adapters=(), maintenance_enabled=None, default_adapters="global",
)
```

`storage` / `coordination` 接受与 `Purser` 相同的组合；即使 `coordination="memory"`，协调状态也只在调度进程内，worker 只需获取 IPC 地址。

## worker 侧

### 方式一：环境变量（推荐给进程池 initializer）

```python
from purser import AcquireRequest, SyncProcessPurser

_purser: SyncProcessPurser | None = None

def worker_init():
    global _purser
    _purser = SyncProcessPurser.attach()    # 读取 PURSER_LOCAL_SCHEDULER

def task():
    pool = _purser.ensure_pool(name="workers", kind="my-resource")
    with pool.lease(req=AcquireRequest(consumer="w1")) as lease:
        ...
```

`SyncProcessPurser.attach()` 自动读取 `PURSER_LOCAL_SCHEDULER`，返回的池是 `SyncRemotePool`；异步 worker 用 `ProcessPurser.attach()`。需要同时访问多个池时，从同一个 Purser 反复 `ensure_pool()` 即可共享连接。

父进程开启环境发布（`ProcessPurser` 推荐使用同名 `env()`，`LocalScheduler` 是其底层实现）：

```python
with LocalScheduler(adapters=[MyResourceAdapter()]) as sched:
    with sched.env():       # 设置 PURSER_LOCAL_SCHEDULER，退出时恢复
        with ProcessPoolExecutor() as pool:
            ...
```

### 方式二：显式传地址（推荐给 `spawn`/跨进程队列）

`SchedulerAddress`（可从顶层 `purser` 或 `purser.local` 导入）可 pickle，可直接作为子进程参数：

```python
sched = LocalScheduler(adapters=[MyResourceAdapter()]).start()
child = ctx.Process(target=worker, args=(sched.address,))
```

worker 内：

```python
from purser import AcquireRequest, SyncProcessPurser

def worker(address):
    with SyncProcessPurser(address=address) as ps:
        pool = ps.ensure_pool(name="workers", kind="my-resource")
        with pool.lease(req=AcquireRequest(consumer="w1")) as lease:
            ...
```

需要直接操作底层连接（多池共享一个 socket、自定义重连）时，使用 `LocalSchedulerClient`：

```python
from purser.local import LocalSchedulerClient

def worker(address):
    with LocalSchedulerClient(address) as client:
        lease = client.acquire(pool="workers", req={"consumer": "w1"})
        try:
            ...
        finally:
            lease.release()
```

地址里包含 `authkey`，`address.to_env()` 应按密钥保管，不要写进日志。

## 客户端 API

以下为 `SyncProcessPurser` / `ProcessPurser` 以及单池快捷方式 `connect_sync` / `connect` 之下的传输层。

| 方法 | 说明 |
| --- | --- |
| `acquire(pool, req=None, *, timeout=None, idempotency_key=None, resource_cls=None)` | 返回 `RemoteLease`；`resource_cls` 让 `lease.resource` 恢复为类型化对象 |
| `release(pool, lease_or_token, *, outcome=None, used=None)` | 幂等归还；`outcome` 接受枚举或字符串值 |
| `renew(pool, lease_or_token, *, used=None)` | 返回新的 `expires_at`；`used` 省略时取 `RemoteLease.used`，调度进程按最大值更新租约计数；被拒抛 `LeaseLimitReached` / `LeaseLost` |
| `lease(pool, req=None)` | 上下文管理器，退出时自动归还 |
| `register_resource_type(kind, cls)` | 按资源 kind 注册反序列化类型（等价于构造参数 `resource_types=`） |
| `health()` / `pool_names()` / `stats(pool)` | 观测 |
| `create_pool(name, kind, *, config=None, profile=None, **overrides)` / `update_pool(name, *, config=None, **overrides)` / `delete_pool(name, force=False)` | 池管理；与 Python/REST 共用同一配置契约 |
| `upsert(pool, records, ...)` / `generate(pool, specs)` | 导入与内建生成 |
| `pool_call(pool, method, ...)` | 调用白名单内的池方法；管理方法（`ban` / `drain` / `validate` 等）路由到调度进程的 `pool.admin` |
| `shutdown()` / `close()` | 关闭调度进程 / 仅断开客户端 |

`RemoteLease` 暴露 `token` / `rid` / `consumer` / `slots` / `expires_at` / `payload` / `resource` / `replayed` 等属性，并支持 `with` 与显式 `release()`。它是一次**快照**：调度进程会自动续约，但 worker 手里的 `expires_at` 只在 `acquire()` / `renew()` 时刷新，因此 `expired()` 仅供本地参考。

### 单池快捷方式 `connect_sync()`

只需要一个池、不想持有 Purser 时，可直接取池对象；它等价于 `SyncProcessPurser.attach()` + `ensure_pool()`：

```python
from purser import AcquireRequest, connect_sync

with connect_sync(pool="workers", address=sched.address) as pool:
    with pool.lease(req=AcquireRequest(consumer="w1")) as lease:
        print(lease.rid, lease.payload)
    print(pool.stats())
```

`SyncRemotePool` 提供 `acquire` / `release` / `renew` / `stats` / `upsert` / `generate`，以及 `query` / `counts` / `get` / `require` / `count_matching` / `batches` / `leases` / `describe` 与 `admin.ban` / `admin.unban`；`resource_types=` 用法与 `connect()` 一致。`connect_sync` 在构造时做一次 `stats` 往返以填充 `kind` / `profile`。

### 单池快捷方式 `connect()`

异步版，等价于 `ProcessPurser.attach()` + `ensure_pool()`：

```python
from purser import AcquireRequest, connect

async with connect(pool="workers", address=sched.address) as pool:
    async with pool.lease(req=AcquireRequest(consumer="w1")) as lease:
        print(lease.rid, lease.payload)
    print(await pool.stats())
```

`connect(..., resource_types={"proxy": ProxyResource})` 会在该池上注册类型化反序列化；`RemotePool` 同样提供 `acquire` / `release` / `renew` / `stats` / `upsert` / `generate`，并带有 `admin` 命名空间（当前覆盖 `ban` / `unban`）。

> IPC 客户端只覆盖数据面与基础池管理。封禁 / 解封可用 `pool.admin.ban(...)` / `pool.admin.unban(...)`；强制撤销、立即验活等其余管理操作可通过 `client.pool_call(pool, "force_revoke", ...)` 调用（白名单内的管理方法会路由到调度进程的 `pool.admin`），或改用 `purser serve` 的 REST API。

## 错误

| 异常 | 场景 |
| --- | --- |
| `SchedulerUnavailable` | 无法连接、调度进程已关闭、启动超时 |
| `SchedulerTimeout` | 等待响应超时 |
| `SchedulerProtocolError` | 地址格式错误、响应 id 不匹配、消息格式非法 |
| 远程业务异常 | 调度进程按异常类的 `code` 原样重建：`PoolExhausted` / `ResourceBusy` / `BackendUnavailable` / `QuotaExceeded` 等 |

`PurserError` 及其子类都带 `code` 与 `retryable`；worker 侧可直接 `from purser import is_retryable` 判断是否值得重试。`NoSuitableResource` 等异常还会通过 IPC 保留 `target` / `checked` 等结构化细节。

`acquire` 的响应超时会按请求的 `timeout` 加 10 秒宽限；未设置时默认 300 秒。导入/生成单次上限 120 秒，超大导入请分批。

## 与同步 Purser 的关系

调度进程内部使用 `SyncPurser`，因此它同样受“一个进程一个实例”的隔离约束。worker 不要把 `Purser` / `SyncPurser` 对象传给子进程；只传 `SchedulerAddress`。详见[同步 Purser](../guides/sync-facade.md)与[多实例部署](../guides/multi-instance.md)。
