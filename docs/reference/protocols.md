# 协议与门面契约

Purser 用三个结构化 `Protocol` 描述“不同运行时应该长什么样”。它们不是基类，不要求继承；只用于类型检查与契约测试。`LeaseView` 定义在 `purser/core/resource.py`，`purser/protocols.py` 只做 import 复用与汇总导出。

## `LeaseView`

异步、同步、远程租约共享的**只读**视图：

```python
class LeaseView(Protocol):
    token: str
    pool: str
    rid: str
    consumer: str | None
    slots: int
    started_at: float
    expires_at: float
    heartbeat_at: float
    priority: int
    use_limit: int | None
    used: int
    trace_id: str | None
    target: str | None
    tracked: bool
    payload: dict | None
    resource: Resource | None
    outcome: UsageOutcome
```

`LeaseView` 只描述只读字段。生命周期方法（`mark_used` / `expired` / `renew` / `release` / `ban`）刻意不放进协议：异步门面的租约方法是协程，同步门面是阻塞调用，签名不同。调用点按门面决定是否 `await`，只读逻辑可以写成一份：

```python
def summarize(lease: LeaseView) -> dict:
    return {
        "resource": lease.rid,
        "consumer": lease.consumer,
        "remaining": lease.expires_at - time.time(),
    }
```

`Lease`（嵌入式）、`StatelessLease`（无占用取样）、`SyncLease`（同步门面）、`RemoteLease`（异步 IPC）与 `SyncRemoteLease`（阻塞 IPC）都满足它。`HttpLease` 也提供同一组只读字段，`SyncHttpLease` 通过委托暴露这些字段。注意 `resource` 在跨进程与 HTTP 租约上可能为 `None`。

## `PoolProtocol`

池数据面的最小集合：

| 方法 | 说明 |
| --- | --- |
| `acquire(req=None, **kwargs)` | 获取一条租约 |
| `lease(req=None, **kwargs)` | 异步上下文管理器 |
| `release(lease, *, outcome=None, used=None)` | 归还 |
| `renew(lease, *, used=None)` | 续约，返回新的 `expires_at` |
| `stats()` | `PoolStats` |
| `upsert(records, **kwargs)` | 导入 |
| `generate(specs, **kwargs)` | 生成并同步验活 |

查询、管理操作与事件不在这个最小协议里；具体门面提供更多方法。`SyncPoolProtocol` 是它的阻塞孪生：方法同名，去掉 `async` / `await`，`lease()` 返回同步上下文管理器。

## `PurserProtocol`

管理面：

| 成员 | 说明 |
| --- | --- |
| `adapters` | 适配器注册表 |
| `pools` | 池名到池的只读映射快照 |
| `started` | 运行时是否已启动 |
| `register_adapter(adapter)` | 注册/覆盖适配器 |
| `create_pool(...)` | 严格新建 |
| `ensure_pool(...)` | 幂等取或建 |
| `get_pool(name, *, default=...)` | 只读取 |
| `pool_names()` | 池名列表 |
| `delete_pool(name, *, force=False, operator="system")` | 删除 |
| `start()` / `close()` | 生命周期 |

`Purser`、`ThreadPurser`、`ProcessPurser` 共享这组方法。`ProcessPurser` 的 `delete_pool` 通过 IPC 在调度进程执行；阻塞版 `SyncPurser` / `SyncProcessPurser` 的管理面同名同步。`HttpPurser` / `SyncHttpPurser` 不满足完整 `PurserProtocol`：它们没有本地 `adapters` / `pools`，池管理方法也涉及网络 I/O；共用方法名不代表签名或运行时归属相同。

## 能力差异

| 能力 | `Purser` | `SyncPurser` | `ThreadPurser` | `ProcessPurser` | `HttpPurser` | `SyncHttpPurser` | `RemotePool` / `SyncRemotePool` |
| --- | --- | --- | --- | --- | --- | --- | --- |
| 数据面 | 异步 | 阻塞 | 异步 | 异步 | 异步 | 阻塞 | 异步 / 阻塞 |
| 完整 `pool.admin`（19 项） | 是 | 是 | 否（仅 `ban`/`unban`） | 否（仅 `ban`/`unban`） | 是（REST） | 是（REST） | 否（仅 `ban`/`unban`） |
| 事件订阅 | 本进程 | 本进程 | 本进程 | 调度进程 | 服务端 SSE | 服务端 SSE | 否 |
| 直接持有内核 | 是 | 是 | 是（专属线程） | 否 | 否 | 否 | 否 |
| 可 pickle | 否 | 否 | 否 | attach 模式可 | 否 | 否 | 否 |

跨进程的其余管理操作可以经 `client.pool_call` 路由。`SyncProcessPurser` 是 `ProcessPurser` 的阻塞版：管理/生命周期同步，`ensure_pool` 返回实现 `SyncPoolProtocol` 的 `SyncRemotePool`。`RemotePool` / `SyncRemotePool` 是池对象的异步/阻塞形态，可直接用 `connect()` / `connect_sync()` 取得。完整门面选型见[门面族与运行时选择](../guides/facades.md)。

## 运行时检查

协议标了 `@runtime_checkable`，因此可以：

```python
from purser import PoolProtocol

if isinstance(pool, PoolProtocol):
    ...
```

但 `runtime_checkable` 只检查方法/属性是否存在，不检查签名；参数签名仍需按参考页给出的定义保持一致。