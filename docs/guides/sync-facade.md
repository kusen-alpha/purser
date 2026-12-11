# 同步 Purser

`SyncPurser` 把异步内核包装成阻塞 API，供同步代码、线程池任务或旧框架使用。它不是“复制一份实现”，而是在独立线程里运行同一个内核。`SyncThreadPurser` 是它的子类，仅用于命名配对：`ThreadPurser` 的阻塞视图，行为完全一致。

需要连接远程 `purser serve` 时，使用 `SyncHttpPurser`：它也在专属事件循环线程中运行异步 HTTP 客户端，但不会在本机创建资源池内核。安装 `httpx` 后即可 `from purser import SyncHttpPurser`；同步事件迭代器会跨线程交付事件，`close()` 会取消订阅并关闭连接。

## 线程模型

```text
调用线程 ──阻塞调用──> SyncPurser 桥接层 ──run_coroutine_threadsafe──> 专属事件循环线程
                                                              │
                                                              └─ 事件回调 → callback_workers 线程池
```

- 每个 `SyncPurser` 独占一个事件循环线程（`purser-sync-loop`）。
- 所有公开方法都是阻塞调用，超时抛 `TimeoutError`；多个调用线程可以共享同一个 `SyncPurser` / `SyncPool`。
- 事件订阅回调在固定大小线程池里执行（默认 4 个 worker），参数是深拷贝的事件快照。
- 返回值也是深拷贝快照：修改返回的 `Resource` 不会写回存储，需调用更新 API。

## 快速开始

=== "上下文管理器"

    ```python
    from purser import AcquireRequest, SyncPurser, UsageOutcome

    with SyncPurser() as ps:
        ps.register_adapter(adapter=MyAdapter())
        pool = ps.create_pool(name="demo", kind="my-kind", acquire_mode="lease")
        pool.upsert(records=[{"id": "r1"}], import_validate="on_import")

        with pool.lease(req=AcquireRequest(consumer="worker")) as lease:
            print(lease.rid, lease.payload)
            lease.outcome = UsageOutcome.OK

        print(pool.counts(by_name=True))
    ```

=== "手动获取/归还"

    ```python
    from purser import AcquireRequest, SyncPurser, UsageOutcome

    ps = SyncPurser()
    try:
        ps.register_adapter(adapter=MyAdapter())
        pool = ps.create_pool(name="demo", kind="my-kind", acquire_mode="lease")
        pool.upsert(records=[{"id": "r1"}], import_validate="on_import")

        lease = pool.acquire(req=AcquireRequest(consumer="worker"))
        try:
            print(lease.rid, lease.payload)
        finally:
            pool.release(lease, outcome=UsageOutcome.OK, used=1)

        print(pool.counts(by_name=True))
    finally:
        ps.close()
    ```

`SyncPurser` 支持上下文管理器；`SyncPool.lease()` 是 `@contextmanager`，退出时自动归还。`SyncPool` 本身不实现 `with`，`SyncLease` 是快照代理，也不是上下文管理器；不用 `with` 时记得在 `finally` 中 `release()` 并 `ps.close()`。

## 线程池示例 {#threadpool}

```python
from concurrent.futures import ThreadPoolExecutor

from purser import AcquireRequest, SyncPurser, UsageOutcome


def crawl(task_id: int) -> str:
    with pool.lease(req=AcquireRequest(consumer=f"crawler-{task_id}", tags=("http",))) as lease:
        proxy = lease.payload
        # ... 这里做真实请求 ...
        lease.outcome = UsageOutcome.OK
    return lease.rid


with SyncPurser(callback_workers=8) as ps:
    pool = ps.create_pool(name="proxies", kind="proxy", acquire_mode="lease")
    pool.upsert(records=[...], import_validate="on_import")

    with ThreadPoolExecutor(max_workers=8) as ex:
        ids = list(ex.map(crawl, range(80)))
```

- `with SyncPurser() as ps:` 已完成 `start()`，退出时自动 `close()`。
- 多个线程可以同时持有同一条并发资源（按 `max_slots` 计数）；独占资源无法获取时进入公平等待队列，超时抛异常。
- `SyncLease` / `SyncResourceIterator` / `SyncSubscription` 在获取到它的线程内使用和关闭，不要跨线程传递。

## 线程安全边界

| 对象 | 是否可跨线程共享 | 说明 |
| --- | --- | --- |
| `SyncPurser` | 可以 | 内部统一走专属事件循环，阻塞调用天然串行 |
| `SyncPool` | 可以 | 同上；建池后全局复用 |
| `SyncLease` | 不建议 | 在获取它的线程内完成使用与归还 |
| 返回的 `Resource` / `payload` | 不建议 | 深拷贝快照，跨线程传递会看到过期数据；写回必须走 API |

## 生命周期

```python
ps = SyncPurser(
    startup_timeout=30.0,   # 等待事件循环就绪
    close_timeout=30.0,     # close 时等待在途调用与内核收尾
    callback_workers=4,     # 事件回调线程数
    storage="sqlite",
    sqlite_path="purser.db",
)
ps.start()                  # 可选：提前启动（幂等）
...
ps.close()                  # 幂等；关闭后调用其他方法抛 RuntimeError
```

构造参数中除 `startup_timeout` / `close_timeout` / `callback_workers` 外，其余原样传给 `Purser`。

与异步内核一致，`pool.acquire()` / `pool.lease()` / `pool.acquire_many()` 首次调用会自动启动运行时（也会自动启动 Purser），`ps.start()` 是可选的提前启动；`close()` 之后再调用会抛 `RuntimeError`（不支持重启）。

## API 映射

| 异步 | 同步 |
| --- | --- |
| `Purser(...)` | `SyncPurser(...)` |
| `await ps.start()` / `await ps.close()` | `ps.start()` / `ps.close()` |
| `await ps.create_pool(...)` | `ps.create_pool(...)` → `SyncPool` |
| `await ps.register_adapter(...)` | `ps.register_adapter(...)` |
| `async with pool.lease(req) as lease` | `with pool.lease(req) as lease` |
| `await pool.acquire(req)` | `pool.acquire(req)` → `SyncLease` |
| `await pool.acquire_many(n, ...)` | `pool.acquire_many(n, ...)` → `SyncBatchLease` |
| `await pool.release(lease, ...)` | `pool.release(lease, ...)` |
| `await pool.release_consumer(...)` | `pool.release_consumer(...)` |
| `await pool.admin.ban(...)` 等管理操作 | `pool.admin.ban(...)` 等管理操作（`SyncPool.admin` 镜像 `ResourcePool.admin`，方法名不变） |
| `await pool.renew(lease)` | `pool.renew(lease)` → 新的 `expires_at` |
| 租约生命周期 | `await lease.mark_used()` / `await lease.expired()` / `await lease.release()` / `await lease.ban()` | `lease.mark_used()` / `lease.expired()` / `lease.release()` / `lease.ban()`（`SyncLease`） |
| `pool.iter_resources(...)` | `pool.iter_resources(...)` → `SyncResourceIterator` |
| `ps.bus.subscribe(listener)` | `ps.subscribe(callback)` → `SyncSubscription` |
| `ps.report_usage(...)` | `ps.report_usage(...)` |
| `await ps.backup()/restore()` | `ps.backup()/restore()` |

`SyncBatchLease` 支持 `with` 与 `release_all()`；`SyncResourceIterator` 支持 `with` 与 `close()`；`SyncSubscription` 支持 `with` 与 `close()`。

## 回调规则

```python
def on_event(event):
    if event["type"] == "lease_lost":
        alert(event["data"])

sub = ps.subscribe(on_event)
...
sub.close()
```

- 回调在回调线程池执行，**不要在里面执行长时间阻塞或耗时操作**；会拖慢事件分发。
- 回调里调用普通同步 API 是允许的，但会占用一个回调线程；不要在回调里调用 `close()`（会抛 `RuntimeError`）。
- 事件以深拷贝快照传入，回调修改它不会影响内核。
- 订阅返回 `SyncSubscription`，不用时 `close()`。

## 隔离与序列化

- `SyncPurser` / `SyncPool` **不可 pickle，也不可跨进程传递**，尝试序列化抛 `IsolationConflict`。
- 每个进程各自创建实例；需要跨进程共享同一资源集合时使用 `SyncProcessPurser`（同步 worker）或 `ProcessPurser`（异步 worker）。完整边界见[门面族：进程边界](facades.md#process-boundary)。
- 不能从专属事件循环线程内部调用同步 API；正常业务代码不会遇到，自定义线程回调时需注意。

## 常见问题

| 现象 | 原因 | 处理 |
| --- | --- | --- |
| `TimeoutError: purser sync call timed out` | 调用超过超时，协程被取消 | 检查池是否启动、是否有可用资源 |
| `RuntimeError: SyncPurser is closing or closed` | 在 `close()` 之后调用 | 调整生命周期 |
| `IsolationConflict` | pickle 或跨进程传递 | 每进程独立创建；共享用 `ProcessPurser` / `SyncProcessPurser` |
| 回调延迟越来越大 | 回调里阻塞 | 把耗时操作放到自己的队列/线程池 |
| 返回的 `Resource` 修改后不生效 | 返回的是深拷贝快照 | 调用 `update` 等写 API |

异步用法见 [租约生命周期](lease-lifecycle.md)。
