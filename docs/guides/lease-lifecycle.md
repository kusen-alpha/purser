# 租约生命周期

`lease` 模式下，租约是资源使用的唯一凭据：`token` 标识一次获取，TTL 与心跳保证异常退出后资源能回到池里。默认的 `stateless` 模式只取样、不登记租约；本页除特别说明外均指 `lease` 模式。

HTTP 门面获取的租约由服务端 `LeaseManager` 保活，客户端不启动额外心跳，只依赖服务端续约。服务端 TTL 到期前应按业务时长调用 `HttpLease.renew()` / `SyncHttpLease.renew()`；退出上下文或显式 `release()` 会立即归还。不要因为存在服务端心跳就无限期持有租约。

```mermaid
flowchart LR
    A["acquire() → Lease(token)"] --> B["持有中"]
    B -->|"heartbeat / renew"| B
    B -->|"release()"| C["已归还"]
    B -->|"force_revoke()"| D["已撤销"]
    B -->|"TTL 到期 / max_lease_duration"| E["已过期，reaper 回收"]
    B -->|"协调端 token 消失"| F["lease_lost"]
    C --> G["槽位释放，资源回到 IDLE / 冷却"]
    D --> G
    E --> G
    F --> G
```

## 运行时启动

`acquire()` / `lease()` / `acquire_many()` 首次调用会自动启动运行时（也会自动启动 Purser），无需先 `await ps.start()`。`async with Purser() as ps:` 负责提前启动并确保退出时清理：

```python
async with Purser() as ps:      # 可选：提前启动 + 退出时 close()
    ...
```

如需先离线导入再使用，也可以显式启动：

```python
ps = Purser()
pool = await ps.create_pool(name="proxies", kind="proxy")
await pool.upsert(records=records, import_validate="on_import")
await ps.start()                # 可选：提前启动（幂等）
...
await ps.close()
```

`ps.close()` 之后再调用运行时操作会抛 `NotStarted`（已关闭，不支持重启），消息里带修复提示。导入、查询、状态变更等管理面操作无需启动即可用。

## 获取与归还

日常使用上下文管理器；需要显式控制归还时机时拆成 `acquire()` / `release()`：

=== "上下文管理器"

    ```python
    import httpx
    from purser import AcquireRequest, UsageOutcome

    async with pool.lease(req=AcquireRequest(consumer="crawler-a", tags=["http"])) as lease:
        proxy = f"{lease.resource.protocol}://{lease.resource.host}:{lease.resource.port}"
        try:
            async with httpx.AsyncClient(proxy=proxy, timeout=10) as client:
                resp = await client.get(url)
                resp.raise_for_status()
                lease.used = 1
        except httpx.TimeoutException:
            lease.outcome = UsageOutcome.TIMEOUT          # 资源慢或链路不稳定
        except httpx.ProxyError:
            lease.outcome = UsageOutcome.NETWORK_ERROR    # 代理链路失败，归因资源
        except httpx.HTTPStatusError as exc:
            code = exc.response.status_code
            if code in (403, 407):
                lease.outcome = UsageOutcome.BANNED       # 明确被封或认证失败
            elif code == 429:
                lease.outcome = UsageOutcome.RATE_LIMITED # 限流，进入冷却
            # 其余状态码与解析异常保持默认 OK：业务失败不代表资源故障
    ```

=== "手动获取/归还"

    ```python
    from purser import AcquireRequest

    lease = await pool.acquire(req=AcquireRequest(consumer="crawler-b"))
    try:
        ...
    finally:
        await lease.release(used=1)  # 等价：await pool.release(lease, used=1)
    ```

租约对象自带完整的生命周期方法：`mark_used()` / `expired()` / `renew()` / `release()` / `ban()`。语法跟随租约类型：`Lease`、`HttpLease`、`RemoteLease`、`ThreadLease` 为协程，全部用 `await`；`SyncLease`、`SyncHttpLease`、`SyncRemoteLease` 为阻塞调用。`Purser` 交出 `Lease`，`ThreadPurser` 交出 `ThreadLease`，`ProcessPurser` 交出 `RemoteLease`，`SyncProcessPurser` 交出 `SyncRemoteLease`，`SyncPurser` 交出 `SyncLease`。只有属性读写始终同步，切换门面时无需 `_maybe_await` 之类的双态辅助。

上下文管理器在退出时自动按 `lease.outcome` 归还。`lease.resource` 是 acquire 时加载的类型化快照；需要最新状态或租约由其他进程重建时，用 `await pool.require(rid=lease.rid)`。

块内抛异常时仍按 `lease.outcome` 归还，默认是 `UsageOutcome.OK`——消费者异常不自动等同于资源故障。判定原则：

- **能归因到资源**：超时、连接/代理失败、封禁、限流等，在对应 `except` 分支设置 `TIMEOUT` / `NETWORK_ERROR` / `BANNED` / `RATE_LIMITED`。
- **消费者自身的 bug 或业务错误**（解析失败、参数错误、上游返回业务错误码）：保持默认 `OK`，否则会误伤健康资源。
- **拿不准**：不设置，交给后台验活与健康分兜底；`BANNED` 会直接触发隔离流程，代价最高，只在证据明确时使用。

手动路径同理，可传 `release(outcome=...)` 覆盖。完整的抓取器示例见[代理池教程](../tutorials/proxy-pool.md)。

### 手动路径的约定

- token 已被归还/回收时幂等返回 `True`；只有槽位归还的并发状态冲突才抛 `LeaseConflict`。
- 迟到归还（token 已不在协调端）幂等返回 `True`，不会误扣新持有者的槽位。
- `used` 是本次实际使用次数，进入用量报表；不传时按租约累计值或 1 计。
- 手动路径必须用 `try/finally` 保证归还；漏归还的租约会被心跳持续续约，不会按 `lease_ttl` 自然过期——只有进程退出（心跳停止，TTL 到期由 reaper 回收）或设置 `max_lease_duration` 才会结束，期间槽位一直被占用。

## 无占用取样（默认 `stateless`）

只需要“获取一份资源、不归还、不占并发”的脚本用默认模式即可，`acquire()` 的签名与返回值不变：
`acquire()` 返回 `StatelessLease`（`tracked=False`），与 `Lease` 字段和方法一致；
`renew()` 只刷新本地 `expires_at` / `heartbeat_at` 并触发 `on_renew`，`release()`
只上报用量与健康反馈且可重复调用，两者都不写协调层。

```python
pool = await ps.create_pool(name="proxies", kind="proxy", allocator="random")  # acquire_mode 默认 stateless
proxy = await pool.acquire()        # 返回 StatelessLease，不注册租约、不占槽位
```

需要容量控制、互斥或消费者上限时显式切回租约模式：

```python
pool = await ps.create_pool(name="proxies", kind="proxy", acquire_mode="lease")
```

- 同一资源可以被无限次取样；`pool.leases()` 为空，`resource.slots` 不变。
- 容量、消费者持有、互斥组过滤被跳过；状态、标签、时间窗、冷却、站点失败与配额仍然生效。
- `release()` 变为可选：显式调用只反馈用量/健康（`used`、`outcome`、冷却、隔离）并发布事件，重复调用是安全的 no-op。
- 取样得到的租约不参与心跳续约、`max_lease_duration` 与抢占。

## 批量获取

```python
batch = await pool.acquire_many(n=5, req=req, mode="atomic")
try:
    for lease in batch.leases:
        ...
finally:
    await batch.release_all(pool=pool)
```

- `atomic`：任一项不足则整体回滚。
- `best_effort`：按实际可用数量返回，低于 `n_min` 抛 `PoolExhausted`。
- 异步 `release_all(pool=pool, outcome=UsageOutcome.OK)` 必须传池；同步 Purser 的 `SyncBatchLease.release_all(outcome)` 不需要。

## 定向获取

```python
lease = await pool.acquire(req=AcquireRequest(rid="r42", timeout=5))
```

资源被占用时按 `timeout` 等待，超时抛 `ResourceBusy`；目标资源已用尽用量或周期配额时立即抛 `QuotaExceeded`。非定向获取在池内**全部**资源（含不可分配状态）均为 `QUOTA_EXHAUSTED` 时也抛 `QuotaExceeded`，不会等待一个已确定无法完成的分配周期；混有其他状态时按普通等待处理。

## 续约与寿命

- 默认 `lease_ttl=60s`，心跳按 TTL/3 自动续约。
- `await pool.renew(lease)` 用于长任务显式保活；成功返回新的 `expires_at`（`float`）。
- `await lease.mark_used(n=1)` 在租约上累计用量并返回新值；内嵌与 HTTP 租约是本地计数、不产生 IO，远程租约经调度进程异步转发。`use_limit=N` 表示最多成功使用 N 次，第 N+1 次调用先检查后计数，抛 `LeaseLimitReached` 且 `used` 保持不变，因此无论调用方在干活前还是干活后计数，边界都一致；`n>1` 时整笔计入或整笔拒绝。
- `use_limit` 在续约时校验租约上的 `used`：`used` 不超过上限即可续约，用满 N 次的租约仍能保活；只有上报超过上限才拒绝。`use_limit=0` 的租约获取成功但不可使用，续约直接拒绝。
- `use_limit` 与跨进程归还、续约携带的 `used` 快照共同生效：调度进程只按最大值更新，因此重试和乱序上报不会把计数改小。
- 续约被拒抛异常：上报的 `used` 超过 `use_limit`（含 0 额度租约）或 `max_lease_duration` 用尽抛 `LeaseLimitReached`，租约已过期抛 `LeaseExpired`，被管理员强制撤销抛 `LeaseRevoked`，协调端已不认识 token 抛 `LeaseLost`。
- 心跳续约遇到同样的拒绝会停止续约并回收槽位，同时触发 `lease_lost` 事件；持有者继续使用会得到 `LeaseLost` / `LeaseExpired`。

## 强制撤销与失联

```python
# 不带 token：只撤销该资源的任意一条租约（并发资源可能仍有其它租约）
await pool.admin.force_revoke(rid="r42", operator="alice", reason="credential leak")

# 带 token：精确撤销指定租约
await pool.admin.force_revoke(rid="r42", operator="alice", reason="single lease", token="l_...")

# 需要撤销该资源的全部租约时，由调用方遍历当前租约，并容忍并发归还
for lease in list(await pool.leases(rid="r42")):
    try:
        await pool.admin.force_revoke(
            rid="r42", operator="alice", reason="credential leak", token=lease.token
        )
    except LeaseConflict:
        pass  # 已被并发归还或回收
```

- 每次调用只处理**一条**租约；`token` 只是用来指定是哪一条，不会扩大范围。
- 强制撤销写入审计并发布 `lease_revoked` 事件，返回被撤销的 `Lease`；原持有者后续调用会收到 `LeaseRevoked`。
- 被撤销租约的 `consumer` 在该资源上进入 10 秒消费者级冷却（`meta["cooldown:<consumer>"]`），其他消费者不受影响；匿名租约没有消费者冷却。
- `lease_lost` 事件（心跳被拒/协调端 token 消失）只回收槽位并发出事件，不会把资源转成 `LOST`。`LOST` 是保留的失联状态，当前没有自动进入路径，见[状态机](../reference/state-machine.md)。

## 封禁租约

资源本身失效（账号被封、凭据泄露）时，用租约上的 `ban()` 一步完成归还与退役：

```python
banned = await lease.ban(reason="credential leak")
```

- 依次执行：以 `UsageOutcome.BANNED` 归还租约（用量与健康反馈照常上报）、把资源转为 `BANNED`、撤销该资源上其他仍存活的租约；
- 归还幂等：token 已归还或已被回收时仍会退役资源，所以 `release()` 之后再 `ban()` 依然生效；资源已经是 `BANNED` / `ARCHIVED` 时返回 `False`；
- `operator` 默认 `"system"`，会写入审计；同步门面用 `lease.ban(reason=...)`；
- 手里只有池对象时可用同义入口 `await pool.ban(lease, reason=...)`；
- HTTP 租约没有租约级封禁，调用会抛 `NotImplementedError`，改用 `await pool.admin.ban(rid, reason=...)`；
- 只需要记录“这次使用失败”、不退役资源时用 `release(outcome=...)`，不要用 `ban()`。

## 常见错误

| 异常 | 场景 |
| --- | --- |
| `NotStarted` | 运行时已 `close()`，不支持重启 |
| `PoolEmpty` | 池内没有资源，立即失败 |
| `PoolExhausted` | 等待超时；资源停在 `NEW` 且无验活任务时也会立即抛出（`VALIDATING` 期间会等待） |
| `ResourceBusy` | 定向获取超时 |
| `QuotaExceeded` | 定向资源配额用尽，或池内可分配资源全部为 `QUOTA_EXHAUSTED` |
| `LeaseConflict` | token 不匹配或并发状态冲突 |
| `LeaseExpired` / `LeaseLost` | 租约已过期或在持有期间丢失 |
| `LeaseRevoked` | 被管理员强制撤销 |

同步代码见 [同步 Purser](sync-facade.md)。
