# 事件目录

事件是池内状态变化与租约动作的**通知**。默认运行时使用进程内有界 `EventBus`；启用控制面后在领域事务中同写 SQL `pool_events` outbox，Python 总线与 SSE 都从数据库读取。两类事件源的序号与保留窗口不同，不能混用游标。

## 事件信封

```python
@dataclass
class Event:
    type: str
    pool: str
    rid: str | None
    data: dict
    seq: int
    ts: float
    trace_id: str | None
```

- 进程内事件 `seq` 在进程内单调递增，**重启后从 0 重新开始**；不要把它当全局唯一 id。
- `ts` 是 epoch 秒。
- `trace_id` 只在部分租约事件上出现，用于关联一次获取/归还。
- 默认运行时的 REST 与 SSE 返回的字段与 `Event.to_dict()` 一致。
- SQL 持久事件使用全局数据库 `seq`，并带 `event_id`、`intent_id`、`aggregate_version`、`created_at`，同时保留 `ts` 别名；SSE `id` 是全局 `seq`。

## Python 订阅

```python
async def listener(event):
    print(event.seq, event.type, event.pool, event.rid, event.data)

unsubscribe = ps.bus.subscribe(listener)
...
unsubscribe()

# 回放已分发的事件（不包含尚未消费的队列）
for event in ps.bus.history(after_seq=100, limit=50):
    ...
```

- 监听器必须是异步函数；同步回调的返回值被静默忽略。
- 单个异步监听器超时（默认 5 秒），连续两次超时会被暂停 10 秒；监听器抛异常只计入 `bus.dropped`，不会触发暂停。
- 默认运行时中，每个池有独立的 `pool.bus`，其事件队列与历史容量来自该池的 `event_queue_size`（默认 10000）。队列满时最旧的事件被淘汰。
- 默认运行时的池事件会同步镜像到进程级 `ps.bus`，因此 `ps.bus.subscribe()` 仍可订阅全部池，`pool.bus` 则只包含该池事件。两条总线的 `seq` 独立计数；默认运行时 REST/SSE 的池级游标使用 `pool.bus.seq`。

## 事件全集

默认运行时中，每个池的队列/历史只保留该池 `event_queue_size` 条；进程级 `ps.bus` 另受 `Purser(event_queue_size=...)` 限制。REST 历史接口的 `limit` 上限是 1000。SQL 持久 release 事件类型按 holding 终态为 `lease_released` / `lease_revoked` / `lease_expired`，`resource_returned` 是 `data` 字段，不是独立事件类型。SQL 事件表没有按池隔离的自增序号。

<!-- catalog:events:start -->
| 事件 | 资源组 | `data` 字段 | 说明 |
| --- | --- | --- | --- |
| `banned` | 资源 | `reason` | 资源被人工封禁或验活连续失败 |
| `coordination_degraded` | 协调 | `action` | 默认运行时配置 `fail_open=True` 且协调层不可用，降级为本地模式；启用控制面后禁止该配置 |
| `expired` | 资源 | — | 资源到期（`expires_in` / `expires_at`） |
| `health_reported` | 资源 | `alive` / `latency_ms` / `error` | 每次验活产生健康样本 |
| `import_finished` | 资源 | `report` | 导入结束，`report` 是 `ImportReport.to_dict()` |
| `lease_acquired` | 租约 | `consumer` / `slots` / `target`；stateless 额外带 `tracked: false`；`rid` / `trace_id` 在事件信封 | 租约签发成功 |
| `lease_expired` | 租约 | `consumer` | reaper 回收过期租约 |
| `lease_lost` | 租约 | `reason`（可选） | 协调端 token 消失或心跳被拒 |
| `lease_preempted` | 租约 | `by` / `priority` / `victim_priority` | 高优先级请求抢占低优先级租约 |
| `lease_prepared` | 租约 | `token` / `rid` / `consumer` / `slots` / `fence` / `status` / `resource_fence` / `trace_id` | SQL 已提交 prepared holding；不是客户端已可见的 acquired 事件 |
| `lease_reconciled` | 租约 | `reason` / `used_slots` | 启动对账重置孤儿租约 |
| `lease_released` | 租约 | `outcome` / `consumer`；stateless 额外带 `tracked: false`；`used` 只进用量记录；SQL 持久事件另带 `used` / `fence`（即 resource_fence）/ `resource_returned` | 租约归还成功 |
| `lease_revoked` | 租约 | `reason` | 管理员强制撤销租约 |
| `pool_created` | 池 | — | 池创建成功 |
| `pool_deleted` | 池 | `removed` / `forced` | 池删除完成 |
| `pool_draining` | 池 | `timeout` | 优雅停机开始等待在途租约 |
| `quarantine_expired` | 资源 | — | 隔离到期恢复 |
| `quarantined` | 资源 | `reason` | 验活失败进入隔离 |
| `quota_exhausted` | 资源 | — | 用量或周期配额耗尽 |
| `quota_reset` | 资源 | — | 周期配额复位 |
| `resource_restored` | 资源 | `state` / `conflict` | 备份恢复写入资源 |
| `resource_switched` | 资源 | `old_id` / `new_id` / `reason` | 适配器 `switch()` 产生替换资源 |
| `state_changed` | 资源 | `old` / `new` / `reason` | 任意状态迁移；最通用的事件 |
| `unbanned` | 资源 | `reason` | 解封（自动或人工） |
| `validate_job_finished` | 验活 | `job_id` / `status` / `alive` / `failed` / `skipped` | 后台验活任务结束 |
| `validate_job_started` | 验活 | `job_id` / `total`；SQL durable job 另带 `operator` | 后台验活任务开始 |
| `validate_job_extended` | 验活 | `job_id` / `added` / `total` / `cancelled` | SQL durable job 同 ID 任务追加资源 |
| `validate_job_cancelling` | 验活 | `job_id` / `skipped` | SQL durable job 进入取消中，正在运行的项仍等待结果 |
| `validate_item_finished` | 验活 | `job_id` / `status` / `attempt` / `owner_generation` / `fence` | SQL durable job 单个验活项持久化完成 |
| `validate_ok` | 验活 | — | 一次验活通过并完成状态迁移 |
<!-- catalog:events:end -->

## 常见消费方式

### 等待批次验活结束

```python
done = asyncio.Event()

async def wait_job(event):
    if event.type == "validate_job_finished" and event.data["job_id"] == batch_id:
        done.set()

unsubscribe = ps.bus.subscribe(wait_job)
await pool.upsert(records=records, import_validate="batch")
await asyncio.wait_for(done.wait(), timeout=300)
unsubscribe()
```

### 审计之外的告警

```python
ALERT = {"banned", "lease_lost", "coordination_degraded", "pool_draining"}

async def alert(event):
    if event.type in ALERT:
        await send_to_alerting(event.to_dict())
```

`banned` / `quarantined` 由验活失败自动产生，也可能是人工操作；需要区分时看同一 `rid` 的审计记录。

## REST 与 SSE

```bash
# 实时事件流（SSE）
curl -N -H "Authorization: Bearer $PURSER_READONLY_KEY" \
  "http://127.0.0.1:8000/pools/proxies/events"

# 历史回放
curl -H "Authorization: Bearer $PURSER_READONLY_KEY" \
  "http://127.0.0.1:8000/pools/proxies/events/history?after_seq=0&limit=200"
```

`/events/history` 支持 `after_seq`、`type`（逗号分隔）、`rid` 与 `limit`（1–1000）。默认运行时 SSE 断线后用最后收到的池级 `seq` 继续。

启用控制面后，`after_seq` 与 SSE `id` / `Last-Event-ID` 都使用 SQL 全局 `seq`。历史响应增加 `event_id`、`oldest_seq`、`latest_seq`、池内边界与全局 `cursor`；SSE 每条消息为 `id: <global seq>`。无事件时 Redis 只发送唤醒提示，服务每 0.5 秒轮询数据库，提示丢失或重复不影响正确性。历史 cursor 早于全局保留窗口返回 HTTP `410`；SSE 发送 `event: cursor_gap` 后结束，客户端按 `oldest_seq` 重建快照。字段与端点细节见 [Events](rest-api/events.md)。

## 与指标、审计的分工

| 机制 | 回答的问题 | 是否持久 |
| --- | --- | --- |
| 进程内事件 | 刚刚发生了什么 | 否（有界环形缓冲） |
| SQL 持久事件 | 跨实例可回放的状态变化 | 是（SQL transactional outbox，按策略保留） |
| [指标](metrics.md) | 累计发生了多少次 | 否（进程内计数） |
| [审计](audit.md) | 谁在什么时候对哪条资源做了什么 | 配置 `audit_path` 时持久 |