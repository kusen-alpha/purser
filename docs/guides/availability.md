# 资源可用性判定

“为什么这个资源当前获取不到？”答案不是单一状态，而是一条按顺序执行的过滤链。任何一步失败，资源都不会进入候选集，也就不会参与打分。

## 判定顺序

`acquire()` 的硬约束按以下顺序执行（与 `purser.pool.leases._hard_filtered_candidates` 一致；消费者租约上限在候选采样前单独判定）：

| # | 检查 | 失败时的表现 |
| --- | --- | --- |
| 1 | 状态必须是 `IDLE` 或 `ACTIVE` | 其余 10 个状态一律跳过 |
| 2 | 剩余槽位 `used_slots + req.slots <= max_slots` | 槽位不足，跳过 |
| 3 | `req.tags` 必须是资源标签的子集 | 标签不匹配，跳过 |
| 4 | `req.required_tag` 必须存在 | 缺少硬性标签，跳过 |
| 5 | `schedule_window` 当前必须开放 | 不在时段内，跳过 |
| 6 | `expires_at` 必须大于当前时间 | 到期：触发一次到期处理（默认转 `SUSPENDED`），跳过 |
| 7 | 资源/隔离/消费者冷却必须已到期 | 未到期且未设置 `ignore_cooldown`，跳过 |
| 8 | `req.target` 在该资源上没有活跃站点失败 | 该目标最近失败过，跳过 |
| 9 | `usage_quota` 未用尽 | `used_count >= usage_quota`，跳过 |
| 10 | 周期配额 `quota` 未耗尽 | 配额耗尽，跳过 |
| 11 | `mutex_group` 不与同 consumer 已持有的资源冲突 | 互斥冲突，跳过 |
| 12 | 同 consumer 未持有该资源（除非 `allow_duplicate=True`） | 已持有，跳过 |
| 13 | 消费者租约数未达 `max_leases_per_consumer` | 已达上限，跳过（失败消息中出现 `consumer_limit`） |

默认 `acquire_mode="stateless"`：返回 `StatelessLease`（`tracked=False`），第 2、11、12、13 步跳过——取样不占槽位、不登记消费者持有，其余状态/标签/时段/冷却/失败/配额检查照常生效。需要容量控制、互斥或消费者上限时，显式设置 `acquire_mode="lease"`，此时返回 `Lease`（`tracked=True`）。

指定 `rid` 只缩小资源范围，不会绕过上述硬过滤或 `on_request_check`。定向获取等待槽位/冷却/时段恢复，超时抛 `ResourceBusy`；请求级校验拒绝抛 `NoSuitableResource`。同一 consumer 对同一 `rid` 的重复请求返回原租约，这是定向获取的去重语义；设置 `allow_duplicate=True` 后才按新租约申请额外槽位。

`schedule_window` 的 `HH:MM` 按所属池的 `PoolConfig.timezone` 解释，与周期配额日重置使用同一时区，不随服务进程所在机器的本地时区变化。开始时间晚于结束时间表示跨夜窗口，起止时间均包含。

通过硬过滤后，才进入分配器打分、Top-K 加权随机、请求级校验（`on_request_check`，默认按 `target` 缓存 2 秒）和原子占用。若开启 `preemptible`，原子占用失败还会尝试按优先级抢占一个低优先级持有者后重试一次。

## 各检查的语义

### 状态与槽位

只有 `IDLE` 和 `ACTIVE` 可分配。`FULL` 表示槽位已占满，不能通过“等待一次 acquire”自然恢复；必须等 release、reaper 或强制撤销唤醒等待者。`NEW` 必须先验活，`QUARANTINED` 要等隔离期，`BANNED` 超过 `unban_after` 由 `periodic_unban` 自动解封（`unban_mode="manual_only"` 时需人工），`QUOTA_EXHAUSTED` 由 `quota_reset` 周期重置或 `top_up` 恢复，仅 `SUSPENDED` 需显式 `resume`，`DRAINING` 不再分配。

槽位是单资源并发度：`max_slots=1` 为独占资源，大于 1 为共享资源。一次租约可请求多个 `slots`。

### 到期与 `expires_in`

`expires_at` 是**截止时间**，不是“最早可用时间”。资源一旦到期：

- 默认转 `SUSPENDED`；
- 池配置 `expire_policy="quota"` 时转 `QUOTA_EXHAUSTED`，可用 `top_up` 恢复；
- 到期处理由获取路径触发，不依赖单独的定时器。

通过 `PoolConfig(expires_in=N)` 导入的资源会自动设置 `expires_at = now + N`；已有 `expires_at` 的资源以自身值为准。

### 冷却、隔离与消费者级暂停

`Resource.usable_at()` 取以下三者的最大值：

- `next_available_at`（释放后冷却、外部暂停）；
- `meta["quarantine_until"]`（隔离期截止时间）；
- `meta["cooldown:<consumer>"]`（被强制撤销的消费者在**该资源**上的 10 秒冷却）。

`ignore_cooldown=True` 会跳过整个冷却检查，只建议在运维验证或补偿任务中使用。隔离状态本身不属于可分配状态，所以即使冷却时间到了，也要先完成 `QUARANTINED → IDLE` 的迁移。

### 站点失败

`on_request_check` 返回 `BAN` 时，以及归还结果属于限流/验证码/网络错误时，按 `target` 记录站点失败；`site_failure_ttl=300s` 内该目标在这条资源上直接失败，不参与本轮候选。`FAIL` 只跳过本次候选，不写站点失败。站点失败不改变资源状态，也不影响其他 target。

### 配额的两层含义

| 概念 | 字段 | 作用范围 | 耗尽后 |
| --- | --- | --- | --- |
| 单资源累计用量 | `usage_quota` / `used_count` | 一条资源 | 过滤跳过；`top_up` 或重置 |
| 周期配额 | `quota_limit` / `quota` | 一条资源的周期计划 | 状态转 `QUOTA_EXHAUSTED`，周期任务重置或 `top_up` |

真正的按站限流由请求级校验与站点失败索引承担；`quota_limit` 是每资源的周期配额，不按 target 分别生效。

### 互斥与重复持有

- `mutex_group`：同一 consumer 在同一组内最多持有一条资源，用于“相同账号不能同时开两个会话”这类约束。
- 同一 consumer 默认不能重复持有同一资源；`allow_duplicate=True` 放开，但会分别计槽位。

## 常见失败结果

| 现象 | 含义 | 排查 |
| --- | --- | --- |
| `PoolEmpty` | 池里没有任何资源 | 先导入 |
| `PoolExhausted`（立即） | 资源停在 `NEW` 且没有验活任务（显式 `none`） | `validate` / 重新以 `batch` 导入 |
| `PoolExhausted`（等待后） | 有候选但一直无槽位/冷却未到/过滤条件不匹配；请求 `slots` 超过任何资源的 `max_slots` 也会等到超时 | 错误消息会列出跳过原因（`tags`、`cooldown`、`usage_quota` 等）；检查 `max_slots` |
| `ResourceBusy` | 定向获取的资源在 timeout 内不可用 | 换资源或增大 timeout |
| `NoSuitableResource` | 有候选，但全被请求级校验拒绝 | 检查 `target`、站点失败与探针配置 |

## 排查一条具体资源

```python
resource = await pool.require(rid="r42")
print(resource.state)                 # 是否可分配
print(resource.slots.available)        # 剩余槽位
print(resource.expires_at)            # 绝对截止时间
print(resource.next_available_at)     # 冷却
print(resource.meta.get("quarantine_until"))
print(resource.meta.get("cooldown:crawler-a"))
print(resource.usage_quota, resource.used_count)
print(resource.quota)
print(resource.schedule_window, resource.mutex_group)
print(resource.site_failures)
```

REST 侧可用 `GET /pools/{pool}/resources/{rid}` 获取同样的字段。相关页面：[公平性与健康度](fairness-and-health.md)、[租约生命周期](lease-lifecycle.md)、[状态机](../reference/state-machine.md)。
