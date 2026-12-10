# 组合租约：两阶段与公平准入

组合租约通过 `Purser.acquire_bundle()` 一次获取多个池的成员，支持 `MatchRule` 派生约束、定向 `rid`、幂等 `bundle_id`、回滚重试和 REST `bundle` 字段。两阶段与公平准入是组合编排层的能力，不改变单池获取、分配和租约语义。

## 1. 开关与默认行为

```python
Purser(..., bundle_mode: BundleMode | str = BundleMode.ROLLBACK)
BundleRequest(..., strict: bool | None = None)  # None = 跟随 Purser 默认
Purser(..., bundle_fairness: BundleFairness | None = None)
```

- 默认 `bundle_mode="rollback"`：按 `scarce_first` 或 `declared` 顺序逐槽获取，失败时逆序归还。
- `bundle_mode="two_phase"` 或逐请求 `strict=True`：启用确定性排序、reservation marker、原子确认与崩溃回收。
- `bundle_fairness` 非 `None`：在获取任何成员之前执行全局、按 consumer 和每池空位准入。
- 默认 `rollback` + `bundle_fairness=None`：不创建 `BundleStore`，不读写 reservation 或公平计数。
- `strict=True` 与 `mode="best_effort"` 互斥，请求校验阶段抛 `BadConfig`。

## 2. 默认回滚路径

`acquire_bundle` 的回滚路径执行以下步骤：

1. 校验 `BundleRequest`：槽池唯一、锚点属于请求槽位、`max_retries >= 0`。
2. 同一 `consumer` 使用相同 `bundle_id` 重复请求时，返回进程内已持有的组合；不同 consumer 使用相同 id 会报错。
3. 按 `scarce_first` 或 `declared` 排序；`MatchRule` 的锚点依赖始终先于被匹配槽。
4. 逐槽调用池的 `acquire()`，成员获得真实租约、心跳与槽位。
5. 任一槽失败时逆序归还已获取成员；`PoolEmpty`、`PoolExhausted`、`ResourceBusy` 可按 `max_retries` 抖动重试。
6. `mode="best_effort"` 在已有成员时返回部分组合；默认 `mode="atomic"` 整体失败并抛 `BundleAcquireFailed`。
7. 全部到位后注册 `BundleLease`；`release_bundle()` 逆序归还成员。

## 3. 两阶段协议

两阶段在回滚编排之外增加跨实例可见的 reservation 状态：

1. **准入**：为请求创建或复用一个 marker，并绑定本次获取的代际 `owner`。自动生成的 `bundle_id` 来自协调层单调序号。
2. **确定性排序**：槽位按 `(pool, rid)` 全序获取，随后调整锚点依赖顺序。所有实例使用相同排序，避免反向持锁形成 ABBA 循环。
3. **成员书签**：每获取一个成员，就把 `(pool, rid, token)` 写入 marker，状态为 `assembling`。成员仍是正式池租约。
4. **确认**：全部成员到位后，原子把 marker 置为 `committed`，再注册并返回 `BundleLease`。
5. **失败清理**：任何成员获取或确认在重试预算内失败，都逆序归还本次已获取成员并复用同一 marker 重试；重试耗尽或异常取消后才释放 marker。
6. **取消清理**：远程 admission 已提交后若获取被取消，等待 admission 落定并清理本次 owner 拥有的 marker。

Memory 与 Redis 都提供 `BundleStore`。Memory 使用进程内锁和对象；Redis 使用 Lua 完成准入、成员写入、确认、保活、释放与代际校验。协调层为 Redis 时，多个 Purser 实例共享同一 reservation 状态。

## 4. 存储键与接口

Redis key 空间保留为 `purser:bundle:v2:*`，包括：

- `purser:bundle:v2:seq`：自动 `bundle_id` 的单调序号。
- `purser:bundle:v2:dates`：按到期时间扫描的索引。
- `purser:bundle:v2:{bundle_id}`：状态、consumer、槽池、owner 和成员书签。

`BundleStore` 的当前接口为：

```python
next_seq() -> int
admit(bundle_id, consumer, pools, ttl, *, owner=None) -> str
try_admit(bundle_id, consumer, pools, ttl, *, max_total,
          max_per_consumer, pool_limits, owner=None) -> str | None
begin_members(bundle_id, ttl, *, owner=None) -> None
add_member(bundle_id, member: ReservationMember, *, owner=None) -> None
confirm(bundle_id, ttl, *, owner=None) -> None
get(bundle_id) -> Reservation | None
active(now) -> list[Reservation]
expired(now) -> list[Reservation]
release(bundle_id, *, owner=None) -> None
refresh(bundle_id, ttl, *, owner=None) -> None
```

普通租约路径不读取这些键。`reservation_ttl` 控制拼装书签 TTL，默认 `30.0` 秒；启用公平准入时 marker 使用 `fairness_ttl`，默认 `300.0` 秒。

## 5. 公平准入

```python
@dataclass(frozen=True)
class BundleFairness:
    max_per_consumer: int | None = None
    max_total: int | None = None
    per_pool_headroom: int = 1
    wait: bool = True
    timeout: float | None = None
```

准入在获取任何成员之前执行，计数由 `BundleStore` 中的活动 marker 汇总：

- `max_total` 限制全局并发组合数。
- `max_per_consumer` 限制同一 consumer 的并发组合数。
- `per_pool_headroom` 从当前 `IDLE` 中为普通单池请求保留空位；组合只能使用 `max(0, idle - headroom)` 的额度。
- 超额时 `wait=True` 排队，`wait=False` 立即抛 `BundleQuotaExceeded`；`timeout` 限制等待时间。
- `BundleRequest.priority` 决定实例内等待者的唤醒顺序；释放或 GC 后唤醒最高优先级等待者并重新检查准入。
- Redis 跨实例等待没有推送通道，使用 `WAITER_POLL_INTERVAL=0.1s` 轮询共享计数；跨实例优先级为尽力而为。

公平检查与 marker 占位在 Memory 锁或 Redis Lua 中原子完成，避免并发请求同时通过检查。准入失败不会获取成员；回滚、取消、归还和 GC 都会释放对应配额。

## 6. 保活、GC 与所有权

`bundle_gc_interval` 默认 `30.0` 秒。启用两阶段或公平准入后，Purser 自动运行 `gc_bundles()`（REST `POST /pools/{pool}/bundles/gc`），也可显式调用：

- 刷新本进程仍持有的组合 marker，避免长期持有的组合被误判为过期。
- 对已提交且成员租约仍存活的组合刷新 marker，保留跨实例公平计数。
- 对过期 `assembling` marker 中记录的成员按 `(rid, token)` 强制回收，再清理 marker。
- 已提交但成员已全部归还的过期 marker 只清理，不撤销其他租约。
- marker 过期后即使复用同一 `bundle_id`，旧 owner 的成员写入、确认、保活和释放也不能修改或删除新代际。

## 7. 配置与不变量

| 配置 | 默认 | 行为 |
| --- | --- | --- |
| `Purser(bundle_mode=...)` | `"rollback"` | 选择回滚或两阶段协议 |
| `BundleRequest.strict` | `None` | 逐请求覆盖两阶段 |
| `Purser(bundle_fairness=...)` | `None` | 启用公平准入 |
| `BundleRequest.priority` | `0` | 公平等待队列内优先级 |
| `reservation_ttl` | `30.0` | 两阶段成员书签 TTL |
| `bundle_gc_interval` | `30.0` | 自动 GC 扫描周期 |
| `fairness_ttl` | `300.0` | 公平 marker TTL |

当前不变量：

1. 默认回滚且无公平准入时不创建 `BundleStore`。
2. 普通 `register_lease`、`transition_acquire` 路径不依赖 `purser:bundle:v2:*`。
3. 两阶段只返回完整组合；`best_effort` 不能与两阶段同时使用。
4. 公平配额只作用于组合编排层，不改变池内分配器和普通请求语义。
5. 所有 marker 写操作校验 owner；清理不能越过代际边界。
6. 失败、取消和 GC 只释放本次请求实际拥有的成员与 marker。
