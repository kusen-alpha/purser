# Reports

用量报表与后台验活任务端点：统计窗口、分组维度、批次进度与任务取消。认证、错误信封与幂等键语义统一见 [REST API 基础约定](index.md#基础约定)。

## 用量报表

`GET /reports/usage` 把**已归还租约的历史用量**与**当前在租/池负载快照**合并成一个响应，只读密钥可用。

| 参数 | 默认 | 说明 |
| --- | --- | --- |
| `group_by` | `consumer` | `consumer` / `target` / `pool` / `kind` |
| `since` / `until` | 不限 | 闭合区间，Unix epoch 秒；必须为有限数，`since > until` 返回 `422` |
| `pool` | 全部池 | 限定单池，不存在返回 `404` |
| `limit` | `20` | 分组行数上限，`1..500` |

### 默认运行时

数据源是进程内有界账本（`Purser(usage_ledger_size=...)`），默认 50000 条，满后淘汰最旧记录，重启清空。`used` 取归还时的 `used` 参数；未显式传值时按租约的 `used` 或 1 计（`pool.lease()` 默认传 0）。`force_revoke` 记 `outcome="preempted"`、`used=0`。

### 启用控制面后

所选池全部启用控制面时，路由使用 `ReportingService`，响应 `source="database"`；默认运行时或混合池仍返回内存账本响应，不静默混合数据源。

- release 终态与 `usage_facts` 同事务写入，`UNIQUE(pool, token)` 防止重复记账；`used` / `slots` / `outcome` / `released_at` 是报表事实。
- 查询保持只读；启用控制面的池启动后，由后台 worker 将待处理 fact UPSERT 到小时 rollup，再标记 `rolled_up_at`，崩溃重跑不会重复累加。
- SQL 报表的 `window.capacity` 为 `null`，`retained` 是所选池内保留的 fact 总数（不受 `since` / `until` 过滤）；rollup 不会替代报表所需的精确 retained facts。
- `active` 分组读取 SQL 中 `prepared/active/releasing` holdings，而不是本地租约缓存；`pools` 的 `waiting` 当前为 `0`、`avg_health` 为 `null`。
- `watermark` 是**连续已聚合前缀的 `released_at`**。只要仍有更早的未聚合 fact，水位就不能越过它；它不是最后一条 fact 的时间。
- `pending_facts` 表示尚未聚合的 fact 数；启用控制面的池由后台 worker 持续聚合，部署时应监控该值与 worker 日志。

SQL 报表响应在内存账本公共字段之外增加：

```json
{
  "source": "database",
  "window": {"since": null, "until": null, "oldest": 1731000000.0,
             "newest": 1731000100.0, "events": 42, "retained": 42, "capacity": null},
  "group_by": "consumer",
  "totals": {"releases": 42, "used": 57, "slots": 42,
             "outcomes": {"ok": 40, "captcha": 2}},
  "groups": [
    {"key": "c1", "releases": 30, "used": 45, "slots": 30,
     "outcomes": {"ok": 29, "captcha": 1}}
  ],
  "groups_total": 3,
  "truncated": false,
  "active": {"group_by": "consumer",
             "groups": [{"key": "c2", "leases": 2, "slots": 2}]},
  "pools": [
    {"name": "proxy-a", "kind": "proxy", "total": 10,
     "counts": {"idle": 8, "active": 2}, "open": 10,
     "active_leases": 2, "waiting": 0, "avg_health": null}
  ],
  "watermark": 1731000100.0,
  "pending_facts": 0
}
```

两类数据源都支持 `consumer|target|pool|kind` 分组，空键使用 `(anonymous)` / `(no target)`；`active` 与 `pools` 是实时快照，不受 `since` / `until` 影响，也不计入 `totals`。`retained` 是所选池内保留的 fact 总数，同样不受 `since` / `until` 过滤。`truncated=true` 表示分组行被 `limit` 截断。长期数据应落入外部数仓，清理策略见[数据保留](../../guides/data-retention.md)。

## 批量验活任务

显式 `import_validate="batch"`（以及默认 `auto` 下超过 10 条的导入）会把本次导入交给后台验活任务，任务 id 就是导入报告里的 `batch_id`。

| 方法 | 路径 | 说明 |
| --- | --- | --- |
| `GET` | `/pools/{pool}/validate-jobs` | 任务列表，按创建时间倒序 |
| `GET` | `/pools/{pool}/validate-jobs/{id}` | 单任务进度；不存在返回 404 |
| `POST` | `/pools/{pool}/validate-jobs/{id}/cancel` | 协作式取消；需写权限 |

默认运行时的进程内验活任务生命周期为 `running → cancelling → cancelled` 或 `running → completed`：未开始条目计 `skipped`，在途探活完成后才收尾。取消已结束任务是幂等空操作，返回 `"cancelled": false`。并发度沿用 `validate_workers`，`errors` 最多 100 条；内存表最多保留 100 个终态任务，重启清空。

启用控制面后，查询/取消路由使用 SQL `ValidationStore`，SQL durable job 状态为 `queued/running/cancelling/completed/cancelled/failed`。取消只把 pending item 置为 cancelled；leased/running item 保持租约并正常完成。结果写入必须匹配 owner generation 与 fence，租约过期后可由其他实例重新领取，外部探活因此是 **at-least-once**。

!!! info "两类验活任务的边界"

    启用控制面后，公开批量导入在导入事务提交前创建 SQL durable job，runner 随池自动启动，支持跨实例过期接管与 fenced 完成。默认运行时仍创建进程内验活任务，重启后不会保留。

另可查询导入批次：`GET /pools/{pool}/batches`。完整契约见 [ControlPlane](../control-plane.md#数据库验活任务)。
