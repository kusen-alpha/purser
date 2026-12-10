# ControlPlane

`ControlPlane` 是多实例控制面的当前契约：`CONTROL_PROTOCOL_VERSION=2` 是池协议版本，`SCHEMA_VERSION=3` 是数据库迁移版本，两者不能混用。本页把**已经接入运行时的行为**与**部署要求、尚未验收的能力**分开说明。

!!! note "实现边界"

    当前源码已接入控制面的迁移、intent/holding 准入、资源 fence、无主对账、显式切换与精确回填、readiness、`ban` 的 `202 + intent_id` 异步执行，以及全局事件/SSE、持久用量报表、数据库验活 worker、配置热同步和自动保留策略。真实 Redis/MySQL 多进程验证仍需按本文末节执行；单元/契约测试通过不能替代真实后端验收。

## 支持矩阵

| storage / coordination | 模式 | 控制面 |
| --- | --- | --- |
| `memory` / `memory` | 默认运行时，单实例 | 不支持；`control_store` 抛 `ControlPlaneUnsupported` |
| `sqlite` 或 `mysql` / `memory` | 默认运行时，单实例 | 不支持 |
| `sqlite` 或 `mysql` / `redis` | 默认协调路径 | 不会自动启用 |
| `sqlite` 或 `mysql` / `redis` | 启用控制面后 | 支持，但必须显式启用 |

启用控制面后禁止 `PoolConfig(fail_open=True)`。Redis 命令面不可用时，acquire/renew 必须失败关闭；release/revoke 的权威结果来自 SQL，Redis 清理失败只留下可延迟清理的投影。

## 权威与投影

SQLite/MySQL 是唯一权威：资源主数据、`used_slots`、`consumer_holdings`、consumer counter、mutex、affinity、intent、配置 head、事件、用量与验活任务都以数据库事务为准。

Redis 使用 `purser:cp:v2:{pool}:...` 命名空间，保存：

- `lease:{token}`：租约投影（状态、intent、resource fence、owner generation 与到期时间）；
- 只发布的 Pub/Sub 通道 `config` / `wake` / `events`，消息只携带 pool/version/cursor 等提示。

Redis 消息只携带 pool/version/id 等提示，消费者必须回数据库读取。`Reconciler` 不选主：每个实例都可修复数据库不变量、接管过期 intent，并只按数据库中 `prepared/active/releasing` 的 holding 重建投影。重建校验 token/intent/fence，不用旧 Redis 记录复活已终态的租约。

`resources.used_slots` 的不变量是 `SUM(consumer_holdings.slots)`，仅累计 `prepared/active/releasing`；`released/revoked/expired` 不占槽。consumer 上限按租约数计数，同一 `(pool, consumer, mutex_group)` 最多一个占用持有。

## 显式单向切换

公开 API 是 `ResourcePool.enable_control_plane()`，返回池协议版本：

```python
version = await pool.enable_control_plane()  # 成功返回 2
```

启用前调用方必须完成部署级停写与排空：

1. 从负载均衡摘掉目标池流量，停止所有现有写节点与后台写任务；仅停止当前进程不够。
2. 归还或撤销全部切换前租约，确认 Redis 租约集合、本进程租约、SQL `used_slots`、控制面 holdings 与未完成 intent 都为空。
3. 备份数据库与审计库；使用 SQLite 时同时备份 SQLite `.key` 侧车文件。确认所有节点能完成控制面 schema 迁移。
4. 部署支持控制面的新节点，执行只读对账并验证 `used_slots = SUM(占用中 holdings.slots)`。
5. 调用 `await pool.enable_control_plane()`，再恢复新写节点与流量。

方法只接受 `sqlite/mysql + redis`，拒绝 `fail_open`，并再次检查协调端、本地租约、SQL 槽位、holdings 与 pending intent。任一检查失败抛 `BadConfig`。

!!! danger "默认不猜测回填，也没有自动 down-migration"

    `enable_control_plane()` 默认要求切换前租约完全排空，不会从 Redis 快照或切换前 SQL `used_slots` 猜测 holding。停写后若 Redis 租约与 SQL 槽位精确一致，可显式使用 `await pool.enable_control_plane(backfill=True)`；切换事务会校验资源、token、consumer mutex 和每个资源的槽位总和，任一不匹配都拒绝整个回填。控制面切换是单向的；回滚必须停写并恢复切换前备份，运行时不会自动删除控制面表或切回默认协调路径。默认协调路径不读取控制面表。

## Intent 与 Holding

### `operation_intents`

`IntentService` 为 acquire/renew/release/revoke/expire 与部分维护操作保存请求、结果和执行进度。唯一键是 `(pool, operation, idem_key)`；`request_hash` 是规范化请求的 SHA-256。acquire 的 hash 不包含 `trace_id`，相同幂等键配不同请求抛 `IntentConflict`。

| 状态 | 含义 |
| --- | --- |
| `prepared` | 已记录请求，尚未提交数据库持有 |
| `db_committed` | holding、槽位、counter/mutex、affinity 与事件已同事务提交 |
| `coord_confirmed` | Redis 投影已从 prepared 条件确认 |
| `dispatched` | 已调用适配器钩子 |
| `succeeded` | 终态成功；结果在 `result_json` |
| `compensating` | 契约中的补偿状态 |
| `compensated` / `failed` / `aborted` | 终态；`aborted` 仅允许尚无 holding 的 prepared intent |

终态 intent 可重放已保存结果；acquire 只有对应 holding 仍为未过期 `active` 时才重放租约，已结束的租约不会被重新激活。未完成 intent 的领取通过 CAS 递增 `owner_generation`，后续状态写入必须同时匹配 `owner_id + owner_generation`。

### `consumer_holdings`

```text
prepared -> active -> releasing -> released / revoked / expired
```

`prepared` 已占槽但尚未对客户端可见；`active` 才可续约和交客户端；`releasing` 禁止续约并进入幂等释放。`resources.allocation_seq` 在每次成功分配时递增，holding 保存 `resource_fence`。释放、撤销、Redis 注销与补偿都必须匹配 token 和 fence，迟到请求不能修改新持有者的槽位。

### 崩溃与适配器语义

SQL 提交后、Redis confirm 前后或适配器钩子前后崩溃，都由数据库状态决定下一步；超时后先回读，不立即盲补偿。租约过期后，任意实例可按 owner generation 接管未完成 intent，因此外部副作用必须按 **at-least-once** 设计：重复投递使用相同 `event_id` 去重，并拒绝低于当前 resource fence/owner generation 的迟到结果。

现有 acquire 路径调用 `on_acquire`；控制面适配器发布契约另提供 `AdapterManifest` 与 `ControlEvent`，要求 `ResourceAdapter.on_control_event()` 接收该事件。manifest 必须声明 `control_v2`、`idempotent_hooks`、`fenced_hooks`，适配器显式声明 `control_hooks_idempotent=True`、`control_hooks_fenced=True` 并覆盖 `on_control_event`。内核无法证明任意 Python 副作用幂等，不满足条件拒绝发布控制面 manifest；该发布契约的运行时接线以[配置同步](#配置版本与滚动升级)为准。

## Readiness

`GET /healthz` 只表示进程存活；`GET /readyz` 返回 `200` 或 `503`，无需鉴权，响应形如：

```json
{
  "status": "ready",
  "checks": [{"name": "pool.proxies", "status": "ok", "detail": {"reconciled": true}}],
  "pools": ["proxies"],
  "checked_at": 1764000000.0,
  "watermark": 1764000000.0
}
```

当前 `ReadinessChecker` 的预算为：单次数据库探针/池状态/心跳写 `500ms`，Redis PING `300ms`，总预算 `1s`，报告缓存 `1s`。检查项包括 schema 版本、数据库时钟偏差与 pending intent、Redis 可达性、池启动/对账、pool binding、本地配置版本、adapter manifest 与实例心跳。协议版本分支：`< 1` 报 error（跳过后续检查）、`> 2` 报 error、`== 1` 仅 warning；config/adapter 比对只在 `protocol == 2` 时执行。时钟偏差大于 `1s` 为 warning、大于 `5s` 为 error；pending intent 大于 `1000` 为 warning；任一 error 返回 503。

Pub/Sub 中断不等于事件丢失：消费者可用数据库轮询降级。报表聚合延迟应告警，但不能伪造“报表已追平”。当前 readiness 探针执行 Redis PING，不把 Lua 调用或报表 worker 延迟单独列为强制检查项。

## 配置版本与滚动升级

`ConfigStore` 的数据库契约已实现：

- `pool_config_versions` 保存不可变 `config_json`、`config_hash`、`base_version` 与 adapter manifest；
- 版本身份为 `(pool, config_hash, adapter_manifest_id)` 三元组：同池同 hash 且同 manifest 复用已有版本，hash 相同但 manifest 不同则新建版本；`draft -> published -> superseded`；
- `pool_config_heads.current_version` 是唯一发布权威，`publish(..., expected_current_version=...)` 使用 CAS，冲突抛 `VersionConflict`；
- `AdapterManifest.protocol_version` 固定 artifact/schema hash、协议版本、能力、内核版本范围与 active/retired 状态；
- `ConfigPoller` 串行应用更新版本，立即轮询并以 `4.5–5s` 抖动（上界钳制 5s）兜底；Redis 只发版本提示，迟到/重复/伪造提示都不能回滚本地版本；
- `control_instances` 单调记录各实例已应用版本，用于滚动升级确认。

!!! info "运行时已接线"

    `ResourcePool.publish_config()` 写入数据库 head；池启动时先加载 head，再进入 ready。运行中由 Redis Pub/Sub 提示唤醒，并以 `4.5–5s` 数据库轮询兜底；`acquire()` 和 waiter 服务前都会校验本地配置与数据库 head，不兼容时失败关闭。pools JSON 只作为 bootstrap，不能覆盖数据库 head。

滚动升级要求：

1. 先部署协议/manifest 兼容的新节点，等待 `/readyz` 为 ready，并确认其已应用当前 head。
2. 再发布新配置版本；双 writer 由 head CAS 裁决，失败方重新读取。
3. 确认所有实例追上目标版本后，再摘除现有节点。
4. 不兼容节点必须先摘流量、停止获取并排空；不得让未启用控制面的实例在控制面 binding 上继续写默认协调路径。
5. 不在运行时动态下发 Python 适配器代码；manifest 校验失败应拒绝启用控制面。

## 全局事件与游标

启用控制面后，领域事务同写 `pool_events`，作为 transactional outbox；本地 `EventBus` 只是投影，不承担跨实例可靠性。`seq` 是数据库全局自增序号，不是池内序号，也不是重启归零的 `Event.seq`。

`EventService` 已实现数据库回放：

- `history(pool, after_seq=...)` 按全局 `seq > after_seq` 过滤单池事件；
- 响应含 `cursor`、`oldest_seq`、`latest_seq` 及池内边界；
- 只有全局保留窗口才能证明 cursor 断档，不能拿单池最小 seq 误判其他池已消费的游标；
- `stream()` 输出 SSE `id: <global seq>`，无事件时等待 Redis 唤醒，最长 `0.5s` 后轮询数据库；
- `parse_last_event_id()` 校验非负整数；早于保留窗口的游标抛 `EventCursorGap`。

!!! warning "SQL 持久事件与进程内事件的游标不能混用"

    启用控制面后，REST/SSE 路由已接到 `EventService` 与 `Last-Event-ID` 解析。历史请求遇到断档返回 HTTP `410`，SSE 发送 `event: cursor_gap`；客户端应从 `oldest_seq` 重新建立快照，不能伪装连续。默认运行时的进程内事件路由仍使用池级 `Event.seq` 和 0.5 秒轮询，该游标重启归零，不能当作控制面全局游标。

## 用量事实、Rollup 与 Watermark

release 终态与 `usage_facts` 同事务写入，`UNIQUE(pool, token)` 防止重复记账。`ReportingService.aggregate_usage()` 在一个写事务内选择 `rolled_up_at IS NULL` 的 fact，按小时桶和 `consumer/target/pool/kind` 维度 UPSERT `usage_rollups`，再条件标记 fact；崩溃重跑只处理未标记行。

`watermark` 不是“最近一条已聚合 fact 的时间”，而是**连续已聚合前缀的 `released_at`**：只要仍有更早的未聚合 fact，水位就不能越过它。报表同时返回 `pending_facts`，active 分组读取数据库中的占用中 holding，而不是本地租约缓存。

当前 `/reports/usage` 在所选池全部启用控制面时路由到 `ReportingService`；默认运行时或混合池仍返回进程内账本响应，不静默混合两种数据源。聚合 worker 与 REST 查询可以并发，watermark 用于判断聚合追平程度，不表示所有历史 fact 已永久保留。启用控制面的池启动后会自动运行聚合 worker，REST 查询本身保持只读。

## 数据库验活任务

控制面 schema 定义 `validation_jobs` 与 `validation_job_items`：

- job：`queued/running/cancelling/completed/cancelled/failed`；
- item：`pending/leased/running/completed/cancelled/failed`；
- worker 通过 CAS 领取 item 并递增 owner generation；
- 结果必须匹配 attempt/fence，旧 worker 不能覆盖新结果；
- 取消只跳过 pending，in-flight 外部探活正常完成；
- 崩溃后 item 租约到期，由任意实例接管。

外部探活按 **at-least-once** 投递，适配器必须可重复执行。启用控制面后，查询/取消路由使用 SQL `ValidationStore`；`DurableValidationRunner` 实现了领取、心跳、fenced 完成与过期接管，并随启用控制面的池自动启动。启用控制面后，公开批量导入会在导入事务提交前创建 durable job；未启用控制面的池仍使用进程内任务，不承诺跨实例接管。

## Operations API

启用控制面后，`ban` 是已接入的异步多步操作：REST 返回 `202` 与 `{"ok": true, "intent_id": "...", "state": "banning"}`，随后用只读权限查询：

```bash
curl -H "Authorization: Bearer $PURSER_READONLY_KEY" \
  http://127.0.0.1:8000/operations/<intent_id>
```

响应是 `operation_intents` 视图，包含 `operation`、`status`、`owner_generation`、`attempts`、`result_json`、`error` 与时间戳；不存在返回 `404`。查询只表示持久操作进度，不等于外部副作用已经确认。当前并非所有维护动作都返回 `202`，其余管理端点使用同步契约。

## 保留策略

以下是启用控制面后已接入运行时的清理策略。`LifecycleService` 在启用控制面时启动 `RetentionService` worker，首次启动执行一轮，随后每小时执行一轮；每次 SQL 清理都有批次上限，并只清理满足以下条件的记录：

| 数据 | 目标保留 |
| --- | --- |
| intent / holding 终态 | 7 天 |
| 零 consumer counter | 24 小时 |
| affinity | 30 天，并限制每个 key 的热点资源数 |
| `pool_events` | 30 天 |
| `usage_facts` | 7 天 |
| `usage_rollups` | 400 天 |
| validation | 最近 100 个终态任务，且不短于 30 天 |
| config / manifest / migration | 不自动清理 |

清理必须保留当前 holding、未完成 intent、未聚合 fact 与仍需追平的 watermark；删除事件后，旧 cursor 按断档处理。资源、审计、指标与进程内数据的保留见[数据保留](../guides/data-retention.md)。

## 真实后端验证

真实 Redis/MySQL 测试必须使用专用实例和数据库，通过 `PURSER_TEST_REDIS_URL`、`PURSER_TEST_MYSQL_URL` 门控：

```bash
export PURSER_TEST_REDIS_URL="redis://127.0.0.1:7001/15"   # 测试会 flush 此 DB
export PURSER_TEST_MYSQL_URL="mysql://root:pass@127.0.0.1:3306/purser_test"
.venv/Scripts/python.exe -m pytest tests/test_control_*.py -q -n0
```

未设置变量而跳过集成用例，或只通过 fakeredis/SQLite 契约测试，都不能证明真实多进程、Redis 投影丢失、MySQL 锁竞争或故障恢复已经验证。生产切换前至少覆盖 1/2/3 个独立进程、SQL 提交边界崩溃、Redis confirm 前后、迟到 release、双 writer head CAS、全局 cursor 410 与验活接管。

相关页面：[多实例部署](../guides/multi-instance.md)、[数据模型](data-models.md)、[ResourcePool](python-api/pools.md)、[Events](rest-api/events.md)、[Reports](rest-api/reports.md)、[Admin](rest-api/admin.md)、[测试与工程规范](https://github.com/kusen-alpha/purser/blob/master/docs/contributing/testing.md)。
