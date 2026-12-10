# 多实例部署

多实例部署要把**权威存储**与**可重建协调投影**分开，并明确池使用默认协调路径还是已显式启用控制面。

## 平面组合与支持模式

| 组合 | 支持语义 |
| --- | --- |
| `memory + memory` | 默认运行时，单实例 |
| `sqlite/mysql + memory` | 默认运行时，单实例；资源可持久化，但租约不跨进程 |
| `sqlite/mysql + redis`，默认协调路径 | 共享 Redis 租约；**每份存储分片只允许一个存活写实例**；不会自动启用控制面 |
| `sqlite/mysql + redis`，启用控制面后 | 完整多实例控制面，需显式启用 |

`PURSER_REDIS_URL` 只提供连接串，**不会**自动切换协调层；多实例必须同时设置 `PURSER_COORDINATION=redis`（或 `--coordination redis`）。

文档中的“默认协调路径”与“控制面”分别对应池持久化的 `protocol_version` 1 与 2；该数字是持久化契约标识，不是库版本。判断某个池当前处于哪种模式，以 `control_pool_state(pool_name)["protocol_version"]` 为准；`storage.control_plane_version` 只表示后端能力（sqlite/mysql 恒为 2），不能据此认定已启用控制面。

## 默认协调路径的仲裁边界

默认协调路径把占用计数写入存储、把租约写入协调层，是两次独立写入。启动对账（`Pool.start()` 触发的 `_reconcile_leases()`）若落在另一实例“已计数、未登记”的窗口内，会把在途 acquire 的槽位清零；随后租约登记成功，就出现“占用量为 0、协调层却有活租约”的状态，两个消费者可能同时占用同一槽位。因此默认协调路径只在一个存储分片同时只有一个存活写实例时成立。

实例启动时若协调层已存在其他实例的存活租约，内核会输出告警，提示迁移控制面或收敛为单写实例。需要多个写实例共享同一分片、跨实例容量上限或互斥时，按下一节迁移到控制面。

启用控制面后，SQLite/MySQL 是资源、槽位、holding、intent、配置、事件、报表与验活任务的唯一权威。Redis 的 `purser:cp:v2:{pool}:...` 只保存可重建租约投影、索引和唤醒提示。消费者收到 Pub/Sub 后必须回数据库读取；Redis 丢失或重启不等于 SQL 持有丢失，可由任意实例的无主 `Reconciler` 重建投影。完整契约见 [ControlPlane](../reference/control-plane.md)。

## 启用控制面：停写、排空、单向切换

`ResourcePool.enable_control_plane()` 是显式 API，不会因为配置了 Redis 或启动新节点而自动执行：

```python
version = await pool.enable_control_plane()  # 成功返回 2
```

前置条件：目标池 `acquire_mode="lease"`（默认 `stateless` 不能启用控制面，`enable_control_plane()` 本身不校验，见下文）。

上线顺序：

1. 摘掉目标池流量，停止**所有**现有写节点与后台写任务。
2. 归还/撤销全部租约，确认切换前 Redis 租约、本地租约、SQL `used_slots`、控制面 holdings 和 pending intent 均为空。
3. 备份数据库与审计库；使用 SQLite 时同时备份 SQLite `.key` 侧车文件。部署能完成控制面迁移的新节点。
4. 先做只读对账，验证 `used_slots = SUM(prepared/active/releasing holdings.slots)`。
5. 调用 `enable_control_plane()`，确认 binding 已启用控制面后再恢复写入与流量。

方法拒绝非 `sqlite/mysql + redis`、`fail_open=True` 或未排空池。目标池还必须 `acquire_mode="lease"`：控制面 v2 不支持 `stateless` 抽样模式（默认值），但切换到控制面这一步不校验它，看起来会成功，直到首次 `acquire()` 才抛 `BadConfig`；迁移前先 `reconfigure(acquire_mode="lease")` 并完成排空。默认不会从 Redis 快照和切换前 SQL 计数猜测 holding；无法确认的持有必须保留并人工对账。若已停写且能确认切换前 Redis 租约与 SQL `used_slots` 精确一致，可显式调用 `enable_control_plane(backfill=True)` 导入持有；任何资源、token、consumer mutex 或槽位不匹配都会拒绝整个切换事务。切换是单向的，没有运行时自动 down-migration；回滚必须停写并恢复启用控制面前的备份。

## 原子准入与恢复

启用控制面后，acquire 在 SQL 事务内强制 consumer 上限、重复持有、mutex、资源状态/version 与槽位条件，并递增 `allocation_seq` 作为 resource fence。release/revoke 按 token + fence 条件归还，迟到请求不会误扣新持有者槽位。每个实例都可修复不变量、重建 Redis 投影和接管过期 intent，不需要单写入 leader。

SQL 提交后、Redis confirm 前后或适配器钩子前后崩溃，都先回读权威状态再恢复。外部钩子按 at-least-once 设计，必须按 `event_id` 去重并接受 owner generation/resource fence 保护。状态机、幂等与请求 hash 见 [ControlPlane：Intent 与 Holding](../reference/control-plane.md#intent-与-holding)。

## fail-closed

启用控制面后禁止 `fail_open`。Redis 命令面不可用时，acquire/renew 抛 `BackendUnavailable`；release/revoke 可凭 SQL 完成，并延迟清理 Redis 投影。默认协调路径默认 fail-closed，显式 `fail_open=True` 才会按本地状态继续，但其他实例看不到降级期间的新租约，可能重复占用。

Redis 连接与操作带 5 秒超时，并强制 RESP2 以兼容 Redis < 6。该超时与 `/readyz` 的 300ms Redis 探针预算是两回事。

## 重启对账 {#restart-reconcile}

默认协调路径的 `Pool.start()` 从协调端存活租约重设存储占用；Redis 协调记录丢失可能导致其他实例看不到在途租约，因此必须把 Redis 当持久化组件部署。启动对账与另一实例的在途 acquire 存在窗口竞态（见[默认协调路径的仲裁边界](#默认协调路径的仲裁边界)），多写场景必须启用控制面。

启用控制面后，`Pool.start()` 从 SQL holdings 恢复占用中投影，并处理过期 holding/intent。Redis 投影损坏或丢失不会把已释放租约复活；数据库终态与 fence 阻止旧投影覆盖新持有。`reconcile` 在控制面无 leader，默认协调路径仍使用 `try_leader` 限制重复扫描。

## 优雅停机与滚动升级

`PoolConfig(drain_timeout=...)` 大于 0 时，`close()` 停止新获取，等待在途租约归还；超时后由 `force_revoke(reason="drain_timeout")` 强制回收。默认 `0.0` 立即关闭。多实例切换前还要摘流量并等待其他实例排空。

启用控制面后，配置以不可变版本和数据库 head 为权威；兼容节点先部署并 ready，再发布/切换 head。实例启动时加载数据库 head，并由 `ConfigPoller` 每 5 秒轮询数据库和 Redis 唤醒提示；获取租约前会拒绝本地配置落后于权威 head 的实例。配置发布后，所有实例仍需部署兼容的适配器代码，运行时不会分发 Python 代码。

## 隔离约束

同一进程内的两个实例不能共享后端或适配器，实例也不能跨进程传递；完整规则与 `PURSER_ALLOW_SHARED_BACKENDS` 的适用范围见[门面族：进程边界](facades.md#process-boundary)。跨进程共享同一资源集合用 `ProcessPurser` / `SyncProcessPurser`（worker 侧 attach 后 `ensure_pool`）。

## 锁与重试

- 启用控制面后，SQLite 写路径使用 `BEGIN IMMEDIATE`；MySQL 使用 InnoDB 事务和固定锁顺序。仍有高频并发写时优先 MySQL。
- 版本/head CAS 冲突抛 `VersionConflict`；调用方重新读取后重试，不能盲重放写操作。
- 启用控制面后，权威租约状态在 SQL；Redis 与本地活跃租约缓存都是投影/缓存。

## 幂等获取

默认协调路径配置 Redis 时，`Purser` 使用 Redis 幂等存储；占位在慢获取期间按 TTL 续期，缓存写入失败或取消会归还已取得租约。

启用控制面后另有持久 `operation_intents`：同池同 operation 同幂等键共享一个 intent，规范化请求 hash 不同抛 `IntentConflict`；未完成操作可由其他实例按 owner generation 接管，终态结果重放而不会再次占槽。acquire 只重放仍 active 的 holding。该语义要求各实例连接同一数据库与 Redis，并使用 NTP 同步时钟。

## Readiness 与运维检查

`/healthz` 只表示进程存活；`/readyz` 会探测 schema、数据库、Redis、binding、对账、配置/manifest 与心跳。数据库探针预算 500ms、Redis PING 300ms、总预算 1s、缓存 1s；关键失败返回 `503`，时钟偏差和 intent 积压可返回 warning。

```bash
curl http://127.0.0.1:8000/healthz
curl http://127.0.0.1:8000/readyz
curl -H "Authorization: Bearer $PURSER_READONLY_KEY" \
  http://127.0.0.1:8000/service
curl -H "Authorization: Bearer $PURSER_READONLY_KEY" \
  http://127.0.0.1:8000/audit/verify
```

`/service` 返回当前 `storage` / `coordination` 与池列表；每个实例都必须接入同一套后端。启用控制面后，异步 `ban` 返回 `202 + intent_id`，可通过 `GET /operations/{intent_id}` 查询持久进度。

真实后端验证使用专用 `PURSER_TEST_REDIS_URL` / `PURSER_TEST_MYSQL_URL`；跳过真实用例或仅通过 fakeredis 不代表已验证多进程生产语义。

相关页面：[ControlPlane](../reference/control-plane.md)、[后端配置示例](backend-configuration.md)、[生产检查清单](production-checklist.md)、[可观测性](observability.md)、[数据保留](data-retention.md)。
