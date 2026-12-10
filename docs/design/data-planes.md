# 数据平面与丢失语义

Purser 把“资源是什么”和“资源现在被谁占着”拆成两个平面。理解这两个平面各自的权威范围，才能正确选择后端、备份策略与 Redis 部署方式。

> 运行时边界：以下默认协调路径的丢失与进程内事件历史说明不描述控制面。启用控制面后，SQLite/MySQL 是资源、holding、事件与报表的权威，Redis 只是可重建投影和唤醒通道；控制面禁止 `fail_open`，详见[多实例部署](../guides/multi-instance.md)。

| 平面 | 实现 | 保存内容 | 谁是权威 |
| --- | --- | --- | --- |
| 存储层（storage） | `memory` / `sqlite` / `mysql` | 资源主数据、重要状态、槽位计数、`version` CAS | 长期权威；丢失即业务事故 |
| 协调层（coordination） | `memory` / `redis` | 默认协调路径的在途租约、心跳、等待唤醒；控制面的可重建投影与唤醒 | 默认协调路径中是运行期租约权威；控制面中 SQL 是权威 |

请求级校验缓存（`check_cache_ttl`）是进程内 dict，不进入任何平面。

两个平面独立取值，行为测试按 存储 × 协调 的笛卡尔积运行。参见[架构](architecture.md)与[多实例部署](../guides/multi-instance.md)。

## 三类“丢失”不是一个严重级别

最容易误读的是把“协调层丢失”当成一个严重级别。实际上要分三种情况：

### 1. 存储层丢失：业务事故

资源 ID、类型化 payload、状态、配额、密文都在存储里；审计在独立的 `AuditLog`（默认进程内存，`audit_path` 落 SQLite 哈希链）。存储丢失后无法从协调端重建，只能靠[备份与恢复](../guides/operations.md)。

- `sqlite` 适合单机持久化，仍需备份文件。
- `mysql` 适合已有数据库基建的多实例部署。
- `backup()` / `GET /backup` 的导出文件包含明文 payload（可能含密码、token 等敏感字段），必须按敏感数据保管；整库备份保留库内密文，两者不能相互替代。

### 2. 单实例丢失协调层数据：可对账收敛

协调端清空或重启后，`Pool.start()` 会读取协调端当前存活租约，并按槽位之和重设存储里的占用计数：

- 全孤儿（没有存活租约但存储仍有占用）→ 归零；
- 部分孤儿（部分租约存活）→ 按存活租约之和收敛；
- 资源主数据不受影响；
- 迟到 release（token 已不在协调端）幂等，不会误扣新持有者槽位。

这类丢失影响的是“这一刻的调度准确性”，恢复后可以收敛。

### 3. 默认多实例协调路径丢失 Redis 数据：可能重复占用 {#redis-persistence}

默认多实例协调路径共享同一个 Redis 时，如果 Redis 丢失在途租约：

- 实例 A 仍在用资源 R，但协调端已经没有 A 的租约记录；
- 实例 B 查询时看不到占用，会再次分配 R；
- 结果是**同一资源被两个消费者并发使用**。对代理/账号来说，这可能导致封号、风控或数据串用。

对账只能修正槽位计数，无法追回已经被“重复分配”的那段时间。因此：

!!! danger "默认协调路径的 Redis 必须按持久化组件部署"

    开启 AOF（推荐 `appendfsync everysec` 或更强）或等价的持久化策略，并纳入备份/高可用方案。不要把协调 Redis 当纯缓存，也不要随意 `FLUSHDB`——丢失在途租约会导致同一资源被并发使用。

单实例使用 `sqlite + memory` 或 `mysql + memory` 时没有跨实例可见性问题，但协调记录只存在于进程内，重启即清空。

## 进程内事件是另一类数据

默认运行时的进程内事件历史是另一类数据。每个池有独立的 `pool.bus`，队列与历史容量由建池时确定的 `PoolConfig.event_queue_size` 控制（默认 10 000 条）；池事件同步镜像到受 `Purser(event_queue_size=...)` 限制的全局 `ps.bus`。两条总线各自计数 `seq`，默认运行时的单池 SSE 与 REST 历史只读取 `pool.bus`：

- 进程重启后历史清空，客户端需要重新以 `after_seq=0` 订阅；
- 任一级容量溢出时只逐出该总线的最旧事件，慢订阅者会丢弃并告警；需要同时监控 `pool.bus.dropped` 与 `ps.bus.dropped`；
- 全局镜像保留跨池订阅能力，但不保证单池游标可跨总线复用；
- 需要长期审计时使用审计日志（`PURSER_AUDIT_PATH`），不要依赖进程内事件历史。启用控制面后，事件同事务写入 SQL `pool_events`，使用全局游标并按保留策略清理。

## fail-closed 与对账时机

- 默认协调路径连接或操作失败时默认抛 `BackendUnavailable`；显式 `fail_open=True` 才按本地状态继续数据面，但其他实例看不到降级期间的新租约，可能重复占用。控制面禁止 `fail_open`，Redis 命令面不可用时获取/续约失败，归还/撤销仍可凭 SQL 完成。
- Redis 连接与操作带 5 秒超时，并强制 RESP2 以兼容 Redis < 6。
- 对账发生在池启动时；启用维护任务时，默认每 60 秒执行一次周期扫描，也可通过 `scheduler_intervals["reconcile"]` 调整。默认协调路径由 `try_leader` 限制重复扫描；控制面由无主 `Reconciler` 修复 SQL 不变量并重建投影。
- 槽位硬不变量：`0 <= used_slots <= max_slots`，跨后端、跨实例成立。

## 选型与自检 {#selection}

| 场景 | storage | coordination | 必须做的事 |
| --- | --- | --- | --- |
| 本地开发/测试 | `memory` | `memory` | 接受重启即清空 |
| 单机持久化 | `sqlite` | `memory` | 备份数据库文件 |
| 单实例服务 | `sqlite` / `mysql` | `memory` | 备份数据库；重启后等待对账 |
| 多实例服务 | `sqlite` / `mysql` | `redis` | 默认协调路径必须持久化 Redis；启用控制面后备份整库与审计库，使用 SQLite 时保留 `.key`，并验证投影可重建 |

上线前至少确认：

```bash
curl http://127.0.0.1:8000/readyz
curl -H "Authorization: Bearer $PURSER_READONLY_KEY" http://127.0.0.1:8000/service   # 每个实例的 storage / coordination 是否一致
```

默认协调路径还要验证 Redis 的持久化配置确实生效，而不是只看到 `PURSER_REDIS_URL` 能连通；启用控制面后则验证 SQL 整库备份和 Redis 投影重建流程。

相关页面：[架构](architecture.md)、[多实例部署](../guides/multi-instance.md)、[后端配置示例](../guides/backend-configuration.md)、[运维操作](../guides/operations.md)。
