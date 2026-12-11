# 数据保留

Purser 的“数据”分散在几个不同寿命的容器里。做合规、容量规划或备份策略时，必须分别处理；没有一个全局的“保留 N 天”开关。

## 一张表看清

| 数据 | 存在哪 | 默认寿命 | 如何控制 |
| --- | --- | --- | --- |
| 活跃资源 | 存储层 | 持久 | 删除 / `archive_retention` |
| 归档资源 | 存储层 | 30 天 | `archive_retention`，`archive_gc` 到期硬删除 |
| `LOST` 资源 | 存储层 | 4 小时 | `lost_retention`，之后转 `ARCHIVED` |
| 过期资源 | 存储层 | 永久（默认） | `expired_retention`（默认 `None`，不自动归档） |
| 默认协调路径租约 | 协调层 | `lease_ttl` | 心跳续约；过期由 reaper 回收 |
| 控制面 holding / intent | SQLite/MySQL | 终态目标 7 天 | 启用控制面后由 retention worker 自动清理终态记录 |
| 进程内事件 | 进程内存 | 每池最近 10000 条 | 池级 `event_queue_size`；全局镜像受 `Purser(event_queue_size=...)` 限制 |
| SQL 持久事件 | SQLite/MySQL outbox | 目标 30 天 | 自动清理；删除后旧 cursor 按断档处理 |
| 进程内用量明细 | 进程内存 | 最近 50000 条 | `Purser(usage_ledger_size=...)` |
| 控制面用量 facts / rollups | SQLite/MySQL | fact 目标 7 天；rollup 400 天 | retention worker 先聚合再按 watermark 清理 |
| 指标 | 进程内存 | 进程生命周期 | 无持久化；外部抓取决定历史 |
| 审计 | 内存或 SQLite | 无自动清理 | `audit_path`；只能整库归档，不能删链首 |
| 幂等结果 | 内存或 Redis | 600 秒 | `Idempotency-Key` 缓存 TTL |
| 备份 | 调用方决定 | 无自动清理 | `backup()` / `GET /backup` 由你保存 |
| 日志 | 部署层 | 无 | 外部日志系统 |

## 资源

### 正常流转

资源不会因为“很久没被使用”而自动删除。离开调度只有几条路径：

- 人工 `ban` / `suspend` / `drain`；
- 验活失败进入 `QUARANTINED`，到期后由 `quarantine_gc` 放回；
- `LOST` 超过 `lost_retention` 转 `ARCHIVED`；
- 绝对过期（`expires_at`）转 `SUSPENDED`；
- 管理员显式归档。

`BANNED` 与 `QUARANTINED` 都保留 payload；只有进入 `ARCHIVED` 并超过保留期才会被擦除。

### 真正的删除

```python
pool = await ps.create_pool(
    name="proxies",
    kind="proxy",
    archive_retention=7 * 86400,   # 归档 7 天后删除
    lost_retention=2 * 3600,
)
```

`archive_gc` 到期时先把 payload 置为 `{"erased": True}`，再从存储删除整行，并写一条 `archive_maintenance_delete` 审计。备份里如果还留着旧副本，删除不会追溯备份。

`expire_gc` 是**可选**的：只有显式设置 `expired_retention` 才会启用。它只处理带 `expired_at` 的 `SUSPENDED` 资源，不会碰人工暂停的资源；处理方式是转 `ARCHIVED`，再等 `archive_retention` 到期删除。

```python
pool = await ps.create_pool(name="accounts", kind="account", expired_retention=30 * 86400)
```

维护任务默认由后台周期执行，也可手动补执行：

```bash
curl -X POST -H "Authorization: Bearer $PURSER_API_KEY" http://127.0.0.1:8000/pools/proxies/maintenance/archive_gc
curl -X POST -H "Authorization: Bearer $PURSER_API_KEY" http://127.0.0.1:8000/pools/proxies/maintenance/expire_gc
```

### 删除整个池

`DELETE /pools/{pool}?force=true` 会移除池及其资源。这是即时且不可恢复的操作；需要留档时先 `backup()`。活跃租约存在时，不加 `force` 会被拒绝。

## 事件、指标与用量

默认运行时的这三种数据都是**进程内、重启清空**的观测数据；启用控制面后，事件与用量使用 SQL 持久化，指标为进程内计数：

- 每个池的事件队列与历史各是一个有界环形缓冲，容量来自该池的 `event_queue_size`（默认 10000）。队列满时淘汰最旧事件，`pool.bus.dropped` 递增；REST 历史单次最多返回 1000 条。事件还会同步镜像到容量由 `Purser(event_queue_size=...)` 控制的全局 `ps.bus`。
- 指标是累计计数器，重启归零；Prometheus 的历史取决于抓取与远端保留策略。
- 用量账本默认保留 50000 条归还记录，超出淘汰最旧；`Purser(usage_ledger_size=...)` 可调。

如果这些数据有合规或计费价值，必须在外部留存：

```bash
# 定时拉取并落库
curl -H "Authorization: Bearer $PURSER_READONLY_KEY" \
  "http://127.0.0.1:8000/reports/usage?group_by=consumer&limit=500"
```

事件同理：默认运行时订阅后立即写入外部存储，或定期按池级 `after_seq` 拉取进程内历史，不要当作可靠账本。启用控制面后按全局 cursor 拉取 SQL outbox；cursor 返回 `410` 时从 `oldest_seq` 重建快照。报表与事件是运维/账务数据，不等同于哈希链审计。

## 审计

审计是唯一“默认应该长期保留”的内置数据，但库不替你清理：

- 未配置 `audit_path` 时只在内存，重启即丢。
- 配置后写入独立 SQLite（WAL），启动时把**全部历史加载进内存**。审计量很大时，启动内存与时间会随之增长。
- 没有 TTL、没有自动截断；`verify()` 从链首开始校验，删除开头任意行都会让校验失败。

### 归档方式

需要限制单库大小时，按“整库归档 + 新链”处理，而不是删旧行：

1. 选一个维护窗口，暂停写操作（或短暂停机）。
2. 复制审计 SQLite 文件到归档位置，保留原始文件作为证据。
3. 让服务指向新的 `audit_path`（或移走旧文件后重启）。
4. 归档文件单独保存；需要校验时用对应版本的代码对整库执行 `verify()`。

不要用 `DELETE FROM audit_log WHERE seq < ...` 之类的语句“清理”审计；这会直接破坏哈希链。

## 备份

`backup()` 不在服务端保留历史，也不会自动轮转。你需要自己决定：

- 备份频率与保留代数；
- 是否加密（**备份含明文 payload**）；
- 谁能下载 `GET /backup`（仅 admin）；
- 恢复演练的频率。

`backup()` / `GET /backup` 只是配置和资源导出，不含控制面 holding、intent、config head、outbox 或 usage facts，不能替代整库备份。控制面灾难恢复需整库备份；使用 SQLite 时还必须保留 SQLite `.key` 侧车文件，审计库也需单独备份。详见[运维操作](operations.md#备份与恢复)。

恢复时租约不迁移，占用态归一为 `IDLE`；池的存储/协调取自当前部署。详见[Admin](../reference/rest-api/admin.md)。

## 控制面保留目标

这些策略由控制面的 retention worker 自动执行，不需要额外的 TTL 开关。worker 在启用控制面时启动，首次执行一轮后每小时执行一轮；清理按批次进行，不会删除 config、manifest 或 migration 记录。

| 数据 | 目标保留 | 清理约束 |
| --- | --- | --- |
| intent / holding 终态 | 7 天 | 不删非终态与当前占用 |
| 零 consumer counter | 24 小时 | 必须先确认无 holding |
| affinity | 30 天 | 同时限制每个 key 的热点资源数 |
| `pool_events` | 30 天 | 保留连续窗口；旧 cursor 必须收到 410 |
| `usage_facts` | 7 天 | 只能删已聚合 fact，不能越过 watermark |
| `usage_rollups` | 400 天 | 按小时桶和分组维度清理 |
| validation | 最近 100 个终态任务，且不短于 30 天 | 自动调用 `ValidationStore.prune()` |
| config / manifest / migration | 不自动清理 | 保留回滚/审计所需版本 |

自动清理使用单事务与批次上限，并验证 `used_slots = SUM(占用中 holdings.slots)`。切换前的备份是唯一受支持的回退依据，运行时不会自动 down-migration。详见 [ControlPlane](../reference/control-plane.md#保留策略)。

## 幂等与协调数据

- 幂等结果默认保留 600 秒；单实例存在内存，配置 Redis 时共享。过期后同一个 `Idempotency-Key` 会重新执行。通过 `redis_url` 创建的内部 Redis 客户端由 `Purser.close()` 关闭；通过 `redis_client` 注入的客户端仍由调用方负责关闭。
- 默认协调路径的运行期租约与唤醒键在协调层，资源槽位计数在存储层；Redis 持久化策略决定崩溃后能恢复多少在途状态，不能当纯缓存。
- 启用控制面后，holding/intent/事件/用量以 SQL 为权威；Redis `purser:cp:v2:{pool}:...` 是可重建投影与唤醒，不是回填切换前租约或恢复已终态 SQL 租约的依据。
- SQLite 的 `.key` 侧车文件与审计库、业务库一样需要纳入备份；丢了它，历史密文不可解。

## 建议策略

| 场景 | 建议 |
| --- | --- |
| 开发/测试 | 全部默认；接受重启清空 |
| 单机生产 | 备份 SQLite、SQLite `.key` 侧车文件与审计库；`archive_retention` 按合规设定；外部抓指标 |
| 多实例生产 | 备份 MySQL；审计单独归档；用量报表定时入仓；Redis 开 AOF 并独立备份 |
| 含个人数据 | 缩短 `archive_retention`、启用 `expired_retention`；备份加密并设定销毁周期；审计访问留痕 |

相关页面：[运维操作](operations.md)、[审计目录](../reference/audit.md)、[事件目录](../reference/events.md)、[安全模型](security.md)、[生产检查清单](production-checklist.md)。