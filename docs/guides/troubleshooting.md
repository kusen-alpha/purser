# 排障

按“看到的现象”查找。每条给出最可能的原因和下一步动作；字段级契约仍以[参考](../reference/index.md)为准。

## 先确认三件事

1. **运行形态**：嵌入式、同机多进程（`ProcessPurser`）、REST 服务？异常类型与看日志的位置不同。
2. **后端组合**：`storage` 与 `coordination` 是否符合预期？控制台左栏或 `/service` 都会显示。
3. **资源状态**：`GET /pools/{pool}/resources` 或控制台资源表，先看是 `NEW`、`QUARANTINED` 还是根本没有资源。

## 获取不到资源

**`PoolEmpty`**

池内没有任何资源。

```bash
curl "http://127.0.0.1:8000/pools/proxies/resources"
```

先导入资源。注意 `Archived` 资源仍存在但不可分配；用 `state=archived` 过滤确认。

### `PoolExhausted`（等待超时或立即失败）

**等待超时**：异常消息会附带被跳过的过滤原因，例如 `tags=1`、`cooldown=2`、`consumer_limit`。按原因处理：

| 消息片段 | 含义 | 动作 |
| --- | --- | --- |
| `new=N, validating=N` | 资源未完成验活 | `admin.validate()`，或改用 `import_validate="auto"` |
| `tags=[...]` / `required_tag=...` | 没有任何资源匹配请求标签 | 检查标签拼写与导入时的 `tags` |
| `cooldown=N` | 资源或消费者仍在冷却 | 等冷却结束，或确认是否误用了 `RATE_LIMITED` |
| `slots=N` | 槽位不足 | 归还部分租约或调大 `max_slots` |
| `site_failure=N` | 请求目标的站点失败记忆仍生效 | 等 `site_failure_ttl` 过期，或确认是否把目标站错误误记到了资源 |
| `usage_quota=N` / `quota=N` | 用量或周期配额耗尽 | `admin.top_up()`，或等待 `quota_reset` |
| `schedule_window=N` / `expired=N` | 调度窗口关闭 / 资源已过期 | 等待窗口开启；清理或恢复过期资源 |
| `mutex_group=N` / `consumer_hold=N` | 同 consumer 已持有互斥组或该资源 | 归还后重试或换 consumer |
| `contention=N` | 通过全部过滤但竞争失败或被请求级校验拒绝 | 重试；对照 `NoSuitableResource` 与站点失败记忆 |
| `consumer_limit` | 达到 `max_leases_per_consumer` | 归还部分租约或调高上限 |

**立即失败**（`timeout <= 0` 或当前无法立即满足）：

- 池内资源全部是 `NEW` 且没有进行中的验活任务。这是 `import_validate="none"` 的典型表现。
- `timeout <= 0` 且当前无法立即满足。
- `scheduler="token_bucket"` 且令牌不足。

### `NoSuitableResource`

候选存在，但全部被请求级校验（`probe` / `on_request_check`）拒绝。检查：

- `probe` 目标是否可达、资源侧是否支持该协议；
- 站点失败记忆是否把目标判死（`site_failure_ttl`）；
- 是否把“目标站点错误”误报成 `network_error`，导致资源被隔离。

**`ResourceBusy`**

定向获取（`rid`）等待超时，资源仍被其他租约占用。查看当前租约：

```python
print(await pool.leases(rid=rid))
```

不要对定向获取做无退避的紧循环重试。

## 启动与运行时

**`NotStarted`**

运行时已经 `close()`，或者你显式调用了已关闭池的方法。同进程不支持重启；新建 `Purser` 实例。首次 `acquire()` 会自动启动，通常不需要手动 `start()`。

**`IsolationConflict`**

同一进程内**第二个** `Purser` 实例与已存在实例共享同一次存储/协调/适配器身份，sync 对象被 pickle，实例经 `fork` 继承到子进程，或 shared 后端未加 `PURSER_ALLOW_SHARED_BACKENDS=1` 的测试场景。跨线程共享同一实例是受支持的；每个进程/拥有者单独创建实例，同机多进程用 `ProcessPurser` / `SyncProcessPurser`（worker 侧用 `worker(address)` 取得进程级缓存门面后取池），见[多进程使用](multiprocessing.md)。

### `BackendUnavailable`

存储或协调后端不可用，默认 fail-closed（`fail_open=False`）。检查：

```bash
curl http://127.0.0.1:8000/readyz
```

- Redis/MySQL 连接串、网络、认证；
- 默认协调路径检查 Redis 是否配置持久化，多实例下不能当纯缓存；启用控制面后检查 SQL 权威数据与 Redis 投影重建；
- 恢复连接后按运行时对账：默认协调路径从存活协调租约收敛槽位；控制面从 SQL holdings 重建投影并处理过期 holding/intent。不要在故障期间反复重建池。

### 调度器通信异常

只出现在 `ProcessPurser` / `SyncProcessPurser` 路径（含 `connect()` / `connect_sync()` 快捷方式），涉及 `SchedulerUnavailable` / `SchedulerTimeout` / `SchedulerProtocolError`：

| 异常 | 常见原因 |
| --- | --- |
| `SchedulerUnavailable` | 调度进程未启动、已关闭、启动超时，或地址不对 |
| `SchedulerTimeout` | 调度进程过载、请求超时；检查池是否被大量同步操作阻塞 |
| `SchedulerProtocolError` | `PURSER_LOCAL_SCHEDULER` 地址格式错误、消息格式非法或响应 id 不匹配 |

确认 worker 与调度进程使用同一个地址；Windows 下地址是命名管道，跨用户/跨会话不可见。

## 租约

### 冲突、失联与到期

**`LeaseConflict`**

token 不匹配或乐观锁冲突。通常发生在：

- 用旧租约（已被撤销/过期/其他实例归还）再次归还；
- 同一资源被并发强制撤销；
- 默认协调路径中存储侧槽位与协调层 token 对不上；控制面中 SQL holding、fence 或 owner generation 不匹配。

先重新读取租约状态，再决定重试；不要盲目重复 `release()`。

**`LeaseLost`**

持有期间租约失效。默认协调路径中可能是协调层重置、TTL 到期或 reaper 判定失联；启用控制面后以 SQL holding/intent 为准，单独丢失 Redis 投影不等于 SQL 持有丢失。检查心跳是否仍在运行、进程是否长时间阻塞事件循环、默认协调路径的 Redis 是否被清空，以及控制面 SQL holding/fence 是否已失效。确认失效后重新获取资源。

**`LeaseExpired` / `LeaseLimitReached`**

- `LeaseExpired`：租约已过期，续约或重新获取。
- `LeaseLimitReached`：上报的 `used` 超过 `use_limit`（含 0 额度租约）或 `max_lease_duration` 用尽；归还有关租约后重新获取。心跳续约遇到它会把租约视为终态回收。

### 归还成功但槽位未释放

默认协调路径中，如果 token 已不在协调端，`release()` 是幂等成功的，且不会扣减存储槽位，以避免影响新持有者。启用控制面后，`release()` 以 SQL holding、fence 与 owner generation 为准，不能套用默认协调端的幂等规则推断结果。确认不是重复归还，并用 `pool.leases(rid=rid)` 查看当前占用。

## REST / 控制台

| 状态码 | 首先检查 |
| --- | --- |
| `401` | 是否带了 `Authorization: Bearer <key>`；密钥是否与启动时一致 |
| `403` | 只读密钥执行写操作；或非 admin 读取密文 |
| `404` | 池/资源/租约 id 是否正确；池是否在另一个实例上 |
| `409` | 状态/租约冲突；先读状态再重试，见上 |
| `422` | 请求字段非法或字段校验失败；`detail` 可能是数组 |
| `503` | 存储或协调后端不可用；检查后端连接，恢复后重试 |

业务错误体保留 `detail`，并携带稳定 `code` / `retryable`，例如
`{"detail": "storage offline", "code": "backend_unavailable", "retryable": true}`。
Python API 可直接读取 `error.code` / `is_retryable()`。

控制台空白或“未授权”：

- 同时在浏览器里清掉旧的访问密钥再重试；
- 配了密钥时 SSE `EventSource` 无法带 header，控制台会退回历史轮询，属正常现象；
- 反向代理是否剥掉了 `Authorization` 或 SSE 的 `text/event-stream`。

## 导入与验活

### 导入后不可分配或成批隔离

**导入成功但资源一直不可分配**：默认 `auto` 下大批量会转后台任务。查 `batch_id` 对应任务：

```python
print(pool.validate_job(job_id=report.batch_id))
```

若状态长期 `running`，检查出口网络、`validate_workers` 与探测超时。若显式用了 `none`，资源会停在 `NEW`。

**资源成批进入隔离**：通常是探测目标不可达，而不是资源全坏。`ProxyAdapter` 在所有探针同时不可达时会暂停判定，但目标持续失败仍会隔离。先手动验证一条：

```python
await pool.admin.validate_check(rid=rid, check="check_name")
```

确认出口网络、DNS、代理认证与目标站点。

### 解封后再次封禁

`unban_mode="auto_after_ttl"` 或 `mixed` 会在 TTL 后自动解封；如果上游仍未恢复，会立即再次失败。把 `unban_after` 调到与供应商恢复时间匹配，或改 `manual_only`。

## 存储与持久化

**SQLite `database is locked`**

多个进程同时写同一个 SQLite 文件。先确认是否只有一个受控写节点，并用 WAL、较短事务与合理 busy timeout 降低锁竞争。多实例必须共享**同一权威数据库**；每个实例使用独立 SQLite 文件、仅共享 Redis 会造成资源与槽位视图分裂，不是受支持部署。跨主机多实例优先 MySQL；同机多 worker 且不想引入 Redis 时使用 `ProcessPurser` / `SyncProcessPurser`（`spawn`）。

**重启后租约丢失或视图不一致**

- 默认运行时：`coordination="memory"` 的租约只存在于进程内，重启即丢；使用 Redis 时，`Pool.start()` 按协调端存活租约重设存储槽位。Redis 未开持久化、被清空或多实例未共享 `PURSER_COORDINATION=redis`，可能丢失在途租约并导致重复占用。
- 启用控制面后：SQL holding/intent 是权威，`Pool.start()` 从 SQL holdings 重建 Redis 投影并处理过期记录。Redis 重启或投影丢失不等于 SQL 持有丢失；若 SQL 整库丢失，则按灾难恢复流程使用整库与审计库备份，使用 SQLite 时还需 `.key` 侧车文件。

默认协调路径的运行期租约由协调端保存；控制面的 holding/intent 与槽位由 SQL 保存，Redis 只是投影。见[多实例部署](multi-instance.md)。

### 密钥错误或无法解密

- 所有实例是否使用同一个 `PURSER_SECRET_KEY`？
- SQLite 下的 `<db>.key` 是否被删除、替换或不可读？
- 轮换时旧密钥是否放进了 `previous_secret_keys`？

密钥文件存在但不可读/损坏会直接抛 `BadConfig`，不会静默生成新钥。

## 性能与阻塞

- 获取路径上的同步 I/O 会拖垮整个事件循环；CPU 密集任务放线程池。
- 大量同步管理操作会占满调度进程的 IPC 队列，表现为 worker 侧 `SchedulerTimeout`。
- 事件监听器超时会被暂停 10 秒；不要在监听器里做长任务。
- 验活并发过高会打满出口带宽，表现为大量超时与隔离。

更多容量规划见[性能与容量](performance.md)。

## 仍然无法定位

1. 打开 `/metrics` 与 `/metrics/snapshot`，看是否有持续增长的失败计数。
2. 导出事件历史与审计：
   ```bash
   curl -H "Authorization: Bearer $PURSER_READONLY_KEY" \
     "http://127.0.0.1:8000/pools/proxies/events/history?limit=200"
   curl -H "Authorization: Bearer $PURSER_READONLY_KEY" \
     "http://127.0.0.1:8000/audit?limit=200"
   curl -H "Authorization: Bearer $PURSER_READONLY_KEY" "http://127.0.0.1:8000/audit/verify"
   ```
3. 最小化复现：单池、单资源、`import_validate="none"` + 手动 `validate()`，排除并发与标签因素。
4. 附上版本、后端组合、异常类型与 `trace_id` 提问，见[常见问题](faq.md)。