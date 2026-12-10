# 错误处理

所有异常继承 `PurserError`，均可从 `purser` 顶层导入（控制面与 `Scheduler*` 异常也一样，后者的定义在 `purser.local`）：

```python
from purser import NotStarted, PoolExhausted, PurserError

try:
    lease = await pool.acquire()
except PoolExhausted:
    ...
except PurserError as exc:
    logger.warning("purser failed: %s", exc)
```

## 异常清单

| 异常 | 含义 | 常见恢复动作 |
| --- | --- | --- |
| `PurserError` | 所有错误的基类 | 最终捕获 |
| `BadConfig` | 池或库配置非法 | 修正 `PoolConfig` / 构造参数 |
| `IsolationConflict` | pickle / 跨进程传递，或同进程多个实例共享后端或适配器 | 每个进程单独创建实例；同线程共享一个实例是推荐用法 |
| `NotStarted` | 运行时已 `close()`，不支持重启（首次获取会自动启动，无需手动 `start()`） | 重新创建实例，或把运行时操作移到 `close()` 之前 |
| `PoolNotFound` | 池不存在 | 检查池名或先建池 |
| `PoolExists` | 同名池已存在 | 复用已有池 |
| `ResourceNotFound` | 资源不存在 | 检查 `rid` |
| `PoolEmpty` | 池内没有任何资源 | 先导入资源 |
| `PoolExhausted` | 等待超时仍未满足请求；池内资源全部为 `NEW` 时立即抛出 | 扩容、缩短占用、提高超时，或先用 `pool.admin.validate()` 验活 |
| `NoSuitableResource` | 候选存在但全部被请求级校验拒绝 | 调整 `target` / 探测配置 |
| `ResourceBusy` | 定向获取等待超时 | 重试或换资源 |
| `BundleAcquireFailed` | 跨池组合获取未完成，已获取的成员已回滚释放 | 补充资源、调整约束或改用 `best_effort` |
| `BundleQuotaExceeded` | 组合准入被公平性限制拒绝，尚未占用任何成员 | 等待配额窗口或调高 `bundle_fairness` 限制 |
| `LeaseConflict` | token 不匹配或乐观锁冲突 | 用最新租约状态重试 |
| `LeaseExpired` | 租约已过期 | 续约或重新获取 |
| `LeaseRevoked` | 租约被管理员强制撤销 | 停止使用该资源 |
| `LeaseLost` | 租约在持有期间消失（过期/后端重置） | 重新获取，检查心跳 |
| `LeaseLimitReached` | 上报的 `used` 超过 `use_limit`（含 0 额度租约）或 `max_lease_duration` 用尽 | 归还并重新获取 |
| `BadState` | 资源状态不允许该操作 | 查询当前状态后重试 |
| `InvalidTransition` | 状态机拒绝 `(state, event)` | 同上；检查操作顺序 |
| `QuotaExceeded` | 获取时目标资源配额用尽，或池内可分配资源全部为 `QUOTA_EXHAUSTED`；也用于用量/周期/目标配额拒绝操作 | `top_up` 或等待周期重置 |
| `BadPayload` | payload 校验或序列化失败 | 修正字段；检查 `coerce` |
| `VersionConflict` | 存储版本 CAS 冲突 | 重新读取后重试 |
| `BackendUnavailable` | 存储/协调后端不可用（fail-closed） | 检查 Redis/MySQL 连接，恢复后重试 |
| `ControlPlaneUnsupported` | 当前后端组合不支持持久控制面操作 | 使用 `sqlite/mysql + redis` 并显式启用控制面 |
| `ProtocolVersionMismatch` | 池 binding 或适配器控制协议不兼容 | 部署兼容节点，核对协议与 manifest |
| `SchemaMismatch` | 持久 schema 过旧或与内核不一致 | 完成迁移或修复 schema 后重试 |
| `IntentConflict` | 同幂等键复用了不同规范化请求 hash | 使用新幂等键，或重放原始请求 |
| `IntentNotFound` | 指定 durable intent 不存在 | 核对 intent id；REST 查询返回 404 |
| `FenceConflict` | 旧 owner generation/resource fence 尝试写当前状态 | 回读权威状态，使用当前 token/fence |
| `ReadinessFailed` | 一项或多项强制 readiness 检查失败 | 修复检查项；`GET /readyz` 返回 503 |
| `SchedulerUnavailable` | 调度进程（`ProcessPurser` / `SyncProcessPurser`）不可连接、已关闭或启动超时 | 检查调度进程是否存活与地址 |
| `SchedulerTimeout` | 本地调度 IPC 在期限内未响应 | 检查调度进程负载与请求超时 |
| `SchedulerProtocolError` | IPC 地址/消息格式非法或响应 id 不匹配 | 检查 `PURSER_LOCAL_SCHEDULER` 与消息格式 |

`Scheduler*` 异常定义在 `purser.local`，同样继承 `PurserError`，也可从 `purser` 顶层导入。

## REST 映射

服务端把 `PurserError` 映射为客户端错误而不是 500：

| 状态码 | 条件 |
| --- | --- |
| `404` | `ResourceNotFound`、`PoolNotFound` |
| `422` | `BadConfig`（含 `IsolationConflict`）、`BadPayload`，以及字段校验失败 |
| `409` | 其余状态/租约/intent/fence/协议冲突（含 `PoolExhausted`、`LeaseConflict`、`BadState`、`NotStarted`） |
| `503` | `BackendUnavailable`，以及 `/readyz` 强制检查失败（探针响应） |
| `401` / `403` | 鉴权失败或角色权限不足 |

业务错误响应保留 `detail`，并携带稳定 `code` / `retryable`，例如
`{"detail": "storage offline", "code": "backend_unavailable", "retryable": true}`；
字段校验失败的 `detail` 是数组。完整约定见 [REST API](rest-api/index.md)。

重试建议：

- `409` 先重新读取资源/租约状态，再决定重试；不要盲重试获取请求。
- `422` 是请求本身有问题，重试无意义。
- `BackendUnavailable` 属于基础设施故障；恢复连接后由 `start()` 对账收敛。
