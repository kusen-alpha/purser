# REST API

`purser serve` 启动的 FastAPI 应用同时服务 REST API、Web 控制台（`/`）与 OpenAPI 文档（`/docs`）。本组页面按资源组组织端点；端点级签名以 OpenAPI 为准。

## 基础约定

- 所有路径以 `/` 为根，服务默认 `http://127.0.0.1:8000`。
- 只有 `/healthz`、`/readyz` 始终公开。`/metrics`、`/metrics/snapshot`、`/docs`、OpenAPI 文档、控制台静态页与所有业务路由均受认证规则保护。
- `PURSER_API_KEY` 对应 **admin**，可读写并显式请求明文；`PURSER_READONLY_KEY` 对应 **readonly**，只能读，写操作返回 `403`。
- 配置任一密钥后，匿名访问关闭：缺失或无效 token 返回 `401`。本机携带无效或格式错误的 Bearer token 也返回 `401`，不会回退到匿名 admin。
- 两个密钥都未配置时，只有 TCP 连接对端为回环地址（`127.0.0.1` / `::1`）的请求可按匿名 **admin** 处理；非回环请求返回 `401`。服务不信任 `X-Forwarded-For`，代理地址头不能改变这个判断。
- 写操作从 `X-Operator` 头读取操作者（缺省 `api`），并写入审计；该头是自报身份，不是鉴权依据。

!!! warning "无密钥仅限本机匿名 admin"

    未配置 `PURSER_API_KEY` / `PURSER_READONLY_KEY` 时，匿名 admin 仅限 TCP 回环连接。任何能访问该端口的非回环客户端都会收到 `401`，不能读取明文密钥、下载备份或执行写操作。对外提供服务前应配置密钥并在网关层实施访问控制。

## 错误映射

| 状态码 | 含义 | 典型异常 |
| --- | --- | --- |
| `401` | 缺失或无效密钥 | — |
| `403` | 只读角色执行写操作 / 需要 admin 的操作（如 `/backup`） | — |
| `404` | 池、资源或租约不存在 | `PoolNotFound`、`ResourceNotFound` |
| `409` | 状态或租约冲突；是否重试看 `retryable` | `LeaseConflict`、`PoolExhausted`、`BadState`、`PoolExists` |
| `422` | 参数或配置非法 | `BadConfig`、`BadPayload`、字段校验失败 |
| `503` | 存储或协调后端不可用 | `BackendUnavailable` |

完整异常清单见 [错误处理](../errors.md)。

业务 `PurserError` 统一返回 `detail` / `code` / `retryable`，例如：

```json
{"detail": "storage offline", "code": "backend_unavailable", "retryable": true}
```

FastAPI 参数校验失败返回 `422`，其 `detail` 为字段错误数组，`code` 为 `validation_error`，`retryable` 为 `false`。鉴权失败同样返回 `detail` / `code` / `retryable`，其中 `401` 的 `code` 为 `unauthorized`，`403` 为 `forbidden`。

## 幂等

端点页标注支持 `Idempotency-Key` 的写操作会按对应端点与后端的规则重放首次成功结果；租约与恢复等端点会额外带 `"replayed": true`。

HTTP 结果缓存的默认 TTL 为 600 秒，只有成功结果会写入缓存，失败请求不占用键；获取租约等由后端处理的端点遵循后端自己的保留与重放规则。键的实际存储命名空间也由端点与后端决定：HTTP 路由可能按池、角色或 token 等组合，获取租约也可能由后端幂等实现处理。不要把同一键当作跨端点通用键，也不要把进行中请求的合流行为视为所有端点和后端的统一保证。

客户端应为每次逻辑操作生成全局唯一的 `Idempotency-Key`，仅在同一逻辑操作的重试中复用。单进程默认使用内存存储；多实例部署需让 `Purser` 共享 Redis 存储。

## 端点地图

除 `/healthz`、`/readyz` 外，下表所有路径均受保护；具体读写角色见上文与端点页。

| 资源组 | 页面 | 主要路径 |
| --- | --- | --- |
| 公开探针 | [Admin](admin.md) | `/healthz`、`/readyz` |
| 系统与管理 | [Admin](admin.md) | `/`、`/docs`、`/openapi.json`、`/service`、`/metrics`、`/metrics/snapshot`、`/audit`、`/audit/verify`、`/adapters`、`/config/schema`、`/backup`、`/restore` |
| 异步操作 | [Admin](admin.md) | `/operations/{intent_id}` |
| 池 | [Pools](pools.md) | `/pools`、`/pools/ensure`、`/pools/{pool}`、`/pools/{pool}/drain`、`/pools/{pool}/recall`、`/pools/{pool}/maintenance/{task}` |
| 资源 | [Resources](resources.md) | `/pools/{pool}/resources`、`/pools/{pool}/generate`、`/pools/{pool}/batches`、`/pools/{pool}/resources/{rid}`、`/pools/{pool}/resources/{rid}/{action}`、`revoke`、`move`、`switch`、`/pools/{pool}/apply-defaults` |
| 租约 | [Leases](leases.md) | `/pools/{pool}/leases`、`/pools/{pool}/leases/{token}`、`/pools/{pool}/leases/{token}/renew`、`/pools/{pool}/bundles/{bundle_id}/release`、`/pools/{pool}/bundles/gc` |
| 事件 | [Events](events.md) | `/events`、`/events/history`、`/pools/{pool}/events`、`/pools/{pool}/events/history` |
| 报表与验活 | [Reports](reports.md) | `/reports/usage`、`/pools/{pool}/validate-jobs`、`/pools/{pool}/validate-jobs/{id}` |
