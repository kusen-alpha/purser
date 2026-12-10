# Admin

管理端点：健康探针（`/healthz`、`/readyz`、`/service`）、指标、审计校验与备份恢复。认证、错误信封与幂等键语义统一见 [REST API 基础约定](index.md#基础约定)。

## 端点

| 方法 | 路径 | 说明 |
| --- | --- | --- |
| `GET` | `/healthz` | 存活探针（无鉴权） |
| `GET` | `/readyz` | 就绪探针；成功 200，强制检查失败 503（无鉴权） |
| `GET` | `/service` | 版本、运行时长、后端、适配器与维护开关（需读权限） |
| `GET` | `/metrics` | Prometheus 文本指标（需读权限；无密钥时仅回环匿名） |
| `GET` | `/metrics/snapshot` | 计数器与直方图快照（需读权限；无密钥时仅回环匿名） |
| `GET` | `/audit` | 审计分页（需读权限） |
| `GET` | `/audit/verify` | 校验哈希链（需读权限） |
| `GET` | `/adapters` | 已注册适配器及字段（需读权限） |
| `GET` | `/config/schema` | 池配置与资源调度字段 schema（需读权限） |
| `GET` | `/backup` | 全量导出，含明文密钥（需 admin） |
| `POST` | `/restore` | 导入备份；支持 `Idempotency-Key`（需 admin） |

## 健康与指标

```bash
curl http://127.0.0.1:8000/healthz
# {"status":"ok"}

curl http://127.0.0.1:8000/readyz
# 200: {"status":"ready","pools":["proxies"],"checks":[...],"checked_at":...,"watermark":...}
# 503: {"status":"not_ready","pools":[...],"checks":[...],"checked_at":...,"watermark":...}

curl -H "Authorization: Bearer $PURSER_READONLY_KEY" \
  http://127.0.0.1:8000/metrics
curl -H "Authorization: Bearer $PURSER_READONLY_KEY" \
  http://127.0.0.1:8000/metrics/snapshot
```

`/healthz` 只检查事件循环；`/readyz` 检查 schema、数据库、Redis、binding、对账、配置版本、manifest 与心跳。数据库探针预算 500ms、Redis PING 300ms、总预算 1s、缓存 1s；时钟偏差超过 5s 或任一 error 都会返回 503。负载均衡必须使用 `/readyz`，不能仅凭 `/healthz` 路由流量。

## Operations

启用控制面后，`ban` 等异步管理操作先提交 durable intent，再返回 HTTP `202` 与 `intent_id`。例如 `ban`：

```bash
curl -X POST -H "Authorization: Bearer $PURSER_API_KEY" \
  -H "Content-Type: application/json" \
  -d '{"rid":"r1","reason":"dead upstream"}' \
  http://127.0.0.1:8000/pools/proxies/resources/r1/ban
# {"ok":true,"intent_id":"op_...","state":"banning"}
```

随后用只读权限查询持久进度：

```bash
curl -H "Authorization: Bearer $PURSER_READONLY_KEY" \
  http://127.0.0.1:8000/operations/op_...
```

响应是 `operation_intents` 视图，包含 operation、status、owner generation、attempts、request/result、error 与时间戳；不存在返回 `404`。终态成功不保证外部副作用被确认，适配器仍需按 at-least-once 去重。未启用控制面时，`ban` 返回同步响应；其余同步端点返回同步状态码和响应信封，不承诺所有响应统一同步或异步。详见 [ControlPlane](../control-plane.md#operations-api)。

## 审计

```bash
curl -H "Authorization: Bearer $PURSER_READONLY_KEY" \
  "http://127.0.0.1:8000/audit?tail=true&limit=50&pool=proxies&action=lease"
curl -H "Authorization: Bearer $PURSER_READONLY_KEY" \
  "http://127.0.0.1:8000/audit?before_seq=1200&limit=100"
curl -H "Authorization: Bearer $PURSER_READONLY_KEY" \
  http://127.0.0.1:8000/audit/verify
# {"ok": true, "entries": 4231}
```

| 参数 | 默认 | 说明 |
| --- | --- | --- |
| `after_seq` | `0` | 只返回更新的记录（向前翻页） |
| `before_seq` | — | 只返回更旧的记录（向后翻页） |
| `tail` | `false` | 取最新一页 |
| `limit` | `200` | `1..1000` |
| `pool` / `action` / `rid` / `operator` | — | 过滤条件 |

响应为 `{entries, cursor, has_older}`。审计是 append-only 哈希链；配置 `audit_path` 时落 SQLite，重启后继续校验。

## 适配器

```bash
curl -H "Authorization: Bearer $PURSER_READONLY_KEY" \
  http://127.0.0.1:8000/adapters
```

返回每个已注册 `kind` 的资源类、默认并发度与 `PayloadField` 字段（名称、类型、required、secret、default、doc），控制台据此渲染表单。

## 配置 schema

```bash
curl -H "Authorization: Bearer $PURSER_READONLY_KEY" \
  http://127.0.0.1:8000/config/schema
```

返回 `profiles`、`immutable`、`fields` 与 `resource_fields`：每个字段带类型、分组、标签、可选值、范围、是否可空、是否可热更新、默认值与说明。控制台的建池弹窗和资源调度字段直接由此渲染，没有独立的硬编码表单。字段语义见[配置参考](../configuration.md)。

## 备份

`GET /backup` 需要 admin；配置任一密钥后，只读密钥返回 `403`，缺失或无效 token 返回 `401`。导出所有池的配置、资源（**含明文密钥**）以及池级活动租约摘要：

```text
{
  "format": "purser-backup",
  "version": 2,
  "schema_version": 2,
  "created_at": 1731000000.0,
  "pools": [
    {
      "name": "proxy-a",
      "kind": "proxy",
      "config": {"...": "PoolConfig.to_dict()"},
      "resources": [{"...": "Resource.to_dict()，leases 已剔除"}],
      "leases": [{"token": "...", "rid": "r2", "consumer": "c1", "slots": 1,
                  "started_at": "...", "expires_at": "...", "priority": 0,
                  "use_limit": null, "used": 0, "target": null,
                  "trace_id": "...", "outcome": "ok", "...": "其余字段省略"}]
    }
  ]
}
```

## 恢复

```bash
curl -X POST "http://127.0.0.1:8000/restore?conflict=skip" \
  -H "Authorization: Bearer $PURSER_API_KEY" \
  -H "Content-Type: application/json" \
  --data @backup.json
```

| `conflict` | 行为 |
| --- | --- |
| `skip`（默认） | 已存在的资源原样保留，计入 `skipped` |
| `overwrite` | 按备份字段覆盖，计入 `updated`；备份未带 `created_at` 时保留原值 |

其他约定：

- **租约不迁移**：恢复后所有租约计 0，占用态（`new/validating/active/full/draining/lost`）归一为 `IDLE`（计入 `normalized`）；`banned/quarantined/suspended/quota_exhausted/archived` 原样保留。
- **池存储/协调取自当前部署**：备份中的 `storage`、`coordination` 会被剥离；池配置中的 `schema_version` 也会被剥离。顶层 `schema_version` 是备份格式版本，不属于池配置。
- 池不存在按备份 `kind` 创建（`created_pools`）；同名同 `kind` 复用（`reused_pools`）；同名不同 `kind` 报错并跳过。
- 响应报告：`{ok, format, conflict, created_pools, reused_pools, imported, updated, skipped, normalized, leases_ignored, errors[]}`；单条失败不中断整体。
- 备份 JSON 只包含池配置、资源与池级活动租约摘要；intent/holding/config head/outbox/facts 不属于该备份格式。启用或回滚控制面必须另做整库、SQLite 密钥与审计库备份，不能把 `/backup` 当作协议迁移工具。
- 每个池写一条 `restore` 审计；备份端写一条 `pool="*"` 的 `backup` 审计。
- 同一 `Idempotency-Key` 重复提交返回首次报告并附 `"replayed": true`。
- `format != "purser-backup"` 或 `version != 2` 返回 `422`；恢复只接受当前格式，旧格式备份不受支持。
