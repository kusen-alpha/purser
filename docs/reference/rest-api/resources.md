# Resources

资源端点：导入、读取、更新、删除与状态动作（封禁、暂停、配额、退役、迁移）。认证、错误信封与幂等键语义统一见 [REST API 基础约定](index.md#基础约定)。

## 端点

| 方法 | 路径 | 说明 |
| --- | --- | --- |
| `GET` | `/pools/{pool}/resources` | 列表、过滤、排序、分页 |
| `POST` | `/pools/{pool}/resources` | 导入资源；支持 `Idempotency-Key` |
| `POST` | `/pools/{pool}/generate` | 由服务端适配器生成资源；支持 `Idempotency-Key` |
| `GET` | `/pools/{pool}/resources/{rid}` | 单个资源；`?include_secrets=true` 需 admin |
| `PUT` | `/pools/{pool}/resources/{rid}` | 更新 payload / tags / 配额 / 调度参数 |
| `DELETE` | `/pools/{pool}/resources/{rid}` | 有租约则退役，否则归档 |
| `POST` | `/pools/{pool}/resources/{rid}/{action}` | 状态动作，见下表 |
| `POST` | `/pools/{pool}/resources/{rid}/revoke` | 强制撤销租约；`reason` 可选，默认 `api revoke` |
| `POST` | `/pools/{pool}/resources/{rid}/move` | 迁移到目标池 |
| `POST` | `/pools/{pool}/apply-defaults` | 回填缺失的池级资源默认值 |
| `POST` | `/pools/{pool}/resources/{rid}/switch` | 调用适配器切换资源端点 |
| `GET` | `/pools/{pool}/batches` | 导入批次列表 |

## 列表与排序

| 参数 | 取值 | 默认 | 说明 |
| --- | --- | --- | --- |
| `state` | 逗号分隔的状态名 | 全部 | 如 `idle,active` |
| `tag` | 逗号分隔的标签 | 全部 | 资源需包含全部标签 |
| `q` | 字符串 | — | 搜索 |
| `sort` | `id` / `health` / `recent` | `id` | 按 ID、EWMA 健康分、最近获取时间 |
| `order` | `asc` / `desc` | `id` 为 `asc`，其余 `desc` | 方向 |
| `limit` | `1..1000` | `100` | 页大小 |
| `offset` | `>=0` | `0` | 偏移 |

先在全量匹配集上排序再切页；同分同时间按 ID 升序稳定排序。从未使用的资源 `last_used_at` 视为 `0`。响应：

```json
{
  "resources": ["..."],
  "counts": {"idle": 8, "active": 2},
  "total": 10,
  "limit": 100,
  "offset": 0,
  "sort": "id",
  "order": "asc"
}
```

## 导入

```bash
curl -X POST http://127.0.0.1:8000/pools/proxies/resources \
  -H "Authorization: Bearer $PURSER_API_KEY" \
  -H "Content-Type: application/json" \
  -H "Idempotency-Key: import-20261108" \
  -d '{
    "records": [{"host": "1.2.3.4", "port": 8080}],
    "import_validate": "on_import",
    "dedup_key": "id",
    "fail_fast": false
  }'
```

- `import_validate`：`auto` / `none` / `on_import` / `batch`；省略时取池配置（默认 `auto`）。
- `none` 只入库，资源停在 `NEW`，不可分配。
- `on_import` 逐条同步验活，结果写入导入报告的 `validation`。
- `batch` 交给后台验活任务，任务 id 即报告中的 `batch_id`（导入立即返回，首次 `acquire` 会等待验活完成）。
- `auto`（默认）：≤10 条按 `on_import` 同步验活，导入返回即可用；更多记录自动转 `batch` 后台验活任务。
- `dedup_key` 默认 `"id"`；`fail_fast=true` 遇到首条错误即中断。
- `records` 中可带资源调度保留键：`max_slots`、`usage_quota`、`quota_limit`、`expires_at`、`next_available_at`、`mutex_group`、`schedule_window`、`priority`、`preference`、`source`。

## 生成资源

`POST /pools/{pool}/generate` 使用 `records`（也接受别名 `specs`），可选 `source`；操作者取自 `X-Operator` 头，不从 body 读取。每条记录交给服务端已注册的适配器 `generate()`，HTTP 不上传适配器代码。生成固定按 `import_validate="on_import"` 同步验活，不接受导入端点的 `import_validate`、`dedup_key` 或 `fail_fast` 参数；响应结构与导入一致。

## 更新

```bash
curl -X PUT http://127.0.0.1:8000/pools/proxies/resources/r1 \
  -H "Authorization: Bearer $PURSER_API_KEY" \
  -H "Content-Type: application/json" \
  -d '{
    "payload": {"isp": "CT"},
    "tags": ["http", "US"],
    "max_slots": 2,
    "usage_quota": 100,
    "expires_at": 1767225600,
    "mutex_group": "account-a",
    "schedule_window": ["08:00", "20:00"],
    "priority": 10,
    "preference": 0.5,
    "reason": "rotate credentials"
  }'
```

忙时（有活跃租约）修改 `max_slots` 等会返回 `409`。`payload` / `tags` 为整体替换语义。`schedule_window` 必须传 `["HH:MM", "HH:MM"]`，按所属池的 `PoolConfig.timezone` 解释；开始时间晚于结束时间表示跨夜窗口；传 `null` 清除。`priority`（仅 `priority` 分配器读取）与 `preference`（偏好加分）同样支持省略保持、传 `null` 清除；导入记录中也接受这两个字段。

## 删除

无活跃租约时直接归档（`ARCHIVED`）；存在占用槽位时转为 `DRAINING`，等租约归还后归档：

```json
{"ok": true, "rid": "r1", "state": "draining"}
```

## 状态动作

`POST /pools/{pool}/resources/{rid}/{action}`，`body` 可带 `reason`（部分动作）与 `amount`：

| action | 说明 | body |
| --- | --- | --- |
| `validate` | 立即验活 | — |
| `ban` / `unban` | 封禁 / 解封（解封先重验） | `reason` |
| `suspend` / `resume` | 计划内暂停 / 恢复 | `reason` |
| `top-up` | 补充配额 | `amount`（正整数）、`reason` |
| `drain` / `cancel-drain` | 退役 / 取消退役 | `reason` |
| `restore` | 从归档恢复并重验 | `reason` |
| `admin-state` | 人工改状态 | `target`、`reason` |
| `switch` | 调用适配器切换端点；无变化时 `resource` 为 `null` | `reason` |

多数动作返回 `{"ok": true, "rid": "...", "state": "..."}`；`validate` 另带 `validation`，`switch` 另带 `resource`（无变化时为 `null`），控制面下 `ban` 返回 `202` 与 `{"ok": true, "intent_id": "...", "state": "..."}`。

## 强制撤销租约

```bash
curl -X POST http://127.0.0.1:8000/pools/proxies/resources/r1/revoke \
  -H "Authorization: Bearer $PURSER_API_KEY" \
  -H "Content-Type: application/json" \
  -d '{"reason": "leaked credentials", "token": "optional-single-token"}'
```

每次调用只撤销**一条**租约：不传 `token` 时由服务端从该资源的活跃租约中任选一条，传入时撤销指定租约。返回 `{"ok": true, "revoked_token": "l_..."}`。被撤销租约的 `consumer` 在该资源上冷却 10 秒（匿名租约不冷却），同时写入审计并发布 `lease_revoked` 事件。需要全部撤销时按 token 逐条调用。

## 迁移资源

```bash
curl -X POST http://127.0.0.1:8000/pools/proxies/resources/r1/move \
  -H "Authorization: Bearer $PURSER_API_KEY" \
  -H "Content-Type: application/json" \
  -d '{"target_pool": "proxies-backup", "reason": "rebalance"}'
```

目标池必须存在、`target_pool != pool`、`kind` 与源池相同且尚未含同 `rid` 的资源（违者 `409`）；占用中的资源不可迁移。
