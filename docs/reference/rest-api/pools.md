# Pools

池端点：创建、查询、改配置、删池，以及召回与维护任务的触发入口。认证、错误信封与幂等键语义统一见 [REST API 基础约定](index.md#基础约定)。

## 端点

| 方法 | 路径 | 说明 |
| --- | --- | --- |
| `GET` | `/config/schema` | 池配置与资源调度字段 schema；控制台据此渲染表单 |
| `GET` | `/pools` | 所有池的统计概览 |
| `POST` | `/pools` | 创建池；支持 `Idempotency-Key` |
| `POST` | `/pools/ensure` | 幂等获取或创建池；支持 `Idempotency-Key` |
| `GET` | `/pools/{pool}` | 单池统计 |
| `PATCH` | `/pools/{pool}` | 热更新池配置 |
| `DELETE` | `/pools/{pool}` | 删除池；`?force=true` 强制 |
| `POST` | `/pools/{pool}/drain` | 批量退役资源 |
| `POST` | `/pools/{pool}/recall` | 按批次召回资源 |
| `POST` | `/pools/{pool}/maintenance/{task}` | 手动执行维护任务 |

## 创建池

```bash
curl -X POST http://127.0.0.1:8000/pools \
  -H "Authorization: Bearer $PURSER_API_KEY" \
  -H "Content-Type: application/json" \
  -d '{
    "name": "proxies",
    "kind": "proxy",
    "profile": "basic",
    "config": {"lease_ttl": 120, "max_slots": 2}
  }'
```

```json
{"pool": "proxies", "kind": "proxy", "profile": "basic"}
```

`kind` 必须是已注册适配器。池已存在返回 `409`。`profile` 可选，只是创建时的合并起点；显式 `config` 覆盖同名预设值，响应中未选预设时不返回 `profile` 字段。字段与预设定义见[配置参考](../configuration.md)，也可直接读取 `GET /config/schema`。

## 幂等获取或创建

`POST /pools/ensure` 接受与创建池相同的请求体。池不存在时创建并返回 `created: true`；已存在时要求 `kind` 与现有池一致（不同抛 `BadConfig` → `422`），返回当前池与 `created: false`，新的 `config` 与 `profile` 被忽略，与嵌入式 `ensure_pool()` 一致。

## 统计

`GET /pools/{pool}` 返回 `PoolStats`，常用字段：

```json
{
  "name": "proxies",
  "kind": "proxy",
  "profile": "basic",
  "total": 10,
  "counts": {"idle": 8, "active": 2},
  "open": 10,
  "active_leases": 2,
  "waiting": 0,
  "avg_health": 0.83
}
```

响应还包含完整 `config`；`profile` 只记录创建时选择的具名预设，实际生效值以 `config` 为准。`GET /pools` 返回 `{"pools": [PoolStats, ...]}`。

## 热更新配置

```bash
curl -X PATCH http://127.0.0.1:8000/pools/proxies \
  -H "Authorization: Bearer $PURSER_API_KEY" \
  -H "Content-Type: application/json" \
  -d '{"config": {"lease_ttl": 180, "weights": {"health": 1.0, "load": 0.5}}}'
```

字段语义为三态：**省略表示保持不变**，`null` 表示清空（仅限可空字段），显式值表示设置。例如清除 `max_slots` 并更新租约时间：

```bash
curl -X PATCH http://127.0.0.1:8000/pools/proxies \
  -H "Authorization: Bearer $PURSER_API_KEY" \
  -H "Content-Type: application/json" \
  -d '{"config": {"max_slots": null, "lease_ttl": 180}}'
```

即时重建分配器、校验门、心跳与调度参数。以下键不可在运行时修改，尝试修改返回 `422`：

- `kind`
- `storage`
- `coordination`
- `secret_fields`
- `event_queue_size`

把统计响应里的 `config` 原样回传时，未变化的不可变字段会被忽略；只有真正改值才报错。`profile` 只在创建时生效，PATCH 不接受预设切换。`PoolConfig` 不接受 `schema_version`。

## 删除池

```bash
curl -X DELETE -H "Authorization: Bearer $PURSER_API_KEY" http://127.0.0.1:8000/pools/proxies
curl -X DELETE -H "Authorization: Bearer $PURSER_API_KEY" "http://127.0.0.1:8000/pools/proxies?force=true"
```

非空池在未加 `force` 时会被拒绝。

## 批量退役 / 召回 / 维护

```bash
# 默认退役 IDLE / ACTIVE / FULL
curl -X POST http://127.0.0.1:8000/pools/proxies/drain \
  -H "Authorization: Bearer $PURSER_API_KEY" \
  -H "Content-Type: application/json" \
  -d '{"reason": "rotate subnet", "states": ["idle"]}'

# 按导入批次召回：requalify | retire | isolate
curl -X POST http://127.0.0.1:8000/pools/proxies/recall \
  -H "Authorization: Bearer $PURSER_API_KEY" \
  -H "Content-Type: application/json" \
  -d '{"batch_id": "b-20261108", "action": "requalify", "reason": "recheck"}'

# 维护任务：quota_reset | periodic_unban | lost_gc | validating_gc | quarantine_gc | archive_gc | expire_gc | reconcile
curl -X POST -H "Authorization: Bearer $PURSER_API_KEY" http://127.0.0.1:8000/pools/proxies/maintenance/quarantine_gc
```

`drain` 返回实际退役的资源列表与逐条错误；`recall` 返回批次处理结果；`maintenance` 返回任务统计。
