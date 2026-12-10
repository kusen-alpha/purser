# Leases

租约端点：获取（含批量）、列表与详情、续约、归还。租约由任一实例签发，读写都走协调层。认证、错误信封与幂等键语义统一见 [REST API 基础约定](index.md#基础约定)。

## 端点

| 方法 | 路径 | 说明 |
| --- | --- | --- |
| `POST` | `/pools/{pool}/leases` | 获取租约；支持 `count` 批量、`bundle` 组合与 `Idempotency-Key` |
| `GET` | `/pools/{pool}/leases` | 活跃租约，`?consumer=&rid=` 过滤 |
| `GET` | `/pools/{pool}/leases/{token}` | 单个租约 |
| `POST` | `/pools/{pool}/leases/{token}/renew` | 手动续约；支持 `Idempotency-Key` |
| `DELETE` | `/pools/{pool}/leases/{token}` | 归还单个租约；支持 `Idempotency-Key` |
| `DELETE` | `/pools/{pool}/leases` | 归还某 consumer 的全部租约 |
| `POST` | `/pools/{pool}/bundles/{bundle_id}/release` | 归还组合；支持 `Idempotency-Key` |
| `POST` | `/pools/{pool}/bundles/gc` | 回收组合预留；支持 `Idempotency-Key` |

## 获取

```bash
curl -X POST http://127.0.0.1:8000/pools/proxies/leases \
  -H "Authorization: Bearer $PURSER_API_KEY" \
  -H "Content-Type: application/json" \
  -d '{
    "consumer": "crawler-a",
    "slots": 1,
    "priority": 0,
    "tags": ["http"],
    "timeout": 10
  }'
```

| 字段 | 默认 | 说明 |
| --- | --- | --- |
| `consumer` | `null` | 消费者标识，用于公平队列与去重 |
| `target` | `null` | 目标站点，用于请求级校验与报表 |
| `priority` | `0` | 越高越优先 |
| `slots` | `1` | 占用槽位数 |
| `tags` | `[]` | 资源需包含全部标签 |
| `timeout` | `null` | 等待秒数；不传则用池 `wait_timeout` |
| `rid` | `null` | 定向获取；被占用按 timeout 等待 |
| `required_tag` | `null` | 硬约束标签 |
| `affinity` | `null` | 按自定义键复用亲和历史 |
| `use_limit` | `null` | 本租约最多可成功使用的次数；`0` 表示用尽（获取成功但不可使用、不可续约），正整数为上限 |
| `allow_duplicate` | `false` | 同 consumer 可重复持有同一资源 |
| `ignore_cooldown` | `false` | 忽略冷却 |
| `count` | `0` | 大于 0 时走批量获取 |
| `mode` | `atomic` | 批量模式：`atomic` / `best_effort` |
| `n_min` | `null` | `best_effort` 的最低数量 |

`probe` 可传目标 URL，启用“取得前按目标实时验活”（同 `AcquireRequest.probe`）。`affinity` 与 Python API 的 `AcquireRequest.affinity` 一致，按自定义键复用亲和历史。

响应：

```json
{
  "leases": [
    {
      "token": "l_...",
      "rid": "r2",
      "consumer": "crawler-a",
      "slots": 1,
      "tracked": true,
      "started_at": 1731000000.0,
      "expires_at": 1731000060.0,
      "priority": 0,
      "use_limit": null,
      "used": 0,
      "target": null,
      "trace_id": "t_...",
      "outcome": "ok",
      "payload": {"host": "10.0.0.2", "port": 8080}
    }
  ],
  "count": 1
}
```

单个租约视图不含 `pool`；组合租约响应的每个成员会额外带 `pool` 区分来源池。`payload` 在非 admin 请求中会被掩码。

批量获取额外返回 `requested` / `mode` / `n_min`。`atomic` 任一项不足则整体回滚；`best_effort` 低于 `n_min` 抛 `PoolExhausted`。

## 列表与详情

```bash
curl -H "Authorization: Bearer $PURSER_READONLY_KEY" "http://127.0.0.1:8000/pools/proxies/leases?consumer=crawler-a"
curl -H "Authorization: Bearer $PURSER_READONLY_KEY" http://127.0.0.1:8000/pools/proxies/leases/<token>
```

租约可能由其他实例签发；列表与详情读取协调面，不限于本进程。

`stateless` 模式签发的 `StatelessLease`（租约视图带 `tracked: false`）不进入协调面：列表里没有它们，详情、续约与归还按签发实例本地记忆的 token 生效。续约只刷新 `expires_at`，归还只做用量与健康反馈，都不触碰槽位；实例重启或 token 超出本地记忆窗口后查询返回 `404`，无需归还也不会留下占用。

## 续约

```bash
curl -X POST http://127.0.0.1:8000/pools/proxies/leases/<token>/renew \
  -H "Authorization: Bearer $PURSER_API_KEY" \
  -H "Content-Type: application/json" \
  -d '{"used": 3}'
```

请求体可选：`used` 上报当前已用次数，服务端只按最大值更新租约计数，重复或回退的上报不会改小。成功返回新的 `expires_at` 与当前 `used`；上报的 `used` 超过 `use_limit`、租约为 0 额度或 `max_lease_duration` 用尽返回 `409`，token 已丢失返回 `404`。同一 `Idempotency-Key` 重放首次成功响应并附 `replayed: true`。常规场景由心跳自动按 TTL/3 续约，手动续约用于长任务显式保活。

## 归还

```bash
# 单个
curl -X DELETE http://127.0.0.1:8000/pools/proxies/leases/<token> \
  -H "Authorization: Bearer $PURSER_API_KEY" \
  -H "Content-Type: application/json" \
  -d '{"outcome": "ok", "used": 1, "latency_ms": 12.5}'

# 按 consumer 批量
curl -X DELETE -H "Authorization: Bearer $PURSER_API_KEY" "http://127.0.0.1:8000/pools/proxies/leases?consumer=crawler-a&outcome=ok"
```

`outcome` 取值见 `UsageOutcome`（如 `ok` / `captcha` / `timeout` / `preempted`）。`latency_ms` 为可选的非负耗时。token 不匹配抛 `LeaseConflict`；迟到 release（token 已不在协调端）不会触碰新持有者的槽位。同一 `Idempotency-Key` 可安全重放归还结果。

## 组合租约

组合获取在锚点池的 `POST /pools/{pool}/leases` 请求体中传 `bundle`，其中 `slots` 必须包含锚点池。独立归还使用 `POST /pools/{pool}/bundles/{bundle_id}/release`，请求体可带按池映射的 `outcomes` 与 `used`；`POST /pools/{pool}/bundles/gc` 回收残留预留。两者都支持 `Idempotency-Key`。

## 获取失败

| 情况 | 结果 |
| --- | --- |
| 池内没有资源 | `PoolEmpty` → `409` |
| 资源忙且等待超时 | `PoolExhausted` → `409` |
| 定向获取被占用超时 | `ResourceBusy` → `409` |
| 候选全部被请求级校验拒绝 | `NoSuitableResource` → `409` |
| 运行时已 `close()`（嵌入式场景，不支持重启） | `NotStarted` |
