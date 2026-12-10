# Events

事件接口支持 SSE 实时订阅与按游标历史回放。默认运行时使用进程内池级环形缓冲；启用控制面后使用 SQL transactional outbox 和**全局数据库**游标。两类游标不能混用。认证、错误信封与幂等键语义统一见 [REST API 基础约定](index.md#基础约定)。

## SSE 实时流

```bash
curl -N "http://127.0.0.1:8000/pools/proxies/events?after_seq=0" \
  -H "Authorization: Bearer $PURSER_READONLY_KEY" \
  -H "Last-Event-ID: 0"
```

| 参数 | 默认 | 说明 |
| --- | --- | --- |
| `after_seq` | `0` | 初始游标；启用控制面后必须是全局 `seq` |
| `Last-Event-ID` | 无 | 启用控制面后的重连游标，优先于 `after_seq`；必须是非负整数，非法值返回 `422` |

- 默认运行时每 0.5 秒检查池级历史，消息为 `id: <seq>\ndata: {json}\n\n`，`seq` 重启归零；重连读取 `Last-Event-ID`。
- 启用控制面后，消息为 `id: <global seq>\ndata: {json}\n\n`；无事件时等待 Redis 唤醒，最长 0.5 秒后轮询 SQL。Pub/Sub 只是提示，不是权威消息源。
- SQL 持久事件包含 `seq`、`event_id`、`pool`、`type`、`rid`、`intent_id`、`aggregate_version`、`data`、`trace_id`、`created_at` 与兼容别名 `ts`。

## 历史回放

```bash
curl -H "Authorization: Bearer $PURSER_READONLY_KEY" \
  "http://127.0.0.1:8000/pools/proxies/events/history?after_seq=0&limit=200&type=lease_acquired,lease_released&rid=r1"
```

| 参数 | 默认 | 说明 |
| --- | --- | --- |
| `after_seq` | `0` | 只返回 `seq > after_seq`；负数返回 `422` |
| `type` | 全部 | 逗号分隔的事件类型 |
| `rid` | 全部 | 限定资源 |
| `limit` | `200` | `1..1000` |

启用控制面后的历史响应示例：

```json
{
  "events": [
    {
      "seq": 42,
      "event_id": "d4...",
      "pool": "proxies",
      "type": "lease_prepared",
      "rid": "r2",
      "intent_id": "op_...",
      "aggregate_version": 3,
      "data": {"token": "l_...", "consumer": "crawler-a", "slots": 1, "status": "prepared"},
      "trace_id": "trace-1",
      "created_at": 1731000000.0,
      "ts": 1731000000.0
    }
  ],
  "cursor": 42,
  "oldest_seq": 1,
  "latest_seq": 80,
  "pool_oldest_seq": 10,
  "pool_latest_seq": 42
}
```

`cursor` 是全局游标。短页没有更多匹配事件时，可以安全越过其他池稍后插入的全局序号；满页则停在最后返回的事件，等待下一页。判断断档必须使用全局 `oldest_seq`，不能使用单池最小 seq，否则会误判已由其他池消费的间隔。

## 全局事件

`GET /events` 与 `GET /events/history?cursor=<json>&limit=200` 跨池读取事件。游标按池记录当前事件来源与位置；进程内池级 `seq` 与 SQL 全局 `seq` 属于不同序号空间，不能混用：

```json
{"version":1,"pools":{"proxies":{"v":2,"seq":42},"accounts":{"v":1,"seq":7}}}
```

每池 `v` 字段表示当前事件来源：`v=1` 为进程内事件，`v=2` 为 SQL 持久事件。历史响应包含 `events` 与上述形式的 `cursor`；SSE 的 `id:` 是同一 JSON 游标，重连时通过 `Last-Event-ID` 或 `cursor` 查询参数继续。除版本化信封外，也接受不含外层 `version` 的 `{"pools": {...}}` 查询游标，但响应与客户端续传统一使用版本化信封。来源变化、版本变化或游标早于保留窗口返回 `410 event_cursor_gap`，此时必须从快照重建。

## Cursor 断档与 410

启用控制面后，历史请求的游标早于全局保留窗口时返回：

```http
HTTP/1.1 410 Gone
```

```json
{
  "detail": {
    "detail": "event cursor gap",
    "code": "event_cursor_gap",
    "retryable": false,
    "after_seq": 2,
    "oldest_seq": 50,
    "latest_seq": 80,
    "resume_from": 49
  }
}
```

SSE 在建立连接前发现同样情况时返回 HTTP `410`；流开始后发现断档则发送 `event: cursor_gap` 并结束。客户端应从 `oldest_seq` 重建资源/业务快照，不能假装游标连续。删除事件后旧 cursor 必然进入该契约，因此清理 outbox 前要通知消费者。

## 鉴权与事件类型

SSE 与历史都需要读权限。浏览器 `EventSource` 不能设置 Authorization 头时，使用受信只读密钥代理；未配置任何密钥时，仅 TCP 回环连接可匿名直连，非回环连接返回 `401`。服务不通过查询参数传递密钥。

租约事件包括 `lease_prepared`、`lease_acquired`、`lease_released`、`lease_lost`、`lease_expired`、`lease_revoked`、`lease_reconciled`、`lease_preempted`；完整目录与 SQL durable job 验活事件见[事件目录](../events.md)。

相关页面：[ControlPlane](../control-plane.md)、[事件目录](../events.md)、[Reports](reports.md)、[Admin](admin.md)。
