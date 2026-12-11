# 服务快速开始

服务模式同时提供 REST API 与 Web 控制台。`purser serve` 依据环境变量与命令行参数直接构建实例。

## 1. 启动服务

```bash
pip install pypurser
pip install fastapi uvicorn   # 服务端依赖，按需自行安装
purser serve --host 0.0.0.0 --port 8000
```

打开 <http://127.0.0.1:8000> 进入控制台；OpenAPI 文档在 `/docs`。

可选鉴权：

```bash
export PURSER_API_KEY=admin-secret        # 请求头：Authorization: Bearer admin-secret
export PURSER_READONLY_KEY=reader-secret  # 同一请求头，只读角色
```

配置密钥后，读写都需带 `Authorization: Bearer <key>`；写操作要求 admin 角色。**两个密钥都不配置时，仅回环连接对端可以匿名 admin 访问**；非回环连接返回 `401`，无效 token 也不会回退匿名。生产部署请始终配置 admin key。

> 浏览器直接打开 `/` 或 `/docs` 不会携带自定义请求头：配置密钥后这两个地址同样会被 `401` 拦截，需要用浏览器插件注入 `Authorization`，或先在本机不配置密钥进入控制台。

## 2. 建池

```bash
curl -X POST http://127.0.0.1:8000/pools \
  -H "Authorization: Bearer $PURSER_API_KEY" \
  -H "Content-Type: application/json" \
  -d '{"name": "accounts", "kind": "account"}'
```

`kind` 使用已注册的类型，例如内置的 `proxy` / `account`。本页用 `account` 演示（默认不联网验活，离线可跑）；`proxy` 池导入后会对 `example.com` 真实探测，假地址会进入隔离。自定义适配器需要先通过 `await ps.register_adapter(...)` 注册（可用 `create_app(ps)` 自行组装应用）；`PURSER_POOLS_FILE` 只用于恢复已有池的配置，不会注册新适配器。

## 3. 导入资源

控制台的 **添加资源** 适合单条录入；批量导入走 REST：

```bash
curl -X POST http://127.0.0.1:8000/pools/accounts/resources \
  -H "Authorization: Bearer $PURSER_API_KEY" \
  -H "Content-Type: application/json" \
  -d '{"records": [{"username": "alice"}]}'
```

`import_validate` 默认 `auto`：`account` 默认人工标记为主，导入返回即可获取；大批量（>10 条）自动转后台任务，任务 id 就是导入报告里的 `batch_id`。`proxy` 等需要联网验活的适配器会同步探测，失败进入 `QUARANTINED`。也可显式传 `none` / `on_import` / `batch` 固定行为。

## 4. 获取与归还

控制台右栏的 **获取租约** 面板可以直接操作；业务代码用 REST：

```bash
curl -X POST http://127.0.0.1:8000/pools/accounts/leases \
  -H "Authorization: Bearer $PURSER_API_KEY" \
  -H "Content-Type: application/json" \
  -d '{"consumer": "demo", "timeout": 10}'

curl -X DELETE http://127.0.0.1:8000/pools/accounts/leases/<token> \
  -H "Authorization: Bearer $PURSER_API_KEY" \
  -H "Content-Type: application/json" \
  -d '{"outcome": "ok", "used": 1}'
```

## 5. Python HTTP 客户端

```bash
pip install httpx
```

```python
from purser import HttpPurser

async with HttpPurser("http://127.0.0.1:8000", api_key="admin-secret") as ps:
    pool = await ps.ensure_pool("accounts", "account")
    await pool.upsert([{"username": "alice"}])
    async with pool.lease(consumer="demo") as lease:
        print(lease.payload)
```

同步程序使用 `SyncHttpPurser`。HTTP 门面不会在客户端注册适配器，也不会启动或关闭远端池；完整差异见[门面族](../guides/facades.md#http-facades)。

## 6. 观察

控制台提供 KPI、状态分布、资源表、活跃租约、SSE 事件流与指标快照；REST 侧可直接查询报表与事件历史：

```bash
curl -H "Authorization: Bearer $PURSER_API_KEY" "http://127.0.0.1:8000/pools/proxies"
curl -H "Authorization: Bearer $PURSER_API_KEY" "http://127.0.0.1:8000/pools/proxies/events/history"
curl -H "Authorization: Bearer $PURSER_READONLY_KEY" \
  "http://127.0.0.1:8000/reports/usage?group_by=consumer"
curl -H "Authorization: Bearer $PURSER_API_KEY" http://127.0.0.1:8000/backup
```

## 持久化与多实例

```bash
# 单机：sqlite 存主数据 + memory 调度
export PURSER_STORAGE=sqlite
export PURSER_SQLITE_PATH=/var/lib/purser/purser.db
export PURSER_AUDIT_PATH=/var/lib/purser/audit.db

# 多实例：sqlite/mysql + redis 协调
export PURSER_COORDINATION=redis
export PURSER_REDIS_URL=redis://localhost:6379

purser serve
```

完整项见 [配置参考](../reference/configuration.md) 与 [多实例部署](../guides/multi-instance.md)。
