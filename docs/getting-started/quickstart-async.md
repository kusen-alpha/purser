# 嵌入式快速开始

嵌入式模式适合单进程应用：`Purser` 直接管理池、租约与后台维护任务，不启动 HTTP 服务。

## 1. 定义资源适配器

内置 `proxy` / `account` 需要真实网络或登录态才能验活。离线演示可以注册一个 `validate()` 恒为 OK 的适配器：

```python
from dataclasses import dataclass
from typing import Annotated

from purser import HealthReport, PayloadField, Purser, Resource, ResourceAdapter


@dataclass
class LocalResource(Resource):
    kind: str = "local"
    host: Annotated[str | None, PayloadField(default="127.0.0.1")] = None
    port: Annotated[int | None, PayloadField(coerce=int, default=80)] = None


class LocalAdapter(ResourceAdapter[LocalResource]):
    resource_class = LocalResource
    default_slots = 2

    async def validate(self, resource):
        return HealthReport.ok(latency_ms=1.0)
```

`host` / `port` 是自定义的类型化字段：默认 `generate` 按字段名从 spec 取值，缺省时用声明的默认值，未声明的键仍进入 `payload`。spec 未带 `id` 时自动生成 `uuid4().hex`（32 位、无连字符）。

## 2. 建池并导入资源

```python
ps = Purser(maintenance_enabled=False)
pool = await ps.create_pool(name="demo", kind=LocalAdapter)

await pool.upsert(
    records=[
        {"id": "r1", "tags": ["US"], "host": "10.0.0.1", "port": 9001},
        {"id": "r2", "tags": ["EU"], "host": "10.0.0.2"},
    ]
)
```

`host` / `port` 直接写入类型化字段；`r2` 省略 `port`，导入时按声明默认值填 80。

传入适配器类同时完成注册与类型绑定：`create_pool()` 返回 `ResourcePool[LocalResource]`，
`lease.resource.host` 能被 IDE/类型检查器直接识别，无需额外断言或转换。该 kind 尚未注册时，
池会按传入的类实例化并注册；需要完全动态的配置（kind 由运行时决定）时可传字符串
`await ps.create_pool(name="demo", kind="local")`，此时池类型退化为 `ResourcePool[Any]`。

导入默认 `import_validate="auto"`：这种小批量会在导入时同步验活，`upsert`
返回即可分配；大批量（>10 条）自动转后台任务。导入、查询等管理面操作始终可以
在启动之前执行，适合离线预装数据。

## 3. 获取资源

首次 `acquire` 会自动启动运行时，不需要显式调用 `ps.start()`：

=== "上下文管理器"

    ```python
    from purser import AcquireRequest

    async with pool.lease(req=AcquireRequest(consumer="crawler", tags=["US"])) as lease:
        print(lease.rid, lease.resource.host, lease.resource.port)

    await ps.close()
    ```

=== "手动获取/归还"

    ```python
    from purser import AcquireRequest

    lease = await pool.acquire(req=AcquireRequest(consumer="crawler", tags=["US"]))
    try:
        print(lease.rid, lease.resource.host, lease.resource.port)
    finally:
        await pool.release(lease, used=1)

    await ps.close()
    ```

默认 `acquire_mode="stateless"`：返回的 `StatelessLease`（`Lease` 子类，`tracked=False`）
不占槽位、不需要归还，`lease()` 退出时只把
`outcome` 与用量反馈给调度器；手动路径的 `release()` 同样可省略。需要容量上限、
互斥或消费者并发限制时，建池时显式传 `acquire_mode="lease"`，此时漏归还只能等
`lease_ttl`（默认 60 秒）后被回收。`lease.resource` 是类型化快照，可直接读
`host` / `port`；`lease.payload` 提供合并后的 dict 视图。
`outcome` 默认是 `OK`，块内抛异常也不会自动改分类；只有判定资源本身不可用时才在
`except` 中显式设置（如 `TIMEOUT` / `NETWORK_ERROR` / `BANNED`），完整分类示例见
[租约生命周期](../guides/lease-lifecycle.md)。

## 4. 查看状态与用量

```python
print(await pool.counts(by_name=True))
print(await pool.stats())

report = await ps.report_usage(group_by="consumer")
print(report["totals"])
```

## 完整示例

仓库中的 `examples/quickstart.py` 同时演示嵌入式、服务态与 Redis 协调；它依赖开发依赖中的
`httpx` / `uvicorn` / `fakeredis`，先在仓库根安装后运行：

```bash
pip install -r requirements-dev.txt
python examples/quickstart.py
```

## 常见边界

- `acquire()` / `lease()` / `acquire_many()` 首次调用会自动启动运行时（含 `Purser`）；
  `ps.start()` 是可选的提前启动。`close()` 之后再获取会抛 `NotStarted`，同进程不支持重启。
- 导入默认 `import_validate="auto"`：≤10 条同步验活，更多走后台任务，`acquire()` 会等待到请求超时；
  若显式用 `import_validate="none"`，资源停在 `NEW`；当池内全部资源均为 `NEW` / `VALIDATING` 时 `acquire()` 立即抛带修复提示的 `PoolExhausted`，部分为 `NEW` 时按超时等待。
- 租约默认 TTL 60 秒，心跳按 TTL/3 续约；建池时直接传 `lease_ttl=...`，或事后 `pool.reconfigure(lease_ttl=...)`。需要常见默认值时再加 `profile="validated"` 等可选预设，见[配置](../reference/configuration.md)。

继续阅读：[租约生命周期](../guides/lease-lifecycle.md)、[导入与验活](../guides/import-and-validate.md)。
