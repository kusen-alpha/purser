# 自定义资源适配器

内核不认识“代理”或“账号”，只认识 `ResourceAdapter` 插件。自定义适配器负责三件事：生成、验活与请求边界校验；这三件事都有默认实现，只有需要定制时才覆盖对应钩子。

## 最小实现

适配器与资源类成对绑定：`kind` 只声明在资源类的 dataclass 字段默认值上，适配器通过 `resource_class` 指向它，`adapter.kind` 是由此派生的只读值。

```python
from dataclasses import dataclass

from purser import Purser, Resource, ResourceAdapter


@dataclass
class SmsResource(Resource):
    kind: str = "sms"


class SmsAdapter(ResourceAdapter[SmsResource]):
    resource_class = SmsResource

ps = Purser()
pool = await ps.create_pool(name="sms", kind=SmsAdapter)
```

适配器类同时充当类型锚点：`create_pool()` 传入类时返回 `ResourcePool[SmsResource]`，
`lease.resource`、`get()` / `require()` / `query()` 返回值上的自定义字段可直接补全；该 kind
尚未注册时会按传入的类实例化并注册，不必先调 `register_adapter()`。同步、线程与进程门面
遵循同一约定：`ThreadPurser` 的 `create_pool()` / `ensure_pool()` 返回
`ThreadPool[SmsResource]`，`SyncPurser` 返回 `SyncPool[SmsResource]`，`ProcessPurser` / `SyncProcessPurser`
传入类时向调度进程隐式注册该适配器，并返回 `RemotePool[SmsResource]` /
`SyncRemotePool[SmsResource]`。传 kind 字符串（`await ps.create_pool(name="sms", kind="sms")`）
仍可用于完全动态的场景，代价是池类型退化为 `ResourcePool[Any]`。

`generate` 与 `validate` 都有默认实现：前者按类型化字段把 spec 映射成 `Resource`（kind 取自资源类），后者返回 `HealthReport.ok(latency_ms=1.0)` 视为存活。需要真实验活或特殊构造时再覆盖：

```python
from purser import HealthReport, ResourceAdapter


class SmsAdapter(ResourceAdapter[SmsResource]):
    resource_class = SmsResource
    default_slots = 3

    async def generate(self, spec):
        return SmsResource(id=spec["id"], payload=spec)

    async def validate(self, resource):
        return HealthReport.ok(latency_ms=5.0)
```

## 默认 generate 的字段映射

默认 `generate` 只接受 dict 类型的 spec，按声明出的字段表把 spec 键逐一对应为类型化字段，未声明的键进入 `payload`，`id` / `tags` 自动提取，缺 `id` 时生成 uuid4 字符串（32 位 hex），并经过 `adopt` 执行必填校验、类型转换与默认值：

```python
class SmsAdapter(ResourceAdapter[SmsResource]):
    resource_class = SmsResource  # 声明了 kind / phone / retries 等字段

    async def validate(self, resource):
        return HealthReport.ok(latency_ms=5.0)
```

```python
async def load_sms(pool):
    await pool.upsert(
        records=[{"id": "sms-001", "phone": "+8613800138000", "retries": 2}]
    )
```

`phone`、`retries` 会落在类型化字段上；若 spec 里出现未声明字段（如 `note`），会进入 `resource.extra`。需要自定义 id（如 `proxy://host:port`）或非一对一映射时，覆盖 `generate`。

## 类属性

| 属性 | 默认 | 说明 |
| --- | --- | --- |
| `resource_class` | — | 必填，绑定的 `Resource` 子类；其 dataclass 字段 `kind` 声明资源类型 |
| `kind` | 派生 | 只读；等于 `resource_class` 声明的 kind，类级与实例级都可读，不能赋值 |
| `secret_fields` | `()` | 需要加密的 payload 字段；默认由声明字段里的 `PayloadField(secret=True)` 推导 |
| `default_slots` | `1` | 资源默认槽位数 |

适配器类体里写 `kind = ...`、省略 `resource_class`、或让 `resource_class` 指向非 `Resource` 子类，都会在类创建时抛 `BadConfig`。同一个资源类不能改绑到第二个 kind；同一注册表里一个 kind 也不能对应两个资源类（同类的不同实例可以覆盖）。

## 生命周期钩子

```python
class SmsAdapter(ResourceAdapter[SmsResource]):
    async def on_request_check(self, resource, req) -> CheckVerdict:
        """获取前的请求级校验；默认 PASS。"""
        return CheckVerdict.PASS

    async def on_acquire(self, resource, lease) -> None:
        """租约签发后回调。"""

    async def on_renew(self, resource, lease) -> None:
        """每次续约/心跳成功后回调。"""

    async def before_release(self, resource, lease) -> None:
        """归还前回调，此时仍持有租约。"""

    async def on_revoke(self, resource, lease, reason) -> None:
        """管理员强制撤销租约后回调。"""

    async def on_lease_lost(self, resource, lease) -> None:
        """内核放弃跟踪租约时回调（心跳被拒/协调凭据消失）。"""

    async def switch(self, resource) -> Resource | None:
        """切换/轮换预留点：返回 None 表示不切换；改旧对象返回则原地更新，返回新对象则替换。"""
        return None

    async def on_release(self, resource, outcome) -> None:
        """归还时回调。"""

    async def on_state_changed(self, resource, old, new, reason) -> None:
        """状态迁移后回调；old 是迁移前快照。"""

    async def on_error(self, context, error) -> None:
        """钩子异常保护，不破坏主流程。"""
```

钩子异常由 `on_error` 承接，不会破坏核心流程；不要在钩子里做长阻塞操作。

5 个租约级钩子默认都是空实现，按调度路径依次触发：`on_acquire`（签发）、`on_renew`（每次续约）、`before_release`（归还前，持约者还没放手）、`on_revoke`（`force_revoke`，强制撤销）、`on_lease_lost`（超时/心跳失败被回收）。它们只做观察与副作用，不改变内核的槽位与状态流转。

`switch` 是预留的切换/轮换扩展点（默认返回 `None`）。覆写时由你决定切换逻辑：直接改 `resource` 的数据并返回它，池会原地更新该行；或返回一个全新的 `Resource`，池会导入新行并把旧行归档。对应的池方法是 `pool.admin.switch(rid, reason=...)`，忙（有活跃租约）或终态（archived/draining/banned/lost）会拒绝切换。

## 命名校验项（validator 装饰器）

除了覆写 `validate()`，还可以把校验逻辑拆成多个命名检查项，用 `@validator` 声明。每个检查项是 `async def check(self, resource) -> HealthReport`，`name` 缺省取方法名，`both` 默认 `False`：

```python
from purser import HealthReport, ResourceAdapter, validator


class SmsAdapter(ResourceAdapter[SmsResource]):
    resource_class = SmsResource

    @validator(name="credential", both=True)   # 自动并入验活流程
    async def check_credential(self, resource) -> HealthReport:
        if resource.payload.get("api_key"):
            return HealthReport.ok(latency_ms=2.0)
        return HealthReport.fail(error="missing api_key")

    @validator(both=False)                     # 只注册，按名手动触发
    async def check_expiry(self, resource) -> HealthReport:
        ...
```

| 参数 | 默认 | 说明 |
| --- | --- | --- |
| `name` | 方法名 | 检查项名称，适配器内唯一；同类重名在类创建时抛 `BadConfig` |
| `both` | `False` | 是否自动并入生命周期验活 |

- `both=True`：执行 `admin.validate()` / `import_validate="on_import"` / 后台验活时，先按声明顺序逐个运行这些检查项，首个失败即短路；失败与 `validate()` 失败同流程，进入 `QUARANTINED`、连续失败升级 `BANNED`。组合发生在 `validate_with_checks()`，覆写 `validate()` 无需自己处理。
- `both=False`：只做注册（供 UI `GET /adapters` 展示），不自动执行；需要时用 `await pool.admin.validate_check(rid=rid, check="check_expiry")` 按名运行单条，只返回 `HealthReport`，不写健康统计、不改状态。
- 检查项沿 MRO 合并，子类同名覆盖父类；必须是 `async` 方法，否则在类创建时报 `TypeError`。

UI 侧一致性：`GET /adapters` 会在每个适配器下返回 `validators: [{"name", "both"}]`；`POST /pools/{pool}/resources/{rid}/validate` 带 `{"check": "name"}` 触发单条检查（只出报告，审计动作 `validate_check`），不带 `check` 时执行完整生命周期验活。

## 类型化字段

```python
from dataclasses import dataclass
from typing import Annotated
from purser import PayloadField, Resource


@dataclass
class SmsResource(Resource):
    kind: str = "sms"
    phone: Annotated[str | None, PayloadField(required=True, doc="E.164 手机号")] = None
    retries: Annotated[int | None, PayloadField(coerce=int)] = None
    api_key: Annotated[str | None, PayloadField(secret=True)] = None
```

字段规则直接挂在注解上，字段名只写一次；`Annotated` 里的 `PayloadField` 元数据会在类创建时被收进字段表，驱动内核的读写边界、加密与序列化。

| 参数 | 说明 |
| --- | --- |
| `coerce` | 规范化函数，必须纯且幂等 |
| `required` | 仅写入边界（`adopt`）强制；`None` / `""` 拒绝，`0` / `False` 合法 |
| `secret` | 推导 `secret_fields`，落库时加密 |
| `default` | 每次应用深拷贝，避免实例间共享 |
| `doc` | 控制台/文档展示 |

只有带 `PayloadField` 元数据的 `Annotated` 字段才算 schema 字段，普通注解不会进入 payload。声明结果在类创建时快照，沿 MRO 合并父类字段（近者覆盖远者），运行期修改无效。

## 读写边界

- `adopt()`（导入/写入）：重建 `resource_class`，执行 `normalize_payload(require=True)`。
- `hydrate()`（get/require/query 读取）：执行 `normalize_payload()`，不强制 `required`。
- 类型化属性是写入 API；直接整体赋值 `resource.payload = {...}` 会替换类型化视图，未包含的声明字段清空。
- `resource.extra` 返回未声明自定义键的深拷贝。
- `resource.update(port=8081)` 批量写入类型化字段并执行 `coerce`，未知字段直接抛 `TypeError`。
- `copy_with(payload=...)` 整体替换 payload；`dataclasses.replace(..., payload=...)` 同时携带类型化字段时会明确报错，而非静默忽略。
- 实现说明：`dataclasses.asdict` 仍会暴露 `_payload`；序列化请用 `to_dict()`。

## 注册与建池

装饰器注册（推荐）：适配器定义时登记为进程级默认，之后每个 `Purser()` 构造时自动实例化装载，实例互不共享：

```python
from dataclasses import dataclass

from purser import Resource, register_default_adapter


@dataclass
class RetrySmsResource(Resource):
    kind: str = "sms-retry"


@register_default_adapter                       # 无参适配器
class SmsAdapter(ResourceAdapter[SmsResource]):
    resource_class = SmsResource

@register_default_adapter(retries=3)            # 带构造配置：参数原样传给适配器构造函数
class RetrySmsAdapter(ResourceAdapter[RetrySmsResource]):
    resource_class = RetrySmsResource

    def __init__(self, *, retries: int = 1) -> None:
        self.retries = retries
```

```python
ps = Purser()                  # 自动装载默认目录：内置 proxy/account + @register_default_adapter 条目
pool = await ps.create_pool(name="sms", kind="sms", acquire_mode="lease", config={"max_slots": 2})
```

`kind` 在默认目录里重复（包括与内置 `proxy` / `account` 冲突）时，`@register_default_adapter` 装饰阶段就会报错；同一注册表内同 kind 指向不同资源类同样在注册时拒绝。测试/多实例隔离用 `Purser(default_adapters="builtin")`（只装内置）、`Purser(default_adapters="none")`（空注册表）或 `clear_default_adapters()`（清掉 `@register_default_adapter` 条目，保留内置）。

替换内置实现（如自定义探测目标）用实例级注册覆盖同 kind，需在创建同 kind 的池之前完成；若已存在使用该 kind 的池，`register_adapter` 会抛 `BadConfig` 并列出池名，先删除这些池：

```python
from purser import ProxyAdapter

ps = Purser()
await ps.register_adapter(adapter=ProxyAdapter(probe_targets=["http://example.com:80"]))
```

手动注册（精确控制，优先于默认目录）：

```python
await ps.register_adapter(adapter=SmsAdapter())
pool = await ps.create_pool(name="sms", kind="sms", acquire_mode="lease", config={"max_slots": 2})
```

服务模式下自定义适配器需要自行组装：

```python
from purser.ui.server import create_app

ps = Purser()
await ps.register_adapter(adapter=SmsAdapter())
app = create_app(ps)
```

`PURSER_POOLS_FILE` 只恢复池配置，不会注册适配器。需要按 `Purser` 注入运行时依赖（如 `ProxyAdapter(probe_guard=...)`）的适配器，用 `register_adapter` 手动注册，不要用 `@register_default_adapter`。

## 测试建议

- `validate()` 在测试中返回确定性结果，避免网络依赖。
- 用 `import_validate="on_import"` 覆盖成功/失败/异常三条路径。
- 断言状态迁移与钩子调用顺序。

相关页面：[资源 / ResourceAdapter](../reference/python-api/resources.md)、[AdapterSpec](../reference/adapter-spec.md)、[内置资源适配器](../reference/resource-adapters.md)、[导入与验活](import-and-validate.md)。
