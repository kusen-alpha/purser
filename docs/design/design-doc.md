# Purser 设计文档 —— 通用采集资源调度库

> 范围：当前设计契约、能力边界与运行不变量。

> 当前契约：事件采用池级总线 + 全局镜像；`PoolConfig` 不含 `schema_version` 且拒绝未知字段；续约异常使用 `LeaseRevoked` / `LeaseExpired` / `LeaseLimitReached` / `LeaseLost`；`Purser.close()` 只关闭自建 Redis 幂等客户端。跨实例运行时钟通过 NTP 同步；组合租约支持两阶段 reservation、GC、保活、公平准入与 marker 代际所有权；启用控制面时禁止 `fail_open`。
> 定位：面向采集场景的**通用资源调度库**，统一管理代理、账号、自定义采集资源在全生命周期内的生成、验活、获取、回收、封禁与解封。

---

## 0. 命名与一句话定位

`purSer`（purser，事务长 / 财务官，兼取 purse 钱包之意）：

> **把每种可复用资源当作“钱包里的钱”，按状态、健康度、配额与公平性规则安全地借出（lease）、验真（validate）、冻结（ban）与归还（release）。**

设计三原则：
- **通用内核 + 适配器插件**：内核只关心状态机、调度、租约与后端一致性；代理/账号等差异全部收敛到 `ResourceAdapter` 插件。
- **异步优先**：全链路 `asyncio`，与采集任务天然配套，单事件循环内零锁竞争。
- **后端可插拔**：默认内存后端无需额外配置即可使用，Redis 后端提供多实例共享与跨进程原子性，业务代码无感切换。

---

## 1. 背景与目标

### 1.1 要解决的问题

采集系统普遍面临“资源运维”散落各处的痛点：

1. 代理要测速、验活、按地区/协议筛选、防封、轮换；
2. 账号要登录态保鲜、并发会话限额、风控封禁、自动解封；
3. 每套采集程序都在重复造轮子：手写状态字典、手写超时清理、手写互斥。

`purSer` 的目标是提供一套**与具体资源无关的调度内核**：

- 统一的资源生命周期：`生成 → 验活 → 获取 → 使用 → 回收`，外加 `封禁/解封/隔离/失联/退役`。
- 统一的并发语义：独占（一个连接只能用一次）、并发（一个账号可开 N 会话）、按容量计数。
- 统一的运维入口：内存或 Redis 双后端 + Web UI / REST API。
- 顶尖的分配算法：健康加权、LRU 轮替、配额公平、防惊群、租约心跳与看门狗回收。

### 1.2 非目标（边界）

- 不做采集逻辑本身（不实现爬虫、验证码识别、指纹伪装）；
- 不做分布式任务编排（不抢 Spark/Airflow 的活，只做资源层）；
- 不做账号风控策略推断（只按你给的校验结果和规则执行状态迁移）。

---

## 2. 可行性分析

### 2.1 需求拆解

| 需求 | 可落地性 | 说明 |
| --- | --- | --- |
| 资源适配器可扩展（代理/账号/自定义） | 高 | Python ABC + 注册表即可，插件式声明式模型 |
| 生命周期与多状态 | 高 | 经典有限状态机，状态转移表驱动，天然可测 |
| 独占/并发/封禁/解封 | 高 | 租约 + 容量计数 + 隔离退避，算法成熟 |
| 存储与协调双平面 | 高 | 存储 memory/sqlite/mysql；协调 memory/redis，Lua 维护租约投影 |
| Web UI | 高 | FastAPI + 单页静态页，无构建链 |
| Python 实现、代码优雅 | 高 | asyncio + dataclass + Protocol + 事件驱动 |

### 2.2 关键技术难点与对策

| 难点 | 风险 | 对策 |
| --- | --- | --- |
| 验活成本高（代理/账号探测耗时） | 获取延迟、后台扫描风暴 | 自适应验活调度 + 按需验活 + EWMA 健康分 |
| 分布式状态漂移 | 两个实例同时获得同一资源 | 存储层版本号 CAS + 协调层 Lua 租约投影 |
| 租约泄漏（进程崩溃、忘记归还） | 资源永久丢失 | 租约 TTL + 心跳续约 + 看门狗 reaper |
| 封禁误伤 | 账号被风控永久废掉 | 先隔离后封禁 + 处罚梯度 + 试用期保护 |
| 资源饥饿/抢同质资源 | 单点热点、抖动 | 分批候选 + 加权随机 + 公平等待队列 |
| 过度泛化 | 内核变成四不像 | 内核只做状态机/调度/租约，差异全在插件 |

### 2.3 结论

**可行，且风险可控。** 当前实现由异步内核、可插拔存储与协调、资源适配器、同步/远程/HTTP 门面以及服务端组成：

- 内核提供资源状态机、租约、心跳、分配、公平队列与受控钩子；
- 适配器提供代理、账号和自定义资源的生成、验活与字段映射；
- Memory、SQLite、MySQL 存储与 Memory、Redis 协调按独立平面组合；
- REST 服务、Web 控制台、本地 IPC 调度与 HTTP 客户端复用同一套核心语义。

---

## 3. 领域模型

### 3.1 核心概念

| 概念 | 说明 |
| --- | --- |
| `Resource` | 一条资源：代理、账号或自定义对象，携带状态与元数据 |
| `ResourceAdapter` | 资源适配器插件：定义如何生成、验活、默认槽位与字段映射 |
| `Pool` | 一个类型 + 一组选参（tags/region 等）对应的资源集合 |
| `Lease` | 一次租约：获取到了才能用，带 token、TTL、槽位数 |
| 槽位 | 资源级容量 `Slots`（`max_slots` / `used_slots`），池级 `max_slots` 为默认上限 |
| `HealthReport` | 一次验活结果：存活、延迟、错误码、建议动作 |
| Storage / Coordination | 两个独立平面：存储面（memory / sqlite / mysql）与协调面（memory / redis） |
| `Allocator` | 分配策略：从候选里选出本次应分配的资源 |
| `EventBus` | 状态变更通知：驱动 UI 刷新、指标、告警 |

### 3.2 资源域模型

```python
@dataclass(slots=True)
class Resource:
    id: str                       # 业务可读 ID（如 proxy://1.2.3.4:8080）
    kind: str                     # resource adapter 名："proxy" / "account" / 自定义
    payload: dict                 # 具体内容（host/port、账号密码/cookie 等）
    state: ResourceState
    version: int                  # 存储面乐观 CAS 版本号

    tags: frozenset[str]          # region / protocol / ISP 等选择标签
    slots: Slots                  # max_slots / used_slots
    health: HealthStats           # EWMA 健康分、延迟、失败计数
    site_failures: dict[str, SiteFailure]  # 按站点失败索引（请求级校验用，LRU 上限）
    quota: Quota | None           # 配额用量与重置计划（QUOTA_EXHAUSTED 用）
    usage_quota: int | None       # 按次配额上限（S19），配合 metering 累计
    expires_at: float | None      # 绝对过期时间（S18），到期自动停用
    used_count: int = 0           # 按次计量累计（S19/X4），达 usage_quota 触发配额耗尽
    next_available_at: float | None  # 冷却/到期后可再分配时间（S20）
    mutex_group: str | None       # 互斥组（E2）：同消费者持有组内一条时其余互斥
    schedule_window: tuple[str, str] | None  # 可用时段（S21）："09:00"-"21:00"
    meta: ResourceMeta            # source、batch_id（B1）、created_at、updated_at、banned_reason...
```

> **类型化 payload 字段**：子类用 `Annotated[type, PayloadField(...)]` 在字段注解上声明 schema（`coerce` / `required` / `secret` / `default` / `doc`），类创建时推导出 `typed_payload_fields`，驱动读写边界的规范化、落库加密、序列化回折与默认 `generate` 映射；未声明的键以 `extra` 原样往返。示例：`phone: Annotated[str | None, PayloadField(required=True)] = None`。

> 池级配置（`PoolConfig`）：`storage` / `coordination` / `scheduler` / `unban_mode` /
> `max_slots` / `preemptible` / `preempt_threshold` / `expires_in` / `usage_quota` /
> `cooldown_after_release` / `fail_open` / `import_validate` /
> `timezone`（默认 `Asia/Shanghai`，T1）等均可按池覆盖；探测目标属于资源适配器配置，
> 不在 `PoolConfig` 上设置；`PoolConfig` 不包含 `schema_version`，未知字段会被拒绝；
> 备份文档保留独立的顶层 `schema_version`；配置来源为环境变量、CLI、pools JSON
> 与数据库配置 head。

### 3.3 状态机

```mermaid
stateDiagram-v2
    [*] --> NEW : generate / import
    NEW --> VALIDATING : 首次验活
    VALIDATING --> IDLE : 通过
    VALIDATING --> QUARANTINED : 失败(可重试)
    VALIDATING --> BANNED : 首次即失败且阈值=1

    IDLE --> ACTIVE : acquire(并发·未占满)
    IDLE --> FULL : acquire(独占/占满)
    ACTIVE --> ACTIVE : acquire(仍剩槽)
    ACTIVE --> FULL : acquire(本次占满)
    IDLE --> VALIDATING : 按需验活/保鲜
    IDLE --> SUSPENDED : suspend(计划内暂停)
    IDLE --> QUOTA_EXHAUSTED : 配额耗尽
    IDLE --> DRAINING : 退役

    ACTIVE --> IDLE : release(还清)
    FULL --> ACTIVE : release(仍有租约)
    FULL --> IDLE : force_revoke / 租约超时回收(全部归还)
    ACTIVE --> LOST : 使用中失联
    FULL --> LOST : 使用中失联
    ACTIVE --> BANNED : 使用中被风控
    FULL --> BANNED : 使用中被风控

    SUSPENDED --> IDLE : resume(直接放行)
    SUSPENDED --> VALIDATING : resume(先重验)
    QUOTA_EXHAUSTED --> IDLE : top_up / 周期重置

    QUARANTINED --> IDLE : 冷静期到期自动放行
    QUARANTINED --> BANNED : 连续失败达上限
    QUARANTINED --> VALIDATING : 到期后重验(可选)

    BANNED --> VALIDATING : unban(人工/策略)
    LOST --> IDLE : probe_ok（保留事件，无自动触发）
    LOST --> ARCHIVED : 超时判废 / 人工丢弃
    DRAINING --> ARCHIVED : 租约归还/回收
    ARCHIVED --> VALIDATING : restore(恢复重验)
```

状态语义：

| 状态 | 可否分配 | 说明 |
| --- | --- | --- |
| `NEW` | 否 | 刚生成/导入，未验活 |
| `VALIDATING` | 否 | 验活进行中 |
| `IDLE` | 是 | 无租约、可用（独占资源的空闲态） |
| `ACTIVE` | 是（剩槽） | 部分占用但仍有可用槽（仅并发资源） |
| `FULL` | 否 | 占用满（独占资源的占用态） |
| `QUARANTINED` | 否 | 隔离冷静期，到期自动恢复，是防误封的核心 |
| `SUSPENDED` | 否 | 计划内暂停/维护，人工恢复，区别于处罚性 BANNED |
| `QUOTA_EXHAUSTED` | 否 | 配额耗尽，top_up 或周期重置恢复 |
| `BANNED` | 否 | 封禁，需显式 `unban` 或策略解封 |
| `LOST` | 否 | 失联，等待恢复或人工确认 |
| `DRAINING` | 否 | 退役中，等租约归还后归档 |
| `ARCHIVED` | 否 | 归档终态（软删除），保留审计、可 restore |

状态转移表（内核唯一的 truth source，UI 与测试都从此表生成）：

| 当前状态 | 事件 | 目标状态 | 守卫条件 |
| --- | --- | --- | --- |
| NEW | `validate_ok` | IDLE | 首次验活通过 |
| NEW | `validate_fail` | QUARANTINED / BANNED | 按失败策略 |
| VALIDATING | `validate_ok` | IDLE | - |
| VALIDATING | `validate_fail` | QUARANTINED | `fail_count < max` |
| VALIDATING | `validate_fail` | BANNED | `fail_count >= max` |
| IDLE | `acquire` | ACTIVE / FULL | `used+slots < max` → ACTIVE；`== max` → FULL |
| ACTIVE | `acquire` | ACTIVE / FULL | 并发资源可叠加租约 |
| IDLE / ACTIVE | `validate_ok` | 原状态 | 保鲜刷新健康分 |
| IDLE / ACTIVE | `validate_fail` | QUARANTINED | - |
| IDLE | `suspend` | SUSPENDED | 计划内暂停 |
| IDLE | `quota_exhausted` | QUOTA_EXHAUSTED | 配额用尽 |
| ACTIVE / FULL | `release` | IDLE / ACTIVE | token 匹配，按剩余槽回退 |
| ACTIVE / FULL | `lease_expired` | IDLE / ACTIVE | 看门狗 reaper |
| ACTIVE / FULL | `force_revoke` | IDLE / ACTIVE | 管理员强制撤销（带原因+审计） |
| ACTIVE / FULL | `lost` | LOST | - |
| ACTIVE / FULL | `banned` | BANNED | - |
| QUARANTINED | `quarantine_expired` | IDLE | 冷静期到 |
| QUARANTINED | `validate_fail` | BANNED | 累计失败达上限 |
| SUSPENDED | `resume` | IDLE / VALIDATING | 可选先重验 |
| QUOTA_EXHAUSTED | `top_up` / `quota_reset` | IDLE / VALIDATING | 手动或周期重置 |
| BANNED | `unban` | VALIDATING | 解封后先验活再放行 |
| LOST | `probe_ok` | IDLE | - |
| LOST | `discard` / `lost_gc` | ARCHIVED | 超时判废 |
| IDLE / ACTIVE | `drain` | DRAINING | 停止新分配（存量租约走 release/revoke） |
| DRAINING | `release` / `reaped` | ARCHIVED | 归档终态 |
| ARCHIVED | `restore` | VALIDATING | 恢复后重验 |
| 任意异常滞留 | `set_state` | IDLE / SUSPENDED | 仅人工，需 `reason` + `operator` + 审计 |

### 3.4 生命周期总览

```text
生成/导入(NEW)
   │ 首次验活
   ▼
  VALIDATING ──失败──> QUARANTINED ──超阈值──> BANNED
   │ 通过                                    │ unban(先重验)
   ▼                                         ▼
  IDLE ──acquire──> ACTIVE/FULL ──release/revoke──> IDLE
   │                                       │
   │ 保鲜验活失败                            │ 使用中失联 ──> LOST
   ▼                                       ▼
  QUARANTINED <──── 验活失败            LOST ──> IDLE / ARCHIVED

  IDLE ──suspend──> SUSPENDED ──resume──> IDLE / VALIDATING
  IDLE ──配额耗尽──> QUOTA_EXHAUSTED ──top_up/重置──> IDLE
  IDLE/ACTIVE ──drain──> DRAINING ──租约归还──> ARCHIVED ──restore──> VALIDATING
```

---

## 4. 总体架构

### 4.1 分层架构

```mermaid
flowchart TB
    subgraph Client["调用方（采集任务 / UI / API）"]
        C1["purser 客户端库"]
        C2["REST API / Web UI"]
    end

    subgraph Core["purser 内核（与具体资源无关）"]
        A["API 门面 Purser / Pool"]
        M["状态机 StateMachine"]
        AL["分配器 Allocator"]
        L["租约管理 LeaseManager"]
        H["验活调度 HealthManager"]
        Q["封禁退避 Quarantine"]
        S["周期任务 PeriodicScheduler"]
        B["组合租约 BundleLease"]
        AU["审计 AuditLog"]
        E["事件总线 EventBus / 指标"]
    end

    subgraph Plugin["资源适配器插件层"]
        P1["ProxyAdapter"]
        P2["AccountAdapter"]
        P3["自定义 CustomType"]
    end

    subgraph Backend["存储与协调平面"]
        B1["StorageBackend：memory / sqlite / mysql"]
        B2["Coordination：memory / redis（Lua）"]
    end

    Client --> Core
    Core --> Plugin
    Core <--> B1
    Core <--> B2
```

### 4.2 目录结构

```text
purser/
  __init__.py            # 公共 API 导出
  facade/
    purser.py            # Purser 门面：create_pool / upsert / acquire / 备份恢复
    bundle.py            # 组合租约门面（rollback / two_phase）
  core/                  # 异步内核
    state.py             # ResourceState + 转移表（声明式）
    resource.py          # Resource / Slots / HealthStats 域模型
    allocator.py         # Allocator 协议 + 内置策略
    lease.py             # Lease + 心跳续约
    bundle_store.py      # 两阶段 bundle 持久化
    health.py            # 健康统计、探针保护 + 自适应验活调度
    quarantine.py        # 退避策略（指数退避 + 抖动）
    scheduler.py         # PeriodicScheduler：quota_reset / periodic_unban / lost_gc 等
    audit.py             # 审计日志（operator + reason）
    events.py            # EventBus + 内置监听器
  pool/                  # 池运行时
    leases.py            # 获取路径（过滤 / 分配 / 公平等待）
    release.py           # 归还路径
    validation.py        # 验活编排
    usage.py             # 请求级用量与 outcome 落账
    admin.py             # set_state / drain / move / ban 等运维动作
    maintenance.py       # 周期任务注册表
  backends/
    base.py              # StorageBackend / Coordination 协议
    memory.py            # 存储面：进程内存
    sqlite.py            # 存储面：SQLite
    mysql.py             # 存储面：MySQL
    coordination.py      # 协调面：memory / redis + Lua
  control/               # 控制面：迁移、准入、对账、保留、就绪
  adapters/              # 资源适配器（proxy / account / base）
  local/                 # 进程内 IPC 调度（client / server / scheduler / protocol）
  http/                  # HTTP 客户端（异步 / 同步）
  sync.py, sync_pool.py  # 同步门面
  remote.py              # 远程门面
  ui/                    # FastAPI 应用 + 单页静态页（无构建链）
  metrics.py             # 计数器/直方图（可接 Prometheus）
  launcher.py            # purser serve 启动入口
pyproject.toml
tests/
  test_state_machine.py  # 转移表穷举
  test_allocator.py      # 属性测试（hypothesis）
  test_coordination.py   # fakeredis / real redis 门控
  test_integration.py    # 端到端
```

### 4.3 运行形态

| 形态 | 存储 / 协调 | 适用 |
| --- | --- | --- |
| 嵌入式单进程 | memory / memory | 单采集任务、本地开发 |
| 嵌入式持久化 | sqlite 或 mysql / memory | 单机进程内调度，重启不丢资源 |
| 多实例共享 | sqlite 或 mysql + redis 协调 | 多个进程共享同一资源池（v1 每分片单活写者） |

### 4.4 关键接口（Protocol 化，保持 pythonic）

```python
class StorageBackend(ABC):
    # 权威存储：资源主数据、重要状态、槽位账本、版本 CAS；不存放租约
    async def get(self, pool: str, rid: str) -> Resource | None: ...
    async def put(self, pool: str, resource: Resource, *,
                  expected_version: int | None = None) -> Resource: ...
    async def delete(self, pool: str, rid: str) -> bool: ...
    async def query(self, pool: str, *, states=None, tags=None,
                    limit=100) -> AsyncIterator[Resource]: ...

class Coordination(ABC):
    # 瞬态协调：在途租约、心跳、唤醒；异常重启丢数据只损失调度精度
    async def register_lease(self, pool: str, lease: Lease) -> None: ...
    async def unregister_lease(self, pool: str, token: str) -> Lease | None: ...
    async def renew_lease(self, pool: str, rid: str, token: str,
                          expires_at: float) -> bool: ...
    async def leases_for(self, pool: str, rid: str) -> list[Lease]: ...
```

```python
class ResourceAdapter(ABC):
    kind: str
    default_concurrency: int = 1      # 1=独占，>1=并发

    async def generate(self, spec: dict) -> Resource:
        # 默认按类型化字段把 spec 映射成 Resource；特殊构造时覆写
        ...

    async def validate(self, r: Resource) -> HealthReport:
        # 默认存活：HealthReport.ok(latency_ms=1.0)；真实验活时覆写
        ...

    def describe(self, r: Resource) -> str:            # UI/日志脱敏展示
        ...
    def serialize(self, r: Resource) -> dict: ...
    def deserialize(self, data: dict) -> Resource: ...
```

当前对外用法：

```python
from purser import AcquireRequest, Purser

ps = Purser()
pool = await ps.ensure_pool(name="proxies", kind="proxy", lease_ttl=120)

async with pool.lease(req=AcquireRequest(consumer="worker-1")) as lease:
    await fetch(url, proxy=lease.payload)

await ps.close()
```

> **接口契约（A2）**：`Purser` / `ResourcePool` / `ResourceAdapter` / 后端 / `Allocator` 与钩子的完整签名、返回值和异常以 [Python API 参考](../reference/python-api/index.md) 为准。

### 4.5 受控钩子与请求级校验（扩展点设计）

结论先行：**不做散装钩子，做“定点、有默认实现、只返回决策”的受控钩子**。钩子只回答“该做什么”，真正的状态迁移仍由状态机独占执行，因此内核始终可推理、可测试。

扩展点分三类（挂载点固定，执行顺序由框架定，用户不能改变顺序只能改“每阶段做什么”）：

| 类别 | 钩子 | 默认行为 | 语义 |
| --- | --- | --- | --- |
| 生命周期主扩展 | `generate` / `validate` | 均有默认实现：字段映射 / 存活（`ok(latency_ms=1.0)`） | 生成、生命周期验活 |
| 请求级钩子 | `on_request_check` | 直通 `PASS` | 申请时按上下文校验，返回决策 |
| 请求级钩子 | `on_release` | 无操作 | 归还时上报使用成败/副作用 |
| 租约级观察 | `on_acquire` / `on_renew` / `before_release` / `on_revoke` / `on_lease_lost` | 均无操作 | 分别挂在租约签发、续租、归还前、强制撤销、失联回收 |
| 切换/轮换 | `switch` | 无操作（`None`） | 返回改过的旧对象原地更新，或返回新对象替换并归档旧行 |
| 状态事件钩子 | `on_state_changed` | 无操作 | 迁移完成后通知，只读 |
| 异常处置 | `on_error` | 记录日志 | 钩子内异常不影响内核 |

```python
class CheckVerdict(Enum):
    PASS = "pass"   # 允许租用
    FAIL = "fail"   # 本次不可用 -> 换下一个候选（记站点失败）
    BAN  = "ban"    # 建议直接封禁（如识别到风控）

@dataclass(slots=True)
class AcquireRequest:
    target: str | None = None     # 本次采集目标站（按站点校验时必填）
    consumer: str | None = None   # 消费者标识（配额/公平性用）
    priority: int = 0
    probe: str | None = None      # 探针覆盖，默认取池配置
    trace_id: str | None = None   # 全链路关联（X5），未传自动生成
    use_limit: int | None = None  # 租约级按次限额（X4），默认取池配置
```

```python
class ResourceAdapter(ABC):
    # ... generate / validate ...

    async def on_request_check(self, r: Resource,
                               req: AcquireRequest) -> CheckVerdict:
        return CheckVerdict.PASS          # 默认直通，代理/账号等按需覆写

    async def on_release(self, r: Resource, outcome: UsageOutcome) -> None:
        pass                              # 可上报使用成败，驱动健康分

    async def on_state_changed(self, r: Resource, old: ResourceState,
                               new: ResourceState, reason: str) -> None:
        pass                              # 观察者语义，不改流程
```

获取流水线固定为：

```text
候选筛选(排除站点失败期) -> 分配器排序(健康加权/LRU/抖动)
  -> 依次请求级校验 on_request_check -> 首个 PASS 即租用
  -> 全部失败抛 NoSuitableResource(target) -> 归还时 on_release
```

只读观察（指标、UI、告警）走 EventBus，与影响流程的钩子分离。

**背压与有界队列（E1）**：每个池有独立异步分发队列与历史（默认 10k，建池后不可变），慢订阅者丢弃新事件并触发背压告警，内核永不阻塞；池事件同步镜像到进程级 `Purser.bus`，两条总线的容量与 `seq` 独立。审计事件走独立通道，不容忍丢弃（配合 D2）。

### 4.6 客户端库（purser-client，O20）

- 嵌入式与**服务模式共用同一套业务 API**，只换 transport：嵌入式直接调内核，客户端经 HTTP/SSE 调 REST 服务；
- 客户端内置：Bearer 鉴权、读请求重试（写默认不重试）、`Idempotency-Key` 自动生成（D1）、SSE 事件订阅与 `after_seq` / `Last-Event-ID` 游标续传重放（E3）；租约续约是显式的 `lease.renew()` 调用，无常驻续约守护任务。

---

## 5. 算法设计

### 5.1 分配算法（资源选择）

**目标**：公平、健康优先、避免热点抖动、复杂度可控。

流程：

1. **过滤（硬约束，F6）**：状态（`IDLE`/`ACTIVE` 剩槽）、冷却未到期、互斥组冲突、窗口外、配额耗尽、站点失败期——任一不满足**直接排除**，不进打分；可分配时间取 `max(冷却, 隔离到期, 过期)` 合并生效；
2. **打分**：`score(r) = w.health*health.score + w.age*age - w.load*load_ratio + w.preference*pref + w.affinity*aff + w.jitter*random`
   - `health.score`：EWMA 健康分（0~1）；
   - `age`：距上次使用的时长（按 1h 归一），权重为正，老资源优先轮换；
   - `load_ratio`：`used_slots / max_slots` 占比，权重为负，避免并发集中占用同一资源；
   - `preference` / `affinity`：静态偏好与消费者亲和（默认权重 0）；
   - `jitter`：带种子的随机项，防止多个消费者同时选中同一个热点；
3. **选择**：取 Top-K（默认 8），按 softmax 加权随机挑 1 个 —— 既偏向优者，又保留随机性，天然抗惊群。

复杂度：过滤 `O(n)`，排序 + Top-K 用小顶堆 `O(n log K)`，K 固定为常数。

可选内置策略（`allocator=` 选名，也可注册自定义实现）：

| 策略名 | 行为 | 适用 |
| --- | --- | --- |
| `health`（默认） | 健康分 + 空闲时长 + 负载 + 偏好 + 亲和 + 抖动，softmax 加权随机 | 混合质量资源池 |
| `rotate` | 游标轮询 | 质量均匀、追求平均使用 |
| `least` | 最少当前占用优先 | 并发账号池 |
| `priority` | 按 `meta.priority`（或组优先级）分层，同层内加权随机 | 有 VIP 资源分层 |
| `random` | 均匀随机 | 简单/测试 |
| 自定义 | `register_allocator_name` + 实现 `Allocator` 协议 | 任意偏好 |

### 5.2 租约与续约（防泄漏的根基）

每个租约三要素：

```text
Lease {
  token: uuid4             # 归还凭证，release 必须匹配，防“误还别人的”
  slots: int               # 本次占用的槽位数
  expires_at: float        # 硬截止时间（统一时钟判定）
  heartbeat: float         # 最近心跳
  use_limit: int | None    # 租约级按次上限（X4）
  used: int = 0            # 本次租约已用次数
}
```

机制：

- **自动续约**：每个池一个心跳 ticker 统一续约全部租约（默认间隔 = TTL/3）；本地撤销抛 `LeaseRevoked`，限额抛 `LeaseLimitReached`，普通过期抛 `LeaseExpired`，协调端记录消失抛 `LeaseLost`；
- **看门狗 reaper**：周期性扫描 `expires_at < now` 的租约，强制归还 —— 进程崩溃、忘记 finally、心跳丢失都由 reaper 保底；
- **硬上限**：单租约最长持有时间（`max_lease_duration`）可配置，防“借了不还”；
- **租约级限额（X4）**：`use_limit`（最多成功使用次数，超出的调用被拒绝）+ `max_duration`（时长）双上限，用满后正常轮换，超限使用抛 `LeaseLimitReached`；
- **续约/回收原子 CAS（F3）**：续约前校验 token 匹配，回收只在 token 一致且确实过期时执行；过期判定基于运行时钟，跨实例部署通过 NTP 同步各主机时钟，避免时钟漂移误回收；
- **内存实现**：心跳 = 更新字典时间戳，`O(1)`；
- **Redis 实现**：`lease:token` 键 `PEXPIRE` 续期，reaper 用 `SCAN + Lua` 原子回收。

### 5.3 验活与健康评分（如何判断资源存活）

验活器接口只做一个判断：

```python
@dataclass(slots=True)
class HealthReport:
    alive: bool
    latency_ms: float | None = None
    error: str | None = None
    action: Action = Action.OK   # OK / REVALIDATE / BAN / DROP
```

健康分用 **EWMA（指数加权移动平均）**：

```text
score' = score * (1 - alpha) + outcome * alpha
alpha ≈ 0.3（最近结果权重高，旧历史自动衰减）
```

**冷启动（Y6）**：新资源 `health.score` 默认 0.5（中值）；首次验活后 `alpha` 临时调高至 0.6 加速收敛，随后回归 0.3。

验活调度策略（自适应，控制成本）：

- **首次验活**：`NEW → VALIDATING`，强制；
- **按需保鲜**：`IDLE` 资源超过 `stale_after`（如代理 30s）被分配时，先入 `VALIDATING` 快速探测（超时短、资源占用小）；
- **后台保底**：空闲时低频巡检（`background_interval`），只查“长期未验”资源；支持**抽样（Y2）**`background_validate_sample`（默认 100%，大数据池可设 10%~30%），按需保鲜仍走全量；
- **失败加速**：某资源失败后，验活频率按退避曲线下降，避免对同一个坏资源反复探测；
- **并发上限**：同一时刻在验资源数设限（信号量），防止验活风暴打垮网络。
- **探针自检（X1）**：探针组记录各自成功率，连续失败 N 次自动摘除；全部探针不可达时暂停批量判死（只记待定，不自动 `BANNED`）并发告警。

### 5.4 封禁 / 解封与退避（防误杀）

策略要点：**先隔离、后封禁；梯度处罚、带随机抖动；解封必重验。**

```text
quarantine_duration(n) = min(cap, base * 2^(n-1)) + random(0, jitter)
# base=30s, cap=30min, jitter=10s
# n=1: ~30s   n=2: ~60s   n=3: ~2min ... n=7: 30min 封顶
```

规则：

1. 首次/偶发失败 → `QUARANTINED`，冷静期后自动回 `IDLE`；
2. 连续失败次数 `>= max_failures`（默认 3，账号类建议 1~2 更保守）→ `BANNED`；
3. **试用期保护**：新资源（`NEW` 后 24h 内）失败阈值减半，且首次验活失败不会直接封禁，避免导入一批就误杀一批；
4. `unban` 双入口：UI/API 人工解封，或策略自动解封（如“封禁 24h 后自动进 VALIDATING 重试”)；
5. 解封一律走 `BANNED → VALIDATING → IDLE`，防止“解封即坏”。

### 5.5 并发容量控制（账号多会话等）

- 每条资源有 `slots`（`max_slots` / `used_slots`）；`max_slots = 1` 即独占，`> 1` 即多会话并发；
- `acquire` 扣 `used_slots += slots`，`release` 归还；`used + slots >= max_slots` 时置 `FULL`，归还后按剩余槽回退 `ACTIVE` 或 `IDLE`；
- 槽位不足时**阻塞等待**而非轮询空转：进程内等待堆按优先级 + 等待时长老化出队，跨实例通过协调面唤醒通道触发重查；
- 防超卖：单实例事件循环内天然串行；跨实例依赖存储面版本 CAS 与协调面 Lua 租约投影；
- 强制撤销/超时回收（`force_revoke` / `lease_expired`）只归还对应槽，资源按剩余租约回退到 `ACTIVE` 或 `IDLE`。

### 5.6 饥饿与公平性

- 等待队列为进程内 `heapq`：`fifo` 调度器严格按到达顺序；其余调度器按消费者 `priority` 排队，并叠加等待时长老化（每秒 +1 点、封顶 5 点），防止低优先级饿死；
- 可选令牌桶限速（`scheduler="token_bucket"` + `rate_limit`）：按令牌放行，超额进入等待而非直接拒绝；
- 资源彻底耗尽时：`acquire(timeout)` 超时抛 `PoolExhausted`，消息附带耗尽原因片段（`states` / `new` / `validating` / `tags` / `slots` 等）。

### 5.7 Redis 协调面原子性（跨实例租约投影）

存储面的读-判-写由版本 CAS（`expected_version`）保证；协调面只承载瞬态租约投影，所有复合操作用 Lua 在服务端原子完成：

```lua
-- 续约：token 匹配才延长过期标记
if redis.call('get', KEYS[1]) == ARGV[1] then
  return redis.call('pexpire', KEYS[1], ARGV[2])
end
return 0
```

配套手段：

- **版本号 CAS**：存储面每次状态迁移校验 `version`，失败重试或报 `VersionConflict`；
- **key 设计**：`purser:{<pool>}:lease:<rid>`（hash：token → 租约 JSON）+ `purser:{<pool>}:leaseids`（有租约的资源集）+ `purser:{<pool>}:leasetoken`（token → rid）+ `purser:{<pool>}:leaseexpiry:<token>`（PX 过期标记）；控制面 v2 使用独立命名空间 `purser:cp:v2:{<pool>}:lease:<token>`，两者互不影响，均保留池 hash tag 以兼容 Redis Cluster；
- **过期判定**：租约存活以 `expires_at` 对时钟判断，Redis TTL 只是清理宽限；共享协调面的实例需 NTP 对齐时钟；
- **控制面投影**：prepared → active → released 的持有投影由 Lua 原子 prepare/rebuild，`config` / `wake` / `events` 通道只发布唤醒提示，不作为权威来源。

### 5.8 请求级校验与站点失败索引（申请时“按目标站验真”）

与 5.3 的生命周期验活（判断 IDLE/BANNED 等状态）不同，请求级校验只回答“本次申请能不能用”：

- **两级验活语义分离**：`validate(resource)` 判周期健康；`on_request_check(resource, request)` 判本次可用（如某代理对目标站已被拉黑、某账号对该站已被风控）；
- 请求级失败**不进封禁、不污染全局健康分**，只记“该资源对该站点暂不可用”；
- **按站点失败索引**：每个资源维护 `failures: {site -> (count, until)}`，LRU 上限（默认 16 个站点）、TTL（默认 5min），到期自动清；
- 分配器在筛选阶段直接排除“目标站处于失败期”的资源，避免反复白探测；Top-K 候选按序执行 `on_request_check`，首个 `PASS` 即租用；
- 全部候选失败 → 抛 `NoSuitableResource(target)`，调用方可等待新资源或走降级策略；
- `CheckVerdict.BAN` 例外：钩子明确识别风控时，写失败索引的同时按 5.4 走隔离/封禁；仅当资源确实全局失效（如端口不通）才真正封禁，避免误杀。
- **短期结果缓存**：同一 `consumer + target` 的请求级校验结果按 TTL（默认 2s，可配）缓存，避免高频申请对同一站点重复探测。

### 5.9 周期任务（PeriodicScheduler）

内核内置统一周期调度，八类任务按池配置开关与间隔执行：

| 任务 | 作用 | 默认 |
| --- | --- | --- |
| `quota_reset` | `QUOTA_EXHAUSTED` 到期自动回 `IDLE`（配合 S16/O6） | `daily` 可配 |
| `periodic_unban` | `unban_mode=auto_after_ttl` 的到期执行：`BANNED → VALIDATING` | `unban_after` 时长可配 |
| `lost_gc` | `LOST` 超时未恢复直接写 `ARCHIVED` | 保留期可配 |
| `validating_gc` | `VALIDATING` 超过 `validate_timeout` 无结果 → 判定失败回 `QUARANTINED`/按失败策略（O19） | `validate_timeout` 可配 |
| `quarantine_gc` | `QUARANTINED` 冷静期到期自动放行 → `IDLE` 或转 `VALIDATING` 重验（O19） | 退避时长可配 |
| `archive_gc` | `ARCHIVED` 超过保留期（默认 30 天可配）硬删除，敏感 payload 安全擦除（X3/Y3） | 保留期可配 |
| `expire_gc` | `expires_at` 到期的资源自动停用并归档 | 巡检间隔可配 |
| `reconcile` | 对账槽位用量与租约投影，修复重启后的漂移 | 巡检间隔可配 |

- 单实例：asyncio 周期任务；多实例：`reconcile` 通过协调面 `try_leader` 选主执行，其余任务幂等，各实例重复执行无副作用。

### 5.10 组合租约（Bundle）

- `Purser.acquire_bundle(BundleRequest(...))`：一次获取多个池的成员；`BundleSlot` 支持 `rid`、池内过滤和 `MatchRule` 锚点约束；
- 默认 `bundle_mode="rollback"`：按 `scarce_first` 或 `declared` 逐槽获取，失败逆序归还；`atomic` 整体失败，`best_effort` 可返回部分组合；
- `bundle_mode="two_phase"` 或 `strict=True`：成员按确定性全序获取，每个成员写入 reservation marker，全部到位后原子确认；可重试失败时逆序归还本次已获取成员并复用同一 marker 重试，重试耗尽或异常取消后才释放 marker；
- `bundle_fairness`：获取成员前原子检查全局、按 consumer 和每池空位配额，支持等待、超时与 `priority`；
- 两阶段与公平准入共用 `BundleStore`、marker 代际 owner、保活与 `bundle_gc`；Redis 键空间为 `purser:bundle:v2:*`；默认回滚且无公平准入时不创建 store；
- 成员都是普通池租约，`release_bundle()` 逆序归还并释放准入计数；REST `POST /pools/{pool}/leases` 支持 `bundle` 字段。

### 5.11 定向获取与批量获取（O12 / O13）

- `acquire(rid=..., timeout=...)`：按 `rid` 锁定指定资源；可分配则直接占用，被占用（`ACTIVE/FULL`）时按 `timeout` 等待归还或 `force_revoke`，超时抛 `ResourceBusy`；支持 `lease()` 与 bundle 内使用；
- `acquire_many(kind, n, ...)`：
  - `atomic`：n 条全部到位才返回，任一条不足则整体回滚并等待/失败；
  - `best_effort`：尽量凑数，返回实际获取到数量，低于 `n_min` 抛 `PoolExhausted`；
- 内部复用统一分配器与公平队列，只是多资源编排；返回 `BatchLease`（可整体或逐条归还）。

### 5.12 亲和性分配（O14）

- 分配打分增加亲和项 `w5 * affinity(r, consumer)`：记录每个消费者最近用过的资源（LRU 上限），同池内与 `fifo/priority/token_bucket` 策略正交；
- `affinity_weight` 默认 0（不启用），风控敏感场景调高；
- 亲和与健康/LRU 冲突时由权重自然权衡，不牺牲健康度硬绑。

### 5.13 配额计量与绝对过期（S18 / S19）

- **按次配额**：`usage_quota` + metering——`on_release`/`UsageOutcome` 上报本次用量，累计达上限自动触发 `quota_exhausted` 事件 → `QUOTA_EXHAUSTED`（与时间型配额并存，任一耗尽即停）；
- **绝对过期**：`expires_at` 到期后资源被自动停用并标记 `meta.expired_at`；`expire_gc` 按 `expired_retention` 归档（默认关闭）；
- 配额重置同时作用于时间型与次数型。

### 5.14 配置门控的自动抢占（O18）

- 池配置 `preemptible=false`（默认）时资源**绝不被自动抢占**，仅人工 `force_revoke`；
- 开启后：租约带 `priority`，抢占条件为“请求方优先级 − 持有者优先级 ≥ `preempt_threshold`”且持有租约可被抢占；
- 被抢占方收到 `lease_preempted` 事件，指标 `preempt_total` 计数；
- 无可抢占候选时回落到普通等待队列，不直接失败；
- **被撤销后冷却（F5）**：被抢占或被 `force_revoke` 的消费者对该资源写入同消费者冷却（`next_available_at`，默认 10s 可配）并指数退避（默认 3 次后放弃本次申请），杜绝“撤销后又被获取”抖动；`UsageOutcome=PREEMPTED` 计入审计。

### 5.15 使用后冷却与租约级限额（S20 / X4）

- **使用后冷却**：`cooldown_after_release`（按池/适配器配置 TTL），归还后资源写入 `next_available_at`，分配器筛选时排除未到期项（不新增状态）；可配“仅对同一消费者冷却”，与 O14 亲和性叠加（同一消费者不可复用，其他消费者不受影响）；
- **租约级限额**：租约携带 `use_limit`（最多成功使用次数）与 `max_duration`（时长），`UsageOutcome`/`on_release` 上报次数，用满后的下一次使用触发 `LeaseLimitReached` → 正常到期归还；与资源级 `usage_quota`（跨租约累计）维度不同，二者叠加使用。

### 5.16 使用反馈分类（U1）

```python
class UsageOutcome(Enum):
    OK = "ok"
    CAPTCHA = "captcha"              # 验证码 -> 换资源/重试
    RATE_LIMITED = "rate_limited"    # 目标站限流 -> S20 冷却
    BANNED = "banned"                # 风控 -> 隔离/封禁路径（5.4）
    TIMEOUT = "timeout"              # 超时 -> 保鲜重验
    NETWORK_ERROR = "network_error"  # 网络错 -> 记站点失败索引（5.8）
    QUOTA_EXHAUSTED = "quota_exhausted"  # 配额 -> 配额路径（5.13）
    PREEMPTED = "preempted"          # 被抢占/被强制撤销 -> F5 冷却（5.14）
```

- `on_release(r, outcome)` 按分类自动映射处理路径并驱动健康分/站点失败索引/计量；
- 业务侧只需把 `UsageOutcome` 分类上报，处理策略由内核统一执行。

### 5.17 约束、时段与防重复（E2 / S21 / S22）

- **互斥约束（E2）**：资源声明 `mutex_group`；同一消费者持有组内任意一条时，组内其余资源对其加锁（等待或失败，按 `acquire` 参数）；bundle 组合时先验互斥、冲突整体回滚；
- **可用时段（S21）**：`schedule_window` 窗口外分配器直接排除，不新增状态；进出窗口发事件并可联动告警；
- **防重复持有（S22）**：按 `consumer + resource` 去重，重复获取返回已有租约引用或拒绝（`allow_duplicate` 可配），与 D1 幂等键双保险。

---

## 6. 后端适配

### 6.1 存储面（memory / sqlite / mysql）

- 统一 `StorageBackend` 接口：资源主数据、重要状态、槽位账本与版本 CAS 都在这里；租约不放这里；
- **memory**：`dict[id -> Resource]` + 索引，事件循环内串行，进程退出即丢；
- **sqlite**：WAL 文件库，单连接串行 + `expected_version` 乐观 CAS，单机持久化；
- **mysql**：多连接 + 版本 CAS，适合服务化部署。

### 6.2 协调面（memory / redis）

- 统一 `Coordination` 接口：在途租约、心跳、唤醒等瞬态数据；异常重启丢数据只损失调度精度；
- **memory**：进程内租约表 + 本地唤醒；
- **redis**：每个资源一个 hash（token → 租约 JSON）、token 索引与逐 token 过期标记，注册/删除/续约由 Lua 原子完成；Pub/Sub 通道（`config` / `wake` / `events`）只做唤醒提示；
- **集群兼容（R2）**：所有 key 带池 hash tag（`purser:{<pool>}:...` / `purser:cp:v2:{<pool>}:...`），多 key Lua 在集群模式下落在同一 slot；
- **故障语义（F4）**：协调面不可用时默认 fail-closed（acquire 直接失败，不超卖）；普通模式可配 `fail_open=True` 按本地降级继续并记录事件与指标，启用控制面 v2 时该配置被拒绝。

### 6.3 后端能力对照

| 能力 | 存储面 memory | 存储面 sqlite | 存储面 mysql | 协调面 redis |
| --- | --- | --- | --- | --- |
| 状态与槽位权威 | 进程内天然原子 | 单连接串行 + 版本 CAS | 版本 CAS | 不承载（仅租约投影） |
| 租约注册/续约原子性 | 本地表 | 不适用 | 不适用 | Lua 原子 |
| 跨进程/多实例 | 不支持 | 单活写者 | 单活写者 | 支持共享投影 |
| 持久化 | 无 | 文件库（WAL） | 服务端持久化 | 可选 AOF/RDB（仅瞬态） |
| 适用 | 单机、测试、嵌入式 | 单机持久化、重启不丢 | 服务化部署 | 团队共享、多进程唤醒 |

### 6.4 安全与平台（C1 / C2 / D1 / X5 / A1 / D2 / K1）

- **payload 加密（C1）**：敏感字段 AES-GCM 加密落库，密钥外部注入；`describe()`、日志、审计、导出全部脱敏；
- **payload 访问分级（A1）**：读接口默认仅返回脱敏视图，仅 `admin` + `include_secrets=true` 返回明文，明文读取记审计；
- **API 鉴权（C2）**：API Key（`admin` / `readonly` 两把密钥，对应两个角色），REST 层统一拦截，鉴权主体写入审计；
- **幂等（D1）**：写操作支持 `Idempotency-Key`（TTL 10min 可配），重复请求返回首次结果，SDK 自动生成透传；
- **trace_id（X5）**：贯穿租约、归还、`UsageOutcome`、审计条目、事件流与指标 label；
- **审计链防篡改（D2）**：审计 append-only + 哈希链，定期完整性校验，篡改即告警；
- **密钥轮换（K1）**：加密密钥版本化（记录带 `key_id`），轮换通过更换密钥并支持旧版本回退，不做后台重加密；
- **安全擦除（Y3）**：归档硬删除时覆写敏感 payload 或弃用对应 `key_id` 密钥，删除操作记审计。

### 6.5 边界与防御（X8）

- `max_slots <= 0` 建池即拒绝；空池 `acquire` 立即抛 `PoolEmpty`（不占等待队列）；
- 配额/槽位扣减结果 < 0 直接拒绝并告警；
- 冷却/隔离/过期“可分配时间”取 `max()` 合并生效（F6）；
- 以上边界全部纳入测试矩阵（见第 11 章）。

---

## 7. 资源适配器插件

内核零知识，全部资源差异下沉到 `ResourceAdapter`：

```python
registry = ResourceAdapterRegistry()
registry.register(ProxyAdapter())      # kind="proxy"
registry.register(AccountAdapter())    # kind="account"
```

| 适配器 | generate（生成） | validate（验活） | 默认并发 |
| --- | --- | --- | --- |
| `proxy` | 人工导入 / 上游 API 拉取 / 内置生成器（`source` 区分） | http/socks4/socks5 探测，多探针目标站交叉验证（默认 2/3 通过），分目标测延迟；`on_request_check` 按采集目标站校验 | 1（独占，池可覆盖） |
| `account` | 人工导入（账号/密码/cookie/refresh_token）或上游 API | 默认人工标记为主；`validate` / `on_request_check` 钩子可挂任意校验（如登录态探测、站点风控识别） | n（并发会话，池可覆盖） |
| `custom` | 用户实现 `generate/validate`，其余继承默认 | 用户自定义探测逻辑 | 用户定义 |

自定义资源的最小区块链（用户只需写 2 个方法）：

```python
@dataclass
class SmsPoolResource(Resource):
    kind: str = "sms"


class SmsPoolAdapter(ResourceAdapter):
    resource_class = SmsPoolResource
    default_slots = 3

    async def generate(self, spec): ...          # 拉取新号
    async def validate(self, r): ...             # 探测可收码
```

- **导入验活策略（I1）**：`import_validate = none | on_import | batch` 按池配置，`batch` 带并发上限与节奏，避免批量导入触发验活风暴。

---

## 8. UI 与操作台

### 8.1 Web UI（推荐形态）

- 技术栈：`FastAPI` + 静态单页（原生 JS，无 Node 构建链），SSE 实时推送状态；
- 页面：
  - **概览**：各资源类型数量、按状态分布（IDLE/ACTIVE/FULL/BANNED…）、验活成功率曲线；
  - **资源列表**：筛选（类型/状态/tags/关键字）、排序（健康分/最近使用）、批量操作；
  - **详情**：payload 脱敏展示、健康历史、租约信息、封禁原因；
  - **报表**：用量/瓶颈/成本趋势（按消费者/资源类型/目标站聚合，R1）；
  - **操作**：生成/导入（含导入报告）、手动验活、获取/归还/强制撤销（调试用）、封禁/解封/暂停/恢复/充值/迁移、批量清除隔离；批量操作带二次确认；
- 所有写操作走与 SDK 相同的 REST API，UI 只是壳。

### 8.2 REST API

```text
GET    /pools                                   # 池概览
POST   /pools                                   # 创建池
POST   /pools/ensure                            # 确保池存在（kind 必须匹配）
GET    /pools/{pool}                            # 单池详情
PATCH  /pools/{pool}                            # 池配置热更新（O16，带版本号+审计）
DELETE /pools/{pool}                            # 删除池
GET    /pools/{pool}/resources                  # 资源列表(筛选/排序/分页)
POST   /pools/{pool}/resources                  # 导入（去重 O4，返回 ImportReport 含 batch_id O15/B1）
POST   /pools/{pool}/generate                   # 生成
GET    /pools/{pool}/resources/{rid}            # 资源详情（include_secrets + admin 角色控制脱敏）
PUT    /pools/{pool}/resources/{rid}            # 更新 payload/tags/max_slots（O2）
DELETE /pools/{pool}/resources/{rid}            # 回收/删除
POST   /pools/{pool}/resources/{rid}/revoke     # 强制撤销租约（O1）
POST   /pools/{pool}/resources/{rid}/{action}   # ban/unban/suspend/resume/top-up/validate/move/switch/admin-state 等
POST   /pools/{pool}/apply-defaults             # 批量应用适配器默认值
POST   /pools/{pool}/recall                     # 批召回（B1：requalify/quarantine/retire）
GET    /pools/{pool}/validate-jobs              # 批量验活任务列表
GET    /pools/{pool}/validate-jobs/{id}         # 批量验活进度
POST   /pools/{pool}/validate-jobs/{id}/cancel  # 取消批量验活
POST   /pools/{pool}/leases                     # 获取资源：条件/bundle（O8）/rid（O12）/count（O13）
GET    /pools/{pool}/leases                     # 活跃租约列表
GET    /pools/{pool}/leases/{token}             # 单租约详情
POST   /pools/{pool}/leases/{token}/renew       # 续约
DELETE /pools/{pool}/leases/{token}             # 归还
DELETE /pools/{pool}/leases?consumer=           # 按 consumer 批量归还
POST   /pools/{pool}/bundles/{bundle_id}/release # 组合租约归还
POST   /pools/{pool}/bundles/gc                 # 组合租约垃圾回收
POST   /pools/{pool}/drain                      # 整池排空（O10）
POST   /pools/{pool}/maintenance/{task}         # 手动触发维护任务
GET    /backup  /  POST /restore                # 备份与恢复（O5/F2：租约不迁移，占用态归一 IDLE）
GET    /pools/{pool}/events?after_seq=N         # SSE 实时事件流（游标续传/重放，E3）
GET    /events  /  GET /events/history          # 进程级事件流 / 事件历史
GET    /reports/usage                           # 用量/瓶颈/成本报表（R1）
GET    /healthz  /  GET /readyz                 # 存活/就绪探活（O17）
GET    /metrics  /  GET /metrics/snapshot       # Prometheus 文本 / JSON 快照（控制台指标卡）
GET    /audit  /  GET /audit/verify             # 审计查询 / 哈希链校验
GET    /operations/{intent_id}                  # 控制面 intent 状态查询
```

> 写操作可选 `X-Operator` 头（缺省记为 `api`）并写入审计日志（O9）；`force_revoke` / `admin-state` 额外要求 `reason` 字段。
> 服务模式以 API Key 鉴权（`admin` / `readonly` 两把密钥，C2）；写操作支持 `Idempotency-Key`（D1），请求可透传 `X-Trace-Id`（X5）。
> 服务停机走优雅流程：停新分配 → 等待在途租约归还（可配 `drain_timeout`）→ 超时由 `force_revoke` 保底（O17）。

---

## 9. 当前能力与方案契约

本章按能力域汇总当前对外功能与关键约束。

| # | 场景 | 方案 A | 方案 B | 方案 C | 确认结果 |
| --- | --- | --- | --- | --- | --- |
| S1 | 部署形态 | 纯嵌入式单进程 | 独立多实例服务 + Redis | 嵌入式 + Redis 共享状态 | **B+C 双形态**：服务模式（API/UI）+ 嵌入式内核（无 UI/API，进程内调用） |
| S2 | 代理验活方式 | TCP connect 测端口 | HTTP CONNECT 实测目标站 | 接入第三方代理检测 API | **B 增强**：HTTP CONNECT + 多探针目标站交叉验证 + http/socks4/socks5 + 申请时按目标站校验 |
| S3 | 账号验活方式 | 登录态接口探测 | 自动 refresh_token 刷新 | 仅人工标记 | **C**：人工标记为主，validate / on_request_check 钩子可挂任意校验逻辑 |
| S4 | 并发语义 | 全部独占 | 独占+并发容量（SHARED） | 再加自定义槽位策略 | **B 配置化**：独占/并发按资源配置 max_slots，池可覆盖；状态用 IDLE/ACTIVE/FULL 表达（F1） |
| S5 | 获取方式 | 手写 acquire/release | 上下文管理器 lease() + 心跳 | 订阅式持续分配（推流） | **A+B**：原语与 lease() 并存；REST API 提供获取/归还（token 校验） |
| S6 | 封禁/解封 | 仅人工解封 | TTL 自动隔离 + 阈值自动封 | 隔离+封禁+策略自动重验 | **C（解封模式可配置）**：人工/策略自动解封按资源 unban_mode 设置 |
| S7 | 验活调度 | 后台全量循环 | 获取时按需验活 | 后台+按需混合（自适应） | **C** |
| S8 | 持久化 | 纯内存 | Redis（AOF 开启） | 内存 + Redis 双写/迁移 | **B（后端可配置）**：存储 memory/sqlite/mysql、协调 memory/redis 独立选择，默认 memory + memory |
| S9 | UI 形态 | Web（FastAPI+静态页） | TUI（Textual） | Web + 专用桌面客户端 | **A**：Web 操作台；嵌入式模式通过 Python API 查询本地池 |
| S10 | 多实例一致性 | 单实例就够 | 全局互斥 + Lua CAS | 分区自管理 | **B + 内存版**：存储层版本 CAS + 协调层 Lua 租约投影；内存后端同语义 |
| S11 | 资源生成 | 人工导入（文件/粘贴） | 上游 API 拉取 | 库内内置生成器 | **A+B+C**：全部支持，统一 generate(spec)，source 字段区分 |
| S12 | 配额公平 | 简单 FIFO | 优先级队列 + 每消费者配额 | 令牌桶限流 | **A+B+C（策略可配置）**：scheduler 按池选择，默认优先级+配额 |
| S13 | 自定义资源 | 代码插件（写类） | — | — | **A**：使用 Python 代码插件，通过 `ResourceAdapter` 接入内核 |
| S14 | 可观测性 | 仅日志 | logger + 结构化指标 | Prometheus 指标 + UI 图表 | **A+B+C**：日志 + 结构化指标 + Prometheus 导出 + UI 图表 |

### 9.1 基础场景与运行形态

| # | 项 | 确认 |
| --- | --- | --- |
| F1 | 并发资源状态语义修正 | A：状态拆分 `IDLE / ACTIVE / FULL`（见 3.3） |
| S15 | `SUSPENDED` 暂停/维护 | A：计划内暂停，人工恢复 |
| S16 | `QUOTA_EXHAUSTED` 配额耗尽 | A：配 `top_up` + 周期重置 |
| S17 | `ARCHIVED` 归档终态 | A：软删除，可 `restore`，可配保留期 |
| O1 | `force_revoke` 强制撤销租约 | A：带 `LeaseRevoked` + 审计 |
| O2 | `update` | A：占用中（ACTIVE/FULL）禁止或先回收，版本号 + 审计 |
| O3 | `move` 跨池迁移 | A：占用中（ACTIVE/FULL）拒绝或等待归还 |
| O4 | 导入去重 `dedup_key` | A：存在即更新，保留历史 |
| O5 | `export` / backup-restore | A：`GET /backup` + `POST /restore`，`skip`/`overwrite` 冲突策略 |
| O6 | `top_up` + 周期配额重置 | A：配合 S16 |
| O7 | `PeriodicScheduler` | A：quota_reset / periodic_unban / lost_gc（见 5.9） |
| O8 | 组合租约 bundle | A：原子回滚，先稀缺后配套（见 5.10） |
| O9 | 审计与操作者身份 | A：`X-Operator` 头 + 审计日志 |
| O10 | `drain_pool` | A：整池排空 |
| O11 | `set_state` 人工纠正 | A：受限 + `reason` + 审计 |

### 9.2 生命周期与管理操作

| # | 项 | 确认 |
| --- | --- | --- |
| F2 | 备份恢复与租约一致性 | A：restore 时归一，占用态回 `IDLE`，租约不回放 |
| O12 | 定向获取 `acquire(rid)` | A：锁定指定资源，被占用按 timeout 等待，超时抛 `ResourceBusy` |
| O13 | 批量获取 `acquire_many` | A：`atomic` / `best_effort` 两种模式 + `n_min` 保底 |
| O14 | 亲和性分配 affinity | A：按 consumer 历史使用打分，`affinity_weight` 可配（默认 0） |
| S18 | 绝对过期 `expires_at` | A：到期自动停用并标记 `meta.expired_at`，`expire_gc` 按保留期归档 |
| S19 | 按次配额 `usage_quota` | A：metering 计量，`on_release` 上报用量，与时间型配额并存，周期重置 |
| DEGRADED | 亚健康分级 | A：不新增状态，`health.score` 分级 + 分配降权 + 验活频率自适应 |
| O19 | 周期任务补强 | A：PeriodicScheduler 共 8 类（含 `validating_gc` / `quarantine_gc` / `expire_gc` / `reconcile`） |
| O15 | 导入报告 | A：`ImportReport{imported,updated,skipped,errors}`，脏行跳过，`fail_fast` 可配 |
| O16 | 池配置热更新 | A：`PATCH /pools/{pool}` + `pool.reconfigure`，版本号 + 审计，缩容类变更先等存量释放 |
| O17 | 健康端点 + 优雅停机 | A：`/healthz` `/readyz` + 停机 drain 流程（超时 `force_revoke`） |
| O18 | 自动抢占 | B：配置门控（`preemptible` 默认关、优先级差阈值 `preempt_threshold`） |
| 补充 | 探针缓存 + UI 二次确认 | A：请求级校验短期缓存（TTL 2s 可配）；UI 批量操作二次确认 |

### 9.3 获取、配额与运行维护

| # | 项 | 确认 |
| --- | --- | --- |
| F3 | 时钟偏差与续约-回收竞态 | A：续约/回收按 token 原子 CAS；过期判定基于运行时钟，跨实例通过 NTP 同步 |
| F4 | Redis 故障时 acquire 语义 | A：默认 fail-closed；普通协调模式可配置 `fail_open` 本地降级并记录 `coordination_degraded` / `fail_open_total`，启用控制面时禁止 |
| C1 | payload 加密存储 | A：敏感字段 AES-GCM 加密，`secret_fields` 声明，密钥外部注入，全程脱敏 |
| C2 | API 鉴权与操作级权限 | A：API Key（admin / readonly 两把密钥），REST 层统一拦截 |
| S20 | 使用后自动冷却 | A：`cooldown_after_release` + `next_available_at`，可与亲和性叠加（见 5.15） |
| O20 | 服务模式客户端库 purser-client | A：与嵌入式同款 API，只换 transport（见 4.6） |
| U1 | `UsageOutcome` 结构化分类 | A：OK/CAPTCHA/RATE_LIMITED/BANNED/TIMEOUT 等，自动映射处理路径（见 5.16） |
| D1 | 写操作幂等键 | A：`Idempotency-Key`（TTL 10min 可配），SDK 自动生成透传 |
| X1 | 探针自检 | A：成功率监测 + 自动摘除 + 全挂时暂停批量判死并告警 |
| X3 | `archive_gc` | A：清理超期归档，PeriodicScheduler 合计 8 类（见 5.9） |
| X4 | 租约级使用限额 | A：租约 `use_limit` + `max_duration` 双上限（见 5.15） |
| X5 | `trace_id` 全链路关联 | A：贯穿租约/审计/事件/指标，REST 透传 `X-Trace-Id` |

### 9.4 一致性、安全与服务接入

| # | 项 | 确认 |
| --- | --- | --- |
| E1 | 事件总线背压与有界队列 | A：异步分发 + 有界队列（10k 默认），慢订阅者丢弃 + 背压告警，内核永不阻塞；审计与常规事件分通道 |
| E2 | 资源互斥约束 `mutex_group` | A：同消费者组内互斥，bundle 组合先验互斥、冲突整体回滚 |
| S22 | 同消费者防重复持有 | A：按 `consumer+resource` 去重，重复获取返回已有租约或拒绝（`allow_duplicate` 可配） |
| S21 | 可用时段 `schedule_window` | A：窗口外分配器排除（不新增状态），进出窗口事件 + 可联动告警 |
| A1 | payload 访问分级 | A：默认脱敏视图，仅 admin + `include_secrets=true` 明文，明文读取记审计 |
| E3 | 事件订阅游标/重放 | A：事件带单调 `seq`，`after_seq` 续传，超上限走快照对账 |
| I1 | 导入验活策略 | A：`import_validate = none | on_import | batch`，batch 带并发上限与节奏 |
| D2 | 审计链防篡改 | A：append-only + 哈希链，定期完整性校验，篡改即告警 |
| K1 | 密钥轮换 | A：密钥版本化 + 换钥轮换，旧版本兼容回退（无后台重加密） |
| R1 | 使用统计报表 | A：`/reports/usage` 按消费者/类型/目标站聚合，复用 metering 与审计 |

### 9.5 事件、约束与数据管理

| # | 项 | 确认 |
| --- | --- | --- |
| F5 | 被抢占/被强制撤销后的重试冷却 | A：同消费者冷却 + 指数退避（默认 3 次放弃），`UsageOutcome=PREEMPTED`，计入审计 |
| F6 | 分配约束优先级规则 | A：硬约束直接排除，软偏好只在候选内打分；可分配时间取 `max(冷却, 隔离到期, 过期)` |
| B1 | 批召回 `recall` | A：按 `batch_id` 批量 重验/隔离/弃用，返回批报告，与导入/导出打通 |
| R2 | Redis 集群 hash tag | A：key 统一 `purser:{pool}:...` 保证同 slot，集群兼容 |
| T1 | 池时区配置 | A：`PoolConfig.timezone`（默认 `Asia/Shanghai`），周期/时段/报表窗口统一 |
| X8 | 边界防御 | A：`max_slots<=0` 拒绝、空池 `PoolEmpty`、非法扣减拒绝 |
| 批量验活 | 批量验活任务进度/取消 | A：`validate_job_id` + 进度接口 + cancel + SSE 进度 |
| A2 | 完整 API 契约 | A：第 4.4/4.5 节定义核心接口、钩子与并发语义，完整签名以 Python API 参考为准 |

### 9.6 校验任务、边界与配置

| # | 项 | 确认 |
| --- | --- | --- |
| Y2 | 抽样巡检 | A：`background_validate_sample` 采样率可配，按需保鲜仍全量 |
| Y3 | 安全擦除 | A：归档硬删除时覆写或弃用 `key_id`，删除记审计 |
| Y4 | 配置与备份格式 | `PoolConfig` 不含 `schema_version`，未知字段严格拒绝；备份文档保留顶层 `version` / `schema_version`，当前值为 `2`，旧备份不兼容 |
| Y6 | 健康分冷启动 | A：默认 0.5，首验 `alpha` 临时调高（0.6）快速收敛 |

### 各场景补充说明

**S1**：内核与 UI/API 服务彻底解耦。`Purser` 内核可单独 import（嵌入式）；`purser serve` 起 FastAPI 服务壳承载 Web UI 与 REST API（服务模式）。

**S2**：多个固定探针站配置在 `ProxyAdapter(probe_targets=[...])` 上（支持 http/socks4/socks5），默认 2/3 通过即健康，分目标记录延迟；请求级校验见 5.8。

**S3**：账号等适配器默认 `validate` 不自动联网，人工在 UI 标记；需要自动化时覆写 `validate` / `on_request_check` 钩子。

**S4**：`ResourceAdapter.default_slots` 提供默认（代理 1、账号 4），`PoolConfig.max_slots` 按池覆盖。

**S5**：`acquire/release` 为底层原语，`lease()` 上下文管理器为主推路径，REST `POST /leases`、`DELETE /leases/{token}` 提供远程获取/归还。

**S6**：`unban_mode = manual_only | auto_after_ttl | mixed`，按资源/池配置；解封一律先回 `VALIDATING` 重验。

**S7**：自适应混合（按需保鲜 + 后台保底 + 失败退避 + 验活并发信号量）。

**S8**：`storage` 与 `coordination` 独立选择，接口与行为一致；多实例共享租约时使用 Redis 协调，并按持久化组件部署。

**S9**：Web（FastAPI + 无构建链单页 + SSE）单页形态。

**S10**：跨实例原子性在存储面用版本 CAS、协调面用 Lua 维护租约投影；内存后端单进程内天然原子，语义对齐，同一套行为测试在两端执行。

**S11**：`source = manual | upstream | builtin`，均由 `generate(spec)` 统一收敛。

**S12**：`scheduler = fifo | priority_quota | token_bucket`，按池配置，默认 `priority_quota`。

**S13**：使用 Python 代码插件，通过覆写钩子与 `ResourceAdapterRegistry` 接入内核。

**S14**：结构化事件（状态迁移/租约/验活/封禁）+ 计数器/直方图接口；`/metrics` 暴露 Prometheus 格式；UI 展示资源、事件与报表。

---

## 10. 当前能力组合

| 能力域 | 当前实现 | 核心不变量 |
| --- | --- | --- |
| 资源内核 | 状态机、租约 token、心跳、看门狗、定向/批量获取、硬约束与 FIFO/优先级公平 | 非法迁移拒绝；槽位不超卖；取消与失败补偿只归还本次占用 |
| 验活与适配器 | Proxy/Account 插件、多探针、EWMA、按需与后台验活、站点失败索引、隔离退避 | 按目标站失败只降权不误封；重复导入不产生副本 |
| 数据与配额 | 导入报告、导入验活策略、payload 加密、幂等键、事件背压、metering | 敏感字段不明文外泄；重试不重复获取；事件不阻塞内核 |
| 共享协调 | Redis Lua、逐 token TTL、启动对账、多实例回收、配置热更新、审计 operator | token 所有权校验；短租约不删除长租约；时钟通过 NTP 同步 |
| 服务与客户端 | REST/SSE、Web UI、CLI、HTTP 客户端、同步门面、本地 IPC 调度 | 数据面与运维面分离；所有入口复用同一租约与权限契约 |

## 11. 测试与质量

- **状态机穷举**：从转移表自动生成用例，验证非法迁移全部拒绝；
- **分配器属性测试**：hypothesis 随机生成资源/请求，断言“永不重复分配、永不超卖、等待不饿死”；
- **后端一致性**：同一套行为测试同时运行 Memory 与 Redis（fakeredis 快速、`PURSER_TEST_REDIS_URL` 真实实例），保证无感切换；
- **故障注入**：模拟验活超时、进程崩溃（泄漏租约）、Redis 抖动，验证 保证 reaper 回收；
- **基准**：万级资源池下 acquire 吞吐/时延基准，指导索引与 Lua 优化。

## 12. 风险清单

| 风险 | 缓解 |
| --- | --- |
| 验活风暴拖垮网络 | 验活并发信号量 + 自适应频率 |
| Redis 单点 | 哨兵/集群 + AOF；内核允许降级到只读提示 |
| 封禁误杀账号 | 试用期保护 + 先隔离后封禁 + 人工解封双入口 |
| 租约泄漏 | TTL + 心跳 + 看门狗 + 幂等释放 |
| 过度设计 | 保持内核与适配器边界，按实际资源类型与部署需求组合能力 |

## 13. 当前契约摘要

- **状态全集（12 个）**：`NEW / VALIDATING / IDLE / ACTIVE / FULL / QUARANTINED / SUSPENDED / QUOTA_EXHAUSTED / BANNED / LOST / DRAINING / ARCHIVED`；
- **操作全集**：池级（create_pool / ensure_pool / reconfigure / delete_pool / acquire / acquire_many / lease / release / release_consumer / renew / upsert / generate / validate_job / query / cancel_validate_job / enable_control_plane / publish_config）+ 组合租约（acquire_bundle / release_bundle / gc_bundles）+ 人工管理（ban / unban / suspend / resume / top_up / drain / cancel_drain / update / move / force_revoke / set_state / restore / recall）+ 周期（quota_reset / periodic_unban / lost_gc / validating_gc / quarantine_gc / archive_gc / expire_gc / reconcile）+ 平台（backup / restore / healthz / readyz / graceful shutdown / HTTP 客户端 / 同步门面 / 本地 IPC 调度 / 幂等 / trace_id / 报表 / validate-job 进度）；
- **属性维度**：`expires_at`（S18）、`usage_quota`/`used_count`（S19）、`next_available_at`（S20）、`use_limit`（X4）、`mutex_group`（E2）、`schedule_window`（S21）、`affinity_weight`（O14）、`preemptible`（O18）、`secret_fields`（C1）、`fail_open`（F4）、`import_validate`（I1）、`background_validate_sample`（Y2），均按资源/池配置；配置来源为环境变量、CLI、pools JSON 与数据库配置 head；
- **分配与约束规则**：硬约束（状态/冷却/互斥/窗口/配额/站点失败）直接排除、软偏好只在候选内打分（F6）；被撤销后同消费者冷却防抖动（F5）；可分配时间取 `max()` 合并生效；
- **安全与一致性**：payload 加密/访问分级/密钥轮换（C1/A1/K1）、API 鉴权 + 角色（C2）、审计哈希链（D2）、续约/回收 token CAS + NTP 同步运行时钟（F3）、fail-closed/fail-open（F4）、写操作幂等（D1）、`trace_id` 全链路（X5）、探针自检（X1）、事件背压/游标（E1/E3）、防重复持有（S22）、集群 hash tag（R2）、池时区（T1）、边界防御（X8）；
- 状态迁移、分配、租约、验活、封禁、请求级校验、周期任务、组合租约、配额、过期、冷却、互斥/时段约束、备份恢复、客户端与平台服务均已落表，详见 3.3 与 5.x；
- 后续出现新场景（如资源依赖 DAG、跨池游标复用），按同一流程补充进 9.x 再确认。

## 14. 运行边界与配置组合

### 14.1 单实例

Memory 存储适合测试与临时资源；SQLite 适合单实例持久化；MySQL 适合需要数据库服务的部署。三种存储均可搭配 Memory 协调，资源状态由存储承载，租约与唤醒由协调层承载。

- 单实例仍需保证取消补偿、幂等归还、并发去重与生命周期正确。
- Memory 重启后资源与状态丢失；SQLite/MySQL 重启后保留资源，启动时按协调层存活租约对账。
- 跨机器或多进程共享同一资源集合时，不能只共享存储而使用各自的 Memory 协调。

### 14.2 Redis 共享协调

SQLite/MySQL + Redis 可共享资源与租约状态。核心租约语义包括全局容量、可见性、撤销、陈旧归还、启动对账、TTL 回收与等待唤醒；事件、去重辅助状态、维护任务、审计内存视图和报表仍可能具有实例作用域。

Redis 部署需关注持久化、集群 hash tag、单点故障和时钟同步。普通协调模式下 `fail_open=True` 可记录本地降级状态；该配置不适用于控制面。

### 14.3 控制面

控制面只支持 SQLite/MySQL 存储 + Redis 协调，需要显式启用。SQL 是资源与 holding 的权威，Redis 是可重建投影；启用时拒绝 `fail_open=True`，Redis 命令面不可用时获取与续约失败关闭。

启用前需检查协调端、本地租约、SQL 槽位、holding 与 pending intent。默认不自动回填历史租约；`backfill=True` 只接受满足一致性条件的回填。

### 14.4 组合租约

默认 `rollback` 模式提供逐槽获取、逆序回滚和抖动重试。`two_phase` 或 `strict=True` 增加 reservation 与原子确认；`bundle_fairness` 增加全局、按 consumer 与每池空位准入。两阶段与公平准入可独立启用，也可组合使用。

默认 `rollback` + `bundle_fairness=None` 不创建 `BundleStore`。启用高级路径后，marker owner、保活和 GC 是跨实例正确性的一部分。

### 14.5 本地 IPC 调度

同机多进程可由单一 `LocalScheduler` 持有 `SyncPurser`，worker 通过长度前缀 JSON 接入；消息使用 32 字节随机 `authkey`，单条上限 32 MiB。该形态不经过 HTTP，调度进程仍是单副本，需要单独验证重启、重连和背压。

## 15. 当前运行时实现与不变量

- **Redis 协调**：使用 `redis.asyncio.Redis`，资源查询走集合索引；连接故障统一抛 `BackendUnavailable`，租约注册/删除/续约全部走 Lua。
- **分配与约束**：Top-K 加权随机用于抗惊群；`mutex_group` 在候选过滤与提交阶段都生效；硬约束直接排除，软偏好只在候选内打分。
- **配置热更新**：`PATCH /pools/{pool}` 重建 allocator、校验门、并发信号量、心跳节奏与调度器间隔；`storage` / `coordination` 不可通过运行时重配切换。
- **补丁与导入**：`meta_patch` 在各后端保持合并语义；`import_validate="batch"` 使用后台共享队列，由 `close()` 排空；导入覆盖保留配额和用量状态。
- **时区与事件**：配额日重置按 `PoolConfig.timezone` 计算；池级总线同步镜像到 `Purser.bus`，慢订阅者按有界队列与超时策略隔离。
- **加密与类型**：敏感 payload 使用 AES-GCM，JSON 封存保持 int/float/bool/None 类型；密钥文件或环境变量不可读、损坏时抛 `BadConfig`。
- **接口校验**：REST 对状态、结果、数量、槽位和优先级等参数做类型与范围校验，坏输入返回 422；Python 未知关键字抛 `TypeError`。
- **持久化存储**：SQLite 使用 `resources` / `resource_tags` 表、版本 CAS 与加密 payload；MySQL 使用同一存储契约和可选依赖；审计支持 `audit_path` 落盘并恢复哈希链。
- **两平面职责**：Storage 保存主数据、重要状态和槽位 CAS；Coordination 保存在途租约、心跳和唤醒。启动对账以活跃租约为准校正孤儿占用。
- **生命周期**：获取首次调用自动启动运行时；关闭会唤醒在途等待者、停止心跳与维护任务，并幂等释放资源。续约总寿命受 `started_at + max_lease_duration` 限制。
- **租约清理**：取消、注册失败、状态通知失败和交付失败都走唯一补偿路径；重复归还不重复扣槽，`force_revoke(token=...)` 只撤销指定租约。
- **查询与运维**：`rid` 是统一资源标识；非可分配态定向获取抛 `BadState`；占用中的更新、迁移和人工状态纠正按操作契约拒绝或等待。
- **验收不变量**：任意稳定检查点满足 `0 <= used_slots <= max_slots`；无幽灵租约；取消不悬挂等待者；重启后密文可解密、状态与 meta 保真；REST 脏请求不产生未处理的 500。

## 16. 备份与恢复

- `GET /backup` 按池导出 `config`、资源与租约快照；备份包含明文 payload，只允许受信调用方访问，并写入审计。
- 备份顶层 `format="purser-backup"`、`version=2`、`schema_version=2`；旧备份不兼容。
- `POST /restore` 支持 `conflict="skip"`（默认）和 `"overwrite"`；池不存在时按备份 `kind` 新建，同名不同 `kind` 跳过并报告错误。
- 租约快照不迁移，恢复后租约数为 0；`new/validating/active/full/draining/lost` 归一为 `IDLE`，`banned/quarantined/suspended/quota_exhausted/archived` 保留。
- 恢复使用目标部署的 `storage` / `coordination`；池配置中的 `schema_version` 会被剥离，顶层备份格式版本保留。
- 响应包含 `imported/updated/skipped/normalized/leases_ignored/errors[]`；单条失败不中断整体，支持 `Idempotency-Key` 重放。
- 控制台支持下载 JSON 和上传恢复，并明确提示备份含明文、租约不迁移。

## 17. 用量报表与批量验活任务

- `core/usage.py::UsageLedger` 由 `Purser(usage_ledger_size=50000)` 控制容量，使用有界 `deque`；`release` 与 `force_revoke` 记录消费者、目标站、结果、用量和槽位。
- `GET /reports/usage` 支持 `consumer/target/pool/kind` 分组、`since/until` 闭区间和行数上限；响应同时包含实时活跃租约与池负载快照。默认账本为进程内状态，重启清空；启用控制面 v2 时用量事实落 SQL `usage_facts` 表并按 `usage_rollups` 汇总。
- `import_validate="batch"` 把资源放入共享 `asyncio.Queue`，由有限 worker 消费；任务 id 复用 `batch_id`，同一任务再次导入会合并并累加计数。
- 任务视图包含 `total/done/pending/alive/failed/skipped/errors/operator/created_at/updated_at`；取消为协作式，未开始条目计 `skipped`，在途探测完成后收尾。
- 任务状态为 `running → cancelling → cancelled` 或 `running → completed`；终态取消幂等，终态任务与错误列表均有界。
- SSE 发布 `validate_job_started/finished`，取消写入 `cancel_validate_job` 审计；控制台展示报表和验活进度。

## 18. 资源列表排序

- `ResourcePool.query` 支持 `sort=id|health|recent` 与 `order=asc|desc`；自定义排序先过滤完整匹配集，再排序和分页。
- 默认 `sort=id&order=asc` 使用存储层快速分页；`health` 按 `resource.health.score`，`recent` 按 `last_used_at`，未使用资源视为 0。
- 同分或同时间时按 ID 升序稳定排序，保证翻页可重复。
- `GET /pools/{pool}/resources` 接受并回显 `sort` / `order`，非法值返回 422。
- 控制台提供默认、健康分升降序、最近使用和最久未用排序；切换排序回到第一页。
## 19. 边界测试与历史修复记录

以下为各轮边界测试与修复的历史记录，标识符已按当前命名更新。

等待者与恢复边界（`tests/test_boundary_concurrency_edges.py`）：等待任务被
外部取消时 `cancel_pending` 清扫句柄（修复 shield 导致 future 永久悬挂、
死等待者可能被派发租约的泄漏）、高优先级等待者越过 FIFO、并发 `validate`
不卡 `VALIDATING`、`top_up` 与 acquire 竞争后状态收敛、reaper 与 holder release
竞争、双 `force_revoke` 竞争、`LOST`/`VALIDATING` 陈旧资源重启后由
`lost_gc`/`validating_gc` 回收、key 文件损坏抛 `BadConfig`、key 轮换后旧密文
抛 `BadPayload`（decrypt 包装）、`use_limit<0`/`query(limit<0)` 拒绝；`EventBus`
溢出只逐出最旧且 `dropped` 计数修正为仅统计真实逐出。

运维边界（`tests/test_boundary_admin_edges.py`）：`move` 目标池撞 id
时拒绝而非静默覆盖（防数据丢失）、占用中的资源禁止 `set_state` 强改、
`ban` 先回收全部活租约再封禁（避免后续 release 触发非法迁移）、`reconfigure`
禁止改动 storage/coordination 两平面、`states=set()` 查询与全量等价、`CAPTCHA`
与 `TIMEOUT` 结果副作用、`NEW`/`SUSPENDED`/冷却 `next_available_at` 重启保真、
非 `id` 字段去重。修复：`set_state` 原先用 `NEW` 行触发预检，而转移表
`NEW` 行没有该事件，导致其从未对 `NEW` 资源生效（改为直接校验 `ADMIN_ALLOWED`）；
事件分发不再对裸协程用 `asyncio.wait_for`（Windows Proactor 下可冻结事件循环），
改用 `ensure_future + asyncio.wait(超时)` 并给 `stop()` 加 shield 与超时保护。

流式与容量边界（`tests/test_boundary_streaming_edges.py`）：`acquire_many` 不再
把请求的 `slots` 强制改 1（按槽位批量、原子回滚不泄漏）、混合槽位等待者不会因
“暂缺 2 槽”的大请求饿死 1 槽小请求、`slots` 超出池容量时超时抛 `PoolExhausted`
而非挂起、`query(limit=0)` 跨后端返回空且 `counts` 总数与全量查询一致、导入覆盖
保留配额/用量状态并更新 payload、`lease_ttl=NaN/Inf` 与负 `heartbeat_interval`
配置被拒绝、`release(outcome=字符串)` 前置拒绝且不触碰槽位、归还后续约返回 False。
修复：`EventBus.history()` 原先读分发队列（事件一经分发即被 popleft，SSE 游标
续传无法获取已分发事件），现改为独立的有界环形历史缓冲，回放不随分发消失；
`acquire_many` 移除 `basis.slots = 1`；`config` 对时间参数做有限/非负校验。

生命周期边界（`tests/test_boundary_lifecycle_edges.py`）：`ResourcePool.close()`
现在把公平队列里的在途 `_WaitHandle` 立即以 `PoolExhausted` 唤醒（此前在途
等待者要睡到各自 timeout，池关闭后调用方仍会被卡住）、`on_expire` 抛错不阻断
reaper 继续回收其它过期租约、并发重复执行 `quarantine_gc` 幂等且不损坏状态、
`allow_duplicate=True` 时同一消费者可合法持有同一共享资源的第二份租约并在归还
后槽位归零。

插件钩子与基础设施（`tests/test_boundary_hooks_edges.py`、`test_scheduler.py`）：
`on_release`/`on_state_changed` 现在覆盖获取、归还、进入 `VALIDATING` 等核心
迁移（新增 `_notify_state_changed` 统一分发；`_apply_state` 复用）。修复
`memory` 后端因 `get` 返回活对象、`transition_acquire` 原地变更导致 old/new state
被别名成同一值而产生的假观察/缺失观察——迁移前先快照旧状态。钩子抛错由
`on_error` 承接且不破坏主流程；新增适配器注册表、`Metrics` 快照/渲染、
`IdempotencyStore` TTL、`SecretCodec` 环境密钥/key 文件复用、`PeriodicScheduler`
run/stop/remove/失败隔离等直接单测。流式补充：并发导入同批去重后仅剩一行、
`force_revoke` 清消费者持有且被撤销者进入 `F5` 冷却、迁移后可从目标池直接获取。

配置生效与杂项（`tests/test_boundary_misc_edges.py`）：`max_lease_duration`
此前定义在配置里但 `_renew` 从未使用（续约可无限延长），现改为续约到期时间
封顶 `started_at + max_lease_duration`，总寿命用尽即拒续，heartbeat 停跳并由
reaper 回收；`maintenance_enabled=True` 的启动态池在真实 reaper 循环下自动回收
过期租约（端到端）；`recall` 的 `retire/requalify/isolate` 三种动作；
`Resource.next_usable_at` 对 `next_available_at/expires_at/quarantine_until/
cooldown:{consumer}` 取最大合并且消费者级冷却互不影响；serde 编解码往返、
审计分页取最新 N 条、`Purser.start()` 幂等与双 close。

收敛期锁定（`tests/test_boundary_final_edges.py`）：`_on_lease_lost` 在心跳放弃
租约时同时注销 `LeaseManager` 跟踪（此前非过期 lost 租约残留在 `_leases`，
`stats.active_leases` 虚高且无人回收——修复）；`force_revoke` 对 `DRAINING` 资源
直接归档且槽位归零；`query(tags=frozenset())` 与全量等价；`EventBus` 在
stop 后 publish 再 start 会排空积压并恢复投递；`Metrics` 直方图按 1 万条封顶；
`SecretCodec` 支持 16/24/32 字节密钥往返；`ProxyAdapter.validate` 的 2/3 多数派
与存活探针最低延迟；内存态同一 `Purser` 可完成 close→start 整周期重启。

确定性混沌风暴（`tests/test_chaos_storm.py`）：固定种子复现的故障雨云——
九类操作随机交错、协调端 `register_lease`/`renew_lease` 约 5% 概率抛错，每步
校验槽位 `0 <= used <= max_slots`、状态属于 12 态枚举，静默后协调端零活性租约；
跨 churn 冷重启对账验证主数据与 payload 保真、闲置占用槽位归零；三实例共享
sqlite+redis 并发乱序获取/归还不超卖，结束时全部归还。这些用例固定种子、
顺序执行，保证可复现。

真多进程与 REST 模糊（`tests/test_multiprocess_stress.py`、
`tests/test_api_fuzz.py`）：三个独立 OS 进程共享同一 SQLite 文件、各自内存
协调，靠存储层版本 CAS 在并发获取/归还下不超卖；运行暴露 SQLite 写锁竞争下
`transition_release` 偶发 `database is locked` 导致槽位残留——`SqliteStorage`
写路径新增锁冲突短重试（最多 3 次、退避间隔递增）。REST 模糊风暴用固定种子
产生 250 步脏请求（null/类型错/越界/unicode），断言永不 500 且运行后槽位与
状态不变量成立；据此修复 6 处真实 500：重复建池 `PoolExists`、动作端点
`BadState`、强制撤销/删除/释放/整池退役的 `PurserError` 未捕获，以及
`slots:null`、`tags` 非列表、`records` 非列表、建池 `config` 脏类型的类型错误
（统一映射为 409/422）。

生命周期旋钮与 UI 契约（`tests/test_boundary_lifecycle_knobs.py`、
`tests/test_ui_contract.py`）：`expires_in` 绝对过期此前完全不可用——
`Resource.next_usable_at` 把 `expires_at` 并入“最早可用时间”的取最大集合，
等于把到期时刻当成冷却起点，任何带 `expires_in` 的资源终身无法获取（修复为
仅由分配过滤层的 `expires_at <= now` 检查触发 `_on_expiration`）；正点后转
`SUSPENDED`（`expire_policy=quota` 则转 `QUOTA_EXHAUSTED`）并可恢复。另锁定
`target_quota` 按站点额度消耗至耗尽并 `top_up` 恢复、`cooldown_consumer_only`
消费者级冷却互不影响；UI 控制台静态契约校验 `GET /` 返回 HTML 且 JS 引用的
全部端点（池/资源/租约/事件）在路由表中存在。

收尾锁定（`tests/test_boundary_misc2_edges.py`）：`required_tag` 硬约束按标签排除
并正确命中；`affinity` 获取后记录并归一化到 `[0,1]`；`schedule_window` 跨夜窗口
（22:00-06:00）在夜间开放、白昼关闭，普通窗口与不设窗口均正确；`pool.generate()`
走 `on_import` 得到 `IDLE`；`force_revoke(token=...)` 只回收共享资源上的指定
租约、其余保留；`SecretCodec` 支持 base64 环境变量密钥。

收尾锁定（`tests/test_boundary_pourover.py`）：`parse_endpoint` 的带协议/纯
host:port/裸 host 解析；ARCHIVED 资源重复导入被跳过且原行 payload 不动；
`ignore_cooldown` 可绕过消费者级冷却；`HealthStats.degraded` 阈值与
`Quota.consume/top_up/reset_daily` 边界（超限拒绝、扣减下限 0、未来重置不
触发）；`/metrics` 返回 Prometheus 文本；修复开放模式“半开放”问题——
`_role` 在未配置任何 key 时由 `public` 改为视同 `admin`，`include_secrets`
在开放模式下真实返回明文，与“未配置密钥则开放访问”的文档语义一致。

## 20. 备份 / 恢复落地（2026-11-07）

O5/F2 从“仅有协议”补齐为实现：

- `GET /backup`：按池导出 `config`（`PoolConfig.to_dict()`）、资源
  （`Resource.to_dict()`，剔除存储侧 `leases`）与池级活动租约摘要；内容含明文
  密钥，路由层强制 `admin`（只读 403、无密钥 401）。备份写 `pool="*"` 审计。
- `POST /restore`：`conflict="skip"`（默认，已存在跳过）或 `"overwrite"`
  （覆盖字段、保留 `created_at`）；池不存在按备份 `kind` 新建，同名不同
  `kind` 报错跳过；写入沿用 O4 的 CAS/幂等语义。
- **租约不回放**：恢复结果租约数为 0；占用态（`new/validating/active/full/
  draining/lost`）归一为 `IDLE`，`banned/quarantined/suspended/
  quota_exhausted/archived` 保留；`banned` 等状态不因恢复被误放行。
- **部署边界**：`storage` / `coordination` / `schema_version` 从备份配置中剥离，
  恢复目标使用当前部署的存储与协调面，避免跨部署串后端。
- 每个池写 `restore` 审计；响应含 `imported/updated/skipped/normalized/
  leases_ignored/errors[]`，单条失败不中断；支持 `Idempotency-Key` 重放。
- 控制台“备份”弹窗支持下载 JSON、选择 `skip/overwrite` 上传恢复，并提示
  “备份含明文密钥”与“租约不迁移”。
- 测试（`tests/test_api.py::test_backup_restore_roundtrip`）覆盖：鉴权、往返、
  状态归一、密钥/标签/配额/互斥组保真、池配置权重、租约忽略、skip/overwrite、
  幂等重放、坏格式 422、审计。

## 21. 用量报表与批量验活任务落地（2026-11-07）

R1 / V2 从“路由草案”补齐为实现与测试：

- **用量账本（R1）**：新增 `core/usage.py::UsageLedger`，容量由
  `Purser(usage_ledger_size=50000)` 配置，`deque(maxlen)` 满后淘汰最旧；每次
  `release` 与 `force_revoke` 记一行（消费者/目标站/结果/用量/槽位），
  `force_revoke` 记 `preempted`、`used=0`。
- **报表聚合（R1）**：`GET /reports/usage` 支持 `consumer/target/pool/kind`
  分组、`since/until` 闭区间、单池过滤与行数上限（REST 1..500，core 默认 20）；
  历史分组之外附带实时 `active` 租约分组与 `pools` 负载快照（总数/状态分布/
  可分配/在租/等待/平均健康）。只读密钥可读，坏分组/负区间/超限 422，
  未知池 404。账本是进程内状态，重启清空，`window.retained/capacity`
  用于判断报表覆盖范围。
- **批量验活任务（V2）**：`import_validate="batch"` 不再每条 `_spawn` 一个
  后台任务，而是把资源放入共享 `asyncio.Queue`，由
  `min(validate_concurrency, 批大小)` 个 worker 消费；任务 id 复用导入
  `batch_id`，同一任务运行时再次导入会并入队列并累加 `total`。
- **进度与取消（V2）**：任务视图含 `total/done/pending/alive/failed/skipped/
  errors/operator/created_at/updated_at`；取消是协作式的——队列中未开始的
  条目直接计 `skipped`，在途探测完成后才收尾，`running → cancelling →
  cancelled`，正常结束 `running → completed`；对终态任务取消是幂等空操作。
  终态任务最多保留 100 个，`errors` 最多 100 条。SSE 发布
  `validate_job_started/finished`，取消写 `cancel_validate_job` 审计。
- **控制台**：新增“报表”弹窗（窗口/分组/池筛选，历史分组 + 实时活跃 + 池负载）
  与批次行的“验活进度”弹窗（2s 轮询、进度条、取消按钮，任务结束时自动停止）。
- **测试**：`tests/test_api.py` 覆盖报表聚合/过滤/错误码/只读权限/实时快照，
  以及批量任务的完成计数、列表/单条、404、协作式取消（有界并发下 `skipped>0`）、
  终态幂等取消、审计与鉴权；`tests/test_ui_contract.py` 覆盖新 DOM 标记、
  路由注册与弹窗消费的响应字段。

## 22. 资源列表排序落地（2026-11-07）

补上审计中唯一还缺的“资源列表排序”能力：

- **查询层**：`ResourcePool.query` 新增 `sort`（`id`/`health`/`recent`）与
  `order`（`asc`/`desc`）。带排序时走 `_search_resources` 的扫描路径，先过滤
  全量匹配集、排序后再切 `offset/limit`，避免“先分页后排序”的错页；默认
  `sort=id&order=asc` 仍走存储层快速分页路径。`health` 读 `resource.health.score`，
  `recent` 读 `last_used_at`（从未使用视为 0）。稳定排序保证同分同时间时始终
  按 ID 升序，翻页可重复。
- **REST**：`GET /pools/{pool}/resources` 接受 `sort`/`order`，非法值 422，
  响应回显生效的 `sort`/`order`。
- **控制台**：资源筛选行新增排序下拉（默认顺序 / 健康分 高→低 / 低→高 /
  最近使用 / 最久未用），变更即重置到第一页并带入查询串。
- **测试**：`tests/test_api.py` 覆盖健康分排序（上下行、稳定 tiebreak、排序先于
  分页）、`last_used_at` 驱动的最近使用排序、`id desc`、默认回显与 422；
  UI 契约新增 `fSort` 与 `qs.set("sort"` 标记。
