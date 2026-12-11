# 更新日志

本项目遵循 [Keep a Changelog](https://keepachangelog.com/zh-CN/1.1.0/) 与
[语义化版本](https://semver.org/lang/zh-CN/)。

## [未发布]

### 变更（不兼容）

- 门面语法统一由前缀决定：不带 `Sync` 的门面（`Purser` / `ThreadPurser` / `ProcessPurser` / `HttpPurser`）的管理方法 `register_adapter`、`create_pool`、`ensure_pool`、`get_pool`、`pool_names` 现在全部是协程，调用处必须 `await`；`SyncPurser` / `SyncProcessPurser` / `SyncHttpPurser` 保持阻塞。只读属性（`pools`、`started` 等）不受影响。
- `ThreadPurser` 不再交出阻塞的 `SyncLease`，改为新导出的 `ThreadLease`：生命周期方法（`mark_used` / `expired` / `renew` / `release` / `ban`）与数据面一样为协程，内部经 `asyncio.to_thread` 落到内核线程。`ThreadPurser` 的管理面也同步改为协程。
- 删除 `EmbeddedPurser` 别名：顶层只导出 `Purser`，它本身就是运行在当前事件循环的内嵌异步门面。
- 新增 `SyncThreadPurser`（`SyncPurser` 的子类，`ThreadPurser` 的阻塞视图，行为一致），用于门面命名成对：`Purser`↔`SyncPurser`、`ThreadPurser`↔`SyncThreadPurser`、`ProcessPurser`↔`SyncProcessPurser`、`HttpPurser`↔`SyncHttpPurser`。`ThreadPurser` 默认拥有的内核改为 `SyncThreadPurser`。
- 异步门面的租约生命周期方法统一为协程：`mark_used()` / `expired()` 与 `renew()` / `release()` 一样使用 `await`；同步门面的同名方法保持阻塞，属性读写不受影响。`RemoteLease` 相应改为异步 `expired()` / `mark_used()`；`SyncHttpLease` 显式转发这两个方法，避免经 `__getattr__` 泄漏协程。
- `LeaseView` 收窄为纯只读属性协议，不再声明 `expired()` / `mark_used()`：生命周期方法签名随门面而异，不应由只读视图约束。

### 新增

- 租约新增 `ban(reason=..., operator="system")`：以 `UsageOutcome.BANNED` 归还租约、把资源转为 `BANNED`，并撤销该资源上其他仍存活的租约。归还保持幂等，`release()` 之后再 `ban()` 仍会退役资源；资源已经是 `BANNED` / `ARCHIVED` 时返回 `False`。`Lease`、`StatelessLease`、`RemoteLease`、`SyncLease`、`SyncRemoteLease` 与池入口 `pool.ban(lease, ...)` 均提供。HTTP 租约仍不支持租约级封禁（抛 `NotImplementedError`，改用 `pool.admin.ban`）。
- 本地调度新增 `ban` RPC：`LocalSchedulerClient.ban()`；worker 侧 token 已丢失时按 `rid` 退役资源并保持幂等。
- `ThreadPool` 补齐只读目录与批量数据面：`get` / `require` / `query` / `count_matching` / `counts` / `leases` / `lease_by_token` / `acquire_many` / `release_consumer`，与 `ResourcePool` 同名同语义；`acquire_many` 返回新导出的 `ThreadBatchLease`（`release_all()` 为协程）。
- `ThreadPurser` / `ThreadPool` 的阻塞调用改由专属 `ThreadPoolExecutor`（`purser-thread`）承接，长时间等待的 `acquire` / `release` 不再占用 asyncio 默认执行器。
- 本地调度服务端的 token 查询改走 `ResourcePool.lease_by_token()`（本地租约优先），不再每次遍历协调平面。

### 修复

- serve 循环改为事件驱动：空闲时等待入队唤醒（0.5 秒兜底），有等待者时保持 0.1 秒节拍；新等待者入队后立即得到一次服务轮，不再固定轮询。
- 远程租约响应复用资源快照：调度端返回 `resource` 时省略重复的 `payload`（wire 体积约减半），客户端在只含 resource 的响应中从其 payload 回填；`SyncLease.payload` 改为首次读取时快照。
- `SyncLease` 的 resource 仍在获取时完成快照：不可复制的资源在 acquire 阶段失败并触发补偿，而不是在首次属性读取时抛出。
- `ThreadPurser` 的 `_LoopProxy` 方法解析结果缓存在实例上，只有属性读取仍按次往返。
- worker 门面缓存 `_WORKER_INSTANCES` 设 64 上限：关闭的句柄自动清理，超限按插入序淘汰并告警；进程结束仍应调用 `close_worker()` 显式关闭。

- `pool.close()` 与进行中的 `acquire()` 竞态：关闭开始时先把池标记为关闭，入队前的分配/计数阶段计入在途分配，关闭方在拆除存储前等待其结束；未入队就被关闭的调用统一抛 `PoolExhausted`。此前这类调用可能读到已关闭的 SQLite 连接（`sqlite3.ProgrammingError`），或在 `fail_all` 之后才入队而空等到自身超时。指定资源的 `rid=` 获取同样在每轮读取前检查关闭状态。

## [0.9.1] - 2026-12-10

### 变更（不兼容）

- `use_limit` 语义改为「最多成功使用 N 次」：`lease.mark_used(n)` 在自增**之前**检查，
  会超过上限的调用抛 `LeaseLimitReached` 且不改变 `used`；`n>1` 为全有或全无。调用方
  无论先计数还是先干活，都能完整完成 N 次使用，边界不再依赖调用顺序。
- 续约门禁从 `used >= use_limit` 放宽为 `used > use_limit`：用满 N 次的租约仍可续约
  保活，由第 N+1 次 `mark_used` 触发轮换；`use_limit=0` 保留「获取成功、不可使用、
  续约直接拒绝」的用尽语义。
- 资源级 `usage_quota`（跨租约累计、归还达到配额转冷却）不变；两层边界现在一致：
  第 N 次使用成功，第 N+1 次被拒。

## [0.9.0] - 2026-12-10

### 变更（不兼容）

- `RemoteLease.renew()` / `release()` 改为 `async`，与 `RemotePool` 同范式：异步 worker 直接
  `await lease.release()`，阻塞 IPC 往返由租约内部转线程，不再由池在归还时代为包装。
- 新增 `SyncRemoteLease`（`purser.local`）：`SyncRemotePool`、`SyncProcessPurser` 与
  `LocalSchedulerClient.acquire()` 返回该阻塞租约，`renew()` / `release()` / `with` 均为同步
  调用。异步门面不再交出阻塞租约，同步门面不再交出可等待租约，调用点无需 `_maybe_await`。

### 新增

- 租约新增本地计数 `mark_used(n=1)`：在所有租约实现上本地累计 `used` 并返回新值；达到
  `use_limit` 时抛 `LeaseLimitReached`，该次计数保留并随归还上报。`LeaseView` 协议收录该方法，
  `SyncLease` 在循环线程上写回权威租约。

- `StatelessLease`：`acquire_mode="stateless"` 的 `acquire()` / `lease()` /
  `acquire_many()` 返回该 `Lease` 子类（`tracked=False`），`acquire_mode="lease"`
  仍返回 `Lease`（`tracked=True`）。两者字段与方法一致；`StatelessLease` 的
  `renew()` 只刷新本地 `expires_at` / `heartbeat_at` 并触发 `on_renew`，`release()`
  只上报用量与健康反馈且幂等，不写协调层。`LeaseView`、`SyncLease`、
  `RemoteLease`、`HttpLease` 与 REST 租约视图同步暴露 `tracked`。

- `ProcessPurser.worker(address)` / `SyncProcessPurser.worker(address)`：进程级缓存的 attach
  门面。同一进程内对同一地址只建一条连接、一组池句柄：首个任务建连并缓存，后续任务直接复用，
  worker 侧不再需要 initializer 或模块全局变量。`SchedulerAddress` 可随任务参数跨进程传递，
  也可经 `ps.env()` 发布后零参调用；缓存按 PID 与 `resource_types` 区分，fork 子进程不会复用
  父进程连接。`close_worker()`（异步 `await ProcessPurser.close_worker()`）在进程结束时统一
  关闭；`attach()` / `address=` 保留用于需要独立连接句柄的场景。

### 新增

- 租约自带生命周期方法：嵌入式 `Lease`（含 `StatelessLease`）新增 `await lease.renew()` /
  `await lease.release(...)`，`SyncLease` 提供同名阻塞方法；内部绑定所属池，未绑定的裸租约
  显式抛 `RuntimeError`。`RemoteLease.from_dict()` 与公开的 `resource_from_dict()` 取代
  `_resource_from_dict`，`LocalSchedulerClient.resource_class(kind)` 取代私有类型表访问。
- `Resource.update(**typed_fields)`：批量写入类型化 payload 并执行 `coerce`，未知字段抛
  `TypeError`；`dataclasses.replace(..., payload=...)` 与类型化字段冲突时改为明确报错。
- `ResourceMeta` 覆盖全部系统键：调度键（`priority` / `preference` / `group`）与生命周期键
  （时间戳、原因、`top_ups` 等）都有类型化属性；新增 `scheduling_meta` / `lifecycle_meta`
  / `user_meta` 三个命名空间视图。
- `purser.types` 收拢配置枚举、报表视图、协议与 bundle 形状；`purser.backends` 公开内置
  存储与协调后端。
- 类型化池：`ResourcePool`、`Lease`、`StatelessLease`、`BatchLease` 泛型化；
  `Purser.create_pool()` / `ensure_pool()` 接受适配器类，返回 `ResourcePool[ResourceT]`，
  `lease.resource` 的自定义字段可直接补全，无需断言或转换。该 kind 尚未注册时按传入的类
  实例化并注册；传 kind 字符串仍返回 `ResourcePool[Any]`，供完全动态的场景使用。
  `get()` / `require()` / `query()` 同样返回 `ResourceT`。同步门面沿用同一绑定：
  `SyncPurser` / `ThreadPurser` 的 `create_pool()` / `ensure_pool()` 返回类型化的
  `SyncPool[ResourceT]` / `ThreadPool[ResourceT]`；`ProcessPurser` / `SyncProcessPurser`
  传入适配器类时向调度进程隐式注册，并返回 `RemotePool[ResourceT]` /
  `SyncRemotePool[ResourceT]`。
  `Lease.resource` 注解为非可选：acquire 路径总会水化快照，读取 `lease.resource.host`
  不再要求 None 检查。
- `AcquireRequest(tags=...)` 接受任意字符串可迭代（`list` / `tuple` / `set` / `frozenset`），
  字段仍归一为 `frozenset`；传入单个 `str` 依旧抛 `TypeError`。

### 变更（破坏性）

- 顶层 `purser.__all__` 从 122 项压缩到 38 项主路径；`from purser import PoolStats` 等旧
  属性仍可导入，但不再出现在 `import *` 与文档导入面；次要类型改用 `purser.types` /
  `purser.backends` / `purser.errors`。
- 删除 `ResourcePool._consumer_holds` / `ResourcePool._affinity` migration aliases；请改用
  `pool.leases()`、公开目录方法与 `pool.stats()`。
- `dataclasses.replace(resource, payload={...})` 不再静默忽略类型化键，冲突时抛
  `ValueError`；整体替换 payload 请用 `copy_with(payload=...)`。

### 修复

- 临时密钥 warning 收窄：仅在敏感字段首次实际加密时记录一次。`Purser` 构造、
  无敏感字段或内存存储的场景不再误报。
- 等待队列非空（或有 serve 批次在途）时，新请求不再走内联分配，统一入队由
  FIFO serve 循环发放，避免队首等待者被持续到来的新请求反复截胡直到超时。
- control-plane 协议探测按池缓存：v1 池在 0.5s 内（与生命周期 cutover 轮询同窗口）
  复用“未迁移”结论，`enable_control_plane()` 成功后立即失效；v2 结论永久缓存
  （cutover 单向）。acquire / release / serve 不再逐次查询 `pool_bindings`，
  sqlite 后端下单轮同步 acquire 的存储往返约减少三分之一。
- 默认协调路径（`protocol_version=1`）池启动时若协调层存在其他实例的存活租约，
  输出告警：该路径把存储占用与协调层租约分两次写入，启动对账可能清零另一实例在途
  acquire 的槽位，只有每个存储分片单一存活写实例时才安全；多写场景应排空后调用
  `enable_control_plane(backfill=True)` 迁移控制面。

## [0.8.0] - 2026-12-09

### 变更（破坏性）

- `ResourceAdapter` 与 `Resource` 强制成对绑定，`kind` 以资源类为唯一真源：
  - `kind` 只写在 `Resource` 子类的 dataclass 字段默认值上（`kind: str = "x"`）；
    适配器类体声明 `kind`、`resource_class` 缺失或指向非 `Resource` 子类/未声明
    `kind` 的类，均在类创建时抛 `BadConfig`。
  - `adapter.kind` 变为只读派生值（类级与实例级都可读，不能赋值）；类型化
    `Resource` 实例构造或 `copy_with(kind=...)` 与类声明不一致时抛 `ValueError`。
  - `hydrate()` 忽略存储行上的 `kind`，以适配器绑定的类型重建；dict 导入路径对
    `generate()` 的返回值强制经过 `adopt()`。
  - 同一注册表内一个 `kind` 不能对应两个 `Resource` 类；`register_adapter` 在已有
    同 kind 池时抛 `BadConfig` 并列出池名（先删池再注册）；`ensure_pool` 对已存在
    池校验 kind 一致。
  - `PoolConfig.kind` 进入不可变字段，`reconfigure(kind=...)` 与 PATCH kind 均拒绝。
  - `ProcessPurser` 自有模式由已注册适配器与默认目录派生 `resource_types`，显式
    映射冲突报错；attach 模式仍使用显式映射。
- 资源标识参数与字段统一从 `resource_id` 改为 `rid`，不保留兼容；Python API、REST、UI、
  本地 IPC、Redis 租约序列化、备份文档、测试和文档同步更新。本地 IPC 协议升至 2，
  备份 `version` / `schema_version` 当前值为 2。升级时需清空旧协调层租约与幂等缓存，
  旧备份不再兼容。
- 删除没有实际迁移能力的 `PoolConfig.schema_version`；备份顶层 `schema_version` 保留。
- 移除 `serve` 以外的运维子命令：`status` / `ls` / `lease` / `release` / `import` /
  `events` 与资源动作命令全部删除；日常管理改用 Web 控制台，自动化直接调用 REST API。
  启动入口统一为 `purser.launcher`，`purser serve` 行为不变。
- 公共方法命名收敛，不保留兼容别名：
  - `import_resources` → `upsert`（按 `dedup_key` 新增或更新）；`ImportReport` /
    `ImportValidate` / `import_validate` / 事件 `import_finished` 等导入域词汇不变；
  - `get_pool_names()` → `pool_names()`，与 `LocalScheduler.pool_names()` 统一；
  - `pool.admin` 的 `admin_set_state` / `restore_resource` / `update_resource` /
    `switch_resource` / `move_resource` 改为 `set_state` / `restore` / `update` /
    `switch` / `move`；审计动作同步改为 `set_state` / `update` / `move`
    （`restore`、`switch` 原本已用短名）；
  - 本地 IPC 的 `import` op 改为 `upsert`（沿用本次 IPC v2，不额外升版本）。
- 运维与生命周期方法进一步收敛，不保留别名：
  - `pool.admin.validate_now` / `run_maintenance` / `recall_batch` 改为
    `validate` / `maintain` / `recall`；本地 IPC 白名单同步更新，REST 路径与
    handler 名不变；
  - `Purser.restore_backup` / `SyncPurser.restore_backup` 改为 `restore`，与
    `backup()` 成对；
  - `RemotePool.refresh_info` 改为 `refresh`；`Purser.bundle_gc` /
    `SyncPurser.bundle_gc` 改为 `gc_bundles`（`bundle_gc_interval` 配置键不变）。
- 移除 0.6.0 承诺“保留一个发布周期”的弃用别名：`LeaseRevokedError` /
  `LeaseLostError`、`purser.register`、`Resource.next_usable_at`；访问旧名现在
  直接抛 `AttributeError`。
- 统计字段与异常命名校正：
  - `PoolStats` 与 `UsageReport.pools` 的 `allocatable` 改为 `open`，值仍为
    `idle` + `active` 资源数；单个资源能否真正获取以 `Resource.allocatable`
    的槽位检查为准。REST 示例、UI 标签、示例代码与测试同步更新；
  - `ConfigError` 改为 `BadConfig`，与 `BadState` / `BadPayload` 构词一致；
    异常 `code` 仍为 `config_error`，`IsolationConflict` 的继承关系不变。

### 新增

- `SyncProcessPurser`（阻塞版进程门面）：与 `ProcessPurser` 同一套 owned / attach 语义，
  `ensure_pool` 返回 `SyncRemotePool`；`ProcessPurser.attach()` /
  `SyncProcessPurser.attach()` 从 `PURSER_LOCAL_SCHEDULER` 读取地址。worker 侧统一先
  attach Purser、再 `ensure_pool` / `get_pool` 获取池；`connect` / `connect_sync` 作为
  单池快捷方式保留。
- `PoolConfig.event_queue_size` 现在控制每个池独立的事件队列与历史容量；池事件同步镜像到
  进程级 `ps.bus`，跨池订阅保持可用。

### 修复

- 资源 `schedule_window` 改为按所属池的 `PoolConfig.timezone` 判断，与周期配额日重置统一；跨时区部署、跨夜窗口和夏令时切换不再依赖宿主机本地时区。
- 续约对过期租约抛 `LeaseExpired`，对强制撤销租约抛 `LeaseRevoked`；获取时配额耗尽抛
  `QuotaExceeded`。
- `Purser.close()` 关闭通过 `redis_url` 内部创建的 Redis 幂等客户端，不关闭调用方注入的
  `redis_client`。
- 获取租约的取消补偿统一为单次归还，覆盖状态通知、协调注册和适配器回调阶段，避免重复
  扣槽或泄漏槽位。
- Redis 租约注册改为单次 Lua 原子写入，TTL 改为逐 token 的过期标记，短租约到期不再删除
  同一资源上的长租约。
- Bundle 公平配额检查与 marker 占位改为原子操作，拒绝重复 `bundle_id`，且失败清理不会
  删除其他请求的 marker。reservation 增加获取代际 owner，后续写入、确认、保活和释放均校验
  所有权；远程 admission 提交后取消也会清理本次 marker。
- Redis 共享幂等键支持跨实例租约重放；首次并发同键请求通过分布式占位防止重复获取，冲突
  请求明确报错。占位在慢获取期间自动续期，取消后可恢复远程提交结果并释放；缓存写入失败或
  取消会归还已取得租约，同进程等待者不会悬挂。
- 跨实例重放以协调端租约为准，并在重放实例注册本地心跳；外国实例撤销后不会重放陈旧 token。
- Redis 续约改为单次 Lua 原子更新，保留并发用量与结果，且不会缩短已有到期时间或复活已释放
  token。

### 打包与依赖

- 分发名改为 `pypurser`（导入名仍为 `purser`）。发布到 PyPI 的包只依赖
  `cryptography`（密文字段）与 Windows 下的 `tzdata`，不再提供 `server` / `cli` /
  `mysql` / `dev` 等 extras：其余所需库由使用者按需自行安装，未安装且未使用时不受影响。
- 服务端仅按需安装 `fastapi` / `uvicorn`；HTTP 门面按需安装 `httpx`。
- 开发与文档依赖改为 `requirements-dev.txt` / `requirements-docs.txt`。

## [0.7.0] - 2026-11-29

### 变更（破坏性）

- HTTP 服务未配置任何 API Key 时，不再对任意连接授予匿名 admin：仅 TCP 对端为
  `127.0.0.1` / `::1` 的连接保留匿名 admin，非回环连接返回 `401`。配置任一密钥后
  全部业务路由必须鉴权；本机无效 Bearer token 也不会回退匿名。仅 `/healthz`、
  `/readyz` 始终公开，`/metrics`、OpenAPI 和控制台静态页同样受保护。
- 监听非回环地址且未配置密钥时仍允许启动，但输出醒目警告。原来依赖匿名远程管理
  的部署必须配置 `PURSER_API_KEY`，或把调用限制在本机。

### 新增

- 可选 `purser[http]` 依赖与 `HttpPurser` / `SyncHttpPurser` / `HttpPool` /
  `SyncHttpPool` / `HttpLease` / `SyncHttpLease` 门面；支持事件迭代器与回调、
  游标续读、保守重试、自动幂等键和服务端续约。
- REST 补齐 ensure、generate、独立 Bundle 释放/GC、`apply_defaults`、
  `switch_resource`、全局事件、acquire `affinity` 和 release `latency_ms`。
- REST 错误响应保留 `detail`，新增稳定 `code` / `retryable`；HTTP 客户端据此重建
  公共 `PurserError` 子类。

## [0.6.0] - 2026-11-26

本次发布把一批运维方法收进 `pool.admin`，导入默认改为 `auto`，并让租约首次调用自动启动运行时。

### 变更（破坏性）

- 池对象的 18 个运维方法（`validate_now` / `ban` / `unban` / `suspend` / `resume` /
  `top_up` / `drain` / `cancel_drain` / `restore_resource` / `admin_set_state` /
  `force_revoke` / `update_resource` / `switch_resource` / `move_resource` /
  `recall_batch` / `run_maintenance` / `apply_defaults` / `validate_check`）统一移入
  `pool.admin` 命名空间：`pool.ban(...)` → `pool.admin.ban(...)`；调度进程 IPC 白名单
  与 REST 同步拆分，数据面保持精简。`ThreadPurser` / `RemotePool` 同样仅保留
  `admin.ban` / `admin.unban`。
- `PoolConfig.import_validate` 默认值 `batch` → `auto`：≤10 条记录导入时同步验活
  （返回即可分配），更多记录自动转后台验活任务。显式传 `none` / `on_import` /
  `batch` 的行为不变。
- 异常统一去掉 `Error` 后缀：`LeaseRevokedError` → `LeaseRevoked`，
  `LeaseLostError` → `LeaseLost`；旧名保留一个发布周期，访问时抛
  `DeprecationWarning`。
- `Resource.next_usable_at()` → `Resource.usable_at()`；旧名同样以
  `DeprecationWarning` 过渡。
- 池与门面方法的资源标识参数统一为 `resource_id`（原 `rid`）；位置参数不变，
  按关键字传参的调用需要改名。
- 适配器装饰器 `purser.register` → `purser.register_default_adapter`，避免与
  `register_adapter` / `register_allocator` 的泛名混淆；旧名保留弃用警告。
- `SchedulerProtocolError` / `SchedulerTimeout` / `SchedulerUnavailable`
  进入顶层导出。

### 新增

- `acquire()` / `lease()` / `acquire_many()` 首次调用自动启动运行时，不再要求先
  `await ps.start()`；`close()` 之后的运行时操作仍抛 `NotStarted`（同进程不支持
  重启）。并发首启由内部锁串行化。
- `RemotePool` 补齐只读目录面：`kind` / `profile` / `refresh_info` / `get` /
  `require` / `query` / `count_matching` / `counts` / `batches` / `leases` /
  `describe`，门面能力矩阵写入 `docs/guides/facades.md`。
- `acquire_many` 不再改写调用方传入的请求对象；`n` / `n_min` / `mode` 在
  入口处校验并给出可读错误。

### 修复

- `import_validate="on_import"`（含默认 `auto` 的小批量路径）在资源处于
  `QUOTA_EXHAUSTED` / `SUSPENDED` 等不可验活状态时，不再让单条记录的
  `BadState` 中断整次导入：与后台任务一致，按记录记入 `report.validation`
  （`alive=false`、`action="revalidate"`），状态保持不变。
- 调度进程池调用的 IPC 白名单补齐 `restore_resource`，修复跨进程恢复归档资源
  时的方法名缺口。
- `ProcessPurser.delete_pool` 的 `operator` 现在真正透传到调度进程。
- `import_validate` / `acquire_many(mode=...)` 的非法取值在入口抛出
  `ConfigError`，不再静默回退到默认行为。

### 文档

- README 黄金路径重写（kwargs 风格、默认导入即验活、`pool.admin` 命名空间示例），
  quickstart / 门面 / 导入与验活 / 配置参考同步 auto 默认与自动启动行为。
- 公开门面方法补齐一行式 docstring，`tests/test_public_docstrings.py` 以 AST
  扫描全部包内 docstring，禁止内部设计编号回流。

## [0.5.0] - 2026-11-25

本次发布补齐工程闭环：失败语义、覆盖率门禁、供应链与文档发布。

### 变更

- Python 支持范围扩到 3.14（3.10 下限保持不变），CI 矩阵与 classifier 同步。
- CI 覆盖率门禁升级为 Line+Branch 90%，并把 spawn 子进程（`local/server.py`）
  纳入计量；覆盖率报告作为 artifact 上传。
- 文档站发布到 GitHub Pages（`docs.yml`），新增版本与弃用政策页。
- 发布流程校验 tag 与包版本一致，并按 CHANGELOG 小节自动创建 GitHub Release。
- 新增 dependabot、pip-audit、CodeQL 与每周定时 CI。

### 修复

- 密钥文件存在但不可读、损坏或不可写时立即抛 `ConfigError`，不再静默换钥导致
  既有密文永久不可解；临时密钥生成时记录 warning。
- `acquire_many` 回滚释放失败、bundle 成员释放/GC 失败、MySQL 关闭失败不再静默。
- pytest 增加超时保护；等待类测试改用条件等待，减少固定 sleep。

### 工程

- 版本一致性由 `tests/test_metadata_consistency.py` 守护（pyproject、`__version__`、
  CHANGELOG、文档、SECURITY、CONTRIBUTING）。
- 公共导出由 `tests/test_public_api_snapshot.py` 冻结。

## [0.4.0] - 2026-11-25

本次发布聚焦内部热路径与可维护性，公共 API 语义不变。

### 变更

- `Resource.user_meta` 不再包含框架写入的 `priority` / `preference` / `group`
  与 `switched_from`，这些键归入 `system_meta`；底层 `meta` 存储不变。
- `Resource.meta` 现在是 `ResourceMeta`（`dict` 子类），新增
  `priority` / `preference` / `group` / `quarantine_until` 类型化属性；
  字典行为、存储与 JSON 形态不变。
- `Resource.payload` 保持“分离副本”语义，内部读取改用零拷贝视图，
  削减 acquire 路径上的重复深拷贝。
- 错误码解析改为 `PurserError.__init_subclass__` 显式注册表，
  `error_by_code` 为 O(1) 且兼容运行期自定义错误子类。
- allocator 名单统一由 `purser.allocator_registry` 提供，
  注册自定义 allocator 后配置校验与 schema 同步。
- 新增 `ResourcePool.lease_by_token(...)`：先查本地租约、再回退协调平面。
- `purser.ui.server` 拆为 `ui/context.py` + `ui/_helpers.py` +
  `ui/routers/*`；`create_app` 仅负责装配，OpenAPI 路由集合不变。
  `FastAPI(version=...)` 现在报告包真实版本。

### 移除

- 删除无引用实现：`EventSink`、`HealthStats.apply_report`、
  `AllocationContext.cursor`、不可达的 `validate` 命令分支及
  `PoolConfig` 模块内 `_meta` 别名。

### 修复

- `RemotePool` 补齐 `ban` / `unban`（经 IPC `pool_call` 在调度进程执行），
  与文档及 `PoolProtocol` 承诺的数据面一致。
- `PoolProtocol` / `SyncPoolProtocol` 不再声明并非所有门面都提供的
  `kind` / `profile` 属性；身份属性仍由各具体门面自行提供。

### 文档

- `docs/reference/python-api/resources.md` 补充调度键归属与
  `payload` 分离副本说明。

## [0.3.0] - 2026-11-24

本次发布聚焦接口与发布工程收敛，调度行为不变；含公共 API 破坏性改名。

### 变更

- `ResourcePool` 由单一 5000 行模块拆分为组合式服务：
  `LeaseService` / `CatalogService` / `ValidationService` / `AdminService` /
  `MaintenanceService` 及 `WaitQueue` / `TaskRegistry` / `ValidationJobs` 等叶子协作者。
  公共 API 与调用方式不变。
- `Purser` 与 `ResourcePool` 移入 `purser.facade` / `purser.pool` 包；
  `from purser import Purser, ResourcePool` 保持不变。
- 配置多值字段统一为 `str` 枚举（`StorageKind`、`CoordinationKind`、`AcquireMode`、
  `SchedulerKind`、`UnbanMode`、`ImportValidate`、`ExpirePolicy`、`BundleMode`），
  字符串输入与存储记录兼容。
- `Purser.restore(...)` 改名为 `Purser.restore_backup(...)`，避免与资源归档恢复混淆。
- `ResourcePool.restore(...)` 改名为 `ResourcePool.restore_resource(...)`。
- `ResourcePool.renew_manual(...) -> bool` 改名为 `renew(...) -> float`，返回新的
  `expires_at`；失败仍抛 `LeaseLimitReached` / `LeaseLost`。
  `SyncPool` / `ThreadPool` / `RemotePool` / `RemoteLease` 同步对齐返回类型。

### 移除

- 删除从未生效的 `PoolConfig.probe_targets` 开关；探活目标请在
  `ProxyAdapter(probe_targets=...)` 中配置。

### 文档

- 修正 `create_pool` 异步用法等文档漂移，清理公共 docstring 中的内部工单号。
- 新增 `tests/test_public_docstrings.py` 与 `tests/test_facade_contract.py` 防回归。
- mkdocs nav 补全归档设计文档，`mkdocs build --strict` 通过。

### 发布工程

- 完整 PyPI 元数据（SPDX license、classifiers、keywords、project.urls）。
- 新增 `CHANGELOG.md`、`SECURITY.md`、`CONTRIBUTING.md`。
- 新增 `v*` tag 触发的 PyPI Trusted Publishing 工作流与 docs strict CI 任务。
- 类型化 `PoolProtocol` / `PurserProtocol` / `SyncPoolProtocol`，替代无使用者的
  `Any` 版 `PurserFacade`。

## [0.2.0]

### 新增

- 跨池 bundle 租约（`acquire_bundle` / `release_bundle`，含回滚与两阶段模式）。
- 资源适配器插件体系与 proxy/account 内置适配器。
- 远程门面 `connect()` / `RemotePool` 与 IPC 错误体系。
- 统一调度配置、`quota_limit` 配置项。
- 导入后的池默认可用；`Purser.ensure_pool` 幂等创建。

[Unreleased]: https://github.com/kusen-alpha/purser/compare/v0.5.0...HEAD
[0.5.0]: https://github.com/kusen-alpha/purser/compare/v0.4.0...v0.5.0
[0.4.0]: https://github.com/kusen-alpha/purser/compare/v0.3.0...v0.4.0
[0.3.0]: https://github.com/kusen-alpha/purser/compare/v0.2.0...v0.3.0
[0.2.0]: https://github.com/kusen-alpha/purser/releases/tag/v0.2.0
