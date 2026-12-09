# 设计概览

用户文档回答“如何使用”；这一组页面回答“为什么这样设计、哪些不变量不能破”。

| 页面 | 内容 |
| --- | --- |
| [架构](architecture.md) | 分层、模块边界、运行形态 |
| [数据平面与丢失语义](data-planes.md) | 存储与协调的职责、三类丢失、Redis 部署要求 |
| [算法与不变量](algorithms.md) | 分配、租约、公平性、健康度、退避、对账 |

## 归档文档

以下文档保留在仓库中作为决策与实现档案，不发布到站点。页面描述当前实现、能力边界与不变量：

- `docs/design/design-doc.md`：完整设计契约，覆盖领域模型、算法 5.1–5.17 与运行不变量。
- `docs/design/feasibility.md`：同步门面、多线程、多进程与共享后端的可行性及验收边界。
- `docs/design/bundle-two-phase.md`：组合租约两阶段与公平准入设计。

权威层级是：源码 → [参考](../reference/index.md) → 指南与设计页；归档页面用于理解设计依据与约束，不替代源码和参考契约。

## 当前实现要点

- 存储与协调是两个独立平面；跨实例租约共享使用 Redis，运行时钟通过 NTP 同步。
- 事件采用池级总线与进程级镜像；`PoolConfig` 拒绝未知字段且不含 `schema_version`，备份文档保留顶层格式版本。
- 组合租约默认使用 `bundle_mode="rollback"`；`two_phase` 或 `strict=True` 启用两阶段，`bundle_fairness` 启用公平准入。默认 `rollback` 且 `bundle_fairness=None` 时不创建 `BundleStore`。
- 两阶段与公平准入共用 reservation marker、代际所有权校验、保活与 GC；Redis 键空间保留为 `purser:bundle:v2:*`。
- 普通协调模式允许配置 `fail_open` 进行本地降级；启用控制面后拒绝该配置，协调不可用时获取与续约失败关闭。
- `Purser.close()` 只关闭由 `redis_url` 内部创建的 Redis 幂等客户端，不关闭调用方注入的客户端。
