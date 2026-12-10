# 测试与工程规范

本页说明环境准备、测试分层、真实后端门控与新增测试的写法。

## 环境

```bash
python -m venv .venv
.venv\Scripts\pip install -e . -r requirements-dev.txt
```

Linux / macOS 使用 `.venv/bin/pip`。真实 Redis / MySQL 用例由环境变量门控，未设置时自动跳过。
本地运行 Redis 协调用例需要 Lua 支持：`pip install "fakeredis[lua]"`。只装基础 `fakeredis` 时，这些用例会因
`unknown command 'eval'` 失败。

## 快速运行

```bash
# 全量
.venv/Scripts/python -m pytest tests -q

# 单个文件 / 单个用例
.venv/Scripts/python -m pytest tests/test_fault_tolerance.py -q
.venv/Scripts/python -m pytest tests/test_boundary_data_edges.py -q -k "quota"
```

## 覆盖率

CI 的 `coverage` job（Python 3.12 + Redis/MySQL）是唯一执行覆盖率门禁的任务：
Line+Branch 合计 ≥ 90%，报告以 artifact 上传。本地复现同一口径：

```bash
# bash
COVERAGE_PROCESS_START=$PWD/pyproject.toml coverage run -m pytest tests -q
coverage combine
coverage report --show-missing
```

`tests/_coverage_boot/sitecustomize.py` 会随 `PYTHONPATH` 注入 spawn 子进程，
因此 `purser/local/server.py` 的覆盖率也计入。未配置 Redis/MySQL 时总数天然偏低，
本地只看趋势与单模块缺口，不据此判断门禁。

## 测试分层

| 层次 | 代表文件 | 关注点 |
| --- | --- | --- |
| 单元与状态机 | `test_state_machine.py`、`test_allocator.py` | 转移表穷举、分配器属性（hypothesis） |
| 存储 × 协调矩阵 | `test_backends.py` | 两平面契约套件（storage memory/sqlite × coordination memory/redis）、CAS、对账 |
| 核心行为 | `test_reaper_heartbeat.py`、`test_pool.py`、`test_health_quarantine.py`、`test_quota_cooldown.py` | 租约/心跳/租约回收器、公平队列、退避、EWMA |
| 服务面 | `test_api.py`、`test_ui_contract.py`、`test_service_central_matrix.py` | 鉴权、幂等、错误映射、静态控制台契约、真实服务进程 |
| 边界补充 | `test_boundary_*.py` | 数据/并发/生命周期/流式/管理/钩子等单点边界 |
| 故障与混沌 | `test_fault_tolerance.py`、`test_chaos_storm.py` | 协调层故障注入、并发抢占、确定性混沌风暴 |
| 真多进程 | `test_multiprocess_stress.py` | 多 OS 进程共享 SQLite，采样断言不超卖 |
| REST 模糊 | `test_api_fuzz.py` | 非法请求永不 500，运行后不变量成立 |
| 真实后端 | `test_redis_real.py`、`test_redis_more_edges.py`、`test_mysql.py` | TTL、跨实例可见、崩溃后对账、连接恢复 |

## 合入门禁

合并前必须全部通过，缺一不可：

- 公共 API 全类型标注，`mypy purser`（`strict`）零告警；
- `ruff check .` 零告警（`E/F/W/I/UP/B`，line-length 88，豁免 `E501` / `UP009`）；
- `pytest tests -q` 通过；覆盖率 job 达到 Line+Branch 90%（见上节）；
- CI（`.github/workflows/ci.yml`）lint / typecheck / stress / docs 与 Python
  3.10–3.14 测试矩阵全部通过，其中真实 Redis / MySQL 集成用例由
  `PURSER_TEST_REDIS_URL` / `PURSER_TEST_MYSQL_URL` 环境变量门控，未设置时自动跳过；
- 代码改动同步更新 README / docs；`CHANGELOG.md` 是发版唯一来源
  （GitHub Release 由工作流按小节自动生成），版本号按语义化递增。

## 真实服务集成

### MySQL

```bash
export PURSER_TEST_MYSQL_URL="mysql://root:pass@127.0.0.1:3306/purser_test"
.venv/Scripts/python.exe -m pytest tests/test_mysql.py -q
```

未设置时跳过。测试会使用独立库表，但仍建议指向专用测试实例。

### Redis

```bash
export PURSER_TEST_REDIS_URL="redis://127.0.0.1:7001/15"
.venv/Scripts/python.exe -m pytest tests/test_redis_real.py -q
```

- 建议指向独立 DB（示例用 `15`）；测试前后会 flush 该 DB。
- 设置后，整包中所有协调用例也会走真实 Redis；未设置时用 `fakeredis`。
- 覆盖租约哈希/token 索引与 `PEXPIRE`、断连重连、进程崩溃后 TTL 过期与重启对账、跨实例可见/强制撤销/迟到 release、多进程共享 SQLite + Redis 不超卖。

未设置 `PURSER_TEST_REDIS_URL` 时协调用例走 `fakeredis`，需要 `fakeredis[lua]`：
`pip install "fakeredis[lua]"`。

### 控制面

真实后端验证必须使用**专用实例和数据库**，不要指向开发或生产数据：

```bash
export PURSER_TEST_REDIS_URL="redis://127.0.0.1:7001/15"
export PURSER_TEST_MYSQL_URL="mysql://root:pass@127.0.0.1:3306/purser_test"
.venv/Scripts/python.exe -m pytest tests/test_control_*.py -q -n0
```

Redis 测试会 flush 所选 DB；MySQL 测试使用控制面 schema/表。未设置变量而跳过真实用例、只通过 fakeredis 或 SQLite 契约测试，都不代表已验证真实 Redis/MySQL 的多进程锁竞争、投影丢失恢复、SQL 提交边界崩溃、全局 cursor 410 或 durable validation 接管。启用控制面默认不回填已有 Redis 租约，只有显式 `backfill=True` 且 Redis 租约与 SQL 槽位精确一致时才导入，也没有运行时自动回退；测试环境同样要停写排空并使用独立备份。

## 新增测试约定

- 优先扩展已有测试文件：边界用例放 `test_boundary_*.py`，真实后端放 `*_redis*.py` / `test_mysql.py`。
- 涉及等待时用条件等待（`threading.Event` 握手、轮询到条件成立），不要 `sleep`
  固定秒数再去断言。仅当语义本身依赖真实时钟（心跳续约、租约过期）时允许固定
  等待，并在用例内写明原因。
- 涉及并发时显式设置种子（`test_chaos_storm.py` 的做法），保证可复现。
- 每个回归用例先断言可失败的旧行为，再修复；提交说明写清根因，不在测试文件里堆变更日志。
- 涉及槽位时至少断言：`0 <= used_slots <= max_slots`、租约归还后归零、迟到 release 不会误扣。

## CI

`.github/workflows/ci.yml` 在 Python 3.10–3.14 上运行测试矩阵（3.12 由覆盖率 job 覆盖），
另有 Windows 3.10、stress、docs job；lint/typecheck 使用 3.10。真实 Redis / MySQL 变量
未配置时相关用例自动跳过，因此本地通过不等于集成通过。每周一另有定时全量运行。
