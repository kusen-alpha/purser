# 安装

要求 Python `>=3.10`。PyPI 分发名为 **pypurser**，导入名为 **purser**：

```bash
pip install pypurser
```

安装会自动带上 `cryptography`（密文字段）、`typing_extensions`（Python < 3.13）与 Windows 平台的 `tzdata`（IANA 时区库）；嵌入式内核与 `memory` 后端开箱即用，其余能力所需的库由使用者按需自行安装，**用到而未安装时才报错，不使用的功能不受影响**。

## 按需安装的第三方库

| 能力 | 需要自行安装 | 未安装时 |
| --- | --- | --- |
| Redis 协调 / 多实例部署 | `pip install "redis>=5"` | 使用 `coordination="redis"` 时报错 |
| MySQL 存储 | `pip install aiomysql` | 使用 `storage="mysql"` 时报错 |
| REST API / Web 控制台（`purser serve`） | `pip install fastapi uvicorn` | 启动服务时报错 |
| HTTP 门面（`HttpPurser` / `SyncHttpPurser`） | `pip install httpx` | 使用 `purser.http` 时报错 |

## 验证安装

```bash
python -c "import purser; print(purser.__version__)"
```

下一步：[嵌入式快速开始](quickstart-async.md)。
