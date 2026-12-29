"""Purser 端到端演示：嵌入式、服务态、Redis、自定义适配器。

运行：.venv\\Scripts\\python examples\\quickstart.py
"""

from __future__ import annotations

import asyncio
import os
import sys

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from dataclasses import dataclass
from typing import Annotated

from purser import (
    AcquireRequest,
    HealthReport,
    PayloadField,
    Purser,
    Resource,
    ResourceAdapter,
)


@dataclass
class LocalResource(Resource):
    kind: str = "local"
    host: Annotated[str | None, PayloadField(default="127.0.0.1")] = None
    port: Annotated[int | None, PayloadField(coerce=int, default=80)] = None


class LocalChecker(ResourceAdapter[LocalResource]):
    """不联网的确定性验活器，适合本地演示与测试。"""

    resource_class = LocalResource
    default_slots = 2

    async def validate(self, resource: Resource) -> HealthReport:
        return HealthReport.ok(latency_ms=12.0)


async def embedded() -> None:
    print("== 嵌入式 ==")
    ps = Purser(maintenance_enabled=False)
    await ps.register_adapter(LocalChecker())
    pool = await ps.create_pool("demo", LocalChecker)
    # 默认 import_validate="auto"：小批量在导入时同步验活，返回即可分配
    await pool.upsert(
        [
            {"id": "n1", "tags": ["US"], "host": "10.0.0.1", "port": 9001},
            {"id": "n2", "tags": ["EU"], "host": "10.0.0.2"},
            {"id": "n3", "tags": ["US"]},
        ],
    )

    # 首次 acquire/lease 自动启动运行时，无需显式 ps.start()
    async with pool.lease(AcquireRequest(consumer="crawler", tags=["US"])) as lease:
        resource = lease.resource
        print(f"拿到 {lease.rid} -> {resource.host}:{resource.port}")

    stats = await pool.stats()
    print(f"IDLE={stats['counts']['idle']} 开放={stats['open']} 健康={stats['avg_health']}")
    await ps.close()


async def service() -> None:
    import threading
    import time

    import httpx
    import uvicorn

    from purser.ui.server import create_app

    ps = Purser(maintenance_enabled=False)
    await ps.register_adapter(LocalChecker())
    await ps.create_pool("demo", LocalChecker, acquire_mode="lease")
    app = create_app(ps, api_key=None, readonly_key=None)

    config = uvicorn.Config(app, host="127.0.0.1", port=8011, log_level="error")
    server = uvicorn.Server(config)
    thread = threading.Thread(target=server.run, daemon=True)
    thread.start()
    time.sleep(0.5)

    # trust_env=False keeps local calls off any ambient HTTP proxy, including
    # malformed NO_PROXY values that make httpx fail to parse the URL.
    with httpx.Client(base_url="http://127.0.0.1:8011", trust_env=False) as client:
        client.post(
            "/pools/demo/resources",
            json={"records": [{"id": "s1"}, {"id": "s2"}]},
        )
        pools = client.get("/pools").json()
        print("== 服务态 ==")
        print("GET /pools ->", [p["name"] for p in pools["pools"]])
        lease = client.post("/pools/demo/leases", json={"consumer": "remote", "timeout": 5}).json()["leases"][0]
        print("POST /leases ->", lease["rid"])
        client.request("DELETE", f"/pools/demo/leases/{lease['token']}", json={"outcome": "ok"})
    server.should_exit = True


async def redis_backend() -> None:
    import fakeredis

    print("== Redis 协调 + SQLite 存储（fakeredis 演示）==")
    ps = Purser(
        maintenance_enabled=False,
        storage="sqlite",
        coordination="redis",
        sqlite_path=":memory:",
        redis_client=fakeredis.aioredis.FakeRedis(),
    )
    await ps.register_adapter(LocalChecker())
    pool = await ps.create_pool("shared", LocalChecker)
    await pool.upsert([{"id": f"r{i}", "host": f"10.0.1.{i}"} for i in range(3)])
    async with pool.lease(AcquireRequest(consumer="x")) as lease:
        print(f"Redis 池获取 {lease.rid} -> {lease.resource.host}:{lease.resource.port}，槽位 {lease.slots}")
    counts = await pool.counts(by_name=True)
    print(f"Redis 池状态分布: {counts}")
    await ps.close()


async def main() -> None:
    await embedded()
    await service()
    await redis_backend()


if __name__ == "__main__":
    asyncio.run(main())
