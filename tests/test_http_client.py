from __future__ import annotations

import json
import threading
import time
from concurrent.futures import ThreadPoolExecutor

import httpx
import pytest
import uvicorn
from conftest import FakeChecker
from fastapi.testclient import TestClient

from purser import (
    AcquireRequest,
    BundleRequest,
    BundleSlot,
    HttpPurser,
    Purser,
    SyncHttpPurser,
    UsageOutcome,
)
from purser.core.events import EventCursorGap
from purser.errors import BackendUnavailable, PoolExists
from purser.ui.server import create_app


def app_and_purser():
    ps = Purser(maintenance_enabled=False)
    ps._register_adapter(FakeChecker())
    return create_app(ps, api_key="admin-key"), ps


async def test_http_facade_end_to_end():
    app, ps = app_and_purser()
    await ps.start()
    try:
        transport = httpx.ASGITransport(app=app)
        async with HttpPurser(
            "http://test", api_key="admin-key", transport=transport
        ) as client:
            pool = await client.create_pool("p", "fakecheck")
            assert (await pool.stats())["name"] == "p"
            assert (await client.ensure_pool("p", "fakecheck")).name == "p"
            assert (await pool.upsert([{"id": "r1", "host": "127.0.0.1"}])).imported == 1
            lease = await pool.acquire(AcquireRequest(consumer="c", affinity="a"))
            assert lease.rid == "r1"
            assert await lease.renew(used=1) >= lease.expires_at - 1
            assert await lease.release(used=1, latency_ms=3.5)
            assert await pool.lease_by_token(lease.token) is None
            assert (await client.event_history(pool="p"))["events"]
            bundle = await client.acquire_bundle(
                BundleRequest(slots=(BundleSlot(pool="p"),), consumer="b")
            )
            assert bundle.ids() == {"p": "r1"}
            await bundle.release()
            assert (await client.gc_bundles("p"))["ok"] is True
            backup = await client.backup()
            assert backup["pools"][0]["name"] == "p"
            assert (await client.report_usage())["totals"]
    finally:
        await ps.close()


async def test_http_errors_and_generate():
    app, ps = app_and_purser()
    await ps.start()
    try:
        transport = httpx.ASGITransport(app=app)
        async with HttpPurser("http://test", api_key="admin-key", transport=transport) as client:
            from purser import PoolNotFound

            try:
                await client.get_pool("missing")
            except PoolNotFound:
                pass
            else:
                raise AssertionError("missing pool did not raise PoolNotFound")
            marker = object()
            assert await client.get_pool("missing", default=None) is None
            assert await client.get_pool("missing", default=marker) is marker
            pool = await client.ensure_pool("p", "fakecheck")
            assert (await pool.generate([{"id": "r1", "tags": ["keep"]}])).imported == 1
            assert await pool.count_matching(tags=["keep"]) == 1
            assert await pool.count_matching(tags=["other"]) == 0
            assert await pool.count_matching(states=["new"]) == 0
            assert await pool.count_matching(states=["idle"]) == 1
            assert "fakecheck" in {item["kind"] for item in await client.adapters()}
    finally:
        await ps.close()


async def test_http_idempotent_write_retry_reuses_key():
    app, ps = app_and_purser()
    await ps.start()
    keys = []
    try:
        def handler(request: httpx.Request) -> httpx.Response:
            keys.append(request.headers["Idempotency-Key"])
            if len(keys) == 1:
                raise httpx.ConnectError("temporary", request=request)
            return httpx.Response(200, json={"pool": "p", "kind": "fakecheck"})

        async with HttpPurser(
            "http://test",
            transport=httpx.MockTransport(handler),
            retry_writes=True,
            max_retries=1,
        ) as client:
            await client.create_pool("p", "fakecheck")
        assert len(keys) == 2 and keys[0] == keys[1]
    finally:
        await ps.close()


def test_sync_http_facade_end_to_end():
    app, ps = app_and_purser()
    with SyncHttpPurser(
        "http://test",
        api_key="admin-key",
        transport=httpx.ASGITransport(app=app),
    ) as client:
        client._call_sync(ps.start)
        try:
            pool = client.create_pool("p", "fakecheck")
            pool.upsert([{"id": "r1"}])
            with pool.lease(consumer="c") as lease:
                assert lease.rid == "r1"
                lease.renew(used=1)
            assert client.pool_names() == ["p"]
            assert client.get_pool("missing", default=None) is None
            assert client.event_history(pool="p")["events"]
            with pool.iter_resources() as resources:
                assert [item["id"] for item in resources] == ["r1"]
            batch = pool.acquire_many(1)
            assert len(batch) == 1
            batch.leases[0].renew(used=1)
            batch.release_all()
            assert len(batch) == 0
            bundle = client.acquire_bundle(
                BundleRequest(slots=(BundleSlot(pool="p"),), consumer="sync-bundle")
            )
            bundle.member("p").renew(used=1)
            bundle.release()
        finally:
            client._call_sync(ps.close)


async def test_global_event_history_paginates_without_losing_events():
    app, ps = app_and_purser()
    await ps.start()
    try:
        transport = httpx.ASGITransport(app=app)
        async with HttpPurser("http://test", api_key="admin-key", transport=transport) as client:
            for name in ("a", "b"):
                pool = await client.ensure_pool(name, "fakecheck")
                await pool.upsert([{"id": f"{name}-{i}"} for i in range(3)])
            expected = await client.event_history(limit=1000)
            assert expected["cursor"]["version"] == 1
            cursor: str | None = None
            actual = []
            while True:
                page = await client.event_history(cursor=cursor, limit=1)
                if not page["events"]:
                    break
                actual.extend(page["events"])
                cursor = json.dumps(page["cursor"])
            assert [event["seq"] for event in actual] == [event["seq"] for event in expected["events"]]
            assert len(actual) == len(expected["events"])
    finally:
        await ps.close()


async def test_http_admin_validate_check_uses_validation_action():
    requests = []

    def handler(request: httpx.Request) -> httpx.Response:
        requests.append(request)
        return httpx.Response(
            200,
            json={
                "ok": True,
                "rid": "r1",
                "state": "idle",
                "validation": {
                    "alive": True,
                    "latency_ms": 1.0,
                    "error": None,
                    "action": "none",
                    "check": "dns",
                },
            },
        )

    async with HttpPurser(
        "http://test",
        api_key="admin-key",
        transport=httpx.MockTransport(handler),
    ) as client:
        pool = await client.get_pool("p")
        result = await pool.admin.validate_check("r1", "dns")
    assert result["validation"]["check"] == "dns"
    assert requests[-1].url.path == "/pools/p/resources/r1/validate"
    assert json.loads(requests[-1].content) == {"check": "dns"}


async def test_http_admin_actions_and_idempotent_release():
    app, ps = app_and_purser()
    await ps.start()
    try:
        transport = httpx.ASGITransport(app=app)
        async with HttpPurser("http://test", api_key="admin-key", transport=transport) as client:
            pool = await client.ensure_pool("p", "fakecheck")
            await pool.upsert([{"id": "r1"}])
            defaults = await pool.admin.apply_defaults(idempotency_key="defaults-1")
            assert defaults["updated"] == 0
            assert (await pool.admin.apply_defaults(idempotency_key="defaults-1")) == defaults
            switched = await pool.admin.switch("r1", idempotency_key="switch-1")
            assert switched["resource"] is None
            assert (await pool.admin.switch("r1", idempotency_key="switch-1")) == switched
            assert await pool.admin.validate("r1")
            lease = await pool.acquire(consumer="c")
            first = await pool.release(lease, used=1, idempotency_key="release-1")
            replay = await pool.release(lease, used=1, idempotency_key="release-1")
            assert first["ok"] and replay["replayed"] is True
            assert (await pool.leases()) == []
            lease = await pool.acquire(consumer="c")
            released = await pool.release_consumer("c", idempotency_key="consumer-1")
            consumer_replay = await pool.release_consumer("c", idempotency_key="consumer-1")
            assert released["count"] == 1
            assert consumer_replay["replayed"] is True
            assert lease.token in consumer_replay["tokens"]
    finally:
        await ps.close()


async def test_http_context_honors_outcome():
    app, ps = app_and_purser()
    await ps.start()
    try:
        transport = httpx.ASGITransport(app=app)
        async with HttpPurser("http://test", api_key="admin-key", transport=transport) as client:
            pool = await client.ensure_pool("p", "fakecheck")
            await pool.upsert([{"id": "r1"}])
            with pytest.raises(RuntimeError):
                async with pool.lease(consumer="c") as lease:
                    lease.outcome = UsageOutcome.TIMEOUT
                    raise RuntimeError("consumer failed")
            events = await client.event_history(pool="p")
            assert any(event["type"] == "lease_released" for event in events["events"])
    finally:
        await ps.close()


async def test_http_conflict_is_not_retried_and_transport_is():
    calls = 0

    def handler(request: httpx.Request) -> httpx.Response:
        nonlocal calls
        calls += 1
        if calls == 1:
            return httpx.Response(
                409,
                json={"detail": "pool 'p' already exists", "code": "pool_exists", "retryable": False},
            )
        raise httpx.ConnectError("offline", request=request)

    async with HttpPurser(
        "http://test", transport=httpx.MockTransport(handler), retry_writes=True, max_retries=3
    ) as client:
        with pytest.raises(PoolExists):
            await client.create_pool("p", "fakecheck")
        assert calls == 1
        with pytest.raises(BackendUnavailable):
            await client.create_pool("p", "fakecheck")
        assert calls == 5


async def test_http_sse_reconnect_cursor_and_cursor_gap():
    requests: list[httpx.Request] = []

    def handler(request: httpx.Request) -> httpx.Response:
        requests.append(request)
        return httpx.Response(
            200,
            headers={"content-type": "text/event-stream"},
            content='id: {"version":1,"pools":{"p":{"v":1,"seq":7}}}\ndata: {"seq":8,"type":"test"}\n\n',
        )

    async with HttpPurser("http://test", transport=httpx.MockTransport(handler)) as client:
        stream = client.events(after_seq={"p": {"v": 1, "seq": 3}})
        assert (await anext(stream))["seq"] == 8
        await stream.aclose()
        params = requests[0].url.params
        assert params["cursor"] == '{"version":1,"pools":{"p":{"v":1,"seq":3}}}'
        assert requests[0].headers["Last-Event-ID"] == params["cursor"]

        stream = client.events(after_seq={"version": 1, "pools": {"p": {"v": 1, "seq": 7}}})
        await anext(stream)
        await stream.aclose()
        assert requests[1].url.params["cursor"] == '{"version":1,"pools":{"p":{"v":1,"seq":7}}}'

        requests.clear()

        async with HttpPurser("http://test", transport=httpx.MockTransport(handler)) as client:
            stream = client.events()
            await anext(stream)
            await stream.aclose()
            assert requests[0].url.params["cursor"] == '{"version":1,"pools":{}}'

    def gap(request: httpx.Request) -> httpx.Response:
        return httpx.Response(
            410,
            json={
                "detail": {
                    "detail": "event cursor gap",
                    "after_seq": 2,
                    "oldest_seq": 5,
                    "latest_seq": 9,
                }
            },
        )

    async with HttpPurser("http://test", transport=httpx.MockTransport(gap)) as client:
        stream = client.events(after_seq=2)
        with pytest.raises(EventCursorGap):
            await anext(stream)


def test_sync_http_concurrent_calls_and_close():
    app, ps = app_and_purser()
    client = SyncHttpPurser(
        "http://test", api_key="admin-key", transport=httpx.ASGITransport(app=app)
    )
    client._call_sync(ps.start)
    try:
        pool = client.create_pool("p", "fakecheck")
        pool.upsert([{"id": "r1"}])
        with ThreadPoolExecutor(max_workers=4) as executor:
            results = list(executor.map(lambda _: pool.stats()["name"], range(12)))
        assert results == ["p"] * 12
    finally:
        client._call_sync(ps.close)
        client.close()
    assert client._thread.is_alive() is False
    assert client._async._closed is True


def test_sync_http_callback_and_close_cancels_subscription():
    seen = threading.Event()
    callback_errors = []

    def handler(request: httpx.Request) -> httpx.Response:
        if request.url.path == "/pools":
            return httpx.Response(200, json={"pools": []})
        return httpx.Response(
            200,
            headers={"content-type": "text/event-stream"},
            content='id: 1\ndata: {"seq":1,"type":"test"}\n\n',
        )

    with SyncHttpPurser("http://test", transport=httpx.MockTransport(handler)) as client:
        def callback(event):
            callback_errors.append(client.pool_names())
            seen.set()

        client.on_events(callback, pool="p")
        assert seen.wait(5)
        assert callback_errors == [[]]
    assert client._async._tasks == set()


def test_global_sse_id_matches_emitted_event_cursor():
    # Starlette's TestClient buffers response bodies, so an endless SSE stream
    # must run through a real uvicorn server.
    ps = Purser(maintenance_enabled=False)
    ps._register_adapter(FakeChecker())
    config = uvicorn.Config(
        create_app(ps, api_key="admin-key"), host="127.0.0.1", port=0, log_level="error"
    )
    server = uvicorn.Server(config)
    runner = threading.Thread(target=server.run, daemon=True)
    runner.start()
    deadline = time.monotonic() + 10.0
    while not server.started and time.monotonic() < deadline:
        time.sleep(0.02)
    assert server.started
    port = server.servers[0].sockets[0].getsockname()[1]

    headers = {"Authorization": "Bearer admin-key"}
    try:
        with httpx.Client(
            base_url=f"http://127.0.0.1:{port}", headers=headers, timeout=10.0,
            trust_env=False,
        ) as client:
            assert client.post(
                "/pools", json={"name": "p", "kind": "fakecheck"}
            ).status_code == 200
            assert client.post(
                "/pools/p/resources", json={"records": [{"id": "r1"}]}
            ).status_code == 200
            event_id = None
            event = None
            with client.stream("GET", "/events", params={"cursor": "{}"}) as response:
                assert response.status_code == 200
                for line in response.iter_lines():
                    if line.startswith("id:"):
                        event_id = json.loads(line[3:])
                    elif line.startswith("data:"):
                        event = json.loads(line[5:])
                        break
            assert event_id["version"] == 1
            assert event_id["pools"][event["pool"]]["seq"] == event["seq"]
    finally:
        server.should_exit = True
        runner.join(timeout=10.0)


def test_global_history_accepts_envelope_and_legacy_cursors():
    app, _ = app_and_purser()
    with TestClient(app, client=("127.0.0.1", 12345)) as client:
        headers = {"Authorization": "Bearer admin-key"}
        client.post("/pools", json={"name": "p", "kind": "fakecheck"}, headers=headers)
        client.post("/pools/p/resources", json={"records": [{"id": "r1"}]}, headers=headers)
        first = client.get("/events/history", headers=headers).json()
        assert first["cursor"]["version"] == 1
        bare = json.dumps(first["cursor"]["pools"])
        envelope = json.dumps(first["cursor"])
        for cursor in (bare, envelope):
            replay = client.get(
                "/events/history", params={"cursor": cursor, "limit": 1}, headers=headers
            )
            assert replay.status_code == 200
            assert replay.json()["cursor"]["version"] == 1
        invalid = client.get(
            "/events/history",
            params={"cursor": json.dumps({"version": 2, "pools": {}})},
            headers=headers,
        )
        assert invalid.status_code == 422


async def test_global_sse_reconnect_uses_updated_cursor():
    requests: list[httpx.Request] = []

    def handler(request: httpx.Request) -> httpx.Response:
        requests.append(request)
        seq = len(requests)
        envelope = {"version": 1, "pools": {"p": {"v": 1, "seq": seq}}}
        cursor = json.dumps(envelope, separators=(",", ":"))
        return httpx.Response(
            200,
            headers={"content-type": "text/event-stream"},
            content=f"id: {cursor}\ndata: {json.dumps({'seq': seq, 'pool': 'p', 'type': 'test'})}\n\n",
        )

    async with HttpPurser("http://test", transport=httpx.MockTransport(handler)) as client:
        stream = client.events()
        assert (await anext(stream))["seq"] == 1
        assert (await anext(stream))["seq"] == 2
        await stream.aclose()
    assert requests[0].url.params["cursor"] == '{"version":1,"pools":{}}'
    assert json.loads(requests[1].url.params["cursor"]) == {
        "version": 1,
        "pools": {"p": {"v": 1, "seq": 1}},
    }


async def test_sse_reconnect_uses_exponential_backoff(monkeypatch):
    calls = 0
    delays = []

    async def sleep(delay: float) -> None:
        delays.append(delay)

    monkeypatch.setattr("purser.http.client.asyncio.sleep", sleep)
    monkeypatch.setattr(
        "purser.http.client.logger.exception", lambda *args, **kwargs: None
    )

    def handler(request: httpx.Request) -> httpx.Response:
        nonlocal calls
        calls += 1
        if calls < 3:
            raise httpx.ConnectError("offline", request=request)
        return httpx.Response(
            200,
            headers={"content-type": "text/event-stream"},
            content='id: 1\ndata: {"seq":1,"type":"test"}\n\n',
        )

    async with HttpPurser("http://test", transport=httpx.MockTransport(handler)) as client:
        stream = client.events(pool="p", after_seq=0)
        assert (await anext(stream))["seq"] == 1
        await stream.aclose()
    assert delays == [0.5, 1.0]


def test_sync_callback_can_close_client():
    returned = threading.Event()

    def handler(request: httpx.Request) -> httpx.Response:
        if request.url.path == "/pools":
            return httpx.Response(200, json={"pools": []})
        return httpx.Response(
            200,
            headers={"content-type": "text/event-stream"},
            content='id: 1\ndata: {"seq":1,"type":"test"}\n\n',
        )

    with SyncHttpPurser("http://test", transport=httpx.MockTransport(handler)) as client:
        def callback(event):
            client.close()
            returned.set()

        client.on_events(callback, pool="p")
        assert returned.wait(5)
        client._thread.join(5)
        assert not client._thread.is_alive()
