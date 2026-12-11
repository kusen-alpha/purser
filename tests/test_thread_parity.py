"""ThreadPool keeps the in-process pool's data-plane behaviour.

The thread facade marshals every call into its kernel thread; these tests pin
that the new read/batch methods return the same shapes as ``SyncPool`` (which
``test_sync.py`` already covers) rather than degraded stand-ins.
"""

from __future__ import annotations

from conftest import FakeChecker, FakeResource, seed

from purser import AcquireRequest, ThreadPurser
from purser.local.client import _RemoteLeaseSnapshot


async def test_thread_pool_covers_the_read_and_batch_plane() -> None:
    purser = ThreadPurser(maintenance_enabled=False)
    await purser.register_adapter(FakeChecker())
    await purser.start()
    try:
        pool = await purser.ensure_pool(
            "thread-parity", "fakecheck", acquire_mode="lease"
        )
        rids = await seed(pool, n=3)

        assert await pool.count_matching() == 3
        assert (await pool.counts(by_name=True)).get("idle") == 3
        assert {resource.id for resource in await pool.query()} == set(rids)
        fetched = await pool.get(rids[0])
        assert fetched is not None and fetched.id == rids[0]
        assert (await pool.require(rids[1])).id == rids[1]

        lease = await pool.acquire(AcquireRequest(consumer="thread-parity"))
        live = await pool.leases()
        assert [item.token for item in live] == [lease.token]
        found = await pool.lease_by_token(lease.token)
        assert found is not None and found.token == lease.token
        assert await found.release() is True

        batch = await pool.acquire_many(2, mode="atomic")
        assert len(batch) == 2
        assert {item.rid for item in batch} <= set(rids)
        await batch.release_all()

        held = await pool.acquire(AcquireRequest(consumer="thread-parity"))
        released = await pool.release_consumer("thread-parity")
        assert [item.token for item in released] == [held.token]
        assert (await pool.counts(by_name=True)).get("idle") == 3
    finally:
        await purser.close()


def test_remote_lease_snapshot_falls_back_to_the_resource_payload() -> None:
    # The scheduler now omits the lease-level payload copy when it ships the
    # resource snapshot; the worker side must rebuild it from there.
    resource = FakeResource(
        id="r-1", payload={"host": "10.0.0.1", "port": 8080}
    )
    data = {
        "token": "t-1",
        "pool": "p",
        "rid": "r-1",
        "slots": 1,
        "resource": resource.to_dict(),
    }

    snapshot = _RemoteLeaseSnapshot(None, data, FakeResource)  # type: ignore[arg-type]

    assert snapshot.payload == {"host": "10.0.0.1", "port": 8080}
    assert snapshot.resource.id == "r-1"
