"""Purser: a generic resource scheduling library for scraping workloads.

Manage proxies, accounts or any custom resource across their full lifecycle —
generate, validate, lease, quarantine, ban, unban, drain, archive — over two
orthogonal planes: a durable storage plane (memory / sqlite) for master data
and important state, plus a transient coordination plane (memory / redis) for
in-flight leases, heartbeats and wake-ups.

Quick start (the runtime auto-starts on first acquire)::

    from purser import Purser

    ps = Purser()
    pool = await ps.create_pool("proxies", "proxy")
    await pool.upsert([{"host": "1.2.3.4", "port": 8080}])
    async with pool.lease(consumer="crawler-a") as lease:
        print(lease.rid, lease.payload)

Low-frequency operator work (ban / drain / revoke / maintenance) lives on
``pool.admin`` so the data plane stays small::

    await pool.admin.ban("p2", reason="dead upstream")

Synchronous facade (blocking calls from any thread)::

    from purser import SyncPurser

    with SyncPurser() as ps:
        pool = ps.create_pool("accounts", "account")
        pool.generate([{"username": "u1"}])
        with pool.lease(consumer="worker") as lease:
            print(lease.payload)
"""

from purser.adapter_spec import AdapterSpec, load_adapter
from purser.adapters import (
    AccountAdapter,
    AccountResource,
    ProxyAdapter,
    ProxyResource,
    ResourceAdapter,
    clear_default_adapters,
    register_default_adapter,
    validator,
)
from purser.backends.coordination import MemoryCoordination, RedisCoordination
from purser.backends.memory import MemoryStorage
from purser.backends.mysql import MySqlStorage
from purser.backends.sqlite import SqliteStorage
from purser.config import (
    POOL_PROFILES,
    AcquireMode,
    BundleMode,
    CoordinationKind,
    ExpirePolicy,
    ImportValidate,
    PoolConfig,
    SchedulerKind,
    StorageKind,
    UnbanMode,
    Weights,
)
from purser.core.allocator import Allocator, allocator_names, register_allocator
from purser.core.bundle import (
    BundleFairness,
    BundleLease,
    BundleRequest,
    BundleSlot,
    MatchRule,
)
from purser.core.health import HealthReport
from purser.core.resource import (
    AcquireRequest,
    CheckVerdict,
    Lease,
    LeaseView,
    PayloadField,
    Resource,
    StatelessLease,
    UsageOutcome,
)
from purser.core.state import ResourceState
from purser.core.views import (
    ActiveUsage,
    ActiveUsageGroup,
    PoolStats,
    PoolUsage,
    UsageGroup,
    UsageReport,
    UsageTotals,
    UsageWindow,
    ValidateJobCancelView,
    ValidateJobError,
    ValidateJobView,
)
from purser.errors import (
    BackendUnavailable,
    BadConfig,
    BadPayload,
    BadState,
    BundleAcquireFailed,
    BundleQuotaExceeded,
    ControlPlaneUnsupported,
    FenceConflict,
    IntentConflict,
    IntentNotFound,
    InvalidTransition,
    IsolationConflict,
    LeaseConflict,
    LeaseExpired,
    LeaseLimitReached,
    LeaseLost,
    LeaseRevoked,
    NoSuitableResource,
    NotStarted,
    PoolEmpty,
    PoolExhausted,
    PoolExists,
    PoolNotFound,
    ProtocolVersionMismatch,
    PurserError,
    QuotaExceeded,
    ReadinessFailed,
    ResourceBusy,
    ResourceNotFound,
    SchemaMismatch,
    VersionConflict,
    error_by_code,
    is_retryable,
)
from purser.facade import (
    BatchLease,
    ImportReport,
    Purser,
    ResourcePool,
)
from purser.http import (
    HttpBundleLease,
    HttpLease,
    HttpPool,
    HttpPurser,
    SyncHttpLease,
    SyncHttpPool,
    SyncHttpPurser,
)
from purser.local import (
    LocalScheduler,
    SchedulerAddress,
    SchedulerProtocolError,
    SchedulerTimeout,
    SchedulerUnavailable,
)
from purser.process import ProcessPurser, SyncProcessPurser
from purser.protocols import PoolProtocol, PurserProtocol, SyncPoolProtocol
from purser.remote import RemotePool, SyncRemotePool, connect, connect_sync
from purser.sync import (
    SyncBatchLease,
    SyncLease,
    SyncPool,
    SyncPurser,
    SyncResourceIterator,
    SyncSubscription,
)
from purser.thread import (
    SyncThreadPurser,
    ThreadBatchLease,
    ThreadLease,
    ThreadPool,
    ThreadPurser,
)

__version__ = "0.9.1"

__all__ = [
    # Async facade and its pool.
    "Purser",
    "ResourcePool",
    # Acquisition, leases and resources.
    "AcquireRequest",
    "Lease",
    "StatelessLease",
    "BatchLease",
    "UsageOutcome",
    "Resource",
    "ResourceAdapter",
    "ProxyResource",
    "AccountResource",
    "PayloadField",
    "CheckVerdict",
    "HealthReport",
    "ImportReport",
    "ResourceState",
    # Configuration.
    "PoolConfig",
    "POOL_PROFILES",
    # Sync, thread and process facades.
    "SyncPurser",
    "SyncThreadPurser",
    "SyncPool",
    "SyncLease",
    "ProcessPurser",
    "SyncProcessPurser",
    "ThreadPurser",
    "ThreadLease",
    "ThreadBatchLease",
    "RemotePool",
    "SyncRemotePool",
    "connect",
    "connect_sync",
    "LocalScheduler",
    # HTTP facades (optional httpx dependency).
    "HttpPurser",
    "SyncHttpPurser",
    "HttpLease",
    "SyncHttpLease",
    # Adapter registration.
    "AdapterSpec",
    "register_default_adapter",
    "validator",
    # Errors.
    "PurserError",
    "is_retryable",
]
