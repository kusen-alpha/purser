"""Versioned contracts shared by the durable control plane."""

from __future__ import annotations

from dataclasses import dataclass
from typing import Any, Literal, TypedDict

from purser.control.migrations import SCHEMA_VERSION as SCHEMA_VERSION

CONTROL_PROTOCOL_VERSION = 2

OperationKind = Literal[
    "acquire",
    "release",
    "revoke",
    "expire",
    "renew",
    "drain",
    "maintenance",
    "validate",
]
IntentStatus = Literal[
    "prepared",
    "db_committed",
    "coord_confirmed",
    "dispatched",
    "succeeded",
    "compensating",
    "compensated",
    "failed",
    "aborted",
]
HoldingStatus = Literal[
    "prepared", "active", "releasing", "released", "revoked", "expired"
]
ConfigStatus = Literal["draft", "published", "superseded"]
InstanceStatus = Literal["starting", "ready", "draining", "stopped"]
ValidationJobStatus = Literal[
    "queued", "running", "cancelling", "completed", "cancelled", "failed"
]
ValidationItemStatus = Literal[
    "pending", "leased", "running", "completed", "cancelled", "failed"
]
ReadinessStatus = Literal["ok", "warning", "error", "skipped"]


class IntentView(TypedDict):
    id: str
    pool: str
    operation: OperationKind
    idem_key: str
    request_hash: str
    request_json: str
    result_json: str | None
    status: IntentStatus
    expected_version: int | None
    fence: int
    owner_id: str
    owner_generation: int
    lease_until: float
    attempts: int
    next_attempt_at: float
    error: str | None
    created_at: float
    updated_at: float
    finished_at: float | None


class HoldingView(TypedDict):
    pool: str
    rid: str
    token: str
    consumer: str | None
    slots: int
    status: HoldingStatus
    started_at: float
    expires_at: float
    heartbeat_at: float
    priority: int
    use_limit: int | None
    used: int
    target: str | None
    trace_id: str | None
    intent_id: str
    resource_fence: int
    owner_generation: int
    outcome: str | None
    released_at: float | None
    lease_snapshot_ciphertext: str | None


class ConsumerCounterView(TypedDict):
    pool: str
    consumer: str
    active_count: int
    version: int
    updated_at: float


class MutexHoldingView(TypedDict):
    pool: str
    consumer: str
    mutex_group: str
    rid: str
    token: str
    fence: int


class AffinityStatView(TypedDict):
    pool: str
    affinity_key: str
    rid: str
    score: float
    last_used_at: float
    version: int


class ConfigHeadView(TypedDict):
    pool: str
    kind: str
    current_version: int
    target_version: int | None
    status: ConfigStatus
    adapter_manifest_id: str | None
    updated_at: float


class ConfigVersionView(TypedDict):
    pool: str
    version: int
    base_version: int | None
    config_json: str
    config_hash: str
    adapter_manifest_id: str | None
    status: ConfigStatus
    created_by: str
    created_at: float
    published_at: float | None


class AdapterManifestView(TypedDict):
    kind: str
    version: str
    artifact_hash: str
    schema_hash: str
    protocol_version: int
    capabilities_json: str
    min_kernel: str
    max_kernel: str
    status: Literal["active", "retired"]
    class_path: str
    created_at: float


class ControlInstanceView(TypedDict):
    pool: str
    instance_id: str
    config_version: int
    adapter_manifest_id: str | None
    status: InstanceStatus
    last_seen_at: float


class PoolEventView(TypedDict):
    seq: int
    event_id: str
    pool: str
    type: str
    rid: str | None
    intent_id: str | None
    aggregate_version: int
    data: str
    trace_id: str | None
    created_at: float


class UsageFactView(TypedDict):
    id: str
    pool: str
    token: str
    kind: str
    rid: str
    consumer: str | None
    target: str | None
    outcome: str
    used: int
    slots: int
    started_at: float
    released_at: float
    duration_ms: int
    intent_id: str
    rolled_up_at: float | None


class UsageRollupView(TypedDict):
    grain: str
    bucket_start: int
    pool: str
    kind: str
    dimension: str
    dimension_key: str
    releases: int
    used: int
    slots: int
    outcomes_json: str
    updated_at: float


class ValidationJobRecordView(TypedDict):
    pool: str
    job_id: str
    status: ValidationJobStatus
    total: int
    done: int
    alive: int
    failed: int
    skipped: int
    operator: str
    created_at: float
    updated_at: float
    finished_at: float | None


class ValidationJobItemView(TypedDict):
    pool: str
    job_id: str
    rid: str
    status: ValidationItemStatus
    attempt: int
    owner_id: str | None
    owner_generation: int
    lease_until: float | None
    fence: int
    error: str | None
    started_at: float | None
    finished_at: float | None


class ReadinessCheck(TypedDict):
    name: str
    status: ReadinessStatus
    detail: dict[str, Any]


class ReadinessReport(TypedDict):
    status: Literal["ready", "not_ready"]
    checks: list[ReadinessCheck]
    pools: list[str]
    checked_at: float
    watermark: float


@dataclass(frozen=True, slots=True)
class ControlCapabilities:
    protocol_version: int = CONTROL_PROTOCOL_VERSION
    schema_version: int = SCHEMA_VERSION
    transactions: bool = True
    durable_intents: bool = True
    durable_events: bool = True
