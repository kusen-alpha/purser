"""Typed views, protocols, enums and bundle shapes.

The top-level ``purser`` namespace stays small; import secondary types from
here.  Everything is re-exported from the defining module, so the runtime
identity is unchanged.
"""

from __future__ import annotations

from purser.config import (
    AcquireMode,
    BundleMode,
    CoordinationKind,
    ExpirePolicy,
    ImportValidate,
    SchedulerKind,
    StorageKind,
    UnbanMode,
    Weights,
)
from purser.core.bundle import (
    BundleFairness,
    BundleLease,
    BundleRequest,
    BundleSlot,
    MatchRule,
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
from purser.protocols import PoolProtocol, PurserProtocol, SyncPoolProtocol

__all__ = [
    # Pool configuration enums.
    "AcquireMode",
    "BundleMode",
    "CoordinationKind",
    "ExpirePolicy",
    "ImportValidate",
    "SchedulerKind",
    "StorageKind",
    "UnbanMode",
    "Weights",
    # Runtime state and report views.
    "ResourceState",
    "PoolStats",
    "UsageReport",
    "UsageWindow",
    "UsageTotals",
    "UsageGroup",
    "ActiveUsage",
    "ActiveUsageGroup",
    "PoolUsage",
    "ValidateJobView",
    "ValidateJobCancelView",
    "ValidateJobError",
    # Structural protocols.
    "PurserProtocol",
    "PoolProtocol",
    "SyncPoolProtocol",
    # Bundle shapes.
    "BundleLease",
    "BundleRequest",
    "BundleSlot",
    "MatchRule",
    "BundleFairness",
]
