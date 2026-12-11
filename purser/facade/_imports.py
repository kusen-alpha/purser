"""Validation and application of scheduling fields carried on import specs."""

from __future__ import annotations

import time
from typing import Any

from purser._sentinel import MISSING
from purser.core.resource import Quota, Resource, Slots
from purser.errors import BadConfig


def _record_value(record: dict[str, Any] | Resource, key: str) -> Any:
    """Look up a dedup key on an import record (dict spec or Resource)."""

    if isinstance(record, dict):
        return record[key] if key in record else MISSING
    if key == "id":
        return record.id
    if key in record.payload:
        return record.payload[key]
    return record.meta.get(key, MISSING)


# Scheduling fields accepted next to resource payload keys on the import path.
_IMPORT_RESERVED = (
    "max_slots",
    "usage_quota",
    "quota_limit",
    "expires_at",
    "next_available_at",
    "mutex_group",
    "schedule_window",
    "priority",
    "preference",
    "source",
)


def _optional_int(value: Any, name: str, *, minimum: int = 0) -> int | None:
    if value is None:
        return None
    if isinstance(value, bool) or not isinstance(value, int) or value < minimum:
        raise BadConfig(f"{name} must be an integer >= {minimum} or null")
    return int(value)


def _optional_float(value: Any, name: str = "value") -> float | None:
    if value is None:
        return None
    if isinstance(value, bool) or not isinstance(value, (int, float)):
        raise BadConfig(f"{name} must be a number or null")
    return float(value)


def _schedule_window(value: Any) -> tuple[str, str] | None:
    if value is None:
        return None
    if not isinstance(value, (list, tuple)) or len(value) != 2:
        raise BadConfig("schedule_window must be [start, end] in HH:MM")
    parts = []
    for raw in value:
        try:
            parsed = time.strptime(str(raw), "%H:%M")
        except ValueError:
            raise BadConfig(f"bad schedule_window time {raw!r}; expected HH:MM") from None
        parts.append(time.strftime("%H:%M", parsed))
    return (parts[0], parts[1])


def _apply_import_fields(resource: Resource, data: dict[str, Any]) -> None:
    """Apply scheduling fields carried alongside an import spec."""

    if "max_slots" in data:
        value = data["max_slots"]
        if isinstance(value, bool) or not isinstance(value, int) or value <= 0:
            raise BadConfig("max_slots must be an integer > 0")
        resource.slots = Slots(max_slots=value)
    if "usage_quota" in data:
        resource.usage_quota = _optional_int(data["usage_quota"], "usage_quota")
    if "quota_limit" in data:
        raw = data["quota_limit"]
        if raw is None:
            resource.quota = None
        else:
            limit = _optional_int(raw, "quota_limit", minimum=1)
            if limit is not None:
                resource.quota = Quota(limit=limit)
    if "expires_at" in data:
        raw = data["expires_at"]
        if raw is not None and (isinstance(raw, bool) or not isinstance(raw, (int, float))):
            raise BadConfig("expires_at must be an epoch number or null")
        resource.expires_at = float(raw) if raw is not None else None
    if "next_available_at" in data:
        raw = data["next_available_at"]
        if raw is not None and (isinstance(raw, bool) or not isinstance(raw, (int, float))):
            raise BadConfig("next_available_at must be an epoch number or null")
        resource.next_available_at = float(raw) if raw is not None else None
    if "mutex_group" in data:
        raw = data["mutex_group"]
        resource.mutex_group = str(raw) if raw else None
    if "schedule_window" in data:
        resource.schedule_window = _schedule_window(data["schedule_window"])
    if "priority" in data:
        raw = data["priority"]
        if raw is None:
            resource.meta.priority = None
        else:
            if isinstance(raw, bool) or not isinstance(raw, int):
                raise BadConfig("priority must be an integer or null")
            resource.meta.priority = raw
    if "preference" in data:
        raw = data["preference"]
        if raw is None:
            resource.meta.preference = None
        else:
            if isinstance(raw, bool) or not isinstance(raw, (int, float)):
                raise BadConfig("preference must be a number or null")
            resource.meta.preference = float(raw)
    source = data.get("source")
    if source:
        resource.meta.source = str(source)
