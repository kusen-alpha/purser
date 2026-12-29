from __future__ import annotations

import pytest

from purser.core.meta import ResourceMeta

_OPTIONAL_FLOATS = (
    "last_used_at",
    "quarantine_until",
    "last_validated_at",
    "validate_started_at",
    "banned_at",
    "suspended_at",
    "resumed_at",
    "quarantine_released_at",
    "expired_at",
    "drained_at",
    "drain_cancelled_at",
    "lost_at",
    "archived_at",
    "restored_at",
    "admin_set_at",
    "quota_reset_at",
    "switched_at",
)

_OPTIONAL_STRINGS = (
    "source",
    "batch_id",
    "last_failure_reason",
    "banned_reason",
    "suspend_reason",
    "resume_reason",
    "drain_reason",
    "archived_reason",
    "restore_reason",
    "admin_reason",
    "admin_operator",
    "switched_from",
    "updated_by",
    "update_reason",
)

_DEFAULT_FLOATS = ("created_at", "updated_at", "needs_validate")


def test_scheduling_properties_round_trip_and_clear() -> None:
    meta = ResourceMeta()
    assert meta.priority == 0
    assert meta.preference == 0.0
    assert meta.group is None

    meta.priority = "7"  # type: ignore[assignment]
    meta.preference = "1.25"  # type: ignore[assignment]
    meta.group = "g1"
    assert meta["priority"] == 7
    assert meta["preference"] == 1.25
    assert meta.group == "g1"

    meta.priority = None
    meta.preference = None
    meta.group = None
    assert "priority" not in meta
    assert "preference" not in meta
    assert "group" not in meta
    assert meta.priority == 0 and meta.preference == 0.0 and meta.group is None

    # Existing raw values are converted on access.
    meta.update({"priority": "3", "preference": "2.5", "group": ["raw"]})
    assert meta.priority == 3
    assert meta.preference == 2.5
    assert meta.group == ["raw"]


@pytest.mark.parametrize("name", _DEFAULT_FLOATS)
def test_default_float_properties_round_trip_and_clear(name: str) -> None:
    meta = ResourceMeta()
    assert getattr(meta, name) == 0.0

    setattr(meta, name, "12.5")
    assert meta[name] == 12.5
    assert getattr(meta, name) == 12.5

    setattr(meta, name, None)
    assert name not in meta
    assert getattr(meta, name) == 0.0

    meta[name] = "3.5"
    assert getattr(meta, name) == 3.5


@pytest.mark.parametrize("name", _OPTIONAL_FLOATS)
def test_optional_float_properties_round_trip_and_clear(name: str) -> None:
    meta = ResourceMeta()
    assert getattr(meta, name) is None

    setattr(meta, name, "4.25")
    assert meta[name] == 4.25
    assert getattr(meta, name) == 4.25

    setattr(meta, name, None)
    assert name not in meta
    assert getattr(meta, name) is None

    meta[name] = 9
    assert getattr(meta, name) == 9.0


@pytest.mark.parametrize("name", _OPTIONAL_STRINGS)
def test_optional_string_properties_round_trip_and_clear(name: str) -> None:
    meta = ResourceMeta()
    assert getattr(meta, name) is None

    setattr(meta, name, "value")
    assert meta[name] == "value"
    assert getattr(meta, name) == "value"

    setattr(meta, name, None)
    assert name not in meta
    assert getattr(meta, name) is None

    meta[name] = 123
    assert getattr(meta, name) == "123"


@pytest.mark.parametrize("name", ("top_ups", "unban_attempts"))
def test_int_counter_properties_round_trip_and_clear(name: str) -> None:
    meta = ResourceMeta()
    assert getattr(meta, name) == 0

    setattr(meta, name, "5")
    assert meta[name] == 5
    assert getattr(meta, name) == 5

    setattr(meta, name, None)
    assert name not in meta
    assert getattr(meta, name) == 0

    meta[name] = 2
    assert getattr(meta, name) == 2
