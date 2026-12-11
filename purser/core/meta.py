"""Typed, dict-compatible accessor for framework-owned resource meta keys."""

from __future__ import annotations

from typing import Any


class ResourceMeta(dict[str, Any]):
    """``dict`` subclass adding typed properties over every system key.

    Storage is unchanged: keys live in the same bag, survive ``meta_patch`` /
    ``meta_clear`` untouched and serialize like any other entry.  Properties
    cover the scheduling namespace (``priority`` / ``preference`` / ``group``)
    and the lifecycle namespace (timestamps, reasons and counters written by
    validation, state transitions and maintenance).
    """

    __slots__ = ()

    # -- scheduling -------------------------------------------------------
    @property
    def priority(self) -> int:
        value = self.get("priority")
        return 0 if value is None else int(value)

    @priority.setter
    def priority(self, value: int | None) -> None:
        if value is None:
            self.pop("priority", None)
        else:
            self["priority"] = int(value)

    @property
    def preference(self) -> float:
        value = self.get("preference")
        return 0.0 if value is None else float(value)

    @preference.setter
    def preference(self, value: float | None) -> None:
        if value is None:
            self.pop("preference", None)
        else:
            self["preference"] = float(value)

    @property
    def group(self) -> Any:
        """Group label looked up in ``group_priority``; returned uncoerced."""

        return self.get("group")

    @group.setter
    def group(self, value: Any) -> None:
        if value is None:
            self.pop("group", None)
        else:
            self["group"] = value

    # -- provenance -------------------------------------------------------
    @property
    def source(self) -> str | None:
        value = self.get("source")
        return None if value is None else str(value)

    @source.setter
    def source(self, value: str | None) -> None:
        self._set_optional("source", value)

    @property
    def batch_id(self) -> str | None:
        value = self.get("batch_id")
        return None if value is None else str(value)

    @batch_id.setter
    def batch_id(self, value: str | None) -> None:
        self._set_optional("batch_id", value)

    # -- lifecycle timestamps ---------------------------------------------
    @property
    def created_at(self) -> float:
        value = self.get("created_at")
        return 0.0 if value is None else float(value)

    @created_at.setter
    def created_at(self, value: float | None) -> None:
        self._set_float("created_at", value)

    @property
    def updated_at(self) -> float:
        value = self.get("updated_at")
        return 0.0 if value is None else float(value)

    @updated_at.setter
    def updated_at(self, value: float | None) -> None:
        self._set_float("updated_at", value)

    @property
    def last_used_at(self) -> float | None:
        return self._float("last_used_at")

    @last_used_at.setter
    def last_used_at(self, value: float | None) -> None:
        self._set_float("last_used_at", value)

    @property
    def quarantine_until(self) -> float | None:
        return self._float("quarantine_until")

    @quarantine_until.setter
    def quarantine_until(self, value: float | None) -> None:
        self._set_float("quarantine_until", value)

    # -- validation -------------------------------------------------------
    @property
    def needs_validate(self) -> float:
        """Epoch marker written when usage demands a re-check; ``0`` means no."""

        value = self.get("needs_validate")
        return 0.0 if value is None else float(value)

    @needs_validate.setter
    def needs_validate(self, value: float | None) -> None:
        self._set_float("needs_validate", value)

    @property
    def last_validated_at(self) -> float | None:
        return self._float("last_validated_at")

    @last_validated_at.setter
    def last_validated_at(self, value: float | None) -> None:
        self._set_float("last_validated_at", value)

    @property
    def validate_started_at(self) -> float | None:
        return self._float("validate_started_at")

    @validate_started_at.setter
    def validate_started_at(self, value: float | None) -> None:
        self._set_float("validate_started_at", value)

    @property
    def last_failure_reason(self) -> str | None:
        return self._str("last_failure_reason")

    @last_failure_reason.setter
    def last_failure_reason(self, value: str | None) -> None:
        self._set_optional("last_failure_reason", value)

    # -- state transitions ------------------------------------------------
    @property
    def banned_at(self) -> float | None:
        return self._float("banned_at")

    @banned_at.setter
    def banned_at(self, value: float | None) -> None:
        self._set_float("banned_at", value)

    @property
    def banned_reason(self) -> str | None:
        return self._str("banned_reason")

    @banned_reason.setter
    def banned_reason(self, value: str | None) -> None:
        self._set_optional("banned_reason", value)

    @property
    def suspended_at(self) -> float | None:
        return self._float("suspended_at")

    @suspended_at.setter
    def suspended_at(self, value: float | None) -> None:
        self._set_float("suspended_at", value)

    @property
    def suspend_reason(self) -> str | None:
        return self._str("suspend_reason")

    @suspend_reason.setter
    def suspend_reason(self, value: str | None) -> None:
        self._set_optional("suspend_reason", value)

    @property
    def resumed_at(self) -> float | None:
        return self._float("resumed_at")

    @resumed_at.setter
    def resumed_at(self, value: float | None) -> None:
        self._set_float("resumed_at", value)

    @property
    def resume_reason(self) -> str | None:
        return self._str("resume_reason")

    @resume_reason.setter
    def resume_reason(self, value: str | None) -> None:
        self._set_optional("resume_reason", value)

    @property
    def quarantine_released_at(self) -> float | None:
        return self._float("quarantine_released_at")

    @quarantine_released_at.setter
    def quarantine_released_at(self, value: float | None) -> None:
        self._set_float("quarantine_released_at", value)

    @property
    def expired_at(self) -> float | None:
        return self._float("expired_at")

    @expired_at.setter
    def expired_at(self, value: float | None) -> None:
        self._set_float("expired_at", value)

    @property
    def drained_at(self) -> float | None:
        return self._float("drained_at")

    @drained_at.setter
    def drained_at(self, value: float | None) -> None:
        self._set_float("drained_at", value)

    @property
    def drain_reason(self) -> str | None:
        return self._str("drain_reason")

    @drain_reason.setter
    def drain_reason(self, value: str | None) -> None:
        self._set_optional("drain_reason", value)

    @property
    def drain_cancelled_at(self) -> float | None:
        return self._float("drain_cancelled_at")

    @drain_cancelled_at.setter
    def drain_cancelled_at(self, value: float | None) -> None:
        self._set_float("drain_cancelled_at", value)

    @property
    def lost_at(self) -> float | None:
        return self._float("lost_at")

    @lost_at.setter
    def lost_at(self, value: float | None) -> None:
        self._set_float("lost_at", value)

    @property
    def archived_at(self) -> float | None:
        return self._float("archived_at")

    @archived_at.setter
    def archived_at(self, value: float | None) -> None:
        self._set_float("archived_at", value)

    @property
    def archived_reason(self) -> str | None:
        return self._str("archived_reason")

    @archived_reason.setter
    def archived_reason(self, value: str | None) -> None:
        self._set_optional("archived_reason", value)

    @property
    def restored_at(self) -> float | None:
        return self._float("restored_at")

    @restored_at.setter
    def restored_at(self, value: float | None) -> None:
        self._set_float("restored_at", value)

    @property
    def restore_reason(self) -> str | None:
        return self._str("restore_reason")

    @restore_reason.setter
    def restore_reason(self, value: str | None) -> None:
        self._set_optional("restore_reason", value)

    @property
    def admin_set_at(self) -> float | None:
        return self._float("admin_set_at")

    @admin_set_at.setter
    def admin_set_at(self, value: float | None) -> None:
        self._set_float("admin_set_at", value)

    @property
    def admin_reason(self) -> str | None:
        return self._str("admin_reason")

    @admin_reason.setter
    def admin_reason(self, value: str | None) -> None:
        self._set_optional("admin_reason", value)

    @property
    def admin_operator(self) -> str | None:
        return self._str("admin_operator")

    @admin_operator.setter
    def admin_operator(self, value: str | None) -> None:
        self._set_optional("admin_operator", value)

    # -- counters / switching ---------------------------------------------
    @property
    def quota_reset_at(self) -> float | None:
        return self._float("quota_reset_at")

    @quota_reset_at.setter
    def quota_reset_at(self, value: float | None) -> None:
        self._set_float("quota_reset_at", value)

    @property
    def top_ups(self) -> int:
        value = self.get("top_ups")
        return 0 if value is None else int(value)

    @top_ups.setter
    def top_ups(self, value: int | None) -> None:
        if value is None:
            self.pop("top_ups", None)
        else:
            self["top_ups"] = int(value)

    @property
    def unban_attempts(self) -> int:
        """Auto-unban cycles since the last manual unban or successful use."""

        value = self.get("unban_attempts")
        return 0 if value is None else int(value)

    @unban_attempts.setter
    def unban_attempts(self, value: int | None) -> None:
        if value is None:
            self.pop("unban_attempts", None)
        else:
            self["unban_attempts"] = int(value)

    @property
    def switched_at(self) -> float | None:
        return self._float("switched_at")

    @switched_at.setter
    def switched_at(self, value: float | None) -> None:
        self._set_float("switched_at", value)

    @property
    def switched_from(self) -> str | None:
        return self._str("switched_from")

    @switched_from.setter
    def switched_from(self, value: str | None) -> None:
        self._set_optional("switched_from", value)

    @property
    def updated_by(self) -> str | None:
        return self._str("updated_by")

    @updated_by.setter
    def updated_by(self, value: str | None) -> None:
        self._set_optional("updated_by", value)

    @property
    def update_reason(self) -> str | None:
        return self._str("update_reason")

    @update_reason.setter
    def update_reason(self, value: str | None) -> None:
        self._set_optional("update_reason", value)

    # -- helpers ----------------------------------------------------------
    def _float(self, key: str) -> float | None:
        value = self.get(key)
        return None if value is None else float(value)

    def _str(self, key: str) -> str | None:
        value = self.get(key)
        return None if value is None else str(value)

    def _set_float(self, key: str, value: float | None) -> None:
        if value is None:
            self.pop(key, None)
        else:
            self[key] = float(value)

    def _set_optional(self, key: str, value: Any) -> None:
        if value is None:
            self.pop(key, None)
        else:
            self[key] = value
