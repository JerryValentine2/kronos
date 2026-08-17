from __future__ import annotations

from dataclasses import dataclass, field, replace
from datetime import datetime, timezone
from enum import Enum
from typing import Any, Mapping
from uuid import uuid4


class ExecutionError(ValueError):
    """Raised when a requested Kronos lifecycle operation is invalid."""


class ExecutionState(str, Enum):
    ACCEPTED = "ACCEPTED"
    SCHEDULED = "SCHEDULED"
    EXECUTING = "EXECUTING"
    COMPLETED = "COMPLETED"
    FAILED = "FAILED"
    CANCELLED = "CANCELLED"


_TERMINAL_STATES = {
    ExecutionState.COMPLETED,
    ExecutionState.FAILED,
    ExecutionState.CANCELLED,
}


def _utc_now() -> datetime:
    return datetime.now(timezone.utc)


def _require_timezone_aware(value: datetime, field_name: str) -> None:
    if value.tzinfo is None or value.utcoffset() is None:
        raise ExecutionError(f"{field_name} must be timezone-aware.")


@dataclass(frozen=True, slots=True)
class Execution:
    """
    Authoritative deterministic Kronos execution model.

    This object contains product lifecycle rules only. It has no dependency on
    Firestore, Google Cloud Tasks, Cloud Run, Gabriel, or any AI runtime.
    """

    execution_id: str
    originating_application: str
    originating_reference_id: str
    scheduled_time: datetime
    action_type: str
    action_payload: Mapping[str, Any] = field(default_factory=dict)
    downstream_contract: str | None = None

    state: ExecutionState = ExecutionState.ACCEPTED
    schedule_revision: int = 1

    queue_name: str | None = None
    task_id: str | None = None

    execution_result: Mapping[str, Any] | None = None
    downstream_reference_id: str | None = None
    downstream_result: Mapping[str, Any] | None = None
    error: str | None = None

    created_at: datetime = field(default_factory=_utc_now)
    updated_at: datetime = field(default_factory=_utc_now)

    @classmethod
    def create(
        cls,
        *,
        originating_application: str,
        originating_reference_id: str,
        scheduled_time: datetime,
        action_type: str,
        action_payload: Mapping[str, Any] | None = None,
        downstream_contract: str | None = None,
        execution_id: str | None = None,
        now: datetime | None = None,
    ) -> "Execution":
        now = now or _utc_now()
        _require_timezone_aware(now, "now")
        _require_timezone_aware(scheduled_time, "scheduled_time")

        originating_application = originating_application.strip()
        originating_reference_id = originating_reference_id.strip()
        action_type = action_type.strip()

        if not originating_application:
            raise ExecutionError("originating_application is required.")
        if not originating_reference_id:
            raise ExecutionError("originating_reference_id is required.")
        if not action_type:
            raise ExecutionError("action_type is required.")
        if scheduled_time <= now:
            raise ExecutionError("scheduled_time must be in the future.")

        return cls(
            execution_id=execution_id or f"K-{uuid4()}",
            originating_application=originating_application,
            originating_reference_id=originating_reference_id,
            scheduled_time=scheduled_time,
            action_type=action_type,
            action_payload=dict(action_payload or {}),
            downstream_contract=downstream_contract,
            state=ExecutionState.ACCEPTED,
            schedule_revision=1,
            created_at=now,
            updated_at=now,
        )

    @property
    def is_terminal(self) -> bool:
        return self.state in _TERMINAL_STATES

    @property
    def is_executable(self) -> bool:
        return self.state == ExecutionState.SCHEDULED

    def mark_scheduled(
        self,
        *,
        queue_name: str,
        task_id: str,
        now: datetime | None = None,
    ) -> "Execution":
        if self.state != ExecutionState.ACCEPTED:
            raise ExecutionError(
                f"Only ACCEPTED executions can be scheduled; current state={self.state.value}."
            )
        if not queue_name.strip():
            raise ExecutionError("queue_name is required.")
        if not task_id.strip():
            raise ExecutionError("task_id is required.")

        return replace(
            self,
            state=ExecutionState.SCHEDULED,
            queue_name=queue_name.strip(),
            task_id=task_id.strip(),
            updated_at=now or _utc_now(),
        )

    def execution_eligibility(
        self,
        *,
        now: datetime | None = None,
        requested_revision: int | None = None,
    ) -> tuple[bool, str]:
        now = now or _utc_now()
        _require_timezone_aware(now, "now")

        if self.state == ExecutionState.CANCELLED:
            return False, "CANCELLED"
        if self.state == ExecutionState.COMPLETED:
            return False, "ALREADY_COMPLETED"
        if self.state == ExecutionState.FAILED:
            return False, "FAILED_TERMINAL"
        if requested_revision is not None and requested_revision != self.schedule_revision:
            return False, "STALE_REVISION"
        if self.state != ExecutionState.SCHEDULED:
            return False, f"INVALID_STATE:{self.state.value}"
        if now < self.scheduled_time:
            return False, "NOT_DUE"
        return True, "ELIGIBLE"

    def begin_execution(
        self,
        *,
        now: datetime | None = None,
        requested_revision: int | None = None,
    ) -> "Execution":
        eligible, reason = self.execution_eligibility(
            now=now, requested_revision=requested_revision
        )
        if not eligible:
            raise ExecutionError(f"Execution is not eligible: {reason}.")
        return replace(
            self,
            state=ExecutionState.EXECUTING,
            updated_at=now or _utc_now(),
        )

    def complete(
        self,
        *,
        result: Mapping[str, Any] | None = None,
        downstream_reference_id: str | None = None,
        downstream_result: Mapping[str, Any] | None = None,
        now: datetime | None = None,
    ) -> "Execution":
        if self.state != ExecutionState.EXECUTING:
            raise ExecutionError(
                f"Only EXECUTING executions can complete; current state={self.state.value}."
            )
        return replace(
            self,
            state=ExecutionState.COMPLETED,
            execution_result=dict(result or {}),
            downstream_reference_id=downstream_reference_id,
            downstream_result=dict(downstream_result or {}) if downstream_result is not None else None,
            error=None,
            updated_at=now or _utc_now(),
        )

    def fail(
        self,
        *,
        error: str,
        result: Mapping[str, Any] | None = None,
        now: datetime | None = None,
    ) -> "Execution":
        if self.state not in {ExecutionState.SCHEDULED, ExecutionState.EXECUTING}:
            raise ExecutionError(
                f"Only SCHEDULED or EXECUTING executions can fail; current state={self.state.value}."
            )
        if not error.strip():
            raise ExecutionError("error is required.")
        return replace(
            self,
            state=ExecutionState.FAILED,
            execution_result=dict(result or {}) if result is not None else None,
            error=error.strip(),
            updated_at=now or _utc_now(),
        )

    def cancel(self, *, now: datetime | None = None) -> "Execution":
        if self.state not in {ExecutionState.ACCEPTED, ExecutionState.SCHEDULED}:
            raise ExecutionError(
                f"Cancellation is not permitted from state={self.state.value}."
            )
        return replace(
            self,
            state=ExecutionState.CANCELLED,
            updated_at=now or _utc_now(),
        )

    def modify_schedule(
        self,
        *,
        new_scheduled_time: datetime,
        new_action_payload: Mapping[str, Any] | None = None,
        now: datetime | None = None,
    ) -> "Execution":
        now = now or _utc_now()
        _require_timezone_aware(now, "now")
        _require_timezone_aware(new_scheduled_time, "new_scheduled_time")

        if self.state not in {ExecutionState.ACCEPTED, ExecutionState.SCHEDULED}:
            raise ExecutionError(
                f"Modification is not permitted from state={self.state.value}."
            )
        if new_scheduled_time <= now:
            raise ExecutionError("new_scheduled_time must be in the future.")

        # A schedule-relevant modification invalidates the old task linkage.
        return replace(
            self,
            scheduled_time=new_scheduled_time,
            action_payload=(
                dict(new_action_payload)
                if new_action_payload is not None
                else dict(self.action_payload)
            ),
            state=ExecutionState.ACCEPTED,
            schedule_revision=self.schedule_revision + 1,
            queue_name=None,
            task_id=None,
            updated_at=now,
        )

    def to_record(self) -> dict[str, Any]:
        return {
            "execution_id": self.execution_id,
            "originating_application": self.originating_application,
            "originating_reference_id": self.originating_reference_id,
            "scheduled_time": self.scheduled_time.isoformat(),
            "action_type": self.action_type,
            "action_payload": dict(self.action_payload),
            "downstream_contract": self.downstream_contract,
            "state": self.state.value,
            "schedule_revision": self.schedule_revision,
            "queue_name": self.queue_name,
            "task_id": self.task_id,
            "execution_result": dict(self.execution_result) if self.execution_result is not None else None,
            "downstream_reference_id": self.downstream_reference_id,
            "downstream_result": dict(self.downstream_result) if self.downstream_result is not None else None,
            "error": self.error,
            "created_at": self.created_at.isoformat(),
            "updated_at": self.updated_at.isoformat(),
        }
