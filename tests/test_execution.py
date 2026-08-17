from datetime import datetime, timedelta, timezone

import pytest

from kronos.execution import Execution, ExecutionError, ExecutionState
from kronos.repository import InMemoryExecutionRepository


BASE_NOW = datetime(2026, 8, 16, 23, 0, tzinfo=timezone.utc)


def make_execution(minutes=10):
    return Execution.create(
        originating_application="clio",
        originating_reference_id="C-100",
        scheduled_time=BASE_NOW + timedelta(minutes=minutes),
        action_type="notification",
        action_payload={"message": "test"},
        downstream_contract="gabriel",
        execution_id="K-TEST",
        now=BASE_NOW,
    )


def test_create_valid_execution():
    execution = make_execution()
    assert execution.execution_id == "K-TEST"
    assert execution.state == ExecutionState.ACCEPTED
    assert execution.schedule_revision == 1


def test_rejects_past_schedule():
    with pytest.raises(ExecutionError):
        Execution.create(
            originating_application="clio",
            originating_reference_id="C-100",
            scheduled_time=BASE_NOW,
            action_type="notification",
            now=BASE_NOW,
        )


def test_mark_scheduled():
    execution = make_execution().mark_scheduled(
        queue_name="kronos-clio",
        task_id="task-1",
        now=BASE_NOW,
    )
    assert execution.state == ExecutionState.SCHEDULED
    assert execution.queue_name == "kronos-clio"
    assert execution.task_id == "task-1"


def test_not_due_is_not_eligible():
    execution = make_execution().mark_scheduled(
        queue_name="kronos-clio", task_id="task-1", now=BASE_NOW
    )
    eligible, reason = execution.execution_eligibility(now=BASE_NOW)
    assert eligible is False
    assert reason == "NOT_DUE"


def test_due_execution_can_begin_and_complete():
    execution = make_execution(minutes=1).mark_scheduled(
        queue_name="kronos-clio", task_id="task-1", now=BASE_NOW
    )
    due = BASE_NOW + timedelta(minutes=1)
    execution = execution.begin_execution(now=due, requested_revision=1)
    assert execution.state == ExecutionState.EXECUTING

    execution = execution.complete(
        result={"ok": True},
        downstream_reference_id="G-1",
        now=due + timedelta(seconds=1),
    )
    assert execution.state == ExecutionState.COMPLETED
    assert execution.execution_result == {"ok": True}


def test_cancelled_execution_no_ops_at_eligibility():
    execution = make_execution(minutes=1).mark_scheduled(
        queue_name="kronos-clio", task_id="task-1", now=BASE_NOW
    )
    execution = execution.cancel(now=BASE_NOW)
    eligible, reason = execution.execution_eligibility(
        now=BASE_NOW + timedelta(minutes=2), requested_revision=1
    )
    assert eligible is False
    assert reason == "CANCELLED"


def test_modification_increments_revision_and_invalidates_task_link():
    execution = make_execution().mark_scheduled(
        queue_name="kronos-clio", task_id="task-1", now=BASE_NOW
    )
    modified = execution.modify_schedule(
        new_scheduled_time=BASE_NOW + timedelta(hours=1),
        now=BASE_NOW,
    )
    assert modified.execution_id == execution.execution_id
    assert modified.schedule_revision == 2
    assert modified.state == ExecutionState.ACCEPTED
    assert modified.queue_name is None
    assert modified.task_id is None


def test_stale_revision_cannot_execute():
    execution = make_execution(minutes=1).mark_scheduled(
        queue_name="kronos-clio", task_id="task-2", now=BASE_NOW
    )
    execution = execution.modify_schedule(
        new_scheduled_time=BASE_NOW + timedelta(minutes=2),
        now=BASE_NOW,
    ).mark_scheduled(
        queue_name="kronos-clio",
        task_id="task-3",
        now=BASE_NOW,
    )
    eligible, reason = execution.execution_eligibility(
        now=BASE_NOW + timedelta(minutes=3), requested_revision=1
    )
    assert eligible is False
    assert reason == "STALE_REVISION"


def test_completed_execution_cannot_execute_twice():
    execution = make_execution(minutes=1).mark_scheduled(
        queue_name="kronos-clio", task_id="task-1", now=BASE_NOW
    )
    due = BASE_NOW + timedelta(minutes=1)
    execution = execution.begin_execution(now=due, requested_revision=1)
    execution = execution.complete(now=due + timedelta(seconds=1))

    eligible, reason = execution.execution_eligibility(
        now=due + timedelta(minutes=1), requested_revision=1
    )
    assert eligible is False
    assert reason == "ALREADY_COMPLETED"


def test_repository_contract_with_in_memory_adapter():
    repo = InMemoryExecutionRepository()
    execution = make_execution()
    repo.save(execution)
    assert repo.get("K-TEST") == execution
    assert repo.get("missing") is None


def test_record_serialization_preserves_traceability():
    execution = make_execution()
    record = execution.to_record()
    assert record["execution_id"] == "K-TEST"
    assert record["originating_application"] == "clio"
    assert record["originating_reference_id"] == "C-100"
    assert record["state"] == "ACCEPTED"
