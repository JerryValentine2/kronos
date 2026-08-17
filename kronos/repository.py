from __future__ import annotations

from typing import Protocol

from .execution import Execution


class ExecutionRepository(Protocol):
    """Persistence contract used by Kronos core logic."""

    def save(self, execution: Execution) -> None:
        ...

    def get(self, execution_id: str) -> Execution | None:
        ...


class InMemoryExecutionRepository:
    """Test implementation. Firestore will implement the same contract later."""

    def __init__(self) -> None:
        self._items: dict[str, Execution] = {}

    def save(self, execution: Execution) -> None:
        self._items[execution.execution_id] = execution

    def get(self, execution_id: str) -> Execution | None:
        return self._items.get(execution_id)
