# Kronos Step 1 — Execution Module

Deterministic Python core for the Kronos execution lifecycle.

## Included

- `kronos/execution.py`
  - Execution model
  - Lifecycle states
  - creation validation
  - scheduling transition
  - execution eligibility
  - cancellation
  - modification/revision handling
  - completion/failure
  - serialization
- `kronos/repository.py`
  - persistence Protocol
  - in-memory repository used for tests
- `tests/test_execution.py`
  - contract-level tests independent of Google Cloud

## Deliberately excluded from Step 1

- Firestore
- Google Cloud Tasks
- Cloud Run
- Gabriel
- authentication/authorization infrastructure
- AI/LLM/model code

Those are later adapters around this deterministic core.
