# Domain Models and Contracts

## Purpose and Scope

The `domain` package defines the versioned data contract for distributed Jobs and their replica instances. It contains validation rules, state values, transition rules, resource and placement declarations, retry policy calculations, and a serializable error taxonomy.

The domain is not an HTTP API and does not persist records by itself. The JSON files under `src/examples/` are sample `JobSpec` documents; no current route or service automatically accepts or submits them. A caller must parse and validate a document, while a coordinator or client-side control-plane component creates and assigns `JobInstance` records.

The public Python interface is exported from `src/domain/__init__.py` as `domain`.

## Model Overview

| Model | Contract |
| --- | --- |
| `JobSpec` | User-declared desired configuration for a Job. |
| `Job` | Job aggregate: a `JobSpec` plus control-plane-observed state and replica counts. |
| `JobInstance` | One desired replica and its latest execution attempt, assigned node, execution ID, state, and error/retry metadata. |
| `PythonCallablePayload` | JSON arguments and an importable `package.module:function` reference. The callable code is not uploaded. |
| `CommandPayload` | An argument-vector command with optional environment and working directory. |
| `ResourceRequirements` | Per-instance CPU, GPU, memory, and custom Ray resource requests. |
| `PlacementConstraints` | Required/excluded node IDs and required node labels; also declares a per-node replica limit for coordinators. |
| `RetryPolicy` | Maximum attempts, retryable error codes, exponential delay, and jitter. |
| `JobError` | A serializable error record; exception objects are not stored in the domain. |

Domain models inherit from `DomainModel`. They reject unknown fields, validate defaults, disallow direct reassignment of model fields, and reject non-finite floating-point values. Models support Pydantic JSON serialization and validation, for example `spec.model_dump_json()` and `JobSpec.model_validate_json(payload)`.

## Job Specification

`JobSpec` is schema version `1`. Its main fields are:

- `name`: trimmed, non-empty string, at most 128 characters.
- `execution_mode`: `replicated` or `batch`; defaults to `replicated`.
- `replicas`: desired replica count from 0 to 1,000. A batch Job must request at least one replica.
- `payload`: discriminated by `kind`, either `python_callable` or `command`.
- `resources`, `constraints`, and `retry_policy`: typed nested domain models.
- `timeout_seconds`: greater than zero and at most one day; defaults to 60 seconds.
- `labels`: optional non-blank metadata labels.

The serialized payload is limited to 1 MiB. This limit applies to the payload field, not the entire `JobSpec` document.

A Python callable entrypoint must use `package.module:function` notation. Its module and callable must be importable in the worker environment. `args` and `kwargs` must contain JSON-compatible values.

A command is represented as an `argv` list, not a shell command string. Arguments cannot contain NUL characters, the executable cannot be blank, and environment variable names must be valid identifiers. These schema checks do not authorize a command; see the execution boundary below.

## Resources and Placement

`ResourceRequirements` applies to each replica, not to the total Job:

- CPU defaults to `1.0`, must be greater than zero, and is capped at `1024`.
- GPU defaults to `0.0` and is in the range `0` to `1024`.
- `memory_bytes` is optional and, when provided, must be positive.
- Custom resource quantities must be positive and use valid resource names.

`PlacementConstraints` supports:

- `required_node_ids`: if non-empty, the selected node must be one of these IDs.
- `excluded_node_ids`: the selected node must not be in this list.
- `required_labels`: every key/value pair must match the selected node's labels.
- `max_replicas_per_node`: an optional coordinator-level cap.

Node ID lists must contain unique, non-blank IDs; required and excluded IDs cannot overlap. Required label keys and values cannot be blank.

## Job and Instance State

`JobState` describes aggregate control-plane state: `pending`, `scheduling`, `running`, `degraded`, `succeeded`, `stopping`, `stopped`, and `failed`. The domain permits only the transitions listed by `ALLOWED_JOB_TRANSITIONS`. Terminal states such as `succeeded`, `stopped`, and `failed` cannot be restarted through the transition helper. Only batch Jobs can succeed, and success requires all desired replicas to have succeeded with no ready or failed replicas.

`InstanceState` describes one replica: `pending`, `scheduling`, `starting`, `running`, `retrying`, `succeeded`, `failed`, `stopping`, and `stopped`. `transition_instance` validates transitions and increments `attempt_count` when entering `scheduling`. A retrying instance must carry both the error that triggered the retry and an aware `next_retry_at` timestamp. Leaving `retrying` clears that timestamp.

`JobInstance` stores UUIDs for its own ID and parent Job ID, a zero-based `replica_index` (0 through 999), attempt count (0 through 20), optional `node_id` and Ray `execution_id`, timestamps, last error, and retry time. Timestamps must be timezone-aware and are normalized to UTC.

Use `transition_job` and `transition_instance` for lifecycle changes rather than assigning states directly. The helpers return updated model values; they do not persist them.

## Retry and Error Contracts

`RetryPolicy.max_attempts` includes the initial attempt and is limited to 1 through 20. The default retryable codes are `resource_unavailable`, `no_eligible_node`, `worker_lost`, `timeout`, and `internal_error`. `should_retry(failed_attempt, code)` answers whether another attempt is permitted. `delay_after_failure(...)` returns a capped exponential-backoff delay with bounded jitter, or `None` when the error is not retryable or the attempt limit is reached.

The policy computes a decision and delay; it does not schedule a retry. The coordinator is responsible for persisting the retry time, waiting until it is due, and submitting another attempt.

`JobErrorCode` provides stable codes for validation, resource and placement failures, worker loss, execution failure, timeout, cancellation, dependency/security failures, and internal errors. `JobError` includes a message, occurrence timestamp, optional attempt and node ID, and JSON-compatible details. Serialized errors are limited to 64 KiB; messages are limited to 2,000 characters.

## Dispatcher Boundary

The current domain-aware entry point is:

```python
handle = dispatcher.submit(job_spec, assigned_instance)
```

The caller must supply a `JobInstance` in `pending` or `retrying` state with `node_id` already assigned. `Dispatcher` does not choose a node. It checks that the chosen node is alive and satisfies required/excluded node IDs and required labels. It does not enforce `max_replicas_per_node` because that requires coordinator-wide placement knowledge.

For an accepted submission, the dispatcher:

1. Transitions the supplied instance to `scheduling`, incrementing its attempt count.
2. Interprets its payload and submits the corresponding Ray task.
3. Maps CPU, GPU, memory, and custom resources to Ray task options.
4. Stores Ray's object ID as the instance `execution_id` and uses `JobSpec.timeout_seconds` as the handle's default wait timeout.
5. Returns a Ray execution handle that exposes `execution_id`, `done()`, `wait()` / `await_()`, and `cancel()`.

When `wait()` or `await_()` observes completion, the handle updates its copy of the `JobInstance` through the domain transition helpers. Successful execution progresses to `succeeded`; execution failures become `failed` with a `JobError`; cancellation is represented as `stopped` with a cancellation error. The caller should read the updated model from `handle.job_instance` and any error from `handle.job_error`.

The dispatcher does not update the aggregate `Job`, create or delete instances, select the global retry policy, schedule retries, or reconcile desired and observed state. In particular, `RetryPolicy`, `Job.execution_mode`, and desired `replicas` are domain contracts for the coordinator and are not orchestration loops implemented by `Dispatcher`.

Command payloads are executed with `shell=False` and require the executable (`argv[0]`) to be present in the dispatcher's `command_allowlist`. The allowlist is configured by the service operator; a valid `CommandPayload` by itself is not permission to execute it. Python callable payloads require the referenced module and function to be installed in the Ray worker environment.

The lower-level `submit_call`, `run`, and `shell` methods remain available for one-off calls that do not represent domain Jobs. They do not provide the `JobSpec`/`JobInstance` contract.

## Loading the Sample Specifications

The files `src/examples/job-spec.replicated.json` and `src/examples/job-spec.batch.json` illustrate the JSON representation. They are examples, not currently wired HTTP requests. A caller can validate one explicitly:

```python
from pathlib import Path
from domain import JobSpec

spec = JobSpec.model_validate_json(
    Path("src/examples/job-spec.replicated.json").read_text(encoding="utf-8")
)
```

Submitting it still requires a coordinator to create a `JobInstance`, choose an eligible node, and assign that node before calling `Dispatcher.submit`.

## Source of Truth

The implementation is in `src/domain/`:

- `jobs.py`: payloads, `JobSpec`, `Job`, and `JobInstance`.
- `resources.py`: resource requirements and placement constraints.
- `retry.py`: retry decisions and backoff delay calculation.
- `errors.py`: typed error codes and serializable error records.
- `lifecycle.py`: allowed state transitions and transition helpers.
- `base.py`: shared Pydantic configuration and UTC timestamp helpers.

Tests in `tests/test_job_domain.py` cover schema and lifecycle rules. `tests/test_dispatcher_domain.py` covers the dispatcher boundary, payload handling, resource options, placement validation, and result/error propagation.
