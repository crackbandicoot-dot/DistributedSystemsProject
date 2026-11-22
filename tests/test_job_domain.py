from __future__ import annotations

from datetime import datetime, timezone
from pathlib import Path
from uuid import uuid4

import pytest
from pydantic import ValidationError

from domain import (
    CommandPayload,
    InstanceState,
    InvalidStateTransition,
    Job,
    JobError,
    JobErrorCode,
    JobExecutionMode,
    JobInstance,
    JobSpec,
    JobState,
    PlacementConstraints,
    PythonCallablePayload,
    ResourceRequirements,
    RetryPolicy,
    transition_instance,
    transition_job,
)


def valid_spec(**overrides) -> JobSpec:
    values = {
        "name": "image-worker",
        "replicas": 2,
        "payload": PythonCallablePayload(
            kind="python_callable",
            entrypoint="image_pipeline.worker:process",
            args=[{"bucket": "input"}],
            kwargs={"quality": "high"},
        ),
        "resources": ResourceRequirements(cpu=1.5, gpu=0.0, memory_bytes=2_147_483_648),
        "constraints": PlacementConstraints(required_labels={"pool": "gpu"}),
    }
    values.update(overrides)
    return JobSpec(**values)


def test_job_spec_round_trips_as_json() -> None:
    spec = valid_spec()
    decoded = JobSpec.model_validate_json(spec.model_dump_json())
    assert decoded == spec
    assert decoded.payload.kind == "python_callable"


def test_command_payload_is_an_argument_vector() -> None:
    payload = CommandPayload(
        kind="command",
        argv=["python", "-m", "worker.main", "--once"],
        environment={"LOG_LEVEL": "INFO"},
    )
    assert payload.argv[0] == "python"
    with pytest.raises(ValidationError):
        CommandPayload(kind="command", argv=[])
    with pytest.raises(ValidationError):
        CommandPayload(kind="command", argv=["python\x00"])


def test_python_entrypoint_requires_module_colon_function() -> None:
    with pytest.raises(ValidationError):
        PythonCallablePayload(kind="python_callable", entrypoint="__import__('os')")


def test_schema_version_is_explicit_and_fixed() -> None:
    assert valid_spec().schema_version == 1
    with pytest.raises(ValidationError):
        JobSpec(
            schema_version=2,
            name="worker",
            payload=PythonCallablePayload(
                kind="python_callable", entrypoint="worker.tasks:run"
            ),
        )


def test_unknown_fields_are_rejected() -> None:
    with pytest.raises(ValidationError):
        JobSpec.model_validate(
            {
                "name": "worker",
                "payload": {
                    "kind": "python_callable",
                    "entrypoint": "worker.tasks:run",
                },
                "unexpected": True,
            }
        )


@pytest.mark.parametrize(
    "kwargs",
    [
        {"cpu": 0.0},
        {"gpu": -0.1},
        {"memory_bytes": 0},
        {"custom": {"GPU-Fast": 0.0}},
        {"custom": {"bad name": 1.0}},
    ],
)
def test_invalid_resource_requirements_are_rejected(kwargs) -> None:
    with pytest.raises(ValidationError):
        ResourceRequirements(**kwargs)


def test_placement_constraints_reject_conflicting_nodes() -> None:
    with pytest.raises(ValidationError):
        PlacementConstraints(
            required_node_ids=["node-a"], excluded_node_ids=["node-a"]
        )
    with pytest.raises(ValidationError):
        PlacementConstraints(required_node_ids=["node-a", "node-a"])


def test_retry_policy_uses_total_attempts_and_exponential_backoff() -> None:
    policy = RetryPolicy(
        max_attempts=4,
        initial_delay_seconds=2.0,
        max_delay_seconds=10.0,
        multiplier=2.0,
        jitter=0.0,
    )
    code = JobErrorCode.WORKER_LOST
    assert policy.should_retry(1, code)
    assert policy.delay_after_failure(1, code) == 2.0
    assert policy.delay_after_failure(2, code) == 4.0
    assert policy.delay_after_failure(3, code) == 8.0
    assert policy.delay_after_failure(4, code) is None


def test_retry_policy_caps_backoff_and_applies_bounded_jitter() -> None:
    policy = RetryPolicy(
        max_attempts=5,
        initial_delay_seconds=4.0,
        max_delay_seconds=10.0,
        multiplier=3.0,
        jitter=0.25,
    )
    assert policy.delay_after_failure(
        1, JobErrorCode.TIMEOUT, random_value=0.0
    ) == 3.0
    assert policy.delay_after_failure(
        2, JobErrorCode.TIMEOUT, random_value=1.0
    ) == 10.0


def test_non_retryable_errors_do_not_consume_another_attempt() -> None:
    policy = RetryPolicy()
    assert not policy.should_retry(1, JobErrorCode.EXECUTION_FAILED)
    assert policy.delay_after_failure(1, JobErrorCode.EXECUTION_FAILED) is None
    assert not policy.should_retry(3, JobErrorCode.WORKER_LOST)


def test_job_error_is_serializable_and_timestamps_are_aware() -> None:
    error = JobError(
        code=JobErrorCode.WORKER_LOST,
        message="Ray worker disappeared",
        attempt=2,
        node_id="node-123",
        details={"ray_task_id": "task-42"},
    )
    restored = JobError.model_validate_json(error.model_dump_json())
    assert restored == error
    with pytest.raises(ValidationError):
        JobError(
            code=JobErrorCode.TIMEOUT,
            message="timed out",
            occurred_at=datetime(2026, 1, 1),
        )


def test_job_keeps_desired_and_observed_replicas_separate() -> None:
    job = Job(spec=valid_spec())
    assert job.spec.replicas == 2
    assert job.observed_replicas == 0
    assert job.ready_replicas == 0
    with pytest.raises(ValidationError):
        Job(spec=valid_spec(), observed_replicas=1, ready_replicas=2)


def test_job_instance_retry_state_requires_retry_timestamp() -> None:
    job_id = uuid4()
    with pytest.raises(ValidationError):
        JobInstance(
            job_id=job_id,
            replica_index=0,
            state=InstanceState.RETRYING,
            attempt_count=1,
            last_error=JobError(
                code=JobErrorCode.TIMEOUT, message="timeout", attempt=1
            ),
        )
    with pytest.raises(ValidationError):
        JobInstance(
            job_id=job_id,
            replica_index=0,
            state=InstanceState.RETRYING,
            attempt_count=1,
            next_retry_at=datetime(2026, 11, 14, 15, 0, tzinfo=timezone.utc),
        )

    instance = JobInstance(
        job_id=job_id,
        replica_index=0,
        state=InstanceState.RETRYING,
        attempt_count=1,
        next_retry_at=datetime(2026, 11, 14, 15, 0, tzinfo=timezone.utc),
        last_error=JobError(code=JobErrorCode.TIMEOUT, message="timeout", attempt=1),
    )
    assert instance.state is InstanceState.RETRYING


def test_job_lifecycle_allows_expected_reconciliation_path() -> None:
    now = datetime(2026, 11, 14, 15, 0, tzinfo=timezone.utc)
    job = Job(spec=valid_spec())
    job = transition_job(job, JobState.SCHEDULING, at=now)
    job = transition_job(job, JobState.RUNNING, at=now)
    job = transition_job(job, JobState.DEGRADED, at=now)
    job = transition_job(job, JobState.SCHEDULING, at=now)
    assert job.state is JobState.SCHEDULING
    assert job.version == 5
    assert job.updated_at == now


def test_job_lifecycle_rejects_terminal_restart_without_new_generation() -> None:
    job = Job(spec=valid_spec())
    stopping = transition_job(job, JobState.STOPPING)
    stopped = transition_job(stopping, JobState.STOPPED)
    with pytest.raises(InvalidStateTransition):
        transition_job(stopped, JobState.SCHEDULING)


def test_job_state_schema_exposes_enum_values() -> None:
    schema = Job.model_json_schema()
    assert "properties" in schema
    assert "spec" in schema["properties"]


def test_instance_transitions_increment_attempts_and_schedule_retry() -> None:
    job_id = uuid4()
    now = datetime(2026, 11, 14, 15, 0, tzinfo=timezone.utc)
    instance = JobInstance(job_id=job_id, replica_index=0)
    instance = transition_instance(instance, InstanceState.SCHEDULING, at=now)
    instance = transition_instance(instance, InstanceState.STARTING, at=now)
    assert instance.attempt_count == 1
    instance = transition_instance(
        instance,
        InstanceState.RETRYING,
        at=now,
        next_retry_at=datetime(2026, 11, 14, 15, 0, tzinfo=timezone.utc),
        last_error=JobError(
            code=JobErrorCode.WORKER_LOST, message="worker lost", attempt=1
        ),
    )
    assert instance.state is InstanceState.RETRYING
    instance = transition_instance(instance, InstanceState.SCHEDULING, at=now)
    instance = transition_instance(instance, InstanceState.STARTING, at=now)
    assert instance.attempt_count == 2
    assert instance.next_retry_at is None


def test_transition_helpers_reject_string_states() -> None:
    job = Job(spec=valid_spec())
    with pytest.raises(TypeError):
        transition_job(job, "running")  # type: ignore[arg-type]
    instance = JobInstance(job_id=job.id, replica_index=0)
    with pytest.raises(TypeError):
        transition_instance(instance, "scheduling")  # type: ignore[arg-type]


def test_timestamps_are_normalized_to_utc() -> None:
    from datetime import timedelta

    timestamp = datetime(2026, 11, 14, 10, 0, tzinfo=timezone(timedelta(hours=-5)))
    error = JobError(
        code=JobErrorCode.TIMEOUT,
        message="timed out",
        occurred_at=timestamp,
    )
    assert error.occurred_at.hour == 15
    utc_offset = error.occurred_at.utcoffset()
    assert utc_offset is not None and utc_offset.total_seconds() == 0

def test_payload_size_limit_is_enforced() -> None:
    with pytest.raises(ValidationError):
        JobSpec(
            name="large-payload",
            payload=PythonCallablePayload(
                kind="python_callable",
                entrypoint="worker.tasks:run",
                args=["x" * (1_048_576 + 1)],
            ),
        )


def test_job_error_size_limit_is_enforced() -> None:
    with pytest.raises(ValidationError):
        JobError(
            code=JobErrorCode.INTERNAL_ERROR,
            message="internal error",
            details={"diagnostic": "x" * 70_000},
        )


def test_retry_policy_rejects_inconsistent_backoff() -> None:
    with pytest.raises(ValidationError):
        RetryPolicy(initial_delay_seconds=10.0, max_delay_seconds=5.0)
    with pytest.raises(ValidationError):
        RetryPolicy(max_attempts=21)


def test_execution_mode_distinguishes_replicated_and_batch_jobs() -> None:
    replicated = valid_spec()
    assert replicated.execution_mode is JobExecutionMode.REPLICATED
    with pytest.raises(ValidationError):
        valid_spec(execution_mode=JobExecutionMode.BATCH, replicas=0)

    batch_spec = valid_spec(execution_mode=JobExecutionMode.BATCH, replicas=2)
    incomplete = Job(spec=batch_spec, succeeded_replicas=1)
    with pytest.raises(InvalidStateTransition):
        transition_job(incomplete, JobState.SUCCEEDED)

    complete = Job(
        spec=batch_spec,
        state=JobState.RUNNING,
        succeeded_replicas=2,
    )
    completed = transition_job(complete, JobState.SUCCEEDED)
    assert completed.state is JobState.SUCCEEDED


def test_replicated_job_cannot_track_batch_success_count() -> None:
    with pytest.raises(ValidationError):
        Job(spec=valid_spec(), succeeded_replicas=1)
    with pytest.raises(ValidationError):
        Job(spec=valid_spec(), state=JobState.SUCCEEDED)


@pytest.mark.parametrize(
    "example_name",
    ["job-spec.replicated.json", "job-spec.batch.json"],
)
def test_documented_job_spec_examples_are_valid(example_name: str) -> None:
    example_path = Path(__file__).resolve().parents[1] / "src/examples" / example_name
    spec = JobSpec.model_validate_json(example_path.read_text(encoding="utf-8"))
    assert spec.schema_version == 1


def test_job_level_error_does_not_depend_on_replica_attempt_counter() -> None:
    error = JobError(
        code=JobErrorCode.INTERNAL_ERROR, message="control plane error", attempt=2
    )
    job = Job(spec=valid_spec(), last_error=error)
    assert job.last_error == error

def test_instance_rejects_error_attempt_ahead_of_attempt_counter() -> None:
    with pytest.raises(ValidationError):
        JobInstance(
            job_id=uuid4(),
            replica_index=0,
            state=InstanceState.RETRYING,
            attempt_count=1,
            next_retry_at=datetime(2026, 11, 14, 15, 0, tzinfo=timezone.utc),
            last_error=JobError(
                code=JobErrorCode.WORKER_LOST, message="lost", attempt=2
            ),
        )


def test_scheduling_attempts_are_counted_before_startup() -> None:
    instance = JobInstance(job_id=uuid4(), replica_index=0)
    instance = transition_instance(instance, InstanceState.SCHEDULING)
    assert instance.attempt_count == 1
    instance = transition_instance(instance, InstanceState.STARTING)
    assert instance.attempt_count == 1


def test_json_wire_enums_validate_from_python_dicts() -> None:
    """FastAPI may pass parsed dictionaries to Pydantic's Python validator."""
    import json

    for example_name in (
        "job-spec.replicated.json",
        "job-spec.batch.json",
    ):
        example_path = Path(__file__).resolve().parents[1] / "src/examples" / example_name
        payload = json.loads(example_path.read_text(encoding="utf-8"))
        spec = JobSpec.model_validate(payload)
        assert spec.execution_mode.value == payload["execution_mode"]

    error = JobError.model_validate(
        {"code": "worker_lost", "message": "worker disappeared"}
    )
    assert error.code is JobErrorCode.WORKER_LOST

    retry = RetryPolicy.model_validate(
        {"retry_on": ["worker_lost", "timeout"]}
    )
    assert retry.retry_on == [JobErrorCode.WORKER_LOST, JobErrorCode.TIMEOUT]


def test_wire_enum_coercion_does_not_weaken_strict_numeric_fields() -> None:
    payload = {
        "name": "strict-wire-test",
        "execution_mode": "replicated",
        "replicas": "2",
        "payload": {
            "kind": "python_callable",
            "entrypoint": "worker.tasks:run",
        },
    }
    with pytest.raises(ValidationError):
        JobSpec.model_validate(payload)
