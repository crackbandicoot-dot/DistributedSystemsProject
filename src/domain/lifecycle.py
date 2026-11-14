"""Explicit Job state-transition rules."""

from __future__ import annotations

from datetime import datetime

from .base import normalize_utc, utc_now
from .errors import JobError
from .jobs import (
    InstanceState,
    Job,
    JobExecutionMode,
    JobInstance,
    JobState,
)


class InvalidStateTransition(ValueError):
    """Raised when a controller attempts an unsupported Job transition."""


ALLOWED_JOB_TRANSITIONS: dict[JobState, frozenset[JobState]] = {
    JobState.PENDING: frozenset(
        {JobState.SCHEDULING, JobState.STOPPING, JobState.FAILED}
    ),
    JobState.SCHEDULING: frozenset(
        {
            JobState.PENDING,
            JobState.RUNNING,
            JobState.DEGRADED,
            JobState.STOPPING,
            JobState.FAILED,
        }
    ),
    JobState.RUNNING: frozenset(
        {JobState.DEGRADED, JobState.SUCCEEDED, JobState.STOPPING, JobState.FAILED}
    ),
    JobState.DEGRADED: frozenset(
        {
            JobState.SCHEDULING,
            JobState.RUNNING,
            JobState.SUCCEEDED,
            JobState.STOPPING,
            JobState.FAILED,
        }
    ),
    JobState.SUCCEEDED: frozenset(),
    JobState.STOPPING: frozenset({JobState.STOPPED, JobState.FAILED}),
    JobState.STOPPED: frozenset(),
    JobState.FAILED: frozenset(),
}

ALLOWED_INSTANCE_TRANSITIONS: dict[InstanceState, frozenset[InstanceState]] = {
    InstanceState.PENDING: frozenset(
        {InstanceState.SCHEDULING, InstanceState.STOPPING, InstanceState.FAILED}
    ),
    InstanceState.SCHEDULING: frozenset(
        {
            InstanceState.STARTING,
            InstanceState.RETRYING,
            InstanceState.STOPPING,
            InstanceState.FAILED,
        }
    ),
    InstanceState.STARTING: frozenset(
        {
            InstanceState.RUNNING,
            InstanceState.RETRYING,
            InstanceState.STOPPING,
            InstanceState.FAILED,
        }
    ),
    InstanceState.RUNNING: frozenset(
        {
            InstanceState.RETRYING,
            InstanceState.SUCCEEDED,
            InstanceState.STOPPING,
            InstanceState.FAILED,
        }
    ),
    InstanceState.RETRYING: frozenset(
        {InstanceState.SCHEDULING, InstanceState.STOPPING, InstanceState.FAILED}
    ),
    InstanceState.SUCCEEDED: frozenset(),
    InstanceState.FAILED: frozenset(),
    InstanceState.STOPPING: frozenset({InstanceState.STOPPED, InstanceState.FAILED}),
    InstanceState.STOPPED: frozenset(),
}


def transition_job(
    job: Job,
    target: JobState,
    *,
    at: datetime | None = None,
    last_error: JobError | None = None,
) -> Job:
    """Return a new Job with an incremented version and validated transition."""

    if not isinstance(target, JobState):
        raise TypeError("target must be a JobState")
    if target == job.state:
        return job
    if target not in ALLOWED_JOB_TRANSITIONS[job.state]:
        raise InvalidStateTransition(
            f"cannot transition Job from '{job.state.value}' to '{target.value}'"
        )
    if target == JobState.SUCCEEDED:
        if job.spec.execution_mode != JobExecutionMode.BATCH:
            raise InvalidStateTransition("only batch Jobs can reach succeeded state")
        if job.succeeded_replicas != job.spec.replicas:
            raise InvalidStateTransition(
                "all desired batch replicas must succeed before Job completion"
            )
        if job.ready_replicas != 0 or job.failed_replicas != 0:
            raise InvalidStateTransition(
                "batch Job cannot complete while replicas remain ready or failed"
            )
    timestamp = normalize_utc(at or utc_now())
    updates = {"state": target, "version": job.version + 1, "updated_at": timestamp}
    if last_error is not None:
        updates["last_error"] = last_error
    return job.model_copy(update=updates)


def transition_instance(
    instance: JobInstance,
    target: InstanceState,
    *,
    at: datetime | None = None,
    next_retry_at: datetime | None = None,
    last_error: JobError | None = None,
) -> JobInstance:
    """Return a new replica record with validated transition and attempt count.

    Entering SCHEDULING increments attempt_count, including each retry cycle.
    Entering RETRYING requires a durable next_retry_at and the triggering error;
    leaving RETRYING clears next_retry_at.
    """

    if not isinstance(target, InstanceState):
        raise TypeError("target must be an InstanceState")
    if target == instance.state:
        return instance
    if target not in ALLOWED_INSTANCE_TRANSITIONS[instance.state]:
        raise InvalidStateTransition(
            "cannot transition Instance from "
            f"'{instance.state.value}' to '{target.value}'"
        )

    timestamp = normalize_utc(at or utc_now())
    normalized_retry_at = (
        normalize_utc(next_retry_at) if next_retry_at is not None else None
    )
    effective_error = last_error or instance.last_error
    if target == InstanceState.RETRYING and normalized_retry_at is None:
        raise ValueError("next_retry_at is required when entering retrying state")
    if target == InstanceState.RETRYING and effective_error is None:
        raise ValueError("last_error is required when entering retrying state")
    if (
        effective_error is not None
        and effective_error.attempt is not None
        and effective_error.attempt > instance.attempt_count
    ):
        raise ValueError("last_error.attempt cannot exceed attempt_count")
    if (
        target == InstanceState.RETRYING
        and effective_error is not None
        and effective_error.attempt is not None
        and effective_error.attempt != instance.attempt_count
    ):
        raise ValueError("retrying error must match the failed attempt")
    if target != InstanceState.RETRYING and normalized_retry_at is not None:
        raise ValueError("next_retry_at is only valid when entering retrying state")

    attempt_count = instance.attempt_count
    if target == InstanceState.SCHEDULING:
        if attempt_count >= 20:
            raise ValueError("instance attempt_count cannot exceed 20")
        attempt_count += 1

    updates = {
        "state": target,
        "attempt_count": attempt_count,
        "updated_at": timestamp,
        "next_retry_at": normalized_retry_at,
    }
    if last_error is not None:
        updates["last_error"] = last_error
    return instance.model_copy(update=updates)
