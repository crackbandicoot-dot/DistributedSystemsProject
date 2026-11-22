"""Public domain contract for distributed Jobs."""

from .errors import JobError, JobErrorCode
from .jobs import (
    CommandPayload,
    InstanceState,
    Job,
    JobExecutionMode,
    JobInstance,
    JobPayload,
    JobSpec,
    JobState,
    PythonCallablePayload,
)
from .lifecycle import (
    ALLOWED_INSTANCE_TRANSITIONS,
    ALLOWED_JOB_TRANSITIONS,
    InvalidStateTransition,
    transition_instance,
    transition_job,
)
from .resources import PlacementConstraints, ResourceRequirements
from .retry import RetryPolicy

__all__ = [
    "ALLOWED_INSTANCE_TRANSITIONS",
    "ALLOWED_JOB_TRANSITIONS",
    "CommandPayload",
    "InstanceState",
    "InvalidStateTransition",
    "Job",
    "JobError",
    "JobExecutionMode",
    "JobErrorCode",
    "JobInstance",
    "JobPayload",
    "JobSpec",
    "JobState",
    "PlacementConstraints",
    "PythonCallablePayload",
    "ResourceRequirements",
    "RetryPolicy",
    "transition_instance",
    "transition_job",
]
