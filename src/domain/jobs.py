"""Job, payload, and replica-instance schemas."""

from __future__ import annotations

import re
from datetime import datetime
from enum import StrEnum
from typing import Annotated, Literal, Union
from uuid import UUID, uuid4

from pydantic import Field, StringConstraints, field_validator, model_validator

from .base import DomainModel, JsonValue, normalize_utc, utc_now
from .errors import JobError
from .resources import PlacementConstraints, ResourceRequirements
from .retry import RetryPolicy

MAX_PAYLOAD_BYTES = 1_048_576
_ENTRYPOINT = re.compile(
    r"^[A-Za-z_][A-Za-z0-9_]*(?:\.[A-Za-z_][A-Za-z0-9_]*)*:[A-Za-z_][A-Za-z0-9_]*$"
)

JobName = Annotated[
    str,
    StringConstraints(strip_whitespace=True, min_length=1, max_length=128),
]


class PythonCallablePayload(DomainModel):
    """Reference to an importable callable; executable source is not uploaded."""

    kind: Literal["python_callable"]
    entrypoint: str = Field(min_length=3, max_length=256)
    args: list[JsonValue] = Field(default_factory=list, max_length=256)
    kwargs: dict[str, JsonValue] = Field(default_factory=dict, max_length=256)

    @field_validator("entrypoint")
    @classmethod
    def entrypoint_must_be_module_and_function(cls, value: str) -> str:
        if not _ENTRYPOINT.fullmatch(value):
            raise ValueError("entrypoint must use 'package.module:function' notation")
        return value


class CommandPayload(DomainModel):
    """Argument-vector command; execution must use shell=False and an allowlist."""

    kind: Literal["command"]
    argv: list[str] = Field(min_length=1, max_length=256)
    environment: dict[str, str] = Field(default_factory=dict, max_length=128)
    working_directory: str | None = Field(default=None, max_length=1_024)

    @field_validator("argv")
    @classmethod
    def argv_must_not_contain_blank_or_nul_arguments(
        cls, value: list[str]
    ) -> list[str]:
        if any("\x00" in arg for arg in value):
            raise ValueError("argv cannot contain NUL characters")
        if not value[0].strip():
            raise ValueError("argv[0] (the executable) cannot be blank")
        return value

    @field_validator("environment")
    @classmethod
    def environment_keys_must_be_valid(cls, value: dict[str, str]) -> dict[str, str]:
        for key, env_value in value.items():
            if not re.fullmatch(r"[A-Za-z_][A-Za-z0-9_]*", key):
                raise ValueError(f"invalid environment variable name: {key!r}")
            if "\x00" in env_value:
                raise ValueError("environment values cannot contain NUL characters")
        return value


JobPayload = Annotated[
    Union[PythonCallablePayload, CommandPayload], Field(discriminator="kind")
]


class JobExecutionMode(StrEnum):
    REPLICATED = "replicated"
    BATCH = "batch"


class JobSpec(DomainModel):
    """User-declared desired state and execution contract for a distributed Job."""

    schema_version: Literal[1] = 1
    name: JobName
    execution_mode: JobExecutionMode = Field(
        default=JobExecutionMode.REPLICATED, strict=False
    )
    replicas: int = Field(default=1, ge=0, le=1_000)
    payload: JobPayload
    resources: ResourceRequirements = Field(default_factory=ResourceRequirements)
    constraints: PlacementConstraints = Field(default_factory=PlacementConstraints)
    retry_policy: RetryPolicy = Field(default_factory=RetryPolicy)
    timeout_seconds: float = Field(default=60.0, gt=0, le=86_400)
    labels: dict[str, str] = Field(default_factory=dict, max_length=64)

    @field_validator("labels")
    @classmethod
    def metadata_labels_must_be_nonblank(cls, value: dict[str, str]) -> dict[str, str]:
        for key, label_value in value.items():
            if not key.strip() or not label_value.strip():
                raise ValueError("label keys and values cannot be blank")
        return value

    @model_validator(mode="after")
    def validate_spec_invariants(self) -> "JobSpec":
        if self.execution_mode == JobExecutionMode.BATCH and self.replicas == 0:
            raise ValueError("batch Jobs must request at least one replica")
        payload_size = len(self.payload.model_dump_json().encode("utf-8"))
        if payload_size > MAX_PAYLOAD_BYTES:
            raise ValueError(
                f"serialized payload exceeds the {MAX_PAYLOAD_BYTES}-byte limit"
            )
        return self


class JobState(StrEnum):
    PENDING = "pending"
    SCHEDULING = "scheduling"
    RUNNING = "running"
    DEGRADED = "degraded"
    SUCCEEDED = "succeeded"
    STOPPING = "stopping"
    STOPPED = "stopped"
    FAILED = "failed"


class InstanceState(StrEnum):
    PENDING = "pending"
    SCHEDULING = "scheduling"
    STARTING = "starting"
    RUNNING = "running"
    RETRYING = "retrying"
    SUCCEEDED = "succeeded"
    FAILED = "failed"
    STOPPING = "stopping"
    STOPPED = "stopped"


class Job(DomainModel):
    """Persistable Job aggregate: desired spec plus observed control-plane status."""

    id: UUID = Field(default_factory=uuid4)
    spec: JobSpec
    state: JobState = Field(default=JobState.PENDING, strict=False)
    observed_replicas: int = Field(default=0, ge=0)
    ready_replicas: int = Field(default=0, ge=0)
    failed_replicas: int = Field(default=0, ge=0)
    succeeded_replicas: int = Field(default=0, ge=0)
    generation: int = Field(default=1, ge=1)
    version: int = Field(default=1, ge=1)
    last_error: JobError | None = None
    created_at: datetime = Field(default_factory=utc_now)
    updated_at: datetime = Field(default_factory=utc_now)

    @field_validator("created_at", "updated_at")
    @classmethod
    def timestamps_must_be_aware(cls, value: datetime) -> datetime:
        return normalize_utc(value)

    @model_validator(mode="after")
    def ready_replicas_cannot_exceed_observed(self) -> "Job":
        if self.ready_replicas > self.observed_replicas:
            raise ValueError("ready_replicas cannot exceed observed_replicas")
        if self.failed_replicas > self.spec.replicas:
            raise ValueError("failed_replicas cannot exceed desired replicas")
        if self.succeeded_replicas > self.spec.replicas:
            raise ValueError("succeeded_replicas cannot exceed desired replicas")
        if (
            self.spec.execution_mode == JobExecutionMode.REPLICATED
            and self.succeeded_replicas != 0
        ):
            raise ValueError("succeeded_replicas is only tracked for batch Jobs")
        if (
            self.spec.execution_mode == JobExecutionMode.BATCH
            and self.succeeded_replicas + self.failed_replicas > self.spec.replicas
        ):
            raise ValueError(
                "batch success and failure counts cannot exceed desired replicas"
            )
        if self.state == JobState.SUCCEEDED:
            if self.spec.execution_mode != JobExecutionMode.BATCH:
                raise ValueError("only batch Jobs can reach succeeded state")
            if self.succeeded_replicas != self.spec.replicas:
                raise ValueError("a batch Job succeeds only after all replicas succeed")
            if self.failed_replicas != 0 or self.ready_replicas != 0:
                raise ValueError("a succeeded Job cannot have failed or ready replicas")
        if self.updated_at < self.created_at:
            raise ValueError("updated_at cannot precede created_at")
        return self


class JobInstance(DomainModel):
    """One desired replica and its latest execution-attempt metadata."""

    id: UUID = Field(default_factory=uuid4)
    job_id: UUID
    replica_index: int = Field(ge=0, le=999)
    state: InstanceState = Field(default=InstanceState.PENDING, strict=False)
    attempt_count: int = Field(default=0, ge=0, le=20)
    node_id: str | None = Field(default=None, min_length=1, max_length=256)
    execution_id: str | None = Field(default=None, min_length=1, max_length=256)
    last_error: JobError | None = None
    next_retry_at: datetime | None = None
    created_at: datetime = Field(default_factory=utc_now)
    updated_at: datetime = Field(default_factory=utc_now)

    @field_validator("created_at", "updated_at", "next_retry_at")
    @classmethod
    def instance_timestamps_must_be_aware(
        cls, value: datetime | None
    ) -> datetime | None:
        return normalize_utc(value) if value is not None else None

    @model_validator(mode="after")
    def retry_timestamp_requires_retrying_state(self) -> "JobInstance":
        if self.next_retry_at is not None and self.state != InstanceState.RETRYING:
            raise ValueError("next_retry_at is only valid while state is 'retrying'")
        if self.state == InstanceState.RETRYING:
            if self.next_retry_at is None:
                raise ValueError("retrying instances must define next_retry_at")
            if self.last_error is None:
                raise ValueError(
                    "retrying instances must retain the error that triggered retry"
                )
        if self.state in {
            InstanceState.SCHEDULING,
            InstanceState.STARTING,
            InstanceState.RUNNING,
            InstanceState.RETRYING,
            InstanceState.SUCCEEDED,
        } and self.attempt_count < 1:
            raise ValueError(
                f"instances in state '{self.state.value}' need an execution attempt"
            )
        if (
            self.last_error is not None
            and self.last_error.attempt is not None
            and self.last_error.attempt > self.attempt_count
        ):
            raise ValueError("last_error.attempt cannot exceed attempt_count")
        if (
            self.state == InstanceState.RETRYING
            and self.last_error is not None
            and self.last_error.attempt is not None
            and self.last_error.attempt != self.attempt_count
        ):
            raise ValueError("retrying instance error must match the failed attempt")
        if self.updated_at < self.created_at:
            raise ValueError("updated_at cannot precede created_at")
        return self
