"""Stable error taxonomy shared by the control plane and execution adapters."""

from __future__ import annotations

from datetime import datetime
from enum import StrEnum

from pydantic import Field, field_validator, model_validator

from .base import DomainModel, JsonObject, normalize_utc, utc_now


class JobErrorCode(StrEnum):
    VALIDATION_ERROR = "validation_error"
    RESOURCE_UNAVAILABLE = "resource_unavailable"
    NO_ELIGIBLE_NODE = "no_eligible_node"
    WORKER_LOST = "worker_lost"
    EXECUTION_FAILED = "execution_failed"
    TIMEOUT = "timeout"
    CANCELLED = "cancelled"
    DEPENDENCY_ERROR = "dependency_error"
    SECURITY_POLICY_VIOLATION = "security_policy_violation"
    INTERNAL_ERROR = "internal_error"


class JobError(DomainModel):
    """A serializable failure record; exception objects are never persisted."""

    code: JobErrorCode = Field(strict=False)
    message: str = Field(min_length=1, max_length=2_000)
    occurred_at: datetime = Field(default_factory=utc_now)
    attempt: int | None = Field(default=None, ge=1)
    node_id: str | None = Field(default=None, min_length=1, max_length=256)
    details: JsonObject = Field(default_factory=dict)

    @field_validator("occurred_at")
    @classmethod
    def timestamp_must_be_timezone_aware(cls, value: datetime) -> datetime:
        return normalize_utc(value)

    @model_validator(mode="after")
    def details_must_fit_size_limit(self) -> "JobError":
        if len(self.model_dump_json().encode("utf-8")) > 65_536:
            raise ValueError("serialized error details exceed the 64 KiB limit")
        return self
