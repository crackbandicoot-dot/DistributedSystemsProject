"""Retry policy and capped exponential backoff with bounded jitter."""

from __future__ import annotations

import random
from typing import Annotated, Callable

from pydantic import Field, field_validator, model_validator

from .base import DomainModel
from .errors import JobErrorCode

_DEFAULT_RETRYABLE_ERRORS = [
    JobErrorCode.RESOURCE_UNAVAILABLE,
    JobErrorCode.NO_ELIGIBLE_NODE,
    JobErrorCode.WORKER_LOST,
    JobErrorCode.TIMEOUT,
    JobErrorCode.INTERNAL_ERROR,
]


class RetryPolicy(DomainModel):
    """Retry settings; max_attempts includes the initial execution attempt."""

    max_attempts: int = Field(default=3, ge=1, le=20)
    initial_delay_seconds: float = Field(default=1.0, ge=0, le=3_600)
    max_delay_seconds: float = Field(default=30.0, ge=0, le=86_400)
    multiplier: float = Field(default=2.0, ge=1, le=10)
    jitter: float = Field(default=0.2, ge=0, le=1)
    retry_on: list[Annotated[JobErrorCode, Field(strict=False)]] = Field(
        default_factory=lambda: list(_DEFAULT_RETRYABLE_ERRORS)
    )

    @field_validator("retry_on")
    @classmethod
    def retry_codes_must_be_unique(
        cls, value: list[JobErrorCode]
    ) -> list[JobErrorCode]:
        if len(value) != len(set(value)):
            raise ValueError("retry_on cannot contain duplicate error codes")
        return value

    @model_validator(mode="after")
    def initial_delay_cannot_exceed_maximum(self) -> "RetryPolicy":
        if self.initial_delay_seconds > self.max_delay_seconds:
            raise ValueError("initial_delay_seconds cannot exceed max_delay_seconds")
        return self

    def should_retry(self, failed_attempt: int, error_code: JobErrorCode) -> bool:
        """Return whether another attempt is permitted after this failure."""

        if failed_attempt < 1:
            raise ValueError("failed_attempt must be one-based and >= 1")
        return failed_attempt < self.max_attempts and error_code in self.retry_on

    def delay_after_failure(
        self,
        failed_attempt: int,
        error_code: JobErrorCode,
        *,
        random_value: float | None = None,
        random_source: Callable[[], float] = random.random,
    ) -> float | None:
        """Return the next delay, or None when the failure must not be retried.

        `random_value` is exposed for deterministic tests. In production callers
        normally omit it and use the supplied random source.
        """

        if not self.should_retry(failed_attempt, error_code):
            return None

        base_delay = min(
            self.max_delay_seconds,
            self.initial_delay_seconds * self.multiplier ** (failed_attempt - 1),
        )
        sample = random_source() if random_value is None else random_value
        if not 0 <= sample <= 1:
            raise ValueError("random_value must be between 0 and 1")
        jitter_factor = 1 + ((2 * sample) - 1) * self.jitter
        return min(self.max_delay_seconds, max(0.0, base_delay * jitter_factor))
