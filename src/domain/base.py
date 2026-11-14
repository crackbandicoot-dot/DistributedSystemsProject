"""Shared primitives for JSON-serializable domain models."""

from __future__ import annotations

from datetime import datetime, timezone
from typing import TypeAlias

from pydantic import BaseModel, ConfigDict, JsonValue


JsonObject: TypeAlias = dict[str, JsonValue]


class DomainModel(BaseModel):
    """Base model: reject unknown fields and disallow direct field reassignment."""

    model_config = ConfigDict(
        extra="forbid",
        frozen=True,
        strict=True,
        validate_default=True,
        allow_inf_nan=False,
    )


def utc_now() -> datetime:
    """Return an aware UTC timestamp."""

    return datetime.now(timezone.utc)


def normalize_utc(value: datetime) -> datetime:
    """Reject naive timestamps and normalize aware values to UTC."""

    if value.tzinfo is None or value.utcoffset() is None:
        raise ValueError("timestamp must include a timezone")
    return value.astimezone(timezone.utc)
