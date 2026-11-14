"""Resource requests and hard placement constraints for a Job."""

from __future__ import annotations

import re

from pydantic import Field, field_validator, model_validator

from .base import DomainModel

_RESOURCE_NAME = re.compile(r"^[A-Za-z][A-Za-z0-9_.-]{0,127}$")


class ResourceRequirements(DomainModel):
    """Resources requested by each replica, not the aggregate Job."""

    cpu: float = Field(default=1.0, gt=0, le=1024)
    gpu: float = Field(default=0.0, ge=0, le=1024)
    memory_bytes: int | None = Field(default=None, gt=0)
    custom: dict[str, float] = Field(default_factory=dict)

    @field_validator("custom")
    @classmethod
    def custom_resources_must_be_named_and_positive(
        cls, value: dict[str, float]
    ) -> dict[str, float]:
        for name, quantity in value.items():
            if not _RESOURCE_NAME.fullmatch(name):
                raise ValueError(f"invalid custom resource name: {name!r}")
            if quantity <= 0:
                raise ValueError(f"custom resource {name!r} must be positive")
        return value


class PlacementConstraints(DomainModel):
    """Hard placement filters. Empty fields impose no restriction."""

    required_node_ids: list[str] = Field(default_factory=list, max_length=256)
    excluded_node_ids: list[str] = Field(default_factory=list, max_length=256)
    required_labels: dict[str, str] = Field(default_factory=dict, max_length=64)
    max_replicas_per_node: int | None = Field(default=None, ge=1, le=1_000)

    @field_validator("required_node_ids", "excluded_node_ids")
    @classmethod
    def node_ids_must_be_unique_and_nonblank(cls, value: list[str]) -> list[str]:
        if any(not node_id.strip() for node_id in value):
            raise ValueError("node IDs cannot be blank")
        if len(value) != len(set(value)):
            raise ValueError("node IDs cannot contain duplicates")
        return value

    @field_validator("required_labels")
    @classmethod
    def labels_must_be_nonblank(cls, value: dict[str, str]) -> dict[str, str]:
        for key, label_value in value.items():
            if not key.strip() or not label_value.strip():
                raise ValueError("label keys and values cannot be blank")
        return value

    @model_validator(mode="after")
    def required_and_excluded_nodes_must_not_overlap(self) -> "PlacementConstraints":
        overlap = set(self.required_node_ids) & set(self.excluded_node_ids)
        if overlap:
            raise ValueError(
                "a node cannot be both required and excluded: "
                + ", ".join(sorted(overlap))
            )
        return self
