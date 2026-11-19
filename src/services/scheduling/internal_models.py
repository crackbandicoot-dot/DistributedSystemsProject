from dataclasses import dataclass
import datetime
from typing import Dict
from uuid import UUID

from core.models.jobs import JobSubmission
from core.models.resources import ResourceType


@dataclass(frozen=True)
class Placement:
    """Where an active job runs and what it reserved (needed to release it)."""
    submission_id: UUID
    node_id: str
    resources: Dict[ResourceType, int]

@dataclass
class PendingSubmission:
    submission: JobSubmission
    received_at: datetime.datetime
    remaining_instances: int  # instances not yet launched