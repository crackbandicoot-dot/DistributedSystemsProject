from dataclasses import dataclass
from typing import List
from uuid import UUID

from core.models.jobs import Job


@dataclass
class SubmissionStatus:
    submission_id: UUID
    pending_instances: int
    jobs: List[Job]