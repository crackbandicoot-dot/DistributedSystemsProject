"""Ports: where the scheduler's state lives.

The Scheduler talks to these Protocols only, so tests can pass a fake and a
database-backed implementation can replace the in-memory one later.
"""
from typing import Dict, List, Optional, Protocol, Tuple
from uuid import UUID

from core.models.internal import PendingSubmission, Placement
from core.models.jobs import Job
from core.models.resources import ResourceType


class SubmissionRepository(Protocol):
    def add(self, submission_id: UUID, pending: PendingSubmission) -> None: ...

    def get(self, submission_id: UUID) -> Optional[PendingSubmission]:
        """Any submission ever added, including fully launched ones."""
        ...

    def list_pending(self) -> List[Tuple[UUID, PendingSubmission]]:
        """Submissions that still have instances waiting, oldest first.
        Returns a snapshot, so callers may launch while iterating."""
        ...


class JobRepository(Protocol):
    def add(self, job_id: UUID, job: Job, placement: Placement) -> None:
        """Store a newly launched job. It starts active and holds the
        resources described by its placement."""
        ...

    def get(self, job_id: UUID) -> Optional[Job]:
        """Active or ended."""
        ...

    def list_by_submission(self, submission_id: UUID) -> List[Job]:
        """Every job launched for the submission, in launch order."""
        ...

    def used_on(self, node_id: str) -> Dict[ResourceType, int]:
        """Resources reserved on the node by active jobs (derived, never stored
        by the caller). Every ResourceType is present in the result."""
        ...

    def end(self, job_id: UUID) -> Job:
        """Mark an active job as ended and free its reservation.
        Raises KeyError if the job is unknown or already ended."""
        ...
