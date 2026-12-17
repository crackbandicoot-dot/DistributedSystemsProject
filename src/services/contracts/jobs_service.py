from typing import Literal, Optional, Protocol

from core.common.result import DataResult, Result
from core.dtos.instances import Instance as InstanceDTO
from core.dtos.jobs import (
    Job,
    JobSubmission,
    UpdatedDesiredInstances,
)


class JobsServiceProtocol(Protocol):
    def submit_job(self, submission: JobSubmission) -> str:
        ...

    def list_jobs(self) -> list[Job]:
        ...

    def get_job(self, job_id: str) -> Optional[Job]:
        ...

    def get_instance(self, instance_id: str) -> Optional[InstanceDTO]:
        ...

    def change_instances(
        self,
        job_id: str,
        update: UpdatedDesiredInstances,
    ) -> bool:
        ...