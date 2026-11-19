from datetime import datetime
from uuid import UUID
from typing import Union,Literal,List,Optional,Dict
from pydantic import BaseModel, Field
from core.models.resources import ResourceType
type JobStatus  = Union[Literal['running'],
                        Literal['completed'],
                        Literal['failed'],
                        Literal['canceled']] 



class JobSubmission(BaseModel):
    docker_image_name: str = Field(
        ..., min_length=1, description="Registered task name to dispatch"
    )
    command: List[str] = Field(
        ...,description="The command to run in that image")
    
    desired_instances:int = Field(
        default=1,ge=0,description="The number of desired copies for the job"
    )
    resources: Dict[ResourceType,int] = Field(...,description="Task parameters")

class JobMetadata(BaseModel):
    received_at: datetime
    started_at: datetime | None = None
    completed_at: datetime | None = None

class JobOutcome(BaseModel):
    status_code: Optional[int] = None
    result:Optional[str] = None
    error: Optional[str]  = None


class Job(BaseModel):
    job_id: UUID
    status: JobStatus
    outcome: JobOutcome
    metadata: JobMetadata

    # -- construction --------------------------------------------------
    @classmethod
    def new(cls, job_id: UUID, received_at: datetime) -> "Job":
        return cls(
            job_id=job_id,
            status="running",
            outcome=JobOutcome(),
            metadata=JobMetadata(received_at=received_at, started_at=datetime.now()),
        )

    # -- transitions ---------------------------------------------------
    def finish(self, status: JobStatus, outcome: JobOutcome) -> None:
        if status == "running":
            raise ValueError(f"Cannot finish job with status {status!r}")
        self.status = status
        self.outcome = outcome
        self.metadata.completed_at = datetime.now()

    def cancel(self) -> None:
        self.finish("canceled", JobOutcome())

    def fail(self, error: str) -> None:
        self.finish("failed", JobOutcome(error=error))

class JobListResponse(BaseModel):
    items: list[Job]
    total: int = Field(..., ge=0)