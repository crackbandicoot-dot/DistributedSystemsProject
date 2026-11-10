from datetime import datetime
from uuid import UUID
from typing import Union,Literal,List,Optional
from pydantic import BaseModel, Field

type JobStatus  = Union[Literal['pending'], 
                        Literal['running'],
                        Literal['completed'],
                        Literal['failed'],
                        Literal['canceled']] 


class Resources(BaseModel):
    num_cpus:float = Field(...,ge=0,description="The numbers of CPUs needed by the job, a floating point means percentage," \
        " so 0.5 is 50% of that CPU time")
    
    ram_gb:float = Field(...,ge=0,description="The number of ram in GB needed by the job")
    
    space_gb:float = Field(...,ge=0,description="The number of disk space in GB needed by the job")


class JobSubmission(BaseModel):

    job_name: Optional[str] = Field(
        default=None,description="A human readable id for the job"
    )
    docker_image_name: str = Field(
        ..., min_length=1, description="Registered task name to dispatch"
    )
    command: List[str] = Field(
        ...,description="The command to run in that image")
    
    desired_instances:int = Field(
        default=1,ge=0,description="The number of desired copies for the job"
    )
    resources: Resources = Field(...,description="Task parameters")

class JobMetadata(BaseModel):
    submitted_at: datetime
    started_at: datetime | None = None
    completed_at: datetime | None = None

class JobOutcome(BaseModel):
    status_code: Optional[int] = None
    result:Optional[str] = None
    error: Optional[str]  = None

class Job(BaseModel):
    job_id: UUID
    job_name: str
    status: JobStatus
    outcome: JobOutcome
    metadata: JobMetadata

class JobListResponse(BaseModel):
    items: list[Job]
    total: int = Field(..., ge=0)