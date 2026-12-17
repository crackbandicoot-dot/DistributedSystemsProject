from datetime import datetime
from typing import List, Optional, Dict
from pydantic import BaseModel, Field
from core.dtos.resources import ResourceType
from core.dtos.instances import Instance
from core.models.instances import Instance as InstanceModel
from core.models.submissions import Submission
from dataclasses import dataclass

class JobSubmission(BaseModel):
    docker_image_name: str = Field(
        ..., min_length=1, description="Registered task name to dispatch"
    )
    command: List[str] = Field(
        ..., description="The command to run in that image, as an argv list. Items may contain spaces, e.g. ['sh', '-c', 'sleep 10 && echo hi']"
    )

    desired_instances: int = Field(
        default=1, ge=0, description="The number of desired copies for the job"
    )

    #TODO validate all the resources are greater than 0
    resources: Dict[ResourceType, int] = Field(..., description="Task parameters")

    pinned_node: Optional[str] = Field(
        default=None, description="Optional node id to run the job on a specific node"
    )

    def to_model(self, submission_id: Optional[str] = None) -> Submission:
        # If no id is given, the model generates one
        extra = {"id": submission_id} if submission_id is not None else {}
        return Submission(
            resources=dict(self.resources),
            image=self.docker_image_name,
            command=list(self.command),
            desired_instances=self.desired_instances,
            pinned_node=self.pinned_node,
            **extra,
        )

    @classmethod
    def from_model(cls, submission: Submission) -> "JobSubmission":
        return cls(
            docker_image_name=submission.image,
            command=list(submission.command),
            desired_instances=submission.desired_instances,
            resources=dict(submission.resources),
            pinned_node=submission.pinned_node,
        )

class UpdatedDesiredInstances(BaseModel):
    desired_instances: int = Field(
        ge=0, description="The number of desired copies for the job"
    )

@dataclass
class JobMetadata:
    received_at: datetime
    started_at: Optional[datetime] = None
    completed_at: Optional[datetime] = None

@dataclass
class Job:
    pending: int
    running: int
    instances: list[Instance]
    spec: Optional[JobSubmission] #TODO improve after version v0
    job_metadata: Optional[JobMetadata] #TODO improve after version v0