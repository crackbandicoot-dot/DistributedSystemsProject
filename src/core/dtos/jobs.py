from datetime import datetime
from typing import List, Optional, Dict
from pydantic import BaseModel, Field
from core.dtos.resources import ResourceType
from core.dtos.instances import Instance
from dataclasses import dataclass

class JobSubmission(BaseModel):
    docker_image_name: str = Field(
        ..., min_length=1, description="Registered task name to dispatch"
    )
    command: List[str] = Field(
        ...,description="The command to run in that image")
    
    desired_instances:int = Field(
        default=1,ge=0,description="The number of desired copies for the job"
    )

    #TODO validate all the resources are greater than 0
    resources: Dict[ResourceType,int] = Field(...,description="Task parameters")
    
    pinned_node: Optional[str] = Field(
        default=None,description="Optional node id to run the job on a specific node"
    )
class UpdatedDesiredInstances(BaseModel):
     desired_instances:int = Field(ge=0,description="The number of desired copies for the job"
    )
    
@dataclass
class JobMetadata:
    received_at: datetime
    started_at: Optional[datetime]  = None
    completed_at: Optional[datetime]  = None
    
@dataclass
class Job:
    pending:int
    running:int
    instances: list[Instance]
    spec: Optional[JobSubmission] #TODO improve after version v0
    job_metadata: Optional[JobMetadata] #TODO improve after version v0