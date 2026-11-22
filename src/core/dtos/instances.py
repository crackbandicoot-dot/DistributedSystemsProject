from datetime import datetime
from uuid import UUID
from typing import Union,Literal,Optional
from dataclasses import dataclass
type InstanceStatus  =  Union[Literal['pending'],
                        Literal['running'],
                        Literal['completed'],
                        Literal['canceled']] 



@dataclass
class InstanceMetadata:
    received_at: datetime
    started_at: datetime | None = None
    completed_at: datetime | None = None

@dataclass
class InstanceOutcome:
    status_code: Optional[int] = None
    result:Optional[str] = None
    error: Optional[str]  = None

@dataclass
class Instance:
    job_id: str
    instance_id: str
    node_id:Optional[str]
    status: InstanceStatus
    outcome: InstanceOutcome
    metadata: Optional[InstanceMetadata]  #TODO improve after version v0
    
