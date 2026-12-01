from datetime import datetime
from sys import stderr
from uuid import UUID
from typing import Union,Literal,Optional
from dataclasses import dataclass

from core.models.instances import Instance as InstanceModel, InstanceState

type InstanceStatus  =  Union[Literal['pending'],
                        Literal['running'],
                        Literal['completed'],
                        Literal['canceled']] 

# Model -> DTO is many-to-one (lossy). DTO -> Model picks the canonical state.
_STATE_TO_STATUS: dict[InstanceState, InstanceStatus] = {
    'pending': 'pending',
    'starting': 'pending',
    'running': 'running',
    'canceling': 'running',
    'canceled': 'canceled',
    'finished': 'completed',
}

_STATUS_TO_STATE: dict[InstanceStatus, InstanceState] = {
    'pending': 'pending',
    'running': 'running',
    'completed': 'finished',
    'canceled': 'canceled',
}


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

    def to_model(self) -> InstanceModel:
        # instance_id was generated when the model was first created, so it is preserved
        return InstanceModel(
            id=self.instance_id,
            submission_id=self.job_id,
            state=_STATUS_TO_STATE[self.status],
            node_id=self.node_id,
            stderr= self.outcome.error,
            stdout= self.outcome.result,
            status_code= self.outcome.status_code
        )

    @classmethod
    def from_model(cls, model: InstanceModel,
                   metadata: Optional[InstanceMetadata] = None) -> "Instance":
        return cls(
            job_id=model.submission_id,
            instance_id=model.id,
            node_id=model.node_id,
            status=_STATE_TO_STATUS[model.state],
            outcome=InstanceOutcome(status_code=model.status_code,
                                    result=model.stdout,
                                    error=model.stderr),
            metadata=metadata
        )