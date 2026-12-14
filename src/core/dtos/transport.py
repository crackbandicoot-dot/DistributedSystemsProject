from pydantic import BaseModel

from core.models.instances import Instance
from core.models.resources import ResourceType
from core.models.submissions import Submission


class DesiredStateMessage(BaseModel):
    version: int
    desired: list[tuple[Instance, Submission]]


class Heartbeat(BaseModel):
    node_id: str
    port: int
    total_resources: dict[ResourceType, int]