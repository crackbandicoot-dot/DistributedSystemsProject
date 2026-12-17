## Submission
from dataclasses import dataclass, field
from typing import Dict, List
from uuid import uuid4

from core.models.resources import ResourceType


@dataclass(kw_only=True)
class Submission:
    resources: Dict[ResourceType, int]
    image: str
    command: List[str]
    id: str = field(default_factory=lambda: str(uuid4()))
    desired_instances: int = 1
    pinned_node: str | None = None

    def clone(self) -> "Submission":
        return Submission(
            resources=dict(self.resources),
            image=self.image,
            command=list(self.command),
            id=self.id,
            desired_instances=self.desired_instances,
            pinned_node=self.pinned_node,
        )