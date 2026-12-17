from dataclasses import dataclass, field
from typing import Dict

from typing_extensions import Literal, get_args
from core.models.resources import ResourceType
from core.models.submissions import Submission

NodeState = Literal['alive','quarantine','dead']

@dataclass(kw_only=True)
class Node:
    id: str
    state: NodeState
    total_resources: Dict[ResourceType, int]
    used_resources: Dict[ResourceType, int] = field(
        default_factory=lambda: {r: 0 for r in get_args(ResourceType)}
    )

    def free_resources(self) -> Dict[ResourceType, int]:
        return {
            r: self.total_resources[r] - self.used_resources[r]
            for r in get_args(ResourceType)
        }

    def has_capacity_for(self, submission: Submission) -> bool:
        free = self.free_resources()
        return all(free[r] >= submission.resources[r] for r in get_args(ResourceType))

    def clean_resources(self):
        for resource in get_args(ResourceType):
            self.used_resources[resource] = 0

    def reserve_resources(self, submission:Submission):
        for resource in get_args(ResourceType):
            self.used_resources[resource] += submission.resources[resource]

    def release_resources(self,submission:Submission):
        for resource in get_args(ResourceType):
            self.used_resources[resource] -= submission.resources[resource]

    def clone(self) -> "Node":
        return Node(
            id=self.id,
            state=self.state,
            total_resources=dict(self.total_resources),
            used_resources=dict(self.used_resources),
        )