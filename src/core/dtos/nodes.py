from typing import Literal

from pydantic.dataclasses import dataclass

from core.dtos.resources import ResourceType

type NodeState = Literal[
            'unavailable',
            'cleaning',
            'available']
@dataclass
class Node:
      node_id: str
      state: NodeState
      node_name: str
      resources_total: dict[ResourceType, int]
      resources_used:dict[ResourceType,int]
      instances:int