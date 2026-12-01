from typing import Literal

from pydantic.dataclasses import dataclass

from core.dtos.resources import ResourceType
from core.models.nodes import Node as NodeModel, NodeState as NodeStateModel

type NodeState = Literal[
            'unavailable',
            'cleaning',
            'available']

_STATE_TO_DTO: dict[NodeStateModel, NodeState] = {
    'alive': 'available',
    'quarantine': 'cleaning',
    'dead': 'unavailable',
}

_STATE_TO_MODEL: dict[NodeState, NodeStateModel] = {
    'available': 'alive',
    'cleaning': 'quarantine',
    'unavailable': 'dead',
}

@dataclass
class Node:
      node_id: str
      state: NodeState
      node_name: str
      resources_total: dict[ResourceType, int]
      resources_used:dict[ResourceType,int]
      instances:int

      def to_model(self) -> NodeModel:
          return NodeModel(
              id=self.node_id,
              state=_STATE_TO_MODEL[self.state],
              total_resources=dict(self.resources_total),
              used_resources=dict(self.resources_used),
          )

      @classmethod
      def from_model(cls, model: NodeModel, node_name: str | None = None,
                     instances: int = 0) -> "Node":
          # node_name and instances don't exist on the model, so they are optional inputs
          return cls(
              node_id=model.id,
              state=_STATE_TO_DTO[model.state],
              node_name=node_name or model.id,
              resources_total=dict(model.total_resources),
              resources_used=dict(model.used_resources),
              instances=instances,
          )