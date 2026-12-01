
from dataclasses import dataclass
from typing import Literal, Optional, Tuple,List,Dict,Literal,Protocol

from core.models.instances import Instance
from core.models.submissions import Submission
from core.models.nodes import Node


class TransportLayer(Protocol):
    async def set_desired_state(self, node_id:str, version:int, desired: List[Tuple[Instance,Submission]]):
        ...
    async def report_observed_state(self,node_id:str) -> Dict[str,Instance]:
        ...
    def nodes_report(self) -> List[Node]:
        ...
   