from typing import Dict, List,Optional,Tuple
import asyncio
import logging

import ray
from ray.actor import  ActorProxy
from ray.util.scheduling_strategies import NodeAffinitySchedulingStrategy
from ray.util.state import list_nodes
from core.models.instances import Instance
from core.models.nodes import Node
from core.models.resources import ResourceType
from core.models.submissions import Submission
from infra.transport.agent import NodeAgent
from core.ports.transport import TransportLayer as TransportLayerProtocol
logger = logging.getLogger(__name__)

# Same NodeAgent class, but now Ray can run it as an actor
RemoteNodeAgent = ray.remote(NodeAgent)


class TransportLayer(TransportLayerProtocol):
    def __init__(self):
        self.agents: Dict[str,ActorProxy[NodeAgent]] = {}  # node_id -> agent running on that node

    def connect(self, address="auto"):
        ray.init(address=address, ignore_reinit_error=True)

    def _get_agent(self, node_id:str)->ActorProxy[NodeAgent]:
        """Return the agent of that node, creating it the first time."""
        if node_id not in self.agents:
            # soft=False means: run ONLY on that node
            where = NodeAffinitySchedulingStrategy(node_id, soft=False)
            self.agents[node_id] = RemoteNodeAgent.options(scheduling_strategy=where).remote()
        return self.agents[node_id]


    async def set_desired_state(self, node_id:str, version:int, desired: List[Tuple[Instance,Submission]]):
        agent = self._get_agent(node_id)
        # Ray ObjectRefs are awaitable, so this doesn't block the event loop
        await agent.set_desired_state.remote(version, desired)  # type: ignore[attr-defined]

    async def report_observed_state(self, node_id:str)-> Dict[str,Instance]:
        agent = self._get_agent(node_id)
        return await agent.report_observed_state.remote()  # type: ignore[attr-defined]
        
    
    def nodes_report(self)-> List[Node]:
        nodes: List[Node] = []
        # detail=True is needed to get resources_total; limit raised above the default of 100
        for n in list_nodes(detail=True, limit=10_000):
            if n.is_head_node:
                continue
            ray_resources = n.resources_total or {}
            total: Dict[ResourceType, int] = {
                # Ray reports CPU in cores (float), we use millicores
                'CPU_MILICORES': int(ray_resources.get("CPU", 0) * 1000),
                # Ray reports memory in bytes already
                'RAM_BYTES': int(ray_resources.get("memory", 0)),
            }
            nodes.append(Node(
                id=n.node_id,
                # Stub: Ray state API only reports ALIVE/DEAD, 'quarantine' is never produced here
                state="alive" if n.state == "ALIVE" else "dead",
                total_resources=total,
                # used_resources: left at its default (all zeros), Ray doesn't track our reservations
            ))
        return nodes