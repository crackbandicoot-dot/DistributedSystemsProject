from typing import Literal, Optional, Protocol, runtime_checkable
from core.models.nodes import NodeInfo

@runtime_checkable
class NodeStateLike(Protocol):
    

    node_id: str
    node_ip: str
    is_head_node: bool
    state: Literal["ALIVE", "DEAD"]
    state_message: Optional[str]
    node_name: str
    resources_total: dict[str, float]
    labels: dict[str, str]
    start_time_ms: Optional[int]
    end_time_ms: Optional[int]

def map_to_node_info(node_like:NodeStateLike) -> NodeInfo:
        node_info = NodeInfo()
        node_info.node_id = node_like.node_id
        node_info.node_ip = node_like.node_ip
        node_info.is_head_node = node_like.is_head_node
        node_info.state = node_like.state
        node_info.state_message = node_like.state_message
        node_info.node_name = node_like.node_name
        node_info.resources_total ={}
        node_info.resources_total["CPU_MILICORES"] = int(node_like.resources_total.get("CPU",0)*1000)
        node_info.resources_total["RAM_BYTES"] = int(node_like.resources_total.get("memory",0))
        node_info.labels =node_like.labels.copy()
        node_info.start_time_ms = node_like.start_time_ms
        node_info.end_time_ms = node_like.end_time_ms
        return node_info