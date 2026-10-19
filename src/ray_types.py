from typing import Literal, Optional, Protocol, runtime_checkable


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