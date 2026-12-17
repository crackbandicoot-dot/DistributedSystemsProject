import time
from dataclasses import dataclass

from core.models.nodes import Node
from core.models.resources import ResourceType


@dataclass
class RegisteredNode:
    total_resources: dict[ResourceType, int]
    url: str | None
    last_seen: float


class NodeRegistry:
    """Who has sent a heartbeat, and when."""

    def __init__(self, timeout: float = 15.0) -> None:
        self.timeout = timeout
        self._nodes: dict[str, RegisteredNode] = {}

    def heartbeat(self, node_id: str, url: str, total: dict[ResourceType, int]) -> None:
        self._nodes[node_id] = RegisteredNode(total, url, time.monotonic())

    def expect(self, node_id: str, total: dict[ResourceType, int]) -> None:
        """A node known from the database: it is declared dead if it never reports."""
        self._nodes.setdefault(node_id, RegisteredNode(total, None, time.monotonic()))

    def url_of(self, node_id: str) -> str:
        node = self._nodes.get(node_id)
        if node is None or node.url is None:
            raise LookupError(f"no address known for node {node_id}")
        return node.url

    def report(self) -> list[Node]:
        now = time.monotonic()
        return [
            Node(
                id=node_id,
                state="alive" if now - n.last_seen < self.timeout else "dead",
                total_resources=dict(n.total_resources),
            )
            for node_id, n in self._nodes.items()
        ]


registry = NodeRegistry()