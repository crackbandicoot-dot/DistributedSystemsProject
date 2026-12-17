from typing import Protocol

from core.dtos.nodes import Node


class NodesServiceProtocol(Protocol):
    def list_nodes(self) -> list[Node]:
        """Return all the nodes registered on the cluster."""
        ...