from logging import getLogger

from core.dtos.nodes import Node
from core.ports.repos import NodeRepo

logger = getLogger(__name__)


class NodesService:
    def __init__(self, nodes_repo: NodeRepo) -> None:
        self.nodes = nodes_repo

    def list_nodes(self) -> list[Node]:
        """Return all the nodes registered on the cluster."""
        nodes_dtos =[]
        logger.info("Listing all nodes")
        for node in self.nodes.get_all():
            dto = Node.from_model(node)
            logger.debug(f"Node DTO: {dto}")
            nodes_dtos.append(dto)
        return nodes_dtos