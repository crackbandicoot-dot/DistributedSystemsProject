from logging import getLogger

from fastapi import APIRouter

from api.dependencies import NodesServiceDep
from core.dtos.nodes import Node

logger = getLogger(__name__)
router = APIRouter(prefix="/nodes", tags=["nodes"])


@router.get(
    "",
    response_model=list[Node],
    description="Returns a list of the nodes on the cluster",
)
def get_nodes(service: NodesServiceDep) -> list[Node]:
    return service.list_nodes()