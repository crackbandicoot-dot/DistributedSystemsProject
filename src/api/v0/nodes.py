from datetime import datetime
from logging import getLogger
from uuid import uuid4

from fastapi import APIRouter
from core.dtos.nodes import Node

logger = getLogger(__name__)
router = APIRouter(prefix="/nodes", tags=["nodes"])

@router.get(
    "",
    response_model=list[Node],
    description="Returns a list of the nodes on the cluster",
)
async def get_nodes():
    return []