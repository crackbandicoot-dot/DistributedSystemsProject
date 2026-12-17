from fastapi import APIRouter, Request

from core.dtos.transport import Heartbeat
from infra.transport.node_registry import registry

router = APIRouter(prefix="/cluster", tags=["cluster"])


@router.post("/heartbeat", status_code=204)
async def heartbeat(beat: Heartbeat, request: Request) -> None:
    assert request.client
    url = f"http://{request.client.host}:{beat.port}"
    registry.heartbeat(beat.node_id, url, beat.total_resources)