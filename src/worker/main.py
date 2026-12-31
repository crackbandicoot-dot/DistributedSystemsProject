import asyncio
import contextlib
import logging
import os
import socket
from contextlib import asynccontextmanager

import httpx
from fastapi import FastAPI

from core.dtos.transport import DesiredStateMessage, Heartbeat
from core.models.instances import Instance
from worker.agent import NodeAgent


logging.basicConfig(level=logging.INFO)
logging.getLogger("httpx").setLevel(logging.WARNING)
logger = logging.getLogger(__name__)

HEAD_URLS = os.getenv("HEAD_URLS", "http://head:8000").split(",")
PORT = int(os.getenv("WORKER_PORT", "9000"))
INTERVAL = 3.0
TOTAL_RESOURCES = {
    "CPU_MILICORES": int(float(os.getenv("WORKER_CPUS", os.cpu_count() or 1)) * 1000),
    "RAM_BYTES": int(os.getenv(
        "WORKER_MEMORY_BYTES",
        os.sysconf("SC_PAGE_SIZE") * os.sysconf("SC_PHYS_PAGES"),
    )),
}

agent = NodeAgent()


async def send_heartbeat(client: httpx.AsyncClient, url: str, body: dict) -> None:
    try:
        response = await client.post(f"{url}/api/v0/cluster/heartbeat", json=body)
        response.raise_for_status()
    except httpx.HTTPError as e:
        logger.warning("heartbeat to %s failed: %s", url, e)


async def heartbeat_loop() -> None:
    body = Heartbeat(
        node_id=socket.gethostname(), port=PORT, total_resources=TOTAL_RESOURCES
    ).model_dump(mode="json")
    async with httpx.AsyncClient(timeout=2.0) as client:
        while True:
            await asyncio.gather(*(send_heartbeat(client, url, body) for url in HEAD_URLS))
            await asyncio.sleep(INTERVAL)


@asynccontextmanager
async def lifespan(app: FastAPI):
    task = asyncio.create_task(heartbeat_loop())
    try:
        yield
    finally:
        task.cancel()
        with contextlib.suppress(asyncio.CancelledError):
            await task


api = FastAPI(lifespan=lifespan)


@api.put("/desired-state", status_code=204)
async def set_desired_state(message: DesiredStateMessage) -> None:
    await agent.set_desired_state(message.version, message.desired)


@api.get("/observed-state")
async def observed_state() -> dict[str, Instance]:
    return await agent.report_observed_state()