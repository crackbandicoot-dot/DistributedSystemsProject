import asyncio
import contextlib
import logging
from collections.abc import AsyncGenerator
from contextlib import asynccontextmanager

from fastapi import FastAPI

from api.dependencies import get_session_factory
from infra.repos import SqlAlchemyUnitOfWork
from infra.transport.http_transport import HttpTransportLayer
from infra.transport.node_registry import registry
from services.orchestator_loop import OrchestratorLoop

logger = logging.getLogger(__name__)


def build_repos():
    """One unit of work (one session) per tick; the loop closes it."""
    uow = SqlAlchemyUnitOfWork(get_session_factory())
    return uow.instances, uow.nodes, uow.submissions, uow


def seed_registry() -> None:
    """So nodes that died while the head was down are still detected."""
    uow = SqlAlchemyUnitOfWork(get_session_factory())
    try:
        for node in uow.nodes.get_all():
            if node.state != "dead":
                registry.expect(node.id, node.total_resources)
    finally:
        uow.close()


@asynccontextmanager
async def lifespan(app: FastAPI) -> AsyncGenerator[None, None]:
    seed_registry()
    transport = HttpTransportLayer(registry)
    orchestrator = OrchestratorLoop(repos_builder=build_repos, transport_builder=lambda: transport)
    task = asyncio.create_task(orchestrator.loop(), name="orchestrator-loop")
    logger.info("Orchestrator loop started")
    try:
        yield
    finally:
        task.cancel()
        with contextlib.suppress(asyncio.CancelledError):
            await task
        await transport.close()
        logger.info("Orchestrator loop stopped")