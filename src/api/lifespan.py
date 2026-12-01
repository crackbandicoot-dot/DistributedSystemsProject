import asyncio
import contextlib
import logging
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from typing import AsyncGenerator

import ray
from fastapi import FastAPI

from api.dependencies import get_session_factory
from infra.repos import SqlAlchemyUnitOfWork
from infra.transport import TransportLayer
from services.orchestator_loop import OrchestratorLoop

logger = logging.getLogger(__name__)


def build_repos():
    """One unit of work (one session) per tick; the loop closes it."""
    uow = SqlAlchemyUnitOfWork(get_session_factory())
    return uow.instances, uow.nodes, uow.submissions, uow


def build_transport() -> TransportLayer:
    transport = TransportLayer()
    transport.connect()  # ray.init(address="auto"), needs a running Ray head
    return transport

async def lifespan(app: FastAPI) -> AsyncGenerator[None,None]:
    orchestrator = OrchestratorLoop(repos_builder=build_repos, transport_builder=build_transport)
    task = asyncio.create_task(orchestrator.loop(), name="orchestrator-loop")
    logger.info("Orchestrator loop started")
    try:
        yield
    finally:
        task.cancel()
        with contextlib.suppress(asyncio.CancelledError):
            await task
        ray.shutdown()
        logger.info("Orchestrator loop stopped")