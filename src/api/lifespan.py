from __future__ import annotations

import asyncio
import contextlib
import json
import logging
import os
from collections.abc import AsyncGenerator
from contextlib import asynccontextmanager

from fastapi import FastAPI

from api.dependencies import get_session_factory
from consensus.contracts import RaftConfig
from consensus.election import RaftElection
from consensus.storage import SQLiteRaftStore
from infra.repos import SqlAlchemyUnitOfWork
from infra.transport.http_transport import HttpTransportLayer
from infra.transport.raft_http_transport import HttpPeerTransport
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


def _raft_configuration() -> tuple[RaftConfig, dict[str, str]]:
    member_id = os.environ.get("RAFT_MEMBER_ID", "").strip()
    if not member_id:
        raise RuntimeError("RAFT_ENABLED=true requires RAFT_MEMBER_ID")

    try:
        peer_urls = json.loads(os.environ.get("RAFT_PEERS", "{}"))
    except json.JSONDecodeError as exc:
        raise RuntimeError("RAFT_PEERS must be valid JSON") from exc

    if not isinstance(peer_urls, dict) or not all(
        isinstance(k, str) and isinstance(v, str)
        for k, v in peer_urls.items()
    ):
        raise RuntimeError("RAFT_PEERS must map string member IDs to string URLs")

    config = RaftConfig(
        member_id=member_id,
        peer_ids=tuple(peer_urls),
        heartbeat_interval=float(os.getenv("RAFT_HEARTBEAT_INTERVAL", "0.1")),
        election_timeout_min=float(os.getenv("RAFT_ELECTION_TIMEOUT_MIN", "0.3")),
        election_timeout_max=float(os.getenv("RAFT_ELECTION_TIMEOUT_MAX", "0.6")),
        rpc_timeout=float(os.getenv("RAFT_RPC_TIMEOUT", "0.2")),
    )
    return config, peer_urls


@asynccontextmanager
async def lifespan(app: FastAPI) -> AsyncGenerator[None, None]:
    raft_enabled = os.getenv("RAFT_ENABLED", "false").lower() in {"1", "true", "yes"}
    app.state.raft = None
    app.state.raft_store = None

    raft_store = None
    raft_transport = None
    raft = None
    worker_transport = None
    orchestrator_task = None

    try:
        if raft_enabled:
            config, peer_urls = _raft_configuration()
            raft_store = SQLiteRaftStore(
                os.getenv("RAFT_DATABASE_PATH", "/data/raft.db")
            )
            raft_transport = HttpPeerTransport(
                peer_urls, timeout=config.rpc_timeout
            )
            raft = RaftElection(
                config=config, store=raft_store, transport=raft_transport
            )
            await raft.start()
            app.state.raft_store = raft_store
            app.state.raft = raft
            logger.info(
                "Raft participant started: member=%s peers=%s",
                config.member_id, config.peer_ids,
            )

        seed_registry()
        worker_transport = HttpTransportLayer(registry)
        orchestrator = OrchestratorLoop(
            repos_builder=build_repos,
            transport_builder=lambda: worker_transport,
        )
        orchestrator_task = asyncio.create_task(
            orchestrator.loop(), name="orchestrator-loop"
        )
        logger.info("Orchestrator loop started")
        yield

    finally:
        if orchestrator_task is not None:
            orchestrator_task.cancel()
            with contextlib.suppress(asyncio.CancelledError):
                await orchestrator_task
        if raft is not None:
            await raft.stop()
            logger.info("Raft participant stopped")
        if worker_transport is not None:
            await worker_transport.close()
        if raft_transport is not None:
            await raft_transport.close()
        app.state.raft = None
        app.state.raft_store = None
        logger.info("Orchestrator loop stopped")
