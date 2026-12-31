from __future__ import annotations

import asyncio
import contextlib
import json
import logging
import os
from collections.abc import AsyncGenerator
from contextlib import asynccontextmanager

import httpx
from fastapi import FastAPI

from consensus.contracts import RaftConfig
from consensus.failover import FailoverRaftElection
from consensus.storage import SQLiteRaftStore
from infra.transport.http_transport import HttpTransportLayer
from infra.transport.node_registry import registry
from infra.transport.raft_http_transport import HttpPeerTransport
from services.orchestator_loop import OrchestratorLoop
from services.replicated_state import ReplicatedState

logger = logging.getLogger(__name__)


def _raft_configuration() -> tuple[RaftConfig, dict[str, str]]:
    # With no peers this is a valid one-node cluster
    peer_urls = json.loads(os.getenv("RAFT_PEERS", "{}"))
    config = RaftConfig(
        member_id=os.getenv("RAFT_MEMBER_ID", "head"),
        peer_ids=tuple(peer_urls),
        heartbeat_interval=float(os.getenv("RAFT_HEARTBEAT_INTERVAL", "0.15")),
        election_timeout_min=float(os.getenv("RAFT_ELECTION_TIMEOUT_MIN", "0.8")),
        election_timeout_max=float(os.getenv("RAFT_ELECTION_TIMEOUT_MAX", "1.4")),
        rpc_timeout=float(os.getenv("RAFT_RPC_TIMEOUT", "0.6")),
    )
    return config, peer_urls


@asynccontextmanager
async def lifespan(app: FastAPI) -> AsyncGenerator[None, None]:
    config, peer_urls = _raft_configuration()
    store = SQLiteRaftStore(os.getenv("RAFT_DATABASE_PATH", "/data/raft.db"))
    raft_transport = HttpPeerTransport(peer_urls, timeout=config.rpc_timeout)
    raft = FailoverRaftElection(config=config, store=store, transport=raft_transport)
    worker_transport = HttpTransportLayer(registry)
    proxy_client = httpx.AsyncClient(timeout=8.0)
    replica = ReplicatedState(raft, store)

    await raft.start()
    app.state.raft = raft
    app.state.raft_store = store
    app.state.replica = replica
    app.state.peer_urls = peer_urls
    app.state.proxy_client = proxy_client

    task = None
    if os.getenv("ORCHESTRATOR_ENABLED", "true").lower() in {"1", "true", "yes"}:
        loop = OrchestratorLoop(replica, worker_transport)
        task = asyncio.create_task(loop.loop(), name="orchestrator-loop")

    try:
        yield
    finally:
        if task is not None:
            task.cancel()
            with contextlib.suppress(asyncio.CancelledError):
                await task
        await raft.stop()
        await worker_transport.close()
        await raft_transport.close()
        await proxy_client.aclose()