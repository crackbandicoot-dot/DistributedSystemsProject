import logging
import os

from fastapi import FastAPI
from fastapi.responses import JSONResponse

from api.leader_proxy import forward_to_leader
from api.lifespan import lifespan
from api.v0.live_cluster import raft_test_router
from api.v0.raft import raft_router
from api.v0.router import api_router
from colored_formater import ColoredFormatter
from consensus.election import NoQuorumError, NotLeaderError

handler = logging.StreamHandler()
handler.setFormatter(ColoredFormatter())
logging.root.handlers = [handler]
logging.root.setLevel(logging.WARNING)  # keep third-party libs quiet

for name in ("api", "services", "infra", "core", "consensus"):
    logging.getLogger(name).setLevel(logging.INFO)

api = FastAPI(docs_url="/docs", lifespan=lifespan)
api.middleware("http")(forward_to_leader)


@api.exception_handler(NotLeaderError)
async def not_leader(request, exc):
    return JSONResponse({"detail": str(exc)}, 503, headers={"Retry-After": "2"})


@api.exception_handler(NoQuorumError)
async def no_quorum(request, exc):
    # 504, not 503: the CLI retries 503 and could create the job twice
    return JSONResponse({"detail": str(exc)}, 504)


@api.get("/healthz", include_in_schema=False)
async def healthz():
    return {"status": "ok"}


api.include_router(api_router, prefix="/api/v0")
api.include_router(raft_router)

if os.getenv("RAFT_TEST_API_ENABLED", "false").strip().lower() in {"1", "true", "yes"}:
    api.include_router(raft_test_router)