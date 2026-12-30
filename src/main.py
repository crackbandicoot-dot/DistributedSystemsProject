import logging

from colored_formater import ColoredFormatter

from fastapi import FastAPI

from api.lifespan import lifespan
from api.v0.router import api_router
from api.v0.raft import raft_router
import os
from api.v0.live_cluster import raft_test_router

handler = logging.StreamHandler()
handler.setFormatter(ColoredFormatter())
logging.root.setLevel(logging.WARNING)
logging.root.handlers = [handler]
handler = logging.StreamHandler()
handler.setFormatter(ColoredFormatter())
logging.root.handlers = [handler]
logging.root.setLevel(logging.WARNING)  # keep third-party libs quiet

for name in ("api", "services", "infra", "core", "consensus"):
    logging.getLogger(name).setLevel(logging.DEBUG)

logger = logging.getLogger(__name__)

api = FastAPI(docs_url="/docs", lifespan=lifespan)

###############
@api.get("/healthz", include_in_schema=False)
async def healthz():
    return {"status": "ok"}
##################

api.include_router(api_router, prefix="/api/v0")
api.include_router(raft_router)


################################################

def _raft_test_api_enabled() -> bool:
    return os.getenv(
        "RAFT_TEST_API_ENABLED", "false"
    ).strip().lower() in {"1", "true", "yes"}


if _raft_test_api_enabled():
    api.include_router(raft_test_router)