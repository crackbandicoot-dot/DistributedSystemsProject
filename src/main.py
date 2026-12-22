import logging

from colored_formater import ColoredFormatter

from fastapi import FastAPI

from api.lifespan import lifespan
from api.v0.router import api_router
from api.v0.raft import raft_router

handler = logging.StreamHandler()
handler.setFormatter(ColoredFormatter())
logging.root.setLevel(logging.WARNING)
logging.root.handlers = [handler]
handler = logging.StreamHandler()
handler.setFormatter(ColoredFormatter())
logging.root.handlers = [handler]
logging.root.setLevel(logging.WARNING)  # keep third-party libs quiet

for name in ("api", "services", "infra", "core"):
    logging.getLogger(name).setLevel(logging.DEBUG)

logger = logging.getLogger(__name__)

api = FastAPI(docs_url="/docs", lifespan=lifespan)
api.include_router(api_router, prefix="/api/v0")
api.include_router(raft_router)