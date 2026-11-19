import logging
import asyncio
from colored_formater import ColoredFormatter

from contextlib import asynccontextmanager

from fastapi import FastAPI

from api.v0.router import api_router
from infra.dispatching import Dispatcher
from services.scheduling import Scheduler

handler = logging.StreamHandler()
handler.setFormatter(ColoredFormatter())
logging.root.setLevel(logging.DEBUG)
logging.root.handlers = [handler]

logger = logging.getLogger(__name__)


@asynccontextmanager
async def lifespan(app: FastAPI):
    dispatcher = Dispatcher()
    scheduler = Scheduler(dispatcher)

    app.state.dispatcher = dispatcher
    app.state.scheduler = scheduler
    scheduler_loop_task = asyncio.create_task(scheduler._main_loop())
    logger.info("Cluster orchestrator started")
    yield
    scheduler_loop_task.cancel()


api = FastAPI(docs_url="/docs", lifespan=lifespan)
api.include_router(api_router, prefix="/api/v0")