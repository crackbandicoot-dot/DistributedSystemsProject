import logging

from colored_formater import ColoredFormatter
from fastapi import FastAPI
from dispatcher import Dispatcher

# Configure logging for the entire application here in the main entry point
handler = logging.StreamHandler()
handler.setFormatter(ColoredFormatter())
logging.root.setLevel(logging.INFO)
logging.root.handlers = [handler]

logger = logging.getLogger(__name__)
logger.info("Welcome to Ray")
api = FastAPI()
dispatcher = Dispatcher()

@api.post("/task")
async def create_job():
    pass