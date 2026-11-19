from fastapi import APIRouter

from api.v0 import  jobs

api_router = APIRouter()
api_router.include_router(jobs.router)