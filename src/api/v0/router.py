from fastapi import APIRouter

from api.v0 import  jobs,nodes

api_router = APIRouter()
api_router.include_router(jobs.router)
api_router.include_router(nodes.router)