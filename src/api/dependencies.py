from typing import Annotated

from fastapi import Depends, Request

from services.contracts.jobs_service import JobsServiceProtocol
from services.contracts.nodes_service import NodesServiceProtocol
from services.jobs_service import JobsService
from services.nodes_service import NodesService
from services.replicated_state import ReplicatedUnitOfWork


async def get_unit_of_work(request: Request) -> ReplicatedUnitOfWork:
    return await request.app.state.replica.unit_of_work()


UnitOfWorkDep = Annotated[ReplicatedUnitOfWork, Depends(get_unit_of_work)]


async def get_jobs_service(uow: UnitOfWorkDep) -> JobsServiceProtocol:
    return JobsService(submissions=uow.submissions, instances=uow.instances, unit_of_work=uow)


async def get_nodes_service(uow: UnitOfWorkDep) -> NodesServiceProtocol:
    return NodesService(nodes_repo=uow.nodes)


JobsServiceDep = Annotated[JobsServiceProtocol, Depends(get_jobs_service)]
NodesServiceDep = Annotated[NodesServiceProtocol, Depends(get_nodes_service)]