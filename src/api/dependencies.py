import os
from collections.abc import Iterator
from functools import lru_cache
from typing import Annotated

from fastapi import Depends
from sqlalchemy.orm import Session, sessionmaker

from infra.persistence_models import make_session_factory
from infra.repos import SqlAlchemyUnitOfWork
from services.contracts.jobs_service import JobsServiceProtocol
from services.contracts.nodes_service import NodesServiceProtocol
from services.jobs_service import JobsService
from services.nodes_service import NodesService


@lru_cache
def get_session_factory() -> sessionmaker[Session]:
    """One engine for the whole process, created on first use."""
    return make_session_factory(os.getenv("DATABASE_URL", "sqlite:///data.db"))


def get_unit_of_work(
    factory: Annotated[sessionmaker[Session], Depends(get_session_factory)],
) -> Iterator[SqlAlchemyUnitOfWork]:
    """One unit of work (one session) per request, closed after the response."""
    uow = SqlAlchemyUnitOfWork(factory)
    try:
        yield uow
    finally:
        uow.close()


UnitOfWorkDep = Annotated[SqlAlchemyUnitOfWork, Depends(get_unit_of_work)]


def get_jobs_service(uow: UnitOfWorkDep) -> JobsServiceProtocol:
    return JobsService(
        submissions=uow.submissions,
        instances=uow.instances,
        unit_of_work=uow,
    )


def get_nodes_service(uow: UnitOfWorkDep) -> NodesServiceProtocol:
    return NodesService(nodes_repo=uow.nodes)


# Use these in the routes instead of repeating Depends(...) everywhere.
JobsServiceDep = Annotated[JobsServiceProtocol, Depends(get_jobs_service)]
NodesServiceDep = Annotated[NodesServiceProtocol, Depends(get_nodes_service)]

