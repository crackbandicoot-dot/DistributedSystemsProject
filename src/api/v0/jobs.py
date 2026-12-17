from fastapi import APIRouter, HTTPException, status

from api.dependencies import JobsServiceDep
from core.dtos.instances import Instance
from core.dtos.jobs import (
    Job,
    JobSubmission,
    UpdatedDesiredInstances,
)

router = APIRouter(prefix="/jobs", tags=["jobs"])


def _busy() -> HTTPException:
    return HTTPException(
        status_code=status.HTTP_503_SERVICE_UNAVAILABLE,
        detail="Server is busy, please try again later",
        headers={"Retry-After": "60"},  # seconds, as a string
    )


def _not_found() -> HTTPException:
    return HTTPException(status_code=status.HTTP_404_NOT_FOUND, detail="Resource not found")


# --- Endpoints -------------------------------------------------------------
@router.post(
    "",
    response_model=str,
    status_code=status.HTTP_201_CREATED,
    description="Puts a job on queue and returns its id",
)
def submit_job(submission: JobSubmission, service: JobsServiceDep) -> str:
    return service.submit_job(submission)


@router.get(
    "",
    response_model=list[Job],
    description="Returns a list of all the submissions made so far",
)
def get_jobs(service: JobsServiceDep) -> list[Job]:
    return service.list_jobs()


@router.get(
    "/{job_id}",
    response_model=Job,
    description="Returns information of the job, its instances and desired state versus observed state",
    responses={404: {"description": "Job not found"}},
)
def get_job(job_id: str, service: JobsServiceDep) -> Job:
    result = service.get_job(job_id)
    if result:
        return result
    raise _not_found()


@router.get(
    "/instances/{instance_id}",
    response_model=Instance,
    description="Returns information about the instance",
    responses={404: {"description": "Instance not found"}},
)
def get_instance(instance_id: str, service: JobsServiceDep) -> Instance:
    instance = service.get_instance(instance_id)
    if instance:
        return instance
    raise _not_found()


@router.patch(
    "/{job_id}",
    status_code=status.HTTP_200_OK,
    description="Allows to change the desired number of instances for a job",
    responses={
        404: {"description": "Job not found"},
        503: {"description": "Server busy, retry later"},
    },
)
def change_instances(
    job_id: str,
    update: UpdatedDesiredInstances,
    service: JobsServiceDep,
) -> None:
    if service.change_instances(job_id, update):
        return
    raise _not_found()