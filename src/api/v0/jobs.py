from fastapi import APIRouter, HTTPException, status

from api.dependencies import JobsServiceDep, UnitOfWorkDep
from core.dtos.instances import Instance
from core.dtos.jobs import Job, JobSubmission, UpdatedDesiredInstances

router = APIRouter(prefix="/jobs", tags=["jobs"])


def _not_found() -> HTTPException:
    return HTTPException(status_code=status.HTTP_404_NOT_FOUND, detail="Resource not found")


@router.post("", response_model=str, status_code=status.HTTP_201_CREATED,
             description="Puts a job on queue and returns its id")
async def submit_job(submission: JobSubmission, service: JobsServiceDep, uow: UnitOfWorkDep) -> str:
    job_id = service.submit_job(submission)
    await uow.commit()  # only answer once a quorum has it
    return job_id


@router.get("", response_model=list[Job], description="Returns all the submissions made so far")
async def get_jobs(service: JobsServiceDep) -> list[Job]:
    return service.list_jobs()


@router.get("/{job_id}", response_model=Job, description="Returns the job and its instances",
            responses={404: {"description": "Job not found"}})
async def get_job(job_id: str, service: JobsServiceDep) -> Job:
    if result := service.get_job(job_id):
        return result
    raise _not_found()


@router.get("/instances/{instance_id}", response_model=Instance,
            description="Returns information about the instance",
            responses={404: {"description": "Instance not found"}})
async def get_instance(instance_id: str, service: JobsServiceDep) -> Instance:
    if instance := service.get_instance(instance_id):
        return instance
    raise _not_found()


@router.patch("/{job_id}", status_code=status.HTTP_200_OK,
              description="Changes the desired number of instances for a job",
              responses={404: {"description": "Job not found"}})
async def change_instances(job_id: str, update: UpdatedDesiredInstances,
                           service: JobsServiceDep, uow: UnitOfWorkDep) -> None:
    if not service.change_instances(job_id, update):
        raise _not_found()
    await uow.commit()