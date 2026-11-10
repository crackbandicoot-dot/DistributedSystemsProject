from datetime import datetime
from typing import Annotated
from uuid import UUID, uuid4

from fastapi import APIRouter, Depends, Request, status

from scheduling import Scheduler
from shared.jobs import Job, JobSubmission

router = APIRouter(prefix="/jobs", tags=["jobs"])


def get_scheduler(request: Request) -> Scheduler:
    return request.app.state.scheduler


SchedulerDep = Annotated[Scheduler, Depends(get_scheduler)]


@router.post("", response_model=UUID, status_code=status.HTTP_201_CREATED)
async def submit_job(
    submission: JobSubmission,
    scheduler: SchedulerDep,
) -> UUID:
    return scheduler.accept_job(submission)


@router.get("/{job_id}", response_model=Job)
async def get_job(
    job_id: UUID,
    scheduler: SchedulerDep,
) -> Job:
    return scheduler.check_job(job_id)