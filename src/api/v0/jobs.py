from datetime import datetime
from logging import getLogger
from uuid import uuid4

from fastapi import APIRouter, HTTPException, status

from core.dtos.instances import (
    Instance,
    InstanceMetadata,
    InstanceOutcome,
)
from core.dtos.jobs import (
    Job,
    JobMetadata,
    JobSubmission,
    UpdatedDesiredInstances,
)

logger = getLogger(__name__)
router = APIRouter(prefix="/jobs", tags=["jobs"])

# --- Stub data -------------------------------------------------------------
STUB_JOB_ID = "job-id-1234"
STUB_INSTANCE_ID = "instance-id-1234"
SERVER_BUSY=True
RETRY_AFTER = 10
DENY_REASON= "Write changes are not allowed at this time. Please try again later."

def _stub_instance() -> Instance:
    return Instance(
        job_id=STUB_JOB_ID,
        instance_id=STUB_INSTANCE_ID,
        node_id="node-1",
        status="pending",
        outcome=InstanceOutcome(),
        metadata=InstanceMetadata(received_at=datetime.now()),
    )


def _stub_job() -> Job:
    return Job(
        pending=1,
        running=0,
        instances=[_stub_instance()],
        spec=None,
        job_metadata=JobMetadata(received_at=datetime.now()),
    )


# --- Endpoints -------------------------------------------------------------
@router.post(
    "",
    response_model=str,
    status_code=status.HTTP_201_CREATED,  # default success code for this route
    description="Puts a job on queue and returns its id",
)
async def submit_job(submission: JobSubmission) -> str:
    # FastAPI validates the body against JobSubmission automatically.
    # If it is invalid, FastAPI answers 422 for you, no code needed.
    
    if SERVER_BUSY:
            raise HTTPException(
                status_code=status.HTTP_503_SERVICE_UNAVAILABLE,
                detail=DENY_REASON,
                headers={"Retry-After": str(RETRY_AFTER)},  # Wait time in seconds (must be a string)
            )
    logger.info(f"Processing submission {submission}")
    return str(uuid4())


@router.get(
    "",
    response_model=list[Job],
    description="Returns a list of all the submissions made so far",
)
async def get_jobs() -> list[Job]:
    return [_stub_job()]


@router.get(
    "/{job_id}",
    response_model=Job,
    description="Returns information of the job, its instances and desired state versus observed state",
    responses={404: {"description": "Job not found"}},  # only for the /docs page
)
async def get_job(job_id: str) -> Job:
    if job_id != STUB_JOB_ID:
        # Raise HTTPException to return an error status code.
        # The body will be {"detail": "..."}
        raise HTTPException(
            status_code=status.HTTP_404_NOT_FOUND,
            detail=f"Job {job_id} not found",
        )
    # Returning normally gives the route's default status code (200 for GET).
    return _stub_job()


@router.get(
    "/instances/{instance_id}",
    response_model=Instance,
    description="Returns information about the instance",
    responses={404: {"description": "Instance not found"}},
)
async def get_instance(instance_id: str) -> Instance:
    if instance_id != STUB_INSTANCE_ID:
        raise HTTPException(
            status_code=status.HTTP_404_NOT_FOUND,
            detail=f"Instance {instance_id} not found",
        )
    return _stub_instance()


@router.patch(
    "/{job_id}",
    response_model=UpdatedDesiredInstances,
    description="Allows to change the desired number of instances for a job",
    responses={404: {"description": "Job not found"}},
)
async def change_instances(
    job_id: str, update: UpdatedDesiredInstances
) -> UpdatedDesiredInstances:
    
    # `update` comes from the JSON body, `job_id` from the URL path.
    if job_id != STUB_JOB_ID:
        raise HTTPException(
            status_code=status.HTTP_404_NOT_FOUND,
            detail=f"Job {job_id} not found",
        )
    if SERVER_BUSY:
        raise HTTPException(
            status_code=status.HTTP_503_SERVICE_UNAVAILABLE,
            detail=DENY_REASON,
            headers={"Retry-After": str(RETRY_AFTER)},  # Wait time in seconds (must be a string)
        )
    # Job exists: return 200 with the new desired value.
    return update