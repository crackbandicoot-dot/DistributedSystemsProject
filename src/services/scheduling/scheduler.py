import logging
from asyncio import Task, create_task, sleep
from datetime import datetime
from typing import Any, Dict, Optional, Tuple, get_args
from uuid import UUID, uuid4

from infra.dispatching import Dispatcher
from core.models.jobs import Job, JobOutcome, JobStatus, JobSubmission
from core.models.submissions import SubmissionStatus
from core.models.resources import ResourceType
from internal_models import PendingSubmission, Placement
from core.protocols.repositories import JobRepository, SubmissionRepository
from infra.repositories import InMemoryJobRepository, InMemorySubmissionRepository
logger = logging.getLogger(__name__)

class Scheduler:
    def __init__(
        self,
        dispatcher: Dispatcher,
        jobs: Optional[JobRepository] = None,
        submissions: Optional[SubmissionRepository] = None,
    ) -> None:
        self._dispatcher = dispatcher

        # All durable state lives behind these two ports.
        self._jobs: JobRepository = jobs if jobs is not None else InMemoryJobRepository()
        self._submissions: SubmissionRepository = (
            submissions if submissions is not None else InMemorySubmissionRepository()
        )

        # Live asyncio handles. They only make sense inside this process, so they
        # deliberately stay out of the repositories.
        self._running_tasks: Dict[UUID, Task[Tuple[JobStatus, JobOutcome]]] = {}

    # ------------------------------------------------------------------ #
    # Public API
    # ------------------------------------------------------------------ #
    def accept_submission(self, job_request: JobSubmission) -> UUID:
        """Queue a submission. Returns the submission_id (not a job_id)."""
        logger.info("Accepting submission")
        logger.debug(job_request)
        submission_id = uuid4()
        self._submissions.add(
            submission_id,
            PendingSubmission(
                submission=job_request,
                received_at=datetime.now(),
                remaining_instances=job_request.desired_instances,
            ),
        )
        return submission_id

    def check_submission(self, submission_id: UUID) -> Optional[SubmissionStatus]:
        pending = self._submissions.get(submission_id)
        if pending is None:
            return None
        return SubmissionStatus(
            submission_id=submission_id,
            pending_instances=pending.remaining_instances,
            jobs=self._jobs.list_by_submission(submission_id),
        )

    def check_job(self, job_id: UUID) -> Optional[Job]:
        """Look up one launched job. Instances still waiting for resources
        have no job_id yet; see check_submission() for those."""
        return self._jobs.get(job_id)

    # ------------------------------------------------------------------ #
    # Main loop
    # ------------------------------------------------------------------ #
    async def _main_loop(self):
        loop_iter = 0
        while True:
            loop_iter += 1
            logger.info(f"Scheduler loop is running, iteration {loop_iter} ...")

            await sleep(10)

            try:
                self._reap_finished_tasks()
                self._schedule_pending()
            except Exception:
                # Keep the loop alive; a bug in one iteration should not stop scheduling.
                logger.exception("Scheduler iteration failed")

    def _reap_finished_tasks(self) -> None:
        for job_id, task in list(self._running_tasks.items()):
            if not task.done():
                continue

            del self._running_tasks[job_id]

            # Free the resources first, then record how the job ended.
            job = self._jobs.end(job_id)

            if task.cancelled():
                logger.warning(f"Job {job_id} was cancelled")
                job.cancel()
            elif (exc := task.exception()) is not None:
                logger.error(f"Job {job_id} failed with exception: {exc}")
                job.fail(error=f"Internal error: {exc!r}")
            else:
                status, outcome = task.result()
                logger.info(f"Job {job_id} completed: {(status, outcome)}")
                job.finish(status, outcome)

    def _schedule_pending(self) -> None:
        nodes = list(self._dispatcher.nodes_info())
        # list_pending() is a snapshot, so launching while we iterate is safe.
        #Launching removes 
        for submission_id, pending in self._submissions.list_pending():
            logger.info(
                f"Checking pending submission {submission_id} received at {pending.received_at}, "
                f"{pending.remaining_instances} instance(s) left"
            )
            for node in nodes:
                instances = self._max_instances_that_fit(
                    pending.submission,
                    self._available(node),
                    pending.remaining_instances,
                )
                if instances > 0:
                    self._launch_instances(submission_id, pending, node.node_id, instances)
                if pending.remaining_instances == 0:
                    break

    # ------------------------------------------------------------------ #
    # Placement
    # ------------------------------------------------------------------ #
    @staticmethod
    def _total_capacity(node: Any) -> Dict[ResourceType, int]:
        """What a node offers, read from the node info itself (nothing is cached)."""
        return {r: int(node.resources_total.get(r, 0)) for r in get_args(ResourceType)}

    def _available(self, node: Any) -> Dict[ResourceType, int]:
        """Free capacity on a node: its total minus what active jobs hold."""
        total = self._total_capacity(node)
        used = self._jobs.used_on(node.node_id)
        return {r: total[r] - used[r] for r in get_args(ResourceType)}

    @staticmethod
    def _max_instances_that_fit(
        submission: JobSubmission, available: Dict[ResourceType, int], wanted: int
    ) -> int:
        """How many of `wanted` instances fit in `available`, in **O(K)**,
        where **K** is the number of resource types."""
        fit = wanted
        for resource in get_args(ResourceType):
            requested = submission.resources.get(resource, 0)
            if requested <= 0:
                continue  # this dimension does not limit anything
            fit = min(fit, available[resource] // requested)  # floor: partial instances don't fit
        return max(fit, 0)

    def _launch_instances(
        self, submission_id: UUID, pending: PendingSubmission, node_id: str, instances: int
    ) -> None:
        """Record `instances` new jobs of a submission on a node and start them."""
        submission = pending.submission
        requested = {r: submission.resources.get(r, 0) for r in get_args(ResourceType)}

        for _ in range(instances):
            job_id = uuid4()
            job = Job.new(job_id, received_at=pending.received_at)
            # Adding the job is what reserves its resources.
            self._jobs.add(job_id, job, Placement(submission_id, node_id, dict(requested)))

            self._running_tasks[job_id] = create_task(
                self._dispatcher.execute_job(
                    job_request=submission, worker_id=node_id, timeout_seconds=60 * 60
                )
            )

        pending.remaining_instances -= instances
