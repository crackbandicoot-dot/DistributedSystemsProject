import asyncio
import logging
from typing import Any

import ray
import ray.util.state
from ray.exceptions import RayError
from ray.util.scheduling_strategies import NodeAffinitySchedulingStrategy

from core.dtos import InstanceOutcome, JobStatus, JobSubmission
from core.models.nodes import NodeInfo

from .tasks import run_container

logger = logging.getLogger(__name__)

# Extra time on top of the job timeout for Ray to schedule the task and return the result.
_SCHEDULING_OVERHEAD_S = 3.0
_TEST_IMAGE = "test_image:latest"  # development only


class Dispatcher:
    def __init__(self, address: str = "auto") -> None:
        if not ray.is_initialized():
            ray.init(address=address)

    def nodes_info(self) -> list[NodeInfo]:
        """All nodes in the cluster (alive and dead), mapped to our NodeInfo model."""
        return [_to_node_info(n) for n in ray.util.state.list_nodes()]

    async def execute_job(
        self, job_request: JobSubmission, worker_id: str, timeout_seconds: float
    ) -> tuple[JobStatus, JobOutcome]:
        """Run the job's command in a docker container on the given node."""
        ref = run_container.options(
            scheduling_strategy=NodeAffinitySchedulingStrategy(node_id=worker_id, soft=False)
        ).remote(
            job_request.docker_image_name,
            job_request.command,
            timeout_seconds,
            job_request.docker_image_name == _TEST_IMAGE,
        )
        try:
            code, stdout, stderr = await asyncio.wait_for(
                ref, timeout=timeout_seconds + _SCHEDULING_OVERHEAD_S
            )
        except (RayError, TimeoutError) as e:  # timeout, node lost, task crashed
            ray.cancel(ref, force=True)
            error = str(e) or type(e).__name__
            logger.warning("job failed on node %s: %s", worker_id, error)
            return "failed", JobOutcome(status_code=-1, result="", error=error)

        status: JobStatus = "completed" if code == 0 else "failed"
        return status, JobOutcome(status_code=code, result=stdout, error=stderr or None)


def _to_node_info(node: Any) -> NodeInfo:
    """Translate a Ray NodeState into our NodeInfo model."""
    info = NodeInfo()
    info.node_id = node.node_id
    info.node_ip = node.node_ip
    info.is_head_node = node.is_head_node
    info.state = node.state
    info.state_message = node.state_message
    info.node_name = node.node_name
    info.resources_total = {
        "CPU_MILICORES": int(node.resources_total.get("CPU", 0) * 1000),
        "RAM_BYTES": int(node.resources_total.get("memory", 0)),
    }
    info.labels = node.labels.copy()
    info.start_time_ms = node.start_time_ms
    info.end_time_ms = node.end_time_ms
    return info