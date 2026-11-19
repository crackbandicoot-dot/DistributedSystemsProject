from __future__ import annotations

from dataclasses import dataclass
from typing import Any, Callable, cast,Tuple
import itertools
import time
from dataclasses import dataclass, field
from core.models.nodes import NodeInfo
from core.models.jobs import JobOutcome,JobStatus,JobSubmission
import ray
import ray.util.state
from ray.util.scheduling_strategies import NodeAffinitySchedulingStrategy

from .ray_types import NodeStateLike,map_to_node_info
from .outcomes import _map_outcome_sync, _map_outcome_async
from .results import _shell_ok, Result, ShellResult, T
from .tasks import _run_function, _run_shell
from .instance import Instance
import logging


logger = logging.getLogger(__name__)
_oneshot_counter = itertools.count()

def _auto_id() -> str:
    return f"oneshot-{next(_oneshot_counter)}"

class Dispatcher:
    def __init__(self, address: str = "auto") -> None:
        if not ray.is_initialized():
            ray.init(address=address)
        self._scheduling_overhead = 3.0     # Magic margin added to timeout.

    # --- cluster map ---
    def nodes_info(self) -> list[NodeInfo]:
        """Returns a list of all nodes in the cluster, including their IP addresses and node IDs."""
        return list(map(map_to_node_info,cast(list[NodeStateLike], ray.util.state.list_nodes())))
    
    def find_by_ip(self, ip: str) -> NodeInfo | None:
        """
        Gets a node info given its IP address. Returns None if the node is not found.
        """
        return next((n for n in self.nodes_info() if n.node_ip == ip), None)

    # --- tell one specific node to do something ---
    def _remote_call(self, remote_fn: Any, node_id: str, *args: Any) -> Any:
        strategy = NodeAffinitySchedulingStrategy(node_id=node_id, soft=False)
        return remote_fn.options(scheduling_strategy=strategy).remote(*args)

    def submit(
        self,
        job_id: str,
        node_id: str,
        fn: Callable[..., T],
        *args: Any,
        check: Callable[[Any], bool] | None = None,
        **kwargs: Any,
    ) -> Instance[T]:
        ref = self._remote_call(_run_function, node_id, fn, args, kwargs)
        return Instance(
            job_id=job_id, node_id=node_id, ref=ref,
            started_at=time.monotonic(), check=check,
        )

    def submit_shell(
        self, job_id: str, node_id: str, cmd: list[str], subprocess_timeout: float = 10
    ) -> Instance[ShellResult]:
        ref = self._remote_call(_run_shell, node_id, cmd, subprocess_timeout)
        return Instance(
            job_id=job_id, node_id=node_id, ref=ref,
            started_at=time.monotonic(), check=_shell_ok,
        )


    def _wait(self, ref, node_id, timeout, check=None):
        return _map_outcome_sync(node_id, ref, check, timeout)

    async def _await(self, ref, node_id, timeout, check=None):
        return await _map_outcome_async(node_id, ref, check, timeout)

    # --- python functions ---
    
    def run(
        self,
        node_id: str, 
        fn: Callable[..., T],
        *args: Any,
        timeout: float = 10,
        **kwargs: Any,
    ) -> Result[T]:
        """
        Makes a  **Remote Blocking Call** to a function on a specific **node**. 
        Returns a Result object that indicates success or failure.
        """
        return self.submit(_auto_id(), node_id, fn, *args, **kwargs).wait(timeout)

        
    async def arun(
       
        self,
        node_id: str,
        fn: Callable[..., T],
        *args: Any,
        timeout: float = 10,
        **kwargs: Any,
    ) -> Result[T]:
        """
        Makes a  **NON-BLOCKING Remote  Call** to a function on a specific **node**. 
        Returns a Result object that indicates success or failure.
        """
        return await self.submit(_auto_id(), node_id, fn, *args, **kwargs).await_(timeout)

    # --- shell commands ---
    def shell(self, node_id: str, cmd: list[str], timeout: float = 10) -> Result[ShellResult]:
        """Executes a  **Remote Shell Command** on a specific **node**. 
            Returns a Result object that indicates success or failure."""
        return self.submit_shell(
            _auto_id(), node_id, cmd, subprocess_timeout=timeout
        ).wait(timeout + self._scheduling_overhead)

    async def ashell(
        self, node_id: str, cmd: list[str], timeout: float = 10
    ) -> Result[ShellResult]:
        """Executes a  **NON-BLOCKING Remote Shell Command** on a specific **node**. 
            Returns a Result object that indicates success or failure."""
        return await self.submit_shell(
            _auto_id(), node_id, cmd, subprocess_timeout=timeout
        ).await_(timeout + self._scheduling_overhead)
    def _outcome_from_result(self, result: Result[ShellResult]) -> Tuple[JobStatus, JobOutcome]:
            shell = result.value
            assert shell is not None
            outcome =  JobOutcome(
                    status_code=shell.code,
                    result=shell.stdout,
                    error=shell.stderr or None,
                )
            if shell.code == 0:
                return "completed",outcome
            else:
                return "failed", outcome
        # ------------------------------------------------------------------ #
        # Execution
        # ------------------------------------------------------------------ #
    async def _run_in_docker(self, job_request: JobSubmission, worker_id: str,timeout_seconds:int) -> Result[ShellResult]:
        if not worker_id:
            raise Exception("At least one worker is required")
    
        if job_request.docker_image_name == "test_image:latest":  # if we are on development
            logger.info(f"Running a test on development mode, with command {job_request.command}")
            # Load test image into the container
            load_image_result = await self.ashell(
                node_id=worker_id,
                cmd=["docker", "load", "-i", "/app/tests/fixtures/images/test_image.tar"],
                timeout=10 * 60,
            )
            logger.info(f"Load image result {load_image_result}")
    
            # Create a container of the image, binding /app to /app
            # Run the command on the container
            job_result = await self.ashell(
                node_id=worker_id,
                cmd=["docker", "run", "--rm", "--volume", "/app:/app", job_request.docker_image_name]
                + job_request.command,
                timeout=timeout_seconds,
                )
        else:
            job_result = await self.ashell(
                node_id=worker_id,
                cmd=["docker", "run", "--rm", job_request.docker_image_name] + job_request.command,
                timeout=timeout_seconds,
                )
    
            logger.info(f"Job result is {job_result}")
        return job_result
    
    async def execute_job(
        self, job_request: JobSubmission, worker_id: str,timeout_seconds:int
    ) -> Tuple[JobStatus, JobOutcome]:
        """
        Canonical entry point for running a job on a specific node.
        """
        result = await self._run_in_docker(job_request, worker_id,timeout_seconds)
        return self._outcome_from_result(result)