from __future__ import annotations

import itertools
import time
from collections.abc import Callable
from typing import Any, cast

import ray
import ray.util.state
from ray.util.scheduling_strategies import NodeAffinitySchedulingStrategy

from domain import (
    CommandPayload,
    InstanceState,
    JobInstance,
    JobSpec,
    PythonCallablePayload,
    transition_instance,
)
from dispatcher.instance import Instance
from dispatcher.outcomes import _map_outcome_async, _map_outcome_sync
from dispatcher.ray_types import NodeStateLike
from dispatcher.results import Result, ShellResult, T, _shell_ok
from dispatcher.tasks import _run_command, _run_entrypoint, _run_function, _run_shell

_oneshot_counter = itertools.count()

def _auto_id() -> str:
    return f"oneshot-{next(_oneshot_counter)}"

class Dispatcher:
    def __init__(
        self,
        address: str = "auto",
        *,
        command_allowlist: set[str] | None = None,
    ) -> None:
        if not ray.is_initialized():
            ray.init(address=address)
        self._scheduling_overhead = 3.0     # Magic margin added to timeout.
        self._command_allowlist = frozenset(command_allowlist or ())

    # --- cluster map ---
    def map(self) -> list[NodeStateLike]:
        """Returns a list of all nodes in the cluster, including their IP addresses and node IDs."""
        return cast(list[NodeStateLike], ray.util.state.list_nodes())
    
    def find_by_ip(self, ip: str) -> NodeStateLike | None:
        """
        Gets a node info given its IP address. Returns None if the node is not found.
        """
        return next((n for n in self.map() if n.node_ip == ip), None)

    # --- tell one specific node to do something ---
    def _remote_call(
        self, remote_fn: Any, node_id: str, *args: Any, **task_options: Any
    ) -> Any:
        strategy = NodeAffinitySchedulingStrategy(node_id=node_id, soft=False)
        return remote_fn.options(
            scheduling_strategy=strategy, **task_options
        ).remote(*args)

    def submit(
        self,
        spec: JobSpec,
        instance: JobInstance,
    ) -> Instance[Any]:
        """Submit one already-created, already-assigned domain instance.

        Replica counts and max_replicas_per_node are coordinator concerns; this
        method validates the selected node and lets Ray enforce resource limits.
        """
        if instance.state not in {InstanceState.PENDING, InstanceState.RETRYING}:
            raise ValueError("only pending or retrying JobInstances can be submitted")
        if instance.node_id is None:
            raise ValueError("JobInstance.node_id must be assigned before submission")

        node = next(
            (node for node in self.map() if node.node_id == instance.node_id), None
        )
        constraints = spec.constraints
        if node is None or node.state != "ALIVE":
            raise ValueError("assigned node is not alive in the Ray cluster")
        if constraints.required_node_ids and node.node_id not in constraints.required_node_ids:
            raise ValueError("assigned node is not in required_node_ids")
        if node.node_id in constraints.excluded_node_ids:
            raise ValueError("assigned node is excluded by placement constraints")
        if any(
            node.labels.get(key) != value
            for key, value in constraints.required_labels.items()
        ):
            raise ValueError("assigned node does not satisfy required_labels")

        payload = spec.payload
        if isinstance(payload, CommandPayload):
            if payload.argv[0] not in self._command_allowlist:
                raise ValueError(
                    f"command executable is not allowlisted: {payload.argv[0]!r}"
                )
            remote_fn = _run_command
            args = (
                payload.argv,
                payload.environment,
                payload.working_directory,
                spec.timeout_seconds,
            )
            check = _shell_ok
        elif isinstance(payload, PythonCallablePayload):
            remote_fn = _run_entrypoint
            args = (payload.entrypoint, payload.args, payload.kwargs)
            check = None
        else:
            raise TypeError(f"unsupported JobSpec payload: {type(payload).__name__}")

        resources = spec.resources
        task_options: dict[str, Any] = {
            "num_cpus": resources.cpu,
            "num_gpus": resources.gpu,
        }
        if resources.memory_bytes is not None:
            task_options["memory"] = resources.memory_bytes
        if resources.custom:
            task_options["resources"] = resources.custom

        scheduled = transition_instance(instance, InstanceState.SCHEDULING)
        ref = self._remote_call(remote_fn, instance.node_id, *args, **task_options)
        submitted = scheduled.model_copy(update={"execution_id": ref.hex()})
        return Instance(
            job_id=str(instance.job_id),
            node_id=instance.node_id,
            ref=ref,
            started_at=time.monotonic(),
            check=check,
            job_instance=submitted,
            default_timeout=spec.timeout_seconds,
        )

    def submit_call(
        self,
        job_id: str,
        node_id: str,
        fn: Callable[..., T],
        *args: Any,
        check: Callable[[Any], bool] | None = None,
        **kwargs: Any,
    ) -> Instance[T]:
        """Submit a low-level callable without a domain JobSpec."""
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
        return self.submit_call(_auto_id(), node_id, fn, *args, **kwargs).wait(timeout)

        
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
        return await self.submit_call(_auto_id(), node_id, fn, *args, **kwargs).await_(timeout)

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