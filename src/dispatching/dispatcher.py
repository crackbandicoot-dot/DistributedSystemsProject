from __future__ import annotations

from dataclasses import dataclass
from typing import Any, Callable, cast
import itertools
import time
from dataclasses import dataclass, field

import ray
import ray.util.state
from ray.util.scheduling_strategies import NodeAffinitySchedulingStrategy

from .ray_types import NodeStateLike
from .outcomes import _map_outcome_sync, _map_outcome_async
from .results import _shell_ok, Result, ShellResult, T
from .tasks import _run_function, _run_shell
from .instance import Instance


_oneshot_counter = itertools.count()

def _auto_id() -> str:
    return f"oneshot-{next(_oneshot_counter)}"

class Dispatcher:
    def __init__(self, address: str = "auto") -> None:
        if not ray.is_initialized():
            ray.init(address=address)
        self._scheduling_overhead = 3.0     # Magic margin added to timeout.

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