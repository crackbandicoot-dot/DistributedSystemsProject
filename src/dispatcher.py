from __future__ import annotations

import asyncio
import subprocess
from dataclasses import dataclass
from typing import Any, Callable, Literal, TypedDict, TypeVar, cast

import ray
import ray.util.state
from ray.exceptions import GetTimeoutError, RayError, RayTaskError
from ray.util.scheduling_strategies import NodeAffinitySchedulingStrategy

from ray_types import NodeStateLike

T = TypeVar("T")

ErrorKind = Literal["app_error", "timeout", "node_error"]

@dataclass(frozen=True, slots=True)
class ShellResult:
    code: int
    stdout: str
    stderr: str


class DispatchError(Exception):
    """Raised by Result.unwrap() when the call did not succeed."""

    def __init__(self, message: str, *, node_id: str, kind: ErrorKind | None = None) -> None:
        super().__init__(message)
        self.node_id = node_id
        self.kind = kind


@dataclass(frozen=True, slots=True)
class Result[T]:                       # the answer to "did it work?"
    ok: bool
    node_id: str
    value: T | None = None             # what the function/command returned
    error: str | None = None
    kind: ErrorKind | None = None      # "app_error" | "timeout" | "node_error"

    def unwrap(self) -> T:
        """Return the value, or raise if the call failed."""
        if not self.ok:
            raise DispatchError(self.error or "unknown error",
                                node_id=self.node_id, kind=self.kind)
        return cast(T, self.value)


@ray.remote(max_retries=0)
def _run_function(fn: Callable[..., T], args: tuple[Any, ...], kwargs: dict[str, Any]) -> T:
    return fn(*args, **kwargs)


@ray.remote(max_retries=0)
def _run_shell(cmd: list[str], timeout: float) -> ShellResult:
    p = subprocess.run(cmd, capture_output=True, text=True, timeout=timeout)
    return ShellResult(p.returncode, p.stdout, p.stderr)


def _shell_ok(value: ShellResult) -> bool:
    return value.code == 0


class Dispatcher:
    def __init__(self, address: str = "auto") -> None:
        ray.init(address=address)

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
    def _submit(self, remote_fn: Any, node_id: str, *args: Any) -> Any:
        strategy = NodeAffinitySchedulingStrategy(node_id=node_id, soft=False)
        return remote_fn.options(scheduling_strategy=strategy).remote(*args)

    # --- shared outcome mapping (used by the sync and async paths) ---
    @staticmethod
    def _success(
        node_id: str, value: Any, check: Callable[[Any], bool] | None
    ) -> Result[Any]:
        if check is not None and not check(value):
            return Result(False, node_id, value, "command failed", "app_error")
        return Result(True, node_id, value)

    @staticmethod
    def _failure(node_id: str, ref: Any, e: BaseException) -> Result[Any]:
        if isinstance(e, RayTaskError):       # your code raised
            return Result(False, node_id, error=str(e), kind="app_error")
        if isinstance(e, (GetTimeoutError, TimeoutError)):  # no answer in time
            ray.cancel(ref, force=True)
            return Result(False, node_id, error="timeout", kind="timeout")
        return Result(False, node_id, error=str(e), kind="node_error")  # RayError

    # --- blocking wait ---
    def _wait(
        self,
        ref: Any,
        node_id: str,
        timeout: float,
        check: Callable[[Any], bool] | None = None,
    ) -> Result[Any]:
        try:
            value = ray.get(ref, timeout=timeout)
        except (RayTaskError, GetTimeoutError, RayError) as e:
            return self._failure(node_id, ref, e)
        return self._success(node_id, value, check)

    # --- non-blocking wait: the event loop keeps running while we wait ---
    async def _await(
        self,
        ref: Any,
        node_id: str,
        timeout: float,
        check: Callable[[Any], bool] | None = None,
    ) -> Result[Any]:
        try:
            value = await asyncio.wait_for(ref, timeout=timeout)
        except (RayTaskError, TimeoutError, RayError) as e:
            return self._failure(node_id, ref, e)
        return self._success(node_id, value, check)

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
        ref = self._submit(_run_function, node_id, fn, args, kwargs)
        return cast(Result[T], self._wait(ref, node_id, timeout))
        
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
        ref = self._submit(_run_function, node_id, fn, args, kwargs)
        return cast(Result[T], await self._await(ref, node_id, timeout))

    # --- shell commands ---
    def shell(self, node_id: str, cmd: list[str], timeout: float = 10) -> Result[ShellResult]:
        """Executes a  **Remote Shell Command** on a specific **node**. 
            Returns a Result object that indicates success or failure."""
        ref = self._submit(_run_shell, node_id, cmd, timeout)
        return cast(
            Result[ShellResult],
            self._wait(ref, node_id, timeout + 2, check=_shell_ok),
        )

    async def ashell(
        self, node_id: str, cmd: list[str], timeout: float = 10
    ) -> Result[ShellResult]:
        """Executes a  **NON-BLOCKING Remote Shell Command** on a specific **node**. 
            Returns a Result object that indicates success or failure."""
        ref = self._submit(_run_shell, node_id, cmd, timeout)
        return cast(
            Result[ShellResult],
            await self._await(ref, node_id, timeout + 2, check=_shell_ok),
        )