import asyncio
from collections.abc import Callable
from typing import Any
from dispatcher.results import Result, ErrorKind
from ray.exceptions import GetTimeoutError, RayError, RayTaskError, TaskCancelledError
import ray

# Dispatcher outcome mappers
def _map_success(node_id: str, value: Any, check: Callable[[Any], bool] | None) -> Result[Any]:
        if check is not None and not check(value):
            return Result(False, node_id, value, "command failed", "app_error")
        return Result(True, node_id, value)

def _map_failure(node_id: str, ref: Any, e: BaseException) -> Result[Any]:
    if isinstance(e, TaskCancelledError):  # the caller cancelled
        return Result(False, node_id, error="cancelled", kind="cancelled")
    if isinstance(e, RayTaskError):       # your code raised
        return Result(False, node_id, error=str(e), kind="app_error")
    if isinstance(e, (GetTimeoutError, TimeoutError)):  # no answer in time
        ray.cancel(ref, force=True)
        return Result(False, node_id, error="timeout", kind="timeout")
    return Result(False, node_id, error=str(e), kind="node_error")  # RayError


# map outcome gets fileds instead of Instance object bcause of circular dependence Instance -> _map_outcome -> Instance

def _map_outcome_sync(
    node_id: str, ref: ray.ObjectRef, check: Callable[[Any], bool] | None, timeout: float
) -> Result[Any]:
    try:
        value = ray.get(ref, timeout=timeout)
    except (RayTaskError, GetTimeoutError, RayError) as e:
        return _map_failure(node_id, ref, e)
    return _map_success(node_id, value, check)

async def _map_outcome_async(
    node_id: str, ref: ray.ObjectRef, check: Callable[[Any], bool] | None, timeout: float
) -> Result[Any]:
    try:
        value = await asyncio.wait_for(ref, timeout=timeout)
    except (RayTaskError, TimeoutError, RayError) as e:
        return _map_failure(node_id, ref, e)
    return _map_success(node_id, value, check)
