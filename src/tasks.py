from typing import Any
import subprocess
from collections.abc import Callable
import ray
from results import ShellResult, T

@ray.remote(max_retries=0)
def _run_function(fn: Callable[..., T], args: tuple[Any, ...], kwargs: dict[str, Any]) -> T:
    return fn(*args, **kwargs)


@ray.remote(max_retries=0)
def _run_shell(cmd: list[str], timeout: float) -> ShellResult:
    p = subprocess.run(cmd, capture_output=True, text=True, timeout=timeout)
    return ShellResult(p.returncode, p.stdout, p.stderr)

