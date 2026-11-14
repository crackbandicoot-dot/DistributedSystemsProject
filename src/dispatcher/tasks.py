import importlib
import os
import subprocess
from collections.abc import Callable
from typing import Any

import ray

from dispatcher.results import ShellResult, T


@ray.remote(max_retries=0)
def _run_function(fn: Callable[..., T], args: tuple[Any, ...], kwargs: dict[str, Any]) -> T:
    return fn(*args, **kwargs)


@ray.remote(max_retries=0)
def _run_entrypoint(entrypoint: str, args: list[Any], kwargs: dict[str, Any]) -> Any:
    module_name, function_name = entrypoint.split(":", maxsplit=1)
    function = getattr(importlib.import_module(module_name), function_name)
    if not callable(function):
        raise TypeError(f"entrypoint is not callable: {entrypoint}")
    return function(*args, **kwargs)


@ray.remote(max_retries=0)
def _run_command(
    argv: list[str],
    environment: dict[str, str],
    working_directory: str | None,
    timeout: float,
) -> ShellResult:
    process = subprocess.run(
        argv,
        capture_output=True,
        text=True,
        timeout=timeout,
        env={**os.environ, **environment},
        cwd=working_directory,
        shell=False,
        check=False,
    )
    return ShellResult(process.returncode, process.stdout, process.stderr)


@ray.remote(max_retries=0)
def _run_shell(cmd: list[str], timeout: float) -> ShellResult:
    p = subprocess.run(
        cmd, capture_output=True, text=True, timeout=timeout, shell=False, check=False
    )
    return ShellResult(p.returncode, p.stdout, p.stderr)

