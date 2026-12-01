import asyncio
from logging import getLogger

from pydantic import ValidationError

from infra.transport.docker_models import (
    FINISHED,
    LABEL,
    ContainerStatus,
    InspectedContainer,
    parse_inspect_output,
)

logger = getLogger(__name__)

async def _docker(*args: str) -> tuple[int, str, str]:
    """Async docker call. Returns (returncode, stdout, stderr).

    If cancelled, the docker process is killed.
    """
    proc = await asyncio.create_subprocess_exec(
        "docker",
        *args,
        stdout=asyncio.subprocess.PIPE,
        stderr=asyncio.subprocess.PIPE,
    )
    try:
        stdout, stderr = await proc.communicate()
    except asyncio.CancelledError:
        proc.kill()
        await proc.wait()
        raise
    return proc.returncode or 0, stdout.decode(), stderr.decode()


async def start_container(name: str, image: str, command: list[str]) -> bool:
    """Start a detached container. Returns True on success.

    Cancelling this coroutine kills the docker process and removes the
    half-created container, so a cancelled start leaves nothing behind.
    """
    try:
        returncode, _, stderr = await _docker(
            "run", "-d", "--name", name, "--label", LABEL, image, *command
        )
        logger.info(f"Started container {name} with image {image} and command {command}")
        
    except asyncio.CancelledError:
        await remove_container(name)
        raise

    if returncode != 0:
        logger.error("Could not start container %s: %s", name, stderr.strip())
        return False
    logger.info("Started container %s", name)
    return True


async def stop_container(name: str) -> bool:
    returncode, _, stderr = await _docker("stop", name)
    if returncode != 0:
        logger.error("Could not stop container %s: %s", name, stderr.strip())
        return False
    logger.info("Stopped container %s", name)
    return True


async def remove_container(name: str) -> bool:
    """Force-remove a container. Idempotent: a missing container counts as success."""
    returncode, _, stderr = await _docker("rm", "--force", name)
    if returncode == 0:
        logger.info("Removed container %s", name)
        return True
    if "No such container" in stderr:
        logger.debug("Container %s was already gone", name)
        return True
    logger.error("Could not remove container %s: %s", name, stderr.strip())
    return False


async def _build_status(container: InspectedContainer) -> ContainerStatus | None:
    """Build a status from an already-inspected container. Only finished containers cost a `docker logs`."""
    state = container.state.status
    if state not in FINISHED:
        return ContainerStatus(
            name=container.name, state=state, exit_code=None, stdout=None, stderr=None
        )

    returncode, logs_stdout, logs_stderr = await _docker("logs", container.name)
    if returncode != 0:
        logger.error("Could not read logs of %s: %s", container.name, logs_stderr.strip())
        return None

    return ContainerStatus(
        name=container.name,
        state=state,
        exit_code=container.state.exit_code,
        stdout=logs_stdout,
        stderr=logs_stderr,
    )


async def get_all_containers_status() -> list[ContainerStatus]:
    """Return the status of every labeled container, whatever its state.

    Two docker calls for everything, plus one parallel `logs` per finished container.
    Containers whose status can't be read are logged and skipped.
    """
    returncode, stdout, stderr = await _docker("ps", "-aq", "--filter", f"label={LABEL}")
    if returncode != 0:
        logger.error("Could not list containers: %s", stderr.strip())
        return []

    ids = stdout.split()
    if not ids:
        return []

    # One inspect for all. If one container vanished in between, docker fails
    # but still prints the others, so we parse whatever came out.
    returncode, stdout, stderr = await _docker("inspect", *ids)
    if returncode != 0:
        logger.warning("Inspect was partial: %s", stderr.strip())
    try:
        inspected = parse_inspect_output(stdout)
    except ValidationError as exc:
        logger.error("Could not parse inspect output: %s", exc)
        return []

    results = await asyncio.gather(*(_build_status(c) for c in inspected))
    return [status for status in results if status is not None]