"""Code that runs on the worker nodes. Keep this module stdlib + ray only."""
import subprocess

import ray

_TEST_IMAGE_TAR = "/app/tests/fixtures/images/test_image.tar"


@ray.remote(max_retries=0)
def run_container(
    image: str, command: list[str], timeout: float, dev: bool
) -> tuple[int, str, str]:
    """Run `command` in a container of `image`. Returns (returncode, stdout, stderr)."""
    docker_run = ["docker", "run", "--rm"]
    if dev:  # development only: load the test image from a tarball and mount /app
        subprocess.run(["docker", "load", "-i", _TEST_IMAGE_TAR], check=True, capture_output=True, timeout=600)
        docker_run += ["--volume", "/app:/app"]

    p = subprocess.run([*docker_run, image, *command], capture_output=True, text=True, timeout=timeout)
    return p.returncode, p.stdout, p.stderr