import asyncio
import os
import time
from types import SimpleNamespace
from typing import cast

import pytest
import ray
from ray.cluster_utils import Cluster

from core.dtos.jobs import JobSubmission
from infra.dispatching import Dispatcher

NUM_WORKERS = 2

################################ BOILERPLATE ################################
@pytest.fixture(scope="module")
def fake_docker(tmp_path_factory: pytest.TempPathFactory):
    """
    Replace the real `docker` binary with a shim so the tests need neither a
    docker daemon nor a pulled image.

    The shim rewrites the arguments it is invoked with:

        docker run --rm IMAGE CMD ARG...   ->   CMD ARG...

    How the rewrite works: `shift 3` discards the first three positional
    parameters (`$1=run`, `$2=--rm`, `$3=IMAGE`), so afterwards `$@` holds
    exactly `CMD ARG...`; `exec` then replaces the shim with that command.

    `tmp_path_factory` (not `tmp_path`) is used because the fixture is
    module-scoped: `tmp_path` is function-scoped and would not be usable here.
    """
    # 1. Build a fake `docker` on disk that exec's the command verbatim.
    fake_bin = tmp_path_factory.mktemp("fakebin")
    docker_shim = fake_bin / "docker"
    docker_shim.write_text(
        "#!/bin/sh\n"
        "shift 3\n"      # drop `run`, `--rm`, and the image name
        'exec "$@"\n'    # run the remaining `CMD ARG...` in this process
    )
    docker_shim.chmod(0o755)

    # 2. Prepend it to PATH for the whole module, restoring on teardown.
    with pytest.MonkeyPatch.context() as mp:
        mp.setenv("PATH", f"{fake_bin}{os.pathsep}{os.environ['PATH']}")
        yield


@pytest.fixture(scope="module")
def cluster(fake_docker):
    # Same shape as docker-compose: a head with 0 CPUs plus N workers,
    # all as separate processes on this machine.
    c = Cluster(
        initialize_head=True,
        head_node_args={"num_cpus": 0},
    )
    for _ in range(NUM_WORKERS):
        c.add_node(num_cpus=1)
    yield c
    ray.shutdown()
    c.shutdown()


@pytest.fixture(scope="module")
def dispatcher(cluster: Cluster) -> Dispatcher:
    # Dispatcher calls ray.init() itself, so it is created only once.
    return Dispatcher(address=cluster.address)  # pyright: ignore[reportArgumentType]


@pytest.fixture(scope="module")
def workers(dispatcher: Dispatcher) -> list[str]:
    return [n.node_id for n in dispatcher.nodes_info() if not n.is_head_node]


def make_job(*command: str, image: str = "alpine:latest") -> JobSubmission:
    # execute_job only reads docker_image_name and command, so a stand-in avoids
    # depending on the other required fields of JobSubmission.
    return cast(
        JobSubmission,
        SimpleNamespace(docker_image_name=image, command=list(command)),
    )

#########################################################################################

# ------------------------------- nodes_info --------------------------------- #
def test_nodes_info_sees_head_and_workers(dispatcher: Dispatcher, workers: list[str]):
    nodes = dispatcher.nodes_info()
    assert len(nodes) == NUM_WORKERS + 1
    assert sum(n.is_head_node for n in nodes) == 1
    assert len(workers) == NUM_WORKERS


def test_nodes_info_maps_resources(dispatcher: Dispatcher):
    workers = [n for n in dispatcher.nodes_info() if not n.is_head_node]
    for n in workers:
        assert n.state == "ALIVE"
        assert n.resources_total["CPU_MILICORES"] == 1000
        assert n.resources_total["RAM_BYTES"] > 0


# ------------------------------- execute_job -------------------------------- #
async def test_execute_job_success(dispatcher: Dispatcher, workers: list[str]):
    status, outcome = await dispatcher.execute_job(
        make_job("echo", "hello"), workers[0], timeout_seconds=10
    )

    assert status == "completed"
    assert outcome.status_code == 0
    assert outcome.result is not None
    assert outcome.result.strip() == "hello"
    assert outcome.error is None


async def test_execute_job_nonzero_exit(dispatcher: Dispatcher, workers: list[str]):
    status, outcome = await dispatcher.execute_job(
        make_job("sh", "-c", "echo oops >&2; exit 3"), workers[1], timeout_seconds=10
    )

    assert status == "failed"
    assert outcome.status_code == 3
    assert outcome.error is not None and "oops" in outcome.error


async def test_execute_job_timeout(dispatcher: Dispatcher, workers: list[str]):
    start = time.monotonic()
    status, outcome = await dispatcher.execute_job(
        make_job("sleep", "30"), workers[0], timeout_seconds=1
    )
    elapsed = time.monotonic() - start

    assert status == "failed"
    assert outcome.status_code == -1
    assert outcome.error  # not None, not empty
    assert elapsed < 10


# --------------------------- async really overlaps --------------------------- #
async def test_execute_job_overlaps_across_nodes(dispatcher: Dispatcher, workers: list[str]):
    # Warm-up so worker process startup doesn't count in the timing.
    await asyncio.gather(
        *(dispatcher.execute_job(make_job("true"), n, timeout_seconds=10) for n in workers)
    )

    start = time.monotonic()
    results = await asyncio.gather(
        *(dispatcher.execute_job(make_job("sleep", "2"), n, timeout_seconds=10) for n in workers)
    )
    elapsed = time.monotonic() - start

    assert all(status == "completed" for status, _ in results)
    # Sequential would take >= 2s * NUM_WORKERS = 4s; concurrent takes about 2s.
    assert elapsed < 2 * NUM_WORKERS - 0.5


async def test_execute_job_does_not_block_the_event_loop(
    dispatcher: Dispatcher, workers: list[str]
):
    ticks = 0

    async def ticker() -> None:
        nonlocal ticks
        while True:
            await asyncio.sleep(0.1)
            ticks += 1

    task = asyncio.create_task(ticker())
    try:
        status, _ = await dispatcher.execute_job(
            make_job("sleep", "2"), workers[0], timeout_seconds=10
        )
    finally:
        task.cancel()

    assert status == "completed"
    # A blocked loop would have ticked ~0 times during the 2s wait.
    assert ticks >= 10


# Keep this one LAST: it kills a worker, so later tests would see one fewer node.
async def test_dead_node_is_reported(
    cluster: Cluster, dispatcher: Dispatcher, workers: list[str]
):
    victim = workers[0]
    # worker_nodes is a set: find the Node object that matches the victim's id.
    victim_node = next(n for n in cluster.worker_nodes if n.node_id == victim)
    cluster.remove_node(victim_node)

    status, outcome = await dispatcher.execute_job(
        make_job("true"), victim, timeout_seconds=2
    )

    assert status == "failed"
    assert outcome.status_code == -1
    assert outcome.error