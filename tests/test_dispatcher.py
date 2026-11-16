import asyncio
import time

import pytest
import ray
from ray.cluster_utils import Cluster

from dispatcher.dispatcher import Dispatcher
from dispatcher.results import DispatchError, Result

NUM_WORKERS = 2

################################ BOILERPLATE ################################
@pytest.fixture(scope="module")
def cluster():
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
    return Dispatcher(address=cluster.address) # pyright: ignore[reportArgumentType]


@pytest.fixture(scope="module")
def workers(dispatcher: Dispatcher) -> list[str]:
    return [n.node_id for n in dispatcher.map() if not n.is_head_node]

#########################################################################################

def test_map_sees_head_and_workers(dispatcher: Dispatcher, workers: list[str]):
    nodes = dispatcher.map()
    assert len(nodes) == NUM_WORKERS + 1
    assert sum(n.is_head_node for n in nodes) == 1
    assert len(workers) == NUM_WORKERS


def test_find_by_ip(dispatcher: Dispatcher):
    node = dispatcher.map()[0]
    assert dispatcher.find_by_ip(node.node_ip) is not None
    assert dispatcher.find_by_ip("203.0.113.254") is None

def test_shell_timeout(dispatcher, workers):
    assert dispatcher._scheduling_overhead > 0

# ------------------------------ run (blocking) ------------------------------ #
def test_run_success(dispatcher: Dispatcher, workers: list[str]):
    def add(a: int, b: int) -> int:
        return a + b

    result = dispatcher.run(workers[0], add, 2, 3)

    assert result.ok
    assert result.value == 5
    assert result.node_id == workers[0]


def test_run_lands_on_the_requested_node(dispatcher: Dispatcher, workers: list[str]):
    def where() -> str:
        import ray
        return ray.get_runtime_context().get_node_id()

    # Targeting each worker in turn must run on exactly that worker.
    for node_id in workers:
        result = dispatcher.run(node_id, where)
        assert result.ok
        assert result.value == node_id


def test_run_app_error(dispatcher: Dispatcher, workers: list[str]):
    def boom() -> None:
        raise ValueError("kaboom")

    result = dispatcher.run(workers[0], boom)

    assert not result.ok
    assert result.kind == "app_error"
    assert result.error is not None and "kaboom" in result.error


def test_run_timeout(dispatcher: Dispatcher, workers: list[str]):
    def slow() -> None:
        import time
        time.sleep(30)

    result = dispatcher.run(workers[0], slow, timeout=1)

    assert not result.ok
    assert result.kind == "timeout"


# ----------------------------- shell (blocking) ----------------------------- #
def test_shell_success(dispatcher: Dispatcher, workers: list[str]):
    result = dispatcher.shell(workers[1], ["echo", "hello"])

    assert result.ok
    assert result.unwrap().stdout.strip() == "hello"


def test_shell_nonzero_exit(dispatcher: Dispatcher, workers: list[str]):
    result = dispatcher.shell(workers[1], ["sh", "-c", "exit 3"])

    assert not result.ok
    assert result.kind == "app_error"
    assert result.value is not None and result.value.code == 3


# ------------------------------- run (async) -------------------------------- #
async def test_arun_success(dispatcher: Dispatcher, workers: list[str]):
    def add(a: int, b: int) -> int:
        return a + b

    result = await dispatcher.arun(workers[0], add, 2, 3)

    assert result.ok
    assert result.value == 5
    assert result.node_id == workers[0]


async def test_arun_lands_on_the_requested_node(dispatcher: Dispatcher, workers: list[str]):
    def where() -> str:
        import ray
        return ray.get_runtime_context().get_node_id()

    for node_id in workers:
        result = await dispatcher.arun(node_id, where)
        assert result.ok
        assert result.value == node_id


async def test_arun_app_error(dispatcher: Dispatcher, workers: list[str]):
    def boom() -> None:
        raise ValueError("kaboom")

    result = await dispatcher.arun(workers[0], boom)

    assert not result.ok
    assert result.kind == "app_error"
    assert result.error is not None and "kaboom" in result.error


async def test_arun_timeout(dispatcher: Dispatcher, workers: list[str]):
    def slow() -> None:
        import time
        time.sleep(30)

    result = await dispatcher.arun(workers[0], slow, timeout=1)

    assert not result.ok
    assert result.kind == "timeout"


# ------------------------------ shell (async) ------------------------------- #
async def test_ashell_success(dispatcher: Dispatcher, workers: list[str]):
    result = await dispatcher.ashell(workers[1], ["echo", "hello"])

    assert result.ok
    assert result.unwrap().stdout.strip() == "hello"


async def test_ashell_nonzero_exit(dispatcher: Dispatcher, workers: list[str]):
    result = await dispatcher.ashell(workers[1], ["sh", "-c", "exit 3"])

    assert not result.ok
    assert result.kind == "app_error"
    assert result.value is not None and result.value.code == 3


# --------------------------- async really overlaps --------------------------- #
async def test_arun_overlaps_across_nodes(dispatcher: Dispatcher, workers: list[str]):
    def nap() -> None:
        import time
        time.sleep(3)

    def noop() -> None:
        pass

    # Warm-up so worker process startup doesn't count in the timing.
    await asyncio.gather(*(dispatcher.arun(n, noop) for n in workers))

    start = time.monotonic()
    results = await asyncio.gather(*(dispatcher.arun(n, nap) for n in workers))
    elapsed = time.monotonic() - start

    assert all(r.ok for r in results)
    # Sequential would take >= 3s * NUM_WORKERS = 6s; concurrent takes about 3s.
    assert elapsed < 3 * NUM_WORKERS - 0.5


async def test_arun_does_not_block_the_event_loop(dispatcher: Dispatcher, workers: list[str]):
    def nap() -> None:
        import time
        time.sleep(2)

    ticks = 0

    async def ticker() -> None:
        nonlocal ticks
        while True:
            await asyncio.sleep(0.1)
            ticks += 1

    task = asyncio.create_task(ticker())
    try:
        result = await dispatcher.arun(workers[0], nap)
    finally:
        task.cancel()

    assert result.ok
    # A blocked loop would have ticked ~0 times during the 2s wait.
    assert ticks >= 10


# --------------------------------- Result ----------------------------------- #
def test_unwrap_raises():
    result: Result[int] = Result(False, "node-1", error="nope", kind="node_error")

    with pytest.raises(DispatchError) as exc:
        result.unwrap()

    assert exc.value.node_id == "node-1"
    assert exc.value.kind == "node_error"

##################################################################################

async def test_submit_does_not_block(dispatcher, workers):
    def nap(): import time; time.sleep(3)
    start = time.monotonic()
    inst = dispatcher.submit_call("t", workers[0], nap)
    elapsed = time.monotonic() - start
    assert elapsed < 0.5
    inst.cancel()

async def test_cancel_frees_the_worker(dispatcher, workers):
    def nap(): import time; time.sleep(30)
    def noop(): return 42

    await dispatcher.arun(workers[0], noop)          # warm-up worker

    inst = dispatcher.submit_call("cancel-me", workers[0], nap)
    await asyncio.sleep(0.2)                          # good race
    inst.cancel()

    start = time.monotonic()
    result = await dispatcher.arun(workers[0], noop, timeout=5)
    elapsed = time.monotonic() - start

    assert result.ok
    assert elapsed < 2

async def test_cancelled_kind(dispatcher, workers):
    def nap(): import time; time.sleep(30)
    inst = dispatcher.submit_call("c", workers[0], nap)
    await asyncio.sleep(0.2)
    inst.cancel()
    result = inst.wait(timeout=5)
    assert not result.ok
    assert result.kind == "cancelled"

def test_done_is_non_blocking(dispatcher, workers):
    def noop(): return 1
    inst = dispatcher.submit_call("d", workers[0], noop)
    # right after submit, may or may not be ready; but done() must not block
    t0 = time.monotonic()
    _ = inst.done()
    assert time.monotonic() - t0 < 0.5


# Keep this one LAST: it kills a worker, so later tests would see one fewer node.
async def test_dead_node_is_reported(
    cluster: Cluster, dispatcher: Dispatcher, workers: list[str]
):
    victim = workers[0]
    # worker_nodes is a set: find the Node object that matches the victim's id.
    victim_node = next(n for n in cluster.worker_nodes if n.node_id == victim)
    cluster.remove_node(victim_node)

    sync_result = dispatcher.run(victim, lambda: 1, timeout=5)
    async_result = await dispatcher.arun(victim, lambda: 1, timeout=5)

    for result in (sync_result, async_result):
        assert not result.ok
        assert result.kind in ("node_error", "timeout")