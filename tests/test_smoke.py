"""Smoke tests: is Ray installed, and does the Docker cluster behave?

Local tests run anywhere:       pytest -m "not cluster"
Cluster tests run in Docker:    see README (docker compose exec ...)
"""
import os

import pytest
import ray


@ray.remote
def add(a, b):
    return a + b


@ray.remote
def whoami():
    # Returns the id of the node this task ran on
    return ray.get_runtime_context().get_node_id()


@ray.remote
class Counter:
    def __init__(self):
        self.value = 0

    def incr(self):
        self.value += 1
        return self.value


@pytest.fixture
def local_ray():
    ray.init(address="local", num_cpus=2, include_dashboard=False)
    yield
    ray.shutdown()


@pytest.fixture
def cluster_ray():
    address = os.environ.get("RAY_ADDRESS")
    if not address:
        pytest.skip("RAY_ADDRESS not set: not running inside the Docker cluster")
    ray.init(address=address)
    yield
    ray.shutdown()


def test_local_task(local_ray):
    assert ray.get(add.remote(2, 3)) == 5


def test_local_actor(local_ray):
    counter = Counter.remote()
    assert ray.get(counter.incr.remote()) == 1 # pyright: ignore[reportFunctionMemberAccess]
    assert ray.get(counter.incr.remote()) == 2 # pyright: ignore[reportFunctionMemberAccess] #r


@pytest.mark.cluster
def test_cluster_has_workers(cluster_ray):
    nodes = [n for n in ray.nodes() if n["Alive"]]
    workers = [n for n in nodes if n["Resources"].get("CPU", 0) > 0]
    assert len(workers) >= 2, f"expected >= 2 worker nodes, found {len(workers)}"


@pytest.mark.cluster
def test_cluster_runs_tasks_on_workers(cluster_ray):
    worker_ids = {
        n["NodeID"]
        for n in ray.nodes()
        if n["Alive"] and n["Resources"].get("CPU", 0) > 0
    }
    ran_on = set(ray.get([whoami.remote() for _ in range(6)]))
    # The head has 0 CPUs, so every task must land on a worker
    assert ran_on <= worker_ids