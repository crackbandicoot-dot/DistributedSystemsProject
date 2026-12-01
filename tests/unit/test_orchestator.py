import copy
import logging
from dataclasses import dataclass
from typing import Dict, Generic, Literal, Optional, Set, TypeVar

import pytest

from services.orchestrator import Orchestrator, TransitionManager
from core.models.instances import Instance, InstanceState
from core.models.nodes import Node, NodeState
from core.models.submissions import Submission
from core.ports.repos import NodeRepo, SubmissionRepo, InstanceRepo, UnitOfWork
from core.ports.transport import Reporter, Dispatcher

log = logging.getLogger("orchestrator.tests")


# =============================================================================
# Factories (the models have no constructors, so attributes are set here)
# =============================================================================
def make_node(id: str, cpu: int = 4000, ram: int = 8 * 1024**3, state: NodeState = "alive") -> Node:
    node = Node()
    node.id = id
    node.state = state
    node.total_resources = {"CPU_MILICORES": cpu, "RAM_BYTES": ram}
    node.used_resources = {"CPU_MILICORES": 0, "RAM_BYTES": 0}
    return node


def make_submission(id: str, cpu: int = 1000, ram: int = 1024**3, payload: str = "") -> Submission:
    sub = Submission()
    sub.id = id
    sub.resources = {"CPU_MILICORES": cpu, "RAM_BYTES": ram}
    sub.payload = payload
    return sub


def make_instance(id: str, submission_id: str, state: InstanceState = "pending") -> Instance:
    inst = Instance()
    inst.id = id
    inst.state = state
    inst.node_id = None
    inst.submission_id = submission_id
    inst.outcome = ""
    return inst


# =============================================================================
# Persistence: staged store + atomic unit of work
#
#   committed : what is durably stored (what a restart would see)
#   staged    : changes made since the last save(), visible to reads inside the
#               same "session" but NOT durable until save()
#
#   save()     -> staged becomes committed, all together
#   rollback() -> staged is thrown away, nothing was persisted
# =============================================================================
T = TypeVar("T")


class StagedStore(Generic[T]):
    def __init__(self) -> None:
        self.committed: Dict[str, T] = {}
        self.staged: Dict[str, T] = {}

    def get(self, id: str) -> Optional[T]:
        found = self.staged.get(id, self.committed.get(id))
        return copy.deepcopy(found) if found is not None else None

    def all(self) -> list[T]:
        merged = {**self.committed, **self.staged}
        return [copy.deepcopy(v) for v in merged.values()]

    def put(self, id: str, obj: T) -> None:
        self.staged[id] = copy.deepcopy(obj)

    def seed(self, id: str, obj: T) -> None:  # test setup: straight into committed
        self.committed[id] = copy.deepcopy(obj)

    def commit(self) -> None:
        self.committed.update(self.staged)
        self.staged.clear()

    def rollback(self) -> None:
        self.staged.clear()

    @property
    def dirty(self) -> bool:
        return bool(self.staged)


class InMemoryUnitOfWork(UnitOfWork):
    def __init__(self) -> None:
        self._stores: list[StagedStore] = []
        self.save_count = 0

    def register(self, store: StagedStore) -> None:
        self._stores.append(store)

    def save(self) -> None:
        for s in self._stores:
            s.commit()
        self.save_count += 1

    def rollback(self) -> None:
        for s in self._stores:
            s.rollback()

    @property
    def dirty(self) -> bool:
        return any(s.dirty for s in self._stores)


class InMemoryNodeRepo(NodeRepo):
    def __init__(self, uow: InMemoryUnitOfWork) -> None:
        self.store: StagedStore[Node] = StagedStore()
        uow.register(self.store)

    def seed(self, node: Node) -> None:  # test helper, not in the port
        self.store.seed(node.id, node)

    def create(self, node: Node) -> None:
        if self.store.get(node.id):
            raise KeyError(f"Node {node.id} already exists")
        self.store.put(node.id, node)

    def update(self, node: Node) -> None:
        if not self.store.get(node.id):
            raise KeyError(f"Node {node.id} does not exist")
        self.store.put(node.id, node)

    def get_in_state(self, state: NodeState) -> list[Node]:
        return [n for n in self.store.all() if n.state == state]

    def get_all(self) -> list[Node]:
        return self.store.all()

    def get_by_id(self, id: str) -> Optional[Node]:
        return self.store.get(id)


class InMemorySubmissionRepo(SubmissionRepo):
    def __init__(self, uow: InMemoryUnitOfWork) -> None:
        self.store: StagedStore[Submission] = StagedStore()
        uow.register(self.store)

    def seed(self, submission: Submission) -> None:  # test helper, not in the port
        self.store.seed(submission.id, submission)

    def get_by_id(self, submission_id: str) -> Submission:
        found = self.store.get(submission_id)
        assert found, f"Submission {submission_id} not seeded"
        return found


class InMemoryInstanceRepo(InstanceRepo):
    def __init__(self, uow: InMemoryUnitOfWork) -> None:
        self.store: StagedStore[Instance] = StagedStore()
        uow.register(self.store)

    def seed(self, instance: Instance) -> None:  # test helper, not in the port
        self.store.seed(instance.id, instance)

    def get_in_state(self, state: InstanceState) -> list[Instance]:
        return [i for i in self.store.all() if i.state == state]

    def get_all(self) -> list[Instance]:
        return self.store.all()

    def get_by_id(self, id: str) -> Optional[Instance]:
        return self.store.get(id)

    def get_by_node_id(self, node_id: str) -> list[Instance]:
        return [i for i in self.store.all() if i.node_id == node_id]

    def update(self, instance: Instance) -> None:
        if not self.store.get(instance.id):
            raise KeyError(f"Instance {instance.id} does not exist")
        self.store.put(instance.id, instance)

    def requeue_with_node_id(self, node_id: str) -> None:
        # Only instances actually occupying the node go back to pending
        for inst in self.store.all():
            if inst.node_id == node_id and inst.state in ("starting", "running"):
                inst.state = "pending"
                inst.node_id = None
                self.store.put(inst.id, inst)


# =============================================================================
# Worker simulator: a fake "real world" (machines + containers)
#
#   * Dispatcher calls only go to an INBOX. Sending a command is not an effect.
#   * Time moves only when the test says so:
#       deliver() -> the world receives queued commands and applies them
#       advance() -> the world progresses (starting containers become running)
#   * Reporter calls show the world's current truth.
#   * crash_node / revive_node / finish_instance inject events nobody asked for.
#   * drop_pending_commands() simulates lost messages.
#   * `events` is a readable timeline: print it when debugging.
# =============================================================================
CommandKind = Literal["START", "KILL", "KILL_ALL"]


@dataclass
class Command:
    kind: CommandKind
    node_id: str
    instance: Optional[Instance] = None
    submission: Optional[Submission] = None

    def __str__(self) -> str:
        target = f" {self.instance.id}" if self.instance else ""
        return f"{self.kind}{target} -> {self.node_id}"


class WorkerSimulator(Dispatcher, Reporter):
    def __init__(self) -> None:
        self._nodes: Dict[str, Node] = {}
        self._instances: Dict[str, Instance] = {}  # containers that really exist
        self._clean: Set[str] = set()  # nodes with no leftover containers
        self._inbox: list[Command] = []
        self.events: list[str] = []

    def _log(self, msg: str) -> None:
        self.events.append(msg)
        log.debug("[sim] %s", msg)

    def _alive(self, node_id: str) -> bool:
        node = self._nodes.get(node_id)
        return bool(node and node.state == "alive")

    # ---- time controls -------------------------------------------------------
    @property
    def pending_commands(self) -> list[str]:
        return [str(c) for c in self._inbox]

    def deliver(self, max_commands: Optional[int] = None) -> int:
        count = 0
        while self._inbox and (max_commands is None or count < max_commands):
            self._apply(self._inbox.pop(0))
            count += 1
        return count

    def drop_pending_commands(self) -> int:
        dropped = len(self._inbox)
        for cmd in self._inbox:
            self._log(f"{cmd} LOST in transit")
        self._inbox.clear()
        return dropped

    def advance(self) -> None:
        for real in self._instances.values():
            if real.state == "starting" and self._alive(real.node_id or ""):
                real.state = "running"
                self._log(f"{real.id} is now running on {real.node_id}")

    def _apply(self, cmd: Command) -> None:
        if not self._alive(cmd.node_id):
            self._log(f"{cmd} DROPPED (node not alive)")
            return

        if cmd.kind == "START":
            assert cmd.instance
            if cmd.instance.id in self._instances:
                self._log(f"{cmd} ignored (already exists)")
                return
            real = copy.deepcopy(cmd.instance)
            real.state = "starting"
            real.node_id = cmd.node_id
            self._instances[real.id] = real
            self._clean.discard(cmd.node_id)
            self._log(f"{cmd} accepted, container is starting")

        elif cmd.kind == "KILL":
            assert cmd.instance
            real = self._instances.get(cmd.instance.id)
            if real is None:
                # Never started here: report canceled so the orchestrator can move on
                real = copy.deepcopy(cmd.instance)
                real.node_id = cmd.node_id
                self._instances[real.id] = real
            real.state = "canceled"
            self._log(f"{cmd} accepted, instance is canceled")

        elif cmd.kind == "KILL_ALL":
            for iid in [i for i, r in self._instances.items() if r.node_id == cmd.node_id]:
                del self._instances[iid]
            self._clean.add(cmd.node_id)
            self._log(f"{cmd} accepted, node wiped and clean")

    # ---- events injected by the test --------------------------------------------
    def add_node(self, node: Node) -> None:
        self._nodes[node.id] = copy.deepcopy(node)
        self._clean.add(node.id)
        self._log(f"node {node.id} joined as {node.state}")

    def crash_node(self, node_id: str) -> None:
        self._nodes[node_id].state = "dead"
        self._clean.discard(node_id)
        for iid in [i for i, r in self._instances.items() if r.node_id == node_id]:
            del self._instances[iid]  # containers die with the machine
        self._log(f"node {node_id} CRASHED")

    def revive_node(self, node_id: str) -> None:
        self._nodes[node_id].state = "alive"
        self._log(f"node {node_id} is back alive (empty)")
        
    def clean_node(self,node_id:str):
        self._clean.add(node_id)

    def finish_instance(self, instance_id: str, outcome: str = "ok") -> None:
        real = self._instances[instance_id]
        assert real.state == "running", f"{instance_id} is {real.state}, not running"
        real.state = "finished"
        real.outcome = outcome
        self._log(f"{instance_id} finished with outcome={outcome!r}")

    # ---- Dispatcher: only enqueue -----------------------------------------------
    def send_starting_signal(self, node_id: str, instance: Instance, submission: Submission) -> None:
        self._inbox.append(Command("START", node_id, copy.deepcopy(instance), copy.deepcopy(submission)))

    def send_kill_signal(self, node_id: str, instance: Instance) -> None:
        self._inbox.append(Command("KILL", node_id, copy.deepcopy(instance)))

    def send_kill_all_signal(self, node_id: str) -> None:
        self._inbox.append(Command("KILL_ALL", node_id))

    # ---- Reporter: current truth -------------------------------------------------
    def nodes_report(self) -> Dict[str, Node]:
        return copy.deepcopy(self._nodes)

    def clean_nodes(self) -> Set[str]:
        return set(self._clean)

    def instances_report(self) -> Dict[str, Instance]:
        return copy.deepcopy(self._instances)


# =============================================================================
# Env: the single object your tests use
# =============================================================================
def fit_score(instance: Instance, submission: Submission, node: Node) -> float:
    """0 if it doesn't fit, otherwise the fraction of free CPU."""
    for res, needed in submission.resources.items():
        if node.total_resources[res] - node.used_resources[res] < needed:
            return 0
    free_cpu = node.total_resources["CPU_MILICORES"] - node.used_resources["CPU_MILICORES"]
    return free_cpu / node.total_resources["CPU_MILICORES"]


@dataclass
class Env:
    uow: InMemoryUnitOfWork
    nodes: InMemoryNodeRepo
    submissions: InMemorySubmissionRepo
    instances: InMemoryInstanceRepo
    sim: WorkerSimulator
    transitions: TransitionManager
    orchestrator: Orchestrator

    # ---- setup helpers -----------------------------------------------------------
    def add_node(self, id: str, cpu: int = 4000, ram: int = 8 * 1024**3, state: NodeState = "alive") -> Node:
        """Registers the node on BOTH sides: orchestrator's DB and the real world."""
        node = make_node(id, cpu,ram, state)
        self.nodes.seed(node)
        self.sim.add_node(node)
        return node

    def add_instance(self, id: str, cpu: int = 1000, ram: int = 1024**3) -> Instance:
        """Creates a submission 'sub-<id>' and a pending instance for it."""
        self.submissions.seed(make_submission(f"sub-{id}", cpu=cpu, ram=ram))
        inst = make_instance(id, submission_id=f"sub-{id}")
        self.instances.seed(inst)
        return inst

    # ---- time ---------------------------------------------------------------------
    def tick(self, world: bool = True) -> None:
        """One orchestrator tick; then (if world=True) the world delivers and advances.
        Use tick(world=False) to leave commands in flight (then drop or deliver them yourself)."""
        self.orchestrator.tick()
        if world:
            self.sim.deliver()
            self.sim.advance()

    def timeline(self) -> str:
        return "\n".join(self.sim.events)


@pytest.fixture
def env():
    uow = InMemoryUnitOfWork()
    nodes = InMemoryNodeRepo(uow)
    submissions = InMemorySubmissionRepo(uow)
    instances = InMemoryInstanceRepo(uow)
    sim = WorkerSimulator()
    transitions = TransitionManager(uow, instances, nodes, submissions)
    orchestrator = Orchestrator(
        instance_repo=instances,
        nodes_repo=nodes,
        submission_repo=submissions,
        dispatcher=sim,
        reporter=sim,
        transitions_manager=transitions,
        score_function=fit_score,
    )
    e = Env(uow, nodes, submissions, instances, sim, transitions, orchestrator)
    yield e
    # Runs after every test: a transition that forgot save() fails here.
    assert not uow.dirty, "Unsaved changes left staged: some transition forgot unit_of_work.save()"


# =============================================================================
# Example (delete me): shows how env is used
# =============================================================================
def test_pending_to_starting(env):
    env.add_instance("i1")
    env.add_node("n1",)
    assert env.instances.get_by_id("i1").state == "pending"
    assert env.nodes.get_by_id("n1").used_resources["CPU_MILICORES"] == 0
    assert env.nodes.get_by_id("n1").used_resources["RAM_BYTES"] == 0
    env.tick()  # schedule: pending -> starting, resources reserved
    assert env.instances.get_by_id("i1").state == "starting"
    assert env.nodes.get_by_id("n1").used_resources["CPU_MILICORES"] == env.submissions.get_by_id("sub-i1").resources["CPU_MILICORES"]
    assert env.nodes.get_by_id("n1").used_resources["RAM_BYTES"] == env.submissions.get_by_id("sub-i1").resources["RAM_BYTES"]
def test_pending_to_starting_with_crash(env):
    env.add_instance("i1")
    env.add_node("n1",)
    env.tick()  # schedule: pending -> starting, resources reserved
    
    # Now crash the node before the container starts running
    assert env.instances.get_by_id("i1").state == "starting"
    assert env.nodes.get_by_id("n1").used_resources["CPU_MILICORES"] > 0
    env.sim.crash_node("n1")
    env.tick()  # reconcile sees the node is dead and requeues the instance
    assert env.instances.get_by_id("i1").state == "pending"
    assert env.instances.get_by_id("i1").node_id is None
def test_pending_to_starting_with_crash_and_recovery(env):
    env.add_instance("i1")
    env.add_node("n1",)
    env.tick()  # schedule: pending -> starting, resources reserved
    
    # Now crash the node before the container starts running
    assert env.instances.get_by_id("i1").state == "starting"
    assert env.nodes.get_by_id("n1").used_resources["CPU_MILICORES"] > 0
    env.sim.crash_node("n1")
    env.tick()  # reconcile sees the node is dead and requeues the instance
    assert env.instances.get_by_id("i1").state == "pending"
    assert env.instances.get_by_id("i1").node_id is None

    # Revive the node and tick again to see if it can be scheduled again
    env.sim.revive_node("n1")
    #The system should put the node on quarentine

    env.tick()  # schedule: pending -> starting, resources reserved again
    assert env.nodes.get_by_id("n1").state == 'quarantine'
    assert env.instances.get_by_id("i1").state == "pending"
    assert env.nodes.get_by_id("n1").used_resources["CPU_MILICORES"] > 0
    

def test_example_pending_to_finished(env):
    env.add_node("n1")
    env.add_instance("i1")

    env.tick()  # schedule: pending -> starting, resources reserved
    assert env.instances.get_by_id("i1").state == "starting"

    env.tick()  # START sent, delivered, container runs
    env.tick()  # reconcile sees it running
    assert env.instances.get_by_id("i1").state == "running"

    env.sim.finish_instance("i1", outcome="ok")  # the world acts on its own
    env.tick()  # reconcile sees it finished
    assert env.instances.get_by_id("i1").state == "finished"
    assert env.nodes.get_by_id("n1").used_resources["CPU_MILICORES"] == 0

    print(env.timeline())  # visible with `pytest -s` or when the test fails