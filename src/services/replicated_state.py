"""Control-plane state rebuilt from the Raft log. The log is the database."""
import asyncio
from dataclasses import asdict

from consensus.contracts import RaftRole
from consensus.election import NoQuorumError
from core.models.instances import Instance
from core.models.nodes import Node
from core.models.submissions import Submission

COMMAND = "state.write"
MODELS = {"nodes": Node, "submissions": Submission, "instances": Instance}


class ReplicatedState:
    def __init__(self, raft, store) -> None:
        self.raft = raft
        self.store = store
        self.tables: dict[str, dict] = {name: {} for name in MODELS}
        self._applied = 0
        self._lock = asyncio.Lock()

    async def refresh(self) -> None:
        """Fold newly committed commands into memory (from zero after a restart)."""
        async with self._lock:
            for entry in await self.store.get_applied_commands(self._applied + 1):
                if entry.command_type == COMMAND:
                    for table, rows in entry.payload.items():
                        for row in rows:
                            self.tables[table][row["id"]] = MODELS[table](**row)
                self._applied = entry.index

    async def ready(self, idle: bool = False) -> bool:
        """Leader that has committed in its own term, so it holds all past data.
        idle=True also requires that no proposal is still waiting for quorum."""
        status = self.raft.diagnostic_status()
        if status.role is not RaftRole.LEADER or not status.commit_index:
            return False
        entry = await self.store.get_entry(status.commit_index)
        if entry is None or entry.term != status.current_term:
            return False
        return not idle or status.last_applied == status.last_log_index

    async def unit_of_work(self) -> "ReplicatedUnitOfWork":
        await self.refresh()
        return ReplicatedUnitOfWork(self)

    async def write(self, payload: dict) -> None:
        try:
            await self.raft.propose(COMMAND, payload)
        except NoQuorumError as exc:
            # A heartbeat may still commit it shortly
            for _ in range(40):
                await asyncio.sleep(0.05)
                await self.refresh()
                if self._applied >= exc.entry.index:
                    if await self.store.get_entry(exc.entry.index) == exc.entry:
                        break
                    raise
            else:
                raise
        await self.refresh()


class _Repo:
    def __init__(self, committed: dict) -> None:
        self.committed = committed
        self.staged: dict = {}

    def get_by_id(self, id: str):
        row = self.staged.get(id) or self.committed.get(id)
        return row.clone() if row else None

    def get_all(self) -> list:
        return [r.clone() for r in {**self.committed, **self.staged}.values()]

    def create(self, row) -> None:
        if self.get_by_id(row.id) is None:
            self.staged[row.id] = row.clone()

    def update(self, row) -> None:
        if self.get_by_id(row.id) is not None:
            self.staged[row.id] = row.clone()

    def get_in_state(self, state: str) -> list:
        return [r for r in self.get_all() if r.state == state]

    def changes(self) -> list[dict]:
        return [asdict(r) for r in self.staged.values() if r != self.committed.get(r.id)]


class _InstanceRepo(_Repo):
    def get_by_node_id(self, node_id: str) -> list:
        return [i for i in self.get_all() if i.node_id == node_id]

    def get_by_submission_id(self, submission_id: str) -> list:
        return [i for i in self.get_all() if i.submission_id == submission_id]

    def requeue_with_node_id(self, node_id: str) -> None:
        for instance in self.get_by_node_id(node_id):
            if instance.state in ("starting", "running"):
                instance.state, instance.node_id = "pending", None
            elif instance.state == "canceling":
                instance.state = "canceled"
            self.update(instance)


class ReplicatedUnitOfWork:
    def __init__(self, state: ReplicatedState) -> None:
        self._state = state
        self.nodes = _Repo(state.tables["nodes"])
        self.submissions = _Repo(state.tables["submissions"])
        self.instances = _InstanceRepo(state.tables["instances"])

    def _repos(self) -> dict:
        return {"nodes": self.nodes, "submissions": self.submissions, "instances": self.instances}

    def save(self) -> bool:
        """Changes stay staged: only commit() makes them durable."""
        return True

    async def commit(self) -> None:
        payload = {name: rows for name, repo in self._repos().items() if (rows := repo.changes())}
        if payload:
            await self._state.write(payload)
        for repo in self._repos().values():
            repo.staged.clear()