import asyncio
import logging

from core.models.instances import Instance
from core.models.nodes import Node
from core.models.submissions import Submission
from infra.transport.node_registry import registry
from services.events import EventManager
from services.orchestrator import Orchestrator

logger = logging.getLogger(__name__)


def score(instance: Instance, submission: Submission, node: Node) -> float:
    """0 means the node can't take the instance. Higher is better."""
    if not node.has_capacity_for(submission):
        return 0.0
    if submission.pinned_node and submission.pinned_node != node.id:
        return 0.0
    return 1.0


class CommitFirstTransport:
    """Workers must never act on a decision that a new leader would not know."""

    def __init__(self, inner, unit_of_work) -> None:
        self.inner = inner
        self.unit_of_work = unit_of_work

    async def set_desired_state(self, node_id, version, desired):
        await self.unit_of_work.commit()
        await self.inner.set_desired_state(node_id, version, desired)

    async def report_observed_state(self, node_id):
        return await self.inner.report_observed_state(node_id)

    def nodes_report(self):
        return self.inner.nodes_report()


class OrchestratorLoop:
    def __init__(self, state, transport, interval_seconds: float = 10.0):
        self.state = state
        self.transport = transport
        self.interval = interval_seconds

    async def loop(self) -> None:
        tick_num = 0
        leading_term = None
        while True:
            await asyncio.sleep(self.interval)
            try:
                if not await self.state.ready(idle=True):
                    continue
                term = self.state.raft.status().current_term
                uow = await self.state.unit_of_work()

                if term != leading_term:
                    # New leader: give known nodes a chance to report before declaring them dead
                    for node in uow.nodes.get_all():
                        if node.state != "dead":
                            registry.expect(node.id, node.total_resources)
                    leading_term = term

                # A higher term always wins on the workers, whatever the machine's clock says
                self.transport.version_base = term << 32

                orchestrator = Orchestrator(CommitFirstTransport(self.transport, uow), score)
                events = EventManager(uow, uow.instances, uow.nodes, uow.submissions)
                await orchestrator.tick(
                    tick_num, uow.instances, uow.nodes, uow.submissions, uow, events
                )
                await uow.commit()
            except asyncio.CancelledError:
                raise
            except Exception:
                logger.exception("tick %s failed, continuing", tick_num)
            tick_num += 1