import asyncio
import logging
import time
from typing import Callable, Tuple

from core.models.instances import Instance
from core.models.nodes import Node
from core.models.submissions import Submission
from core.ports.repos import InstanceRepo, NodeRepo, SubmissionRepo, UnitOfWork
from core.ports.transport import TransportLayer
from services.orchestrator import Orchestrator
from services.events import EventManager
logger = logging.getLogger(__name__)


def score(instance: Instance, submission: Submission, node: Node) -> float:
    """0 means the node can't take the instance. Higher is better."""
    if not node.has_capacity_for(submission):
        return 0.0
    if submission.pinned_node and submission.pinned_node != node.id:
        return 0.0
    return 1.0


class OrchestratorLoop:
    def __init__(
        self,
        repos_builder: Callable[..., Tuple[InstanceRepo, NodeRepo, SubmissionRepo, UnitOfWork]],
        transport_builder: Callable[..., TransportLayer],
        interval_seconds: float = 10.0, #to help debugging
    ):
        self.orchestrator = Orchestrator(score_function=score, transport_layer=transport_builder())
        self.repos_builder = repos_builder
        self.interval = interval_seconds

    async def loop(self) -> None:
        # The node agents (Ray actors) outlive this process and ignore versions that are not
        # greater than the last one they saw, so the tick number must never go back after a restart.
        tick_num =0
        while True:
            await asyncio.sleep(self.interval)
            instances, nodes, submissions, uow = self.repos_builder()
            try:
                transitions = EventManager(uow, instances, nodes, submissions)
                await self.orchestrator.tick(tick_num, instances, nodes, submissions,uow, transitions)
                uow.save()  # persists changes made outside transitions (e.g. newly seen nodes)
            except asyncio.CancelledError:
                raise
            except Exception:
                logger.exception("tick %s failed, continuing", tick_num)
            finally:
                uow.close()  
            tick_num += 1