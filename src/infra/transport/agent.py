import asyncio
from asyncio import Task
from enum import IntEnum
from typing import Dict, Optional, Tuple,List

from ray import logger
from core.models.instances import Instance
from core.models.submissions import Submission
from infra.transport.docker_actions import (
    get_all_containers_status,
    start_container,
    stop_container,
)
from infra.transport.docker_models import(
    FINISHED
)


class Op(IntEnum):
    START = 0
    STOP = 1


type Entry = Tuple[int, Optional[Op], Optional[Task[bool]]]  # version, op, task


class NodeAgent:
    """
    ## Assumes that:
    1. The leader periodically resends the full desired state (a snapshot), so a lost one is replaced by the next

    ## Guarantees that:
    2. **Repeated or delayed snapshot**: ignored, because its version is not greater than the last accepted one

    3. Only one **process per instance** at a time, to avoid race conditions

    4. The system eventually fulfills the last snapshot: reconcile starts what is missing and stops what is left over

    5. **Bounded memory**: finished entries are deleted on every reconcile, the global version replaces
       what the per-instance version used to guard
    """

    def __init__(self) -> None:
        self.tasks: Dict[str, Entry] = {}
        self.version = -1
        self.desired: Dict[str, Tuple[Instance, Submission]] = {}

    async def report_observed_state(self) -> Dict[str,Instance]:
        
        instances:Dict[str,Instance] = {}
        for container_status in await get_all_containers_status():
            instances[container_status.name] = container_status.to_model()
            
        return instances
        
    async def set_desired_state(self, version: int, desired: List[tuple[Instance, Submission]]):
        
        # Old or repeated snapshot (rules out case 2)
        if version <= self.version:
            return

        self.version = version
        self.desired = {instance.id: (instance, submission) for instance, submission in desired}
        await self.reconcile()

    async def reconcile(self):
        """Compare desired vs. reality and call start/stop for the difference. Can also be called periodically."""
        existing = {c.name: c.state for c in await get_all_containers_status()}

        # Finished entries are no longer needed, the global version guards stale snapshots (rules out case 5)
        for instance_id, (_, _, task) in list(self.tasks.items()):
            if task is None or task.done():
                del self.tasks[instance_id]

        # Wanted but missing (an exited container keeps its name, so it is not restarted)
        for instance_id, (instance, submission) in self.desired.items():
            if instance_id in existing:
                continue
            await self.start(self.version, instance, submission)

        # Alive or starting, but nobody wants it
        alive = {name for name, state in existing.items() if state not in FINISHED}
        starting = {i for i, (_, op, _) in self.tasks.items() if op == Op.START}
        for instance_id in (alive | starting) - self.desired.keys():
            await self.stop(self.version, instance_id)

    async def start(self, version: int, instance: Instance, submission: Submission):
        stored_version, stored_op, stored_task = self.tasks.get(instance.id, (-1, None, None))

        # Old or repeated order
        if stored_version >= version:
            return

        # Still trying to start, do nothing (rules out case 3)
        if stored_op == Op.START and stored_task and not stored_task.done():
            return

        # Was not trying to start, or had never tried
        task = asyncio.create_task(
            start_container(instance.id, submission.image, submission.command)
        )
        self.tasks[instance.id] = version, Op.START, task

    async def stop(self, version: int, instance_id: str):
        stored_version, stored_op, stored_task = self.tasks.get(instance_id, (-1, None, None))

        # Old or repeated order
        if stored_version >= version:
            return

        # Currently trying to start: actually cancel it and record the order (rules out case 3)
        if stored_op == Op.START and stored_task and not stored_task.done():
            stored_task.cancel()
            self.tasks[instance_id] = version, Op.STOP, stored_task
            return

        # Already stopping, do nothing (rules out case 3)
        if stored_op == Op.STOP and stored_task and not stored_task.done():
            return

        # Was not trying to stop, or had never tried
        task = asyncio.create_task(stop_container(instance_id))
        self.tasks[instance_id] = version, Op.STOP, task