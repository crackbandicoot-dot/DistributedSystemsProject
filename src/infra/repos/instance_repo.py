import logging
from typing import Optional

from sqlalchemy import select, update
from sqlalchemy.orm import Session

from core.models.instances import Instance, InstanceState
from infra.persistence_models import InstanceRow
from infra.repos.mappers import apply_instance, instance_to_row, row_to_instance

log = logging.getLogger(__name__)


class SqlAlchemyInstanceRepo:
    def __init__(self, session: Session):
        self._session = session

    def get_in_state(self, state: InstanceState) -> list[Instance]:
        rows = self._session.scalars(select(InstanceRow).where(InstanceRow.state == state))
        return [row_to_instance(r) for r in rows]

    def get_all(self) -> list[Instance]:
        return [row_to_instance(r) for r in self._session.scalars(select(InstanceRow))]

    def get_by_id(self, id: str) -> Optional[Instance]:
        row = self._session.get(InstanceRow, id)
        return row_to_instance(row) if row else None

    def get_by_node_id(self, node_id: str) -> list[Instance]:
        rows = self._session.scalars(select(InstanceRow).where(InstanceRow.node_id == node_id))
        return [row_to_instance(r) for r in rows]

    def get_by_submission_id(self, submission_id: str) -> list[Instance]:
        rows = self._session.scalars(
            select(InstanceRow).where(InstanceRow.submission_id == submission_id)
        )
        return [row_to_instance(r) for r in rows]

    def update(self, instance: Instance) -> None:
        row = self._session.get(InstanceRow, instance.id)
        if row is None:
            log.error("update: instance %s does not exist, ignoring", instance.id)
            return
        apply_instance(row, instance)

    def create(self, instance: Instance) -> None:
        if self._session.get(InstanceRow, instance.id) is not None:
            log.error("create: instance %s already exists, ignoring", instance.id)
            return
        self._session.add(instance_to_row(instance))

    def requeue_with_node_id(self, node_id: str) -> None:
        """Sets state to 'pending' and node_id to NULL for every instance occupying that node.

        Finished and canceled instances are history and must not be resurrected.
        A canceling instance died with the node, so its cancellation is complete.
        """
        self._session.execute(
            update(InstanceRow)
            .where(
                InstanceRow.node_id == node_id,
                InstanceRow.state.in_(("starting", "running")),
            )
            .values(node_id=None, state="pending")
        )
        self._session.execute(
            update(InstanceRow)
            .where(InstanceRow.node_id == node_id, InstanceRow.state == "canceling")
            .values(state="canceled")
        )