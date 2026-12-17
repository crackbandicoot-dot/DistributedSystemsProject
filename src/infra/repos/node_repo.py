import logging
from typing import Optional

from sqlalchemy import select
from sqlalchemy.orm import Session

from core.models.nodes import Node, NodeState
from infra.persistence_models import NodeRow
from infra.repos.mappers import apply_node, node_to_row, row_to_node

log = logging.getLogger(__name__)


class SqlAlchemyNodeRepo:
    def __init__(self, session: Session):
        self._session = session

    def update(self, node: Node) -> None:
        row = self._session.get(NodeRow, node.id)
        if row is None:
            log.error("update: node %s does not exist, ignoring", node.id)
            return
        apply_node(row, node)

    def create(self, node: Node) -> None:
        if self._session.get(NodeRow, node.id) is not None:
            log.error("create: node %s already exists, ignoring", node.id)
            return
        self._session.add(node_to_row(node))

    def get_in_state(self, state: NodeState) -> list[Node]:
        rows = self._session.scalars(select(NodeRow).where(NodeRow.state == state))
        return [row_to_node(r) for r in rows]

    def get_all(self) -> list[Node]:
        return [row_to_node(r) for r in self._session.scalars(select(NodeRow))]

    def get_by_id(self, id: str) -> Optional[Node]:
        row = self._session.get(NodeRow, id)
        return row_to_node(row) if row else None