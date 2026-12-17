import time

import httpx
from pydantic import TypeAdapter

from core.dtos.transport import DesiredStateMessage
from core.models.instances import Instance
from core.models.nodes import Node
from core.models.submissions import Submission
from core.ports.transport import TransportLayer
from infra.transport.node_registry import NodeRegistry

_OBSERVED = TypeAdapter(dict[str, Instance])


class HttpTransportLayer(TransportLayer):
    def __init__(self, registry: NodeRegistry) -> None:
        self.registry = registry
        self.client = httpx.AsyncClient(timeout=httpx.Timeout(10.0, connect=2.0))
        # Workers outlive the head, so versions must keep growing across restarts
        self.version_base = time.time_ns()

    async def set_desired_state(
        self, node_id: str, version: int, desired: list[tuple[Instance, Submission]]
    ) -> None:
        message = DesiredStateMessage(version=self.version_base + version, desired=desired)
        response = await self.client.put(
            f"{self.registry.url_of(node_id)}/desired-state",
            json=message.model_dump(mode="json"),
        )
        response.raise_for_status()

    async def report_observed_state(self, node_id: str) -> dict[str, Instance]:
        response = await self.client.get(f"{self.registry.url_of(node_id)}/observed-state")
        response.raise_for_status()  # never treat a failure as "no containers"
        return _OBSERVED.validate_json(response.content)

    def nodes_report(self) -> list[Node]:
        return self.registry.report()

    async def close(self) -> None:
        await self.client.aclose()