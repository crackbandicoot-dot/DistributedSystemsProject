from typing import Protocol

from core.models.instances import Instance
from core.models.nodes import Node


class TransitionManagerProtocol(Protocol):
    """
    Applies lifecycle transitions to instances and nodes. It does NOT check
    whether a transition was triggered correctly; that is the caller's job.
    """

    def on_starting(self, instance: Instance, node: Node) -> None:
        ...

    def on_running(self, instance: Instance) -> None:
        ...

    def on_canceling(self, instance: Instance) -> None:
        ...

    def on_canceled(self, instance: Instance) -> None:
        ...

    def on_finished(self, instance: Instance) -> None:
        ...

    def on_alive(self, node: Node) -> None:
        ...

    def on_dead(self, node: Node) -> None:
        ...

    def on_quarantine(self, node: Node) -> None:
        ...