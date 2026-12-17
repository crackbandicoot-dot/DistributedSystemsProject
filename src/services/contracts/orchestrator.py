from typing import Protocol


class OrchestratorProtocol(Protocol):
    def loop(self) -> None:
        """Run ticks forever, sleeping between each one."""
        ...

    def tick(self) -> None:
        """Run one cycle: reconcile, resend signals, schedule."""
        ...

    def schedule(self) -> None:
        """Assign pending instances to the best-scoring alive node."""
        ...

    def resend_signals(self) -> None:
        """Re-send start/kill signals for instances and nodes that need them."""
        ...

    def reconcile(self) -> None:
        """Align stored node and instance state with the reported real state."""
        ...