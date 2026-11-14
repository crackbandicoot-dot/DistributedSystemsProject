from typing import TypeVar
from typing import cast
from dataclasses import dataclass
from typing import Literal

ErrorKind = Literal["app_error", "timeout", "node_error", "cancelled"]

T = TypeVar("T")

class DispatchError(Exception):
    """Raised by Result.unwrap() when the call did not succeed."""

    def __init__(self, message: str, *, node_id: str, kind: ErrorKind | None = None) -> None:
        super().__init__(message)
        self.node_id = node_id
        self.kind = kind

@dataclass(frozen=True, slots=True)
class ShellResult:
    code: int
    stdout: str
    stderr: str

@dataclass(frozen=True, slots=True)
class Result[T]:                       # the answer to "did it work?"
    ok: bool
    node_id: str
    value: T | None = None             # what the function/command returned
    error: str | None = None
    kind: ErrorKind | None = None      # "app_error" | "timeout" | "node_error"

    def unwrap(self) -> T:
        """Return the value, or raise if the call failed."""
        if not self.ok:
            raise DispatchError(self.error or "unknown error",
                                node_id=self.node_id, kind=self.kind)
        return cast(T, self.value)


def _shell_ok(value: ShellResult) -> bool:
    return value.code == 0