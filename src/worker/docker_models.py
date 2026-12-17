from dataclasses import dataclass
from typing import Literal

from pydantic import BaseModel, ConfigDict, Field, TypeAdapter, field_validator

from core.models.instances import Instance

LABEL = "app=my-distributed-app"

type State = Literal["created", "running", "paused", "restarting", "removing", "exited", "dead"]
FINISHED: frozenset[str] = frozenset({"exited", "dead"})


class InspectedState(BaseModel):
    """The `State` section of `docker inspect` (only the parts we use)."""

    model_config = ConfigDict(frozen=True, extra="ignore")

    status: State = Field(alias="Status")
    exit_code: int = Field(alias="ExitCode")


class InspectedContainer(BaseModel):
    """One entry of the `docker inspect` output (only the parts we use)."""

    model_config = ConfigDict(frozen=True, extra="ignore")

    name: str = Field(alias="Name")
    state: InspectedState = Field(alias="State")

    @field_validator("name")
    @classmethod
    def _strip_leading_slash(cls, value: str) -> str:
        # Docker reports names with a leading slash ("/my-container")
        return value.lstrip("/")


_INSPECT_ADAPTER = TypeAdapter(list[InspectedContainer])


def parse_inspect_output(text: str) -> list[InspectedContainer]:
    """Parse the stdout of `docker inspect <ids...>`. Raises pydantic.ValidationError."""
    return _INSPECT_ADAPTER.validate_json(text)


@dataclass(frozen=True)
class ContainerStatus:
    name: str
    state: State
    exit_code: int | None  # None unless the container finished (exited / dead)
    stdout: str | None  # None unless the container finished (exited / dead)
    stderr: str | None  # None unless the container finished (exited / dead)

    def to_model(self) -> Instance:
        if self.state in FINISHED:
            instance_state = "finished"
        elif self.state == "running":
            instance_state = "running"
        else:
            instance_state = "starting"
        return Instance(
            submission_id="does_not_matter",
            id=self.name,
            state=instance_state,
            node_id=None,
            stdout=self.stdout,
            stderr=self.stderr,
            status_code=self.exit_code,
        )