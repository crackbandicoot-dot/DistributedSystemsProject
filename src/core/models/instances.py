from dataclasses import dataclass, field
from typing import Literal
from uuid import uuid4

InstanceState = Literal['pending','starting','running','canceling','canceled','finished']

@dataclass(kw_only=True)
class Instance:
    submission_id: str
    id: str = field(default_factory=lambda: str(uuid4()))
    state: InstanceState = 'pending'
    node_id: str | None = None
    status_code: int|None = None
    stdout: str|None = None
    stderr: str|None = None

    @property
    def is_terminal(self) -> bool:
        return self.state in ('canceled', 'finished')

    def clone(self) -> "Instance":
        return Instance(
            submission_id=self.submission_id,
            id=self.id,
            state=self.state,
            node_id=self.node_id,
            status_code=self.status_code,
            stdout=self.stdout,
            stderr=self.stderr,
        )