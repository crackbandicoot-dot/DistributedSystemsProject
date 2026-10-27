from typing import Any, cast
from collections.abc import Callable
from dataclasses import dataclass
import ray
from .results import Result
from .outcomes import _map_outcome_sync, _map_outcome_async

import logging
_log = logging.getLogger(__name__)

@dataclass(frozen=True, slots=True)
class Instance[T]:
    """Handles the cycle of life of a remote task

    Wraps the ObjectRef of Ray with the context that Ray does not have:
    job_id, node_id, started_at, check.
    """
    job_id: str
    node_id: str
    ref: ray.ObjectRef
    started_at: float
    check: Callable[[Any], bool] | None = None

    def wait(self, timeout: float) -> Result[T]:
        return cast(Result[T], _map_outcome_sync(self.node_id, self.ref, self.check, timeout))
 
    async def await_(self, timeout: float) -> Result[T]:
        return cast(Result[T], await _map_outcome_async(self.node_id, self.ref, self.check, timeout))

    def cancel(self) -> None:
        try:
            ray.cancel(self.ref, force=True)
        except Exception:
            _log.warning("cancel failed for job %s on %s", self.job_id, self.node_id, exc_info=True)

    def done(self) -> bool:
        ready, _ = ray.wait([self.ref], timeout=0)
        return bool(ready)