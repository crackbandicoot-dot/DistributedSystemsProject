import logging
from collections.abc import Callable
from dataclasses import dataclass
from typing import Any, cast

import ray

from domain import (
    InstanceState,
    JobError,
    JobErrorCode,
    JobInstance,
    transition_instance,
)
from dispatcher.outcomes import _map_outcome_async, _map_outcome_sync
from dispatcher.results import Result

_log = logging.getLogger(__name__)

@dataclass(slots=True)
class Instance[T]:
    """Handle de ciclo de vida de una tarea remota.

    Envuelve el ObjectRef de Ray con el contexto que Ray no lleva:
    job_id, node_id, started_at, check. El ObjectRef sigue siendo el
    mecanismo de Ray; Instance es la capa de dominio encima.
    """
    job_id: str
    node_id: str
    ref: ray.ObjectRef
    started_at: float
    check: Callable[[Any], bool] | None = None
    job_instance: JobInstance | None = None
    default_timeout: float = 10.0
    job_error: JobError | None = None
    _domain_result_recorded: bool = False

    @property
    def execution_id(self) -> str:
        return self.ref.hex()

    def _record_domain_result(self, result: Result[T]) -> None:
        if self.job_instance is None or self._domain_result_recorded:
            return

        instance = self.job_instance
        if result.ok:
            if instance.state == InstanceState.STOPPING:
                instance = transition_instance(instance, InstanceState.STOPPED)
            else:
                if instance.state == InstanceState.SCHEDULING:
                    instance = transition_instance(instance, InstanceState.STARTING)
                if instance.state == InstanceState.STARTING:
                    instance = transition_instance(instance, InstanceState.RUNNING)
                if instance.state == InstanceState.RUNNING:
                    instance = transition_instance(instance, InstanceState.SUCCEEDED)
        elif result.kind == "cancelled":
            self.job_error = JobError(
                code=JobErrorCode.CANCELLED,
                message=(result.error or "execution cancelled")[:2_000],
                attempt=max(instance.attempt_count, 1),
                node_id=instance.node_id,
            )
            if instance.state not in {InstanceState.STOPPING, InstanceState.STOPPED}:
                instance = transition_instance(
                    instance, InstanceState.STOPPING, last_error=self.job_error
                )
            if instance.state == InstanceState.STOPPING:
                instance = transition_instance(
                    instance, InstanceState.STOPPED, last_error=self.job_error
                )
        else:
            error_codes = {
                "timeout": JobErrorCode.TIMEOUT,
                "node_error": JobErrorCode.WORKER_LOST,
                "app_error": JobErrorCode.EXECUTION_FAILED,
            }
            self.job_error = JobError(
                code=error_codes.get(result.kind, JobErrorCode.INTERNAL_ERROR),
                message=(result.error or "execution failed")[:2_000],
                attempt=max(instance.attempt_count, 1),
                node_id=instance.node_id,
                details={"kind": result.kind or "internal_error"},
            )
            if instance.state not in {
                InstanceState.SUCCEEDED,
                InstanceState.FAILED,
                InstanceState.STOPPED,
            }:
                instance = transition_instance(
                    instance, InstanceState.FAILED, last_error=self.job_error
                )

        self.job_instance = instance
        self.job_error = instance.last_error
        self._domain_result_recorded = True

    def wait(self, timeout: float | None = None) -> Result[T]:
        result = cast(
            Result[T],
            _map_outcome_sync(
                self.node_id,
                self.ref,
                self.check,
                self.default_timeout if timeout is None else timeout,
            ),
        )
        self._record_domain_result(result)
        return result
 
    async def await_(self, timeout: float | None = None) -> Result[T]:
        result = cast(
            Result[T],
            await _map_outcome_async(
                self.node_id,
                self.ref,
                self.check,
                self.default_timeout if timeout is None else timeout,
            ),
        )
        self._record_domain_result(result)
        return result

    def cancel(self) -> None:
        if self.job_instance is not None and self.job_instance.state not in {
            InstanceState.SUCCEEDED,
            InstanceState.FAILED,
            InstanceState.STOPPING,
            InstanceState.STOPPED,
        }:
            self.job_instance = transition_instance(
                self.job_instance, InstanceState.STOPPING
            )
        try:
            ray.cancel(self.ref, force=True)
        except Exception:  # noqa: BLE001 - cancellation must not mask caller flow
            _log.warning("cancel failed for job %s on %s", self.job_id, self.node_id, exc_info=True)

    def done(self) -> bool:
        ready, _ = ray.wait([self.ref], timeout=0)
        return bool(ready)
