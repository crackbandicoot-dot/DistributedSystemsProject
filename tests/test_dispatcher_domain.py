from __future__ import annotations

from types import SimpleNamespace
from uuid import uuid4

import pytest

import dispatcher.instance as instance_module
from dispatcher.dispatcher import Dispatcher
from domain import (
    CommandPayload,
    InstanceState,
    JobErrorCode,
    JobInstance,
    JobSpec,
    PlacementConstraints,
    PythonCallablePayload,
    ResourceRequirements,
)
from dispatcher.results import Result
from dispatcher.tasks import _run_command, _run_entrypoint


class FakeObjectRef:
    def hex(self) -> str:
        return "ray-object-id"


def make_dispatcher(*, command_allowlist: set[str] | None = None):
    dispatcher = object.__new__(Dispatcher)
    dispatcher._command_allowlist = frozenset(command_allowlist or ())
    dispatcher.map = lambda: [
        SimpleNamespace(
            node_id="node-a",
            state="ALIVE",
            labels={"pool": "cpu"},
        )
    ]
    submitted: dict[str, object] = {}

    def remote_call(remote_fn, node_id, *args, **task_options):
        submitted.update(
            remote_fn=remote_fn,
            node_id=node_id,
            args=args,
            task_options=task_options,
        )
        return FakeObjectRef()

    dispatcher._remote_call = remote_call
    return dispatcher, submitted


def test_submit_uses_domain_payload_resources_and_assignment(monkeypatch):
    dispatcher, submitted = make_dispatcher()
    spec = JobSpec(
        name="worker",
        payload=PythonCallablePayload(
            kind="python_callable",
            entrypoint="worker.tasks:process",
            args=["input"],
        ),
        resources=ResourceRequirements(
            cpu=2.0,
            gpu=1.0,
            memory_bytes=1024,
            custom={"fast_disk": 1.0},
        ),
        constraints=PlacementConstraints(required_labels={"pool": "cpu"}),
        timeout_seconds=17,
    )
    domain_instance = JobInstance(job_id=uuid4(), replica_index=0, node_id="node-a")

    handle = dispatcher.submit(spec, domain_instance)

    assert submitted["remote_fn"] is _run_entrypoint
    assert submitted["node_id"] == "node-a"
    assert submitted["args"] == ("worker.tasks:process", ["input"], {})
    assert submitted["task_options"] == {
        "num_cpus": 2.0,
        "num_gpus": 1.0,
        "memory": 1024,
        "resources": {"fast_disk": 1.0},
    }
    assert handle.default_timeout == 17
    assert handle.execution_id == "ray-object-id"
    assert handle.job_instance is not None
    assert handle.job_instance.state is InstanceState.SCHEDULING
    assert handle.job_instance.attempt_count == 1
    assert handle.job_instance.execution_id == "ray-object-id"

    monkeypatch.setattr(
        instance_module,
        "_map_outcome_sync",
        lambda *args: Result(True, "node-a", value="done"),
    )
    result = handle.wait()
    assert result.ok
    assert handle.job_instance.state is InstanceState.SUCCEEDED


def test_submit_translates_execution_failure_to_domain_error(monkeypatch):
    dispatcher, _ = make_dispatcher()
    spec = JobSpec(
        name="worker",
        payload=PythonCallablePayload(
            kind="python_callable", entrypoint="worker.tasks:process"
        ),
    )
    handle = dispatcher.submit(
        spec,
        JobInstance(job_id=uuid4(), replica_index=0, node_id="node-a"),
    )
    monkeypatch.setattr(
        instance_module,
        "_map_outcome_sync",
        lambda *args: Result(False, "node-a", error="remote timeout", kind="timeout"),
    )

    result = handle.wait()

    assert not result.ok
    assert handle.job_instance.state is InstanceState.FAILED
    assert handle.job_error is not None
    assert handle.job_error.code is JobErrorCode.TIMEOUT
    assert handle.job_error.attempt == 1


def test_cancel_is_reflected_as_stopped_with_domain_error(monkeypatch):
    dispatcher, _ = make_dispatcher()
    spec = JobSpec(
        name="worker",
        payload=PythonCallablePayload(
            kind="python_callable", entrypoint="worker.tasks:process"
        ),
    )
    handle = dispatcher.submit(
        spec,
        JobInstance(job_id=uuid4(), replica_index=0, node_id="node-a"),
    )
    monkeypatch.setattr(instance_module.ray, "cancel", lambda *args, **kwargs: None)
    monkeypatch.setattr(
        instance_module,
        "_map_outcome_sync",
        lambda *args: Result(False, "node-a", error="cancelled", kind="cancelled"),
    )

    handle.cancel()
    result = handle.wait()

    assert not result.ok
    assert handle.job_instance.state is InstanceState.STOPPED
    assert handle.job_error is not None
    assert handle.job_error.code is JobErrorCode.CANCELLED


def test_submit_rejects_unassigned_or_ineligible_instances():
    dispatcher, submitted = make_dispatcher()
    spec = JobSpec(
        name="worker",
        payload=PythonCallablePayload(
            kind="python_callable", entrypoint="worker.tasks:process"
        ),
        constraints=PlacementConstraints(required_labels={"pool": "gpu"}),
    )
    instance = JobInstance(job_id=uuid4(), replica_index=0, node_id="node-a")

    with pytest.raises(ValueError, match="required_labels"):
        dispatcher.submit(spec, instance)
    with pytest.raises(ValueError, match="node_id"):
        dispatcher.submit(
            JobSpec(
                name="worker",
                payload=PythonCallablePayload(
                    kind="python_callable", entrypoint="worker.tasks:process"
                ),
            ),
            JobInstance(job_id=uuid4(), replica_index=0),
        )
    assert not submitted


def test_command_payload_requires_allowlist_and_submits_argument_vector():
    spec = JobSpec(
        name="command",
        payload=CommandPayload(kind="command", argv=["echo", "hello"]),
    )
    domain_instance = JobInstance(job_id=uuid4(), replica_index=0, node_id="node-a")
    dispatcher, submitted = make_dispatcher()

    with pytest.raises(ValueError, match="not allowlisted"):
        dispatcher.submit(spec, domain_instance)
    assert not submitted

    dispatcher, submitted = make_dispatcher(command_allowlist={"echo"})
    handle = dispatcher.submit(spec, domain_instance)
    assert submitted["remote_fn"] is _run_command
    assert submitted["args"] == (["echo", "hello"], {}, None, spec.timeout_seconds)
    assert handle.check is not None