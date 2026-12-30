
from __future__ import annotations

import asyncio
import os
import socket
import time
from typing import Any

import docker
import httpx
import pytest


NODES = {
    "node-1": "http://raft-1:8000",
    "node-2": "http://raft-2:8000",
    "node-3": "http://raft-3:8000",
}

SERVICE_BY_MEMBER = {
    "node-1": "raft-1",
    "node-2": "raft-2",
    "node-3": "raft-3",
}


async def get_status(
    client: httpx.AsyncClient,
    node_url: str,
) -> dict[str, Any]:
    response = await client.get(f"{node_url}/raft/status")
    response.raise_for_status()
    return response.json()


async def get_log(
    client: httpx.AsyncClient,
    node_url: str,
) -> dict[str, Any]:
    response = await client.get(f"{node_url}/raft/test/log")
    response.raise_for_status()
    return response.json()


def entry_signature(
    item: dict[str, Any],
) -> tuple[int, int, str, Any]:
    return (
        item["index"],
        item["term"],
        item["command_type"],
        item["payload"],
    )


async def wait_for_stable_leader(
    client: httpx.AsyncClient,
    members: tuple[str, ...] = tuple(NODES),
    *,
    timeout: float = 45,
    term_greater_than: int | None = None,
) -> tuple[dict[str, Any], dict[str, dict[str, Any]]]:
    """Wait until every reachable member agrees on one leader and one term."""
    deadline = time.monotonic() + timeout
    last_observation: dict[str, Any] = {}

    while time.monotonic() < deadline:
        try:
            statuses = {
                member: await get_status(client, NODES[member])
                for member in members
            }

            leaders = [
                state
                for state in statuses.values()
                if state["role"] == "leader"
            ]

            last_observation = statuses

            if len(leaders) == 1:
                leader = leaders[0]

                term_ok = (
                    term_greater_than is None
                    or leader["current_term"] > term_greater_than
                )

                members_agree = (
                    all(
                        state["current_term"] == leader["current_term"]
                        for state in statuses.values()
                    )
                    and all(
                        state["role"] == "leader"
                        or state["leader_id"] == leader["member_id"]
                        for state in statuses.values()
                    )
                )

                if term_ok and members_agree:
                    return leader, statuses

        except (httpx.HTTPError, KeyError):
            pass

        await asyncio.sleep(0.2)

    raise AssertionError(
        f"No stable leader among {members} within {timeout}s; "
        f"last observed states={last_observation}"
    )


async def wait_for_commit_and_apply(
    client: httpx.AsyncClient,
    members: tuple[str, ...],
    index: int,
    *,
    timeout: float = 25,
) -> dict[str, dict[str, Any]]:
    deadline = time.monotonic() + timeout
    last_observation: dict[str, Any] = {}

    while time.monotonic() < deadline:
        try:
            statuses = {
                member: await get_status(client, NODES[member])
                for member in members
            }

            last_observation = statuses

            if all(
                state["last_log_index"] >= index
                and state["commit_index"] >= index
                and state["last_applied"] >= index
                for state in statuses.values()
            ):
                return statuses

        except httpx.HTTPError:
            pass

        await asyncio.sleep(0.2)

    raise AssertionError(
        f"Entry {index} was not committed and applied on {members}; "
        f"last observed states={last_observation}"
    )


async def wait_for_cluster_convergence(
    client: httpx.AsyncClient,
    members: tuple[str, ...],
    required_index: int,
    *,
    timeout: float = 35,
) -> tuple[
    dict[str, dict[str, Any]],
    dict[str, dict[str, Any]],
]:
    """Wait for identical committed log and applied-journal prefixes.

    Uncommitted suffixes are deliberately excluded. Raft does not require
    a follower to discard an extra suffix merely because it received a
    heartbeat whose entries array was empty.
    """
    deadline = time.monotonic() + timeout

    last_statuses: dict[str, dict[str, Any]] = {}
    last_logs: dict[str, dict[str, Any]] = {}
    last_comparison: dict[str, Any] = {}

    while time.monotonic() < deadline:
        try:
            statuses = {
                member: await get_status(client, NODES[member])
                for member in members
            }

            logs = {
                member: await get_log(client, NODES[member])
                for member in members
            }

            last_statuses = statuses
            last_logs = logs

            common_commit = min(
                state["commit_index"]
                for state in statuses.values()
            )
            common_applied = min(
                state["last_applied"]
                for state in statuses.values()
            )

            indexes_ready = all(
                state["last_log_index"] >= required_index
                and state["commit_index"] >= required_index
                and state["last_applied"] >= required_index
                for state in statuses.values()
            )

            if not indexes_ready:
                await asyncio.sleep(0.2)
                continue

            # Compare only entries that every member has committed.
            committed_signatures = {
                member: [
                    entry_signature(item)
                    for item in logs[member]["entries"]
                    if item["index"] <= common_commit
                ]
                for member in members
            }

            # Compare only commands that every member has applied.
            applied_signatures = {
                member: [
                    entry_signature(item)
                    for item in logs[member]["applied"]
                    if item["index"] <= common_applied
                ]
                for member in members
            }

            reference_member = members[0]
            reference_committed = committed_signatures[reference_member]
            reference_applied = applied_signatures[reference_member]

            committed_equal = all(
                signature == reference_committed
                for signature in committed_signatures.values()
            )

            applied_equal = all(
                signature == reference_applied
                for signature in applied_signatures.values()
            )

            last_comparison = {
                "common_commit": common_commit,
                "common_applied": common_applied,
                "committed_equal": committed_equal,
                "applied_equal": applied_equal,
                "committed_signatures": committed_signatures,
                "applied_signatures": applied_signatures,
            }

            if committed_equal and applied_equal:
                return statuses, logs

        except (httpx.HTTPError, KeyError):
            pass

        await asyncio.sleep(0.2)

    raise AssertionError(
        "Cluster did not converge on the committed log prefix and "
        f"applied journal through index {required_index}; "
        f"last statuses={last_statuses}; "
        f"last comparison={last_comparison}; "
        f"last logs={last_logs}"
    )


def docker_containers_for_compose_services(
) -> tuple[docker.DockerClient, dict[str, Any]]:
    """Resolve this Compose project's node containers from runner labels."""
    client = docker.from_env(timeout=10)

    runner_id = os.environ.get("HOSTNAME") or socket.gethostname()
    runner = client.containers.get(runner_id)
    project = runner.labels.get("com.docker.compose.project")

    if not project:
        client.close()
        raise RuntimeError(
            "The test runner has no com.docker.compose.project label; "
            "run this test through docker compose"
        )

    containers: dict[str, Any] = {}

    for member, service in SERVICE_BY_MEMBER.items():
        matches = client.containers.list(
            all=True,
            filters={
                "label": [
                    f"com.docker.compose.project={project}",
                    f"com.docker.compose.service={service}",
                ]
            },
        )

        if len(matches) != 1:
            client.close()
            raise RuntimeError(
                f"Expected exactly one container for Compose service "
                f"{service}; found {len(matches)}"
            )

        containers[member] = matches[0]

    return client, containers


async def stop_container(container: Any) -> None:
    await asyncio.to_thread(container.stop, timeout=5)


async def start_container(container: Any) -> None:
    await asyncio.to_thread(container.reload)

    if container.status != "running":
        await asyncio.to_thread(container.start)


async def wait_for_node_http(
    client: httpx.AsyncClient,
    member: str,
    *,
    available: bool,
    timeout: float = 30,
) -> None:
    deadline = time.monotonic() + timeout
    last_error: Exception | None = None

    while time.monotonic() < deadline:
        try:
            response = await client.get(
                f"{NODES[member]}/healthz"
            )

            is_available = response.status_code == 200

            if is_available == available:
                return

        except httpx.HTTPError as exc:
            last_error = exc

            if not available:
                return

        await asyncio.sleep(0.2)

    raise AssertionError(
        f"Node {member} did not become "
        f"{'available' if available else 'unavailable'}; "
        f"last error={last_error}"
    )


@pytest.mark.asyncio
async def test_real_three_node_http_replication():
    async with httpx.AsyncClient(timeout=3.0) as client:
        leader, _ = await wait_for_stable_leader(client)
        leader_url = NODES[leader["member_id"]]

        response = await client.post(
            f"{leader_url}/raft/test/propose",
            json={
                "command_type": "integration_test",
                "payload": {
                    "operation_id": "docker-test-001",
                    "value": "hello-raft",
                },
            },
        )

        response.raise_for_status()
        entry = response.json()

        assert entry["committed"] is True

        await wait_for_commit_and_apply(
            client,
            tuple(NODES),
            entry["index"],
        )

        _, logs = await wait_for_cluster_convergence(
            client,
            tuple(NODES),
            entry["index"],
        )

        expected_payload = {
            "operation_id": "docker-test-001",
            "value": "hello-raft",
        }

        for member, log in logs.items():
            assert any(
                item["index"] == entry["index"]
                and item["term"] == entry["term"]
                and item["command_type"] == "integration_test"
                and item["payload"] == expected_payload
                for item in log["entries"]
            ), f"{member} does not contain the proposed log entry"

            assert any(
                item["index"] == entry["index"]
                and item["command_type"] == "integration_test"
                and item["payload"] == expected_payload
                for item in log["applied"]
            ), f"{member} has not materialized the command"


@pytest.mark.asyncio
async def test_leader_crash_no_quorum_and_node_recovery():
    docker_client, containers = docker_containers_for_compose_services()
    stopped_members: set[str] = set()

    try:
        async with httpx.AsyncClient(timeout=3.0) as client:
            old_leader, _ = await wait_for_stable_leader(client)

            old_leader_id = old_leader["member_id"]
            old_term = old_leader["current_term"]
            old_leader_container = containers[old_leader_id]

            # Phase 1: crash the current leader at container/process level.
            await stop_container(old_leader_container)
            stopped_members.add(old_leader_id)

            await wait_for_node_http(
                client,
                old_leader_id,
                available=False,
            )

            survivors = tuple(
                member
                for member in NODES
                if member != old_leader_id
            )

            new_leader, _ = await wait_for_stable_leader(
                client,
                survivors,
                timeout=35,
                term_greater_than=old_term,
            )

            new_leader_id = new_leader["member_id"]
            assert new_leader_id != old_leader_id

            # Phase 2: prove the surviving quorum can commit and apply.
            failover_response = await client.post(
                f"{NODES[new_leader_id]}/raft/test/propose",
                json={
                    "command_type": "leader_failover_test",
                    "payload": {
                        "operation_id": "docker-failover-001",
                        "old_leader": old_leader_id,
                        "new_leader": new_leader_id,
                    },
                },
            )

            failover_response.raise_for_status()
            failover_entry = failover_response.json()

            assert failover_entry["committed"] is True

            await wait_for_commit_and_apply(
                client,
                survivors,
                failover_entry["index"],
            )

            # Phase 3: remove the remaining follower. One node is not
            # a quorum in a three-member cluster.
            isolated_follower = next(
                member
                for member in survivors
                if member != new_leader_id
            )

            await stop_container(containers[isolated_follower])
            stopped_members.add(isolated_follower)

            await wait_for_node_http(
                client,
                isolated_follower,
                available=False,
            )

            no_quorum_response = await client.post(
                f"{NODES[new_leader_id]}/raft/test/propose",
                json={
                    "command_type": "no_quorum_test",
                    "payload": {
                        "operation_id": "docker-no-quorum-001",
                        "value": (
                            "must-not-be-reported-committed-with-one-node"
                        ),
                    },
                },
            )

            assert no_quorum_response.status_code == 503, (
                "A single surviving member must not commit a proposal; "
                f"received HTTP {no_quorum_response.status_code}: "
                f"{no_quorum_response.text}"
            )

            error_detail = no_quorum_response.json()["detail"]

            assert error_detail["committed"] is False
            assert error_detail["outcome_indeterminate"] is True

            pending_index = error_detail["index"]

            assert (
                isinstance(pending_index, int)
                and pending_index > failover_entry["index"]
            )

            isolated_state = await get_status(
                client,
                NODES[new_leader_id],
            )

            assert isolated_state["commit_index"] < pending_index
            assert isolated_state["last_applied"] < pending_index

            pending_log = await get_log(
                client,
                NODES[new_leader_id],
            )

            assert any(
                item["index"] == pending_index
                for item in pending_log["entries"]
            )

            assert not any(
                item["index"] == pending_index
                for item in pending_log["applied"]
            )

            # Restore the follower to regain a majority.
            await start_container(containers[isolated_follower])
            stopped_members.remove(isolated_follower)

            await wait_for_node_http(
                client,
                isolated_follower,
                available=True,
            )

            recovered_leader, _ = await wait_for_stable_leader(
                client,
                survivors,
                timeout=35,
            )

            recovered_leader_id = recovered_leader["member_id"]

            # A current-term entry acts as a commit barrier for preceding
            # entries, including the previously uncommitted pending entry.
            recovery_response = await client.post(
                f"{NODES[recovered_leader_id]}/raft/test/propose",
                json={
                    "command_type": "recovery_barrier",
                    "payload": {
                        "operation_id": "docker-recovery-barrier-001",
                        "pending_index": pending_index,
                    },
                },
            )

            if recovery_response.status_code == 200:
                recovery_entry = recovery_response.json()

            else:
                assert recovery_response.status_code == 503, (
                    recovery_response.text
                )

                outcome = recovery_response.json()["detail"]

                assert outcome["committed"] is False
                assert outcome["outcome_indeterminate"] is True

                recovery_entry = {
                    "committed": False,
                    "index": outcome["index"],
                    "term": outcome["term"],
                    "command_type": "recovery_barrier",
                }

            assert recovery_entry["committed"] in (True, False)
            assert recovery_entry["index"] > pending_index

            await wait_for_commit_and_apply(
                client,
                survivors,
                recovery_entry["index"],
                timeout=30,
            )

            # Phase 4: restart the original leader. It must adopt the
            # established term and catch up through the committed log.
            await start_container(old_leader_container)
            stopped_members.remove(old_leader_id)

            await wait_for_node_http(
                client,
                old_leader_id,
                available=True,
            )

            final_leader, _ = await wait_for_stable_leader(
                client,
                tuple(NODES),
                timeout=35,
                term_greater_than=old_term,
            )

            assert final_leader["member_id"] == recovered_leader_id, (
                "The recovered node unexpectedly displaced the "
                "established leader"
            )

            # Verify all nodes have committed/applied the recovery barrier
            # and have identical committed log and applied-journal prefixes.
            final_statuses, final_logs = (
                await wait_for_cluster_convergence(
                    client,
                    tuple(NODES),
                    recovery_entry["index"],
                    timeout=35,
                )
            )

            expected_commands = {
                failover_entry["index"]: (
                    "leader_failover_test",
                    {
                        "operation_id": "docker-failover-001",
                        "old_leader": old_leader_id,
                        "new_leader": new_leader_id,
                    },
                ),
                pending_index: (
                    "no_quorum_test",
                    {
                        "operation_id": "docker-no-quorum-001",
                        "value": (
                            "must-not-be-reported-committed-with-one-node"
                        ),
                    },
                ),
                recovery_entry["index"]: (
                    "recovery_barrier",
                    {
                        "operation_id": "docker-recovery-barrier-001",
                        "pending_index": pending_index,
                    },
                ),
            }

            for member, log in final_logs.items():
                state = final_statuses[member]

                assert state["commit_index"] >= recovery_entry["index"]
                assert state["last_applied"] >= recovery_entry["index"]

                for index, (command_type, payload) in expected_commands.items():
                    assert any(
                        item["index"] == index
                        and item["command_type"] == command_type
                        and item["payload"] == payload
                        for item in log["entries"]
                    ), f"{member} is missing committed log entry {index}"

                    assert any(
                        item["index"] == index
                        and item["command_type"] == command_type
                        and item["payload"] == payload
                        for item in log["applied"]
                    ), f"{member} is missing applied command {index}"

    finally:
        # Never leave the Compose cluster degraded after a failed assertion.
        for member in tuple(stopped_members):
            try:
                await start_container(containers[member])
            except Exception:
                # Preserve the original test failure.
                pass

        docker_client.close()
