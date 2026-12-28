import asyncio
import time

import httpx
import pytest


NODES = {
    "node-1": "http://raft-1:8000",
    "node-2": "http://raft-2:8000",
    "node-3": "http://raft-3:8000",
}


async def get_status(client, node_url):
    response = await client.get(f"{node_url}/raft/test/status")
    response.raise_for_status()
    return response.json()


async def wait_for_leader(client, timeout=45):
    deadline = time.monotonic() + timeout

    while time.monotonic() < deadline:
        try:
            statuses = {
                member: await get_status(client, url)
                for member, url in NODES.items()
            }

            leaders = [
                status
                for status in statuses.values()
                if status["role"] == "leader"
            ]

            if len(leaders) == 1:
                leader = leaders[0]

                if all(
                    status["current_term"] == leader["current_term"]
                    and status["leader_id"] == leader["member_id"]
                    for status in statuses.values()
                ):
                    return leader, statuses

        except (httpx.HTTPError, KeyError):
            pass

        await asyncio.sleep(0.25)

    raise AssertionError("No stable leader elected within timeout")


@pytest.mark.asyncio
async def test_real_three_node_http_replication():
    async with httpx.AsyncClient(timeout=3.0) as client:
        leader, _ = await wait_for_leader(client)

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

        assert entry["index"] >= 1

        deadline = time.monotonic() + 20

        while time.monotonic() < deadline:
            statuses = {
                member: await get_status(client, url)
                for member, url in NODES.items()
            }

            if all(
                state["last_log_index"] >= entry["index"]
                and state["commit_index"] >= entry["index"]
                and state["last_applied"] >= entry["index"]
                for state in statuses.values()
            ):
                return

            await asyncio.sleep(0.25)

        raise AssertionError(
            f"Entry {entry['index']} did not commit and apply on all nodes"
        )
