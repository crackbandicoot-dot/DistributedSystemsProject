from __future__ import annotations

import asyncio
import pytest

from consensus import AppendEntriesRequest, LogEntry, RaftConfig, RaftElection, RaftRole, VoteRequest
from consensus.storage import SQLiteRaftStore


class Network:
    def __init__(self):
        self.members = {}

    def transport(self, source):
        return Transport(self, source)


class Transport:
    def __init__(self, network, source):
        self.network, self.source = network, source

    async def request_vote(self, peer_id, request):
        return await self.network.members[peer_id].receive_request_vote(request)

    async def append_entries(self, peer_id, request):
        return await self.network.members[peer_id].receive_append_entries(request)


@pytest.mark.asyncio
async def test_three_node_cluster_replicates_commits_and_recovers(tmp_path):
    network = Network()
    members = {}
    stores = {}
    for member_id in ("a", "b", "c"):
        peers = tuple(p for p in ("a", "b", "c") if p != member_id)
        store = SQLiteRaftStore(tmp_path / f"{member_id}.db")
        member = RaftElection(RaftConfig(member_id, peers, rpc_timeout=0.5), store, network.transport(member_id))
        members[member_id], stores[member_id] = member, store
        network.members[member_id] = member
    await asyncio_gather_start(members)
    try:
        assert await members["a"].campaign()
        # Index 1 is the leader's internal current-term no-op. The first
        # application command therefore follows it at index 2.
        entry = await members["a"].propose("job.create", {"job_id": "job-1"})
        assert entry.index == 2
        assert (await stores["a"].load()).commit_index == 2
        assert (await stores["a"].load()).last_applied == 2

        # The next heartbeat carries the newly advanced leader_commit to followers.
        for _ in range(50):
            states = {member_id: await stores[member_id].load() for member_id in ("b", "c")}
            if all(state.last_applied == 2 for state in states.values()):
                break
            await asyncio.sleep(0.02)
        for member_id in ("b", "c"):
            state = await stores[member_id].load()
            assert state.last_log_index == 2
            assert state.commit_index == 2
            assert state.last_applied == 2
            applied = await stores[member_id].get_applied_commands(1)
            assert applied[0].command_type == "__raft_noop__"
            assert applied[1].payload == {"job_id": "job-1"}

        # A fresh participant using the same database restores the durable log.
        recovered = RaftElection(
            RaftConfig("b", ("a", "c")), stores["b"], network.transport("b")
        )
        await recovered.start()
        try:
            restored = recovered.status()
            assert restored.current_term == 1
            assert (await stores["b"].load()).last_log_index == 2
        finally:
            await recovered.stop()
    finally:
        await asyncio_gather_stop(members)


async def asyncio_gather_start(members):
    for member in members.values():
        await member.start()


async def asyncio_gather_stop(members):
    for member in members.values():
        await member.stop()

@pytest.mark.asyncio
async def test_follower_truncates_only_uncommitted_conflicting_suffix(tmp_path):
    from consensus import LogEntry

    store = SQLiteRaftStore(tmp_path / "follower.db")
    first = LogEntry(index=1, term=1, command_type="x", payload={"v": 1})
    replacement = LogEntry(index=1, term=2, command_type="x", payload={"v": 2})
    assert (await store.append_entries(0, 0, (first,))).success
    assert (await store.append_entries(0, 0, (replacement,))).success
    assert (await store.get_entry(1)) == replacement

    await store.save_commit_index(1)
    conflicting_committed = LogEntry(index=1, term=3, command_type="x", payload={"v": 3})
    with pytest.raises(RuntimeError, match="committed log entry"):
        await store.append_entries(0, 0, (conflicting_committed,))

@pytest.mark.asyncio
async def test_proposal_without_quorum_is_not_committed(tmp_path):
    network = Network()
    members = {}
    for member_id in ("a", "b", "c"):
        peers = tuple(p for p in ("a", "b", "c") if p != member_id)
        member = RaftElection(
            RaftConfig(member_id, peers, rpc_timeout=0.03),
            SQLiteRaftStore(tmp_path / f"no-quorum-{member_id}.db"),
            network.transport(member_id),
        )
        members[member_id] = member
        network.members[member_id] = member
    await asyncio_gather_start(members)
    try:
        assert await members["a"].campaign()
        # Remove both peer links from the leader after it has been elected.
        class IsolatedTransport:
            async def request_vote(self, peer_id, request):
                raise OSError("partition")
            async def append_entries(self, peer_id, request):
                raise OSError("partition")
        members["a"]._transport = IsolatedTransport()
        from consensus import NoQuorumError
        with pytest.raises(NoQuorumError):
            await members["a"].propose("job.create", {"job_id": "uncommitted"})
        # The leadership no-op was committed before the partition. The
        # subsequent application proposal must remain uncommitted.
        state = await members["a"]._store.load()
        assert state.commit_index == 1
        assert state.last_applied == 1
    finally:
        await asyncio_gather_stop(members)

@pytest.mark.asyncio
async def test_restart_replays_committed_entries_not_yet_applied(tmp_path):
    import sqlite3
    from consensus import LogEntry

    path = tmp_path / "replay.db"
    store = SQLiteRaftStore(path)
    entry = LogEntry(index=1, term=1, command_type="job.create", payload={"id": "j-1"})
    assert (await store.append_entries(0, 0, (entry,))).success
    await store.save_commit_index(1)

    # Simulate a crash after commit_index is durable but before application.
    db = sqlite3.connect(path)
    db.execute("UPDATE raft_hard_state SET last_applied=0 WHERE singleton=1")
    db.commit()
    db.close()

    network = Network()
    member = RaftElection(RaftConfig("a", ()), store, network.transport("a"))
    network.members["a"] = member
    await member.start()
    try:
        state = await store.load()
        assert state.commit_index == 1
        assert state.last_applied == 1
        applied = await store.get_applied_commands()
        assert applied == (entry,)
    finally:
        await member.stop()

@pytest.mark.asyncio
async def test_follower_does_not_commit_entries_beyond_matched_prefix(tmp_path):
    from consensus import (
        AppendEntriesRequest,
        LogEntry,
        RaftConfig,
        RaftElection,
    )
    from consensus.storage import SQLiteRaftStore

    network = Network()
    store = SQLiteRaftStore(tmp_path / "divergent.db")

    first = LogEntry(
        index=1,
        term=1,
        command_type="test",
        payload={"value": "matched"},
    )

    divergent = LogEntry(
        index=2,
        term=1,
        command_type="test",
        payload={"value": "divergent"},
    )

    assert (
        await store.append_entries(0, 0, (first, divergent))
    ).success

    follower = RaftElection(
        config=RaftConfig("follower", ("leader",)),
        store=store,
        transport=network.transport("follower"),
    )

    network.members["follower"] = follower

    response = await follower.receive_append_entries(
        AppendEntriesRequest(
            term=1,
            leader_id="leader",
            prev_log_index=1,
            prev_log_term=1,
            entries=(),
            leader_commit=2,
        )
    )

    assert response.success

    state = await store.load()

    # El AppendEntries solo confirmó la coincidencia hasta el índice 1.
    assert state.last_log_index == 2
    assert state.commit_index == 1
    assert state.last_applied == 1

    applied = await store.get_applied_commands()

    assert len(applied) == 1
    assert applied[0].index == 1

@pytest.mark.asyncio
async def test_split_vote_regression(tmp_path):
    from consensus import LogEntry, VoteRequest

    network = Network()
    stores = {}
    members = {}

    entries_a = tuple(
        LogEntry(index=i, term=251, command_type="test", payload={"index": i})
        for i in range(1, 52)
    )
    entries_b = tuple(
        LogEntry(index=i, term=251, command_type="test", payload={"index": i})
        for i in range(1, 53)
    )

    for member_id, peer_id in (("a", "b"), ("b", "a")):
        store = SQLiteRaftStore(tmp_path / f"{member_id}.db")
        entries = entries_a if member_id == "a" else entries_b
        assert (await store.append_entries(0, 0, entries)).success
        term, vote = (272, "a") if member_id == "a" else (273, "b")
        await store.save_hard_state(term, vote)

        member = RaftElection(
            RaftConfig(member_id, (peer_id,), rpc_timeout=0.5),
            store,
            network.transport(member_id),
        )
        members[member_id] = member
        stores[member_id] = store
        network.members[member_id] = member

    await asyncio_gather_start(members)
    try:
        response = await members["a"].receive_request_vote(
            VoteRequest(
                term=274,
                candidate_id="b",
                last_log_index=52,
                last_log_term=251,
            )
        )
        assert response.vote_granted

        state = await stores["a"].load()
        assert state.current_term == 274
        assert state.voted_for == "b"

        assert await members["b"].campaign()
        assert members["b"].status().role is RaftRole.LEADER
    finally:
        await asyncio_gather_stop(members)