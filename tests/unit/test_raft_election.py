from __future__ import annotations

import pytest

from consensus.contracts import (
    AppendResult,
    AppendEntriesRequest,
    LogEntry,
    PersistentRaftState,
    RaftConfig,
    RaftRole,
    VoteRequest,
)

from consensus.election import (
    RaftElection,

)


class FakeClock:
    """Controllable monotonic clock for deterministic timeout tests."""

    def __init__(self) -> None:
        self.value = 10.0

    def __call__(self) -> float:
        return self.value


class MockStore:
    """In-memory hard-state store that records persistence calls."""

    def __init__(self, state: PersistentRaftState | None = None) -> None:
        self.state = state or PersistentRaftState()
        self.saved: list[tuple[int, str | None]] = []
        self.log: dict[int, LogEntry] = {}

    async def load(self) -> PersistentRaftState:
        return self.state

    async def save_hard_state(self, term: int, voted_for: str | None) -> None:
        self.saved.append((term, voted_for))
        self.state = PersistentRaftState(
            term, voted_for, self.state.last_log_index, self.state.last_log_term,
            self.state.commit_index, self.state.last_applied,
        )

    async def get_entries(self, start_index: int, limit: int):
        return tuple(self.log[i] for i in sorted(self.log) if i >= start_index)[:limit]

    async def get_entry(self, index: int):
        return self.log.get(index)

    async def append_entries(self, prev_log_index: int, prev_log_term: int, entries):
        from consensus import AppendResult
        if prev_log_index and (prev_log_index not in self.log or self.log[prev_log_index].term != prev_log_term):
            return AppendResult(False, max(self.log, default=0), max(self.log, default=0) + 1)
        for entry in entries:
            if entry.index in self.log and self.log[entry.index].term != entry.term:
                for idx in list(self.log):
                    if idx >= entry.index: del self.log[idx]
            self.log[entry.index] = entry
        last = max(self.log, default=0)
        last_entry = self.log.get(last)
        self.state = PersistentRaftState(self.state.current_term, self.state.voted_for, last, last_entry.term if last_entry else 0, self.state.commit_index, self.state.last_applied)
        return AppendResult(True, last)

    async def save_commit_index(self, index: int):
        self.state = PersistentRaftState(self.state.current_term, self.state.voted_for, self.state.last_log_index, self.state.last_log_term, index, self.state.last_applied)

    async def apply_committed(self, through_index: int):
        self.state = PersistentRaftState(self.state.current_term, self.state.voted_for, self.state.last_log_index, self.state.last_log_term, self.state.commit_index, through_index)
        return ()


class MockNetwork:
    """In-process peer registry that replaces HTTP endpoints in unit tests."""

    def __init__(self) -> None:
        self.members: dict[str, RaftElection] = {}
        self.blocked: set[tuple[str, str]] = set()

    def transport(self, source: str) -> MockTransport:
        return MockTransport(self, source)


class MockTransport:
    """Route peer RPCs directly to members, or simulate a network failure."""

    def __init__(self, network: MockNetwork, source: str) -> None:
        self.network = network
        self.source = source

    async def request_vote(self, peer_id: str, request: VoteRequest):
        if (self.source, peer_id) in self.network.blocked:
            # A blocked link models a peer that cannot contribute a vote.
            raise OSError("peer unavailable")
        return await self.network.members[peer_id].receive_request_vote(request)

    async def append_entries(self, peer_id: str, request: AppendEntriesRequest):
        if (self.source, peer_id) in self.network.blocked:
            # Heartbeats use the same failure model as vote requests.
            raise OSError("peer unavailable")
        return await self.network.members[peer_id].receive_append_entries(request)


def make_member(
    network: MockNetwork,
    member_id: str,
    peers: tuple[str, ...],
    store: MockStore | None = None,
    clock= lambda: 10.0,
) -> tuple[RaftElection, MockStore]:
    """Register a participant and its mock transport in the test network."""
    member_store = store or MockStore()
    member = RaftElection(
        RaftConfig(member_id, peers, rpc_timeout=0.05),
        member_store,
        network.transport(member_id),
        clock=clock,
        random_uniform=lambda low, high: low,
    )
    network.members[member_id] = member
    return member, member_store


@pytest.mark.asyncio
async def test_pre_vote_is_denied_after_recent_leader_heartbeat():
    network = MockNetwork()
    clock = FakeClock()
    member, store = make_member(
        network,
        "node-1",
        ("node-2", "node-3"),
        clock=clock,
    )

    await member.receive_append_entries(
        AppendEntriesRequest(
            term=1,
            leader_id="node-2",
            prev_log_index=0,
            prev_log_term=0,
            entries=(),
            leader_commit=0,
        )
    )
    saved_state_count = len(store.saved)

    response = await member.receive_request_vote(
        VoteRequest(
            term=2,
            candidate_id="node-3",
            last_log_index=0,
            last_log_term=0,
            pre_vote=True,
        )
    )

    assert response.pre_vote is True
    assert response.vote_granted is False
    assert member.diagnostic_status().current_term == 1
    assert len(store.saved) == saved_state_count


async def start_all(*members: RaftElection) -> None:
    for member in members:
        await member.start()


async def stop_all(*members: RaftElection) -> None:
    for member in members:
        await member.stop()


@pytest.mark.asyncio
async def test_candidate_becomes_leader_with_majority() -> None:
    network = MockNetwork()
    a, _ = make_member(network, "a", ("b", "c"))
    b, _ = make_member(network, "b", ("a", "c"))
    c, _ = make_member(network, "c", ("a", "b"))
    await start_all(a, b, c)
    try:
        assert await a.campaign()
        assert a.status().role is RaftRole.LEADER
        assert a.status().current_term == 1
    finally:
        await stop_all(a, b, c)


@pytest.mark.asyncio
async def test_election_timeout_starts_campaign() -> None:
    network = MockNetwork()
    clock = FakeClock()
    a, _ = make_member(network, "a", ("b", "c"), clock=clock)
    _b, _ = make_member(network, "b", ("a", "c"), clock=clock)
    _c, _ = make_member(network, "c", ("a", "b"), clock=clock)
    await a.start()
    try:
        clock.value += 0.31
        await a.tick()
        assert a.status().role is RaftRole.LEADER
    finally:
        await a.stop()


@pytest.mark.asyncio
async def test_candidate_does_not_lead_without_majority() -> None:
    network = MockNetwork()
    a, _ = make_member(network, "a", ("b", "c"))
    b, _ = make_member(network, "b", ("a", "c"))
    c, _ = make_member(network, "c", ("a", "b"))
    network.blocked.update({("a", "b"), ("a", "c")})
    await start_all(a, b, c)
    try:
        assert not await a.campaign()
        assert a.status().role is RaftRole.FOLLOWER
        assert a.status().leader_id is None
    finally:
        await stop_all(a, b, c)


@pytest.mark.asyncio
async def test_member_persists_vote_and_rejects_second_candidate_same_term() -> None:
    network = MockNetwork()
    member, store = make_member(network, "follower", ("candidate",))
    await member.start()
    try:
        granted = await member.receive_request_vote(
            VoteRequest(
                term=2,
                candidate_id="candidate",
                last_log_index=0,
                last_log_term=0,
            )
        )
        rejected = await member.receive_request_vote(
            VoteRequest(
                term=2,
                candidate_id="other",
                last_log_index=0,
                last_log_term=0,
            )
        )
        assert granted.vote_granted
        assert not rejected.vote_granted
        assert store.saved == [(2, None), (2, "candidate")]
    finally:
        await member.stop()


@pytest.mark.asyncio
async def test_member_rejects_candidate_outside_static_membership() -> None:
    network = MockNetwork()
    member, store = make_member(network, "member", ("known-peer",))
    await member.start()
    try:
        response = await member.receive_request_vote(
            VoteRequest(
                term=9,
                candidate_id="unknown-peer",
                last_log_index=0,
                last_log_term=0,
            )
        )
        assert not response.vote_granted
        assert member.status().current_term == 0
        assert store.saved == []
    finally:
        await member.stop()


@pytest.mark.asyncio
async def test_higher_term_heartbeat_updates_leader_and_steps_down() -> None:
    network = MockNetwork()
    member, store = make_member(network, "member", ("leader",))
    await member.start()
    try:
        response = await member.receive_append_entries(
            AppendEntriesRequest(
                term=4,
                leader_id="leader",
                prev_log_index=0,
                prev_log_term=0,
                entries=(),
                leader_commit=0,
            )
        )
        status = member.status()
        assert response.success
        assert status.role is RaftRole.FOLLOWER
        assert status.current_term == 4
        assert status.leader_id == "leader"
        assert store.state.current_term == 4
    finally:
        await member.stop()


@pytest.mark.asyncio
async def test_lower_term_heartbeat_is_rejected() -> None:
    network = MockNetwork()
    member, _ = make_member(
        network,
        "member",
        ("leader",),
        MockStore(PersistentRaftState(current_term=3)),
    )
    await member.start()
    try:
        response = await member.receive_append_entries(
            AppendEntriesRequest(
                term=2,
                leader_id="old-leader",
                prev_log_index=0,
                prev_log_term=0,
                entries=(),
                leader_commit=0,
            )
        )
        assert not response.success
        assert member.status().current_term == 3
        assert member.status().leader_id is None
    finally:
        await member.stop()


@pytest.mark.asyncio
async def test_append_entries_persists_log_entries() -> None:
    network = MockNetwork()
    member, _ = make_member(network, "member", ("leader",))
    await member.start()
    try:
        response = await member.receive_append_entries(
            AppendEntriesRequest(
                term=1,
                leader_id="leader",
                prev_log_index=0,
                prev_log_term=0,
                entries=(
                    {
                        "index": 1,
                        "term": 1,
                        "command_type": "x",
                        "payload": {},
                    },
                ),
                leader_commit=0,
            )
        )
        assert response.success
        assert member._state.last_log_index == 1
        assert (await member._store.get_entry(1)).command_type == "x"
    finally:
        await member.stop()


@pytest.mark.asyncio
async def test_new_leader_noop_commits_inherited_previous_term_entries() -> None:
    """A current-term no-op commits the inherited log prefix on a quorum."""
    network = MockNetwork()
    inherited = LogEntry(
        index=1,
        term=3,
        command_type="previous_term_command",
        payload={"operation_id": "previous-term-001"},
    )

    stores = {
        member_id: MockStore(
            PersistentRaftState(
                current_term=4,
                voted_for=None,
                last_log_index=1,
                last_log_term=3,
                commit_index=0,
                last_applied=0,
            )
        )
        for member_id in ("a", "b", "c")
    }
    for store in stores.values():
        store.log[1] = inherited

    a, _ = make_member(network, "a", ("b", "c"), stores["a"])
    b, _ = make_member(network, "b", ("a", "c"), stores["b"])
    c, _ = make_member(network, "c", ("a", "b"), stores["c"])
    await start_all(a, b, c)
    try:
        assert await a.campaign()

        # The no-op is at index 2 in term 5. Its quorum commitment also
        # commits and applies the inherited entry at index 1.
        for member_id, store in stores.items():
            assert store.state.current_term == 5
            assert store.state.commit_index == 2
            assert store.state.last_applied == 2
            assert store.log[1] == inherited
            noop = store.log[2]
            assert noop.term == 5
            assert noop.command_type == "__raft_noop__"
            assert noop.payload == {}
    finally:
        await stop_all(a, b, c)
