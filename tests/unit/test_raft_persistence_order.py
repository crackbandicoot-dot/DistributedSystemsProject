from __future__ import annotations

import pytest

from consensus.contracts import (
    AppendResult,
    AppendEntriesRequest,
    PersistentRaftState,
    RaftConfig,
    RaftRole,
    VoteRequest,
)

from consensus.election import (
    RaftElection,


)


class FailingStore:
    """Store that simulates a durable-write failure without changing disk state."""

    def __init__(self, state: PersistentRaftState | None = None) -> None:
        self.state = state or PersistentRaftState()
        self.save_attempts: list[tuple[int, str | None]] = []

    async def load(self) -> PersistentRaftState:
        return self.state

    async def save_hard_state(self, term: int, voted_for: str | None) -> None:
        self.save_attempts.append((term, voted_for))
        raise OSError("simulated SQLite write failure")

    async def get_entries(self, start_index: int, limit: int): return ()
    async def get_entry(self, index: int): return None
    async def append_entries(self, prev_log_index: int, prev_log_term: int, entries): return AppendResult(True, 0)
    async def save_commit_index(self, index: int): pass
    async def apply_committed(self, through_index: int): return ()


class NoopTransport:
    """Transport stub; these tests fail before any outbound RPC is needed."""

    async def request_vote(self, peer_id: str, request: VoteRequest):
        raise AssertionError("request_vote must not be called after persistence fails")

    async def append_entries(self, peer_id: str, request: AppendEntriesRequest):
        raise AssertionError("append_entries is not expected in this test")


async def make_member(
    store: FailingStore,
    *,
    member_id: str = "node",
    peers: tuple[str, ...] = (),
) -> RaftElection:
    member = RaftElection(
        RaftConfig(member_id, peers),
        store,
        NoopTransport(),
        clock=lambda: 10.0,
        random_uniform=lambda low, high: low,
    )
    await member.start()
    return member


@pytest.mark.asyncio
async def test_campaign_does_not_change_memory_if_self_vote_persistence_fails() -> None:
    store = FailingStore()
    member = await make_member(store)
    try:
        with pytest.raises(OSError, match="simulated SQLite write failure"):
            await member.campaign()

        status = member.status()
        assert status.current_term == 0
        assert status.role is RaftRole.FOLLOWER
        assert member._state.voted_for is None
        assert store.state == PersistentRaftState()
        assert store.save_attempts == [(1, "node")]
    finally:
        await member.stop()


@pytest.mark.asyncio
async def test_granted_vote_does_not_change_memory_if_vote_persistence_fails() -> None:
    initial_state = PersistentRaftState(current_term=2)
    store = FailingStore(initial_state)
    member = await make_member(store, peers=("candidate",))
    try:
        request = VoteRequest(
            term=2,
            candidate_id="candidate",
            last_log_index=0,
            last_log_term=0,
        )

        with pytest.raises(OSError, match="simulated SQLite write failure"):
            await member.receive_request_vote(request)

        assert member.status().current_term == 2
        assert member.status().role is RaftRole.FOLLOWER
        assert member._state.voted_for is None
        assert store.state == initial_state
        assert store.save_attempts == [(2, "candidate")]
    finally:
        await member.stop()


@pytest.mark.asyncio
async def test_adopting_higher_term_does_not_change_memory_if_persistence_fails() -> None:
    store = FailingStore()
    member = await make_member(store, peers=("leader",))
    try:
        request = AppendEntriesRequest(
            term=4,
            leader_id="leader",
            prev_log_index=0,
            prev_log_term=0,
            entries=(),
            leader_commit=0,
        )

        with pytest.raises(OSError, match="simulated SQLite write failure"):
            await member.receive_append_entries(request)

        status = member.status()
        assert status.current_term == 0
        assert status.role is RaftRole.FOLLOWER
        assert status.leader_id is None
        assert member._state.voted_for is None
        assert store.state == PersistentRaftState()
        assert store.save_attempts == [(4, None)]
    finally:
        await member.stop()
