from __future__ import annotations

import asyncio
import random
import time
from collections.abc import Callable

from .contracts import (
    AppendEntriesRequest,
    AppendEntriesResponse,
    LeadershipProtocol,
    LeadershipStatus,
    PeerTransport,
    PeerTransportError,
    PersistentRaftState,
    RaftConfig,
    RaftRole,
    RaftStore,
    VoteRequest,
    VoteResponse,
)


class NotLeaderError(RuntimeError):
    """Raised when a caller requires leadership from a follower or candidate."""

    def __init__(self, leader_id: str | None, term: int) -> None:
        super().__init__(f"member is not leader (leader={leader_id}, term={term})")
        self.leader_id = leader_id
        self.term = term


class RaftElection(LeadershipProtocol):
    """Raft election/heartbeat participant; log replication is not implemented."""

    def __init__(
        self,
        config: RaftConfig,
        store: RaftStore,
        transport: PeerTransport,
        *,
        clock: Callable[[], float] = time.monotonic,
        random_uniform: Callable[[float, float], float] = random.uniform,
    ) -> None:
        self._config = config
        self._store = store
        self._transport = transport
        self._clock = clock
        self._random_uniform = random_uniform
        self._state = PersistentRaftState()
        self._role = RaftRole.FOLLOWER
        self._leader_id: str | None = None
        self._deadline = 0.0
        self._next_heartbeat = 0.0
        self._lock = asyncio.Lock()
        self._stop_event = asyncio.Event()
        self._run_task: asyncio.Task[None] | None = None

    async def start(self) -> None:
        """Restore hard state and start the election/heartbeat loop."""
        async with self._lock:
            if self._run_task is not None and not self._run_task.done():
                return
            self._state = await self._store.load()
            self._role = RaftRole.FOLLOWER
            self._leader_id = None
            self._stop_event = asyncio.Event()
            self._reset_election_deadline()
            self._run_task = asyncio.create_task(self._run())

    async def stop(self) -> None:
        """Stop the background loop cleanly."""
        task = self._run_task
        if task is None:
            return
        self._stop_event.set()
        if task is not asyncio.current_task():
            await task
        self._run_task = None

    def status(self) -> LeadershipStatus:
        """Return this member's current election view."""
        return LeadershipStatus(
            member_id=self._config.member_id,
            role=self._role,
            current_term=self._state.current_term,
            leader_id=self._leader_id,
        )

    def require_leader(self) -> None:
        """Require elected role only; this does not prove quorum commit authority."""
        if self._role is not RaftRole.LEADER:
            raise NotLeaderError(self._leader_id, self._state.current_term)

    async def campaign(self) -> bool:
        """Request votes for a new term and lead only after reaching quorum."""
        async with self._lock:
            new_state = PersistentRaftState(
                current_term=self._state.current_term + 1,
                voted_for=self._config.member_id,
                last_log_index=self._state.last_log_index,
                last_log_term=self._state.last_log_term,
            )

            # Persist the new term and self-vote before changing in-memory state.
            await self._store.save_hard_state(
                new_state.current_term,
                new_state.voted_for,
            )

            self._state = new_state
            election_term = self._state.current_term
            # Persist term and self-vote before publishing them in memory.
            await self._store.save_hard_state(
                election_term,
                self._config.member_id,
            )

            self._state = PersistentRaftState(
                current_term=election_term,
                voted_for=self._config.member_id,
                last_log_index=self._state.last_log_index,
                last_log_term=self._state.last_log_term,
            )

            self._role = RaftRole.CANDIDATE
            self._leader_id = None
            self._reset_election_deadline()

            request = VoteRequest(
                term=election_term,
                candidate_id=self._config.member_id,
                last_log_index=self._state.last_log_index,
                last_log_term=self._state.last_log_term,
            )


        responses = await asyncio.gather(
            *(self._request_vote(peer_id, request) for peer_id in self._config.peer_ids)
        )

        async with self._lock:
            # Ignore delayed replies from a superseded campaign.
            if self._state.current_term != election_term or self._role is not RaftRole.CANDIDATE:
                return False
            # The candidate's persisted self-vote counts toward the majority.
            votes = 1
            for response in responses:
                if response is None:
                    continue
                if response.term > self._state.current_term:
                    await self._adopt_term(response.term)
                    return False
                if response.term == election_term and response.vote_granted:
                    votes += 1
            if votes < self._config.quorum_size:
                return False
            self._role = RaftRole.LEADER
            self._leader_id = self._config.member_id
            self._next_heartbeat = self._clock()
            return True

    async def receive_request_vote(self, request: VoteRequest) -> VoteResponse:
        """Validate membership, term, log freshness, and the one-vote rule."""
        async with self._lock:
            # Static membership is the trust boundary for peer election RPCs.
            if request.candidate_id not in {
                self._config.member_id,
                *self._config.peer_ids,
            }:
                return VoteResponse(term=self._state.current_term, vote_granted=False)
            if request.term < self._state.current_term:
                return VoteResponse(term=self._state.current_term, vote_granted=False)

            if request.term > self._state.current_term:
                await self._adopt_term(request.term)

            # Raft compares last-log term first, then index.
            local_log = (self._state.last_log_term, self._state.last_log_index)
            candidate_log = (request.last_log_term, request.last_log_index)
            log_is_current = candidate_log >= local_log
            may_vote = self._state.voted_for in (None, request.candidate_id)
            granted = may_vote and log_is_current
            
        if granted:
            # Persist the granted vote before changing in-memory state.
            new_state = PersistentRaftState(
                current_term=self._state.current_term,
                voted_for=request.candidate_id,
                last_log_index=self._state.last_log_index,
                last_log_term=self._state.last_log_term,
            )

            # Persist the vote before updating in-memory state or granting it.
            await self._store.save_hard_state(
                new_state.current_term,
                new_state.voted_for,
            )

            self._state = new_state

            self._role = RaftRole.FOLLOWER
            self._leader_id = None
            self._reset_election_deadline()

            return VoteResponse(term=self._state.current_term, vote_granted=granted)

    async def receive_append_entries(
        self, request: AppendEntriesRequest
    ) -> AppendEntriesResponse:
        """Accept current-term heartbeats; log replication is not implemented."""
        async with self._lock:
            if request.leader_id not in {
                self._config.member_id,
                *self._config.peer_ids,
            }:
                return AppendEntriesResponse(
                    term=self._state.current_term, success=False
                )
            if request.term < self._state.current_term:
                return AppendEntriesResponse(term=self._state.current_term, success=False)

            if request.term > self._state.current_term:
                await self._adopt_term(request.term)
            else:
                self._role = RaftRole.FOLLOWER

            self._leader_id = request.leader_id
            self._reset_election_deadline()
            if request.entries:
                # Never acknowledge commands until append and commit rules exist.
                return AppendEntriesResponse(term=self._state.current_term, success=False)

            log_matches = (
                request.prev_log_index == self._state.last_log_index
                and request.prev_log_term == self._state.last_log_term
            )
            return AppendEntriesResponse(
                term=self._state.current_term, success=log_matches
            )

    async def tick(self) -> None:
        """Run one timer step, starting an election or sending heartbeats."""
        async with self._lock:
            now = self._clock()
            if self._role is RaftRole.LEADER:
                if now < self._next_heartbeat:
                    return
                request = AppendEntriesRequest(
                    term=self._state.current_term,
                    leader_id=self._config.member_id,
                    prev_log_index=self._state.last_log_index,
                    prev_log_term=self._state.last_log_term,
                    entries=(),
                    leader_commit=0,
                )
                self._next_heartbeat = now + self._config.heartbeat_interval
            elif now >= self._deadline:
                request = None
            else:
                return

        if request is None:
            await self.campaign()
        else:
            await asyncio.gather(
                *(
                    self._send_heartbeat(peer_id, request)
                    for peer_id in self._config.peer_ids
                )
            )

    async def _request_vote(
        self, peer_id: str, request: VoteRequest
    ) -> VoteResponse | None:
        """Treat timeout or transport failure as a missing vote."""
        try:
            return await asyncio.wait_for(
                self._transport.request_vote(peer_id, request),
                timeout=self._config.rpc_timeout,
            )
        except (OSError, TimeoutError, PeerTransportError):
            return None

    async def _send_heartbeat(
        self, peer_id: str, request: AppendEntriesRequest
    ) -> None:
        """Send one heartbeat and adopt any higher term returned by the peer."""
        try:
            response = await asyncio.wait_for(
                self._transport.append_entries(peer_id, request),
                timeout=self._config.rpc_timeout,
            )
        except (OSError, TimeoutError, PeerTransportError):
            return
        if response.term > self._state.current_term:
            async with self._lock:
                # Another response may have already advanced this member's term.
                if response.term > self._state.current_term:
                    await self._adopt_term(response.term)

    
    async def _adopt_term(self, term: int) -> None:
        """Persist a newer term and clear the previous vote."""

        new_state = PersistentRaftState(
            current_term=term,
            voted_for=None,
            last_log_index=self._state.last_log_index,
            last_log_term=self._state.last_log_term,
        )

        # Persist the higher term before updating in-memory state.
        await self._store.save_hard_state(term, None)

        self._state = new_state

        self._role = RaftRole.FOLLOWER
        self._leader_id = None
        self._reset_election_deadline()


    def _reset_election_deadline(self) -> None:
        """Randomize the next timeout to reduce split votes."""
        timeout = self._random_uniform(
            self._config.election_timeout_min, self._config.election_timeout_max
        )
        self._deadline = self._clock() + timeout

    async def _run(self) -> None:
        """Drive election and heartbeat checks until stopped."""
        while not self._stop_event.is_set():
            await self.tick()
            try:
                await asyncio.wait_for(
                    self._stop_event.wait(),
                    timeout=min(
                        self._config.heartbeat_interval,
                        self._config.election_timeout_min,
                    ),
                )
            except TimeoutError:
                pass