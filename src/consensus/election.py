from __future__ import annotations

import asyncio
import random
import time
from collections.abc import Callable

from .contracts import (
    AppendEntriesRequest, AppendEntriesResponse, LeadershipProtocol,
    LeadershipStatus, LogEntry, PeerTransport, PeerTransportError,
    PersistentRaftState, RaftConfig, RaftRole, RaftStore, VoteRequest, VoteResponse,
    RaftDiagnosticStatus,
)


class NotLeaderError(RuntimeError):
    def __init__(self, leader_id: str | None, term: int) -> None:
        super().__init__(f"member is not leader (leader={leader_id}, term={term})")
        self.leader_id, self.term = leader_id, term


class NoQuorumError(RuntimeError):
    """The proposal is stored locally but was not confirmed by a quorum."""

    def __init__(self, entry: LogEntry) -> None:
        super().__init__(f"entry {entry.index} was not committed; retry outcome is indeterminate")
        self.entry = entry


class RaftElection(LeadershipProtocol):
    """Raft elections, durable log replication, quorum commit and command journaling."""

    def __init__(self, config: RaftConfig, store: RaftStore, transport: PeerTransport, *,
                 clock: Callable[[], float] = time.monotonic,
                 random_uniform: Callable[[float, float], float] = random.uniform) -> None:
        self._config, self._store, self._transport = config, store, transport
        self._clock, self._random_uniform = clock, random_uniform
        self._state = PersistentRaftState()
        self._role = RaftRole.FOLLOWER
        self._leader_id: str | None = None
        self._deadline = self._next_heartbeat = 0.0
        self._lock = asyncio.Lock()
        self._peer_locks = {peer: asyncio.Lock() for peer in config.peer_ids}
        self._stop_event = asyncio.Event()
        self._run_task: asyncio.Task[None] | None = None
        self._next_index: dict[str, int] = {}
        self._match_index: dict[str, int] = {}

    async def start(self) -> None:
        async with self._lock:
            if self._run_task is not None and not self._run_task.done():
                return
            self._state = await self._store.load()
            if self._state.last_applied < self._state.commit_index:
                await self._store.apply_committed(self._state.commit_index)
                self._state = await self._store.load()
            self._role, self._leader_id = RaftRole.FOLLOWER, None
            self._reset_election_deadline()
            self._stop_event = asyncio.Event()
            self._run_task = asyncio.create_task(self._run(), name=f"raft-{self._config.member_id}")

    async def stop(self) -> None:
        task = self._run_task
        if task is None: return
        self._stop_event.set()
        if task is not asyncio.current_task(): await task
        self._run_task = None

    def status(self) -> LeadershipStatus:
        return LeadershipStatus(self._config.member_id, self._role, self._state.current_term, self._leader_id)

    def require_leader(self) -> None:
        if self._role is not RaftRole.LEADER:
            raise NotLeaderError(self._leader_id, self._state.current_term)

    async def campaign(self) -> bool:
        async with self._lock:
            term = self._state.current_term + 1
            await self._store.save_hard_state(term, self._config.member_id)
            self._state = PersistentRaftState(term, self._config.member_id, self._state.last_log_index,
                                              self._state.last_log_term, self._state.commit_index,
                                              self._state.last_applied)
            self._role, self._leader_id = RaftRole.CANDIDATE, None
            self._reset_election_deadline()
            request = VoteRequest(term=term, candidate_id=self._config.member_id,
                                  last_log_index=self._state.last_log_index,
                                  last_log_term=self._state.last_log_term)
        responses = await asyncio.gather(*(self._request_vote(p, request) for p in self._config.peer_ids))
        async with self._lock:
            if self._state.current_term != term or self._role is not RaftRole.CANDIDATE: return False
            votes = 1
            for response in responses:
                if response is None: continue
                if response.term > self._state.current_term:
                    await self._adopt_term(response.term)
                    return False
                if response.term == term and response.vote_granted: votes += 1
            if votes < self._config.quorum_size: return False
            self._role, self._leader_id = RaftRole.LEADER, self._config.member_id
            tip = self._state.last_log_index
            self._next_index = {p: tip + 1 for p in self._config.peer_ids}
            self._match_index = {p: 0 for p in self._config.peer_ids}
            self._next_heartbeat = self._clock()
            return True

    def diagnostic_status(self) -> RaftDiagnosticStatus:    # This is intentionlly synchronous 
        """Return an immutable snapshot of the local Raft state."""
        state = self._state

        return RaftDiagnosticStatus(
            member_id=self._config.member_id,
            role=self._role,
            current_term=state.current_term,
            leader_id=self._leader_id,
            commit_index=state.commit_index,
            last_applied=state.last_applied,
            last_log_index=state.last_log_index,
            last_log_term=state.last_log_term,
        )
    async def receive_request_vote(self, request: VoteRequest) -> VoteResponse:
        async with self._lock:
            if request.candidate_id not in {self._config.member_id, *self._config.peer_ids}:
                return VoteResponse(term=self._state.current_term, vote_granted=False)
            if request.term < self._state.current_term:
                return VoteResponse(term=self._state.current_term, vote_granted=False)
            if request.term > self._state.current_term:
                await self._adopt_term(request.term)
            local = (self._state.last_log_term, self._state.last_log_index)
            candidate = (request.last_log_term, request.last_log_index)
            granted = candidate >= local and self._state.voted_for in (None, request.candidate_id)
            if granted:
                await self._store.save_hard_state(self._state.current_term, request.candidate_id)
                self._state = PersistentRaftState(self._state.current_term, request.candidate_id,
                    self._state.last_log_index, self._state.last_log_term, self._state.commit_index, self._state.last_applied)
                self._role, self._leader_id = RaftRole.FOLLOWER, None
                self._reset_election_deadline()
            return VoteResponse(term=self._state.current_term, vote_granted=granted)

    async def receive_append_entries(self, request: AppendEntriesRequest) -> AppendEntriesResponse:
        async with self._lock:
            if request.leader_id not in {self._config.member_id, *self._config.peer_ids}:
                return AppendEntriesResponse(term=self._state.current_term, success=False)
            if request.term < self._state.current_term:
                return AppendEntriesResponse(term=self._state.current_term, success=False)
            if request.term > self._state.current_term:
                await self._adopt_term(request.term)
            elif self._role is not RaftRole.FOLLOWER:
                self._role = RaftRole.FOLLOWER
            self._leader_id = request.leader_id
            self._reset_election_deadline()
            result = await self._store.append_entries(request.prev_log_index, request.prev_log_term, request.entries)
            if not result.success:
                return AppendEntriesResponse(term=self._state.current_term, success=False,
                    conflict_index=result.conflict_index, conflict_term=result.conflict_term)
            if request.leader_commit > self._state.commit_index:
                matched_index = request.prev_log_index + len(request.entries)
                new_commit = min(request.leader_commit, matched_index)

                if new_commit > self._state.commit_index:
                    await self._store.save_commit_index(new_commit)
                    await self._store.apply_committed(new_commit)
            persisted = await self._store.load()
            self._state = persisted
            return AppendEntriesResponse(term=self._state.current_term, success=True)

    async def propose(self, command_type: str, payload: dict) -> LogEntry:
        """Append a command and return only after it is committed by a quorum.

        NoQuorumError means the entry remains possibly present but uncommitted;
        callers must retry with an application-level idempotency key.
        """
        async with self._lock:
            self.require_leader()
            index = self._state.last_log_index + 1
            entry = LogEntry(index=index, term=self._state.current_term,
                             command_type=command_type, payload=payload)
            result = await self._store.append_entries(self._state.last_log_index,
                                                       self._state.last_log_term, (entry,))
            if not result.success: raise RuntimeError("local log append failed")
            self._state = await self._store.load()
            self._match_index[self._config.member_id] = index
            term = self._state.current_term
        await asyncio.gather(*(self._replicate_peer(peer, term) for peer in self._config.peer_ids))
        async with self._lock:
            if self._role is not RaftRole.LEADER or self._state.current_term != term:
                raise NoQuorumError(entry)
            await self._advance_commit_locked()
            if self._state.commit_index < entry.index:
                raise NoQuorumError(entry)
            return entry

    async def tick(self) -> None:
        async with self._lock:
            now = self._clock()
            if self._role is RaftRole.LEADER:
                if now < self._next_heartbeat: return
                term = self._state.current_term
                self._next_heartbeat = now + self._config.heartbeat_interval
                replicate = True
            elif now >= self._deadline:
                replicate, term = False, self._state.current_term
            else: return
        if replicate:
            await asyncio.gather(*(self._replicate_peer(p, term) for p in self._config.peer_ids))
            async with self._lock:
                await self._advance_commit_locked()
        else:
            await self.campaign()

    async def _replicate_peer(self, peer_id: str, leader_term: int) -> None:
        async with self._peer_locks[peer_id]:
            for _ in range(64):
                async with self._lock:
                    if self._role is not RaftRole.LEADER or self._state.current_term != leader_term: return
                    next_idx = self._next_index.get(peer_id, self._state.last_log_index + 1)
                    prev_idx = next_idx - 1
                    prev = await self._store.get_entry(prev_idx) if prev_idx else None
                    prev_term = prev.term if prev else 0
                    entries = await self._store.get_entries(next_idx, self._config.max_append_entries)
                    request = AppendEntriesRequest(term=leader_term, leader_id=self._config.member_id,
                        prev_log_index=prev_idx, prev_log_term=prev_term, entries=entries,
                        leader_commit=self._state.commit_index)
                try:
                    response = await asyncio.wait_for(self._transport.append_entries(peer_id, request), self._config.rpc_timeout)
                except (OSError, TimeoutError, PeerTransportError): return
                async with self._lock:
                    if response.term > self._state.current_term:
                        await self._adopt_term(response.term)
                        return
                    if self._role is not RaftRole.LEADER or self._state.current_term != leader_term: return
                    if response.success:
                        matched = prev_idx + len(entries)
                        self._match_index[peer_id] = max(self._match_index.get(peer_id, 0), matched)
                        self._next_index[peer_id] = matched + 1
                        if not entries: return
                        # Send more batches if follower is still behind.
                        if matched >= self._state.last_log_index: return
                    else:
                        if response.conflict_term is not None:
                            local_last = await self._last_index_of_term(response.conflict_term)
                            new_next = local_last + 1 if local_last else (response.conflict_index or next_idx - 1)
                        else:
                            new_next = response.conflict_index or max(1, next_idx - 1)
                        self._next_index[peer_id] = max(1, new_next)

    async def _advance_commit_locked(self) -> None:
        if self._role is not RaftRole.LEADER: return
        for candidate in range(self._state.last_log_index, self._state.commit_index, -1):
            entry = await self._store.get_entry(candidate)
            if entry is None or entry.term != self._state.current_term: continue
            replicated = 1 + sum(1 for p in self._config.peer_ids if self._match_index.get(p, 0) >= candidate)
            if replicated >= self._config.quorum_size:
                await self._store.save_commit_index(candidate)
                await self._store.apply_committed(candidate)
                self._state = await self._store.load()
                # Propagate the new commit index promptly.
                return

    async def _last_index_of_term(self, term: int) -> int:
        # Bounded backwards scan; log compaction/snapshots are not in this slice.
        for index in range(self._state.last_log_index, 0, -1):
            entry = await self._store.get_entry(index)
            if entry and entry.term == term: return index
        return 0

    async def _request_vote(self, peer_id: str, request: VoteRequest) -> VoteResponse | None:
        try:
            return await asyncio.wait_for(self._transport.request_vote(peer_id, request), self._config.rpc_timeout)
        except (OSError, TimeoutError, PeerTransportError): return None

    async def _adopt_term(self, term: int) -> None:
        await self._store.save_hard_state(term, None)
        self._state = PersistentRaftState(term, None, self._state.last_log_index, self._state.last_log_term,
                                          self._state.commit_index, self._state.last_applied)
        self._role, self._leader_id = RaftRole.FOLLOWER, None
        self._next_index.clear(); self._match_index.clear()
        self._reset_election_deadline()

    def _reset_election_deadline(self) -> None:
        self._deadline = self._clock() + self._random_uniform(self._config.election_timeout_min, self._config.election_timeout_max)

    async def _run(self) -> None:
        while not self._stop_event.is_set():
            await self.tick()
            try:
                await asyncio.wait_for(self._stop_event.wait(), timeout=min(self._config.heartbeat_interval, self._config.election_timeout_min))
            except TimeoutError: pass
