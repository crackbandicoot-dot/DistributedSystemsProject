
from __future__ import annotations

import asyncio
import logging
import random
import time
from collections.abc import Callable

from .contracts import (
    AppendEntriesRequest,
    AppendEntriesResponse,
    LeadershipProtocol,
    LeadershipStatus,
    LogEntry,
    PeerTransport,
    PeerTransportError,
    PersistentRaftState,
    RaftConfig,
    RaftDiagnosticStatus,
    RaftRole,
    RaftStore,
    VoteRequest,
    VoteResponse,
)

logger = logging.getLogger(__name__)


class NotLeaderError(RuntimeError):
    def __init__(self, leader_id: str | None, term: int) -> None:
        super().__init__(f"member is not leader (leader={leader_id}, term={term})")
        self.leader_id, self.term = leader_id, term


class NoQuorumError(RuntimeError):
    """The proposal is stored locally but was not confirmed by a quorum."""

    def __init__(self, entry: LogEntry) -> None:
        super().__init__(
            f"entry {entry.index} was not committed; retry outcome is indeterminate"
        )
        self.entry = entry


class RaftElection(LeadershipProtocol):
    """Raft elections, durable log replication, quorum commit and command journaling."""

    def __init__(
        self,
        config: RaftConfig,
        store: RaftStore,
        transport: PeerTransport,
        *,
        clock: Callable[[], float] = time.monotonic,
        random_uniform: Callable[[float, float], float] = random.uniform,
    ) -> None:
        self._config, self._store, self._transport = config, store, transport
        self._clock, self._random_uniform = clock, random_uniform
        self._state = PersistentRaftState()
        self._role = RaftRole.FOLLOWER
        self._leader_id: str | None = None
        self._deadline = self._next_heartbeat = 0.0
        self._lock = asyncio.Lock()
        self._peer_locks = {
            peer: asyncio.Lock() for peer in config.peer_ids
        }
        self._replication_tasks: dict[str, asyncio.Task[None]] = {}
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

            self._role = RaftRole.FOLLOWER
            self._leader_id = None
            self._reset_election_deadline()

            self._stop_event = asyncio.Event()
            self._run_task = asyncio.create_task(
                self._run(),
                name=f"raft-{self._config.member_id}",
            )

    async def stop(self) -> None:
        task = self._run_task
        self._stop_event.set()

        for peer_task in list(self._replication_tasks.values()):
            peer_task.cancel()
        if self._replication_tasks:
            await asyncio.gather(
                *self._replication_tasks.values(),
                return_exceptions=True,
            )
        self._replication_tasks.clear()

        if task is None:
            return

        if task is not asyncio.current_task():
            await task

        self._run_task = None

    def status(self) -> LeadershipStatus:
        return LeadershipStatus(
            self._config.member_id,
            self._role,
            self._state.current_term,
            self._leader_id,
        )

    def diagnostic_status(self) -> RaftDiagnosticStatus:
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

    def require_leader(self) -> None:
        if self._role is not RaftRole.LEADER:
            raise NotLeaderError(
                self._leader_id,
                self._state.current_term,
            )

    async def campaign(self) -> bool:
        """Run pre-vote, election and establish the leader's current-term no-op.

        The state captured before pre-vote is revalidated afterwards. A valid
        AppendEntries received while pre-vote RPCs are in flight supersedes
        this campaign.
        """
        async with self._lock:
            if self._role is RaftRole.LEADER:
                return False

            starting_term = self._state.current_term
            starting_role = self._role
            starting_leader_id = self._leader_id
            starting_deadline = self._deadline

            if (
                starting_leader_id is not None
                and self._clock() < starting_deadline
            ):
                return False

            proposed_term = starting_term + 1

            pre_vote_request = VoteRequest(
                term=proposed_term,
                candidate_id=self._config.member_id,
                last_log_index=self._state.last_log_index,
                last_log_term=self._state.last_log_term,
                pre_vote=True,
            )

        pre_responses = await asyncio.gather(
            *(
                self._request_vote(peer, pre_vote_request)
                for peer in self._config.peer_ids
            )
        )

        async with self._lock:
            # Do not act on pre-vote results if another event changed the
            # election state while the RPCs were in flight.
            campaign_superseded = (
                self._state.current_term != starting_term
                or self._role is not starting_role
                or self._leader_id != starting_leader_id
                or self._deadline != starting_deadline
            )

            if campaign_superseded:
                logger.info(
                    "raft pre-vote campaign superseded "
                    "member=%s starting_term=%s current_term=%s "
                    "role=%s leader_id=%s",
                    self._config.member_id,
                    starting_term,
                    self._state.current_term,
                    self._role,
                    self._leader_id,
                )
                return False

            if (
                self._leader_id is not None
                and self._clock() < self._deadline
            ):
                logger.info(
                    "raft pre-vote cancelled due to active leader "
                    "member=%s leader=%s term=%s",
                    self._config.member_id,
                    self._leader_id,
                    self._state.current_term,
                )
                return False

            pre_votes = 1

            for response in pre_responses:
                if response is None:
                    continue

                # A higher term must be observed even if the peer's response
                # was not marked as a pre-vote response.
                if response.term > self._state.current_term:
                    await self._adopt_term(response.term)
                    return False

                if response.pre_vote and response.vote_granted:
                    pre_votes += 1

            if pre_votes < self._config.quorum_size:
                logger.info(
                    "raft pre-vote lost member=%s proposed_term=%s "
                    "pre_votes=%s quorum=%s",
                    self._config.member_id,
                    proposed_term,
                    pre_votes,
                    self._config.quorum_size,
                )
                self._reset_election_deadline()
                return False

            # The term must still be the one proposed during pre-vote.
            if proposed_term != self._state.current_term + 1:
                return False

            term = proposed_term

            await self._store.save_hard_state(
                term,
                self._config.member_id,
            )

            self._state = PersistentRaftState(
                term,
                self._config.member_id,
                self._state.last_log_index,
                self._state.last_log_term,
                self._state.commit_index,
                self._state.last_applied,
            )

            self._role = RaftRole.CANDIDATE
            self._leader_id = None
            self._reset_election_deadline()

            logger.info(
                "raft campaign start member=%s term=%s last_log=(%s,%s)",
                self._config.member_id,
                term,
                self._state.last_log_term,
                self._state.last_log_index,
            )

            request = VoteRequest(
                term=term,
                candidate_id=self._config.member_id,
                last_log_index=self._state.last_log_index,
                last_log_term=self._state.last_log_term,
            )

        responses = await asyncio.gather(
            *(
                self._request_vote(peer, request)
                for peer in self._config.peer_ids
            )
        )

        async with self._lock:
            if (
                self._state.current_term != term
                or self._role is not RaftRole.CANDIDATE
            ):
                return False

            votes = 1

            for response in responses:
                if response is None:
                    logger.info(
                        "raft vote unavailable member=%s term=%s",
                        self._config.member_id,
                        term,
                    )
                    continue

                logger.info(
                    "raft vote response member=%s term=%s "
                    "response_term=%s granted=%s",
                    self._config.member_id,
                    term,
                    response.term,
                    response.vote_granted,
                )

                if response.term > self._state.current_term:
                    await self._adopt_term(response.term)
                    return False

                if response.term == term and response.vote_granted:
                    votes += 1

            if votes < self._config.quorum_size:
                logger.info(
                    "raft election lost member=%s term=%s "
                    "votes=%s quorum=%s",
                    self._config.member_id,
                    term,
                    votes,
                    self._config.quorum_size,
                )
                self._reset_election_deadline()
                return False

            logger.info(
                "raft elected leader member=%s term=%s votes=%s quorum=%s",
                self._config.member_id,
                term,
                votes,
                self._config.quorum_size,
            )

            self._role = RaftRole.LEADER
            self._leader_id = self._config.member_id

            old_tip = self._state.last_log_index

            self._next_index = {
                peer: old_tip + 1
                for peer in self._config.peer_ids
            }
            self._match_index = {
                peer: 0
                for peer in self._config.peer_ids
            }

            noop = LogEntry(
                index=old_tip + 1,
                term=term,
                command_type="__raft_noop__",
                payload={},
            )

            result = await self._store.append_entries(
                old_tip,
                self._state.last_log_term,
                (noop,),
            )

            if not result.success:
                self._role = RaftRole.FOLLOWER
                self._leader_id = None
                self._reset_election_deadline()
                raise RuntimeError(
                    "failed to append leader no-op to local Raft log"
                )

            self._state = await self._store.load()
            self._match_index[self._config.member_id] = noop.index
            self._next_heartbeat = self._clock()

        # Peer RPCs must not run while holding the state lock.
        await asyncio.gather(
            *(
                self._replicate_peer(peer, term)
                for peer in self._config.peer_ids
            )
        )

        async with self._lock:
            if (
                self._role is not RaftRole.LEADER
                or self._state.current_term != term
            ):
                return False

            committed = await self._advance_commit_locked()

        if committed:
            # Propagate the new leader_commit immediately.
            await asyncio.gather(
                *(
                    self._replicate_peer(peer, term)
                    for peer in self._config.peer_ids
                )
            )

        return True

    async def receive_request_vote(
        self,
        request: VoteRequest,
    ) -> VoteResponse:
        async with self._lock:
            if request.candidate_id not in {
                self._config.member_id,
                *self._config.peer_ids,
            }:
                logger.info(
                    "raft vote rejected reason=unknown-candidate "
                    "receiver=%s candidate=%s term=%s",
                    self._config.member_id,
                    request.candidate_id,
                    request.term,
                )
                return VoteResponse(
                    term=self._state.current_term,
                    vote_granted=False,
                    pre_vote=request.pre_vote,
                )

            if request.pre_vote:
                local = (
                    self._state.last_log_term,
                    self._state.last_log_index,
                )
                candidate = (
                    request.last_log_term,
                    request.last_log_index,
                )

                leader_active = self._role is RaftRole.LEADER or (
                    self._leader_id is not None
                    and self._clock() < self._deadline
                )

                granted = candidate >= local and not leader_active

                logger.info(
                    "raft pre-vote receiver=%s candidate=%s "
                    "proposed_term=%s local_log=(%s,%s) "
                    "candidate_log=(%s,%s) result=%s",
                    self._config.member_id,
                    request.candidate_id,
                    request.term,
                    local[0],
                    local[1],
                    candidate[0],
                    candidate[1],
                    "granted" if granted else (
                        "leader-active"
                        if leader_active
                        else "log-not-up-to-date"
                    ),
                )

                return VoteResponse(
                    term=self._state.current_term,
                    vote_granted=granted,
                    pre_vote=True,
                )

            if request.term < self._state.current_term:
                logger.info(
                    "raft vote rejected reason=stale-term "
                    "receiver=%s receiver_term=%s candidate=%s "
                    "candidate_term=%s",
                    self._config.member_id,
                    self._state.current_term,
                    request.candidate_id,
                    request.term,
                )
                return VoteResponse(
                    term=self._state.current_term,
                    vote_granted=False,
                )

            if request.term > self._state.current_term:
                await self._adopt_term(request.term)

            local = (
                self._state.last_log_term,
                self._state.last_log_index,
            )
            candidate = (
                request.last_log_term,
                request.last_log_index,
            )

            log_fresh = candidate >= local
            granted = (
                log_fresh
                and self._state.voted_for in (
                    None,
                    request.candidate_id,
                )
            )

            reason = "granted" if granted else (
                "log-not-up-to-date"
                if not log_fresh
                else "already-voted"
            )

            logger.info(
                "raft vote decision receiver=%s candidate=%s term=%s "
                "local_log=(%s,%s) candidate_log=(%s,%s) "
                "voted_for=%s result=%s",
                self._config.member_id,
                request.candidate_id,
                request.term,
                local[0],
                local[1],
                candidate[0],
                candidate[1],
                self._state.voted_for,
                reason,
            )

            if granted:
                await self._store.save_hard_state(
                    self._state.current_term,
                    request.candidate_id,
                )

                self._state = PersistentRaftState(
                    self._state.current_term,
                    request.candidate_id,
                    self._state.last_log_index,
                    self._state.last_log_term,
                    self._state.commit_index,
                    self._state.last_applied,
                )

                self._role = RaftRole.FOLLOWER
                self._leader_id = None
                self._reset_election_deadline()

            return VoteResponse(
                term=self._state.current_term,
                vote_granted=granted,
            )

    async def receive_append_entries(
        self,
        request: AppendEntriesRequest,
    ) -> AppendEntriesResponse:
        async with self._lock:
            if request.leader_id not in {
                self._config.member_id,
                *self._config.peer_ids,
            }:
                logger.warning(
                    "raft append rejected reason=unknown-leader "
                    "receiver=%s leader=%s term=%s",
                    self._config.member_id,
                    request.leader_id,
                    request.term,
                )
                return AppendEntriesResponse(
                    term=self._state.current_term,
                    success=False,
                )

            if request.term < self._state.current_term:
                return AppendEntriesResponse(
                    term=self._state.current_term,
                    success=False,
                )

            if request.term > self._state.current_term:
                await self._adopt_term(request.term)
            elif self._role is not RaftRole.FOLLOWER:
                self._role = RaftRole.FOLLOWER

            self._leader_id = request.leader_id
            self._reset_election_deadline()

            result = await self._store.append_entries(
                request.prev_log_index,
                request.prev_log_term,
                request.entries,
            )

            if not result.success:
                logger.info(
                    "raft append rejected by log consistency "
                    "receiver=%s leader=%s term=%s prev_index=%s "
                    "prev_term=%s conflict_index=%s conflict_term=%s",
                    self._config.member_id,
                    request.leader_id,
                    request.term,
                    request.prev_log_index,
                    request.prev_log_term,
                    result.conflict_index,
                    result.conflict_term,
                )

                return AppendEntriesResponse(
                    term=self._state.current_term,
                    success=False,
                    conflict_index=result.conflict_index,
                    conflict_term=result.conflict_term,
                )

            if request.leader_commit > self._state.commit_index:
                matched_index = (
                    request.prev_log_index + len(request.entries)
                )
                new_commit = min(
                    request.leader_commit,
                    matched_index,
                )

                if new_commit > self._state.commit_index:
                    await self._store.save_commit_index(new_commit)
                    await self._store.apply_committed(new_commit)

            self._state = await self._store.load()

            logger.debug(
                "raft append accepted receiver=%s leader=%s term=%s "
                "prev_index=%s entries=%s commit_index=%s last_log_index=%s",
                self._config.member_id,
                request.leader_id,
                request.term,
                request.prev_log_index,
                len(request.entries),
                self._state.commit_index,
                self._state.last_log_index,
            )

            return AppendEntriesResponse(
                term=self._state.current_term,
                success=True,
            )

    async def propose(
        self,
        command_type: str,
        payload: dict,
    ) -> LogEntry:
        """Append a command and return only after it is committed by a quorum.

        NoQuorumError means the entry remains possibly present but uncommitted;
        callers must retry with an application-level idempotency key.
        """
        async with self._lock:
            self.require_leader()

            index = self._state.last_log_index + 1
            entry = LogEntry(
                index=index,
                term=self._state.current_term,
                command_type=command_type,
                payload=payload,
            )

            result = await self._store.append_entries(
                self._state.last_log_index,
                self._state.last_log_term,
                (entry,),
            )

            if not result.success:
                raise RuntimeError("local log append failed")

            self._state = await self._store.load()
            self._match_index[self._config.member_id] = index
            term = self._state.current_term

        await asyncio.gather(
            *(
                self._replicate_peer(peer, term)
                for peer in self._config.peer_ids
            )
        )

        async with self._lock:
            if (
                self._role is not RaftRole.LEADER
                or self._state.current_term != term
            ):
                raise NoQuorumError(entry)

            committed = await self._advance_commit_locked()

            if self._state.commit_index < entry.index:
                raise NoQuorumError(entry)

        if committed:
            await asyncio.gather(
                *(
                    self._replicate_peer(peer, term)
                    for peer in self._config.peer_ids
                )
            )

        return entry

    async def tick(self) -> None:
        async with self._lock:
            now = self._clock()

            if self._role is RaftRole.LEADER:
                if now < self._next_heartbeat:
                    return

                term = self._state.current_term
                self._next_heartbeat = (
                    now + self._config.heartbeat_interval
                )
                replicate = True

            elif now >= self._deadline:
                replicate = False
                term = self._state.current_term

            else:
                return

        if replicate:
            async with self._lock:
                if (
                    self._role is not RaftRole.LEADER
                    or self._state.current_term != term
                ):
                    return
                await self._advance_commit_locked()

            self._schedule_replication(term)
        else:
            await self.campaign()

    async def _replicate_peer(
        self,
        peer_id: str,
        leader_term: int,
    ) -> None:
        async with self._peer_locks[peer_id]:
            for attempt in range(64):
                async with self._lock:
                    if (
                        self._role is not RaftRole.LEADER
                        or self._state.current_term != leader_term
                    ):
                        return

                    next_idx = self._next_index.get(
                        peer_id,
                        self._state.last_log_index + 1,
                    )
                    prev_idx = next_idx - 1

                    prev = (
                        await self._store.get_entry(prev_idx)
                        if prev_idx
                        else None
                    )
                    prev_term = prev.term if prev is not None else 0

                    entries = await self._store.get_entries(
                        next_idx,
                        self._config.max_append_entries,
                    )

                    request = AppendEntriesRequest(
                        term=leader_term,
                        leader_id=self._config.member_id,
                        prev_log_index=prev_idx,
                        prev_log_term=prev_term,
                        entries=entries,
                        leader_commit=self._state.commit_index,
                    )

                try:
                    response = await asyncio.wait_for(
                        self._transport.append_entries(
                            peer_id,
                            request,
                        ),
                        self._config.rpc_timeout + 0.05,
                    )

                except (
                    OSError,
                    TimeoutError,
                    PeerTransportError,
                ) as exc:
                    logger.warning(
                        "raft append transport failure "
                        "leader=%s peer=%s term=%s attempt=%s "
                        "next_index=%s prev_index=%s prev_term=%s "
                        "entries=%s error=%s",
                        self._config.member_id,
                        peer_id,
                        leader_term,
                        attempt + 1,
                        next_idx,
                        prev_idx,
                        prev_term,
                        len(entries),
                        exc,
                        exc_info=True,
                    )
                    return

                async with self._lock:
                    if response.term > self._state.current_term:
                        logger.info(
                            "raft append response has higher term "
                            "leader=%s peer=%s local_term=%s response_term=%s",
                            self._config.member_id,
                            peer_id,
                            self._state.current_term,
                            response.term,
                        )
                        await self._adopt_term(response.term)
                        return

                    if (
                        self._role is not RaftRole.LEADER
                        or self._state.current_term != leader_term
                    ):
                        return

                    if response.success:
                        matched = prev_idx + len(entries)

                        self._match_index[peer_id] = max(
                            self._match_index.get(peer_id, 0),
                            matched,
                        )
                        self._next_index[peer_id] = matched + 1

                        logger.debug(
                            "raft append accepted by peer "
                            "leader=%s peer=%s term=%s attempt=%s "
                            "prev_index=%s entries=%s matched_index=%s "
                            "peer_match_index=%s peer_next_index=%s",
                            self._config.member_id,
                            peer_id,
                            leader_term,
                            attempt + 1,
                            prev_idx,
                            len(entries),
                            matched,
                            self._match_index[peer_id],
                            self._next_index[peer_id],
                        )

                        if not entries:
                            return

                        if matched >= self._state.last_log_index:
                            return

                    else:
                        if response.conflict_term is not None:
                            local_last = await self._last_index_of_term(
                                response.conflict_term
                            )

                            new_next = (
                                local_last + 1
                                if local_last
                                else (
                                    response.conflict_index
                                    or next_idx - 1
                                )
                            )
                        else:
                            new_next = (
                                response.conflict_index
                                or max(1, next_idx - 1)
                            )

                        new_next = max(1, new_next)

                        logger.info(
                            "raft append conflict leader=%s peer=%s "
                            "term=%s attempt=%s prev_index=%s prev_term=%s "
                            "conflict_index=%s conflict_term=%s "
                            "old_next_index=%s new_next_index=%s",
                            self._config.member_id,
                            peer_id,
                            leader_term,
                            attempt + 1,
                            prev_idx,
                            prev_term,
                            response.conflict_index,
                            response.conflict_term,
                            next_idx,
                            new_next,
                        )

                        self._next_index[peer_id] = new_next

            logger.warning(
                "raft append replication iteration limit reached "
                "leader=%s peer=%s term=%s attempts=%s "
                "next_index=%s match_index=%s",
                self._config.member_id,
                peer_id,
                leader_term,
                64,
                self._next_index.get(peer_id),
                self._match_index.get(peer_id),
            )

######################
    def _schedule_replication(self, term: int) -> None:
        """Dispatch per-peer replication without blocking tick() on dead peers."""
        for peer in self._config.peer_ids:
            existing = self._replication_tasks.get(peer)
            if existing is not None and not existing.done():
                continue

            self._replication_tasks[peer] = asyncio.create_task(
                self._replicate_and_commit(peer, term),
                name=f"raft-repl-{self._config.member_id}-{peer}",
            )

    async def _replicate_and_commit(
        self,
        peer_id: str,
        term: int,
    ) -> None:
        await self._replicate_peer(peer_id, term)

        async with self._lock:
            if (
                self._role is not RaftRole.LEADER
                or self._state.current_term != term
            ):
                return

            committed = await self._advance_commit_locked()

        if committed:
            self._schedule_replication(term)

    #################################



    async def _advance_commit_locked(self) -> bool:
        """Advance commit_index only through a current-term entry on a quorum.

        Committing that entry also commits every preceding entry by Raft's
        log-prefix rule. Return True only when the local commit index advanced.
        """
        if self._role is not RaftRole.LEADER:
            return False

        for candidate in range(
            self._state.last_log_index,
            self._state.commit_index,
            -1,
        ):
            entry = await self._store.get_entry(candidate)

            if entry is None or entry.term != self._state.current_term:
                continue

            replicated = 1 + sum(
                1
                for peer in self._config.peer_ids
                if self._match_index.get(peer, 0) >= candidate
            )

            if replicated >= self._config.quorum_size:
                await self._store.save_commit_index(candidate)
                await self._store.apply_committed(candidate)
                self._state = await self._store.load()
                return True

        return False

    async def _last_index_of_term(self, term: int) -> int:
        """Return the last local log index containing term, or zero."""
        for index in range(self._state.last_log_index, 0, -1):
            entry = await self._store.get_entry(index)

            if entry is not None and entry.term == term:
                return index

        return 0

    async def _request_vote(
        self,
        peer_id: str,
        request: VoteRequest,
    ) -> VoteResponse | None:
        try:
            return await asyncio.wait_for(
                self._transport.request_vote(peer_id, request),
                self._config.rpc_timeout + 0.05,
            )

        except (
            OSError,
            TimeoutError,
            PeerTransportError,
        ) as exc:
            logger.warning(
                "raft request-vote transport failure "
                "member=%s peer=%s term=%s pre_vote=%s error=%s",
                self._config.member_id,
                peer_id,
                request.term,
                request.pre_vote,
                exc,
                exc_info=True,
            )
            return None

    async def _adopt_term(self, term: int) -> None:
        """Adopt a higher term without resetting the election deadline.

        A higher-term RPC response does not prove that a valid leader has
        contacted this node. The deadline is reset by granting a vote or
        receiving AppendEntries from a valid current-term leader.
        """
        if term <= self._state.current_term:
            return

        await self._store.save_hard_state(term, None)

        self._state = PersistentRaftState(
            term,
            None,
            self._state.last_log_index,
            self._state.last_log_term,
            self._state.commit_index,
            self._state.last_applied,
        )

        self._role = RaftRole.FOLLOWER
        self._leader_id = None

        self._next_index.clear()
        self._match_index.clear()

        # Intentionally do not reset the election deadline here.

    def _reset_election_deadline(self) -> None:
        timeout = self._random_uniform(
            self._config.election_timeout_min,
            self._config.election_timeout_max,
        )

        # A node with a longer log should start its campaign slightly sooner.
        # This is a liveness preference, not a replacement for log freshness.
        log_priority = min(
            0.15,
            self._state.last_log_index * 0.01,
        )

        timeout = max(
            self._config.election_timeout_min * 0.5,
            timeout - log_priority,
        )

        self._deadline = self._clock() + timeout

    async def _run(self) -> None:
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
