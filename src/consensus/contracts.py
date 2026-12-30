from __future__ import annotations

from dataclasses import dataclass
from enum import StrEnum
from typing import Protocol, runtime_checkable

from pydantic import BaseModel, ConfigDict, Field, JsonValue, field_validator


@runtime_checkable
class LeadershipProtocol(Protocol):
    async def start(self) -> None: ...
    async def stop(self) -> None: ...

    def status(self) -> LeadershipStatus: ...
    def diagnostic_status(self) -> RaftDiagnosticStatus: ...
    def require_leader(self) -> None: ...

    async def propose(
        self,
        command_type: str,
        payload: dict[str, JsonValue],
    ) -> LogEntry: ...

    async def get_committed_commands(
        self,
        start_index: int = 1,
    ) -> tuple[LogEntry, ...]: ...

    async def receive_request_vote(
        self,
        request: VoteRequest,
    ) -> VoteResponse: ...

    async def receive_append_entries(
        self,
        request: AppendEntriesRequest,
    ) -> AppendEntriesResponse: ...

class RaftMessage(BaseModel):
    model_config = ConfigDict(extra="forbid", frozen=True, strict=True)


class RaftRole(StrEnum):
    FOLLOWER = "follower"
    CANDIDATE = "candidate"
    LEADER = "leader"


class PeerTransportError(RuntimeError):
    pass


class VoteRequest(RaftMessage):
    term: int = Field(ge=0)
    candidate_id: str = Field(min_length=1)
    last_log_index: int = Field(ge=0)
    last_log_term: int = Field(ge=0)
    pre_vote: bool = False


class VoteResponse(RaftMessage):
    term: int = Field(ge=0)
    vote_granted: bool
    pre_vote: bool = False


class LogEntry(RaftMessage):
    index: int = Field(ge=1)
    term: int = Field(ge=1)
    command_type: str = Field(min_length=1)
    payload: dict[str, JsonValue]


class AppendEntriesRequest(RaftMessage):
    term: int = Field(ge=0)
    leader_id: str = Field(min_length=1)
    prev_log_index: int = Field(ge=0)
    prev_log_term: int = Field(ge=0)
    entries: tuple[LogEntry, ...] = ()
    leader_commit: int = Field(ge=0)

    @field_validator("entries", mode="before")
    @classmethod
    def normalize_entries(cls, value):
        return tuple(value) if isinstance(value, list) else value


class AppendEntriesResponse(RaftMessage):
    term: int = Field(ge=0)
    success: bool
    conflict_index: int | None = Field(default=None, ge=1)
    conflict_term: int | None = Field(default=None, ge=1)

class RaftDiagnosticStatus(RaftMessage):
    member_id: str
    role: RaftRole
    current_term: int = Field(ge=0)
    leader_id: str | None
    commit_index: int = Field(ge=0)
    last_applied: int = Field(ge=0)
    last_log_index: int = Field(ge=0)
    last_log_term: int = Field(ge=0)

@dataclass(frozen=True)
class RaftConfig:
    member_id: str
    peer_ids: tuple[str, ...]
    heartbeat_interval: float = 0.1
    election_timeout_min: float = 0.3
    election_timeout_max: float = 0.6
    rpc_timeout: float = 0.2
    max_append_entries: int = 128

    def __post_init__(self) -> None:
        if not self.member_id.strip() or self.member_id in self.peer_ids:
            raise ValueError("member_id must be non-blank and not in peer_ids")
        if len(set(self.peer_ids)) != len(self.peer_ids) or any(not p.strip() for p in self.peer_ids):
            raise ValueError("peer_ids must be unique and non-blank")
        if self.heartbeat_interval <= 0 or self.rpc_timeout <= 0 or self.max_append_entries <= 0:
            raise ValueError("intervals and max_append_entries must be positive")
        if self.election_timeout_min <= self.heartbeat_interval or self.election_timeout_max < self.election_timeout_min:
            raise ValueError("invalid election timeout range")

    @property
    def quorum_size(self) -> int:
        return (len(self.peer_ids) + 1) // 2 + 1


@dataclass(frozen=True)
class PersistentRaftState:
    current_term: int = 0
    voted_for: str | None = None
    last_log_index: int = 0
    last_log_term: int = 0
    commit_index: int = 0
    last_applied: int = 0


@dataclass(frozen=True)
class LeadershipStatus:
    member_id: str
    role: RaftRole
    current_term: int
    leader_id: str | None


@dataclass(frozen=True)
class AppendResult:
    success: bool
    last_log_index: int
    conflict_index: int | None = None
    conflict_term: int | None = None


@runtime_checkable
class RaftStore(Protocol):
    async def load(self) -> PersistentRaftState: ...
    async def save_hard_state(self, term: int, voted_for: str | None) -> None: ...
    async def get_entries(self, start_index: int, limit: int) -> tuple[LogEntry, ...]: ...
    async def get_entry(self, index: int) -> LogEntry | None: ...
    async def append_entries(self, prev_log_index: int, prev_log_term: int, entries: tuple[LogEntry, ...]) -> AppendResult: ...
    async def save_commit_index(self, index: int) -> None: ...
    async def apply_committed(self, through_index: int) -> tuple[LogEntry, ...]: ...
    async def get_applied_commands(self, start_index: int = 1) -> tuple[LogEntry, ...]: ...


@runtime_checkable
class PeerTransport(Protocol):
    async def request_vote(self, peer_id: str, request: VoteRequest) -> VoteResponse: ...
    async def append_entries(self, peer_id: str, request: AppendEntriesRequest) -> AppendEntriesResponse: ...

