from __future__ import annotations

from dataclasses import dataclass
from enum import StrEnum
from typing import Protocol, runtime_checkable

from pydantic import BaseModel, ConfigDict, Field, JsonValue, field_validator


class RaftMessage(BaseModel):
    """Strict immutable base for peer RPC payloads."""

    model_config = ConfigDict(extra="forbid", frozen=True, strict=True)


class RaftRole(StrEnum):
    FOLLOWER = "follower"
    CANDIDATE = "candidate"
    LEADER = "leader"


class PeerTransportError(RuntimeError):
    """A peer RPC failed before a valid Raft response was received."""


class VoteRequest(RaftMessage):
    term: int = Field(ge=0)
    candidate_id: str = Field(min_length=1)
    last_log_index: int = Field(ge=0)
    last_log_term: int = Field(ge=0)


class VoteResponse(RaftMessage):
    term: int = Field(ge=0)
    vote_granted: bool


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
        if isinstance(value, list):
            return tuple(value)
        return value


class AppendEntriesResponse(RaftMessage):
    term: int = Field(ge=0)
    success: bool


@dataclass(frozen=True)
class RaftConfig:
    """Static member configuration and timing for one Raft participant."""

    member_id: str
    peer_ids: tuple[str, ...]
    heartbeat_interval: float = 0.1
    election_timeout_min: float = 0.3
    election_timeout_max: float = 0.6
    rpc_timeout: float = 0.2

    def __post_init__(self) -> None:
        if not self.member_id.strip():
            raise ValueError("member_id cannot be blank")
        if self.member_id in self.peer_ids:
            raise ValueError("member_id must not appear in peer_ids")
        if len(set(self.peer_ids)) != len(self.peer_ids):
            raise ValueError("peer_ids must be unique")
        if any(not peer_id.strip() for peer_id in self.peer_ids):
            raise ValueError("peer_ids cannot contain blank values")
        if self.heartbeat_interval <= 0 or self.rpc_timeout <= 0:
            raise ValueError("heartbeat_interval and rpc_timeout must be positive")
        if self.election_timeout_min <= self.heartbeat_interval:
            raise ValueError("minimum election timeout must exceed heartbeat interval")
        if self.election_timeout_max < self.election_timeout_min:
            raise ValueError("maximum election timeout must be >= minimum")

    @property
    def quorum_size(self) -> int:
        """Return the majority required to elect a leader or commit later."""
        return (len(self.peer_ids) + 1) // 2 + 1


@dataclass(frozen=True)
class PersistentRaftState:
    """Hard state plus log tip needed to make safe election decisions."""

    current_term: int = 0
    voted_for: str | None = None
    last_log_index: int = 0
    last_log_term: int = 0


@dataclass(frozen=True)
class LeadershipStatus:
    member_id: str
    role: RaftRole
    current_term: int
    leader_id: str | None


@runtime_checkable
class RaftStore(Protocol):
    """Persistence boundary; implementations must make hard-state writes durable."""

    async def load(self) -> PersistentRaftState: ...

    async def save_hard_state(self, term: int, voted_for: str | None) -> None: ...


@runtime_checkable
class PeerTransport(Protocol):
    """RPC boundary used by the election code to communicate with peers."""

    async def request_vote(
        self, peer_id: str, request: VoteRequest
    ) -> VoteResponse: ...

    async def append_entries(
        self, peer_id: str, request: AppendEntriesRequest
    ) -> AppendEntriesResponse: ...


@runtime_checkable
class LeadershipProtocol(Protocol):
    """Application-facing lifecycle, status, and inbound Raft RPC contract."""

    async def start(self) -> None: ...

    async def stop(self) -> None: ...

    def status(self) -> LeadershipStatus: ...

    async def receive_request_vote(self, request: VoteRequest) -> VoteResponse: ...

    async def receive_append_entries(
        self, request: AppendEntriesRequest
    ) -> AppendEntriesResponse: ...