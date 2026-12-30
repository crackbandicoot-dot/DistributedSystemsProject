from __future__ import annotations

from fastapi import APIRouter, HTTPException, Request, status
from pydantic import BaseModel, ConfigDict, Field, JsonValue

from consensus.contracts import LogEntry, RaftDiagnosticStatus
from consensus.election import NoQuorumError, NotLeaderError
from api.v0.raft import get_raft_participant


raft_test_router = APIRouter(
    prefix="/raft",
    tags=["raft-test"],
)


class RaftTestProposalRequest(BaseModel):
    model_config = ConfigDict(
        extra="forbid",
        frozen=True,
        strict=True,
    )

    command_type: str = Field(min_length=1, max_length=128)
    payload: dict[str, JsonValue]


class RaftTestProposalResponse(BaseModel):
    model_config = ConfigDict(
        extra="forbid",
        frozen=True,
        strict=True,
    )

    committed: bool
    index: int = Field(ge=1)
    term: int = Field(ge=1)
    command_type: str


class RaftTestLogResponse(BaseModel):
    model_config = ConfigDict(extra="forbid", frozen=True, strict=True)

    entries: tuple[LogEntry, ...]
    applied: tuple[LogEntry, ...]


class RaftTestProposalError(BaseModel):
    model_config = ConfigDict(extra="forbid")

    detail: str
    committed: bool = False
    outcome_indeterminate: bool = False
    leader_id: str | None = None
    term: int | None = None
    index: int | None = None


@raft_test_router.get(
    "/status",
    response_model=RaftDiagnosticStatus,
)
async def raft_status(request: Request) -> RaftDiagnosticStatus:
    """Return the local participant's current Raft state."""
    raft = get_raft_participant(request)
    return raft.diagnostic_status()


@raft_test_router.get(
    "/test/log",
    response_model=RaftTestLogResponse,
)
async def raft_test_log(request: Request) -> RaftTestLogResponse:
    """Expose persisted log and applied journal for Docker integration tests."""
    raft = get_raft_participant(request)
    store = getattr(request.app.state, "raft_store", None)
    if store is None:
        raise HTTPException(
            status_code=status.HTTP_503_SERVICE_UNAVAILABLE,
            detail="Raft store is unavailable",
        )

    state = raft.diagnostic_status()
    entries = (
        await store.get_entries(1, state.last_log_index)
        if state.last_log_index
        else ()
    )
    applied = await store.get_applied_commands(1)
    return RaftTestLogResponse(entries=entries, applied=applied)


@raft_test_router.post(
    "/test/propose",
    response_model=RaftTestProposalResponse,
    status_code=status.HTTP_200_OK,
)
async def propose_test_entry(
    payload: RaftTestProposalRequest,
    request: Request,
) -> RaftTestProposalResponse:
    """Propose a test command through the real Raft consensus path."""
    raft = get_raft_participant(request)

    try:
        entry = await raft.propose(
            command_type=payload.command_type,
            payload=payload.payload,
        )

    except NotLeaderError as exc:
        raise HTTPException(
            status_code=status.HTTP_409_CONFLICT,
            detail={
                "detail": str(exc),
                "committed": False,
                "outcome_indeterminate": False,
                "leader_id": exc.leader_id,
                "term": exc.term,
            },
        ) from exc

    except NoQuorumError as exc:
        raise HTTPException(
            status_code=status.HTTP_503_SERVICE_UNAVAILABLE,
            detail={
                "detail": str(exc),
                "committed": False,
                "outcome_indeterminate": True,
                "leader_id": None,
                "term": exc.entry.term,
                "index": exc.entry.index,
            },
        ) from exc

    return RaftTestProposalResponse(
        committed=True,
        index=entry.index,
        term=entry.term,
        command_type=entry.command_type,
    )