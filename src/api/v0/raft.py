
from fastapi import APIRouter, HTTPException, Request, status

from consensus.contracts import (
    AppendEntriesRequest,
    AppendEntriesResponse,
    VoteRequest,
    VoteResponse,
)


raft_router = APIRouter(
    prefix="/raft",
    tags=["raft"],
)


def get_raft_participant(request: Request):
    """Return the local Raft participant or fail if Raft is disabled."""
    raft = getattr(request.app.state, "raft", None)

    if raft is None:
        raise HTTPException(
            status_code=status.HTTP_503_SERVICE_UNAVAILABLE,
            detail="Raft participant is not enabled",
        )

    return raft


@raft_router.post(
    "/request-vote",
    response_model=VoteResponse,
)
async def request_vote(
    payload: VoteRequest,
    request: Request,
) -> VoteResponse:
    """Handle a RequestVote RPC from another Raft member."""
    raft = get_raft_participant(request)

    return await raft.receive_request_vote(payload)


@raft_router.post(
    "/append-entries",
    response_model=AppendEntriesResponse,
    response_model_exclude_none=True,
)
async def append_entries(
    payload: AppendEntriesRequest,
    request: Request,
) -> AppendEntriesResponse:
    """Handle an AppendEntries RPC from another Raft member."""
    raft = get_raft_participant(request)

    return await raft.receive_append_entries(payload)
