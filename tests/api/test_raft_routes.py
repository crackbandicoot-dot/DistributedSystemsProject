
from fastapi import FastAPI
from httpx import ASGITransport, AsyncClient
import pytest

from api.v0.raft import raft_router
from consensus.contracts import (
    AppendEntriesRequest,
    AppendEntriesResponse,
    VoteRequest,
    VoteResponse,
)


class StubRaft:
    """Fake Raft participant for endpoint tests."""

    def __init__(self):
        self.vote_request = None
        self.append_request = None

    async def receive_request_vote(
        self,
        request: VoteRequest,
    ) -> VoteResponse:
        self.vote_request = request

        return VoteResponse(
            term=request.term,
            vote_granted=True,
        )

    async def receive_append_entries(
        self,
        request: AppendEntriesRequest,
    ) -> AppendEntriesResponse:
        self.append_request = request

        return AppendEntriesResponse(
            term=request.term,
            success=True,
        )


@pytest.fixture
def app():
    application = FastAPI()
    application.include_router(raft_router)
    return application


@pytest.mark.asyncio
async def test_request_vote(app):
    participant = StubRaft()
    app.state.raft = participant

    async with AsyncClient(
        transport=ASGITransport(app=app),
        base_url="http://test",
    ) as client:
        response = await client.post(
            "/raft/request-vote",
            json={
                "term": 4,
                "candidate_id": "cp-a",
                "last_log_index": 0,
                "last_log_term": 0,
            },
        )

    
    assert response.status_code == 200

    assert response.json() == {
        "term": 4,
        "vote_granted": True,
    }

    assert participant.vote_request == VoteRequest(
        term=4,
        candidate_id="cp-a",
        last_log_index=0,
        last_log_term=0,
    )


@pytest.mark.asyncio
async def test_append_entries(app):
    participant = StubRaft()
    app.state.raft = participant

    async with AsyncClient(
        transport=ASGITransport(app=app),
        base_url="http://test",
    ) as client:
        response = await client.post(
            "/raft/append-entries",
            json={
                "term": 4,
                "leader_id": "cp-a",
                "prev_log_index": 0,
                "prev_log_term": 0,
                "entries": [],
                "leader_commit": 0,
            },
        )

    print(response.json())
    
    assert response.status_code == 200

    print(response.json())

    assert response.json() == {
        "term": 4,
        "success": True,
    }

    print(response.json())

    assert participant.append_request == AppendEntriesRequest(
        term=4,
        leader_id="cp-a",
        prev_log_index=0,
        prev_log_term=0,
        entries=[],
        leader_commit=0,
    )


@pytest.mark.asyncio
async def test_invalid_request_vote_returns_422(app):
    app.state.raft = StubRaft()

    async with AsyncClient(
        transport=ASGITransport(app=app),
        base_url="http://test",
    ) as client:
        response = await client.post(
            "/raft/request-vote",
            json={
                "term": "invalid",
            },
        )

    assert response.status_code == 422


@pytest.mark.asyncio
async def test_raft_disabled_returns_503(app):
    app.state.raft = None

    async with AsyncClient(
        transport=ASGITransport(app=app),
        base_url="http://test",
    ) as client:
        response = await client.post(
            "/raft/request-vote",
            json={
                "term": 4,
                "candidate_id": "cp-a",
                "last_log_index": 0,
                "last_log_term": 0,
            },
        )

    assert response.status_code == 503
