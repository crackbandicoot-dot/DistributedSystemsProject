
"""HTTP transport for Raft peer-to-peer RPCs."""

from __future__ import annotations

from collections.abc import Mapping

import httpx
from pydantic import ValidationError

from consensus.contracts import (
    AppendEntriesRequest,
    AppendEntriesResponse,
    PeerTransport,
    VoteRequest,
    VoteResponse,
)


class PeerTransportError(RuntimeError):
    """Raised when a Raft peer RPC fails."""


class HttpPeerTransport(PeerTransport):
    def __init__(
        self,
        peer_urls: Mapping[str, str],
        *,
        timeout: float = 0.2,
    ) -> None:
        self._peer_urls = dict(peer_urls)

        self._client = httpx.AsyncClient(
            timeout=httpx.Timeout(
                timeout,
                connect=min(timeout, 2.0),
            )
        )

    def _url(
        self,
        peer_id: str,
        endpoint: str,
    ) -> str:
        try:
            base_url = self._peer_urls[peer_id]
        except KeyError as exc:
            raise PeerTransportError(
                f"Unknown Raft peer: {peer_id}"
            ) from exc

        return f"{base_url.rstrip('/')}/raft/{endpoint}"

    async def request_vote(
        self,
        peer_id: str,
        request: VoteRequest,
    ) -> VoteResponse:
        try:
            response = await self._client.post(
                self._url(peer_id, "request-vote"),
                json=request.model_dump(mode="json"),
            )

            response.raise_for_status()

            return VoteResponse.model_validate(
                response.json()
            )

        except (httpx.HTTPError, ValueError, ValidationError) as exc:
            raise PeerTransportError(
                f"RequestVote RPC to {peer_id} failed"
            ) from exc

    async def append_entries(
        self,
        peer_id: str,
        request: AppendEntriesRequest,
    ) -> AppendEntriesResponse:
        try:
            response = await self._client.post(
                self._url(peer_id, "append-entries"),
                json=request.model_dump(mode="json"),
            )

            response.raise_for_status()

            return AppendEntriesResponse.model_validate(
                response.json()
            )

        except (httpx.HTTPError, ValueError, ValidationError) as exc:
            raise PeerTransportError(
                f"AppendEntries RPC to {peer_id} failed"
            ) from exc

    async def close(self) -> None:
        await self._client.aclose()
