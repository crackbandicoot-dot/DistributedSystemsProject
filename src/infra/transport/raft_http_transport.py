"""HTTP transport for Raft peer-to-peer RPCs with DNS caching and per-peer backoff."""

from __future__ import annotations

import asyncio
import ipaddress
import socket
import time
from collections.abc import Mapping
from dataclasses import dataclass
from urllib.parse import urlsplit

import httpx
from pydantic import ValidationError

from consensus.contracts import (
    AppendEntriesRequest,
    AppendEntriesResponse,
    PeerTransport,
    PeerTransportError,
    VoteRequest,
    VoteResponse,
)


@dataclass(slots=True)
class _DnsEntry:
    ip: str
    expires_at: float


class HttpPeerTransport(PeerTransport):
    def __init__(
        self,
        peer_urls: Mapping[str, str],
        *,
        timeout: float = 0.2,
        dns_ttl: float = 15.0,
        backoff_base: float = 0.15,
        backoff_max: float = 0.5,
    ) -> None:
        self._peer_urls = {k: v.rstrip("/") for k, v in peer_urls.items()}
        self._timeout = httpx.Timeout(
            max(timeout, 0.5),
            connect=max(timeout, 0.5),
        )
        self._clients: dict[str, httpx.AsyncClient] = {}

        # DNS cache (single-flight per host)
        self._dns_ttl = dns_ttl
        self._dns_cache: dict[str, _DnsEntry] = {}
        self._dns_locks: dict[str, asyncio.Lock] = {}

        # Per-peer exponential backoff
        self._backoff_base = backoff_base
        self._backoff_max = backoff_max
        self._failures: dict[str, int] = {}
        self._cooldown_until: dict[str, float] = {}

    def _client_for(self, peer_id: str) -> httpx.AsyncClient:
        client = self._clients.get(peer_id)
        if client is None:
            client = httpx.AsyncClient(timeout=self._timeout)
            self._clients[peer_id] = client
        return client

    async def _reset_client(self, peer_id: str) -> None:
        client = self._clients.pop(peer_id, None)
        if client is not None:
            await client.aclose()

    async def close(self) -> None:
        clients = list(self._clients.values())
        self._clients.clear()
        for client in clients:
            await client.aclose()

    def _record_success(self, peer_id: str) -> None:
        self._failures.pop(peer_id, None)
        self._cooldown_until.pop(peer_id, None)

    def _record_failure(self, peer_id: str) -> None:
        failures = self._failures.get(peer_id, 0) + 1
        self._failures[peer_id] = failures
        delay = min(
            self._backoff_base * (2 ** (failures - 1)),
            self._backoff_max,
        )
        self._cooldown_until[peer_id] = time.monotonic() + delay

    def _invalidate_dns(self, host: str) -> None:
        self._dns_cache.pop(host, None)

    @staticmethod
    def _is_ip_literal(host: str) -> bool:
        try:
            ipaddress.ip_address(host)
            return True
        except ValueError:
            return False

    async def _resolve_host(self, host: str, port: int) -> str:
        if self._is_ip_literal(host):
            return host

        now = time.monotonic()
        cached = self._dns_cache.get(host)
        if cached is not None and now < cached.expires_at:
            return cached.ip

        lock = self._dns_locks.setdefault(host, asyncio.Lock())
        async with lock:
            now = time.monotonic()
            cached = self._dns_cache.get(host)
            if cached is not None and now < cached.expires_at:
                return cached.ip

            dns_timeout = min(float(self._timeout.connect or 0.5), 0.4)
            try:
                infos = await asyncio.wait_for(
                    asyncio.to_thread(
                        socket.getaddrinfo,
                        host,
                        port,
                        socket.AF_INET,
                        socket.SOCK_STREAM,
                    ),
                    timeout=dns_timeout,
                )
                ip = infos[0][4][0]
                self._dns_cache[host] = _DnsEntry(
                    ip=ip,
                    expires_at=time.monotonic() + self._dns_ttl,
                )
                return ip
            except (OSError, asyncio.TimeoutError):
                if cached is not None:
                    return cached.ip
                raise

    async def _build_request_target(
        self,
        peer_id: str,
        endpoint: str,
    ) -> tuple[str, str | None, dict[str, str]]:
        try:
            base_url = self._peer_urls[peer_id]
        except KeyError as exc:
            raise PeerTransportError(f"Unknown Raft peer: {peer_id}") from exc

        parts = urlsplit(base_url)
        host = parts.hostname
        if not host:
            return f"{base_url}/raft/{endpoint}", None, {}

        port = parts.port or (443 if parts.scheme == "https" else 80)
        ip = await self._resolve_host(host, port)

        netloc = f"{ip}:{port}" if parts.port else ip
        url = f"{parts.scheme}://{netloc}{parts.path}/raft/{endpoint}"
        headers = {"Host": parts.netloc} if ip != host else {}
        return url, host, headers

    async def _post_rpc(
        self,
        peer_id: str,
        endpoint: str,
        rpc_name: str,
        payload: dict,
    ) -> dict:
        if peer_id not in self._peer_urls:
            raise PeerTransportError(f"Unknown Raft peer: {peer_id}")

        remaining = self._cooldown_until.get(peer_id, 0.0) - time.monotonic()
        if remaining > 0:
            raise PeerTransportError(
                f"{rpc_name} RPC to {peer_id} skipped (backoff {remaining:.2f}s)"
            )

        host: str | None = None
        try:
            url, host, headers = await self._build_request_target(peer_id, endpoint)
            response = await self._client_for(peer_id).post(
                url,
                json=payload,
                headers=headers,
            )
            response.raise_for_status()
            data = response.json()
            self._record_success(peer_id)
            return data
        except (OSError, httpx.ConnectError, httpx.ConnectTimeout) as exc:
            if host is not None:
                self._invalidate_dns(host)
            await self._reset_client(peer_id)
            self._record_failure(peer_id)
            raise PeerTransportError(
                f"{rpc_name} RPC to {peer_id} failed"
            ) from exc
        except (httpx.HTTPError, ValueError) as exc:
            raise PeerTransportError(
                f"{rpc_name} RPC to {peer_id} failed"
            ) from exc

    async def request_vote(
        self,
        peer_id: str,
        request: VoteRequest,
    ) -> VoteResponse:
        try:
            data = await self._post_rpc(
                peer_id,
                "request-vote",
                "RequestVote",
                request.model_dump(mode="json"),
            )
            return VoteResponse.model_validate(data)
        except ValidationError as exc:
            raise PeerTransportError(
                f"RequestVote RPC to {peer_id} failed"
            ) from exc

    async def append_entries(
        self,
        peer_id: str,
        request: AppendEntriesRequest,
    ) -> AppendEntriesResponse:
        try:
            data = await self._post_rpc(
                peer_id,
                "append-entries",
                "AppendEntries",
                request.model_dump(mode="json"),
            )
            return AppendEntriesResponse.model_validate(data)
        except ValidationError as exc:
            raise PeerTransportError(
                f"AppendEntries RPC to {peer_id} failed"
            ) from exc