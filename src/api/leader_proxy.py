import httpx
from fastapi import Request
from fastapi.responses import JSONResponse, Response

FORWARDED = "x-forwarded-by-follower"


def _unavailable() -> JSONResponse:
    return JSONResponse({"detail": "no leader available, retry"}, 503, headers={"Retry-After": "2"})


async def forward_to_leader(request: Request, call_next):
    path = request.url.path
    # Heartbeats are handled by every head, so they are never forwarded
    if not path.startswith("/api/v0") or path.startswith("/api/v0/cluster"):
        return await call_next(request)

    state = request.app.state
    if await state.replica.ready():
        return await call_next(request)

    url = state.peer_urls.get(state.raft.status().leader_id)
    if url is None or FORWARDED in request.headers:
        return _unavailable()
    try:
        response = await state.proxy_client.request(
            request.method,
            url.rstrip("/") + path,
            params=request.url.query,
            content=await request.body(),
            headers={"content-type": request.headers.get("content-type", "application/json"), FORWARDED: "1"},
        )
    except httpx.ConnectError:
        return _unavailable()
    except httpx.HTTPError:
        return JSONResponse({"detail": "leader did not answer, outcome unknown"}, 504)
    return Response(response.content, response.status_code, media_type=response.headers.get("content-type"))