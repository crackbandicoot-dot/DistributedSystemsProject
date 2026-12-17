"""Functions that call the API. The only module that talks to the network."""
import os
import time
from datetime import datetime, timezone
from email.utils import parsedate_to_datetime
from typing import Any

import httpx
from pydantic import TypeAdapter

#from core.dtos.instances import Instance

from core.dtos.jobs import Job, JobSubmission, UpdatedDesiredInstances
from core.dtos.nodes import Node

# Include the router prefix here if main.py mounts one (e.g. http://localhost:8000/v0)
BASE_URL = os.environ.get("JOBCTL_API_URL", "http://localhost:8000/api/v0").rstrip("/")
DEFAULT_TIMEOUT = 10.0
MAX_503_RETRIES = int(os.environ.get("JOBCTL_503_RETRIES", "2"))
MAX_RETRY_WAIT = 30.0

# Job and Instance are stdlib dataclasses, so they need a TypeAdapter to be validated.
_job = TypeAdapter(Job)
_jobs = TypeAdapter(list[Job])
_nodes = TypeAdapter(list[Node])


class ApiError(Exception):
    """Raised when the API returns an error or cannot be reached."""

    def __init__(
        self,
        message: str,
        *,
        status_code: int | None = None,
        detail: str | None = None,
        retry_after: float | None = None,
    ) -> None:
        super().__init__(message)
        self.status_code = status_code
        self.detail = detail
        self.retry_after = retry_after


class ServerBusy(ApiError):
    """503 after retries were exhausted. ``retry_after`` is the server's hint, in seconds."""


def _parse_retry_after(value: str | None) -> float | None:
    """Retry-After may be seconds ('10') or an HTTP-date. Return seconds, clamped >= 0."""
    if not value:
        return None
    try:
        return max(0.0, float(value))
    except ValueError:
        pass
    try:
        when = parsedate_to_datetime(value)
    except (TypeError, ValueError):
        return None
    if when is None:
        return None
    if when.tzinfo is None:
        when = when.replace(tzinfo=timezone.utc)
    return max(0.0, (when - datetime.now(timezone.utc)).total_seconds())


def _format_validation_item(item: Any) -> str:
    """One entry of a FastAPI 422 'detail' list -> 'command: some message'."""
    if not isinstance(item, dict):
        return str(item)
    loc = ".".join(str(p) for p in item.get("loc", ()) if p != "body")
    msg = str(item.get("msg", "invalid value")).removeprefix("Value error, ")
    return f"{loc}: {msg}" if loc else msg


def _extract_detail(response: httpx.Response) -> str:
    """FastAPI errors look like {"detail": "..."} or {"detail": [{...}]} for 422."""
    try:
        payload = response.json()
    except ValueError:
        return response.text or response.reason_phrase
    if isinstance(payload, dict) and "detail" in payload:
        detail = payload["detail"]
        if isinstance(detail, list):
            return "; ".join(_format_validation_item(i) for i in detail)
        return str(detail)
    return response.text or response.reason_phrase


def _call(method: str, path: str, body: Any = None) -> Any:
    """Send a JSON request, retry on 503, and return the decoded JSON response."""
    url = BASE_URL + path
    attempt = 0
    with httpx.Client(timeout=DEFAULT_TIMEOUT) as client:
        while True:
            try:
                response = client.request(
                    method,
                    url,
                    json=body if body is not None else None,
                )
            except httpx.TimeoutException as e:
                raise ApiError(f"timed out after {DEFAULT_TIMEOUT:g}s calling {url}") from e
            except httpx.RequestError as e:
                raise ApiError(f"cannot reach {BASE_URL}: {e}") from e

            # Transparent retry on 503, honouring Retry-After when present.
            if response.status_code == 503 and attempt < MAX_503_RETRIES:
                retry_after = _parse_retry_after(response.headers.get("Retry-After"))
                delay = retry_after if retry_after is not None else 2.0 ** attempt
                time.sleep(min(delay, MAX_RETRY_WAIT))
                attempt += 1
                continue

            if response.is_error:
                detail = _extract_detail(response)
                retry_after = _parse_retry_after(response.headers.get("Retry-After"))
                message = f"{response.status_code}: {detail}"
                if retry_after is not None:
                    message += f" (server suggests retrying in {retry_after:g}s)"
                exc_cls = ServerBusy if response.status_code == 503 else ApiError
                raise exc_cls(
                    message,
                    status_code=response.status_code,
                    detail=detail,
                    retry_after=retry_after,
                )

            if not response.content:
                return None
            return response.json()


def submit_job(submission: JobSubmission) -> str:
    """Returns the new job id."""
    return _call("POST", "/jobs", submission.model_dump(mode="json"))


def list_jobs() -> list[Job]:
    return _jobs.validate_python(_call("GET", "/jobs"))


def get_job(job_id: str) -> Job:
    return _job.validate_python(_call("GET", f"/jobs/{job_id}"))


def scale_job(job_id: str, desired: UpdatedDesiredInstances) -> None:
    _call("PATCH", f"/jobs/{job_id}", desired.model_dump())


def list_nodes() -> list[Node]:
    return _nodes.validate_python(_call("GET", "/nodes"))