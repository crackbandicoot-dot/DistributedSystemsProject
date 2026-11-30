import os

import httpx
import pytest


@pytest.fixture(scope="session")
def api_client():
    base_url = os.environ.get("API_BASE_URL", "http://localhost:8000/api/v0")
    with httpx.Client(base_url=base_url, timeout=5.0) as client:
        yield client