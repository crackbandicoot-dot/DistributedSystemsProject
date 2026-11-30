def valid_submission() -> dict:
    return {
        "docker_image_name": "test_image:latest",
        "command": ["/app/tests/fixtures/scripts/sleep_and_greet.fish"],
        "desired_instances": 1,
        "resources": {"CPU_MILICORES": 1000, "RAM_BYTES": 1_073_741_824},
    }


def test_list_jobs_returns_stub_job(api_client) -> None:
    response = api_client.get("/jobs")

    assert response.status_code == 200
    jobs = response.json()
    assert len(jobs) == 1
    assert jobs[0]["instances"][0]["job_id"] == "job-id-1234"


def test_get_existing_stub_job(api_client) -> None:
    response = api_client.get("/jobs/job-id-1234")

    assert response.status_code == 200
    assert response.json()["pending"] == 1


def test_get_unknown_job_returns_404(api_client) -> None:
    response = api_client.get("/jobs/unknown")

    assert response.status_code == 404
    assert response.json()["detail"] == "Job unknown not found"


def test_submit_valid_job_is_currently_rejected_as_busy(api_client) -> None:
    response = api_client.post("/jobs", json=valid_submission())

    assert response.status_code == 503, response.text
    assert response.headers["retry-after"] == "10"


def test_submit_invalid_job_returns_422_before_busy_check(api_client) -> None:
    response = api_client.post("/jobs", json={"docker_image_name": ""})

    assert response.status_code == 422


def test_scale_existing_stub_job_is_currently_rejected_as_busy(api_client) -> None:
    response = api_client.patch("/jobs/job-id-1234", json={"desired_instances": 2})

    assert response.status_code == 503


def test_scale_unknown_job_returns_404(api_client) -> None:
    response = api_client.patch("/jobs/unknown", json={"desired_instances": 2})

    assert response.status_code == 404