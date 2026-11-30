#!/bin/fish
curl -X 'POST' \
  'http://localhost:8000/api/v0/jobs' \
  -H 'accept: */*' \
  -H 'Content-Type: application/json' \
  -d '{
  "job_name": "Sleep 10 seconds and greet",
  "docker_image_name": "test_image:latest",
  "command": [
    "/app/tests/fixtures/scripts/sleep_and_greet.fish"
  ],
  "desired_instances": 1,
  "resources": {
    "num_cpus": 1,
    "ram_gb": 1,
    "space_gb": 1
  }
}'