#!/usr/bin/env fish

set repo_root (path resolve (dirname (status filename))/../../..)
cd $repo_root

set -q API_BASE_URL; or set API_BASE_URL http://localhost:8000/api/v0
if not curl --silent --show-error --fail "$API_BASE_URL/jobs" >/dev/null
    echo "API is not reachable at $API_BASE_URL; start Docker Compose first." >&2
    exit 1
end

if test -x .venv/bin/python
    set python .venv/bin/python
else
    set python python3
end

set -lx API_BASE_URL $API_BASE_URL
$python -m pytest -q tests/api $argv