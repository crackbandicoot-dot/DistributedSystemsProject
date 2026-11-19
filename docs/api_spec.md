# HTTP API SPEC

Use a plain JSON-over-HTTP API served by FastAPI, with two kinds of clients: `jobctl` (users) and worker agents (nodes). The agents pull. Each agent repeatedly calls one `sync` endpoint that acts as heartbeat, status report, and work assignment. The HTTP handlers only read and write the database. Scheduling and reconciliation happen in background loops, never inside a request.

## Design principles

1. **Handlers only record intent.** `POST /jobs` inserts a row and returns. It doesn't call the scheduler or Docker, which keeps the API layer thin and makes the reconciler the only thing that acts.
2. **Spec vs. status.** Every resource separates what the user asked for (`spec`) from what is true (`status`). This is the desired/observed split from your orientation.
3. **Level-triggered sync.** The agent reports everything it is running, and the server replies with everything the agent should be running. There are no "start X" or "stop Y" commands, so a lost request just gets fixed by the next sync.
4. **Numbers on the wire, humans in the CLI.** The CLI parses `256Mi` into bytes before sending. The API only accepts integers.
5. **Job state is computed, not stored.** `running`, `degraded`, and the rest are derived from instance rows on every read, so they can't drift.

## User API (used by `jobctl`)

| CLI command | HTTP | Success | Notes |
|---|---|---|---|
| `submit` | `POST /v1/jobs` | 201 + `{"id": "j-7f3a9c"}` | Body is the spec |
| `list` | `GET /v1/jobs` | 200 | Spec and status, no instances |
| `status` | `GET /v1/jobs/{id}` | 200 | Includes the instances list |
| `scale` | `PATCH /v1/jobs/{id}` | 200 | Body `{"replicas": N}`; sets an absolute value, so it's idempotent |
| `delete` | `DELETE /v1/jobs/{id}` | 202 | Asynchronous (see below) |
| `nodes` | `GET /v1/nodes` | 200 | Includes allocated and total resources |

`DELETE` returns 202 because stopping containers takes time. It marks the job `deleting`, the reconciler stops the instances, and then the row is removed. That gives you a clean demo of desired state (gone) versus observed state (still stopping).

Job JSON, with the spec/status split:

```json
{
  "id": "j-7f3a9c",
  "spec": {
    "image": "nginx:1.27",
    "command": [],
    "replicas": 3,
    "cpu_millicores": 500,
    "memory_bytes": 268435456,
    "node": null
  },
  "status": { "state": "degraded", "running": 2, "pending": 1 },
  "instances": [
    {"id": "i-81c2", "node": "node-a", "state": "running", "container_id": "9e12...", "message": ""},
    {"id": "i-5b0e", "node": null, "state": "pending", "container_id": null,
     "message": "insufficient cpu on node-b"}
  ]
}
```

## Agent API (used by worker agents on the second stage of the project)

**Register:** `PUT /v1/nodes/{node_id}` with `{"cpu_millicores": 4000, "memory_bytes": 8589934592}`.
- The agent picks its own stable ID (e.g. `node-a`) from its config.
- Using `PUT` makes re-registration after an agent restart idempotent.
- Stable, readable IDs are also what makes `--node node-a` usable.

**Sync:** `POST /v1/nodes/{node_id}/sync`

Request, the agent's full observed state:
```json
{"instances": [
  {"id": "i-81c2", "state": "running", "container_id": "9e12...", "message": ""},
  {"id": "i-77aa", "state": "failed", "container_id": null, "message": "pull access denied"}
]}
```

Response, the full list of what should be running on this node:
```json
{"heartbeat_interval_s": 5,
 "instances": [
  {"id": "i-81c2", "job_id": "j-7f3a9c", "image": "nginx:1.27",
   "command": [], "cpu_millicores": 500, "memory_bytes": 268435456}
]}
```

The agent's loop is a plain diff:
- Anything in the response that isn't running locally gets started.
- Any local container carrying your orchestrator label that isn't in the response gets stopped and removed.

Label every container with its instance ID (e.g. `orch.instance=i-81c2`). That lets the agent find its containers after a restart and clean up orphans.

If a sync returns 404 (the server doesn't know the node), the agent re-registers.