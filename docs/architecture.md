
---

# Cluster Job Orchestrator: Design

## 1. Architecture

### 1.1 Layers

Dependencies point inward: `api` and `cli` call `services`, `services` use `domain` and depend on `ports`, and `infra` implements the ports. The domain imports no FastAPI, Ray, Docker, or SQL, so the scheduler and reconciler can be unit-tested with plain Python lists, and Ray could be swapped for plain HTTP without touching them.

```mermaid
flowchart TB
    CLI["jobctl CLI"] -->|HTTP| API["API: FastAPI routes"]

    subgraph services["services: use cases"]
        JS["JobService"]
        NS["NodeService"]
        CL["ControlLoop<br/>background thread"]
    end

    subgraph domain["domain: pure Python, no I/O"]
        DF["derive_job_state<br/>schedule<br/>plan"]
    end

    subgraph ports["ports: interfaces"]
        REPOS["JobRepo<br/>InstanceRepo<br/>NodeRepo"]
        AG["AgentGateway"]
    end

    subgraph infra["infra: adapters"]
        SQL["SqliteStore"]
        RAY["RayAgentGateway"]
    end

    API --> JS
    API --> NS
    JS --> DF
    NS --> DF
    CL --> DF
    JS --> REPOS
    NS --> REPOS
    CL --> REPOS
    CL --> AG
    SQL -. implements .-> REPOS
    RAY -. implements .-> AG
    RAY -->|Ray actor call| AGENT["AgentActor on each node<br/>DockerRuntime"]
    AGENT --> DOCKER["docker daemon"]
```

Suggested layout of the codebase (one repo, three entry points: `server`, `agent`, `jobctl`):

```
domain/                  pure Python, no I/O
  models.py              Job, JobSpec, Instance, Node
  states.py              enums + derive_job_state()
  scheduler.py           schedule(request, nodes, instances) -> node_id | Unschedulable(reason)
  reconciler.py          plan(jobs, instances, nodes) -> list[Action]

services/                use cases, depend on ports
  ports.py               JobRepo, NodeRepo, InstanceRepo, AgentGateway, Clock
  job_service.py         submit / scale / delete / list / get
  node_service.py        register / list
  control_loop.py        the single background loop

infra/
  sqlite_repos.py        implements the repos
  ray_gateway.py         server side: calls the agents
  agent/                 node side: agent actor + docker_runtime.py

api/                     FastAPI routes: validate, call a service, return JSON
cli/                     argparse/typer + httpx
common/schemas.py        Pydantic models shared by server, CLI, and agent
```

### 1.2 Processes at runtime

There are three kinds of processes: the CLI, the control plane, and one agent per worker node. The control plane is one process holding the web server, the control-loop thread, the SQLite file, and the Ray driver.

```mermaid
flowchart LR
    CLI["jobctl process"] -->|HTTP| UV

    subgraph CP["Control-plane process"]
        UV["uvicorn + FastAPI"]
        CL["ControlLoop thread"]
        DB[("SQLite file, WAL")]
        RD["Ray driver"]
        UV --> DB
        CL --> DB
        CL --> RD
    end

    subgraph N1["node-a"]
        A1["AgentActor"] --> DK1["docker"]
    end
    subgraph N2["node-b"]
        A2["AgentActor"] --> DK2["docker"]
    end

    RD -->|sync.remote| A1
    RD -->|sync.remote| A2
    A1 -.->|"HTTP PUT /v1/nodes/node-a"| UV
    A2 -.->|"HTTP PUT /v1/nodes/node-b"| UV
```

## 2. Data model

### 2.1 Entities

Job state and node allocation are not columns.

```mermaid
erDiagram
    JOB ||--o{ INSTANCE : has
    NODE |o--o{ INSTANCE : runs

    JOB {
        string id PK
        json spec
        bool deleting
        datetime created_at
    }
    INSTANCE {
        string id PK
        string job_id FK
        string node_id "nullable"
        string desired "run or stop"
        string state
        string container_id
        string message
    }
    NODE {
        string id PK
        int cpu_total
        int mem_total
        string state "ready or unreachable"
        int missed_syncs
        datetime last_seen
    }
```

`Instance.desired` (`run` or `stop`) is what makes scale-down and delete clean: mark the instance `stop`, wait for the agent to confirm it is gone, then remove the row.

### 2.2 Repositories and who writes them

| Repo | Methods | Written by |
|---|---|---|
| `JobRepo` | add, get, list, set_replicas, mark_deleting, remove | `JobService` (all but remove), `ControlLoop` (remove) |
| `InstanceRepo` | add, get, list (by job or node), update, remove | **`ControlLoop` only** |
| `NodeRepo` | upsert_capacity, get, list, record_sync_ok, record_miss, set_state | `NodeService` (capacity), `ControlLoop` (health) |

Other ports: `AgentGateway.sync(node_id, desired) -> observed` (raises `NodeUnreachable`), `Clock`, an ID generator, and `Store.transaction()` so the apply phase is atomic. Because API handlers also write job specs, use SQLite in WAL mode with a write lock.

---