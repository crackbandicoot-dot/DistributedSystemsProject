# Raft Election and Peer RPC Contract

## Scope

`src/consensus/` implements Raft elections and heartbeats behind a transport-
independent interface. The FastAPI peer endpoints described below are the
required HTTP adapter contract; they are not mounted in the application yet.
Unit tests replace that adapter with an in-memory mock peer network.

This slice does **not** replicate log entries, advance `commit_index`, or apply
commands. A node reporting `leader` is the elected leader for its term, but
that status alone must not authorize job mutations. Do not connect application
writes or worker side effects until log replication and quorum commit exist.

## Using the election component

The public boundary is `LeadershipProtocol` from `consensus.contracts`.
`RaftElection` implements it and receives two injected ports:

- `RaftStore` loads persistent term/vote/log metadata and persists hard state.
- `PeerTransport` sends `request_vote` and `append_entries` RPCs to peer IDs.

Construct it in the application lifespan with concrete storage and HTTP
transport adapters:

```python
participant = RaftElection(
    config=RaftConfig(member_id="cp-a", peer_ids=("cp-b", "cp-c")),
    store=sqlite_raft_store,
    transport=http_peer_transport,
)
await participant.start()
try:
    status = participant.status()
    if status.role is RaftRole.LEADER:
        # Election status only; do not commit application writes yet.
        ...
finally:
    await participant.stop()
```

`start()` restores hard state and starts the election timer. On timeout, the
participant persists a self-vote, requests votes in parallel, and becomes
leader only with `floor(cluster_size / 2) + 1` votes including its own. A
higher-term response or heartbeat persists the new term and causes step-down.
Votes are persisted before a granted response is returned. `tick()` is exposed
for deterministic tests and controlled scheduling.

`require_leader()` raises `NotLeaderError` with the known leader ID and term
when this member is not currently elected. It is not a quorum-commit check.
The test store is in-memory only; term/vote do not yet survive process restart
until a durable `RaftStore` adapter is added.

## Internal peer endpoints to implement

All endpoints are internal control-plane RPCs, separate from the public job
API. Serve them under `/internal/raft`, use bounded timeouts, and restrict
access to authenticated cluster peers.

### `POST /internal/raft/request-vote`

Request:

```json
{
    "term": 7,
    "candidate_id": "cp-a",
    "last_log_index": 0,
    "last_log_term": 0
}
```

Response:

```json
{"term": 7, "vote_granted": true}
```

Delegate to `LeadershipProtocol.receive_request_vote`. Reject lower terms and
less up-to-date candidate logs. Grant at most one vote per term and persist
before responding. Invalid payloads return `422`; a denied vote is a normal
`200` with `vote_granted: false`.

### `POST /internal/raft/append-entries`

Request for an election heartbeat:

```json
{
    "term": 7,
    "leader_id": "cp-a",
    "prev_log_index": 0,
    "prev_log_term": 0,
    "entries": [],
    "leader_commit": 0
}
```

Response:

```json
{"term": 7, "success": true}
```

Delegate to `receive_append_entries`. This version supports only empty
`entries`; non-empty entries return `success: false` until log replication is
implemented. Reject a stale-term heartbeat. A valid heartbeat records the
leader and resets the election timeout.

### `GET /internal/raft/status`

Diagnostic response:

```json
{
    "member_id": "cp-a",
    "role": "leader",
    "current_term": 7,
    "leader_id": "cp-a"
}
```

Return `LeadershipProtocol.status()`. This is for diagnostics and health
checks, not a way to establish write authority.

## Test strategy before HTTP wiring

`tests/unit/test_raft_election.py` uses a mock store and mock peer network.
The transport routes RPCs directly to peer methods, replacing HTTP while
keeping terms, elections, and quorum behavior under test. Once the FastAPI
router exists, add separate ASGI contract tests for request validation,
response schemas, and delegation; keep election unit tests socket- and
Docker-free.

Membership is static in this slice. Dynamic membership, snapshots, log
replication, durable SQLite storage, and quorum commit remain future work.