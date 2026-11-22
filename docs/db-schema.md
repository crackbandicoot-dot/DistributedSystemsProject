```mermaid
erDiagram
    NODE {
        text id PK
        text state "unavailable, cleaning, available"
        json total
    }
    SUBMISSION {
        text id PK
        text image
        json command
        json request
        int desired "desired state"
    }
    INSTANCE {
        text id PK
        text submission_id FK
        text state "pending, running, completed, canceled"
        bool wanted "CHECK: pending implies wanted"
        json request
        int status "nullable"
        text stdout "nullable"
        text stderr "nullable"
    }
    RUN {
        text id PK "uuid, never reused"
        text instance_id FK "UNIQUE"
        text node_id FK "index"
    }
    SUBMISSION ||--o{ INSTANCE : has
    INSTANCE |o--o| RUN : "current run"
    NODE ||--o{ RUN : hosts
```

Indexes:
- `INSTANCE(id) WHERE state = 'pending'` (partial, for `Schedule`)
- `INSTANCE(submission_id, wanted)` (for `SetDesired`)
- `RUN(node_id)` (for `OnNodeDied`)

Derived, not stored:
- `used(node)` is the sum of `request` over its runs.
- The pending list is the partial index.
- The live set is the `RUN` table.