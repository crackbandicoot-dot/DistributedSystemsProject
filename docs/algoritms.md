
---

# Instance scheduler: states and algorithms

 Instances move through four states (pending, running, completed, canceled). Nodes move through three states (unavailable, cleaning, available). Every Δ the head runs `Tick()`, which calls `Reconcile()` (check every node and call the handlers below) and then `Schedule()` (place what fits). Cleaning a node,killing a run and starting a run are asynchronous and idempotent operations: the head asks a node checks on it in later rounds. Reports from nodes are addressed to **run ids**; a report whose run id is not in the live set is dropped. Instances may optionally be pinned to one node. Section 4 checks every handler against every state, and Section 5 argues that any 2 worker failures are tolerated.

## 1. Model

- **Node** $n$: `state` $\in \{\text{unavailable}, \text{cleaning}, \text{available}\}$, `total`, `used` (resource vectors).
- **Submission** $S$: `request`, `pinned` (a node, or `none`), `instances`.
- **Instance** $i$: `state` $\in \{\text{pending}, \text{running}, \text{completed}, \text{canceled}\}$, `wanted`, `run`, `request`, `pinned`, `status`, `stdout`, `stderr`. Output fields are set once, in `OnFinished`.
- **Run** $r$: `id` (fresh, never reused), `instance`, `node`. The **live set** is $\{\, i.\text{run} \mid i.\text{run} \neq \text{none} \,\}$, indexed by `id`. Runs are created only by `Place` and removed when they end (finish or node death).
- **Placement:** $\text{allows}(i,n) = i.\text{pinned} = \text{none} \vee i.\text{pinned} = n$. An instance fits on $n$ when $n$ is `available`, $\text{used}(n) + i.\text{request} \le n.\text{total}$, and $\text{allows}(i,n)$.
- `wanted = false` on a running instance means a kill was sent but the run has not ended yet.
- The pending list is not stored; it is the set of instances with `state = pending`. Cancelling a submission is $\text{SetDesired}(S,0)$.
- A new node is registered `unavailable` and enters through the same path as a dead node coming back.
- **Reconciliation loop.** Every Δ the head runs `Tick()`. A tick has two phases, always in this order: `Reconcile()` observes each node and calls the handlers (`OnNodeDied`, `OnNodeJoined`, `OnNodeReady`, `OnFinished`), then `Schedule()` places pending instances. Handlers only change state. They never place anything. The handlers are the "events" of the model; `Reconcile` decides which one to call.
- **Asynchronous cleaning.** Cleaning is not a blocking operation. `OnNodeJoined` sends the cleanup request and returns. The node cleans in the background, for as long as it needs, and the head keeps running ticks meanwhile. The node stays in `cleaning` until some later `Reconcile` observes that it holds no processes. Nothing on the head waits for a cleanup to finish.

## 2. State machines

### 2.1 Instance

```mermaid
stateDiagram-v2
    direction LR

    classDef pendingRunning fill:#f0f1ff,stroke:#9799f8,stroke-width:1.5px,color:#2a2a75,rx:8px,ry:8px
    classDef completedCanceled fill:#e8f8f0,stroke:#66b2a3,stroke-width:1.5px,color:#116955,rx:8px,ry:8px

    [*] --> pending : SetDesired

    pending --> running : Place
    running --> pending : OnNodeDied, wanted
    running --> completed : OnFinished
    running --> canceled : OnNodeDied, not wanted
    pending --> canceled : Unwant

    class pending pendingRunning
    class running pendingRunning
    class completed completedCanceled
    class canceled completedCanceled
```

Completed and canceled are terminal. Cancelling a running instance (`Unwant`) is not a transition: it sets `wanted = false` and sends a kill, and the state changes later through `OnFinished` (real status) or `OnNodeDied` (canceled).

### 2.2 Node

```mermaid
stateDiagram-v2
    direction LR

    classDef pendingRunning fill:#f0f1ff,stroke:#9799f8,stroke-width:1.5px,color:#2a2a75,rx:8px,ry:8px
    classDef completedCanceled fill:#e8f8f0,stroke:#66b2a3,stroke-width:1.5px,color:#116955,rx:8px,ry:8px

    [*] --> unavailable : node registered

    unavailable --> cleaning : OnNodeJoined (cleanup requested, runs async on the node)
    cleaning --> available : OnNodeReady (a later round sees no processes)
    available --> unavailable : OnNodeDied
    cleaning --> unavailable : OnNodeDied

    class unavailable pendingRunning
    class cleaning pendingRunning
    class available completedCanceled
```

`cleaning` is the quarantine, and it is asynchronous. The cleanup request is sent when the node enters `cleaning`; the cleanup itself happens on the node, at its own pace. A round that sees the node still holding processes changes nothing. A dead node is not schedulable again until one round sees it reachable and requests cleanup, and some later round sees it holding no processes. If a cleaning node stops answering, it goes back to `unavailable` and the handshake starts over.

## 3. Pseudocode

Conventions: `←` is assignment, indentation shows the body of a block, and each block restarts its line numbers.

### Tick

What it does: the periodic entry point, run every Δ. It brings the head's state in line with the nodes, then places what it can.

$$
\begin{array}{rl}
1 & \textbf{Tick}(): \\
2 & \quad \text{Reconcile}() \\
3 & \quad \text{Schedule}()
\end{array}
$$

- **Line 2:** Observe and handle. State changes only.
- **Line 3:** The only place `Schedule` is called. It runs after every handler of the tick, so it sees the state as `Reconcile` left it: freed capacity, nodes that just became available, requeued instances, and instances created by `SetDesired` since the last tick.

### Reconcile

What it does: observes each node and calls the handler that matches what it sees. It never places anything.

$$
\begin{array}{rl}
1 & \textbf{Reconcile}(): \\
2 & \quad \textbf{for each node } n \textbf{ do} \\
3 & \quad\quad \textbf{if } n \text{ is not reachable} \textbf{ then} \\
4 & \quad\quad\quad \textbf{if } n.state \neq unavailable \textbf{ then } \text{OnNodeDied}(n) \\
5 & \quad\quad \textbf{else if } n.state = unavailable \textbf{ then} \\
6 & \quad\quad\quad \text{OnNodeJoined}(n) \\
7 & \quad\quad \textbf{else if } n.state = cleaning \textbf{ then} \\
8 & \quad\quad\quad \textbf{if } n \text{ reports it holds no processes} \textbf{ then } \text{OnNodeReady}(n) \\
9 & \quad\quad \textbf{else} \\
10 & \quad\quad\quad \textbf{for each } f \textbf{ in the finished runs that } n \text{ reports} \textbf{ do} \\
11 & \quad\quad\quad\quad \text{OnFinished}(f.id, f.status, f.stdout, f.stderr)
\end{array}
$$

- **Lines 3 to 4:** A node that fails the reachability check while `available` or `cleaning` is declared dead. A node already `unavailable` is left alone.
- **Lines 5 to 6:** An unavailable node that is reachable is starting or coming back, so the cleanup request is sent. This line only starts the cleanup; it does not wait for it.
- **Lines 7 to 8:** Cleaning is asynchronous, so a cleaning node is simply observed each tick. If it still holds processes, nothing happens on this tick and it is checked again on the next. When a tick sees it empty, it becomes available. This is the "how they cleaned" check. It always happens on a later tick than `OnNodeJoined`, because the first tick only requests the cleanup.
- **Lines 9 to 11:** An available node's finished runs are fed to `OnFinished`. Reports for runs that are no longer live are dropped there.

### SetDesired

$$
\begin{array}{rl}
1 & \textbf{SetDesired}(S, k): \\
2 & \quad current \leftarrow \text{number of instances in } S \text{ with } wanted = true \\
3 & \quad \textbf{if } current < k \textbf{ then} \\
4 & \quad\quad \textbf{repeat } k - current \textbf{ times} \\
5 & \quad\quad\quad i \leftarrow \text{new instance of } S \text{ with } request = S.request,\ pinned = S.pinned,\ run = none \\
6 & \quad\quad\quad i.state \leftarrow pending \\
7 & \quad\quad\quad i.wanted \leftarrow true \\
8 & \quad \textbf{else if } current > k \textbf{ then} \\
9 & \quad\quad victims \leftarrow \text{wanted instances of } S \text{ in state pending or running, pending first} \\
10 & \quad\quad \textbf{for each } i \textbf{ in the first } \min(current - k, |victims|) \text{ of } victims \textbf{ do} \\
11 & \quad\quad\quad \text{Unwant}(i)
\end{array}
$$

Completed instances count as wanted (batch semantics), so a finished instance is not replaced. The `min` is needed because completed instances cannot be unwanted. New instances wait as pending until the next tick's `Schedule`.

### Unwant

$$
\begin{array}{rl}
1 & \textbf{Unwant}(i): \\
2 & \quad i.wanted \leftarrow false \\
3 & \quad \textbf{if } i.state = pending \textbf{ then} \\
4 & \quad\quad i.state \leftarrow canceled \\
5 & \quad \textbf{else if } i.state = running \textbf{ then} \\
6 & \quad\quad \text{SendKill}(i.run.node, i.run.id)
\end{array}
$$

A running instance keeps its run, resources and state until the node reports back or dies.

### Schedule

What it does: tries to place pending instances. It is called once per tick, after `Reconcile`, and it is best effort: whatever it cannot place stays pending for the next tick.

$$
\begin{array}{rl}
1 & \textbf{Schedule}(): \\
2 & \quad \textbf{for each } i \textbf{ in the pending list, in policy order do} \\
3 & \quad\quad \textbf{atomically} \\
4 & \quad\quad\quad n \leftarrow \text{best available node, by the scoring policy, with } \text{used}(n) + i.request \le n.total \text{ and } \text{allows}(i, n) \\
5 & \quad\quad\quad \textbf{if } n \text{ exists then } \text{Place}(i, n)
\end{array}
$$

- **Lines 3 to 5:** The conditions for placing an instance on a node (node `available`, instance `pending`, enough free resources, `allows`) are checked and acted on as one atomic step. Nothing else (no handler, no API call, no other tick) runs between the check at line 4 and the `Place` at line 5. So a condition that was true when checked is still true when `Place` runs. This is what makes I4 hold.
- **Line 5:** An instance that fits nowhere is skipped and stays pending. It does not block the ones behind it. Skipping is not an error and not a failure: the instance is simply tried again by the next tick's `Schedule`. This can starve large instances, which is a policy question for later.
- **Order:** The order of the pending list is a policy decision. Correctness does not depend on it.
- **Node choice:** Scoring (best-fit, dominant resource, spread) is a separate decision. A node in `cleaning` is excluded even if it has spare capacity. If an instance is pinned and its node is dead, cleaning or full, it stays pending.

### Place

$$
\begin{array}{rl}
1 & \textbf{Place}(i, n): \\
2 & \quad r \leftarrow \text{new run with fresh } id,\ instance = i,\ node = n \\
3 & \quad n.used \leftarrow n.used + i.request \\
4 & \quad i.run \leftarrow r \\
5 & \quad i.state \leftarrow running \\
6 & \quad \text{SendStart}(n, r.id, i.request)
\end{array}
$$

`Place` is called only from `Schedule` line 5, inside the atomic step.

### OnFinished

What it does: handles a node's report that a run ended, however it ended (normal exit, non-zero exit, crash, kill).

$$
\begin{array}{rl}
1 & \textbf{OnFinished}(id, status, stdout, stderr): \\
2 & \quad r \leftarrow \text{look up } id \text{ in the live set} \\
3 & \quad \textbf{if } r = none \textbf{ then return} \\
4 & \quad i \leftarrow r.instance \\
5 & \quad r.node.used \leftarrow r.node.used - i.request \\
6 & \quad i.status \leftarrow status \\
7 & \quad i.stdout \leftarrow stdout \\
8 & \quad i.stderr \leftarrow stderr \\
9 & \quad i.state \leftarrow completed \\
10 & \quad i.run \leftarrow none
\end{array}
$$

The lookup is the correctness check. A run exists iff it is current, so an absent id is stale and is dropped. Resources are freed once per run, because line 10 removes the run and a duplicate fails line 3. The freed capacity is used by the `Schedule` at the end of the tick.

### OnNodeDied

$$
\begin{array}{rl}
1 & \textbf{OnNodeDied}(n): \\
2 & \quad n.state \leftarrow unavailable \\
3 & \quad n.used \leftarrow \vec{0} \\
4 & \quad \textbf{for each } r \text{ in the live set with } r.node = n \textbf{ do} \\
5 & \quad\quad i \leftarrow r.instance \\
6 & \quad\quad i.run \leftarrow none \\
7 & \quad\quad \textbf{if } i.wanted \textbf{ then } i.state \leftarrow pending \\
8 & \quad\quad \textbf{else } i.state \leftarrow canceled
\end{array}
$$

Every run on the node leaves the live set in this step, so any report already in flight for one of them is dropped by `OnFinished` line 3. A requeued pinned instance keeps its pin. Output of a lost run is not kept. Requeued instances are picked up by the `Schedule` at the end of the same tick, and if they do not fit anywhere yet, by later ticks.

### OnNodeJoined

$$
\begin{array}{rl}
1 & \textbf{OnNodeJoined}(n): \\
2 & \quad \textbf{if } n.state \neq unavailable \textbf{ then return} \\
3 & \quad n.state \leftarrow cleaning \\
4 & \quad \text{SendCleanUp}(n)
\end{array}
$$

`SendCleanUp` is asynchronous: it asks the node to kill every process it still manages from any previous incarnation, and returns immediately without waiting for an answer. The node does the cleanup in the background. The head learns that it finished only by observing the node in a later `Reconcile` (line 8). A freshly booted node has nothing to kill, so it will usually be observed empty on the very next tick.

### OnNodeReady

$$
\begin{array}{rl}
1 & \textbf{OnNodeReady}(n): \\
2 & \quad \textbf{if } n.state \neq cleaning \textbf{ then return} \\
3 & \quad n.state \leftarrow available
\end{array}
$$

`used(n) = 0` already holds, because `OnNodeDied` zeroed it and nothing was placed while the node was not available. The node can receive work from the `Schedule` at the end of this same tick.

## 4. Verification

### 4.1 Every handler against every instance state

| Instance state | Place | Unwant | OnFinished (live run) | OnFinished (unknown id) | OnNodeDied (its node) |
| --- | --- | --- | --- | --- | --- |
| pending | → running | → canceled | impossible: no run | dropped | no effect, on no node |
| running | never called | `wanted` false, kill sent | → completed | dropped | → pending if wanted, → canceled if not |
| completed | never called | never chosen | impossible: run removed | dropped | no effect |
| canceled | never called | never chosen | impossible: run removed | dropped | no effect |

### 4.2 Every handler against every node state

| Node state | OnNodeDied | OnNodeJoined | OnNodeReady | Place target |
| --- | --- | --- | --- | --- |
| unavailable | not called (Reconcile skips it) | → cleaning, cleanup requested | ignored | never |
| cleaning | → unavailable, no runs | ignored | → available | never |
| available | → unavailable, runs requeued or canceled | ignored | ignored | allowed if fits and `allows` |

A node that is `cleaning` and still holds processes triggers no handler at all on that tick. It is just observed again on the next one.

### 4.3 Invariants and who preserves them

| Invariant | Established or preserved by |
| --- | --- |
| I1: every pending instance is wanted | creation sets `wanted`, `Unwant` cancels pending, `OnNodeDied` requeues only wanted instances |
| I2: $\text{used}(n) = \sum_{i \text{ running on } n} i.\text{request}$ | `Place` adds, `OnFinished` subtracts, `OnNodeDied` zeroes. A run is ended once, because the lookup fails after it is removed |
| I3: every live run has its instance running and its node available | `Place` is the only creator and requires an available node; every ending removes the run in the same step the instance leaves running; `OnNodeDied` marks the node unavailable in the same step |
| I4: no available node is overcommitted | the fit check and `Place` are one atomic step (`Schedule` lines 3 to 5), and nothing else changes `used` or node state in between |
| I5: terminal states never change | each handler checks the state it expects; none has an edge out of completed or canceled |
| I6: no work is lost | a non-terminal instance is pending, so the next tick's `Schedule` considers it, or running on an available node. Every tick ends with `Schedule`, so a pending instance is considered at least once per tick |
| I7: a report whose run id is not live has no effect | `OnFinished` line 3 |
| I8: $i.\text{state} = \text{running} \iff i.\text{run} \neq \text{none}$ | `Place` sets both, `OnFinished` and `OnNodeDied` clear both in one handler, `Unwant` changes neither |
| I9: every live run of a pinned instance is on that node | `Place` is reached only through `allows`, and `pinned` never changes |
| I10: output fields are written at most once, only on completion | assigned only in `OnFinished` lines 6 to 8, after a lookup that line 10 consumes |
| I11: a node becomes available only after one tick requested its cleanup and a later tick observed it holding no processes | `OnNodeReady` is only called from `Reconcile` line 8, and only for a node in `cleaning`, which `OnNodeJoined` sets. Since cleaning is asynchronous, the head never assumes a cleanup finished: it only acts on what it observes |

### 4.4 Stale reports, all handled by the same lookup

| Stale report | Why the lookup drops it |
| --- | --- |
| Node died, instance requeued, report from the old run arrives | the run was removed at `OnNodeDied` line 6 |
| Instance re-placed, report from an earlier run arrives | the earlier run was removed and the new run has a fresh id |
| Duplicate delivery of an accepted report | the run was removed at `OnFinished` line 10 |
| Late report for a completed or canceled instance | no live run exists |

### 4.5 Assumptions

- A1: handlers and `Schedule` run one at a time. A tick, an API call like `SetDesired`, and the atomic step in `Schedule` never interleave.
- A2: cleaning is asynchronous. A node in `cleaning` kills every process it still manages, at its own pace, and its reports show whether any remain. It may take any number of ticks. The head never blocks on it and only acts on what a tick observes before `OnNodeReady`.
- A3: a kill is eventually obeyed.
- A4: completed instances count toward the requested count.
- A5: run ids are unguessable and learned by a node only through `SendStart`.
- A6: `pinned` is checked only at placement. A pinned instance whose node never becomes available stays pending; this is correct behavior, not a failure.
- A7: `stdout` and `stderr` are delivered whole, in the final report of the run.
- A8: commands the head sends to a reachable node (`SendStart`, `SendKill`, `SendCleanUp`) are delivered. The design has no mechanism to detect a dropped command to a node that stays reachable, so use a reliable channel.
- A9: the head never fails. At most 2 workers are down at once. At least 3 workers exist, and the survivors have enough capacity for the work.
- A10: ticks keep happening every Δ. An instance that is not placed in one tick is expected to be placed in a later one, usually the next, once something fits. A cleaning node is expected to eventually finish cleaning.
- A11: `Send` functions,`SendStart`,`SendKill` and `SendCleanUp` are async and idempotent.

## 5. Tolerating two failures

**Fault model:** any 2 workers stop answering, at any time, in any order, including during `cleaning`. A worker may later come back. A process that ends badly is not a separate fault: it is reported through `OnFinished` with its status and counts as a finished run.

**Theorem S (safety).** For any pattern of worker failures, I1 to I11 hold after every handler and after every `Schedule`.

Sketch:
1. A failure never changes the head's state directly. It only changes what `Reconcile` observes, which selects which handler runs.
2. Every handler preserves I1 to I11 from any state (tables 4.1 to 4.3). `OnNodeDied` is defined for every node state and every instance state, including a node that dies in the middle of an asynchronous cleanup: it simply goes to `unavailable` and the handshake restarts later.
3. `Schedule` preserves them because its check and `Place` are atomic: a node that died in `Reconcile` is already `unavailable` and is not a candidate.
4. A stale or duplicate report is dropped by the live-set lookup (4.4).
5. By induction over the sequence of handlers and ticks, the invariants hold. Nothing in this argument limits the number of failures, so the bound of 2 matters only for liveness.

**Theorem L (liveness).** Assume A9 and A10, no pinned instances, each instance fits on an empty surviving worker, and a scheduling policy that does not starve instances. Then every wanted instance eventually reaches completed.

Sketch:
1. When a worker is observed dead, `OnNodeDied` makes all its instances pending in the same step (I3, I8).
2. Each node failure interrupts at most one run of a given instance, so with at most 2 failures an instance is requeued at most twice.
3. After its last interruption, the instance is pending and at least one surviving worker can hold it. Each tick's `Schedule` tries it. If it does not fit yet, it is tried again each following tick, and it fits as soon as capacity frees, because every `OnFinished` frees capacity before the next `Schedule`. So it is placed within a bounded number of ticks, each at most Δ apart.
4. A worker that comes back goes through `cleaning` first (I11). Because cleaning is asynchronous, it may take several ticks, which delays that worker but never harms safety and never delays the other workers. Once available, it only adds capacity.
5. The placed instance runs without interruption and finishes through `OnFinished`.

**Cost of the loop.** Detection, cleanup observation and placement all happen at tick granularity, so a failure is noticed and its instances replaced within about one or two ticks, not instantly.

**Counting workers.** To keep making progress through 2 simultaneous worker failures you need at least 3 workers. With exactly 2, the system stays safe (Theorem S) but nothing runs while both are down, and work resumes when one comes back.

**False death.** If a live worker is wrongly declared unreachable, its process may keep running while the instance is rerun elsewhere. At most one result is accepted (I7, I10), but the work can execute twice, so jobs should be idempotent. The old process is killed when that worker goes through `cleaning`.

**Not covered:** pinned instances (they wait for their node, A6) and a failure of the head.
