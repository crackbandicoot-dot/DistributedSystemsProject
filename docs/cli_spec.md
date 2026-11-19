---

## `jobctl --help`

```
Usage: jobctl <command> [flags]

Control CLI for the job orchestrator.

Commands:
  submit    Submit a new job
  list      List jobs
  status    Show detailed state of one job
  scale     Change the desired number of instances of a job
  delete    Delete a job
  nodes     List registered worker nodes

Flags:
  -h, --help    Show help for jobctl or a subcommand

Run 'jobctl <command> --help' for command-specific flags.
```

---

## `jobctl submit --help`

```
Usage: jobctl submit --image IMAGE [flags] [-- COMMAND...]

Submit a job. Each instance runs COMMAND inside IMAGE.
Everything after "--" is the command as a list of strings.
If "--" is omitted or empty, the image's default entrypoint is used.

Examples:
  jobctl submit --image nginx:1.27 --replicas 3
  jobctl submit --image python:3.12 --replicas 2 -- \
      python -c "print('hello')"

Flags:
  --image IMAGE       Container image to run (required)
  --replicas N        Desired number of instances (default: 1)
  --cpu MILLICORES    CPU per instance, e.g. 500 (default: 0)
  --memory SIZE       Memory per instance, e.g. 256Mi (default: 0)
  --node NODE_ID      Placement constraint: pin instances to one node
  -h, --help          Show help

On success, prints the new job ID (one line, stdout).
Exit code 0 on accepted, non-zero otherwise.
```

Notes on why this is enough:
- `--replicas` + `--cpu` + `--memory` + `--node` covers "desired number of instances, resource requirements, and optional placement constraints."
- `--` is the standard CLI way to hand a list of strings through; empty list = image default. No quoting games.
- No `--name`. Auto-ID removes a whole class of uniqueness/lookup code from the control plane and the CLI.

---

## `jobctl list --help`

```
Usage: jobctl list

List all jobs with their desired vs. observed instance counts.

Columns:
  ID        Job ID
  IMAGE     Container image
  DESIRED   Desired number of instances
  RUNNING   Currently running instances
  STATE     Job state (e.g. pending, running, degraded, done)
```

Read-only. No flags. Filtering can come later if you ever need it.

---

## `jobctl status --help`

```
Usage: jobctl status JOB_ID

Show the desired and observed state of a single job, plus one
line per instance with its node, state, and container ID.
```

This is where "explicit definition of desired state and observed state" becomes *visible* to the user. Output sketch:

```
Job:      j-7f3a9c
Image:    nginx:1.27
Command:  (image default)
Desired:  3 instances, 500m cpu, 256Mi mem, node: any
Observed: 2 running, 1 pending
State:    degraded

Instances:
  i-1   node-a   running   ctr-9e12...
  i-2   node-a   running   ctr-9e13...
  i-3   (none)   pending   waiting: insufficient cpu on node-b
```

---

## `jobctl scale --help`

```
Usage: jobctl scale JOB_ID --replicas N

Update the desired number of instances for an existing job.
The reconciler will start or stop instances to match.

Flags:
  --replicas N   New desired instance count (required)
  -h, --help     Show help
```

This is the only "mutation of an existing job" verb. It's exactly the spec's "users change the desired number of instances," nothing more.

---

## `jobctl delete --help`

```
Usage: jobctl delete JOB_ID

Delete a job. Its instances are stopped and the job is removed
from the desired state.
```

---

## `jobctl nodes --help`

```
Usage: jobctl nodes

List registered worker nodes with their capacity and current allocation.

Columns:
  ID        Node ID
  STATE     ready | unreachable
  CPU       allocated / total (millicores)
  MEMORY    allocated / total
  INSTANCES number of instances scheduled on this node
```

Read-only. Registration itself is done by the worker agent talking to the control plane, not by `jobctl`. This command exists so you can *demo* the "registration of worker nodes / detection of node failures" features without a second tool.

