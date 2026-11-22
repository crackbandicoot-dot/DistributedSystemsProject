import argparse
import sys

from pydantic import ValidationError

from cli import client
from cli.client import ApiError
from cli.parser import parse_args
from core.dtos.jobs import Job, JobSubmission, UpdatedDesiredInstances


# --- Helpers ---------------------------------------------------------------
def print_table(headers: list[str], rows: list[list]) -> None:
    rows = [[str(c) for c in r] for r in rows]
    widths = [
        max(len(h), *(len(r[i]) for r in rows)) if rows else len(h)
        for i, h in enumerate(headers)
    ]
    for line in [headers, *rows]:
        print("  ".join(c.ljust(w) for c, w in zip(line, widths)).rstrip())


def resource(resources: dict, name: str) -> int:
    """Look up 'cpu'/'memory' whether the keys are plain strings or enum members."""
    return next((v for k, v in resources.items() if getattr(k, "value", k) == name), 0)


# The Job DTO has no id or state field, so they are derived here.
def job_id(job: Job) -> str:
    return job.instances[0].job_id if job.instances else "-"


# --- Command handlers ------------------------------------------------------
def cmd_submit(args: argparse.Namespace) -> None:
    submission = JobSubmission(
        docker_image_name=args.image,
        command=args.container_command,
        desired_instances=args.replicas,
        resources={"CPU_MILICORES": args.cpu, "RAM_BYTES": args.memory},
        pinned_node=args.node,
    )
    print(client.submit_job(submission))


def cmd_list(args: argparse.Namespace) -> None:
    rows = []
    for job in client.list_jobs():
        rows.append([
            job_id(job),
            job.spec.docker_image_name if job.spec else "-",
            job.spec.desired_instances if job.spec else "-",
            job.running
        ])
    print_table(["ID", "IMAGE", "DESIRED", "RUNNING"], rows)


def cmd_status(args: argparse.Namespace) -> None:
    job = client.get_job(args.job_id)
    spec = job.spec
    print(f"Job:      {job_id(job)}")
    print(f"Image:    {spec.docker_image_name if spec else '-'}")
    print(f"Command:  {' '.join(spec.command) if spec and spec.command else '(image default)'}")
    if spec:
        print(f"Desired:  {spec.desired_instances} instances, "
              f"cpu {resource(spec.resources, 'cpu')}, "
              f"mem {resource(spec.resources, 'memory')}")
    else:
        print("Desired:  -")
    print(f"Observed: {job.running} running, {job.pending} pending")
    print("\nInstances:")
    for i in job.instances:
        print(f"  {i.instance_id}  {i.node_id or '(none)'}  {i.status}")


def cmd_scale(args: argparse.Namespace) -> None:
    result = client.scale_job(args.job_id, UpdatedDesiredInstances(desired_instances=args.replicas))
    print(f"{args.job_id}: desired instances = {result.desired_instances}")


def cmd_delete(args: argparse.Namespace) -> None:
    # No DELETE endpoint: per cli_spec, scaling to 0 is equivalent to removing the job.
    client.scale_job(args.job_id, UpdatedDesiredInstances(desired_instances=0))
    print(f"{args.job_id}: deleted (scaled to 0)")


def cmd_nodes_list(args: argparse.Namespace) -> None:
    rows = []
    for n in client.list_nodes():
        rows.append([
            n.node_id,
            n.state,
            f"{resource(n.resources_used, 'cpu')}/{resource(n.resources_total, 'cpu')}",
            f"{resource(n.resources_used, 'memory')}/{resource(n.resources_total, 'memory')}",
            n.instances,
        ])
    print_table(["ID", "STATE", "CPU", "MEMORY", "INSTANCES"], rows)


HANDLERS = {
    "submit": cmd_submit,
    "list": cmd_list,
    "status": cmd_status,
    "scale": cmd_scale,
    "delete": cmd_delete,
    "nodes-list": cmd_nodes_list,
}


def main() -> int:
    args = parse_args(sys.argv[1:])
    try:
        HANDLERS[args.action](args)
    except ApiError as e:
        print(f"error: {e}", file=sys.stderr)
        return 1
    except ValidationError as e:
        # Raised when a request or an API response doesn't match the DTOs.
        print(f"error: invalid data: {e}", file=sys.stderr)
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(main())