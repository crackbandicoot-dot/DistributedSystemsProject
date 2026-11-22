# CREATE /home/chris/ProgrammingProjects/DistributedSystemsProject/src/cli/parser.py
"""Command line parsing. Turns argv into a Namespace; knows nothing about the API."""
import argparse

# Memory is sent to the API as an integer in this unit (MiB). Change if your API expects another.
MEMORY_UNIT_BYTES = 1024 * 1024
_SUFFIXES = {"Ki": 1024, "Mi": 1024**2, "Gi": 1024**3}


# --- Argument types (validation happens here) ------------------------------
def non_negative_int(text: str) -> int:
    try:
        value = int(text)
    except ValueError:
        raise argparse.ArgumentTypeError(f"not an integer: {text!r}")
    if value < 0:
        raise argparse.ArgumentTypeError(f"must be >= 0, got {value}")
    return value


def memory_amount(text: str) -> int:
    """'256Mi' -> 256 (in MEMORY_UNIT_BYTES). A bare number is treated as bytes."""
    try:
        for suffix, factor in _SUFFIXES.items():
            if text.endswith(suffix):
                value = int(float(text[: -len(suffix)]) * factor / MEMORY_UNIT_BYTES)
                break
        else:
            value = int(int(text) / MEMORY_UNIT_BYTES)
    except ValueError:
        raise argparse.ArgumentTypeError(f"invalid memory size: {text!r} (try 256Mi)")
    if value < 0:
        raise argparse.ArgumentTypeError(f"must be >= 0, got {text}")
    return value


# --- Parser ----------------------------------------------------------------
def _build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="jobctl", description="Control CLI for the job orchestrator."
    )
    sub = parser.add_subparsers(dest="command_name", required=True, metavar="<command>")

    # `action` tells main.py which handler to run.
    p = sub.add_parser(
        "submit",
        help="Submit a new job",
        usage="jobctl submit --image IMAGE [flags] [-- COMMAND...]",
    )
    p.add_argument("--image", required=True, help="Container image to run")
    p.add_argument("--replicas", type=non_negative_int, default=1, help="Desired instances (default: 1)")
    p.add_argument("--cpu", type=non_negative_int, default=0, help="CPU per instance in millicores (default: 0)")
    p.add_argument("--memory", type=memory_amount, default=0, help="Memory per instance, e.g. 256Mi (default: 0)")
    p.add_argument("--node", help="Optional node id to run the job on a specific node")
    p.set_defaults(action="submit")

    p = sub.add_parser("list", aliases=["ls"], help="List jobs")
    p.set_defaults(action="list")

    p = sub.add_parser("status", help="Show detailed state of one job")
    p.add_argument("job_id")
    p.set_defaults(action="status")

    p = sub.add_parser("scale", help="Change the desired number of instances")
    p.add_argument("job_id")
    p.add_argument("--replicas", type=non_negative_int, required=True)
    p.set_defaults(action="scale")

    p = sub.add_parser("delete", help="Delete a job (scales it to 0)")
    p.add_argument("job_id")
    p.set_defaults(action="delete")

    nodes = sub.add_parser("nodes", help="Nodes control").add_subparsers(
        dest="nodes_command", required=True, metavar="<subcommand>"
    )
    p = nodes.add_parser("list", aliases=["ls"], help="List worker nodes")
    p.set_defaults(action="nodes-list")

    return parser


def parse_args(argv: list[str]) -> argparse.Namespace:
    # Everything after "--" is the container command, passed through untouched.
    container_command: list[str] = []
    if "--" in argv:
        i = argv.index("--")
        argv, container_command = argv[:i], argv[i + 1:]

    args = _build_parser().parse_args(argv)
    args.container_command = container_command  # only used by `submit`
    return args