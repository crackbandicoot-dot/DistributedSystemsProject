from contextlib import contextmanager
from typing import Annotated, Iterator, Optional

import typer
from pydantic import ValidationError
from rich.markup import escape

from cli import client
from cli import formatting as fmt
from cli.client import ApiError
from cli.parser import memory_amount
from core.dtos.jobs import JobSubmission, UpdatedDesiredInstances

app = typer.Typer(
    name="jobctl",
    help="Control CLI for the job orchestrator.",
    no_args_is_help=True,
    add_completion=False,
    rich_markup_mode="rich",
)
nodes_app = typer.Typer(help="Inspect cluster nodes.", no_args_is_help=True)
app.add_typer(nodes_app, name="nodes")


@contextmanager
def handle_errors() -> Iterator[None]:
    """Turn API/validation failures into one clean line and exit code 1."""
    try:
        yield
    except ApiError as e:
        fmt.print_error(str(e))
        raise typer.Exit(1)
    except ValidationError as e:
        # Raised when a request or an API response doesn't match the DTOs.
        for line in fmt.validation_messages(e):
            fmt.print_error(line)
        raise typer.Exit(1)


# --- Jobs ------------------------------------------------------------------
@app.command()
def submit(
    image: Annotated[str, typer.Option("--image", "-i", help="Container image to run.")],
    command: Annotated[
        Optional[list[str]],
        typer.Argument(
            show_default=False,
            help="Exact argv to run, after [bold]--[/], e.g. [green]-- echo hello world[/]. "
            "For shell syntax (&&, pipes, ;) use [bold]--sh[/] instead.",
        ),
    ] = None,
    sh: Annotated[
        Optional[str],
        typer.Option(
            "--sh",
            metavar="SCRIPT",
            help="Run a shell script via [bold]sh -c[/]. Quote it: [green]--sh 'sleep 10 && echo hi'[/]. "
            "The image must have sh.",
        ),
    ] = None,
    replicas: Annotated[int, typer.Option("--replicas", "-r", min=0, help="Desired instances.")] = 1,
    cpu: Annotated[int, typer.Option("--cpu", min=0, help="CPU per instance, in millicores.")] = 0,
    memory: Annotated[
        int,
        typer.Option("--memory", parser=memory_amount, metavar="SIZE", help="Memory per instance, e.g. 256Mi, 1Gi."),
    ] = 0,
    node: Annotated[Optional[str], typer.Option("--node", help="Pin the job to a specific node id.")] = None,
) -> None:
    """Submit a new job."""
    if sh is not None and command:
        raise typer.BadParameter("use either --sh or a command after '--', not both")

    argv = ["sh", "-c", sh] if sh is not None else list(command or [])

    with handle_errors():
        submission = JobSubmission(
            docker_image_name=image,
            command=argv,
            desired_instances=replicas,
            resources={"CPU_MILICORES": cpu, "RAM_BYTES": memory},
            pinned_node=node,
        )
        new_id = client.submit_job(submission)

    if fmt.console.is_terminal:
        fmt.console.print(f"[bold green]✓[/] Submitted job [bold cyan]{escape(new_id)}[/]")
    else:
        print(new_id)  # plain id when piped, easy for scripts


@app.command("ls", hidden=True)
@app.command("list")
def list_jobs() -> None:
    """List jobs."""
    with handle_errors():
        jobs = client.list_jobs()
    if not jobs:
        fmt.console.print("[dim]No jobs yet.[/]")
        return
    fmt.print_jobs(jobs)


@app.command()
def status(
    job_id: Annotated[str, typer.Argument(help="Job id.")],
    show_output: Annotated[
        bool,
        typer.Option("--output/--no-output", help="Show stdout/stderr of finished instances."),
    ] = True,
) -> None:
    """Show the detailed state of one job."""
    with handle_errors():
        job = client.get_job(job_id)

    fmt.console.print(fmt.job_panel(job))
    if job.instances:
        fmt.print_instances(job.instances)
    else:
        fmt.console.print("[dim]No instances yet.[/]")
    if show_output:
        for panel in fmt.output_panels(job.instances):
            fmt.console.print(panel)


@app.command()
def scale(
    job_id: Annotated[str, typer.Argument(help="Job id.")],
    replicas: Annotated[int, typer.Option("--replicas", "-r", min=0, help="New desired instances.")],
) -> None:
    """Change the desired number of instances."""
    with handle_errors():
        client.scale_job(job_id, UpdatedDesiredInstances(desired_instances=replicas))
    fmt.console.print(f"[bold green]✓[/] {escape(job_id)}: desired instances = [bold]{replicas}[/]")


@app.command()
def delete(job_id: Annotated[str, typer.Argument(help="Job id.")]) -> None:
    """Delete a job (scales it to 0)."""
    # No DELETE endpoint: per cli_spec, scaling to 0 is equivalent to removing the job.
    with handle_errors():
        client.scale_job(job_id, UpdatedDesiredInstances(desired_instances=0))
    fmt.console.print(f"[bold green]✓[/] {escape(job_id)}: deleted (scaled to 0)")


# --- Nodes -----------------------------------------------------------------
@nodes_app.command("ls", hidden=True)
@nodes_app.command("list")
def nodes_list() -> None:
    """List worker nodes."""
    with handle_errors():
        nodes = client.list_nodes()
    if not nodes:
        fmt.console.print("[dim]No nodes registered.[/]")
        return
    fmt.print_nodes(nodes)


def main() -> None:
    app()


if __name__ == "__main__":
    main()