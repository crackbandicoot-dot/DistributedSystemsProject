"""Everything that turns DTOs into Rich output. No network, no argument parsing."""
from pydantic import ValidationError
from rich import box
from rich.console import Console, Group, RenderableType
from rich.markup import escape
from rich.measure import Measurement
from rich.panel import Panel
from rich.table import Table
from rich.text import Text

from core.dtos.instances import Instance
from core.dtos.jobs import Job
from core.dtos.nodes import Node

console = Console()
err_console = Console(stderr=True)

INSTANCE_STYLES = {
    "pending": "yellow",
    "running": "green",
    "completed": "cyan",
    "canceled": "red",
}
NODE_STYLES = {
    "available": "green",
    "cleaning": "yellow",
    "unavailable": "red",
}


# --- Small helpers ---------------------------------------------------------
def resource(resources: dict, name: str) -> int:
    """Look up e.g. 'CPU_MILICORES' whether the keys are plain strings or enum members."""
    return next((v for k, v in resources.items() if getattr(k, "value", k) == name), 0)


# The Job DTO has no id field, so it is derived from its first instance.
def job_id(job: Job) -> str:
    return job.instances[0].job_id if job.instances else "-"


def human_bytes(n: int) -> str:
    value = float(n)
    for unit in ("B", "KiB", "MiB", "GiB", "TiB"):
        if value < 1024 or unit == "TiB":
            return f"{value:.0f} {unit}" if unit == "B" else f"{value:.1f} {unit}"
        value /= 1024
    return f"{n} B"


def human_cpu(milicores: int) -> str:
    return f"{milicores}m"


def status_text(status: str, styles: dict[str, str]) -> Text:
    return Text(f"● {status}", style=styles.get(status, "white"))


def usage_bar(used: int, total: int, width: int = 10) -> Text:
    ratio = used / total if total else 0.0
    filled = min(width, round(ratio * width))
    style = "green" if ratio < 0.6 else "yellow" if ratio < 0.85 else "red"
    bar = Text("█" * filled, style=style)
    bar.append("░" * (width - filled), style="dim")
    return bar


def validation_messages(error: ValidationError) -> list[str]:
    """Pydantic errors -> ['command: message', ...]"""
    lines = []
    for err in error.errors():
        loc = ".".join(str(p) for p in err["loc"])
        msg = err["msg"].removeprefix("Value error, ")
        lines.append(f"{loc}: {msg}" if loc else msg)
    return lines


def print_error(message: str) -> None:
    err_console.print(f"[bold red]error:[/] {escape(message)}")


# --- Responsive layout -----------------------------------------------------
def fits(renderable: RenderableType) -> bool:
    """True if the renderable's natural width fits in the current terminal."""
    # Measure with a huge max width, otherwise Rich clamps the result to the terminal width.
    options = console.options.update_width(10_000)
    return Measurement.get(console, options, renderable).maximum <= console.width


def _blank_between(blocks: list[RenderableType]) -> Group:
    spaced: list[RenderableType] = []
    for block in blocks:
        if spaced:
            spaced.append(Text(""))
        spaced.append(block)
    return Group(*spaced)


def _kv(label: str, *value: str | Text | tuple[str, str]) -> Text:
    return Text.assemble((f"  {label:<10}", "dim"), *value)


# --- Jobs ------------------------------------------------------------------
def jobs_table(jobs: list[Job]) -> Table:
    table = Table(box=box.ROUNDED, header_style="bold cyan", title="Jobs")
    table.add_column("ID", style="bold")
    table.add_column("IMAGE")
    table.add_column("DESIRED", justify="right")
    table.add_column("RUNNING", justify="right", style="green")
    table.add_column("PENDING", justify="right", style="yellow")
    for job in jobs:
        spec = job.spec
        table.add_row(
            job_id(job),
            Text(spec.docker_image_name if spec else "-"),
            str(spec.desired_instances) if spec else "-",
            str(job.running),
            str(job.pending),
        )
    return table


def jobs_compact(jobs: list[Job]) -> Group:
    blocks: list[RenderableType] = []
    for job in jobs:
        spec = job.spec
        blocks.append(
            Group(
                Text(job_id(job), style="bold cyan"),
                _kv("image", spec.docker_image_name if spec else "-"),
                _kv(
                    "replicas",
                    f"{spec.desired_instances if spec else '-'} desired · ",
                    (f"{job.running} running", "green"),
                    " · ",
                    (f"{job.pending} pending", "yellow"),
                ),
            )
        )
    return _blank_between(blocks)


def print_jobs(jobs: list[Job]) -> None:
    table = jobs_table(jobs)
    console.print(table if fits(table) else jobs_compact(jobs))


def job_panel(job: Job) -> Panel:
    spec = job.spec
    jid = job_id(job)
    grid = Table.grid(padding=(0, 2))
    grid.add_column(style="bold dim", justify="right", no_wrap=True)
    grid.add_column(overflow="fold")

    # A long id in the panel title gets cut on narrow terminals, so move it into the body.
    inline_id = console.width < len(jid) + 12
    if inline_id:
        grid.add_row("Job", Text(jid, style="cyan"))

    grid.add_row("Image", Text(spec.docker_image_name if spec else "-"))
    command = " ".join(spec.command) if spec and spec.command else "(image default)"
    grid.add_row("Command", Text(command))
    if spec:
        grid.add_row(
            "Desired",
            Text(
                f"{spec.desired_instances} instances · "
                f"cpu {human_cpu(resource(spec.resources, 'CPU_MILICORES'))} · "
                f"mem {human_bytes(resource(spec.resources, 'RAM_BYTES'))}"
            ),
        )
        if spec.pinned_node:
            grid.add_row("Pinned to", Text(spec.pinned_node))
    else:
        grid.add_row("Desired", "-")
    grid.add_row(
        "Observed",
        Text.assemble(
            (f"{job.running} running", "green"),
            " · ",
            (f"{job.pending} pending", "yellow"),
        ),
    )
    title = None if inline_id else Text.assemble(("Job ", "bold"), (jid, "cyan"))
    return Panel(grid, title=title, title_align="left", box=box.ROUNDED, expand=False)


# --- Instances -------------------------------------------------------------
def _exit_cell(code: int | None) -> Text:
    if code is None:
        return Text("-", style="dim")
    return Text(str(code), style="green" if code == 0 else "bold red")


def instances_table(instances: list[Instance]) -> Table:
    table = Table(box=box.SIMPLE_HEAD, header_style="bold cyan", title="Instances")
    table.add_column("INSTANCE", style="bold")
    table.add_column("NODE")
    table.add_column("STATUS")
    table.add_column("EXIT", justify="right")
    for i in instances:
        table.add_row(
            i.instance_id,
            i.node_id or Text("(none)", style="dim"),
            status_text(i.status, INSTANCE_STYLES),
            _exit_cell(i.outcome.status_code),
        )
    return table


def instances_compact(instances: list[Instance]) -> Group:
    blocks: list[RenderableType] = []
    for i in instances:
        blocks.append(
            Group(
                Text.assemble(
                    status_text(i.status, INSTANCE_STYLES), "  ", (i.instance_id, "bold")
                ),
                _kv("node", i.node_id or ("(none)", "dim")),
                _kv("exit", _exit_cell(i.outcome.status_code)),
            )
        )
    return _blank_between(blocks)


def print_instances(instances: list[Instance]) -> None:
    table = instances_table(instances)
    console.print(table if fits(table) else instances_compact(instances))


def output_panels(instances: list[Instance]) -> list[Panel]:
    """One panel per finished/canceled instance that produced stdout or stderr."""
    panels = []
    for i in instances:
        out = i.outcome
        if i.status not in ("completed", "canceled"):
            continue
        if not (out.result or out.error):
            continue

        # Same idea as job_panel: avoid a truncated title on narrow terminals.
        inline_id = console.width < len(i.instance_id) + 14
        exit_label = f"exit code {out.status_code}" if out.status_code is not None else None

        parts: list[Text] = []
        if inline_id:
            parts.append(Text.assemble(("Instance ", "bold"), (i.instance_id, "cyan")))
            if exit_label:
                parts.append(Text(exit_label, style="dim"))
            parts.append(Text(""))
        if out.result:
            parts += [Text("stdout", style="bold green"), Text(out.result.rstrip("\n"))]
        if out.error:
            if out.result:
                parts.append(Text(""))
            parts += [Text("stderr", style="bold red"), Text(out.error.rstrip("\n"))]

        failed = out.status_code not in (None, 0)
        panels.append(
            Panel(
                Group(*parts),
                title=None
                if inline_id
                else Text.assemble(("Instance ", "bold"), (i.instance_id, "cyan")),
                title_align="left",
                subtitle=None if inline_id else exit_label,
                subtitle_align="right",
                border_style="red" if failed else "green",
                box=box.ROUNDED,
            )
        )
    return panels


# --- Nodes -----------------------------------------------------------------
def nodes_table(nodes: list[Node]) -> Table:
    table = Table(box=box.ROUNDED, header_style="bold cyan", title="Nodes")
    table.add_column("ID", style="bold")
    table.add_column("STATE")
    table.add_column("CPU (milicores)")
    table.add_column("MEMORY")
    table.add_column("INSTANCES", justify="right")
    for n in nodes:
        cpu_used = resource(n.resources_used, "CPU_MILICORES")
        cpu_total = resource(n.resources_total, "CPU_MILICORES")
        mem_used = resource(n.resources_used, "RAM_BYTES")
        mem_total = resource(n.resources_total, "RAM_BYTES")
        table.add_row(
            n.node_id,
            status_text(n.state, NODE_STYLES),
            Text.assemble(usage_bar(cpu_used, cpu_total), f" {cpu_used}/{cpu_total}"),
            Text.assemble(
                usage_bar(mem_used, mem_total),
                f" {human_bytes(mem_used)}/{human_bytes(mem_total)}",
            ),
            str(n.instances),
        )
    return table


def nodes_compact(nodes: list[Node]) -> Group:
    blocks: list[RenderableType] = []
    for n in nodes:
        cpu_used = resource(n.resources_used, "CPU_MILICORES")
        cpu_total = resource(n.resources_total, "CPU_MILICORES")
        mem_used = resource(n.resources_used, "RAM_BYTES")
        mem_total = resource(n.resources_total, "RAM_BYTES")
        blocks.append(
            Group(
                Text.assemble((n.node_id, "bold"), "  ", status_text(n.state, NODE_STYLES)),
                _kv("cpu", usage_bar(cpu_used, cpu_total, 8), f" {cpu_used}/{cpu_total}m"),
                _kv(
                    "memory",
                    usage_bar(mem_used, mem_total, 8),
                    f" {human_bytes(mem_used)}/{human_bytes(mem_total)}",
                ),
                _kv("instances", str(n.instances)),
            )
        )
    return _blank_between(blocks)


def print_nodes(nodes: list[Node]) -> None:
    table = nodes_table(nodes)
    console.print(table if fits(table) else nodes_compact(nodes))