from core.models.instances import Instance
from core.models.nodes import Node
from core.models.submissions import Submission
from infra.persistence_models import InstanceRow, NodeRow, SubmissionRow


# ---- Instance ----
def instance_to_row(instance: Instance) -> InstanceRow:
    row = InstanceRow(id=instance.id)
    apply_instance(row, instance)
    return row


def apply_instance(row: InstanceRow, instance: Instance) -> None:
    row.submission_id = instance.submission_id
    row.state = instance.state
    row.node_id = instance.node_id
    row.status_code = instance.status_code
    row.stdout = instance.stdout
    row.stderr = instance.stderr


def row_to_instance(row: InstanceRow) -> Instance:
    return Instance(
        id=row.id,
        submission_id=row.submission_id,
        state=row.state,  # type: ignore[arg-type]
        node_id=row.node_id,
        status_code=row.status_code,
        stdout=row.stdout,
        stderr=row.stderr,
    )


# ---- Node ----
def node_to_row(node: Node) -> NodeRow:
    row = NodeRow(id=node.id)
    apply_node(row, node)
    return row


def apply_node(row: NodeRow, node: Node) -> None:
    row.state = node.state
    row.total_resources = dict(node.total_resources)
    row.used_resources = dict(node.used_resources)


def row_to_node(row: NodeRow) -> Node:
    return Node(
        id=row.id,
        state=row.state,  # type: ignore[arg-type]
        total_resources=dict(row.total_resources),
        used_resources=dict(row.used_resources),
    )


# ---- Submission ----
def submission_to_row(submission: Submission) -> SubmissionRow:
    row = SubmissionRow(id=submission.id)
    apply_submission(row, submission)
    return row


def apply_submission(row: SubmissionRow, submission: Submission) -> None:
    row.image = submission.image
    row.command = list(submission.command)
    row.resources = dict(submission.resources)
    row.desired_instances = submission.desired_instances
    row.pinned_node = submission.pinned_node


def row_to_submission(row: SubmissionRow) -> Submission:
    return Submission(
        id=row.id,
        image=row.image,
        command=list(row.command),
        resources=dict(row.resources),
        desired_instances=row.desired_instances,
        pinned_node=row.pinned_node,
    )