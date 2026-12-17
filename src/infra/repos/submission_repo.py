import logging
from typing import List, Optional

from sqlalchemy import select
from sqlalchemy.orm import Session

from core.models.submissions import Submission
from infra.persistence_models import SubmissionRow
from infra.repos.mappers import apply_submission, row_to_submission, submission_to_row

log = logging.getLogger(__name__)


class SqlAlchemySubmissionRepo:
    def __init__(self, session: Session):
        self._session = session

    def get_by_id(self, submission_id: str) -> Optional[Submission]:
        row = self._session.get(SubmissionRow, submission_id)
        return row_to_submission(row) if row else None

    def get_all(self) -> List[Submission]:
        return [row_to_submission(r) for r in self._session.scalars(select(SubmissionRow))]

    def create(self, submission: Submission) -> None:
        if self._session.get(SubmissionRow, submission.id) is not None:
            log.error("create: submission %s already exists, ignoring", submission.id)
            return
        self._session.add(submission_to_row(submission))

    def update(self, submission: Submission) -> None:
        row = self._session.get(SubmissionRow, submission.id)
        if row is None:
            log.error("update: submission %s does not exist, ignoring", submission.id)
            return
        apply_submission(row, submission)