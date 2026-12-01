import logging

from sqlalchemy.exc import SQLAlchemyError
from sqlalchemy.orm import Session, sessionmaker

from infra.repos.instance_repo import SqlAlchemyInstanceRepo
from infra.repos.node_repo import SqlAlchemyNodeRepo
from infra.repos.submission_repo import SqlAlchemySubmissionRepo

log = logging.getLogger(__name__)


class SqlAlchemyUnitOfWork:
    """Owns one session shared by all repos. Nothing is persisted until save()."""

    def __init__(self, session_factory: sessionmaker[Session]):
        self.session: Session = session_factory()
        self.instances = SqlAlchemyInstanceRepo(self.session)
        self.nodes = SqlAlchemyNodeRepo(self.session)
        self.submissions = SqlAlchemySubmissionRepo(self.session)

    def save(self) -> bool:
        """True: everything staged was committed. False: everything was discarded."""
        try:
            self.session.commit()
            return True
        except SQLAlchemyError:
            log.exception("commit failed, discarding all staged changes")
            self.session.rollback()
            return False

    def close(self) -> None:
        self.session.close()