from sqlalchemy import JSON, ForeignKey, Integer, String, Text, create_engine
from sqlalchemy.orm import DeclarativeBase, Mapped, Session, mapped_column, sessionmaker


class Base(DeclarativeBase):
    pass


class NodeRow(Base):
    __tablename__ = "nodes"

    id: Mapped[str] = mapped_column(String, primary_key=True)
    state: Mapped[str] = mapped_column(String, nullable=False, index=True)
    total_resources: Mapped[dict] = mapped_column(JSON, nullable=False)
    used_resources: Mapped[dict] = mapped_column(JSON, nullable=False)


class SubmissionRow(Base):
    __tablename__ = "submissions"

    id: Mapped[str] = mapped_column(String, primary_key=True)
    image: Mapped[str] = mapped_column(String, nullable=False)
    command: Mapped[list] = mapped_column(JSON, nullable=False)
    resources: Mapped[dict] = mapped_column(JSON, nullable=False)
    desired_instances: Mapped[int] = mapped_column(Integer, nullable=False, default=1)
    pinned_node: Mapped[str | None] = mapped_column(String, nullable=True)


class InstanceRow(Base):
    __tablename__ = "instances"

    id: Mapped[str] = mapped_column(String, primary_key=True)
    submission_id: Mapped[str] = mapped_column(
        String, ForeignKey("submissions.id"), nullable=False, index=True
    )
    state: Mapped[str] = mapped_column(String, nullable=False, index=True)
    node_id: Mapped[str | None] = mapped_column(
        String, ForeignKey("nodes.id"), nullable=True, index=True
    )
    status_code: Mapped[int | None] = mapped_column(Integer, nullable=True)
    stdout: Mapped[str | None] = mapped_column(Text, nullable=True)
    stderr: Mapped[str | None] = mapped_column(Text, nullable=True)


def make_session_factory(url: str = "sqlite:///data.db") -> sessionmaker[Session]:
    """Builds the engine, creates the tables if missing and returns a session factory."""
    connect_args = {"check_same_thread": False} if url.startswith("sqlite") else {}
    engine = create_engine(url, connect_args=connect_args)
    Base.metadata.create_all(engine)
    return sessionmaker(bind=engine, expire_on_commit=False)