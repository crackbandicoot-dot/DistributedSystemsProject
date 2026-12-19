from __future__ import annotations

import asyncio
import sqlite3
from pathlib import Path

from consensus.contracts import PersistentRaftState, RaftStore


class SQLiteRaftStore(RaftStore):
    """SQLite-backed Raft hard-state store.

    Persists current_term and voted_for.
    Log persistence is not implemented yet.
    """

    def __init__(
        self,
        database_path: str | Path,
        *,
        busy_timeout_ms: int = 5_000,
    ) -> None:
        path = Path(database_path).expanduser()

        if str(database_path) == ":memory:":
            raise ValueError(
                "Raft persistence requires a file-backed SQLite database"
            )

        if busy_timeout_ms <= 0:
            raise ValueError("busy_timeout_ms must be positive")

        self._path = path.resolve()
        self._busy_timeout_ms = busy_timeout_ms

    @property
    def database_path(self) -> Path:
        return self._path

    async def load(self) -> PersistentRaftState:
        return await asyncio.to_thread(self._load_sync)

    async def save_hard_state(
        self,
        term: int,
        voted_for: str | None,
    ) -> None:
        if isinstance(term, bool) or not isinstance(term, int) or term < 0:
            raise ValueError("term must be a non-negative integer")

        if voted_for is not None and (
            not isinstance(voted_for, str) or not voted_for.strip()
        ):
            raise ValueError("voted_for must be None or a non-blank member ID")

        await asyncio.to_thread(
            self._save_hard_state_sync,
            term,
            voted_for,
        )

    def _connect(self) -> sqlite3.Connection:
        self._path.parent.mkdir(parents=True, exist_ok=True)

        connection = sqlite3.connect(
            self._path,
            timeout=self._busy_timeout_ms / 1000,
            isolation_level=None,
        )

        connection.row_factory = sqlite3.Row

        connection.execute(
            f"PRAGMA busy_timeout = {self._busy_timeout_ms}"
        )
        connection.execute("PRAGMA foreign_keys = ON")
        connection.execute("PRAGMA synchronous = FULL")

        connection.execute(
            """
            CREATE TABLE IF NOT EXISTS raft_hard_state (
                singleton INTEGER PRIMARY KEY CHECK (singleton = 1),
                current_term INTEGER NOT NULL CHECK (current_term >= 0),
                voted_for TEXT NULL
            )
            """
        )

        connection.execute(
            """
            INSERT OR IGNORE INTO raft_hard_state
                (singleton, current_term, voted_for)
            VALUES (1, 0, NULL)
            """
        )

        return connection

    def _load_sync(self) -> PersistentRaftState:
        connection = self._connect()

        try:
            connection.execute("PRAGMA journal_mode = WAL")

            row = connection.execute(
                """
                SELECT current_term, voted_for
                FROM raft_hard_state
                WHERE singleton = 1
                """
            ).fetchone()

            if row is None:
                raise RuntimeError("Raft hard-state row is missing")

            return PersistentRaftState(
                current_term=row["current_term"],
                voted_for=row["voted_for"],
                last_log_index=0,
                last_log_term=0,
            )

        finally:
            connection.close()

    def _save_hard_state_sync(
        self,
        term: int,
        voted_for: str | None,
    ) -> None:
        connection = self._connect()

        try:
            connection.execute("PRAGMA journal_mode = WAL")
            connection.execute("BEGIN IMMEDIATE")

            row = connection.execute(
                """
                SELECT current_term, voted_for
                FROM raft_hard_state
                WHERE singleton = 1
                """
            ).fetchone()

            if row is None:
                raise RuntimeError("Raft hard-state row is missing")

            stored_term = row["current_term"]
            stored_vote = row["voted_for"]

            if term < stored_term:
                raise ValueError(
                    f"cannot move Raft term backwards "
                    f"({stored_term} -> {term})"
                )

            if (
                term == stored_term
                and stored_vote is not None
                and voted_for != stored_vote
            ):
                raise ValueError(
                    "cannot change or clear a persisted vote "
                    "within the same term"
                )

            connection.execute(
                """
                UPDATE raft_hard_state
                SET current_term = ?, voted_for = ?
                WHERE singleton = 1
                """,
                (term, voted_for),
            )

            connection.commit()

        except BaseException:
            if connection.in_transaction:
                connection.rollback()
            raise

        finally:
            connection.close()
