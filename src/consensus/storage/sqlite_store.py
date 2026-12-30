from __future__ import annotations

import asyncio
import json
import sqlite3
from pathlib import Path

from consensus.contracts import AppendResult, LogEntry, PersistentRaftState, RaftStore


class SQLiteRaftStore(RaftStore):
    """Durable Raft hard state, log, commit index, and applied-command journal."""

    def __init__(self, database_path: str | Path, *, busy_timeout_ms: int = 5_000) -> None:
        if str(database_path) == ":memory:":
            raise ValueError("Raft persistence requires a file-backed SQLite database")
        if busy_timeout_ms <= 0:
            raise ValueError("busy_timeout_ms must be positive")
        self._path = Path(database_path).expanduser().resolve()
        self._busy_timeout_ms = busy_timeout_ms
        self._initialized = False

    @property
    def database_path(self) -> Path:
        return self._path

    async def load(self) -> PersistentRaftState:
        return await asyncio.to_thread(self._load_sync)

    async def save_hard_state(self, term: int, voted_for: str | None) -> None:
        await asyncio.to_thread(self._save_hard_state_sync, term, voted_for)

    async def get_entries(self, start_index: int, limit: int) -> tuple[LogEntry, ...]:
        return await asyncio.to_thread(self._get_entries_sync, start_index, limit)

    async def get_entry(self, index: int) -> LogEntry | None:
        return await asyncio.to_thread(self._get_entry_sync, index)

    async def append_entries(self, prev_log_index: int, prev_log_term: int, entries: tuple[LogEntry, ...]) -> AppendResult:
        return await asyncio.to_thread(self._append_entries_sync, prev_log_index, prev_log_term, entries)

    async def save_commit_index(self, index: int) -> None:
        await asyncio.to_thread(self._save_commit_index_sync, index)

    async def apply_committed(self, through_index: int) -> tuple[LogEntry, ...]:
        return await asyncio.to_thread(self._apply_committed_sync, through_index)

    async def get_applied_commands(self, start_index: int = 1) -> tuple[LogEntry, ...]:
        return await asyncio.to_thread(self._get_applied_commands_sync, start_index)

    def _connect(self) -> sqlite3.Connection:
        self._path.parent.mkdir(parents=True, exist_ok=True)
        db = sqlite3.connect(self._path, timeout=self._busy_timeout_ms / 1000, isolation_level=None)
        db.row_factory = sqlite3.Row
        db.execute(f"PRAGMA busy_timeout={self._busy_timeout_ms}")
        db.execute("PRAGMA synchronous=FULL")
        db.execute("PRAGMA foreign_keys=ON")
        if not self._initialized:
            db.execute("PRAGMA journal_mode=WAL")
            db.executescript("""
                CREATE TABLE IF NOT EXISTS raft_hard_state (
                    singleton INTEGER PRIMARY KEY CHECK(singleton=1),
                    current_term INTEGER NOT NULL CHECK(current_term>=0),
                    voted_for TEXT,
                    commit_index INTEGER NOT NULL DEFAULT 0 CHECK(commit_index>=0),
                    last_applied INTEGER NOT NULL DEFAULT 0 CHECK(last_applied>=0)
                );
                INSERT OR IGNORE INTO raft_hard_state(singleton,current_term,voted_for) VALUES(1,0,NULL);
                CREATE TABLE IF NOT EXISTS raft_log (
                    log_index INTEGER PRIMARY KEY CHECK(log_index>=1),
                    term INTEGER NOT NULL CHECK(term>=1),
                    command_type TEXT NOT NULL,
                    payload TEXT NOT NULL
                );
                CREATE TABLE IF NOT EXISTS raft_applied_commands (
                    log_index INTEGER PRIMARY KEY,
                    term INTEGER NOT NULL,
                    command_type TEXT NOT NULL,
                    payload TEXT NOT NULL
                );
            """)
            # Upgrade databases created by the previous hard-state-only version.
            columns = {row[1] for row in db.execute("PRAGMA table_info(raft_hard_state)")}
            if "commit_index" not in columns:
                db.execute("ALTER TABLE raft_hard_state ADD COLUMN commit_index INTEGER NOT NULL DEFAULT 0")
            if "last_applied" not in columns:
                db.execute("ALTER TABLE raft_hard_state ADD COLUMN last_applied INTEGER NOT NULL DEFAULT 0")
            self._initialized = True
        return db

    @staticmethod
    def _decode(row: sqlite3.Row) -> LogEntry:
        return LogEntry(index=row["log_index"], term=row["term"], command_type=row["command_type"], payload=json.loads(row["payload"]))

    def _load_sync(self) -> PersistentRaftState:
        db = self._connect()
        try:
            hard = db.execute("SELECT * FROM raft_hard_state WHERE singleton=1").fetchone()
            tip = db.execute("SELECT log_index,term FROM raft_log ORDER BY log_index DESC LIMIT 1").fetchone()
            last_index = tip["log_index"] if tip else 0
            if hard["commit_index"] > last_index or hard["last_applied"] > hard["commit_index"]:
                raise RuntimeError("persisted Raft indexes violate commit/apply invariants")
            return PersistentRaftState(hard["current_term"], hard["voted_for"], last_index, tip["term"] if tip else 0, hard["commit_index"], hard["last_applied"])
        finally:
            db.close()

    def _save_hard_state_sync(self, term: int, voted_for: str | None) -> None:
        if isinstance(term, bool) or not isinstance(term, int) or term < 0:
            raise ValueError("term must be a non-negative integer")
        db = self._connect()
        try:
            db.execute("BEGIN IMMEDIATE")
            row = db.execute("SELECT current_term,voted_for FROM raft_hard_state WHERE singleton=1").fetchone()
            if term < row["current_term"]:
                raise ValueError("cannot move term backwards")
            if term == row["current_term"] and row["voted_for"] is not None and voted_for != row["voted_for"]:
                raise ValueError("cannot change or clear vote within the same term")
            db.execute("UPDATE raft_hard_state SET current_term=?,voted_for=? WHERE singleton=1", (term, voted_for))
            db.commit()
        except BaseException:
            if db.in_transaction: db.rollback()
            raise
        finally:
            db.close()

    def _get_entries_sync(self, start_index: int, limit: int) -> tuple[LogEntry, ...]:
        if start_index < 1 or limit < 1: raise ValueError("start_index and limit must be positive")
        db = self._connect()
        try:
            rows = db.execute("SELECT * FROM raft_log WHERE log_index>=? ORDER BY log_index LIMIT ?", (start_index, limit)).fetchall()
            return tuple(self._decode(row) for row in rows)
        finally: db.close()

    def _get_entry_sync(self, index: int) -> LogEntry | None:
        if index < 1: return None
        db = self._connect()
        try:
            row = db.execute("SELECT * FROM raft_log WHERE log_index=?", (index,)).fetchone()
            return self._decode(row) if row else None
        finally: db.close()

    def _append_entries_sync(self, prev_log_index: int, prev_log_term: int, entries: tuple[LogEntry, ...]) -> AppendResult:
        if any(entry.index != prev_log_index + offset for offset, entry in enumerate(entries, start=1)):
            raise ValueError("AppendEntries entries must have contiguous indexes after prev_log_index")
        db = self._connect()
        try:
            db.execute("BEGIN IMMEDIATE")
            hard = db.execute("SELECT commit_index FROM raft_hard_state WHERE singleton=1").fetchone()
            if prev_log_index == 0:
                prev_ok = prev_log_term == 0
            else:
                prev = db.execute("SELECT term FROM raft_log WHERE log_index=?", (prev_log_index,)).fetchone()
                prev_ok = prev is not None and prev["term"] == prev_log_term
            if not prev_ok:
                if prev_log_index > 0:
                    prev = db.execute("SELECT term FROM raft_log WHERE log_index=?", (prev_log_index,)).fetchone()
                    if prev is None:
                        last = db.execute("SELECT COALESCE(MAX(log_index),0) AS n FROM raft_log").fetchone()["n"]
                        conflict_index, conflict_term = last + 1, None
                    else:
                        conflict_term = prev["term"]
                        conflict_index = db.execute("SELECT MIN(log_index) FROM raft_log WHERE term=?", (conflict_term,)).fetchone()[0]
                else:
                    conflict_index, conflict_term = 1, None
                db.commit()
                return AppendResult(False, self._last_index(db), conflict_index, conflict_term)

            for entry in entries:
                existing = db.execute("SELECT term,command_type,payload FROM raft_log WHERE log_index=?", (entry.index,)).fetchone()
                payload = json.dumps(entry.payload, sort_keys=True, separators=(",", ":"))
                if existing is not None and existing["term"] == entry.term:
                    if existing["command_type"] != entry.command_type or existing["payload"] != payload:
                        raise RuntimeError(f"log matching violation at index {entry.index}")
                    continue
                if existing is not None:
                    if entry.index <= hard["commit_index"]:
                        raise RuntimeError("attempted to overwrite a committed log entry")
                    db.execute("DELETE FROM raft_log WHERE log_index>=?", (entry.index,))
                db.execute("INSERT INTO raft_log(log_index,term,command_type,payload) VALUES(?,?,?,?)", (entry.index, entry.term, entry.command_type, payload))
            db.commit()
            return AppendResult(True, self._last_index(db))
        except BaseException:
            if db.in_transaction: db.rollback()
            raise
        finally: db.close()

    @staticmethod
    def _last_index(db: sqlite3.Connection) -> int:
        return db.execute("SELECT COALESCE(MAX(log_index),0) FROM raft_log").fetchone()[0]

    def _save_commit_index_sync(self, index: int) -> None:
        db = self._connect()
        try:
            db.execute("BEGIN IMMEDIATE")
            row = db.execute("SELECT commit_index FROM raft_hard_state WHERE singleton=1").fetchone()
            last = self._last_index(db)
            if index < row["commit_index"] or index > last:
                raise ValueError("commit_index must be monotonic and no greater than log tip")
            db.execute("UPDATE raft_hard_state SET commit_index=? WHERE singleton=1", (index,))
            db.commit()
        except BaseException:
            if db.in_transaction: db.rollback()
            raise
        finally: db.close()

    def _apply_committed_sync(self, through_index: int) -> tuple[LogEntry, ...]:
        """Durably materialize committed commands in an idempotent command journal."""
        db = self._connect()
        try:
            db.execute("BEGIN IMMEDIATE")
            hard = db.execute("SELECT commit_index,last_applied FROM raft_hard_state WHERE singleton=1").fetchone()
            if through_index > hard["commit_index"] or through_index < hard["last_applied"]:
                raise ValueError("cannot apply beyond commit_index or move last_applied backwards")
            rows = db.execute("SELECT * FROM raft_log WHERE log_index>? AND log_index<=? ORDER BY log_index", (hard["last_applied"], through_index)).fetchall()
            entries = tuple(self._decode(row) for row in rows)
            expected = hard["last_applied"] + 1
            for entry in entries:
                if entry.index != expected:
                    raise RuntimeError(f"non-contiguous committed log at index {expected}")
                db.execute("INSERT OR IGNORE INTO raft_applied_commands VALUES(?,?,?,?)", (entry.index, entry.term, entry.command_type, json.dumps(entry.payload, sort_keys=True, separators=(",", ":"))))
                expected += 1
            if expected - 1 != through_index and through_index != hard["last_applied"]:
                raise RuntimeError("committed log contains a gap")
            db.execute("UPDATE raft_hard_state SET last_applied=? WHERE singleton=1", (through_index,))
            db.commit()
            return entries
        except BaseException:
            if db.in_transaction: db.rollback()
            raise
        finally: db.close()

    def _get_applied_commands_sync(self, start_index: int) -> tuple[LogEntry, ...]:
        db = self._connect()
        try:
            rows = db.execute("SELECT log_index,term,command_type,payload FROM raft_applied_commands WHERE log_index>=? ORDER BY log_index", (start_index,)).fetchall()
            return tuple(LogEntry(index=r["log_index"], term=r["term"], command_type=r["command_type"], payload=json.loads(r["payload"])) for r in rows)
        finally:
            db.close()
