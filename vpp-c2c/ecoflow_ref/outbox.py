"""Queue normalized DELTA 2 records in SQLite and retry until the broker acknowledges them."""

import json
import math
import sqlite3
import uuid
from contextlib import contextmanager
from dataclasses import dataclass
from datetime import datetime, timezone
from pathlib import Path

from .common import Outcome, canonical_json, content_sha256
from .normalizer import REJECTION_CODES, SOURCES, Rejection, loads_strict, normalize

DEFAULT_PATH = "run/outbox.sqlite"
DEFAULT_MAX_PENDING = 10000
BUSY_TIMEOUT_MS = 5000
SCHEMA_VERSION = 1  # stored in PRAGMA user_version
ENQUEUE_STATES = ("pending", "duplicate", "rejected", "refused_full")
ROW_STATES = ("pending", "acked")

_TABLES = ("outbox", "rejects", "counters")
_SCHEMA = (
    """CREATE TABLE outbox (
        sample_id       TEXT PRIMARY KEY,
        seq             INTEGER NOT NULL UNIQUE,
        run             TEXT NOT NULL,
        envelope_json   TEXT NOT NULL,
        envelope_sha256 TEXT NOT NULL,
        record_json     TEXT NOT NULL,
        record_sha256   TEXT NOT NULL,
        state           TEXT NOT NULL CHECK (state IN ('pending', 'acked')),
        attempts        INTEGER NOT NULL DEFAULT 0 CHECK (attempts >= 0),
        last_outcome    TEXT,
        enqueued_at     TEXT NOT NULL,
        updated_at      TEXT NOT NULL
    )""",
    "CREATE INDEX outbox_state_seq ON outbox (state, seq)",
    """CREATE TABLE rejects (
        envelope_sha256 TEXT PRIMARY KEY,
        run             TEXT NOT NULL,
        sample_id       TEXT,
        code            TEXT NOT NULL,
        envelope_json   TEXT NOT NULL,
        at              TEXT NOT NULL
    )""",
    """CREATE TABLE counters (
        run                TEXT PRIMARY KEY,
        dropped_queue_full INTEGER NOT NULL DEFAULT 0 CHECK (dropped_queue_full >= 0)
    )""",
)
_COLUMNS = ("sample_id", "seq", "run", "envelope_json", "envelope_sha256",
            "record_json", "record_sha256", "state", "attempts", "last_outcome",
            "enqueued_at", "updated_at")


class OutboxError(Exception):
    """The outbox is invalid or closed."""


class OutboxConflict(OutboxError):
    """A stored sample_id arrived with different content; the original is kept."""

    def __init__(self, sample_id):
        super().__init__(f"sample_id {sample_id!r} is already stored with a different envelope")
        self.sample_id = sample_id


@dataclass(frozen=True)
class EnqueueResult:
    state: str               # one of ENQUEUE_STATES
    sample_id: str | None    # None only for a reject without a string sample_id
    code: str | None = None  # the normalizer's code for "rejected", else None


@dataclass(frozen=True)
class DrainReport:
    acked: int      # rows changed to acked by this drain
    failed: int     # failed publish attempts (0 or 1: a failure stops the drain)
    remaining: int  # pending rows (all runs) after this drain


def allocate_sample_id(source):
    """Allocate a source-prefixed UUID once per acquisition."""
    if type(source) is not str or source not in SOURCES:
        raise ValueError("source must be 'simulated' or 'real'")
    return f"{source}:{uuid.uuid4()}"


class Outbox:
    """SQLite queue of records waiting for a broker ACK."""

    def __init__(self, path=DEFAULT_PATH, max_pending=DEFAULT_MAX_PENDING):
        if type(max_pending) is not int or max_pending < 1:
            raise ValueError("max_pending must be an integer >= 1")
        self.path = Path(path)
        self.max_pending = max_pending
        self._conn = None
        self.path.parent.mkdir(parents=True, exist_ok=True)
        conn = sqlite3.connect(str(self.path), timeout=BUSY_TIMEOUT_MS / 1000,
                               isolation_level=None)
        try:
            self._open(conn)
        except sqlite3.DatabaseError as exc:
            conn.close()
            raise OutboxError(f"cannot open outbox {str(self.path)!r}: {exc}") from exc
        except BaseException:
            conn.close()
            raise
        self._conn = conn

    def _open(self, conn):
        conn.execute(f"PRAGMA busy_timeout = {BUSY_TIMEOUT_MS}")
        mode = conn.execute("PRAGMA journal_mode = WAL").fetchone()[0]
        if str(mode).lower() != "wal":
            raise OutboxError(f"outbox {str(self.path)!r} needs WAL journal mode "
                              f"(got {mode!r}); use a file on a local disk")
        conn.execute("PRAGMA synchronous = FULL")
        with _transaction(conn, "IMMEDIATE"):
            version = conn.execute("PRAGMA user_version").fetchone()[0]
            tables = {row[0] for row in conn.execute(
                "SELECT name FROM sqlite_master WHERE type = 'table'")}
            if version == 0 and not tables:
                for statement in _SCHEMA:
                    conn.execute(statement)
                conn.execute(f"PRAGMA user_version = {SCHEMA_VERSION}")
            elif version != SCHEMA_VERSION or not set(_TABLES) <= tables:
                raise OutboxError(f"{str(self.path)!r} is not an outbox file of "
                                  f"schema version {SCHEMA_VERSION}")


    def enqueue(self, envelope, run):
        """Normalize and commit an envelope; conflicting IDs raise OutboxConflict."""
        if type(run) is not str or not run:
            raise ValueError("run must be a non-empty string")
        try:
            envelope_text = canonical_json(envelope).decode("utf-8")
        except (TypeError, ValueError) as exc:
            raise ValueError("envelope must be encodable as canonical JSON "
                             "(finite numbers, string keys, JSON types only)") from exc
        envelope_sha = content_sha256(envelope)
        conn = self._connection()
        now = _now()
        stored = None
        try:
            stored = loads_strict(envelope_text)
            record = normalize(stored)
        except Rejection as exc:
            sample_id = stored.get("sample_id") if isinstance(stored, dict) else None
            if type(sample_id) is not str:
                sample_id = None
            with _transaction(conn, "IMMEDIATE"):
                # Identity conflicts take precedence even when the changed
                # envelope would otherwise fail normalization.
                self._check_identity(conn, sample_id, envelope_sha)
                conn.execute(
                    "INSERT OR IGNORE INTO rejects (envelope_sha256, run, sample_id, code, "
                    "envelope_json, at) VALUES (?, ?, ?, ?, ?, ?)",
                    (envelope_sha, run, sample_id, exc.code, envelope_text, now))
            return EnqueueResult("rejected", sample_id, exc.code)

        sample_id = record["sample_id"]
        record_text = canonical_json(record).decode("utf-8")
        with _transaction(conn, "IMMEDIATE"):
            if self._check_identity(conn, sample_id, envelope_sha):
                return EnqueueResult("duplicate", sample_id)
            pending = conn.execute(
                "SELECT COUNT(*) FROM outbox WHERE state = 'pending'").fetchone()[0]
            if pending >= self.max_pending:
                conn.execute(
                    "INSERT INTO counters (run, dropped_queue_full) VALUES (?, 1) "
                    "ON CONFLICT (run) DO UPDATE SET dropped_queue_full = dropped_queue_full + 1",
                    (run,))
                return EnqueueResult("refused_full", sample_id)
            seq = conn.execute("SELECT COALESCE(MAX(seq), 0) + 1 FROM outbox").fetchone()[0]
            conn.execute(
                f"INSERT INTO outbox ({', '.join(_COLUMNS)}) "
                f"VALUES ({', '.join('?' * len(_COLUMNS))})",
                (sample_id, seq, run, envelope_text, envelope_sha, record_text,
                 content_sha256(record), "pending", 0, None, now, now))
        return EnqueueResult("pending", sample_id)

    @staticmethod
    def _check_identity(conn, sample_id, envelope_sha):
        if not sample_id:
            return False
        rows = conn.execute(
            "SELECT envelope_sha256 FROM outbox WHERE sample_id = ? "
            "UNION ALL SELECT envelope_sha256 FROM rejects WHERE sample_id = ?",
            (sample_id, sample_id)).fetchall()
        if any(row[0] != envelope_sha for row in rows):
            raise OutboxConflict(sample_id)
        return bool(rows)


    def drain(self, publisher, timeout_s=5.0, max_items=None):
        """Publish oldest first and stop at the first outcome without an ACK."""
        if type(timeout_s) not in (int, float) or not math.isfinite(timeout_s) or timeout_s <= 0:
            raise ValueError("timeout_s must be a finite number above 0")
        if max_items is not None and (type(max_items) is not int or max_items < 0):
            raise ValueError("max_items must be None or an integer >= 0")
        conn = self._connection()
        acked = failed = 0
        while max_items is None or acked + failed < max_items:
            head = self._head(conn)
            if head is None:
                break
            sample_id, record = head
            try:
                result = publisher.publish(record, timeout_s=timeout_s)
            except Exception:
                self._record_attempt(conn, sample_id, Outcome.ERROR)
                raise
            outcome = _outcome_of(result, sample_id)
            if outcome is Outcome.ACKED:
                # False only if another drainer acked this row first.
                if self._record_attempt(conn, sample_id, outcome):
                    acked += 1
                continue
            self._record_attempt(conn, sample_id, outcome)
            failed += 1
            break
        return DrainReport(acked, failed, self._pending_count(conn))

    def _head(self, conn):
        row = conn.execute(
            "SELECT sample_id, record_json, record_sha256 FROM outbox "
            "WHERE state = 'pending' ORDER BY seq LIMIT 1").fetchone()
        if row is None:
            return None
        sample_id, record_text, record_sha = row
        record = json.loads(record_text)
        if content_sha256(record) != record_sha:
            raise OutboxError(f"stored record for {sample_id!r} fails its sha256 check")
        return sample_id, record

    def _record_attempt(self, conn, sample_id, outcome):
        state = "acked" if outcome is Outcome.ACKED else "pending"
        with _transaction(conn, "IMMEDIATE"):
            cursor = conn.execute(
                "UPDATE outbox SET state = ?, attempts = attempts + 1, last_outcome = ?, "
                "updated_at = ? WHERE sample_id = ? AND state = 'pending'",
                (state, outcome.value, _now(), sample_id))
        return cursor.rowcount == 1

    @staticmethod
    def _pending_count(conn):
        return conn.execute("SELECT COUNT(*) FROM outbox WHERE state = 'pending'").fetchone()[0]


    def counts(self, run=None):
        """Return a consistent count snapshot, optionally limited to one run."""
        if run is not None and type(run) is not str:
            raise ValueError("run must be None or a string")
        where, args = ("WHERE run = ?", (run,)) if run is not None else ("", ())
        result = {"pending": 0, "acked": 0,
                  "rejected": {code: 0 for code in REJECTION_CODES},
                  "dropped_queue_full": 0, "attempts": 0}
        conn = self._connection()
        with _transaction(conn, "DEFERRED"):
            for state, number, attempts in conn.execute(
                    f"SELECT state, COUNT(*), COALESCE(SUM(attempts), 0) FROM outbox {where} "
                    "GROUP BY state", args):
                result[state] = number
                result["attempts"] += attempts
            for code, number in conn.execute(
                    f"SELECT code, COUNT(*) FROM rejects {where} GROUP BY code", args):
                result["rejected"][code] = number
            result["dropped_queue_full"] = conn.execute(
                f"SELECT COALESCE(SUM(dropped_queue_full), 0) FROM counters {where}",
                args).fetchone()[0]
        return result

    def get(self, sample_id):
        row = self._connection().execute(
            f"SELECT {', '.join(_COLUMNS)} FROM outbox WHERE sample_id = ?",
            (sample_id,)).fetchone()
        return None if row is None else dict(zip(_COLUMNS, row))

    def close(self):
        conn, self._conn = self._conn, None
        if conn is not None:
            conn.close()

    def __enter__(self):
        return self

    def __exit__(self, *exc_info):
        self.close()

    def _connection(self):
        if self._conn is None:
            raise OutboxError("outbox is closed")
        return self._conn


@contextmanager
def _transaction(conn, mode):
    conn.execute(f"BEGIN {mode}")
    try:
        yield
        conn.execute("COMMIT")
    except BaseException:
        if conn.in_transaction:
            conn.execute("ROLLBACK")
        raise


def _outcome_of(result, sample_id):
    try:
        outcome = Outcome(getattr(result, "outcome", None))
    except (TypeError, ValueError):
        return Outcome.ERROR
    if outcome is Outcome.ACKED and getattr(result, "sample_id", None) != sample_id:
        return Outcome.ERROR
    return outcome


def _now():
    return datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%S.%fZ")
