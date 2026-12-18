"""Validate DELTA 2 records, map them to InfluxDB points, and track deliveries in SQLite."""

import hashlib
import json
import math
import sqlite3
from contextlib import contextmanager
from dataclasses import dataclass
from datetime import datetime, timezone
from pathlib import Path

from .common import canonical_json, content_sha256
from .normalizer import (
    _SAMPLE_ID_RE, _SECOND, FRESH_MAX_AGE_S, MEASUREMENTS, MODEL, SCHEMA_VERSION, SOURCES,
    STATION_ID_RE, Rejection, _names, _valid_measurement, loads_strict, parse_utc)

RECORD_ERROR_CODES = (
    "invalid_json", "invalid_record", "label_mismatch", "topic_mismatch",
    "real_not_authorized",
)
FIELDS = tuple(field for field, _ in MEASUREMENTS)
RECORD_KEYS = frozenset((
    "schema_version", "sample_id", "station_id", "model", "source", "simulated",
    "received_at", "label", "device_time", "quality") + FIELDS)
# Legacy records omit both battery fields and their quality entries.
BATTERY_FIELDS = ("battery_soc_pct", "battery_remain_time_min")
LEGACY_FIELDS = tuple(field for field in FIELDS if field not in BATTERY_FIELDS)
LEGACY_RECORD_KEYS = RECORD_KEYS - frozenset(BATTERY_FIELDS)
QUALITY_STATUSES = ("fresh", "stale", "unknown", "missing")
# status: (value present, measured_at present)
_STATUS_SHAPE = {"fresh": (True, True), "stale": (False, True),
                 "unknown": (True, False), "missing": (False, False)}
LABELS = {"simulated": "SIMULATED", "real": "REAL"}
BUCKETS = {"simulated": "ecoflow_simulated", "real": "ecoflow_real"}
MEASUREMENT = "ecoflow_station"
TOPIC_VERSION = "ecoflow_v1"
DEFAULT_ROOT = "solar/"

# InfluxDB stores int64 nanoseconds; these whole seconds stay inside its range.
_INFLUX_MIN_S = -9223372036
_INFLUX_MAX_S = 9223372036


class RecordError(ValueError):
    """A refused record or message, with a safe error code and description."""

    def __init__(self, code, message):
        if code not in RECORD_ERROR_CODES:
            raise ValueError(f"unknown record error code {code!r}")
        super().__init__(f"{code}: {message}")
        self.code = code
        self.message = message


@dataclass(frozen=True)
class Point:
    bucket: str  # ecoflow_simulated or ecoflow_real
    line: str    # line protocol, second precision, no newline


def validate_record(record):
    if not isinstance(record, dict):
        _invalid("record must be a JSON object")
    keys = set(record)
    if keys != RECORD_KEYS and keys != LEGACY_RECORD_KEYS:
        missing, extra = RECORD_KEYS - keys, keys - RECORD_KEYS
        parts = []
        if missing:
            parts.append(f"missing key(s): {_names(missing)}")
        if extra:
            parts.append(f"unknown key(s): {_names(extra)}")
        _invalid("; ".join(parts))

    if type(record["schema_version"]) is not int or record["schema_version"] != SCHEMA_VERSION:
        _invalid("schema_version must be the integer 1")
    source = record["source"]
    if type(source) is not str or source not in SOURCES:
        _invalid("source must be 'simulated' or 'real'")
    sample_id = record["sample_id"]
    if type(sample_id) is not str or not _SAMPLE_ID_RE.fullmatch(sample_id):
        _invalid("sample_id must be '<source>:<lowercase canonical UUID>'")
    if sample_id.split(":", 1)[0] != source:
        _invalid("sample_id prefix must equal source")
    if type(record["station_id"]) is not str or not STATION_ID_RE.fullmatch(record["station_id"]):
        _invalid("station_id must match [A-Za-z0-9_-]{1,64}")
    if type(record["model"]) is not str or record["model"] != MODEL:
        _invalid("model must be 'DELTA 2'")
    if type(record["simulated"]) is not bool:
        _invalid("simulated must be a boolean")

    received = parse_utc(record["received_at"])
    if received is None:
        _invalid("received_at must be a UTC timestamp YYYY-MM-DDTHH:MM:SSZ")
    if not _INFLUX_MIN_S <= _epoch_s(received) <= _INFLUX_MAX_S:
        _invalid("received_at is outside the InfluxDB time range (1677-09-21 to 2262-04-11)")
    if record["device_time"] is not None:
        device = parse_utc(record["device_time"])
        if device is None:
            _invalid("device_time must be null or a UTC timestamp YYYY-MM-DDTHH:MM:SSZ")
        if device > received:
            _invalid("device_time is later than received_at")

    fields = _fields_of(record)
    for field in fields:
        value = record[field]
        if value is not None and not _storable_measurement(field, value):
            _invalid(f"{field} must be null or a valid measurement that fits a finite float")
    _check_quality(record, received, fields)

    if record["label"] != LABELS[source]:
        raise RecordError("label_mismatch", "label must be SIMULATED for simulated "
                                            "records and REAL for real records")
    if record["simulated"] is not (source == "simulated"):
        raise RecordError("label_mismatch", "simulated must equal (source == 'simulated')")


def _fields_of(record):
    return LEGACY_FIELDS if set(record) == LEGACY_RECORD_KEYS else FIELDS


def _check_quality(record, received, fields):
    quality = record["quality"]
    if not isinstance(quality, dict):
        _invalid("quality must be a JSON object")
    if set(quality) != set(fields):
        _invalid("quality must have exactly one entry per measurement field")
    for field in fields:
        entry = quality[field]
        if not isinstance(entry, dict) or set(entry) != {"status", "measured_at"}:
            _invalid(f"quality[{field!r}] must have exactly 'status' and 'measured_at'")
        status, measured_text = entry["status"], entry["measured_at"]
        if type(status) is not str or status not in QUALITY_STATUSES:
            _invalid(f"quality[{field!r}].status must be one of {', '.join(QUALITY_STATUSES)}")
        measured = None
        if measured_text is not None:
            measured = parse_utc(measured_text)
            if measured is None:
                _invalid(f"quality[{field!r}].measured_at must be null or a UTC timestamp")
            if measured > received:
                _invalid(f"quality[{field!r}].measured_at is later than received_at")
        has_time = measured is not None
        # Frozen snapshots can be stale without a known measurement time.
        frozen_unknown_time = status == "stale" and record[field] is None and not has_time
        if not frozen_unknown_time and (record[field] is not None, has_time) != _STATUS_SHAPE[status]:
            _invalid(f"{field} value and measured_at do not agree with status {status!r}")
        if has_time:
            fresh = _epoch_s(received) - _epoch_s(measured) <= FRESH_MAX_AGE_S
            if fresh is not (status == "fresh"):
                _invalid(f"quality[{field!r}].status does not agree with its age")
    if all(quality[field]["status"] == "missing" for field in fields):
        _invalid("record has no measurement (every field is missing)")


def _storable_measurement(field, value):
    if not _valid_measurement(field, value):
        return False
    try:
        return math.isfinite(float(value))
    except OverflowError:
        return False


def parse_topic(topic, root=DEFAULT_ROOT):
    """Return (station_id, source) from a telemetry topic."""
    validate_topic_root(root)
    if type(topic) is not str or not topic.startswith(root):
        raise RecordError("topic_mismatch", "topic does not start with the topic root")
    parts = topic[len(root):].split("/")
    if (len(parts) != 5 or parts[0] != "site" or parts[2] != "telemetry"
            or parts[3] != TOPIC_VERSION):
        raise RecordError("topic_mismatch", "topic must be "
                          "<root>site/<station_id>/telemetry/ecoflow_v1/<source>")
    station_id, source = parts[1], parts[4]
    if not STATION_ID_RE.fullmatch(station_id):
        raise RecordError("topic_mismatch", "topic station segment is not a valid station_id")
    if source not in SOURCES:
        raise RecordError("topic_mismatch", "topic source segment must be simulated or real")
    return station_id, source


def validate_topic_root(root):
    """Require a trailing slash and reject leading slashes, NULs and wildcards."""
    if (type(root) is not str or not root.endswith("/") or root.startswith("/")
            or "+" in root or "#" in root or "\x00" in root):
        raise ValueError("root must be a topic prefix ending with '/' "
                         "(no leading '/', no wildcards)")


def admit(topic, payload_bytes, root=DEFAULT_ROOT, allow_real=False):
    """Decode and validate a message; real records require allow_real=True."""
    validate_topic_root(root)
    if not isinstance(payload_bytes, (bytes, bytearray)):
        raise TypeError("payload_bytes must be bytes")
    try:
        record = loads_strict(bytes(payload_bytes).decode("utf-8", errors="strict"))
    except UnicodeDecodeError:
        raise RecordError("invalid_json", "payload must be UTF-8 JSON") from None
    except Rejection as exc:
        raise RecordError("invalid_json", exc.message) from None
    validate_record(record)
    station_id, source = parse_topic(topic, root)
    if station_id != record["station_id"]:
        raise RecordError("topic_mismatch", "topic station differs from the record's station_id")
    if source != record["source"]:
        raise RecordError("topic_mismatch", "topic source differs from the record's source")
    if record["source"] == "real" and allow_real is not True:
        raise RecordError("real_not_authorized",
                          "real records are refused unless allow_real is set")
    return record


def to_point(record):
    """Map a valid record to line protocol, using received_at as the storage timestamp."""
    validate_record(record)
    tags = {
        "label": record["label"],
        "model": record["model"],
        "sample_id": record["sample_id"],
        "source": record["source"],
        "station_id": record["station_id"],
    }
    fields = {"schema_version": f"{record['schema_version']}i"}
    if record["device_time"] is not None:
        fields["device_time"] = _string_field(record["device_time"])
    for field in _fields_of(record):  # an archived record maps to its original line
        value = record[field]
        entry = record["quality"][field]
        if value is not None:                       # null is left out, zero stays 0.0
            fields[field] = repr(float(value) + 0.0)  # + 0.0 turns -0.0 into 0.0
        fields[f"{field}_status"] = _string_field(entry["status"])
        if entry["measured_at"] is not None:
            fields[f"{field}_measured_at"] = _string_field(entry["measured_at"])
    tag_text = ",".join(f"{_escape_key(k)}={_escape_key(v)}" for k, v in sorted(tags.items()))
    field_text = ",".join(f"{_escape_key(k)}={v}" for k, v in sorted(fields.items()))
    timestamp = _epoch_s(parse_utc(record["received_at"]))
    line = f"{_escape_measurement(MEASUREMENT)},{tag_text} {field_text} {timestamp}"
    return Point(BUCKETS[record["source"]], line)


def _escape_measurement(text):
    return text.replace("\\", "\\\\").replace(",", "\\,").replace(" ", "\\ ")


def _escape_key(text):
    return (text.replace("\\", "\\\\").replace(",", "\\,").replace("=", "\\=")
            .replace(" ", "\\ "))


def _string_field(text):
    return '"' + text.replace("\\", "\\\\").replace('"', '\\"') + '"'


def _epoch_s(moment):
    return (moment - _EPOCH) // _SECOND


DEFAULT_LEDGER_PATH = "run/ledger.sqlite"
BUSY_TIMEOUT_MS = 5000
LEDGER_SCHEMA_VERSION = 1  # stored in PRAGMA user_version
OBSERVE_RESULTS = ("new", "duplicate", "conflict")

_LEDGER_TABLES = ("received", "conflicts", "rejects")
_LEDGER_SCHEMA = (
    """CREATE TABLE received (
        sample_id     TEXT PRIMARY KEY,
        seq           INTEGER NOT NULL UNIQUE,
        record_json   TEXT NOT NULL,
        record_sha256 TEXT NOT NULL,
        station_id    TEXT NOT NULL,
        source        TEXT NOT NULL,
        received_at   TEXT NOT NULL,
        state         TEXT NOT NULL CHECK (state IN ('received', 'stored')),
        duplicates    INTEGER NOT NULL DEFAULT 0 CHECK (duplicates >= 0),
        first_seen_at TEXT NOT NULL,
        stored_at     TEXT
    )""",
    "CREATE INDEX received_state_seq ON received (state, seq)",
    """CREATE TABLE conflicts (
        sample_id     TEXT NOT NULL,
        record_sha256 TEXT NOT NULL,
        record_json   TEXT NOT NULL,
        seen          INTEGER NOT NULL CHECK (seen >= 1),
        first_at      TEXT NOT NULL,
        last_at       TEXT NOT NULL,
        PRIMARY KEY (sample_id, record_sha256)
    )""",
    """CREATE TABLE rejects (
        id             INTEGER PRIMARY KEY AUTOINCREMENT,
        code           TEXT NOT NULL,
        topic          TEXT NOT NULL,
        payload_sha256 TEXT NOT NULL,
        payload_size   INTEGER NOT NULL CHECK (payload_size >= 0),
        at             TEXT NOT NULL
    )""",
)
_RECEIVED_COLUMNS = ("sample_id", "seq", "record_json", "record_sha256", "station_id",
                     "source", "received_at", "state", "duplicates", "first_seen_at",
                     "stored_at")


class LedgerError(Exception):
    """The ledger is invalid, closed, or missing the requested sample."""


class Ledger:
    """SQLite delivery ledger keyed by sample_id and content hash."""

    def __init__(self, path=DEFAULT_LEDGER_PATH):
        self.path = Path(path)
        self._conn = None
        self.path.parent.mkdir(parents=True, exist_ok=True)
        conn = sqlite3.connect(str(self.path), timeout=BUSY_TIMEOUT_MS / 1000,
                               isolation_level=None)
        try:
            self._open(conn)
        except sqlite3.DatabaseError as exc:
            conn.close()
            raise LedgerError(f"cannot open ledger {str(self.path)!r}: {exc}") from exc
        except BaseException:
            conn.close()
            raise
        self._conn = conn

    def _open(self, conn):
        conn.execute(f"PRAGMA busy_timeout = {BUSY_TIMEOUT_MS}")
        mode = conn.execute("PRAGMA journal_mode = WAL").fetchone()[0]
        if str(mode).lower() != "wal":
            raise LedgerError(f"ledger {str(self.path)!r} needs WAL journal mode "
                              f"(got {mode!r}); use a file on a local disk")
        conn.execute("PRAGMA synchronous = FULL")
        with _transaction(conn, "IMMEDIATE"):
            version = conn.execute("PRAGMA user_version").fetchone()[0]
            tables = {row[0] for row in conn.execute(
                "SELECT name FROM sqlite_master WHERE type = 'table'")}
            tables.discard("sqlite_sequence")
            if version == 0 and not tables:
                for statement in _LEDGER_SCHEMA:
                    conn.execute(statement)
                conn.execute(f"PRAGMA user_version = {LEDGER_SCHEMA_VERSION}")
            elif version != LEDGER_SCHEMA_VERSION or tables != set(_LEDGER_TABLES):
                raise LedgerError(f"{str(self.path)!r} is not a ledger file of "
                                  f"schema version {LEDGER_SCHEMA_VERSION}")

    def observe(self, record):
        """Record a delivery as new, duplicate, or conflict; keep the original on conflict."""
        validate_record(record)
        record_text = canonical_json(record).decode("utf-8")
        record_sha = content_sha256(record)
        sample_id = record["sample_id"]
        conn = self._connection()
        now = _now()
        with _transaction(conn, "IMMEDIATE"):
            row = conn.execute("SELECT record_sha256 FROM received WHERE sample_id = ?",
                               (sample_id,)).fetchone()
            if row is None:
                seq = conn.execute("SELECT COALESCE(MAX(seq), 0) + 1 FROM received").fetchone()[0]
                conn.execute(
                    f"INSERT INTO received ({', '.join(_RECEIVED_COLUMNS)}) "
                    f"VALUES ({', '.join('?' * len(_RECEIVED_COLUMNS))})",
                    (sample_id, seq, record_text, record_sha, record["station_id"],
                     record["source"], record["received_at"], "received", 0, now, None))
                return "new"
            if row[0] == record_sha:
                conn.execute("UPDATE received SET duplicates = duplicates + 1 "
                             "WHERE sample_id = ?", (sample_id,))
                return "duplicate"
            conn.execute(
                "INSERT INTO conflicts (sample_id, record_sha256, record_json, seen, "
                "first_at, last_at) VALUES (?, ?, ?, 1, ?, ?) "
                "ON CONFLICT (sample_id, record_sha256) DO UPDATE SET "
                "seen = seen + 1, last_at = excluded.last_at",
                (sample_id, record_sha, record_text, now, now))
            return "conflict"

    def pending(self):
        """Return unstored records in delivery order."""
        conn = self._connection()
        records = []
        for sample_id, record_text, record_sha in conn.execute(
                "SELECT sample_id, record_json, record_sha256 FROM received "
                "WHERE state = 'received' ORDER BY seq"):
            record = json.loads(record_text)
            if content_sha256(record) != record_sha:
                raise LedgerError(f"stored record for {sample_id!r} fails its sha256 check")
            records.append(record)
        return records

    def mark_stored(self, sample_id):
        """Return True if changed, False if already stored; raise for an unknown ID."""
        conn = self._connection()
        with _transaction(conn, "IMMEDIATE"):
            cursor = conn.execute(
                "UPDATE received SET state = 'stored', stored_at = ? "
                "WHERE sample_id = ? AND state = 'received'", (_now(), sample_id))
            if cursor.rowcount == 1:
                return True
            known = conn.execute("SELECT 1 FROM received WHERE sample_id = ?",
                                 (sample_id,)).fetchone()
        if known is None:
            raise LedgerError(f"sample_id {sample_id!r} was never received")
        return False

    def reject(self, code, topic, payload_bytes):
        """Count a rejection without storing the payload."""
        if code not in RECORD_ERROR_CODES:
            raise ValueError(f"unknown record error code {code!r}")
        if type(topic) is not str:
            raise TypeError("topic must be a string")
        if not isinstance(payload_bytes, (bytes, bytearray)):
            raise TypeError("payload_bytes must be bytes")
        payload = bytes(payload_bytes)
        conn = self._connection()
        with _transaction(conn, "IMMEDIATE"):
            conn.execute(
                "INSERT INTO rejects (code, topic, payload_sha256, payload_size, at) "
                "VALUES (?, ?, ?, ?, ?)",
                (code, topic, hashlib.sha256(payload).hexdigest(), len(payload), _now()))

    def counts(self):
        """Return a consistent snapshot of delivery, storage and rejection counts."""
        result = {"received": 0, "stored": 0, "pending": 0, "duplicates": 0, "conflicts": 0,
                  "rejects": {code: 0 for code in RECORD_ERROR_CODES}}
        conn = self._connection()
        with _transaction(conn, "DEFERRED"):
            received, stored, duplicates = conn.execute(
                "SELECT COUNT(*), COALESCE(SUM(state = 'stored'), 0), "
                "COALESCE(SUM(duplicates), 0) FROM received").fetchone()
            result.update(received=received, stored=stored, pending=received - stored,
                          duplicates=duplicates)
            result["conflicts"] = conn.execute(
                "SELECT COALESCE(SUM(seen), 0) FROM conflicts").fetchone()[0]
            for code, number in conn.execute(
                    "SELECT code, COUNT(*) FROM rejects GROUP BY code"):
                result["rejects"][code] = number
        return result

    def get(self, sample_id):
        row = self._connection().execute(
            f"SELECT {', '.join(_RECEIVED_COLUMNS)} FROM received WHERE sample_id = ?",
            (sample_id,)).fetchone()
        return None if row is None else dict(zip(_RECEIVED_COLUMNS, row))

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
            raise LedgerError("ledger is closed")
        return self._conn


_EPOCH = datetime(1970, 1, 1, tzinfo=timezone.utc)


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


def _invalid(message):
    raise RecordError("invalid_record", message)


def _now():
    return datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%S.%fZ")
