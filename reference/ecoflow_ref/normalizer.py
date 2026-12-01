"""DELTA 2 input envelope -> normalized station record, version 1.

Implements ``ecoflow_ref/CONTRACT.md``. Standard library only. ``normalize`` is
a pure function of its argument: no clock, state, file or network access, and
the input is never mutated.

Public API
    normalize(envelope) -> dict      the record, or raises ``Rejection``
    loads_strict(text) -> object     JSON boundary: duplicate keys rejected
    normalize_json(text) -> dict     ``normalize(loads_strict(text))``
    parse_utc(value) -> datetime | None, format_utc(dt) -> str
    Rejection                        ValueError subclass with ``.code``

Points the contract leaves open, resolved here (flagged for review):
  * ``sample_id`` syntax is ``<prefix>:<uuid>`` with a lowercase ASCII-letter
    prefix and lowercase canonical 8-4-4-4-12 UUID text. A well-formed ID whose
    prefix differs from ``source`` is ``provenance_mismatch``.
  * ``source`` must be a string and ``simulated`` a boolean (else
    ``invalid_envelope``); a string ``source`` other than ``simulated`` or
    ``real`` is ``provenance_mismatch`` (an invalid source/boolean pair).
  * ``field_times`` may be absent (treated as ``{}``) but not JSON null.
  * Invalid JSON text and duplicate JSON keys are ``invalid_envelope``.

Mapping evidence includes the approved 2026-11-23 lab observations; see CONTRACT.md.
"""

import json
import math
import re
from datetime import datetime, timedelta, timezone

SCHEMA_VERSION = 1
MODEL = "DELTA 2"
SOURCES = ("simulated", "real")
# Offline acceptance policy, not an EcoFlow refresh-rate claim (CONTRACT.md rule 5).
FRESH_MAX_AGE_S = 60

# (normalized field, literal dotted source key in ``data``), in output order.
# Evidence and units: CONTRACT.md and FIRST_CONTACT_RESULTS_2026-11-23.md.
MEASUREMENTS = (
    ("station_input_w", "pd.wattsInSum"),
    ("station_output_w", "pd.wattsOutSum"),
    ("ac_input_w", "inv.inputWatts"),
    ("ac_output_w", "inv.outputWatts"),
    ("battery_soc_pct", "bms_emsStatus.lcdShowSoc"),
    ("battery_remain_time_min", "pd.remainTime"),
)
SOURCE_KEYS = tuple(key for _, key in MEASUREMENTS)

REQUIRED_KEYS = frozenset({
    "schema_version", "sample_id", "station_id", "model", "source",
    "simulated", "received_at", "data",
})
OPTIONAL_KEYS = frozenset({"device_time", "field_times", "snapshot_stale"})

# Precedence order: when several faults exist, the earliest code wins.
REJECTION_CODES = (
    "invalid_envelope",
    "provenance_mismatch",
    "future_measurement",
    "invalid_measurement",
    "no_measurements",
)

_TIMESTAMP_RE = re.compile(
    r"([0-9]{4})-([0-9]{2})-([0-9]{2})T([0-9]{2}):([0-9]{2}):([0-9]{2})Z")
STATION_ID_RE = re.compile(r"[A-Za-z0-9_-]{1,64}")  # use with fullmatch
_SAMPLE_ID_RE = re.compile(
    r"([a-z]+):[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}")
_SECOND = timedelta(seconds=1)


class Rejection(ValueError):
    """Normalization refused. ``code`` is one of ``REJECTION_CODES``.

    ``message`` names the offending field but never echoes payload values.
    """

    def __init__(self, code, message):
        if code not in REJECTION_CODES:
            raise ValueError(f"unknown rejection code {code!r}")
        super().__init__(f"{code}: {message}")
        self.code = code
        self.message = message


def parse_utc(value):
    """Return an aware UTC datetime for ``YYYY-MM-DDTHH:MM:SSZ``, else None.

    Rejects offsets, fractions, leap seconds, numeric epochs, non-ASCII
    digits, year 0000 and impossible dates.
    """
    if type(value) is not str:
        return None
    match = _TIMESTAMP_RE.fullmatch(value)
    if match is None:
        return None
    try:
        return datetime(*map(int, match.groups()), tzinfo=timezone.utc)
    except ValueError:
        return None


def format_utc(moment):
    """Format an aware datetime with whole seconds as a contract timestamp."""
    if moment.tzinfo is None or moment.microsecond:
        raise ValueError("need an aware datetime with whole seconds")
    moment = moment.astimezone(timezone.utc)
    return (f"{moment.year:04d}-{moment.month:02d}-{moment.day:02d}T"
            f"{moment.hour:02d}:{moment.minute:02d}:{moment.second:02d}Z")


def loads_strict(text):
    """Decode JSON text, rejecting duplicate object keys and invalid JSON."""
    try:
        return json.loads(text, object_pairs_hook=_unique_object,
                          parse_constant=_reject_json_constant)
    except json.JSONDecodeError as exc:
        raise Rejection("invalid_envelope",
                        f"not valid JSON ({exc.msg} at line {exc.lineno} "
                        f"column {exc.colno})") from None
    except Rejection:
        raise
    except UnicodeDecodeError:
        raise Rejection("invalid_envelope", "not valid UTF-8 JSON") from None
    except ValueError:
        raise Rejection("invalid_envelope", "JSON number exceeds decoder limits") from None


def normalize_json(text):
    """Decode one JSON envelope strictly, then normalize it."""
    return normalize(loads_strict(text))


def normalize(envelope):
    """Validate one input envelope and return the normalized record.

    Raises ``Rejection``; no partial record is ever returned.
    """
    checked = _check_envelope(envelope)
    _check_provenance(envelope)
    _check_future(checked)
    data = envelope["data"]
    _check_values(data)
    if all(data.get(key) is None for key in SOURCE_KEYS):
        raise Rejection("no_measurements",
                        "data has no recognized non-null measurement")
    return _build(envelope, checked)


# ---- phase 1: invalid_envelope -------------------------------------------

def _check_envelope(env):
    if not isinstance(env, dict):
        _reject_envelope("envelope must be a JSON object")
    keys = set(env)
    missing = REQUIRED_KEYS - keys
    if missing:
        _reject_envelope(f"missing required key(s): {_names(missing)}")
    unknown = keys - REQUIRED_KEYS - OPTIONAL_KEYS
    if unknown:
        _reject_envelope(f"unknown top-level key(s): {_names(unknown)}")

    if type(env["schema_version"]) is not int or env["schema_version"] != SCHEMA_VERSION:
        _reject_envelope("schema_version must be the integer 1")
    if type(env["sample_id"]) is not str or not _SAMPLE_ID_RE.fullmatch(env["sample_id"]):
        _reject_envelope("sample_id must be '<source>:<lowercase canonical UUID>'")
    if type(env["station_id"]) is not str or not STATION_ID_RE.fullmatch(env["station_id"]):
        _reject_envelope("station_id must match [A-Za-z0-9_-]{1,64}")
    if type(env["model"]) is not str or env["model"] != MODEL:
        _reject_envelope("model must be 'DELTA 2'")
    if type(env["source"]) is not str:
        _reject_envelope("source must be a string")
    if type(env["simulated"]) is not bool:
        _reject_envelope("simulated must be a boolean")

    if "snapshot_stale" in env and type(env["snapshot_stale"]) is not bool:
        _reject_envelope("snapshot_stale must be a boolean")

    received = parse_utc(env["received_at"])
    if received is None:
        _reject_envelope("received_at must be a UTC timestamp YYYY-MM-DDTHH:MM:SSZ")
    device = None
    if env.get("device_time") is not None:
        device = parse_utc(env["device_time"])
        if device is None:
            _reject_envelope("device_time must be null or a UTC timestamp YYYY-MM-DDTHH:MM:SSZ")

    data = env["data"]
    if not isinstance(data, dict):
        _reject_envelope("data must be a JSON object")

    raw_times = env.get("field_times", {})
    if not isinstance(raw_times, dict):
        _reject_envelope("field_times must be a JSON object")
    field_times = {}
    for key, value in raw_times.items():
        if key not in SOURCE_KEYS:
            _reject_envelope(f"field_times key {_short(key)} is not a recognized source key")
        if key not in data:
            _reject_envelope(f"field_times key {_short(key)} does not occur in data")
        parsed = None
        if value is not None:
            parsed = parse_utc(value)
            if parsed is None:
                _reject_envelope(f"field_times[{_short(key)}] must be null or a UTC "
                                 "timestamp YYYY-MM-DDTHH:MM:SSZ")
        field_times[key] = parsed
    return {"received": received, "device": device, "field_times": field_times}


# ---- phase 2: provenance_mismatch ----------------------------------------

def _check_provenance(env):
    source = env["source"]
    if source not in SOURCES:
        raise Rejection("provenance_mismatch", "source must be 'simulated' or 'real'")
    if env["simulated"] is not (source == "simulated"):
        raise Rejection("provenance_mismatch", "simulated must equal (source == 'simulated')")
    if env["sample_id"].split(":", 1)[0] != source:
        raise Rejection("provenance_mismatch", "sample_id prefix must equal source")


# ---- phase 3: future_measurement -----------------------------------------

def _check_future(checked):
    received = checked["received"]
    if checked["device"] is not None and checked["device"] > received:
        raise Rejection("future_measurement", "device_time is later than received_at")
    for key, moment in checked["field_times"].items():
        if moment is not None and moment > received:
            raise Rejection("future_measurement",
                            f"field_times[{_short(key)}] is later than received_at")


# ---- phase 4: invalid_measurement ----------------------------------------

def _check_values(data):
    for field, key in MEASUREMENTS:
        value = data.get(key)
        if value is not None and not _valid_measurement(field, value):
            raise Rejection("invalid_measurement",
                            f"data[{_short(key)}] fails its numeric range/type requirement "
                            f"(got {_describe(value)})")


def _valid_measurement(field, value):
    # JSON numbers only, preserving signed minutes and fractional percentages.
    if type(value) not in (int, float):
        return False
    if type(value) is float and not math.isfinite(value):
        return False
    if field == "battery_soc_pct":
        return 0 <= value <= 100
    if field == "battery_remain_time_min":
        return True
    return _valid_watts(value)


def _valid_watts(value):
    # type() rather than isinstance(): bool is an int subclass and is invalid.
    if type(value) is int:
        return value >= 0
    if type(value) is float:
        return math.isfinite(value) and value >= 0
    return False


def _describe(value):
    """Name the kind of invalid value without echoing the value itself."""
    if type(value) is float and not math.isfinite(value):
        return "non-finite number"
    if type(value) in (int, float):
        return "out-of-range number"
    return {bool: "boolean", str: "string", list: "array", dict: "object"}.get(
        type(value), type(value).__name__)


# ---- record ----------------------------------------------------------------

def _build(env, checked):
    simulated = env["simulated"]
    record = {
        "schema_version": env["schema_version"],
        "sample_id": env["sample_id"],
        "station_id": env["station_id"],
        "model": env["model"],
        "source": env["source"],
        "simulated": simulated,
        "received_at": env["received_at"],
        "label": "SIMULATED" if simulated else "REAL",
        "device_time": env.get("device_time"),
    }
    data = env["data"]
    raw_times = env.get("field_times", {})
    received = checked["received"]
    quality = {}
    for field, key in MEASUREMENTS:
        value = data.get(key)
        if value is None:                                    # rule 1
            record[field] = None
            quality[field] = {"status": "missing", "measured_at": None}
            continue
        if env.get("snapshot_stale", False):
            record[field] = None
            quality[field] = {"status": "stale", "measured_at": None}
            continue
        if key in raw_times:                                 # rule 4
            measured_text, measured = raw_times[key], checked["field_times"][key]
        else:
            measured_text, measured = env.get("device_time"), checked["device"]
        if measured is None:
            record[field] = value
            quality[field] = {"status": "unknown", "measured_at": None}
            continue
        age_s = (received - measured) // _SECOND             # rule 5, whole seconds
        if age_s <= FRESH_MAX_AGE_S:
            record[field] = value
            quality[field] = {"status": "fresh", "measured_at": measured_text}
        else:
            record[field] = None
            quality[field] = {"status": "stale", "measured_at": measured_text}
    record["quality"] = quality
    return record


# ---- helpers ---------------------------------------------------------------

def _reject_envelope(message):
    raise Rejection("invalid_envelope", message)


def _reject_json_constant(value):
    raise Rejection("invalid_envelope", "nonstandard JSON numeric constant")


def _unique_object(pairs):
    obj = {}
    for key, value in pairs:
        if key in obj:
            raise Rejection("invalid_envelope", f"duplicate JSON key {_short(key)}")
        obj[key] = value
    return obj


def _short(key, limit=40):
    text = repr(key)
    return text if len(text) <= limit else text[:limit - 3] + "..."


def _names(keys):
    return ", ".join(sorted(_short(key) for key in keys))
