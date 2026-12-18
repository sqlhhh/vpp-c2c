"""Fake DELTA 2 input envelopes for tests and the offline demo (same format as the live feed).

Every payload is marked simulated (source "simulated", simulated: true, sample_id
"simulated:<uuid>"). The numbers are just test ranges, not real DELTA 2 behavior,
and the clock is made up.

Scenarios (watts):
    charge     inputs 100-800, outputs 0
    discharge  inputs 0, outputs 50-600
    idle       everything 0, battery 50%
    fault      like charge, with one fault from FAULT_KINDS in each payload

The same (seed, scenario, index) always gives the same reading. Values come from
SHA-256 instead of `random` so they don't change between Python versions.

Example:
    python3 -m ecoflow_ref.simulator charge --run demo --seed 1 --count 3
"""

import argparse
import hashlib
import json
import sys
import uuid
from datetime import timedelta

from .normalizer import MODEL, SCHEMA_VERSION, SOURCE_KEYS, STATION_ID_RE, format_utc, parse_utc

SCENARIOS = ("charge", "discharge", "idle", "fault")

# Injected faults, in cycle order. Each changes exactly one thing.
FAULT_KINDS = (
    "dropout",            # one recognized key absent from data
    "null_value",         # one recognized key is JSON null
    "stale_field",        # field_times puts one key 61-600 s before received_at
    "unknown_time",       # no device_time and no field_times
    "negative_value",     # one watt key is -1 to -500 (negative minutes are valid)
    "non_numeric_value",  # one recognized key is a numeric string such as "250"
    "future_time",        # device_time is 1-30 s after received_at
    "all_missing",        # data holds no recognized key
)

DEFAULT_STATION_ID = "sim-delta2-01"
DEFAULT_START = "2026-11-14T12:00:00Z"
DEFAULT_INTERVAL_S = 10

# Bump this when the same arguments would give different payloads, so old
# sample_ids are never reused. 2 = added the battery keys. run_local saves it per run.
GENERATION = 2
_ROOT_NAMESPACE = uuid.uuid5(uuid.NAMESPACE_URL,
                             f"urn:vpp-c2c:ecoflow_ref:simulator:v{GENERATION}")


def fault_kind(index):
    """Fault injected into payload ``index`` of a ``fault`` run."""
    return FAULT_KINDS[index % len(FAULT_KINDS)]


def simulate(scenario, run, *, seed=0, count=10, station_id=DEFAULT_STATION_ID,
             start=DEFAULT_START, interval_s=DEFAULT_INTERVAL_S):
    """Return a new list of ``count`` SIMULATED envelopes for ``scenario``.

    ``run`` names the run namespace for sample IDs: reuse a run name only to
    replay that same run. ``start`` is the synthetic ``received_at`` of
    payload 0; payload ``i`` is received ``i * interval_s`` seconds later.
    """
    if scenario not in SCENARIOS:
        raise ValueError(f"scenario must be one of {', '.join(SCENARIOS)}")
    if type(run) is not str or not run:
        raise ValueError("run must be a non-empty string")
    if type(seed) is not int:
        raise ValueError("seed must be an integer")
    if type(count) is not int or count < 0:
        raise ValueError("count must be an integer >= 0")
    if type(station_id) is not str or not STATION_ID_RE.fullmatch(station_id):
        raise ValueError("station_id must match [A-Za-z0-9_-]{1,64}")
    start_at = parse_utc(start)
    if start_at is None:
        raise ValueError("start must be a UTC timestamp YYYY-MM-DDTHH:MM:SSZ")
    if type(interval_s) is not int or interval_s < 1:
        raise ValueError("interval_s must be an integer >= 1")

    # ``count`` is excluded: payload i is the same acquisition however many are read.
    run_spec = json.dumps({"run": run, "scenario": scenario, "seed": seed,
                           "station_id": station_id, "start": start,
                           "interval_s": interval_s}, sort_keys=True)
    namespace = uuid.uuid5(_ROOT_NAMESPACE, run_spec)
    try:
        return [
            _payload(scenario, seed, index, namespace, station_id,
                     start_at + timedelta(seconds=index * interval_s))
            for index in range(count)
        ]
    except OverflowError:
        raise ValueError("synthetic timestamps exceed years 0001-9999") from None


def _payload(scenario, seed, index, namespace, station_id, received):
    lag_s = _draw(seed, scenario, index, "device_lag", 0, 2)
    payload = {
        "schema_version": SCHEMA_VERSION,
        "sample_id": f"simulated:{uuid.uuid5(namespace, str(index))}",
        "station_id": station_id,
        "model": MODEL,
        "source": "simulated",
        "simulated": True,
        "received_at": format_utc(received),
        "device_time": format_utc(received - timedelta(seconds=lag_s)),
        "data": _readings(scenario, seed, index),
    }
    if scenario == "fault":
        _inject_fault(payload, seed, index, received)
    return payload


def _readings(scenario, seed, index):
    def draw(key, low, high):
        return _draw(seed, scenario, index, key, low, high)

    battery = {"bms_emsStatus.lcdShowSoc": draw("soc", 1, 99),
               "pd.remainTime": draw("remain_time", 1, 120)}
    if scenario == "idle":
        return {**{key: 0 for key in SOURCE_KEYS}, "bms_emsStatus.lcdShowSoc": 50}
    if scenario == "discharge":
        battery["pd.remainTime"] *= -1
        return {**battery, "pd.wattsInSum": 0, "pd.wattsOutSum": draw("pd.wattsOutSum", 50, 600),
                "inv.inputWatts": 0, "inv.outputWatts": draw("inv.outputWatts", 50, 600)}
    # charge, and the base readings of every fault payload
    return {**battery, "pd.wattsInSum": draw("pd.wattsInSum", 100, 800), "pd.wattsOutSum": 0,
            "inv.inputWatts": draw("inv.inputWatts", 100, 800), "inv.outputWatts": 0}


def _inject_fault(payload, seed, index, received):
    def draw(label, low, high):
        return _draw(seed, "fault", index, label, low, high)

    kind = fault_kind(index)
    key = SOURCE_KEYS[draw("fault_key", 0, len(SOURCE_KEYS) - 1)]
    data = payload["data"]
    if kind == "dropout":
        del data[key]
    elif kind == "null_value":
        data[key] = None
    elif kind == "stale_field":
        stale_at = received - timedelta(seconds=draw("stale_age", 61, 600))
        payload["field_times"] = {key: format_utc(stale_at)}
    elif kind == "unknown_time":
        del payload["device_time"]
    elif kind == "negative_value":
        # Signed negative minutes are valid; target a watt field for this fault.
        key = SOURCE_KEYS[draw("fault_key", 0, 3)]
        data[key] = -draw("negative", 1, 500)
    elif kind == "non_numeric_value":
        data[key] = str(draw("numeric_string", 100, 800))
    elif kind == "future_time":
        payload["device_time"] = format_utc(received + timedelta(seconds=draw("skew", 1, 30)))
    elif kind == "all_missing":
        payload["data"] = {}


def _draw(seed, scenario, index, label, low, high):
    """Deterministic integer in [low, high] from SHA-256 of the inputs."""
    digest = hashlib.sha256(f"{seed}|{scenario}|{index}|{label}".encode()).digest()
    return low + int.from_bytes(digest[:8], "big") % (high - low + 1)


def main(argv=None):
    parser = argparse.ArgumentParser(
        prog="python3 -m ecoflow_ref.simulator",
        description="Print SIMULATED DELTA 2 envelopes as JSON lines (offline).")
    parser.add_argument("scenario", choices=SCENARIOS)
    parser.add_argument("--run", required=True,
                        help="run name; reuse it only to replay the same run")
    parser.add_argument("--seed", type=int, default=0)
    parser.add_argument("--count", type=int, default=10)
    parser.add_argument("--station-id", default=DEFAULT_STATION_ID)
    parser.add_argument("--start", default=DEFAULT_START)
    parser.add_argument("--interval-s", type=int, default=DEFAULT_INTERVAL_S)
    args = parser.parse_args(argv)
    try:
        payloads = simulate(args.scenario, args.run, seed=args.seed, count=args.count,
                            station_id=args.station_id, start=args.start,
                            interval_s=args.interval_s)
    except ValueError as exc:
        parser.error(str(exc))
    for payload in payloads:
        print(json.dumps(payload, sort_keys=True))
    return 0


if __name__ == "__main__":
    sys.exit(main())
