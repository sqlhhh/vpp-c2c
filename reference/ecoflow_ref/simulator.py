"""Deterministic SIMULATED DELTA 2 input envelopes, in the CONTRACT.md format.

Every payload has ``source: "simulated"``, ``simulated: true`` and a
``simulated:<uuid>`` sample ID. Nothing here describes real DELTA 2 behaviour:
  * the watt ranges below are arbitrary test ranges, not device specifications;
  * each reading is drawn independently, so no cross-field relationship
    (balance, overlap or AC/total ordering) is asserted;
  * six source keys are emitted using the contract mappings; synthetic SoC
    and signed minutes are test values, not a battery model;
  * the clock is synthetic: ``interval_s`` is not an EcoFlow cadence.
Scenario names are test metadata. They are never written into a payload.

Scenarios (watts)
    charge     pd.wattsInSum and inv.inputWatts 100-800 each; both outputs 0
    discharge  both inputs 0; pd.wattsOutSum and inv.outputWatts 50-600 each
    idle       all four watts 0; battery 50%, remaining time 0
    fault      charge-shaped readings with one injected fault per payload;
               payload ``i`` gets ``FAULT_KINDS[i % len(FAULT_KINDS)]``
Battery: charge/fault 1-99%, +1..120 minutes; discharge 1-99%, -120..-1 minutes.
``device_time`` trails ``received_at`` by 0-2 s unless a fault changes it.

Determinism
    Readings depend only on (seed, scenario, index), and come from SHA-256
    rather than ``random`` so they are stable across Python versions. Sample
    IDs are uuid5 values inside a run namespace derived from every argument
    except ``count``: replaying the same run (or reading more of it) reproduces
    them, and any other change (including a new ``run`` name with the same
    seed, which repeats the readings) gives new IDs.

Command line (offline, prints JSON lines):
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

# Bump when the same arguments yield different payloads, so a changed
# acquisition never reuses an earlier sample_id. 2 = battery keys (2026-11-23).
# Callers that persist a run for resumption must record it (run_local does).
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
