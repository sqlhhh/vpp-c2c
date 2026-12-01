"""Simulator tests, including simulator -> normalizer integration.

Everything here is SIMULATED. Run from the work dir:
    python3 -m unittest discover -s reference/ecoflow_ref/tests
"""

import contextlib
import io
import json
import sys
import unittest
from pathlib import Path

_PACKAGE_PARENT = str(Path(__file__).resolve().parents[2])  # .../vpp-c2c
if _PACKAGE_PARENT not in sys.path:
    sys.path.insert(0, _PACKAGE_PARENT)

from ecoflow_ref import normalizer, simulator  # noqa: E402
from ecoflow_ref.simulator import FAULT_KINDS, SCENARIOS, fault_kind, simulate  # noqa: E402

SOURCE_KEYS = set(normalizer.SOURCE_KEYS)
ENVELOPE_KEYS = normalizer.REQUIRED_KEYS | normalizer.OPTIONAL_KEYS
SEEDS = (0, 1, 42)
COUNT = 2 * len(FAULT_KINDS)
FIELD_BY_KEY = {key: field for field, key in normalizer.MEASUREMENTS}


def all_payloads(run="t"):
    for scenario in SCENARIOS:
        for seed in SEEDS:
            for payload in simulate(scenario, run, seed=seed, count=COUNT):
                yield scenario, seed, payload


def outcome_code(payload):
    try:
        normalizer.normalize(payload)
    except normalizer.Rejection as exc:
        return exc.code
    return None


class SimulatedProvenanceTests(unittest.TestCase):
    def test_every_payload_is_simulated_and_in_contract_shape(self):
        for scenario, seed, payload in all_payloads():
            with self.subTest(scenario=scenario, seed=seed, sample_id=payload["sample_id"]):
                self.assertIs(payload["simulated"], True)
                self.assertEqual(payload["source"], "simulated")
                self.assertTrue(payload["sample_id"].startswith("simulated:"))
                self.assertEqual(payload["model"], "DELTA 2")
                self.assertEqual(payload["schema_version"], 1)
                self.assertTrue(normalizer.REQUIRED_KEYS <= set(payload) <= ENVELOPE_KEYS)
                self.assertTrue(set(payload.get("field_times", {})) <= set(payload["data"]))

    def test_no_invented_measurement_keys(self):
        for scenario, seed, payload in all_payloads():
            with self.subTest(scenario=scenario, seed=seed):
                self.assertTrue(set(payload["data"]) <= SOURCE_KEYS, sorted(payload["data"]))

    def test_scenario_names_never_enter_payloads(self):
        for scenario, seed, payload in all_payloads():
            with self.subTest(scenario=scenario, seed=seed):
                text = json.dumps(payload)
                for name in SCENARIOS + FAULT_KINDS:
                    self.assertNotIn(name, text)

    def test_every_payload_normalizes_as_simulated_or_is_a_fault(self):
        for scenario, seed, payload in all_payloads():
            try:
                record = normalizer.normalize(payload)
            except normalizer.Rejection:
                self.assertEqual(scenario, "fault")
                continue
            self.assertEqual(record["label"], "SIMULATED")
            self.assertEqual(record["sample_id"], payload["sample_id"])


class DeterminismTests(unittest.TestCase):
    def test_same_arguments_same_payloads(self):
        for scenario in SCENARIOS:
            first = simulate(scenario, "replay", seed=9, count=COUNT)
            second = simulate(scenario, "replay", seed=9, count=COUNT)
            self.assertEqual(json.dumps(first, sort_keys=True), json.dumps(second, sort_keys=True))

    def test_reading_more_of_a_run_keeps_earlier_ids(self):
        short = simulate("charge", "replay", seed=9, count=3)
        longer = simulate("charge", "replay", seed=9, count=6)
        self.assertEqual(longer[:3], short)

    def test_golden_values_are_stable(self):
        # Pinned so a replay on another machine or Python version can be checked.
        first = simulate("charge", "golden", seed=7, count=2)
        self.assertEqual([p["data"] for p in first], GOLDEN_CHARGE_SEED7_DATA)
        self.assertEqual(first[0]["sample_id"], GOLDEN_CHARGE_SEED7_ID0)

    def test_seed_changes_readings(self):
        one = [p["data"] for p in simulate("charge", "s", seed=1, count=COUNT)]
        two = [p["data"] for p in simulate("charge", "s", seed=2, count=COUNT)]
        self.assertNotEqual(one, two)

    def test_new_run_same_seed_same_readings_new_ids(self):
        a = simulate("discharge", "run-a", seed=3, count=COUNT)
        b = simulate("discharge", "run-b", seed=3, count=COUNT)
        self.assertEqual([p["data"] for p in a], [p["data"] for p in b])
        self.assertTrue({p["sample_id"] for p in a}.isdisjoint(p["sample_id"] for p in b))

    def test_other_argument_changes_give_new_ids(self):
        base = simulate("idle", "r", seed=0, count=1)[0]["sample_id"]
        for kwargs in ({"seed": 1}, {"station_id": "sim-delta2-02"},
                       {"start": "2026-11-14T13:00:00Z"}, {"interval_s": 5}):
            with self.subTest(kwargs=kwargs):
                changed = simulate("idle", "r", count=1, **dict({"seed": 0}, **kwargs))
                self.assertNotEqual(changed[0]["sample_id"], base)

    def test_sample_ids_unique_and_canonical(self):
        ids = [payload["sample_id"] for _, _, payload in all_payloads()]
        self.assertEqual(len(ids), len(set(ids)))
        for sample_id in ids:
            self.assertRegex(sample_id, r"\Asimulated:[0-9a-f]{8}(-[0-9a-f]{4}){3}-[0-9a-f]{12}\Z")

    def test_returned_payloads_are_independent_objects(self):
        first = simulate("charge", "m", count=2)
        first[0]["data"]["pd.wattsInSum"] = -1
        self.assertNotEqual(simulate("charge", "m", count=2)[0]["data"]["pd.wattsInSum"], -1)


class ScenarioShapeTests(unittest.TestCase):
    def test_synthetic_clock(self):
        payloads = simulate("idle", "clock", count=5, start="2026-11-14T23:59:40Z", interval_s=10)
        received = [p["received_at"] for p in payloads]
        self.assertEqual(received, ["2026-11-14T23:59:40Z", "2026-11-14T23:59:50Z",
                                    "2026-11-15T00:00:00Z", "2026-11-15T00:00:10Z",
                                    "2026-11-15T00:00:20Z"])
        for payload in payloads:
            lag = (normalizer.parse_utc(payload["received_at"])
                   - normalizer.parse_utc(payload["device_time"])).total_seconds()
            self.assertIn(lag, (0, 1, 2))

    def test_charge_discharge_idle_shapes(self):
        for seed in SEEDS:
            for p in simulate("charge", "shape", seed=seed, count=COUNT):
                d = p["data"]
                self.assertTrue(100 <= d["pd.wattsInSum"] <= 800)
                self.assertTrue(100 <= d["inv.inputWatts"] <= 800)
                self.assertEqual((d["pd.wattsOutSum"], d["inv.outputWatts"]), (0, 0))
            for p in simulate("discharge", "shape", seed=seed, count=COUNT):
                d = p["data"]
                self.assertEqual((d["pd.wattsInSum"], d["inv.inputWatts"]), (0, 0))
                self.assertTrue(50 <= d["pd.wattsOutSum"] <= 600)
                self.assertTrue(50 <= d["inv.outputWatts"] <= 600)
            for p in simulate("idle", "shape", seed=seed, count=COUNT):
                self.assertEqual(p["data"], {**{key: 0 for key in normalizer.SOURCE_KEYS},
                                              "bms_emsStatus.lcdShowSoc": 50})

    def test_synthetic_battery_ranges_and_time_direction(self):
        for scenario in ("charge", "discharge", "idle"):
            for p in simulate(scenario, "battery", count=COUNT):
                d = p["data"]
                self.assertTrue(0 <= d["bms_emsStatus.lcdShowSoc"] <= 100)
                minutes = d["pd.remainTime"]
                if scenario == "charge":
                    self.assertGreater(minutes, 0)
                elif scenario == "discharge":
                    self.assertLess(minutes, 0)
                else:
                    self.assertEqual(minutes, 0)

    def test_clean_scenarios_normalize_fresh_with_values_copied(self):
        for scenario in ("charge", "discharge", "idle"):
            for payload in simulate(scenario, "clean", seed=5, count=COUNT):
                record = normalizer.normalize(payload)
                for field, key in normalizer.MEASUREMENTS:
                    self.assertEqual(record[field], payload["data"][key])
                    self.assertEqual(record["quality"][field]["status"], "fresh")


class FaultScenarioTests(unittest.TestCase):
    def test_fault_cycle_order(self):
        self.assertEqual([fault_kind(i) for i in range(len(FAULT_KINDS))], list(FAULT_KINDS))
        self.assertEqual(fault_kind(len(FAULT_KINDS)), FAULT_KINDS[0])

    def test_fault_outcomes(self):
        rejected = {"negative_value": "invalid_measurement",
                    "non_numeric_value": "invalid_measurement",
                    "future_time": "future_measurement",
                    "all_missing": "no_measurements"}
        for seed in SEEDS:
            for index, payload in enumerate(simulate("fault", "faults", seed=seed, count=COUNT)):
                kind = fault_kind(index)
                with self.subTest(seed=seed, index=index, kind=kind):
                    if kind in rejected:
                        self.assertEqual(outcome_code(payload), rejected[kind])
                        continue
                    statuses = [q["status"] for q in
                                normalizer.normalize(payload)["quality"].values()]
                    if kind == "dropout":
                        self.assertEqual(len(payload["data"]), 5)
                        self.assertEqual(sorted(statuses), ["fresh"] * 5 + ["missing"])
                    elif kind == "null_value":
                        self.assertEqual(list(payload["data"].values()).count(None), 1)
                        self.assertEqual(sorted(statuses), ["fresh"] * 5 + ["missing"])
                    elif kind == "stale_field":
                        (key,) = payload["field_times"]
                        record = normalizer.normalize(payload)
                        self.assertIsNone(record[FIELD_BY_KEY[key]])
                        self.assertEqual(sorted(statuses), ["fresh"] * 5 + ["stale"])
                    elif kind == "unknown_time":
                        self.assertNotIn("device_time", payload)
                        self.assertEqual(statuses, ["unknown"] * 6)
                    else:
                        self.fail(f"unhandled fault kind {kind}")


class ArgumentAndCliTests(unittest.TestCase):
    def test_invalid_arguments(self):
        cases = (
            (("solar", "r"), {}), (("charge", ""), {}), (("charge", None), {}),
            (("charge", "r"), {"seed": "1"}), (("charge", "r"), {"seed": True}),
            (("charge", "r"), {"count": -1}), (("charge", "r"), {"count": 1.0}),
            (("charge", "r"), {"station_id": "bad id"}),
            (("charge", "r"), {"start": "2026-11-14T12:00:00+00:00"}),
            (("charge", "r"), {"interval_s": 0}),
        )
        for args, kwargs in cases:
            with self.subTest(args=args, kwargs=kwargs):
                with self.assertRaises(ValueError):
                    simulate(*args, **kwargs)

    def test_clock_overflow_is_a_validation_error(self):
        for start, count, interval in (
            ("0001-01-01T00:00:00Z", 1, 10),
            ("9999-12-31T23:59:59Z", 2, 10),
        ):
            with self.subTest(start=start):
                with self.assertRaisesRegex(ValueError, "synthetic timestamps"):
                    simulate("charge", "edge", start=start, count=count,
                             interval_s=interval)
        with contextlib.redirect_stderr(io.StringIO()):
            with self.assertRaises(SystemExit) as ctx:
                simulator.main(["charge", "--run", "edge", "--count", "2",
                                "--start", "9999-12-31T23:59:59Z"])
        self.assertEqual(ctx.exception.code, 2)

    def test_zero_count(self):
        self.assertEqual(simulate("idle", "r", count=0), [])

    def test_cli_prints_json_lines(self):
        out = io.StringIO()
        with contextlib.redirect_stdout(out):
            status = simulator.main(["fault", "--run", "cli", "--seed", "3", "--count", "4"])
        self.assertEqual(status, 0)
        lines = out.getvalue().splitlines()
        self.assertEqual([json.loads(line) for line in lines],
                         simulate("fault", "cli", seed=3, count=4))

    def test_cli_requires_run_and_rejects_bad_values(self):
        for argv in (["charge"], ["charge", "--run", "x", "--count", "-1"]):
            with self.subTest(argv=argv):
                with contextlib.redirect_stderr(io.StringIO()):
                    with self.assertRaises(SystemExit) as ctx:
                        simulator.main(argv)
                self.assertNotEqual(ctx.exception.code, 0)


# Regression pin (SIMULATED), extended for battery fields on 2026-11-23.
GOLDEN_CHARGE_SEED7_DATA = [
    {"pd.wattsInSum": 310, "pd.wattsOutSum": 0, "inv.inputWatts": 189, "inv.outputWatts": 0,
     "bms_emsStatus.lcdShowSoc": 67, "pd.remainTime": 95},
    {"pd.wattsInSum": 437, "pd.wattsOutSum": 0, "inv.inputWatts": 429, "inv.outputWatts": 0,
     "bms_emsStatus.lcdShowSoc": 1, "pd.remainTime": 29},
]
GOLDEN_CHARGE_SEED7_ID0 = "simulated:89c85139-2b40-5617-be34-5fa3d4aca6d8"


if __name__ == "__main__":
    unittest.main()
