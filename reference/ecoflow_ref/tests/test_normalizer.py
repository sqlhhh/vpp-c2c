"""Normalizer tests: every contract fixture, then rule-level cases.

All inputs here are SIMULATED synthetic test data. Run from the work dir:
    python3 -m unittest discover -s reference/ecoflow_ref/tests
"""

import copy
import json
import math
import sys
import unittest
from pathlib import Path

_PACKAGE_PARENT = str(Path(__file__).resolve().parents[2])  # .../vpp-c2c
if _PACKAGE_PARENT not in sys.path:
    sys.path.insert(0, _PACKAGE_PARENT)

from ecoflow_ref import normalizer  # noqa: E402
from ecoflow_ref.normalizer import Rejection, normalize  # noqa: E402

FIXTURE_DIR = Path(__file__).resolve().parent / "fixtures" / "contract"
FIXTURE_BASE_KEYS = {"name", "label", "simulated", "input"}
OUTCOME_KEYS = ("expected", "expected_rejection")
MIN_FIXTURES = 24  # 21 original examples + 2 battery examples + reader-stale

RECORD_KEYS = {
    "schema_version", "sample_id", "station_id", "model", "source", "simulated",
    "received_at", "label", "device_time", "station_input_w", "station_output_w",
    "ac_input_w", "ac_output_w", "battery_soc_pct", "battery_remain_time_min", "quality",
}
WATT_FIELDS = ("station_input_w", "station_output_w", "ac_input_w", "ac_output_w")
FIELDS = WATT_FIELDS + ("battery_soc_pct", "battery_remain_time_min")
_DROP = object()


def json_equal(a, b):
    """Decoded-JSON equality: key order ignored, numbers compared numerically,
    booleans and null never equal to numbers."""
    if isinstance(a, bool) or isinstance(b, bool):
        return type(a) is type(b) and a == b
    number = (int, float)
    if isinstance(a, number) or isinstance(b, number):
        return isinstance(a, number) and isinstance(b, number) and a == b
    if isinstance(a, dict) and isinstance(b, dict):
        return a.keys() == b.keys() and all(json_equal(a[k], b[k]) for k in a)
    if isinstance(a, list) and isinstance(b, list):
        return len(a) == len(b) and all(map(json_equal, a, b))
    return type(a) is type(b) and a == b


def outcome(envelope):
    """Normalize, converting a Rejection to the fixture's expected_rejection form."""
    try:
        return {"expected": normalize(envelope)}
    except Rejection as exc:
        return {"expected_rejection": {"code": exc.code}}


def load_fixtures():
    paths = sorted(FIXTURE_DIR.glob("*.json"))
    return [(path, normalizer.loads_strict(path.read_text(encoding="utf-8")))
            for path in paths]


def make_envelope(**overrides):
    """A valid SIMULATED envelope; keyword overrides replace keys, _DROP removes."""
    env = {
        "schema_version": 1,
        "sample_id": "simulated:00000000-0000-4000-8000-0000000000aa",
        "station_id": "sim-delta2-01",
        "model": "DELTA 2",
        "source": "simulated",
        "simulated": True,
        "received_at": "2026-11-14T12:00:00Z",
        "device_time": "2026-11-14T12:00:00Z",
        "data": {"pd.wattsInSum": 100, "pd.wattsOutSum": 0,
                 "inv.inputWatts": 100, "inv.outputWatts": 0},
    }
    for key, value in overrides.items():
        if value is _DROP:
            env.pop(key)
        else:
            env[key] = value
    return env


class SnapshotStaleTests(unittest.TestCase):
    def test_flag_false_matches_absent_and_true_overrides_known_times(self):
        env = make_envelope()
        original = copy.deepcopy(env)
        self.assertEqual(normalize(env), normalize(dict(env, snapshot_stale=False)))
        record = normalize(dict(env, snapshot_stale=True))
        for name in WATT_FIELDS:
            self.assertIsNone(record[name])
            self.assertEqual(record['quality'][name], {'status': 'stale', 'measured_at': None})
        self.assertEqual(env, original)

    def test_flag_is_strict_boolean(self):
        for value in (None, 0, 1, 'true', [], {}):
            with self.subTest(value=value), self.assertRaises(Rejection) as caught:
                normalize(make_envelope(snapshot_stale=value))
            self.assertEqual(caught.exception.code, 'invalid_envelope')

    def test_flag_does_not_bypass_validation(self):
        for overrides, code in (({'data': {'pd.wattsInSum': -1}}, 'invalid_measurement'),
                                ({'data': {}}, 'no_measurements'),
                                ({'device_time': '2026-11-14T12:00:01Z'}, 'future_measurement')):
            with self.subTest(code=code), self.assertRaises(Rejection) as caught:
                normalize(make_envelope(snapshot_stale=True, **overrides))
            self.assertEqual(caught.exception.code, code)


class ContractFixtureTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.fixtures = load_fixtures()

    def test_fixture_set_is_present_and_unique(self):
        self.assertGreaterEqual(len(self.fixtures), MIN_FIXTURES)
        names = [fixture["name"] for _, fixture in self.fixtures]
        self.assertEqual(len(names), len(set(names)))

    def test_fixture_shape(self):
        for path, fixture in self.fixtures:
            with self.subTest(fixture=path.name):
                present = [key for key in OUTCOME_KEYS if key in fixture]
                self.assertEqual(len(present), 1, "exactly one outcome key")
                self.assertEqual(set(fixture), FIXTURE_BASE_KEYS | set(present))
                self.assertEqual(fixture["label"], "SIMULATED")
                self.assertIs(fixture["simulated"], True)
                self.assertEqual(path.stem.split("_", 1)[1], fixture["name"])
                if "expected_rejection" in fixture:
                    self.assertEqual(set(fixture["expected_rejection"]), {"code"})
                    self.assertIn(fixture["expected_rejection"]["code"],
                                  normalizer.REJECTION_CODES)
                else:
                    self.assertEqual(fixture["expected"]["label"], "SIMULATED")

    def test_every_fixture(self):
        for path, fixture in self.fixtures:
            with self.subTest(fixture=path.name):
                envelope = fixture["input"]
                before = copy.deepcopy(envelope)
                want = {key: fixture[key] for key in OUTCOME_KEYS if key in fixture}
                got = outcome(envelope)
                self.assertTrue(json_equal(got, want), f"\n got: {got}\nwant: {want}")
                self.assertTrue(json_equal(envelope, before), "input was mutated")
                if "expected" in got:  # strict JSON round trip, no NaN/inf
                    text = json.dumps(got["expected"], allow_nan=False)
                    self.assertTrue(json_equal(json.loads(text), got["expected"]))

    def test_every_fixture_through_json_text(self):
        for path, fixture in self.fixtures:
            with self.subTest(fixture=path.name):
                text = json.dumps(fixture["input"])
                try:
                    got = {"expected": normalizer.normalize_json(text)}
                except Rejection as exc:
                    got = {"expected_rejection": {"code": exc.code}}
                want = {key: fixture[key] for key in OUTCOME_KEYS if key in fixture}
                self.assertTrue(json_equal(got, want), path.name)


class NormalizerRuleTests(unittest.TestCase):
    def assertRejects(self, envelope, code):
        with self.assertRaises(Rejection) as ctx:
            normalize(envelope)
        self.assertEqual(ctx.exception.code, code, ctx.exception.message)
        return ctx.exception

    # ---- output shape and provenance -----------------------------------

    def test_valid_envelope_output_shape(self):
        record = normalize(make_envelope())
        self.assertEqual(set(record), RECORD_KEYS)
        self.assertEqual(set(record["quality"]), set(FIELDS))
        for field, entry in record["quality"].items():
            self.assertEqual(set(entry), {"status", "measured_at"})
            self.assertEqual(entry["status"], "fresh" if field in WATT_FIELDS else "missing")
        self.assertEqual(record["label"], "SIMULATED")

    def test_real_source_is_labelled_real(self):
        # Synthetic test input: proves the label mapping, not real collection.
        record = normalize(make_envelope(
            source="real", simulated=False,
            sample_id="real:00000000-0000-4000-8000-0000000000aa"))
        self.assertEqual(record["label"], "REAL")
        self.assertIs(record["simulated"], False)

    def test_unknown_data_keys_are_ignored_not_copied(self):
        data = dict(make_envelope()["data"], **{"bms_bmsStatus.soc": 55, "site.load_w": 9})
        record = normalize(make_envelope(data=data))
        self.assertEqual(set(record), RECORD_KEYS)
        self.assertNotIn("55", json.dumps(record))

    def test_mapping_matches_reviewed_community_keys(self):
        # Independent of implementation constants; no sum or inferred site reading.
        env = make_envelope(data={
            "pd.wattsInSum": 101, "pd.wattsOutSum": 202,
            "inv.inputWatts": 303, "inv.outputWatts": 404,
            "site.load_w": 999, "solar.production_w": 999,
            "grid.import_w": 999, "grid.export_w": 999,
            "battery.net_power_w": 999, "pd.chgPowerAC": 999,
            "mode": "charging", "fault": True,
        })
        record = normalize(env)
        self.assertEqual(set(record), RECORD_KEYS)
        self.assertEqual([record[k] for k in WATT_FIELDS], [101, 202, 303, 404])
        self.assertEqual(set(record["quality"]), set(FIELDS))

    def test_value_types_preserved(self):
        for value in (0, 0.0, 1.5, 10 ** 30):
            with self.subTest(value=value):
                data = {"pd.wattsInSum": value}
                record = normalize(make_envelope(data=data))
                self.assertIs(type(record["station_input_w"]), type(value))
                self.assertEqual(record["station_input_w"], value)

    def test_stateless_and_deterministic(self):
        stale = make_envelope(received_at="2026-11-14T12:05:00Z")
        fresh = make_envelope()
        first = normalize(fresh)
        normalize(stale)
        self.assertEqual(normalize(fresh), first)
        self.assertEqual(first["quality"]["station_input_w"]["status"], "fresh")

    def test_absent_and_null_device_time(self):
        for env in (make_envelope(device_time=_DROP), make_envelope(device_time=None)):
            record = normalize(env)
            self.assertIsNone(record["device_time"])
            self.assertEqual(record["station_input_w"], 100)
            self.assertEqual(record["quality"]["station_input_w"],
                             {"status": "unknown", "measured_at": None})

    # ---- invalid_envelope ------------------------------------------------

    def test_non_object_envelope(self):
        for env in ([], "envelope", None, 1):
            self.assertRejects(env, "invalid_envelope")

    def test_each_required_key(self):
        for key in normalizer.REQUIRED_KEYS:
            with self.subTest(key=key):
                self.assertRejects(make_envelope(**{key: _DROP}), "invalid_envelope")

    def test_unknown_top_level_key(self):
        for key, value in (("scenario", "charge"), ("label", "REAL"),
                           ("provenance", {"source": "real"}), ("pd.wattsInSum", 5)):
            with self.subTest(key=key):
                self.assertRejects(make_envelope(**{key: value}), "invalid_envelope")

    def test_non_object_data_or_field_times(self):
        for override in ({"data": []}, {"data": None}, {"data": "x"},
                         {"field_times": None}, {"field_times": []}):
            with self.subTest(override=override):
                self.assertRejects(make_envelope(**override), "invalid_envelope")

    def test_schema_version(self):
        for value in (True, 1.0, 2, 0, "1", None):
            with self.subTest(value=value):
                self.assertRejects(make_envelope(schema_version=value), "invalid_envelope")

    def test_sample_id_syntax(self):
        uuid_text = "00000000-0000-4000-8000-0000000000aa"
        for value in (uuid_text, f"simulated:{uuid_text.upper()}",
                      f"simulated:{{{uuid_text}}}", f"simulated:{uuid_text.replace('-', '')}",
                      f"simulated:{uuid_text}\n", f"Simulated:{uuid_text}",
                      f"simulated:{uuid_text}:x", "", 7, None):
            with self.subTest(value=value):
                self.assertRejects(make_envelope(sample_id=value), "invalid_envelope")

    def test_station_id_syntax(self):
        for value in ("", "a" * 65, "sim delta", "sim-delta2-01\n", "simé", 5, None):
            with self.subTest(value=value):
                self.assertRejects(make_envelope(station_id=value), "invalid_envelope")
        for value in ("a" * 64, "A_b-9"):
            self.assertEqual(normalize(make_envelope(station_id=value))["station_id"], value)

    def test_model(self):
        for value in ("DELTA2", "delta 2", "DELTA 2 Max", None):
            with self.subTest(value=value):
                self.assertRejects(make_envelope(model=value), "invalid_envelope")

    def test_source_and_simulated_types(self):
        self.assertRejects(make_envelope(source=1), "invalid_envelope")
        for value in ("true", 1, None):
            with self.subTest(value=value):
                self.assertRejects(make_envelope(simulated=value), "invalid_envelope")

    def test_timestamp_syntax(self):
        bad = ("2026-11-14T12:00:00", "2026-11-14T12:00:00.5Z", "2026-11-14T12:00:00+00:00",
               "2026-11-14 12:00:00Z", "2026-11-14T12:00:00z", "2026-11-14T12:00:60Z",
               "2026-11-14T24:00:00Z", "2026-02-30T12:00:00Z", "0000-01-01T00:00:00Z",
               "２026-11-14T12:00:00Z", "٢026-11-14T12:00:00Z", "26-11-14T12:00:00Z",
               "", 1763121600, None)
        for value in bad:
            with self.subTest(key="received_at", value=value):
                self.assertRejects(make_envelope(received_at=value), "invalid_envelope")
            if value is not None:  # null device_time is legal
                with self.subTest(key="device_time", value=value):
                    self.assertRejects(make_envelope(device_time=value), "invalid_envelope")
            if value is not None:
                with self.subTest(key="field_times", value=value):
                    self.assertRejects(make_envelope(field_times={"pd.wattsInSum": value}),
                                       "invalid_envelope")

    def test_timestamp_range_edges(self):
        for text in ("0001-01-01T00:00:00Z", "9999-12-31T23:59:59Z", "2028-02-29T00:00:00Z"):
            with self.subTest(text=text):
                moment = normalizer.parse_utc(text)
                self.assertIsNotNone(moment)
                self.assertEqual(normalizer.format_utc(moment), text)

    def test_field_times_keys(self):
        for times in ({"bms_bmsStatus.soc": None}, {"pd": None},
                      {"inv.outputWatts": "2026-11-14T12:00:00Z"}):
            data = {"pd.wattsInSum": 100}
            with self.subTest(times=times):
                self.assertRejects(make_envelope(data=data, field_times=times),
                                   "invalid_envelope")

    def test_field_time_validated_when_value_null(self):
        data = {"pd.wattsInSum": 100, "pd.wattsOutSum": None}
        self.assertRejects(make_envelope(data=data,
                                         field_times={"pd.wattsOutSum": "yesterday"}),
                           "invalid_envelope")

    # ---- provenance_mismatch ---------------------------------------------

    def test_provenance_mismatch(self):
        cases = (
            {"source": "fake"},
            {"simulated": False},
            {"source": "real", "sample_id": "real:00000000-0000-4000-8000-0000000000aa"},
            {"sample_id": "real:00000000-0000-4000-8000-0000000000aa"},
            {"source": "real", "simulated": False},
        )
        for override in cases:
            with self.subTest(override=override):
                self.assertRejects(make_envelope(**override), "provenance_mismatch")

    # ---- future_measurement ----------------------------------------------

    def test_future_device_time_even_when_every_field_overridden(self):
        times = {key: "2026-11-14T12:00:00Z" for key in normalizer.SOURCE_KEYS}
        data = dict(make_envelope()["data"], **{
            "bms_emsStatus.lcdShowSoc": 50, "pd.remainTime": 56})
        self.assertRejects(make_envelope(data=data, device_time="2026-11-14T12:00:01Z", field_times=times),
                           "future_measurement")

    def test_future_field_time(self):
        self.assertRejects(make_envelope(field_times={"inv.inputWatts": "2026-11-14T12:00:01Z"}),
                           "future_measurement")

    # ---- invalid_measurement / no_measurements -------------------------

    def test_invalid_values(self):
        for value in (True, False, "100", "", [100], {"value": 100}, -1, -0.5,
                      math.nan, math.inf, -math.inf):
            with self.subTest(value=value):
                data = {"pd.wattsInSum": 0, "inv.outputWatts": value}
                self.assertRejects(make_envelope(data=data), "invalid_measurement")

    def test_no_measurements(self):
        for data in ({}, {"pd.wattsInSum": None}, {"site.grid_export_w": 5},
                     {"pd": {"wattsInSum": 5}}):
            with self.subTest(data=data):
                self.assertRejects(make_envelope(data=data), "no_measurements")

    # ---- precedence --------------------------------------------------------

    def test_precedence_follows_table_order(self):
        cases = (
            (make_envelope(extra=1, source="fake"), "invalid_envelope"),
            (make_envelope(received_at="noon", device_time="2026-11-14T13:00:00Z"),
             "invalid_envelope"),
            (make_envelope(source="fake", device_time="2026-11-14T13:00:00Z"),
             "provenance_mismatch"),
            (make_envelope(simulated=False, data={"pd.wattsInSum": -1}),
             "provenance_mismatch"),
            (make_envelope(device_time="2026-11-14T13:00:00Z", data={"pd.wattsInSum": -1}),
             "future_measurement"),
            (make_envelope(data={"pd.wattsInSum": -1}), "invalid_measurement"),
        )
        for env, code in cases:
            with self.subTest(code=code):
                self.assertRejects(env, code)

    # ---- messages ----------------------------------------------------------

    def test_messages_do_not_echo_values(self):
        cases = (
            (make_envelope(station_id="SN R331ZEB4ZE"), "R331ZEB4ZE"),
            (make_envelope(sample_id="simulated:SECRET-TOKEN"), "SECRET-TOKEN"),
            (make_envelope(data={"pd.wattsInSum": -987654321}), "987654321"),
            (make_envelope(data={"pd.wattsInSum": "s3cr3t"}), "s3cr3t"),
        )
        for env, secret in cases:
            with self.subTest(secret=secret):
                with self.assertRaises(Rejection) as ctx:
                    normalize(env)
                self.assertNotIn(secret, str(ctx.exception))
                self.assertTrue(ctx.exception.message)

    def test_rejection_requires_known_code(self):
        with self.assertRaises(ValueError):
            Rejection("bogus", "x")


class BatteryTests(unittest.TestCase):
    assertRejects = NormalizerRuleTests.assertRejects
    # These are synthetic inputs using the approved mapping, never API reads.
    def test_display_soc_wins_and_pd_soc_is_never_a_fallback(self):
        record = normalize(make_envelope(data={
            "bms_emsStatus.lcdShowSoc": 26, "pd.soc": 27,
            "pd.remainTime": 56}))
        self.assertEqual(record["battery_soc_pct"], 26)
        self.assertEqual(record["battery_remain_time_min"], 56)
        self.assertRejects(make_envelope(data={"pd.soc": 27}), "no_measurements")
        record = normalize(make_envelope(data={"pd.soc": 27, "pd.wattsInSum": 0}))
        self.assertIsNone(record["battery_soc_pct"])

    def test_battery_bounds_signed_minutes_and_numeric_types(self):
        for key, field, values in (
            ("bms_emsStatus.lcdShowSoc", "battery_soc_pct", (0, 0.0, 26.42, 100)),
            ("pd.remainTime", "battery_remain_time_min", (-604, -0.5, 0, 0.0, 56, 1.5)),
        ):
            for value in values:
                with self.subTest(key=key, value=value):
                    record = normalize(make_envelope(data={key: value}))
                    self.assertEqual(record[field], value)
                    self.assertIs(type(record[field]), type(value))
                    self.assertEqual(record["quality"][field]["status"], "fresh")

    def test_invalid_battery_values_reject_even_when_stale(self):
        bad = (True, False, "26", [], {}, math.nan, math.inf, -math.inf)
        for key in ("bms_emsStatus.lcdShowSoc", "pd.remainTime"):
            for value in bad + ((-0.01, 100.01) if key.endswith("lcdShowSoc") else ()):
                with self.subTest(key=key, value=value):
                    self.assertRejects(make_envelope(data={key: value},
                        received_at="2026-11-14T12:02:00Z"), "invalid_measurement")

    def test_battery_quality_boundaries_and_time_precedence(self):
        for key, field, value in (("bms_emsStatus.lcdShowSoc", "battery_soc_pct", 26),
                                  ("pd.remainTime", "battery_remain_time_min", -604)):
            for stamp, status in (("2026-11-14T11:59:00Z", "fresh"),
                                  ("2026-11-14T11:58:59Z", "stale"),
                                  (None, "unknown")):
                with self.subTest(key=key, stamp=stamp):
                    record = normalize(make_envelope(data={key: value}, field_times={key: stamp}))
                    self.assertEqual(record[field], None if status == "stale" else value)
                    self.assertEqual(record["quality"][field], {"status": status, "measured_at": stamp})
            record = normalize(make_envelope(data={key: None, "pd.wattsInSum": 0}))
            self.assertIsNone(record[field])
            self.assertEqual(record["quality"][field], {"status": "missing", "measured_at": None})
            self.assertRejects(make_envelope(data={key: value},
                field_times={key: "2026-11-14T12:00:01Z"}), "future_measurement")


class JsonBoundaryTests(unittest.TestCase):
    def test_duplicate_keys_rejected(self):
        base = json.dumps(make_envelope())
        top = base[:-1] + ', "model": "DELTA 2"}'
        nested = base.replace('"pd.wattsInSum": 100', '"pd.wattsInSum": 100, "pd.wattsInSum": 0')
        self.assertNotEqual(nested, base)
        for text in (top, nested):
            with self.assertRaises(Rejection) as ctx:
                normalizer.loads_strict(text)
            self.assertEqual(ctx.exception.code, "invalid_envelope")

    def test_invalid_json_rejected(self):
        for text in ("", "{", "{'a': 1}", b"\xff\xfe\x00"):
            with self.subTest(text=text):
                with self.assertRaises(Rejection) as ctx:
                    normalizer.normalize_json(text)
                self.assertEqual(ctx.exception.code, "invalid_envelope")

    def test_nonstandard_json_constants_rejected_even_in_ignored_fields(self):
        for token in ("NaN", "Infinity", "-Infinity"):
            for key in ("pd.wattsInSum", "ignored"):
                text = json.dumps(make_envelope(data={"pd.wattsOutSum": 0}))
                text = text.replace('"pd.wattsOutSum": 0',
                                    '"pd.wattsOutSum": 0, ' + json.dumps(key) + ': ' + token)
                with self.subTest(token=token, key=key):
                    with self.assertRaises(Rejection) as ctx:
                        normalizer.normalize_json(text)
                    self.assertEqual(ctx.exception.code, "invalid_envelope")

    def test_decoder_integer_limit_uses_rejection_code(self):
        limit = sys.get_int_max_str_digits()
        if not limit:
            self.skipTest("interpreter integer decoder limit disabled")
        text = '{"ignored": ' + '9' * (limit + 1) + '}'
        with self.assertRaises(Rejection) as ctx:
            normalizer.normalize_json(text)
        self.assertEqual(ctx.exception.code, "invalid_envelope")

    def test_normalize_json_matches_normalize(self):
        env = make_envelope()
        self.assertEqual(normalizer.normalize_json(json.dumps(env)), normalize(env))


if __name__ == "__main__":
    unittest.main()
