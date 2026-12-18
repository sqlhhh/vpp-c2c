"""Test validation, topics, line protocol and the delivery ledger with synthetic records."""

import copy
import hashlib
import json
import math
import sqlite3
import sys
import tempfile
import unittest
from pathlib import Path

_PACKAGE_PARENT = str(Path(__file__).resolve().parents[2])  # .../vpp-c2c
if _PACKAGE_PARENT not in sys.path:
    sys.path.insert(0, _PACKAGE_PARENT)

from ecoflow_ref import storage  # noqa: E402
from ecoflow_ref.common import canonical_json, content_sha256  # noqa: E402
from ecoflow_ref.normalizer import loads_strict, normalize  # noqa: E402
from ecoflow_ref.simulator import simulate  # noqa: E402
from ecoflow_ref.storage import (  # noqa: E402
    Ledger, LedgerError, Point, RecordError, admit, parse_topic, to_point, validate_record)

FIXTURE_DIR = Path(__file__).resolve().parent / "fixtures" / "contract"

# The record keys, written independently of storage.RECORD_KEYS.
RECORD_KEYS = {
    "schema_version", "sample_id", "station_id", "model", "source", "simulated",
    "received_at", "label", "device_time", "station_input_w", "station_output_w",
    "ac_input_w", "ac_output_w", "battery_soc_pct", "battery_remain_time_min", "quality",
}
WATT_FIELDS = ("station_input_w", "station_output_w", "ac_input_w", "ac_output_w")
FIELDS = WATT_FIELDS + ("battery_soc_pct", "battery_remain_time_min")

# Expected lines are written independently from fixture records.
# Tags and fields are sorted; timestamps use received_at in epoch seconds.
LINE_01_CHARGING = r'ecoflow_station,label=SIMULATED,model=DELTA\ 2,sample_id=simulated:00000000-0000-4000-8000-000000000001,source=simulated,station_id=sim-delta2-01 ac_input_w=500.0,ac_input_w_measured_at="2026-11-14T12:00:00Z",ac_input_w_status="fresh",ac_output_w=0.0,ac_output_w_measured_at="2026-11-14T12:00:00Z",ac_output_w_status="fresh",battery_remain_time_min_status="missing",battery_soc_pct_status="missing",device_time="2026-11-14T12:00:00Z",schema_version=1i,station_input_w=500.0,station_input_w_measured_at="2026-11-14T12:00:00Z",station_input_w_status="fresh",station_output_w=0.0,station_output_w_measured_at="2026-11-14T12:00:00Z",station_output_w_status="fresh" 1794657600'  # noqa: E501
LINE_03_IDLE_ZEROES = r'ecoflow_station,label=SIMULATED,model=DELTA\ 2,sample_id=simulated:00000000-0000-4000-8000-000000000003,source=simulated,station_id=sim-delta2-01 ac_input_w=0.0,ac_input_w_measured_at="2026-11-14T12:00:00Z",ac_input_w_status="fresh",ac_output_w=0.0,ac_output_w_measured_at="2026-11-14T12:00:00Z",ac_output_w_status="fresh",battery_remain_time_min_status="missing",battery_soc_pct_status="missing",device_time="2026-11-14T12:00:00Z",schema_version=1i,station_input_w=0.0,station_input_w_measured_at="2026-11-14T12:00:00Z",station_input_w_status="fresh",station_output_w=0.0,station_output_w_measured_at="2026-11-14T12:00:00Z",station_output_w_status="fresh" 1794657600'  # noqa: E501
LINE_16_ALL_STALE = r'ecoflow_station,label=SIMULATED,model=DELTA\ 2,sample_id=simulated:00000000-0000-4000-8000-000000000016,source=simulated,station_id=sim-delta2-01 ac_input_w_measured_at="2026-11-14T12:00:00Z",ac_input_w_status="stale",ac_output_w_measured_at="2026-11-14T12:00:00Z",ac_output_w_status="stale",battery_remain_time_min_status="missing",battery_soc_pct_status="missing",device_time="2026-11-14T12:00:00Z",schema_version=1i,station_input_w_measured_at="2026-11-14T12:00:00Z",station_input_w_status="stale",station_output_w_measured_at="2026-11-14T12:00:00Z",station_output_w_status="stale" 1794657661'  # noqa: E501

HAND_LINES = {
    "01_charging.json": LINE_01_CHARGING,
    "03_idle_zeroes.json": LINE_03_IDLE_ZEROES,
    "16_all_fields_stale_accepted.json": LINE_16_ALL_STALE,
}

# Legacy records omit battery fields and quality entries.
# Their expected lines must stay unchanged.
BATTERY_FIELDS = ("battery_soc_pct", "battery_remain_time_min")
LEGACY_LINE_01 = LINE_01_CHARGING.replace(
    'battery_remain_time_min_status="missing",battery_soc_pct_status="missing",', "")
LEGACY_LINE_16 = LINE_16_ALL_STALE.replace(
    'battery_remain_time_min_status="missing",battery_soc_pct_status="missing",', "")
assert "battery" not in LEGACY_LINE_01 + LEGACY_LINE_16

SIM_ID = "simulated:00000000-0000-4000-8000-0000000000aa"
REAL_ID = "real:00000000-0000-4000-8000-0000000000aa"
STATION = "sim-delta2-01"


def topic_for(station_id, source, root="solar/"):
    return f"{root}site/{station_id}/telemetry/ecoflow_v1/{source}"


def load_fixture(name):
    return loads_strict((FIXTURE_DIR / name).read_text(encoding="utf-8"))


def accepted_fixtures():
    for path in sorted(FIXTURE_DIR.glob("*.json")):
        fixture = loads_strict(path.read_text(encoding="utf-8"))
        if "expected" in fixture:
            yield path.name, fixture["expected"]


def make_envelope(**overrides):
    env = {
        "schema_version": 1, "sample_id": SIM_ID, "station_id": STATION,
        "model": "DELTA 2", "source": "simulated", "simulated": True,
        "received_at": "2026-11-14T12:00:00Z", "device_time": "2026-11-14T12:00:00Z",
        "data": {"pd.wattsInSum": 100, "pd.wattsOutSum": 0,
                 "inv.inputWatts": 100, "inv.outputWatts": 0},
    }
    env.update(overrides)
    return env


def make_record(**overrides):
    return normalize(make_envelope(**overrides))


def real_record():
    # Synthetic: proves the mapping of a real-labelled record, not real collection.
    return make_record(source="real", simulated=False, sample_id=REAL_ID)


def legacy_record(name="01_charging.json"):
    """Return a legacy record without battery fields or quality entries."""
    record = load_fixture(name)["expected"]
    for field in BATTERY_FIELDS:
        del record[field]
        del record["quality"][field]
    return record


def fields_of(line):
    """Split line-protocol fields whose values contain no spaces."""
    _, field_text, _ = line.rsplit(" ", 2)
    return dict(part.split("=", 1) for part in field_text.split(","))


class ReaderStaleStorageTests(unittest.TestCase):
    def records(self):
        record = load_fixture('24_snapshot_stale.json')['expected']
        yield record
        archived = copy.deepcopy(record)
        for name in BATTERY_FIELDS:
            del archived[name]
            del archived['quality'][name]
        yield archived

    def test_null_time_stale_admit_line_and_ledger_for_both_shapes(self):
        for record in self.records():
            with self.subTest(archived='battery_soc_pct' not in record):
                admitted = admit(topic_for(STATION, 'simulated'), canonical_json(record))
                self.assertEqual(admitted, record)
                # Independently specified complete line, including absent times/values.
                statuses = ['ac_input_w_status="stale"', 'ac_output_w_status="stale"']
                if 'battery_soc_pct' in record:
                    statuses += ['battery_remain_time_min_status="missing"',
                                 'battery_soc_pct_status="missing"']
                statuses += ['device_time="2026-11-14T12:00:00Z"', 'schema_version=1i',
                             'station_input_w_status="stale"', 'station_output_w_status="stale"']
                expected = (r'ecoflow_station,label=SIMULATED,model=DELTA\ 2,sample_id='
                            + record['sample_id'] + ',source=simulated,station_id=sim-delta2-01 '
                            + ','.join(statuses) + ' 1794657600')
                self.assertEqual(to_point(admitted), Point('ecoflow_simulated', expected))
                self.assertNotIn('_measured_at', expected)
                with tempfile.TemporaryDirectory() as tmp:
                    with Ledger(Path(tmp) / 'ledger.sqlite') as ledger:
                        self.assertEqual(ledger.observe(admitted), 'new')
                        self.assertEqual(ledger.observe(admitted), 'duplicate')
                        self.assertEqual(ledger.pending(), [record])

    def test_null_time_stale_with_value_rejected_for_both_shapes(self):
        for record in self.records():
            record['station_input_w'] = 1
            with self.assertRaises(RecordError):
                admit(topic_for(STATION, 'simulated'), canonical_json(record))


class ValidateRecordTests(unittest.TestCase):
    def assertCode(self, record, code):
        with self.assertRaises(RecordError) as ctx:
            validate_record(record)
        self.assertEqual(ctx.exception.code, code, ctx.exception.message)

    def test_every_accepted_fixture_passes(self):
        names = []
        for name, expected in accepted_fixtures():
            with self.subTest(fixture=name):
                before = copy.deepcopy(expected)
                self.assertIsNone(validate_record(expected))
                self.assertEqual(expected, before, "record was mutated")
                names.append(name)
        self.assertGreaterEqual(len(names), 12)
        self.assertTrue(set(HAND_LINES) <= set(names))

    def test_record_keys_match_contract(self):
        self.assertEqual(set(storage.RECORD_KEYS), RECORD_KEYS)
        self.assertEqual(storage.FIELDS, FIELDS)

    def test_simulator_records_pass(self):
        for scenario in ("charge", "discharge", "idle", "fault"):
            for env in simulate(scenario, "storage-test", count=16):
                try:
                    record = normalize(env)
                except ValueError:
                    continue
                with self.subTest(scenario=scenario, sample_id=record["sample_id"]):
                    validate_record(record)


    def test_label_mismatch(self):
        record = make_record()
        record["label"] = "REAL"
        self.assertCode(record, "label_mismatch")
        record = real_record()
        record["label"] = "SIMULATED"
        self.assertCode(record, "label_mismatch")

    def test_extra_key(self):
        for key, value in (("scenario", "charge"), ("site_id", "x"), ("stale", True)):
            with self.subTest(key=key):
                record = make_record()
                record[key] = value
                self.assertCode(record, "invalid_record")

    def test_missing_quality_entry(self):
        record = make_record()
        del record["quality"]["ac_output_w"]
        self.assertCode(record, "invalid_record")

    def test_wrong_id_prefix(self):
        record = make_record()
        record["sample_id"] = REAL_ID
        self.assertCode(record, "invalid_record")

    def test_nan(self):
        for value in (math.nan, math.inf):
            with self.subTest(value=value):
                record = make_record()
                record["station_input_w"] = value
                self.assertCode(record, "invalid_record")

    def test_negative_watts(self):
        for value in (-1, -0.5):
            with self.subTest(value=value):
                record = make_record()
                record["ac_input_w"] = value
                self.assertCode(record, "invalid_record")


    def test_other_invalid_records(self):
        def tamper(change):
            record = make_record()
            change(record)
            return record
        cases = {
            "not a dict": [],
            "missing key": tamper(lambda r: r.pop("device_time")),
            "schema_version bool": tamper(lambda r: r.update(schema_version=True)),
            "bad sample_id": tamper(lambda r: r.update(sample_id="simulated:x")),
            "bad station": tamper(lambda r: r.update(station_id="sim delta")),
            "bad model": tamper(lambda r: r.update(model="DELTA2")),
            "bad source": tamper(lambda r: r.update(source="fake")),
            "bool watts": tamper(lambda r: r.update(station_input_w=True)),
            "string watts": tamper(lambda r: r.update(station_input_w="100")),
            "huge int": tamper(lambda r: r.update(station_input_w=10 ** 400)),
            "bad status": tamper(lambda r: r["quality"]["ac_input_w"].update(status="ok")),
            "extra quality key": tamper(lambda r: r["quality"]["ac_input_w"].update(x=1)),
            "extra quality entry": tamper(lambda r: r["quality"].update(soc={
                "status": "missing", "measured_at": None})),
            "value with missing": tamper(lambda r: r["quality"]["ac_input_w"].update(
                status="missing", measured_at=None)),
            "fresh without value": tamper(lambda r: r.update(ac_input_w=None)),
            "stale with value": tamper(lambda r: r["quality"]["ac_input_w"].update(
                status="stale")),
            "future measured_at": tamper(lambda r: r["quality"]["ac_input_w"].update(
                measured_at="2026-11-14T12:00:01Z")),
            "future device_time": tamper(lambda r: r.update(
                device_time="2026-11-14T12:00:01Z")),
            "fresh but old": tamper(lambda r: r["quality"]["ac_input_w"].update(
                measured_at="2026-11-14T11:58:59Z")),
            "offset timestamp": tamper(lambda r: r.update(
                received_at="2026-11-14T12:00:00+00:00")),
            "outside influx range": tamper(lambda r: r.update(
                received_at="2263-01-01T00:00:00Z")),
        }
        for name, record in cases.items():
            with self.subTest(case=name):
                self.assertCode(record, "invalid_record")

    def test_all_missing_is_refused(self):
        record = load_fixture("16_all_fields_stale_accepted.json")["expected"]
        for field in FIELDS:
            record["quality"][field] = {"status": "missing", "measured_at": None}
        self.assertCode(record, "invalid_record")

    def test_simulated_flag_mismatch(self):
        record = make_record()
        record["simulated"] = False
        self.assertCode(record, "label_mismatch")

    def test_invalid_record_checked_before_label(self):
        record = make_record()
        record["label"] = "REAL"
        record["sample_id"] = REAL_ID
        self.assertCode(record, "invalid_record")

    def test_messages_do_not_echo_values(self):
        record = make_record()
        record["station_id"] = "SN R331ZEB4ZE"
        with self.assertRaises(RecordError) as ctx:
            validate_record(record)
        self.assertNotIn("R331ZEB4ZE", str(ctx.exception))

    def test_unknown_code_refused(self):
        with self.assertRaises(ValueError):
            RecordError("bogus", "x")


class ToPointTests(unittest.TestCase):
    def test_hand_written_lines(self):
        for name, want in HAND_LINES.items():
            with self.subTest(fixture=name):
                point = to_point(load_fixture(name)["expected"])
                self.assertEqual(point, Point("ecoflow_simulated", want))
                self.assertNotIn("\n", point.line)

    def test_battery_values_survive_admission_and_line_protocol(self):
        record = make_record(data={"bms_emsStatus.lcdShowSoc": 26.42, "pd.remainTime": -604})
        self.assertEqual(admit(topic_for(STATION, "simulated"),
                              json.dumps(record).encode()), record)
        fields = fields_of(to_point(record).line)
        self.assertEqual(fields["battery_soc_pct"], "26.42")
        self.assertEqual(fields["battery_remain_time_min"], "-604.0")
        for value in (-1, 101, True, "26", math.inf):
            bad = copy.deepcopy(record)
            bad["battery_soc_pct"] = value
            with self.subTest(value=value), self.assertRaises(RecordError):
                validate_record(bad)

    def test_zero_stays_float_zero(self):
        fields = fields_of(to_point(load_fixture("03_idle_zeroes.json")["expected"]).line)
        for field in WATT_FIELDS:
            self.assertEqual(fields[field], "0.0")
        for value in (0, 0.0, -0.0):
            with self.subTest(value=value):
                record = make_record(data={"pd.wattsInSum": value})
                self.assertEqual(fields_of(to_point(record).line)["station_input_w"], "0.0")

    def test_null_left_out_but_status_kept(self):
        record = make_record(data={"pd.wattsInSum": 250, "pd.wattsOutSum": None})
        self.assertIsNone(record["station_output_w"])
        fields = fields_of(to_point(record).line)
        self.assertEqual(fields["station_input_w"], "250.0")
        for field in ("station_output_w", "ac_input_w", "ac_output_w"):
            with self.subTest(field=field):
                self.assertNotIn(field, fields)
                self.assertEqual(fields[f"{field}_status"], '"missing"')
                self.assertNotIn(f"{field}_measured_at", fields)

    def test_unknown_time_keeps_value_without_times(self):
        record = make_record(device_time=None)
        fields = fields_of(to_point(record).line)
        self.assertEqual(fields["station_input_w"], "100.0")
        self.assertEqual(fields["station_input_w_status"], '"unknown"')
        self.assertNotIn("station_input_w_measured_at", fields)
        self.assertNotIn("device_time", fields)

    def test_model_tag_escaped(self):
        line = to_point(make_record()).line
        self.assertIn(r",model=DELTA\ 2,", line)
        self.assertEqual(line.count(" "), 3)  # the escaped one plus the two separators

    def test_tags_sorted_and_status_fields_always_present(self):
        for name, expected in accepted_fixtures():
            with self.subTest(fixture=name):
                line = to_point(expected).line
                self.assertTrue(line.startswith("ecoflow_station,label=SIMULATED,model="))
                tag_text = line.split(r"DELTA\ 2,", 1)[1].split(" ", 1)[0]
                self.assertEqual([part.split("=", 1)[0] for part in tag_text.split(",")],
                                 ["sample_id", "source", "station_id"])
                fields = fields_of(line)
                self.assertEqual(list(fields), sorted(fields))
                for field in FIELDS:
                    self.assertIn(f"{field}_status", fields)
                self.assertEqual(fields["schema_version"], "1i")

    def test_real_record_maps_to_real_bucket(self):
        point = to_point(real_record())
        self.assertEqual(point.bucket, "ecoflow_real")
        self.assertTrue(point.line.startswith("ecoflow_station,label=REAL,"))
        self.assertIn(f"sample_id={REAL_ID},source=real,", point.line)

    def test_simulated_never_maps_to_real_bucket(self):
        for name, expected in accepted_fixtures():
            self.assertEqual(to_point(expected).bucket, "ecoflow_simulated", name)

    def test_large_and_fractional_values(self):
        record = make_record(data={"pd.wattsInSum": 1.5, "pd.wattsOutSum": 10 ** 30})
        fields = fields_of(to_point(record).line)
        self.assertEqual(fields["station_input_w"], "1.5")
        self.assertEqual(fields["station_output_w"], "1e+30")

    def test_to_point_validates(self):
        record = make_record()
        record["label"] = "REAL"
        with self.assertRaises(RecordError) as ctx:
            to_point(record)
        self.assertEqual(ctx.exception.code, "label_mismatch")


class TopicTests(unittest.TestCase):
    def test_round_trip(self):
        for station_id in (STATION, "A_b-9", "x" * 64):
            for source in ("simulated", "real"):
                for root in ("solar/", "lab/vpp/"):
                    with self.subTest(station_id=station_id, source=source, root=root):
                        topic = topic_for(station_id, source, root)
                        self.assertEqual(parse_topic(topic, root=root), (station_id, source))
        self.assertEqual(parse_topic("solar/site/sim-delta2-01/telemetry/ecoflow_v1/simulated"),
                         ("sim-delta2-01", "simulated"))

    def test_bad_topics(self):
        bad = (
            "other/site/sim-delta2-01/telemetry/ecoflow_v1/simulated",
            "solar/site/sim-delta2-01/telemetry/simulated",
            "solar/site/sim-delta2-01/telemetry/ecoflow_v2/simulated",
            "solar/site/sim-delta2-01/telemetry/ecoflow_v1/simulated/",
            "solar/site/sim-delta2-01/telemetry/ecoflow_v1/simulated/x",
            "solar/site/sim-delta2-01/telemetry/ecoflow_v1/fake",
            "solar/site/sim-delta2-01/telemetry/ecoflow_v1/SIMULATED",
            "solar/site//telemetry/ecoflow_v1/simulated",
            "solar/site/sim delta/telemetry/ecoflow_v1/simulated",
            "solar/site/+/telemetry/ecoflow_v1/simulated",
            "solar/site/sim-delta2-01/status",
            "solar/gateway/sim-delta2-01/telemetry/ecoflow_v1/simulated",
            "", None, b"solar/site/sim-delta2-01/telemetry/ecoflow_v1/simulated",
        )
        for topic in bad:
            with self.subTest(topic=topic):
                with self.assertRaises(RecordError) as ctx:
                    parse_topic(topic)
                self.assertEqual(ctx.exception.code, "topic_mismatch")

    def test_bad_root(self):
        for root in ("solar", "", "/solar/", "solar/#/", "solar/+/", None):
            with self.subTest(root=root):
                with self.assertRaises(ValueError) as ctx:
                    parse_topic(topic_for(STATION, "simulated"), root=root)
                self.assertNotIsInstance(ctx.exception, RecordError)


class AdmitTests(unittest.TestCase):
    def assertCode(self, topic, payload, code):
        with self.assertRaises(RecordError) as ctx:
            admit(topic, payload)
        self.assertEqual(ctx.exception.code, code, ctx.exception.message)

    def test_admits_every_accepted_fixture(self):
        for name, expected in accepted_fixtures():
            with self.subTest(fixture=name):
                topic = topic_for(expected["station_id"], expected["source"])
                record = admit(topic, canonical_json(expected))
                self.assertEqual(record, expected)
                self.assertEqual(content_sha256(record), content_sha256(expected))

    def test_admits_non_canonical_bytes(self):
        record = make_record()
        payload = json.dumps(record, indent=2).encode("utf-8")
        self.assertEqual(admit(topic_for(STATION, "simulated"), bytearray(payload)), record)

    def test_real_not_authorized(self):
        record = real_record()
        self.assertCode(topic_for(STATION, "real"), canonical_json(record),
                        "real_not_authorized")
        for flag in (1, "1", "yes"):
            with self.subTest(flag=flag):
                with self.assertRaises(RecordError) as ctx:
                    admit(topic_for(STATION, "real"), canonical_json(record), allow_real=flag)
                self.assertEqual(ctx.exception.code, "real_not_authorized")

    def test_invalid_json(self):
        good = canonical_json(make_record()).decode("utf-8")
        cases = (
            b"", b"{", b"\xff\xfe", b"[1,", good.replace('"station_input_w":100',
                                                         '"station_input_w":NaN').encode(),
            (good[:-1] + ',"model":"DELTA 2"}').encode(),
        )
        self.assertIn('"station_input_w":100', good)
        for payload in cases:
            with self.subTest(payload=payload[:30]):
                self.assertCode(topic_for(STATION, "simulated"), payload, "invalid_json")

    def test_tampered_payloads(self):
        record = make_record()
        record["label"] = "REAL"
        self.assertCode(topic_for(STATION, "simulated"), canonical_json(record),
                        "label_mismatch")
        record = make_record()
        record["extra"] = 1
        self.assertCode(topic_for(STATION, "simulated"), canonical_json(record),
                        "invalid_record")
        self.assertCode(topic_for(STATION, "simulated"), b"[]", "invalid_record")

    def test_topic_must_match_record(self):
        payload = canonical_json(make_record())
        for topic in (topic_for("sim-delta2-02", "simulated"), topic_for(STATION, "real"),
                      "solar/site/sim-delta2-01/status"):
            with self.subTest(topic=topic):
                self.assertCode(topic, payload, "topic_mismatch")

    def test_payload_type(self):
        with self.assertRaises(TypeError):
            admit(topic_for(STATION, "simulated"), canonical_json(make_record()).decode())


class ArchivedRecordTests(unittest.TestCase):
    """Legacy records must remain admissible without being rewritten."""

    def setUp(self):
        self._tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self._tmp.cleanup)

    def test_archived_record_is_admitted_unchanged(self):
        for name in ("01_charging.json", "16_all_fields_stale_accepted.json"):
            with self.subTest(fixture=name):
                record = legacy_record(name)
                before = copy.deepcopy(record)
                self.assertIsNone(validate_record(record))
                self.assertEqual(record, before)
                admitted = admit(topic_for(STATION, "simulated"), canonical_json(record))
                self.assertEqual(admitted, before)
                self.assertEqual(content_sha256(admitted), content_sha256(before))

    def test_archived_record_maps_to_its_original_line(self):
        for name, want in (("01_charging.json", LEGACY_LINE_01),
                           ("16_all_fields_stale_accepted.json", LEGACY_LINE_16)):
            with self.subTest(fixture=name):
                self.assertEqual(to_point(legacy_record(name)), Point("ecoflow_simulated", want))

    def test_archived_ledger_row_is_stored_and_deduplicated(self):
        # A row received before the upgrade must not loop in the retry pass,
        # and a broker redelivery must dedupe instead of becoming a conflict.
        record = legacy_record()
        ledger = Ledger(Path(self._tmp.name) / "ledger.sqlite")
        self.addCleanup(ledger.close)
        self.assertEqual(ledger.observe(record), "new")
        (pending,) = ledger.pending()
        self.assertEqual(to_point(pending).line, LEGACY_LINE_01)
        self.assertEqual(ledger.observe(copy.deepcopy(record)), "duplicate")
        self.assertEqual(ledger.counts()["conflicts"], 0)

    def test_partial_battery_shapes_are_invalid(self):
        def tamper(base, change):
            change(base)
            return base
        soc_entry = {"status": "missing", "measured_at": None}
        cases = {
            "legacy + soc value only": tamper(legacy_record(), lambda r: r.update(
                battery_soc_pct=None)),
            "legacy + both values, no quality": tamper(legacy_record(), lambda r: r.update(
                battery_soc_pct=None, battery_remain_time_min=None)),
            "legacy + quality entries only": tamper(legacy_record(), lambda r: r["quality"].update(
                battery_soc_pct=dict(soc_entry), battery_remain_time_min=dict(soc_entry))),
            "current minus one value": tamper(make_record(), lambda r: r.pop(
                "battery_remain_time_min")),
            "current minus one quality entry": tamper(make_record(), lambda r: r["quality"].pop(
                "battery_soc_pct")),
            "current minus both quality entries": tamper(make_record(), lambda r: [
                r["quality"].pop(field) for field in BATTERY_FIELDS]),
        }
        for name, record in cases.items():
            with self.subTest(case=name):
                with self.assertRaises(RecordError) as ctx:
                    validate_record(record)
                self.assertEqual(ctx.exception.code, "invalid_record")

    def test_archived_records_keep_every_other_rule(self):
        record = legacy_record()
        record["quality"]["ac_input_w"]["status"] = "stale"
        with self.assertRaises(RecordError) as ctx:
            validate_record(record)
        self.assertEqual(ctx.exception.code, "invalid_record")
        record = legacy_record()
        record["label"] = "REAL"
        with self.assertRaises(RecordError) as ctx:
            validate_record(record)
        self.assertEqual(ctx.exception.code, "label_mismatch")
        record = legacy_record()
        for field in WATT_FIELDS:
            record[field] = None
            record["quality"][field] = {"status": "missing", "measured_at": None}
        with self.assertRaises(RecordError):
            validate_record(record)

    def test_normalizer_never_emits_the_archived_shape(self):
        for env in simulate("charge", "archived-shape", count=3):
            self.assertEqual(set(normalize(env)), RECORD_KEYS)


class LedgerTests(unittest.TestCase):
    def setUp(self):
        self._tmp = tempfile.TemporaryDirectory()
        self.path = Path(self._tmp.name) / "run" / "ledger.sqlite"

    def tearDown(self):
        self._tmp.cleanup()

    def open(self):
        ledger = Ledger(self.path)
        self.addCleanup(ledger.close)
        return ledger

    def test_new_duplicate_conflict_and_reopen(self):
        original = load_fixture("01_charging.json")["expected"]
        changed = copy.deepcopy(original)
        changed["station_input_w"] = 501
        ledger = self.open()
        self.assertEqual(ledger.observe(original), "new")
        self.assertEqual(ledger.observe(copy.deepcopy(original)), "duplicate")
        self.assertEqual(ledger.observe(changed), "conflict")
        before = ledger.counts()
        self.assertEqual(before["received"], 1)
        self.assertEqual(before["duplicates"], 1)
        self.assertEqual(before["conflicts"], 1)
        ledger.close()

        reopened = self.open()
        self.assertEqual(reopened.counts(), before)
        self.assertEqual(reopened.pending(), [original])
        self.assertEqual(reopened.get(original["sample_id"])["record_sha256"],
                         content_sha256(original))
        self.assertEqual(reopened.observe(original), "duplicate")
        self.assertEqual(reopened.observe(changed), "conflict")
        after = reopened.counts()
        self.assertEqual((after["received"], after["duplicates"], after["conflicts"]), (1, 2, 2))

    def test_pending_order_and_mark_stored(self):
        records = [normalize(env) for env in simulate("charge", "ledger-order", count=5)]
        ledger = self.open()
        for record in reversed(records):
            self.assertEqual(ledger.observe(record), "new")
        self.assertEqual(ledger.pending(), list(reversed(records)))
        self.assertIs(ledger.mark_stored(records[2]["sample_id"]), True)
        self.assertIs(ledger.mark_stored(records[2]["sample_id"]), False)
        with self.assertRaises(LedgerError):
            ledger.mark_stored("simulated:00000000-0000-4000-8000-00000000ffff")
        self.assertNotIn(records[2], ledger.pending())
        self.assertEqual(ledger.observe(records[2]), "duplicate")
        counts = ledger.counts()
        self.assertEqual((counts["received"], counts["stored"], counts["pending"]), (5, 1, 4))
        ledger.close()
        reopened = self.open()
        self.assertEqual(reopened.get(records[2]["sample_id"])["state"], "stored")
        self.assertEqual(len(reopened.pending()), 4)

    def test_reject_stores_hash_and_size_not_payload(self):
        payload = b'{"secret-marker-7f3a": NaN}'
        ledger = self.open()
        ledger.reject("invalid_json", topic_for(STATION, "simulated"), payload)
        ledger.reject("invalid_json", topic_for(STATION, "simulated"), payload)
        ledger.reject("real_not_authorized", topic_for(STATION, "real"), b"{}")
        counts = ledger.counts()
        self.assertEqual(counts["rejects"]["invalid_json"], 2)
        self.assertEqual(counts["rejects"]["real_not_authorized"], 1)
        self.assertEqual(counts["received"], 0)
        with self.assertRaises(ValueError):
            ledger.reject("bogus", "t", b"")
        ledger.close()
        conn = sqlite3.connect(self.path)
        rows = conn.execute("SELECT code, topic, payload_sha256, payload_size FROM rejects "
                            "ORDER BY id").fetchall()
        self.assertEqual(rows[0], ("invalid_json", topic_for(STATION, "simulated"),
                                   hashlib.sha256(payload).hexdigest(), len(payload)))
        conn.close()
        for path in self.path.parent.iterdir():
            self.assertNotIn(b"secret-marker-7f3a", path.read_bytes(), path.name)

    def test_observe_validates(self):
        record = make_record()
        record["label"] = "REAL"
        ledger = self.open()
        with self.assertRaises(RecordError):
            ledger.observe(record)
        self.assertEqual(ledger.counts()["received"], 0)

    def test_garbage_and_foreign_files_refused(self):
        self.path.parent.mkdir(parents=True)
        self.path.write_bytes(b"this is not a database" * 100)
        with self.assertRaises(LedgerError):
            Ledger(self.path)
        other = self.path.parent / "other.sqlite"
        conn = sqlite3.connect(other)
        conn.execute("CREATE TABLE outbox (sample_id TEXT)")
        conn.commit()
        conn.close()
        with self.assertRaises(LedgerError):
            Ledger(other)

    def test_closed_ledger(self):
        ledger = Ledger(self.path)
        ledger.close()
        ledger.close()
        with self.assertRaises(LedgerError):
            ledger.counts()


if __name__ == "__main__":
    unittest.main()
