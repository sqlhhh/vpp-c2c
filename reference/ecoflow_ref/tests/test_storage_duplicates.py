"""SIMULATED duplicate-delivery acceptance tests; all files use temporary dirs."""

import copy
import json
import sys
import tempfile
import unittest
from pathlib import Path

_PACKAGE_PARENT = str(Path(__file__).resolve().parents[2])  # .../vpp-c2c
if _PACKAGE_PARENT not in sys.path:
    sys.path.insert(0, _PACKAGE_PARENT)

from ecoflow_ref.common import canonical_json, content_sha256
from ecoflow_ref.storage import Ledger, RecordError, admit, to_point

FIXTURES = Path(__file__).resolve().parent / "fixtures" / "contract"


def record():
    return json.loads((FIXTURES / "01_charging.json").read_text())["expected"]


def topic(item):
    return f"solar/site/{item['station_id']}/telemetry/ecoflow_v1/{item['source']}"


class StorageDuplicatesTests(unittest.TestCase):
    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.path = Path(tmp.name) / "ledger.sqlite"
        self.ledger = self.open_ledger()
        self.original = record()

    def open_ledger(self):
        ledger = Ledger(self.path)
        self.addCleanup(ledger.close)
        return ledger

    def deliver(self, item):
        return self.ledger.observe(admit(topic(item), canonical_json(item)))

    def test_qos1_five_deliveries_one_line(self):
        self.assertEqual([self.deliver(self.original) for _ in range(5)],
                         ["new"] + ["duplicate"] * 4)
        counts = self.ledger.counts()
        self.assertEqual((counts["received"], counts["duplicates"], counts["conflicts"]),
                         (1, 4, 0))
        self.assertEqual([to_point(r) for r in self.ledger.pending()],
                         [to_point(self.original)])
        self.ledger.mark_stored(self.original["sample_id"])
        self.assertEqual(self.deliver(self.original), "duplicate")
        self.assertEqual(self.ledger.pending(), [])
        self.assertEqual(self.ledger.counts()["stored"], 1)

    def test_changed_watts_conflict_original_kept(self):
        self.assertEqual(self.deliver(self.original), "new")
        changed = copy.deepcopy(self.original)
        changed["station_input_w"] += 1
        self.assertEqual(self.deliver(changed), "conflict")
        self.assertEqual(self.ledger.pending(), [self.original])
        row = self.ledger.get(self.original["sample_id"])
        self.assertEqual(json.loads(row["record_json"]), self.original)
        self.assertEqual(row["record_sha256"], content_sha256(self.original))
        self.assertEqual([to_point(r) for r in self.ledger.pending()],
                         [to_point(self.original)])
        self.assertEqual(self.ledger.counts()["conflicts"], 1)
        self.ledger.mark_stored(self.original["sample_id"])
        self.assertEqual(self.deliver(changed), "conflict")
        self.assertEqual(self.ledger.pending(), [])

    def test_duplicate_after_reopen_pending_and_stored(self):
        self.deliver(self.original)
        for stored in (False, True):
            with self.subTest(stored=stored):
                if stored:
                    self.ledger.mark_stored(self.original["sample_id"])
                self.ledger.close()
                self.ledger = self.open_ledger()
                self.assertEqual(self.deliver(self.original), "duplicate")
                self.assertEqual(self.ledger.pending(), [] if stored else [self.original])
        self.assertEqual(self.ledger.counts()["duplicates"], 2)

    def test_two_stations_interleaved(self):
        other = copy.deepcopy(self.original)
        other.update(station_id="sim-delta2-02",
                     sample_id="simulated:00000000-0000-4000-8000-000000000002")
        self.assertEqual([self.deliver(r) for r in
                          (self.original, other, self.original, other, self.original)],
                         ["new", "new", "duplicate", "duplicate", "duplicate"])
        self.assertEqual(self.ledger.pending(), [self.original, other])
        points = [to_point(r) for r in self.ledger.pending()]
        self.assertNotEqual(points[0].line, points[1].line)
        self.ledger.mark_stored(self.original["sample_id"])
        self.assertEqual(self.ledger.pending(), [other])
        self.assertEqual(self.ledger.get(other["sample_id"])["duplicates"], 1)

    def test_station_cannot_reuse_another_stations_id(self):
        self.deliver(self.original)
        other = copy.deepcopy(self.original)
        other["station_id"] = "sim-delta2-02"
        self.assertEqual(self.deliver(other), "conflict")
        self.assertEqual(self.ledger.pending(), [self.original])

    def test_topic_source_or_station_mismatch(self):
        for bad_topic in (topic(self.original).replace("/simulated", "/real"),
                          topic(self.original).replace("sim-delta2-01", "sim-delta2-02")):
            with self.subTest(topic=bad_topic), self.assertRaises(RecordError) as ctx:
                admit(bad_topic, canonical_json(self.original))
            self.assertEqual(ctx.exception.code, "topic_mismatch")

    def test_invalid_json_duplicate_keys_and_nan(self):
        good = canonical_json(self.original)
        for payload in (b"{", good[:-1] + b',"model":"DELTA 2"}',
                        good.replace(b'"station_input_w":500', b'"station_input_w":NaN')):
            with self.subTest(payload=payload), self.assertRaises(RecordError) as ctx:
                admit(topic(self.original), payload)
            self.assertEqual(ctx.exception.code, "invalid_json")

    def test_simulated_fixtures_never_map_to_real_bucket(self):
        for path in sorted(FIXTURES.glob("*.json")):
            expected = json.loads(path.read_text()).get("expected")
            if expected is not None:
                with self.subTest(fixture=path.name):
                    self.assertEqual(expected["source"], "simulated")
                    self.assertEqual(to_point(expected).bucket, "ecoflow_simulated")
                    self.assertIn("label=SIMULATED,", to_point(expected).line)
        for field, value in (("source", "real"), ("label", "REAL"), ("simulated", False)):
            tampered = copy.deepcopy(self.original)
            tampered[field] = value
            with self.subTest(field=field), self.assertRaises(RecordError):
                to_point(tampered)


if __name__ == "__main__":
    unittest.main()
