"""Outbox tests (step 9): disk queue, scripted publish outcomes, sample IDs.

All envelopes here are SIMULATED synthetic test data (the one ``source: real``
envelope is a synthetic syntax check, never enqueued or published). Every file
goes in a ``tempfile`` directory. Run from the work dir:
    python3 -m unittest discover -s reference/ecoflow_ref/tests
"""

import copy
import json
import re
import sqlite3
import subprocess
import sys
import tempfile
import unittest
import uuid
from pathlib import Path

_PACKAGE_PARENT = str(Path(__file__).resolve().parents[2])  # .../vpp-c2c
if _PACKAGE_PARENT not in sys.path:
    sys.path.insert(0, _PACKAGE_PARENT)

from ecoflow_ref.common import Outcome, PublishResult, canonical_json, content_sha256  # noqa: E402
from ecoflow_ref.normalizer import Rejection, normalize  # noqa: E402
from ecoflow_ref.outbox import (  # noqa: E402
    DrainReport, EnqueueResult, Outbox, OutboxConflict, OutboxError, allocate_sample_id)
from ecoflow_ref.simulator import FAULT_KINDS, fault_kind, simulate  # noqa: E402

# CONTRACT.md "Sample identity": <source>:<canonical lowercase 8-4-4-4-12 UUID>.
SAMPLE_ID_RULE = r"{source}:[0-9a-f]{{8}}-[0-9a-f]{{4}}-[0-9a-f]{{4}}-[0-9a-f]{{4}}-[0-9a-f]{{12}}"

# What each injected fault must give, derived from CONTRACT.md by hand
# (None = accepted). The charge-shaped base keeps non-null zero outputs.
FAULT_EXPECTED_CODE = {
    "dropout": None,
    "null_value": None,
    "stale_field": None,
    "unknown_time": None,
    "negative_value": "invalid_measurement",
    "non_numeric_value": "invalid_measurement",
    "future_time": "future_measurement",
    "all_missing": "no_measurements",
}

FAILURES = (Outcome.TIMEOUT, Outcome.NOT_CONNECTED, Outcome.ERROR, Outcome.REFUSED)


class FakePublisher:
    """Returns scripted outcomes in order, then ACKED. Records every call."""

    def __init__(self, outcomes=(), on_publish=None):
        self.script = list(outcomes)
        self.on_publish = on_publish
        self.calls = []  # (sample_id, canonical record bytes, timeout_s)

    def publish(self, record, timeout_s):
        self.calls.append((record["sample_id"], canonical_json(record), timeout_s))
        if self.on_publish is not None:
            self.on_publish(record)
        outcome = self.script.pop(0) if self.script else Outcome.ACKED
        return PublishResult(outcome, record["sample_id"], mid=len(self.calls))

    @property
    def sent_ids(self):
        return [sample_id for sample_id, _, _ in self.calls]


class RaisingPublisher:
    def publish(self, record, timeout_s):
        raise RuntimeError("publisher bug")


class OutboxTestCase(unittest.TestCase):
    def setUp(self):
        tmp = tempfile.TemporaryDirectory(prefix="ecoflow_outbox_")
        self.addCleanup(tmp.cleanup)
        self.tmp = Path(tmp.name)
        self.path = self.tmp / "run" / "outbox.sqlite"

    def open(self, **kwargs):
        outbox = Outbox(self.path, **kwargs)
        self.addCleanup(outbox.close)
        return outbox

    def raw(self):
        """A separate plain connection, to see only what is committed."""
        conn = sqlite3.connect(str(self.path))
        self.addCleanup(conn.close)
        return conn

    def rows(self, sql, args=()):
        conn = sqlite3.connect(str(self.path))
        try:
            return conn.execute(sql, args).fetchall()
        finally:
            conn.close()

    def charge(self, run="step9-charge", count=4, **kwargs):
        return simulate("charge", run, seed=9, count=count, **kwargs)


class EnqueueTests(OutboxTestCase):
    def test_reader_stale_envelope_enqueue_drain_admit_round_trip(self):
        from datetime import datetime, timezone
        from ecoflow_ref.reader import Reader, Snapshot
        from ecoflow_ref.storage import admit
        now = [0]
        def sleep(delay):
            now[0] += delay
        snapshot = Snapshot(self.charge(count=1)[0]['data'])
        rows = list(Reader(lambda _: snapshot, station_id='sim-reader', max_reads=3,
                           stale_after_s=30, clock=lambda: now[0], sleep=sleep,
                           utcnow=lambda: datetime(2026, 11, 25, tzinfo=timezone.utc)).poll())
        result = rows[-1]
        self.assertTrue(result.stale)
        self.assertTrue(result.envelope['snapshot_stale'])
        outbox = self.open()
        self.assertEqual(outbox.enqueue(result.envelope, 'reader-stale').state, 'pending')
        stored = outbox.get(result.record['sample_id'])
        self.assertEqual(normalize(json.loads(stored['envelope_json'])), result.record)
        self.assertEqual(json.loads(stored['record_json']), result.record)
        self.assertEqual(stored['record_sha256'], content_sha256(result.record))
        admitted = []
        def receive(record):
            admitted.append(admit('solar/site/sim-reader/telemetry/ecoflow_v1/simulated',
                                  canonical_json(record)))
        self.assertEqual(outbox.drain(FakePublisher(on_publish=receive)), DrainReport(1, 0, 0))
        self.assertEqual(admitted, [result.record])
        self.assertEqual(outbox.get(result.record['sample_id'])['state'], 'acked')

    def test_charge_envelopes_are_committed_pending(self):
        outbox = self.open()
        envelopes = self.charge()
        for env in envelopes:
            result = outbox.enqueue(env, "step9-charge")
            self.assertEqual(result, EnqueueResult("pending", env["sample_id"], None))
        rows = self.raw().execute(
            "SELECT sample_id, run, envelope_json, envelope_sha256, record_json, record_sha256, "
            "state, attempts, last_outcome FROM outbox ORDER BY seq").fetchall()
        self.assertEqual(len(rows), len(envelopes))
        for env, row in zip(envelopes, rows):
            record = normalize(env)
            self.assertEqual(row, (env["sample_id"], "step9-charge",
                                   canonical_json(env).decode(), content_sha256(env),
                                   canonical_json(record).decode(), content_sha256(record),
                                   "pending", 0, None))
            self.assertEqual(json.loads(row[4])["label"], "SIMULATED")
        self.assertEqual(outbox.counts()["pending"], len(envelopes))

    def test_each_enqueue_is_committed_before_any_publish(self):
        outbox = self.open()
        envelopes = self.charge(count=3)
        for env in envelopes:
            outbox.enqueue(env, "step9-charge")
        seen = []

        def check_committed(record):
            # Another connection must see every row already, before this send.
            states = dict(self.rows("SELECT sample_id, state FROM outbox"))
            seen.append(states[record["sample_id"]])
            self.assertEqual(len(states), len(envelopes))

        outbox.drain(FakePublisher(on_publish=check_committed))
        self.assertEqual(seen, ["pending"] * len(envelopes))

    def test_fault_envelopes_rejects_never_reach_publisher(self):
        self.assertEqual(set(FAULT_EXPECTED_CODE), set(FAULT_KINDS))
        outbox = self.open()
        envelopes = simulate("fault", "step9-fault", seed=9, count=2 * len(FAULT_KINDS))
        accepted, rejected = [], {}
        for index, env in enumerate(envelopes):
            expected = FAULT_EXPECTED_CODE[fault_kind(index)]
            try:
                normalize(copy.deepcopy(env))
                normalizer_code = None
            except Rejection as exc:
                normalizer_code = exc.code
            self.assertEqual(normalizer_code, expected, fault_kind(index))
            result = outbox.enqueue(env, "step9-fault")
            if expected is None:
                self.assertEqual(result, EnqueueResult("pending", env["sample_id"], None))
                accepted.append(env["sample_id"])
            else:
                self.assertEqual(result, EnqueueResult("rejected", env["sample_id"], expected))
                self.assertIsNone(outbox.get(env["sample_id"]))
                rejected[content_sha256(env)] = (env, expected)

        reject_rows = self.rows("SELECT envelope_sha256, run, sample_id, code, envelope_json "
                                "FROM rejects")
        self.assertEqual(len(reject_rows), len(rejected))
        for sha, run, sample_id, code, envelope_json in reject_rows:
            env, expected = rejected[sha]
            self.assertEqual((run, sample_id, code), ("step9-fault", env["sample_id"], expected))
            self.assertEqual(json.loads(envelope_json), env)

        publisher = FakePublisher()
        report = outbox.drain(publisher)
        self.assertEqual(report, DrainReport(acked=len(accepted), failed=0, remaining=0))
        self.assertEqual(publisher.sent_ids, accepted)
        self.assertFalse(set(publisher.sent_ids) & {e["sample_id"] for e, _ in rejected.values()})

        counts = outbox.counts("step9-fault")
        self.assertEqual(counts["acked"], len(accepted))
        self.assertEqual(counts["rejected"], {"invalid_envelope": 0, "provenance_mismatch": 0,
                                              "future_measurement": 2, "invalid_measurement": 4,
                                              "no_measurements": 2})

    def test_reject_without_string_sample_id(self):
        outbox = self.open()
        env = self.charge(count=1)[0]
        env["sample_id"] = 7
        self.assertEqual(outbox.enqueue(env, "step9-bad"),
                         EnqueueResult("rejected", None, "invalid_envelope"))
        self.assertEqual(outbox.enqueue([1, 2], "step9-bad"),
                         EnqueueResult("rejected", None, "invalid_envelope"))
        self.assertEqual(self.rows("SELECT sample_id, code FROM rejects"),
                         [(None, "invalid_envelope"), (None, "invalid_envelope")])

    def test_same_rejected_envelope_twice_changes_nothing(self):
        outbox = self.open()
        env = simulate("fault", "step9-fault", seed=9, count=5)[4]  # negative_value
        first = outbox.enqueue(env, "step9-fault")
        before = self.rows("SELECT * FROM rejects")
        self.assertEqual(outbox.enqueue(copy.deepcopy(env), "other-run"), first)
        self.assertEqual(self.rows("SELECT * FROM rejects"), before)

    def test_same_id_same_envelope_changes_nothing(self):
        outbox = self.open()
        env = self.charge(count=1)[0]
        outbox.enqueue(env, "step9-charge")
        before_row, before_counts = outbox.get(env["sample_id"]), outbox.counts()
        reordered = dict(reversed(list(copy.deepcopy(env).items())))  # same canonical JSON
        for again in (env, reordered):
            self.assertEqual(outbox.enqueue(again, "step9-charge"),
                             EnqueueResult("duplicate", env["sample_id"], None))
        self.assertEqual(outbox.get(env["sample_id"]), before_row)
        self.assertEqual(outbox.counts(), before_counts)

        outbox.drain(FakePublisher())  # an acked row stays acked
        acked_row = outbox.get(env["sample_id"])
        self.assertEqual(outbox.enqueue(env, "step9-charge").state, "duplicate")
        self.assertEqual(outbox.get(env["sample_id"]), acked_row)
        self.assertEqual(acked_row["state"], "acked")

    def test_same_id_different_envelope_conflicts_and_keeps_original(self):
        outbox = self.open()
        env = self.charge(count=1)[0]
        outbox.enqueue(env, "step9-charge")
        original, counts = outbox.get(env["sample_id"]), outbox.counts()
        changed = copy.deepcopy(env)
        changed["data"]["pd.wattsInSum"] += 1
        with self.assertRaises(OutboxConflict) as caught:
            outbox.enqueue(changed, "step9-charge")
        self.assertEqual(caught.exception.sample_id, env["sample_id"])
        self.assertEqual(outbox.get(env["sample_id"]), original)
        self.assertEqual(outbox.counts(), counts)
        self.assertEqual(json.loads(original["envelope_json"]), env)

        outbox.drain(FakePublisher())
        with self.assertRaises(OutboxConflict):
            outbox.enqueue(changed, "step9-charge")
        self.assertEqual(json.loads(outbox.get(env["sample_id"])["envelope_json"]), env)

    def test_queue_full_refuses_and_counts(self):
        outbox = self.open(max_pending=2)
        first, second, third = self.charge(count=3)
        self.assertEqual(outbox.enqueue(first, "step9-full").state, "pending")
        self.assertEqual(outbox.enqueue(second, "step9-full").state, "pending")
        self.assertEqual(outbox.enqueue(third, "step9-full"),
                         EnqueueResult("refused_full", third["sample_id"], None))
        self.assertIsNone(outbox.get(third["sample_id"]))
        counts = outbox.counts("step9-full")
        self.assertEqual((counts["pending"], counts["dropped_queue_full"]), (2, 1))
        # A stored envelope offered again to a full queue is a duplicate, not a drop.
        self.assertEqual(outbox.enqueue(first, "step9-full").state, "duplicate")
        self.assertEqual(outbox.enqueue(third, "step9-full").state, "refused_full")
        self.assertEqual(outbox.counts("step9-full")["dropped_queue_full"], 2)
        self.assertEqual(outbox.counts("another-run")["dropped_queue_full"], 0)
        # Draining frees space; the refused acquisition may then be enqueued.
        outbox.drain(FakePublisher())
        self.assertEqual(outbox.enqueue(third, "step9-full").state, "pending")
        self.assertEqual(outbox.counts()["dropped_queue_full"], 2)

    def test_unencodable_envelope_raises_and_stores_nothing(self):
        outbox = self.open()
        env = self.charge(count=1)[0]
        env["data"]["pd.wattsInSum"] = float("nan")
        with self.assertRaises(ValueError):
            outbox.enqueue(env, "step9-bad")
        self.assertEqual(self.rows("SELECT COUNT(*) FROM outbox"), [(0,)])
        self.assertEqual(self.rows("SELECT COUNT(*) FROM rejects"), [(0,)])

    def test_argument_checks(self):
        with self.assertRaises(ValueError):
            Outbox(self.path, max_pending=0)
        with self.assertRaises(ValueError):
            Outbox(self.path, max_pending=True)
        outbox = self.open()
        env = self.charge(count=1)[0]
        for run in ("", None, 3):
            with self.assertRaises(ValueError):
                outbox.enqueue(env, run)
        for timeout in (0, -1, float("nan"), float("inf"), "5", True):
            with self.assertRaises(ValueError):
                outbox.drain(FakePublisher(), timeout_s=timeout)
        with self.assertRaises(ValueError):
            outbox.drain(FakePublisher(), max_items=-1)


class DrainTests(OutboxTestCase):
    def test_acked_changes_row_to_acked(self):
        outbox = self.open()
        envelopes = self.charge(count=3)
        for env in envelopes:
            outbox.enqueue(env, "step9-charge")
        publisher = FakePublisher()
        self.assertEqual(outbox.drain(publisher, timeout_s=2.5),
                         DrainReport(acked=3, failed=0, remaining=0))
        for env in envelopes:
            row = outbox.get(env["sample_id"])
            self.assertEqual((row["state"], row["attempts"], row["last_outcome"]),
                             ("acked", 1, "acked"))
        self.assertEqual([timeout for _, _, timeout in publisher.calls], [2.5] * 3)
        # The published bytes are exactly the stored record.
        for (sample_id, sent, _), env in zip(publisher.calls, envelopes):
            self.assertEqual(sent.decode(), outbox.get(sample_id)["record_json"])
        self.assertEqual(outbox.drain(FakePublisher()), DrainReport(0, 0, 0))

    def test_failures_keep_pending_add_attempt_and_stop(self):
        for outcome in FAILURES:
            with self.subTest(outcome=outcome.value):
                path = self.tmp / f"{outcome.value}.sqlite"
                outbox = Outbox(path)
                self.addCleanup(outbox.close)
                envelopes = self.charge(count=3)
                ids = [env["sample_id"] for env in envelopes]
                for env in envelopes:
                    outbox.enqueue(env, "step9-fail")
                publisher = FakePublisher([Outcome.ACKED, outcome])
                self.assertEqual(outbox.drain(publisher),
                                 DrainReport(acked=1, failed=1, remaining=2))
                self.assertEqual(publisher.sent_ids, ids[:2])  # stopped: ids[2] never sent
                failed = outbox.get(ids[1])
                self.assertEqual((failed["state"], failed["attempts"], failed["last_outcome"]),
                                 ("pending", 1, outcome.value))
                untouched = outbox.get(ids[2])
                self.assertEqual((untouched["state"], untouched["attempts"],
                                  untouched["last_outcome"]), ("pending", 0, None))

                again = FakePublisher([outcome])  # still failing: attempts + 1 again
                self.assertEqual(outbox.drain(again), DrainReport(0, 1, 2))
                self.assertEqual(again.sent_ids, [ids[1]])
                self.assertEqual(outbox.get(ids[1])["attempts"], 2)

                recovered = FakePublisher()
                self.assertEqual(outbox.drain(recovered), DrainReport(2, 0, 0))
                self.assertEqual(recovered.sent_ids, ids[1:])
                self.assertEqual(outbox.get(ids[1])["attempts"], 3)
                self.assertEqual(outbox.counts()["attempts"], 1 + 3 + 1)

    def test_mismatched_ack_or_unknown_outcome_is_an_error(self):
        class WrongAck:
            def publish(self, record, timeout_s):
                return PublishResult(Outcome.ACKED, "simulated:" + str(uuid.uuid4()))

        class Garbage:
            def publish(self, record, timeout_s):
                return object()

        outbox = self.open()
        env = self.charge(count=1)[0]
        outbox.enqueue(env, "step9-charge")
        for publisher in (WrongAck(), Garbage()):
            self.assertEqual(outbox.drain(publisher), DrainReport(0, 1, 1))
            self.assertEqual(outbox.get(env["sample_id"])["last_outcome"], "error")
        self.assertEqual(outbox.get(env["sample_id"])["attempts"], 2)

    def test_raising_publisher_records_error_and_propagates(self):
        outbox = self.open()
        env = self.charge(count=1)[0]
        outbox.enqueue(env, "step9-charge")
        with self.assertRaises(RuntimeError):
            outbox.drain(RaisingPublisher())
        row = outbox.get(env["sample_id"])
        self.assertEqual((row["state"], row["attempts"], row["last_outcome"]),
                         ("pending", 1, "error"))

    def test_drain_order_equals_enqueue_order(self):
        outbox = self.open()
        charge = self.charge(run="step9-a", count=4)
        later = self.charge(run="step9-b", count=4, start="2026-11-15T00:00:00Z")
        # Enqueue order differs from received_at and from sample_id sort order.
        order = [later[3], charge[1], later[0], charge[3], charge[0], later[2], later[1], charge[2]]
        for env in order:
            outbox.enqueue(env, "step9-a" if env in charge else "step9-b")
        expected = [env["sample_id"] for env in order]
        self.assertNotEqual(expected, sorted(expected))

        publisher = FakePublisher([Outcome.ACKED, Outcome.ACKED, Outcome.TIMEOUT])
        self.assertEqual(outbox.drain(publisher), DrainReport(2, 1, 6))
        self.assertEqual(outbox.drain(publisher, max_items=2), DrainReport(2, 0, 4))
        self.assertEqual(outbox.drain(publisher, max_items=0), DrainReport(0, 0, 4))
        self.assertEqual(outbox.drain(publisher), DrainReport(4, 0, 0))
        # Every id once, in enqueue order, plus one retry of the timed-out third.
        self.assertEqual(publisher.sent_ids, expected[:3] + expected[2:])


class PersistenceTests(OutboxTestCase):
    def test_new_outbox_on_same_file_sees_every_state(self):
        outbox = Outbox(self.path, max_pending=4)
        envelopes = self.charge(count=5)
        fault = simulate("fault", "step9-charge", seed=9, count=5)[4]  # negative_value
        for env in envelopes[:4]:
            outbox.enqueue(env, "step9-charge")
        self.assertEqual(outbox.enqueue(envelopes[4], "step9-charge").state, "refused_full")
        self.assertEqual(outbox.enqueue(fault, "step9-charge").state, "rejected")
        outbox.drain(FakePublisher([Outcome.ACKED, Outcome.NOT_CONNECTED]))
        rows = {env["sample_id"]: outbox.get(env["sample_id"]) for env in envelopes}
        counts = outbox.counts()
        outbox.close()
        outbox.close()  # safe twice
        with self.assertRaises(OutboxError):
            outbox.counts()

        reopened = self.open(max_pending=4)
        self.assertEqual({sid: reopened.get(sid) for sid in rows}, rows)
        self.assertEqual(reopened.counts(), counts)
        self.assertEqual((counts["pending"], counts["acked"], counts["dropped_queue_full"],
                          counts["rejected"]["invalid_measurement"], counts["attempts"]),
                         (3, 1, 1, 1, 2))
        self.assertEqual(rows[envelopes[1]["sample_id"]]["last_outcome"], "not_connected")
        self.assertIsNone(rows[envelopes[4]["sample_id"]])
        # The reopened queue resumes at the failed row, in order.
        publisher = FakePublisher()
        self.assertEqual(reopened.drain(publisher), DrainReport(3, 0, 0))
        self.assertEqual(publisher.sent_ids, [env["sample_id"] for env in envelopes[1:4]])

    def test_file_settings(self):
        outbox = self.open()
        conn = outbox._conn
        self.assertEqual(conn.execute("PRAGMA journal_mode").fetchone()[0], "wal")
        self.assertEqual(conn.execute("PRAGMA synchronous").fetchone()[0], 2)  # FULL
        self.assertEqual(conn.execute("PRAGMA busy_timeout").fetchone()[0], 5000)
        self.assertEqual(self.raw().execute("PRAGMA journal_mode").fetchone()[0], "wal")
        self.assertEqual(self.raw().execute("PRAGMA integrity_check").fetchone()[0], "ok")
        columns = [row[1] for row in self.raw().execute("PRAGMA table_info(outbox)")]
        for name in ("sample_id", "run", "envelope_json", "envelope_sha256", "record_json",
                     "record_sha256", "state", "attempts", "last_outcome", "enqueued_at",
                     "updated_at"):
            self.assertIn(name, columns)

    def test_foreign_file_is_refused(self):
        garbage = self.tmp / "garbage.sqlite"
        garbage.write_bytes(b"this is not a database file" * 100)
        with self.assertRaises(OutboxError):
            Outbox(garbage)
        other = self.tmp / "other.sqlite"
        conn = sqlite3.connect(str(other))
        conn.execute("CREATE TABLE unrelated (x)")
        conn.commit()
        conn.close()
        with self.assertRaises(OutboxError):
            Outbox(other)

    def test_context_manager_closes(self):
        with Outbox(self.path) as outbox:
            outbox.enqueue(self.charge(count=1)[0], "step9-charge")
        with self.assertRaises(OutboxError):
            outbox.get("x")


class SampleIdTests(OutboxTestCase):
    def test_allocate_sample_id_matches_contract_and_normalizer(self):
        template = self.charge(count=1)[0]
        for source in ("real", "simulated"):
            with self.subTest(source=source):
                ids = {allocate_sample_id(source) for _ in range(50)}
                self.assertEqual(len(ids), 50)
                for sample_id in ids:
                    self.assertRegex(sample_id, "^" + SAMPLE_ID_RULE.format(source=source) + "$")
                    parsed = uuid.UUID(sample_id.split(":", 1)[1])
                    self.assertEqual((parsed.version, str(parsed)),
                                     (4, sample_id.split(":", 1)[1]))
                env = copy.deepcopy(template)
                env.update(sample_id=allocate_sample_id(source), source=source,
                           simulated=(source == "simulated"))
                record = normalize(env)
                self.assertEqual(record["sample_id"], env["sample_id"])
                self.assertEqual(record["label"], "SIMULATED" if source == "simulated" else "REAL")

    def test_allocated_simulated_id_round_trips_through_outbox(self):
        outbox = self.open()
        env = self.charge(count=1)[0]
        env["sample_id"] = allocate_sample_id("simulated")
        self.assertEqual(outbox.enqueue(env, "step9-alloc").state, "pending")
        publisher = FakePublisher()
        outbox.drain(publisher)
        self.assertEqual(publisher.sent_ids, [env["sample_id"]])

    def test_allocate_sample_id_refuses_other_sources(self):
        for source in ("", "Real", "sim", None, b"real"):
            with self.assertRaises(ValueError):
                allocate_sample_id(source)

    def test_simulator_ids_are_unchanged(self):
        for env in self.charge(count=3):
            self.assertTrue(re.fullmatch(SAMPLE_ID_RULE.format(source="simulated"),
                                         env["sample_id"]))
            self.assertEqual(uuid.UUID(env["sample_id"].split(":", 1)[1]).version, 5)


class ImportTests(unittest.TestCase):
    def test_import_works_without_paho(self):
        code = ("import sys; sys.modules['paho'] = None; sys.path.insert(0, sys.argv[1]); "
                "import ecoflow_ref.outbox, ecoflow_ref.common; "
                "assert not any(m.startswith('paho') and sys.modules[m] is not None "
                "for m in sys.modules)")
        done = subprocess.run([sys.executable, "-c", code, _PACKAGE_PARENT],
                              capture_output=True, text=True, timeout=30)
        self.assertEqual(done.returncode, 0, done.stderr)


if __name__ == "__main__":
    unittest.main()
