"""Subscriber tests (step 14): fake MQTT client, fake InfluxDB writer, real Ledger in temp dirs.

No broker or database is needed. All records are SIMULATED, built with the simulator
and the normalizer. Run from the work dir:
    python3 -m unittest discover -s reference/ecoflow_ref/tests
"""

import copy
import importlib.util
import json
import logging
import signal
import sys
import tempfile
import unittest
from pathlib import Path

_PACKAGE_PARENT = str(Path(__file__).resolve().parents[2])  # .../vpp-c2c
if _PACKAGE_PARENT not in sys.path:
    sys.path.insert(0, _PACKAGE_PARENT)

from ecoflow_ref import subscriber as sub  # noqa: E402
from ecoflow_ref.common import canonical_json  # noqa: E402
from ecoflow_ref.influx_writer import WriteResult  # noqa: E402
from ecoflow_ref.normalizer import normalize  # noqa: E402
from ecoflow_ref.publisher import telemetry_topic  # noqa: E402
from ecoflow_ref.run_local import Producer, load_or_create_run  # noqa: E402
from ecoflow_ref.simulator import GENERATION, simulate  # noqa: E402
from ecoflow_ref.storage import Ledger, to_point  # noqa: E402

PAHO = importlib.util.find_spec("paho") is not None
ROOT = "solar/"
_QUIET = logging.NullHandler()  # expected warnings (rejects, failed writes) stay out of test output


def setUpModule():
    for name in ("ecoflow_ref.subscriber", "ecoflow_ref.run_local"):
        logging.getLogger(name).addHandler(_QUIET)


def tearDownModule():
    for name in ("ecoflow_ref.subscriber", "ecoflow_ref.run_local"):
        logging.getLogger(name).removeHandler(_QUIET)


def records(count=3, scenario="charge", run="test-sub"):
    return [normalize(env) for env in simulate(scenario, run, count=count)]


def topic_of(record):
    return telemetry_topic(ROOT, record["station_id"], record["source"])


class FakeWriter:
    """Scripted InfluxDB writer: records every call; ``write_ok``/``confirm_ok`` steer results."""

    def __init__(self):
        self.write_ok = True
        self.confirm_ok = True
        self.raise_on_write = False
        self.writes = []
        self.confirms = []
        self.stored = set()

    def write(self, bucket, line):
        self.writes.append((bucket, line))
        if self.raise_on_write:
            raise OSError("fake connection reset")
        if self.write_ok:
            self.stored.add(line.split("sample_id=", 1)[1].split(",", 1)[0])
            return WriteResult(True, 204, "")
        return WriteResult(False, 500, "HTTP 500: fake failure")

    def confirm(self, bucket, sample_id, received_at):
        self.confirms.append((bucket, sample_id, received_at))
        return self.confirm_ok and sample_id in self.stored


class FakeClient:
    """paho-like client. ``ack`` checks the ledger state at the moment of acknowledgment."""

    def __init__(self, ledger_path=None):
        self.ledger_path = ledger_path
        self.acks = []
        self.ack_seen_rows = []
        self.subscribed = []
        self.events = []

    def ack(self, mid, qos):
        self.acks.append((mid, qos))
        if self.ledger_path is not None:
            with Ledger(self.ledger_path) as other:  # a second connection sees only committed data
                counts = other.counts()
            self.ack_seen_rows.append(counts)

    def subscribe(self, topic, qos=0):
        self.subscribed.append((topic, qos))
        return (0, 1)


class Msg:
    def __init__(self, topic, payload, mid, qos=1):
        self.topic, self.payload, self.mid, self.qos = topic, payload, mid, qos


class SubscriberTests(unittest.TestCase):
    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.ledger_path = str(Path(tmp.name) / "ledger.sqlite")
        self.ledger = Ledger(self.ledger_path)
        self.addCleanup(self.ledger.close)
        self.writer = FakeWriter()
        self.client = FakeClient(self.ledger_path)
        self.sub = sub.Subscriber(self.ledger, self.writer, self.client, root=ROOT)

    def deliver(self, record, mid=1, topic=None, payload=None):
        msg = Msg(topic or topic_of(record), canonical_json(record) if payload is None else payload, mid)
        self.sub.on_message(self.client, None, msg)

    def test_subscription_topic_and_qos_on_connect(self):
        self.sub.on_connect(self.client, None, {}, 0, None)
        self.assertEqual(self.client.subscribed, [("solar/site/+/telemetry/ecoflow_v1/+", 1)])
        self.assertEqual(sub.subscription_topic("lab/"), "lab/site/+/telemetry/ecoflow_v1/+")

    def test_refused_connack_does_not_subscribe(self):
        self.sub.on_connect(self.client, None, {}, 5, None)
        self.assertEqual(self.client.subscribed, [])

    def test_good_message_is_written_confirmed_stored_then_acked(self):
        record = records(1)[0]
        self.deliver(record, mid=7)
        point = to_point(record)
        self.assertEqual(self.writer.writes, [(point.bucket, point.line)])
        self.assertEqual(point.bucket, "ecoflow_simulated")
        self.assertIn("label=SIMULATED", point.line)
        self.assertEqual(self.writer.confirms, [("ecoflow_simulated", record["sample_id"],
                                                 record["received_at"])])
        self.assertEqual(self.client.acks, [(7, 1)])
        # At the moment of the ack, another connection already saw the committed, stored row.
        self.assertEqual(self.client.ack_seen_rows[0]["received"], 1)
        self.assertEqual(self.client.ack_seen_rows[0]["stored"], 1)
        self.assertEqual(self.ledger.get(record["sample_id"])["state"], "stored")

    def test_redelivery_writes_once_and_acks_each_delivery(self):
        record = records(1)[0]
        for mid in (1, 2, 3):
            self.deliver(record, mid=mid)
        self.assertEqual(len(self.writer.writes), 1)
        self.assertEqual(self.client.acks, [(1, 1), (2, 1), (3, 1)])
        counts = self.ledger.counts()
        self.assertEqual((counts["received"], counts["stored"], counts["duplicates"]), (1, 1, 2))

    def test_write_failure_leaves_row_received_and_retry_stores_it(self):
        recs = records(3)
        self.writer.write_ok = False
        for mid, record in enumerate(recs, 1):
            self.deliver(record, mid=mid)
        # Acked after the observe commit even though the write failed: the ledger holds them.
        self.assertEqual(len(self.client.acks), 3)
        self.assertTrue(all(seen["received"] >= 1 and seen["stored"] == 0
                            for seen in self.client.ack_seen_rows))
        self.assertEqual(self.ledger.counts()["pending"], 3)
        self.assertEqual(self.sub.retry_pending(), (3, 0))  # still failing: nothing changes
        self.writer.write_ok = True
        self.assertEqual(self.sub.retry_pending(), (3, 3))
        counts = self.ledger.counts()
        self.assertEqual((counts["stored"], counts["pending"]), (3, 0))
        self.assertEqual(self.sub.retry_pending(), (0, 0))

    def test_unconfirmed_write_is_not_marked_stored(self):
        record = records(1)[0]
        self.writer.confirm_ok = False
        self.deliver(record)
        self.assertEqual(self.ledger.get(record["sample_id"])["state"], "received")
        self.writer.confirm_ok = True
        self.sub.retry_pending()
        self.assertEqual(self.ledger.get(record["sample_id"])["state"], "stored")

    def test_archived_pre_battery_records_are_stored_not_rejected(self):
        # Records normalized before the 2026-11-23 battery extension omit both
        # battery fields. A pending row must not loop in the retry pass, and an
        # outbox resend or broker redelivery must not be rejected.
        legacy = records(2, run="test-sub-archived")
        for record in legacy:
            for field in ("battery_soc_pct", "battery_remain_time_min"):
                del record[field]
                del record["quality"][field]
        self.writer.write_ok = False
        self.deliver(legacy[0], mid=1)
        self.assertEqual(self.ledger.counts()["pending"], 1)
        self.writer.write_ok = True
        self.assertEqual(self.sub.retry_pending(), (1, 1))
        self.deliver(legacy[1], mid=2)
        self.deliver(legacy[1], mid=3)  # redelivery of the same archived content
        counts = self.ledger.counts()
        self.assertEqual((counts["stored"], counts["pending"], counts["duplicates"],
                          counts["conflicts"]), (2, 0, 1, 0))
        self.assertEqual(sum(counts["rejects"].values()), 0)
        self.assertTrue(all("battery" not in line for _, line in self.writer.writes))

    def test_writer_exception_never_escapes(self):
        record = records(1)[0]
        self.writer.raise_on_write = True
        self.deliver(record, mid=4)
        self.assertEqual(self.ledger.get(record["sample_id"])["state"], "received")
        self.assertEqual(self.client.acks, [(4, 1)])
        self.assertEqual(self.sub.stats["store_failed"], 1)

    def test_duplicate_of_received_row_retries_the_store(self):
        record = records(1)[0]
        self.writer.write_ok = False
        self.deliver(record, mid=1)
        self.writer.write_ok = True
        self.deliver(record, mid=2)
        self.assertEqual(self.ledger.get(record["sample_id"])["state"], "stored")

    def test_bad_payloads_are_rejected_with_code_acked_and_never_written(self):
        record = records(1)[0]
        real = copy.deepcopy(record)
        real.update(source="real", label="REAL", simulated=False,
                    sample_id="real:" + record["sample_id"].split(":", 1)[1])
        tampered = dict(record, label="REAL")
        cases = [
            ("invalid_json", topic_of(record), b"{not json"),
            ("invalid_json", topic_of(record), b"\xff\xfe"),
            ("invalid_json", topic_of(record), b'{"a":1,"a":2}'),
            ("invalid_record", topic_of(record), canonical_json(dict(record, extra=1))),
            ("label_mismatch", topic_of(record), canonical_json(tampered)),
            ("topic_mismatch", "solar/site/other-station/telemetry/ecoflow_v1/simulated",
             canonical_json(record)),
            ("topic_mismatch", "solar/site/sim-delta2-01/telemetry/ecoflow_v1/real", canonical_json(record)),
            ("real_not_authorized", topic_of(real), canonical_json(real)),
        ]
        for mid, (code, topic, payload) in enumerate(cases, 1):
            with self.subTest(code=code, mid=mid):
                self.assertEqual(self.sub.handle(topic, payload, mid, 1), "rejected")
        counts = self.ledger.counts()
        self.assertEqual(counts["received"], 0)
        self.assertEqual(counts["rejects"], {"invalid_json": 3, "invalid_record": 1, "label_mismatch": 1,
                                             "topic_mismatch": 2, "real_not_authorized": 1})
        self.assertEqual(self.writer.writes, [])
        self.assertEqual(len(self.client.acks), len(cases))

    def test_non_utf8_topic_is_rejected_not_raised(self):
        class BadTopicMsg(Msg):
            @property
            def topic(self):
                raise UnicodeDecodeError("utf-8", b"\xff", 0, 1, "invalid start byte")

            @topic.setter
            def topic(self, value):
                pass

        self.sub.on_message(self.client, None, BadTopicMsg("x", canonical_json(records(1)[0]), 9))
        self.assertEqual(self.ledger.counts()["rejects"]["topic_mismatch"], 1)
        self.assertEqual(self.client.acks, [(9, 1)])

    def test_conflict_is_counted_not_written_and_original_kept(self):
        record = records(1)[0]
        self.deliver(record, mid=1)
        changed = copy.deepcopy(record)
        changed["station_input_w"] = float(record["station_input_w"]) + 1
        self.deliver(changed, mid=2)
        self.assertEqual(len(self.writer.writes), 1)
        self.assertEqual(self.ledger.counts()["conflicts"], 1)
        self.assertEqual(json.loads(self.ledger.get(record["sample_id"])["record_json"]), record)
        self.assertEqual(self.client.acks, [(1, 1), (2, 1)])

    def test_ledger_failure_is_not_acknowledged(self):
        record = records(1)[0]
        self.ledger.close()  # observe now raises LedgerError
        self.assertEqual(self.sub.handle(topic_of(record), canonical_json(record), 3, 1), "ledger_error")
        self.assertEqual(self.client.acks, [])
        self.assertEqual(self.writer.writes, [])
        self.assertEqual(self.sub.handle(topic_of(record), b"{bad", 4, 1), "ledger_error")
        self.assertEqual(self.client.acks, [])

    def test_real_bucket_is_never_written(self):
        record = records(1)[0]
        self.ledger.observe(record)
        original = sub.to_point
        try:
            sub.to_point = lambda rec: type(original(rec))("ecoflow_real", original(rec).line)
            self.assertFalse(self.sub.store(record))
        finally:
            sub.to_point = original
        self.assertEqual(self.writer.writes, [])

    def test_sigterm_handler_stops_the_loop(self):
        class LoopClient(FakeClient):
            def __init__(self, owner):
                super().__init__()
                self.owner, self.loops, self.disconnected = owner, 0, False

            def connect_async(self, host, port, keepalive=60):
                assert host == "127.0.0.1"

            def reconnect(self):
                return 0

            def loop(self, timeout=1.0):
                self.loops += 1
                if self.loops == 3:
                    signal.raise_signal(signal.SIGTERM)  # handled by the installed handler
                return 0

            def disconnect(self):
                self.disconnected = True

        client = LoopClient(self)
        subscriber = sub.Subscriber(self.ledger, self.writer, client, root=ROOT, retry_s=0.01)
        old_term, old_int = signal.getsignal(signal.SIGTERM), signal.getsignal(signal.SIGINT)
        try:
            sub.install_signal_handlers(subscriber)
            self.assertEqual(subscriber.run("127.0.0.1", 1), 0)
        finally:
            signal.signal(signal.SIGTERM, old_term)
            signal.signal(signal.SIGINT, old_int)
        self.assertEqual(client.loops, 3)
        self.assertTrue(client.disconnected)

    @unittest.skipUnless(PAHO, "paho-mqtt not installed (gate G1)")
    def test_real_paho_client_settings(self):
        import paho.mqtt.client as mqtt

        client = sub.build_client()
        self.assertEqual(client._client_id, b"ecoflow-ref-subscriber")
        self.assertFalse(client._clean_session)
        self.assertEqual(client._protocol, mqtt.MQTTv311)
        self.assertTrue(client._manual_ack)
        self.assertTrue(callable(client.ack))


class RunLocalTests(unittest.TestCase):
    """The producer's resume file and real-time release (fake clock, fake publisher)."""

    def test_run_file_keeps_start_and_ids_on_resume(self):
        with tempfile.TemporaryDirectory() as tmp:
            path = Path(tmp) / "runs" / "r1.json"
            first, created = load_or_create_run(path, "r1", "charge", 0, 10, "sim-delta2-01", "now", 5)
            self.assertTrue(created)
            again, created = load_or_create_run(path, "r1", "charge", 0, 10, "sim-delta2-01", "now", 5)
            self.assertFalse(created)
            self.assertEqual(again["start"], first["start"])
            ids = [simulate("charge", "r1", count=5, start=s["start"])[4]["sample_id"] for s in (first, again)]
            self.assertEqual(ids[0], ids[1])
            with self.assertRaises(ValueError):
                load_or_create_run(path, "r1", "fault", 0, 10, "sim-delta2-01", "now", 5)
            with self.assertRaises(ValueError):
                load_or_create_run(path, "r1", "charge", 0, 10, "sim-delta2-01", "2020-01-01T00:00:00Z", 5)

    def test_run_from_an_earlier_simulator_generation_is_not_resumed(self):
        # A run file written before the 2026-11-23 battery extension (no generation
        # key, hand-written in that format). Its released payloads carry v1 IDs, so
        # re-simulating would enqueue them again under new IDs: refuse instead.
        with tempfile.TemporaryDirectory() as tmp:
            path = Path(tmp) / "runs" / "old.json"
            path.parent.mkdir()
            old = {"label": "SIMULATED", "run": "old", "scenario": "charge", "seed": 0,
                   "interval_s": 10, "station_id": "sim-delta2-01",
                   "start": "2026-11-21T07:13:45Z", "count": 12,
                   "created_at": "2026-11-21T07:13:45Z"}
            path.write_text(json.dumps(old), encoding="utf-8")
            with self.assertRaisesRegex(ValueError, "simulator_generation"):
                load_or_create_run(path, "old", "charge", 0, 10, "sim-delta2-01", "now", 12)
            self.assertEqual(json.loads(path.read_text(encoding="utf-8")), old)
            new, created = load_or_create_run(Path(tmp) / "runs" / "new.json", "new", "charge",
                                              0, 10, "sim-delta2-01", "now", 12)
            self.assertTrue(created)
            self.assertEqual(new["simulator_generation"], GENERATION)

    def test_payloads_are_released_at_received_at(self):
        from datetime import timedelta

        from ecoflow_ref.common import Outcome, PublishResult
        from ecoflow_ref.normalizer import parse_utc
        from ecoflow_ref.outbox import Outbox

        envs = simulate("charge", "rt", count=3, start="2026-01-01T00:00:00Z", interval_s=10)
        clock = {"t": parse_utc("2026-01-01T00:00:00Z")}
        sent = []

        class Pub:
            def publish(self, record, timeout_s):
                sent.append((record["sample_id"], clock["t"]))
                return PublishResult(Outcome.ACKED, record["sample_id"])

        def sleep(seconds):
            clock["t"] += timedelta(seconds=seconds)

        with tempfile.TemporaryDirectory() as tmp, Outbox(Path(tmp) / "o.sqlite") as outbox:
            producer = Producer(envs, "rt", outbox, Pub(), wall=lambda: clock["t"],
                                clock=lambda: clock["t"].timestamp(), sleep=sleep)
            self.assertEqual(producer.run_until_drained(5), 0)
            self.assertEqual(outbox.counts("rt")["acked"], 3)
        self.assertEqual([s for s, _ in sent], [e["sample_id"] for e in envs])
        for (_, at), env in zip(sent, envs):
            self.assertGreaterEqual(at, parse_utc(env["received_at"]))
            self.assertLess((at - parse_utc(env["received_at"])).total_seconds(), 1.0)


if __name__ == "__main__":
    unittest.main()
