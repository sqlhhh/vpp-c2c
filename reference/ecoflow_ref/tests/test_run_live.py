"""run_live: EcoFlow MQTT quota feed -> outbox. Loopback-only; synthetic credentials."""
import contextlib
import io
import json
import os
import socket
import tempfile
import threading
import time
import unittest
from datetime import datetime, timedelta, timezone
from unittest.mock import Mock as MockObject, patch

from ecoflow_ref import run_live as rl
from ecoflow_ref.normalizer import SOURCE_KEYS
from ecoflow_ref.outbox import Outbox
from ecoflow_ref.tests.test_outbox import FakePublisher

try:
    import paho.mqtt.client as mqtt
except ImportError:
    mqtt = None

PD = {"typeCode": "pdStatus", "moduleType": 1,
      "params": {"wattsInSum": 888, "wattsOutSum": 0, "remainTime": 25, "soc": 82}}
INV = {"typeCode": "invStatus", "moduleType": 3, "params": {"inputWatts": 880, "outputWatts": 0}}
EMS = {"typeCode": "emsStatus", "moduleType": 2, "params": {"lcdShowSoc": 82, "chgState": 1}}


def raw(body):
    return json.dumps(body).encode()


class FakeClock:
    def __init__(self):
        self.t = 1000.0
        self.wall0 = datetime(2026, 11, 29, 19, 0, 0, tzinfo=timezone.utc)

    def clock(self):
        return self.t

    def wall(self):
        return self.wall0 + timedelta(seconds=self.t - 1000.0)

    def sleep(self, s):
        self.t += max(s, 0.0)


class FeedStateTests(unittest.TestCase):
    def test_module_mapping_keeps_only_contract_keys(self):
        st = rl.FeedState()
        self.assertEqual(st.apply(raw(PD)), 3)
        self.assertEqual(st.apply(raw(INV)), 2)
        self.assertEqual(st.apply(raw(EMS)), 1)
        values, up, _ = st.snapshot()
        self.assertEqual(set(values), set(SOURCE_KEYS))
        self.assertEqual(values["pd.wattsInSum"], 888)
        self.assertEqual(values["inv.inputWatts"], 880)
        self.assertEqual(values["bms_emsStatus.lcdShowSoc"], 82)
        self.assertNotIn("pd.soc", values)          # not a contract key
        self.assertFalse(up)                         # no SUBACK seen yet

    def test_all_module_prefixes_match_reviewed_mapping(self):
        self.assertEqual(rl.MODULE_PREFIX, {
            "pdStatus": "pd", "invStatus": "inv", "emsStatus": "bms_emsStatus",
            "bmsStatus": "bms_bmsStatus", "mpptStatus": "mppt"})

    def test_parallel_reports_and_snapshots_are_copies(self):
        st = rl.FeedState()
        failures = []
        def update():
            try:
                for _ in range(100):
                    st.mark(True)
                    st.apply(raw(PD))
                    st.mark(False)
            except Exception as error:
                failures.append(error)
        workers = [threading.Thread(target=update) for _ in range(3)]
        for worker in workers:
            worker.start()
        for _ in range(100):
            values, _, _ = st.snapshot()
            values.clear()
            st.counts_copy().clear()
            st.is_refused()
        for worker in workers:
            worker.join()
        self.assertEqual(failures, [])
        self.assertEqual(st.counts_copy()["mapped"], 300)
        self.assertEqual(st.snapshot()[0]["pd.wattsInSum"], 888)

    def test_wrong_module_unknown_code_and_retained_are_ignored(self):
        st = rl.FeedState()
        # lcdShowSoc in a bmsStatus report is NOT bms_emsStatus.lcdShowSoc
        st.apply(raw({"typeCode": "bmsStatus", "params": {"lcdShowSoc": 50, "wattsInSum": 5}}))
        st.apply(raw({"moduleType": 1, "params": {"wattsInSum": 100}}))      # no typeCode
        st.apply(raw({"typeCode": "kitInfo", "params": {"watts": 1}}))
        st.apply(raw(PD), retained=True)
        self.assertEqual(st.snapshot()[0], {})
        c = st.counts_copy()
        self.assertEqual((c["unmapped"], c["retained_ignored"], c["messages"]), (3, 1, 3))

    def test_bad_values_and_payloads_never_enter_state(self):
        st = rl.FeedState()
        st.apply(raw({"typeCode": "pdStatus", "params": {
            "wattsInSum": True, "wattsOutSum": "12", "remainTime": 10 ** 7}}))
        st.apply(b'{"typeCode": "pdStatus", "params": {"wattsInSum": NaN}}')
        st.apply(raw({"typeCode": "invStatus", "params": {"inputWatts": {"v": 1}}}))
        st.apply(b"not json")
        st.apply(raw({"typeCode": "pdStatus", "params": [1]}))
        st.apply(b"x" * (rl.MAX_BYTES + 1))
        self.assertEqual(st.snapshot()[0], {})
        c = st.counts_copy()
        self.assertEqual(c["bad_values"], 5)
        self.assertEqual(c["invalid"], 3)

    def test_contract_ranges_do_not_poison_last_good_values(self):
        st = rl.FeedState()
        st.apply(raw(PD))
        st.apply(raw(EMS))
        st.apply(raw({"typeCode": "pdStatus", "params": {
            "wattsInSum": -1, "remainTime": -25}}))
        st.apply(raw({"typeCode": "emsStatus", "params": {"lcdShowSoc": 101}}))
        values = st.snapshot()[0]
        self.assertEqual(values["pd.wattsInSum"], 888)
        self.assertEqual(values["bms_emsStatus.lcdShowSoc"], 82)
        self.assertEqual(values["pd.remainTime"], -25)
        self.assertEqual(st.counts_copy()["bad_values"], 2)

    def test_later_report_updates_only_its_own_keys(self):
        st = rl.FeedState()
        st.apply(raw(PD))
        st.apply(raw(INV))
        st.apply(raw({"typeCode": "pdStatus", "params": {"wattsInSum": 0}}))
        values = st.snapshot()[0]
        self.assertEqual(values["pd.wattsInSum"], 0)
        self.assertEqual(values["inv.inputWatts"], 880)   # untouched by the pd report
        self.assertEqual(values["pd.remainTime"], 25)

    def test_link_tracking(self):
        fc = FakeClock()
        st = rl.FeedState(clock=fc.clock)
        st.mark(True)
        fc.sleep(5)
        st.mark(False)
        fc.sleep(7)
        _, up, down = st.snapshot()
        self.assertFalse(up)
        self.assertAlmostEqual(down, 7)
        c = st.counts_copy()
        self.assertEqual((c["connects"], c["disconnects"]), (1, 1))


class HttpSeedTests(unittest.TestCase):
    def setUp(self):
        from ecoflow_ref.tests.test_first_contact import FirstContactTests, SERIAL, ACCESS, SECRET
        self.http = FirstContactTests(methodName="runTest")
        self.http.setUp()
        self.addCleanup(self.http.doCleanups)
        self.credentials = (ACCESS, SECRET, SERIAL)
        self.cfg = rl.Config(ACCESS, SECRET, SERIAL, "127.0.0.1:1")

    def start_http(self):
        self.server = self.http.server()
        self.cfg = rl.Config(*self.credentials, f"127.0.0.1:{self.server.server_port}")

    def test_http_snapshot_filters_and_mqtt_always_wins(self):
        self.start_http()
        from ecoflow_ref import first_contact as fc
        data = {"pd.wattsInSum": 900, "pd.wattsOutSum": True,
                "inv.inputWatts": -1, "inv.outputWatts": float("inf"),
                "pd.remainTime": -5939, "bms_emsStatus.lcdShowSoc": 101,
                "private-extra": "NEVER-LOG"}
        self.http.replies[fc.QUOTA_PATH] = (200, json.dumps({"code": "0", "data": data}).encode())
        state = rl.FeedState()
        # MQTT arrives while the HTTP response is being read.
        def reply(handler):
            state.apply(raw({"typeCode": "pdStatus", "params": {"wattsInSum": 0}}))
            return 200, json.dumps({"code": "0", "data": data}).encode()
        self.http.replies[fc.QUOTA_PATH] = reply
        with self.assertLogs(rl.log, level="INFO") as logs:
            rl.seed_from_cloud(self.cfg, state, simulated=True)
        self.assertEqual(state.snapshot()[0], {"pd.wattsInSum": 0, "pd.remainTime": -5939})
        self.assertEqual([r.getMessage() for r in logs.records],
                         ["seeded 1 keys from cloud snapshot (age unknown)"])
        self.assertEqual(len(self.http.requests), 2)
        self.assertEqual(sum(fc.QUOTA_PATH in path for path, _ in self.http.requests), 1)
        self.assertFalse(state.snapshot()[1])  # seed never claims the feed is connected
        state.apply(raw({"typeCode": "pdStatus", "params": {"remainTime": 7}}))
        self.assertEqual(state.snapshot()[0]["pd.remainTime"], 7)

    def test_same_filter_as_mqtt_for_every_key(self):
        for value in (True, None, "1", {}, float("nan"), float("inf"), 10**7, -1, 0, 50, 101):
            for code, fields in rl.WANTED.items():
                mqtt_state, seeded = rl.FeedState(), rl.FeedState()
                mqtt_state.apply(raw({"typeCode": code, "params": dict.fromkeys(fields, value)}))
                seeded.seed(dict.fromkeys(fields.values(), value))
                self.assertEqual(seeded.snapshot()[0], mqtt_state.snapshot()[0])

    def invoke(self, *, enabled=True, live=False, fail=False):
        if enabled:
            self.start_http()
        from ecoflow_ref import first_contact as fc
        if fail:
            self.http.replies[fc.QUOTA_PATH] = (500, b"NEVER-LOG")
        feed = MockObject()
        seen = []
        def slots(producer, *args):
            seen.append(producer.state.snapshot()[0])
            return 0 if seen[-1] else 5
        args = ["--client-id", "test", "--run", "seed-test", "--count", "1",
                "--run-dir", str(self.http.home / "run")]
        args += ["--owner-go"] if live else ["--mock-port", str(self.server.server_port if enabled else 1)]
        if enabled:
            args.append("--http-seed")
        output = io.StringIO()
        # load_config is patched even in synthetic mode: no real config is read.
        with patch.dict(os.environ, {"STATION_ID": "lab-delta2-01"}), \
                patch.object(rl, "load_config", return_value=self.cfg), \
                patch.object(rl, "LiveFeed", return_value=feed), \
                patch.object(rl.LiveProducer, "run_slots", slots), \
                patch.object(rl, "CloudReads", wraps=rl.CloudReads) as reads, \
                contextlib.redirect_stdout(output), contextlib.redirect_stderr(output):
            # Synthetic main uses its fixed mock serial; use the helper's response serial.
            with patch.object(rl, "Config", return_value=self.cfg):
                rc = rl.main(args, publisher_factory=FakePublisher)
        return rc, seen, reads, output.getvalue()

    def test_cli_opt_in_seeds_before_wait_without_owner_go_in_mock(self):
        rc, seen, reads, output = self.invoke()
        self.assertEqual(rc, 0, output)
        self.assertEqual(seen[0]["pd.wattsOutSum"], 58)
        self.assertEqual(reads.call_args.kwargs, {"owner_go": False})
        self.assertNotIn("extra", seen[0])

    def test_live_seed_uses_fresh_owner_go_with_loopback_transport(self):
        rc, _, reads, output = self.invoke(live=True)
        self.assertEqual(rc, 0, output)
        self.assertEqual(reads.call_args.kwargs, {"owner_go": True})

    def test_cli_default_never_reads_http(self):
        rc, seen, reads, _ = self.invoke(enabled=False)
        self.assertEqual((rc, seen), (5, [{}]))
        reads.assert_not_called()
        self.assertEqual(self.http.requests, [])

    def test_failed_http_seed_continues_wait_no_retry_or_payload_log(self):
        rc, seen, _, output = self.invoke(fail=True)
        self.assertEqual((rc, seen), (5, [{}]))
        self.assertEqual(len(self.http.requests), 2)
        self.assertIn("http_seed_failed", output)
        self.assertNotIn("NEVER-LOG", output)
        self.assertNotIn("HTTP 500", output)

    def test_main_seed_success_without_sockets(self):
        acquire = MockObject(return_value=rl.Snapshot({"pd.wattsOutSum": 58, "extra": 7}))
        def fake_http():
            self.server = MockObject(server_port=1)
        with patch.object(self, "start_http", side_effect=fake_http), \
                patch.object(rl, "CloudReads", return_value=acquire):
            rc, seen, reads, output = self.invoke()
        self.assertEqual(rc, 0, output)
        self.assertEqual(seen, [{"pd.wattsOutSum": 58}])
        self.assertEqual(reads.call_args.kwargs, {"owner_go": False})
        acquire.assert_called_once_with(0)

    def test_main_failed_seed_still_waits_without_sockets(self):
        acquire = MockObject(side_effect=RuntimeError("NEVER-LOG"))
        def fake_http():
            self.server = MockObject(server_port=1)
        with patch.object(self, "start_http", side_effect=fake_http), \
                patch.object(rl, "CloudReads", return_value=acquire):
            rc, seen, _, output = self.invoke()
        self.assertEqual((rc, seen), (5, [{}]))
        self.assertIn("http_seed_failed", output)
        self.assertNotIn("NEVER-LOG", output)
        acquire.assert_called_once_with(0)

    def test_seed_exception_logs_only_fixed_code(self):
        with patch.object(rl, "CloudReads", side_effect=RuntimeError("NEVER-LOG")), \
                self.assertLogs(rl.log, level="WARNING") as logs:
            rl.seed_from_cloud(self.cfg, rl.FeedState(), simulated=True)
        self.assertEqual([r.getMessage() for r in logs.records], ["http_seed_failed"])


class ProducerTests(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.outbox = Outbox(os.path.join(self.tmp.name, "o.sqlite"))
        self.fc = FakeClock()
        self.state = rl.FeedState(clock=self.fc.clock)
        self.pub = FakePublisher()

    def tearDown(self):
        self.outbox.close()
        self.tmp.cleanup()

    def producer(self, count=3, interval=10, **kw):
        return rl.LiveProducer(self.state, self.outbox, self.pub, "t", station_id="lab-delta2-01",
                               count=count, interval_s=interval, simulated=False,
                               clock=self.fc.clock, wall=self.fc.wall, sleep=self.fc.sleep, **kw)

    def records(self):
        return [json.loads(c[1]) for c in self.pub.calls]

    def test_no_data_times_out(self):
        self.assertEqual(self.producer().run_slots(first_data_timeout_s=3), 5)
        self.assertEqual(self.pub.calls, [])

    def test_initial_link_down_obeys_outage_cap(self):
        self.assertEqual(self.producer(max_outage_s=2).run_slots(first_data_timeout_s=60), 6)
        self.assertLess(self.fc.t, 1003)

    def test_slots_are_real_labelled_unknown_age_and_drained(self):
        self.state.mark(True)
        self.state.apply(raw(PD))
        self.state.apply(raw(INV))
        p = self.producer(count=3)
        self.assertEqual(p.run_slots(), 0)
        recs = self.records()
        self.assertEqual(len(recs), 3)
        self.assertEqual(p.reasons, {"ok": 3, "feed_down": 0, "unchanged": 0})
        for r in recs:
            self.assertEqual((r["source"], r["simulated"]), ("real", False))
            self.assertTrue(r["sample_id"].startswith("real:"))
            self.assertEqual(r["station_id"], "lab-delta2-01")
        times = [r["received_at"] for r in recs]
        self.assertEqual(times, sorted(set(times)))         # one distinct second per sample
        self.assertEqual(self.outbox.counts("t")["pending"], 0)

    def test_link_down_slot_is_a_stale_gap_record(self):
        self.state.mark(True)
        self.state.apply(raw(PD))
        self.state.mark(False)
        p = self.producer(count=2, interval=10, max_outage_s=60)
        self.assertEqual(p.run_slots(), 0)
        self.assertEqual(p.reasons["feed_down"], 2)
        self.assertEqual(len(self.records()), 2)

    def test_outage_longer_than_limit_stops_run(self):
        self.state.mark(True)
        self.state.apply(raw(PD))
        self.state.mark(False)
        p = self.producer(count=10, interval=10, max_outage_s=15)
        self.assertEqual(p.run_slots(), 6)
        self.assertEqual(p.emitted, 2)                       # t=0 and t=10; t=20 exceeds 15 s

    def test_outage_limit_checked_between_widely_spaced_slots(self):
        self.state.mark(True)
        self.state.apply(raw(PD))
        self.state.mark(False)
        p = self.producer(count=2, interval=300, max_outage_s=3)
        self.assertEqual(p.run_slots(), 6)
        self.assertLess(self.fc.t, 1004)
        self.assertEqual(p.emitted, 1)

    def test_refusal_after_first_data_stops_immediately(self):
        self.state.apply(raw(PD))
        self.state.mark(False, refused=True)
        self.assertEqual(self.producer().run_slots(), 7)
        self.assertEqual(self.pub.calls, [])

    def test_late_slots_are_emitted_with_distinct_seconds(self):
        self.state.mark(True)
        self.state.apply(raw(PD))
        p = self.producer(count=4, interval=1)
        drain = self.outbox.drain
        def slow_drain(*args, **kwargs):
            self.fc.sleep(5)
            return drain(*args, **kwargs)
        with patch.object(self.outbox, "drain", side_effect=slow_drain):
            self.assertEqual(p.run_slots(), 0)
        self.assertEqual(p.emitted, 4)
        stamps = [r["received_at"] for r in self.records()]
        self.assertEqual(len(set(stamps)), 4)

    def test_timestamp_wait_takes_new_snapshot(self):
        self.state.mark(True)
        self.state.apply(raw(PD))
        p = self.producer()
        first, _ = p.envelope()
        def disconnect_during_sleep(seconds):
            self.state.mark(False)
            self.state.apply(raw({"typeCode": "pdStatus", "params": {"wattsInSum": 0}}))
            self.fc.sleep(seconds)
        p.sleep = disconnect_during_sleep
        second, reason = p.envelope()
        self.assertGreater(second["received_at"], first["received_at"])
        self.assertEqual(second["data"]["pd.wattsInSum"], 0)
        self.assertTrue(second["snapshot_stale"])
        self.assertEqual(reason, "feed_down")

    def test_normalize_rejection_prevents_enqueue(self):
        self.state.mark(True)
        self.state.apply(raw(PD))
        with patch.object(rl, "normalize", side_effect=ValueError("refused")), \
                patch.object(self.outbox, "enqueue") as enqueue:
            with self.assertRaises(ValueError):
                self.producer().run_slots()
            enqueue.assert_not_called()

    def test_signal_and_drain_timeout_codes(self):
        from ecoflow_ref.outbox import Outcome
        p = self.producer()
        p.request_stop()
        self.assertEqual(p.run_slots(), 4)
        self.state.mark(True)
        self.state.apply(raw(PD))
        self.pub = FakePublisher([Outcome.NOT_CONNECTED] * 100)
        self.assertEqual(self.producer(count=1).run_slots(drain_timeout_s=2), 3)
        self.assertEqual(self.outbox.counts("t")["pending"], 1)

    def test_identical_powered_data_turns_stale_after_threshold(self):
        self.state.mark(True)
        self.state.apply(raw(PD))                            # 888 W in, never changes
        p = self.producer(count=5, interval=10, stale_after_s=25)
        self.assertEqual(p.run_slots(), 0)
        self.assertEqual(p.reasons, {"ok": 3, "feed_down": 0, "unchanged": 2})

    def test_failed_publish_backs_off_and_keeps_rows(self):
        from ecoflow_ref.outbox import Outcome
        self.pub = FakePublisher([Outcome.NOT_CONNECTED] * 2)
        self.state.mark(True)
        self.state.apply(raw(PD))
        p = self.producer(count=2, interval=10)
        self.assertEqual(p.run_slots(drain_timeout_s=60), 0)
        self.assertEqual(self.outbox.counts("t")["acked"], 2)

    def test_refused_subscription_is_reported(self):
        self.state.mark(False, refused=True)
        self.assertEqual(self.producer().run_slots(), 7)


class CliTests(unittest.TestCase):
    def call(self, args, env=None):
        out, err = io.StringIO(), io.StringIO()
        with patch.dict(os.environ, env or {"STATION_ID": "lab-delta2-01"}, clear=False), \
                patch.object(rl, "load_config", side_effect=AssertionError("private config forbidden")), \
                patch.object(socket.socket, "connect", side_effect=AssertionError("no network")), \
                contextlib.redirect_stdout(out), contextlib.redirect_stderr(err):
            code = rl.main(args)
        return code, out.getvalue(), err.getvalue()

    def test_dry_run_and_missing_owner_go_print_plan_only(self):
        for args in (["--dry-run", "--owner-go", "--http-seed"], ["--run", "x", "--count", "3"]):
            code, out, _ = self.call(args)
            self.assertEqual(code, 0)
            self.assertIn("Dry run", out)
            self.assertIn('"publish": null', out)

    def test_refusals(self):
        base = ["--owner-go", "--client-id", "vpp-delta2-lab-01", "--run", "r", "--count", "3"]
        self.assertEqual(self.call(base[:3] + ["--count", "3"])[0], 2)              # no --run
        self.assertEqual(self.call(base[:1] + base[3:])[0], 2)                      # no client id
        self.assertEqual(self.call(base[:-1] + ["2000"])[0], 2)                     # > 4 h at 10 s
        self.assertEqual(self.call(base, env={"STATION_ID": "sim-delta2-01"})[0], 2)
        self.assertEqual(self.call(base, env={"STATION_ID": "bad id!"})[0], 2)
        self.assertEqual(self.call(base[:4] + ["bad\nname"] + base[5:])[0], 2)


class FailureTests(unittest.TestCase):
    def test_setup_and_cleanup_errors_are_safe_and_all_resources_close(self):
        secret = "DO-NOT-PRINT-remote-identifier"
        with tempfile.TemporaryDirectory() as temp:
            feed = MockObject()
            feed.stop.side_effect = RuntimeError(secret)
            pub = MockObject()
            pub.close.side_effect = RuntimeError(secret)
            box = MockObject()
            err = io.StringIO()
            with patch.dict(os.environ, {"STATION_ID": "lab-delta2-01"}), \
                    patch.object(rl, "load_config", return_value=object()), \
                    patch.object(rl, "LiveFeed", return_value=feed), \
                    patch("ecoflow_ref.outbox.Outbox", return_value=box), \
                    patch.object(rl.LiveProducer, "run_slots", side_effect=RuntimeError(secret)), \
                    contextlib.redirect_stderr(err):
                code = rl.main(["--owner-go", "--client-id", "test", "--run", "safe",
                                "--count", "1", "--run-dir", temp], publisher_factory=lambda: pub)
            self.assertEqual(code, 7)
            feed.stop.assert_called_once()
            pub.close.assert_called_once()
            box.close.assert_called_once()
            self.assertNotIn(secret, err.getvalue())
            self.assertNotIn("Traceback", err.getvalue())

    def test_config_errors_are_safe(self):
        err = io.StringIO()
        with patch.dict(os.environ, {"STATION_ID": "lab-delta2-01"}), \
                patch.object(rl, "load_config", side_effect=RuntimeError("SECRET")), \
                contextlib.redirect_stderr(err):
            self.assertEqual(rl.main(["--owner-go", "--client-id", "test", "--run", "safe",
                                      "--count", "1"]), 7)
        self.assertNotIn("SECRET", err.getvalue())

    @unittest.skipUnless(mqtt is not None, "paho-mqtt not installed")
    def test_passive_client_setup_and_resubscribe(self):
        cfg = rl.Config("synthetic-access", "synthetic-secret", "synthetic-serial", "unused")
        client = MockObject()
        client.subscribe.return_value = (mqtt.MQTT_ERR_SUCCESS, 8)
        state = rl.FeedState()
        with patch("ecoflow_ref.mqtt_experiment.certification",
                   return_value=("synthetic-account", "synthetic-password", "unused.ecoflow.com", 8883)) as cert, \
                patch.object(mqtt, "Client", return_value=client) as factory:
            feed = rl.LiveFeed(cfg, state, client_id="synthetic-client")
            cert.assert_called_once_with(cfg, False)
            client.reconnect_delay_set.assert_called_once_with(min_delay=2, max_delay=30)
            client.tls_set.assert_called_once_with()
            self.assertNotIn("reconnect_on_failure", factory.call_args.kwargs)  # paho default True
            feed._connected(client, None, None, MockObject(is_failure=False), None)
            client.subscribe.assert_called_once_with("/open/synthetic-account/synthetic-serial/quota", 0)
            feed._subscribed(client, None, 8, [MockObject(is_failure=False)], None)
            self.assertTrue(state.snapshot()[1])
            feed._disconnected(client, None, None, MockObject(value=1), None)
            feed._connected(client, None, None, MockObject(is_failure=False), None)
            self.assertEqual(client.subscribe.call_count, 2)  # one quota subscription per connection
            client.publish.assert_not_called()
            client.loop_stop.side_effect = RuntimeError("synthetic failure")
            with self.assertRaises(RuntimeError):
                feed.stop()
            client.disconnect.assert_called_once()

    def test_callback_failures_are_terminal_and_do_not_escape(self):
        feed = object.__new__(rl.LiveFeed)
        feed.state = rl.FeedState()
        feed._topic = "/synthetic/quota"
        feed._sub_mid = 1
        feed.mqtt = MockObject(MQTT_ERR_SUCCESS=0)
        client = MockObject()
        reason = MockObject(is_failure=True, value=5)
        feed._connected(client, None, None, reason, None)
        self.assertTrue(feed.state.is_refused())
        client.subscribe.assert_not_called()
        feed.state = rl.FeedState()
        client.subscribe.return_value = (1, 2)
        feed._connected(client, None, None, MockObject(is_failure=False), None)
        self.assertTrue(feed.state.is_refused())
        feed.state = rl.FeedState()
        feed._subscribed(client, None, 1, None, None)
        self.assertTrue(feed.state.is_refused())
        feed._message(client, None, object())
        feed._disconnected(client, None, None, object(), None)



@unittest.skipUnless(mqtt is not None, "paho-mqtt not installed")
class WireTests(unittest.TestCase):
    def test_loopback_feed_to_outbox(self):
        from ecoflow_ref.tests.test_mqtt_experiment import Mock
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        pub = FakePublisher()
        real_connect = socket.socket.connect

        def loopback_only(sock, address):
            self.assertEqual(address[0], "127.0.0.1")
            return real_connect(sock, address)

        err = io.StringIO()
        with Mock(reports=(PD, INV, EMS)) as mock, \
                patch.object(socket.socket, "connect", loopback_only), \
                patch.object(rl, "load_config", side_effect=AssertionError("private config forbidden")), \
                patch.dict(os.environ, {"STATION_ID": "lab-delta2-01"}), \
                contextlib.redirect_stderr(err):
            started = time.monotonic()
            code = rl.main(["--mock-port", str(mock.http.server_port), "--client-id", "stable-local-test",
                            "--run", "wire", "--count", "2", "--interval-s", "1",
                            "--run-dir", tmp.name, "--first-data-timeout-s", "5"],
                           publisher_factory=lambda: pub)
            self.assertFalse(mock.errors)
            self.assertEqual(mock.publishes, [])                   # never publishes to EcoFlow
            self.assertEqual(mock.subscriptions, ["/open/mock-account/mock-serial/quota"])
        self.assertEqual(code, 0, err.getvalue())
        self.assertLess(time.monotonic() - started, 8)
        recs = [json.loads(c[1]) for c in pub.calls]
        self.assertEqual(len(recs), 2)
        for r in recs:
            self.assertEqual((r["source"], r["simulated"]), ("simulated", True))   # mock data
        saved = json.loads(open(os.path.join(tmp.name, "runs", "wire.json")).read())
        self.assertEqual(saved["label"], "SIMULATED")
        for secret in ("mock-access", "mock-secret", "mock-serial", "mock-account", "mock-password",
                       "stable-local-test"):
            self.assertNotIn(secret, err.getvalue())
            self.assertNotIn(secret, json.dumps(recs))


if __name__ == "__main__":
    unittest.main()
