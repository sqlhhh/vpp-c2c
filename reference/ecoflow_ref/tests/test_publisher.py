"""Publisher tests (step 7). A fake client records every call; two checks use the real installed paho.

All inputs here are SIMULATED synthetic test data. Nothing connects anywhere except a closed port on 127.0.0.1.
Run from the work dir:
    .venv/bin/python -m unittest discover -s reference/ecoflow_ref/tests
"""

import importlib.util
import math
import socket
import sys
import threading
import time
import unittest
from pathlib import Path
from unittest import mock

_PACKAGE_PARENT = str(Path(__file__).resolve().parents[2])  # .../vpp-c2c
if _PACKAGE_PARENT not in sys.path:
    sys.path.insert(0, _PACKAGE_PARENT)

from ecoflow_ref import publisher as pub  # noqa: E402
from ecoflow_ref.common import Outcome, canonical_json  # noqa: E402
from ecoflow_ref.normalizer import normalize  # noqa: E402
from ecoflow_ref.publisher import ConfigError, Publisher, PublisherConfig  # noqa: E402
from ecoflow_ref.simulator import simulate  # noqa: E402

HAVE_PAHO = importlib.util.find_spec("paho") is not None
ENV_EXAMPLE = Path(_PACKAGE_PARENT).parent / ".env.example"
AWS_ENV = {"MQTT_MODE": "aws", "ECOFLOW_REF_ALLOW_AWS": "1", "AWS_IOT_ENDPOINT": "fake-endpoint.invalid",
           "AWS_ROOT_CA": "/fake/root-ca.pem", "AWS_CERT": "/fake/device.crt", "AWS_PRIVATE_KEY": "/fake/device.private"}


def records(count=3):
    return [normalize(env) for env in simulate("charge", "step7-publisher", seed=7, count=count)]


class FakeInfo:
    def __init__(self, mid, rc=0, published=True, wait_error=None):
        self.mid, self.rc, self.published, self.wait_error, self.waited = mid, rc, published, wait_error, None

    def wait_for_publish(self, timeout=None):
        self.waited = timeout
        if self.wait_error:
            raise self.wait_error

    def is_published(self):
        return self.published


class FakeClient:
    def __init__(self, connack=True):
        self.calls, self.infos, self.connack, self.mid = [], [], connack, 0
        self.publish_error = None
        self.info_kw = {}
        self.on_connect = self.on_disconnect = None

    def names(self):
        return [c[0] for c in self.calls]

    def will_set(self, topic, payload=None, qos=0, retain=False):
        self.calls.append(("will_set", topic, payload, qos, retain))

    def reconnect_delay_set(self, min_delay=1, max_delay=120):
        self.calls.append(("reconnect_delay_set", min_delay, max_delay))

    def tls_set(self, ca_certs=None, certfile=None, keyfile=None):
        self.calls.append(("tls_set", ca_certs, certfile, keyfile))

    def connect_async(self, host, port, keepalive=60):
        self.calls.append(("connect_async", host, port))

    def loop_start(self):
        self.calls.append(("loop_start",))
        if self.connack:
            self.on_connect(self, None, {}, 0, None)

    def publish(self, topic, payload=None, qos=0, retain=False):
        self.calls.append(("publish", topic, payload, qos, retain))
        if self.publish_error:
            raise self.publish_error
        self.mid += 1
        self.infos.append(FakeInfo(self.mid, **self.info_kw))
        return self.infos[-1]

    def disconnect(self):
        self.calls.append(("disconnect",))

    def loop_stop(self):
        self.calls.append(("loop_stop",))

    def telemetry(self):
        return [c for c in self.calls if c[0] == "publish" and "/telemetry/" in c[1]]


class Factory:
    def __init__(self, **kw):
        self.kw, self.clients = kw, []

    def __call__(self, config):
        self.clients.append(FakeClient(**self.kw))
        return self.clients[-1]


def connected(env=None, **kw):
    factory = Factory(**kw)
    p = Publisher(PublisherConfig.from_env(env or {}), factory)
    assert p.connect(timeout_s=1.0)
    return p, factory.clients[0], factory


class ConfigTests(unittest.TestCase):
    def test_defaults(self):
        cfg = PublisherConfig.from_env({})
        self.assertEqual((cfg.mode, cfg.host, cfg.port, cfg.topic_root, cfg.station_id, cfg.client_id),
                         ("local", "127.0.0.1", 18831, "solar/", "sim-delta2-01", "ecoflow-ref-publisher"))

    def test_names_come_from_env_example(self):
        names = {line.split("=", 1)[0].strip() for line in ENV_EXAMPLE.read_text(encoding="utf-8").splitlines()
                 if "=" in line and not line.lstrip().startswith("#")}
        for name in ("MQTT_MODE", "MQTT_TOPIC_ROOT", "MQTT_HOST", "MQTT_PORT",
                     "AWS_IOT_ENDPOINT", "AWS_ROOT_CA", "AWS_CERT", "AWS_PRIVATE_KEY"):
            self.assertIn(name, names)
        cfg = PublisherConfig.from_env({"MQTT_MODE": "local", "MQTT_HOST": "localhost", "MQTT_PORT": "18999",
                                        "MQTT_TOPIC_ROOT": "vpp/", "STATION_ID": "sim-2", "MQTT_CLIENT_ID": "c1"})
        self.assertEqual((cfg.host, cfg.port, cfg.topic_root, cfg.station_id, cfg.client_id),
                         ("localhost", 18999, "vpp/", "sim-2", "c1"))

    def test_reads_only_the_given_mapping(self):
        with mock.patch.dict("os.environ", {"MQTT_MODE": "bogus", "MQTT_PORT": "1"}):
            self.assertEqual(PublisherConfig.from_env({}).port, 18831)
            with self.assertRaises(ConfigError):
                PublisherConfig.from_env()

    def test_bad_values_raise(self):
        for env in ({"MQTT_MODE": "cloud"}, {"MQTT_TOPIC_ROOT": "solar"}, {"STATION_ID": "bad id!"},
                    {"MQTT_PORT": "abc"}, {"MQTT_PORT": "0"}, {"MQTT_PORT": "70000"}):
            with self.subTest(env=env), self.assertRaises(ConfigError):
                PublisherConfig.from_env(env)

    def test_local_mode_refuses_a_host_that_is_not_this_machine(self):
        for host in ("192.168.1.10", "broker.example.invalid", "0.0.0.0"):
            with self.subTest(host=host), self.assertRaises(ConfigError):
                PublisherConfig.from_env({"MQTT_HOST": host})
        for host in ("127.0.0.1", "::1", "localhost"):
            self.assertEqual(PublisherConfig.from_env({"MQTT_HOST": host}).host, host)

    def test_aws_mode_without_the_flag_raises_and_creates_no_client(self):
        factory = Factory()
        env = dict(AWS_ENV)
        del env["ECOFLOW_REF_ALLOW_AWS"]
        for flag in (None, "0", "true", ""):
            with self.subTest(flag=flag), self.assertRaises(ConfigError):
                Publisher(PublisherConfig.from_env(env if flag is None else dict(env, ECOFLOW_REF_ALLOW_AWS=flag)), factory)
        self.assertEqual(factory.clients, [])

    def test_aws_mode_needs_every_path(self):
        for name in ("AWS_IOT_ENDPOINT", "AWS_ROOT_CA", "AWS_CERT", "AWS_PRIVATE_KEY"):
            with self.subTest(missing=name), self.assertRaises(ConfigError):
                PublisherConfig.from_env({k: v for k, v in AWS_ENV.items() if k != name})

    def test_aws_mode_with_flag_uses_exactly_the_fake_paths_and_port_8883(self):
        p, client, _ = connected(AWS_ENV)
        self.assertIn(("tls_set", "/fake/root-ca.pem", "/fake/device.crt", "/fake/device.private"), client.calls)
        self.assertIn(("connect_async", "fake-endpoint.invalid", 8883), client.calls)
        p.close()

    def test_topics(self):
        self.assertEqual(pub.telemetry_topic("solar/", "sim-delta2-01", "simulated"),
                         "solar/site/sim-delta2-01/telemetry/ecoflow_v1/simulated")
        self.assertEqual(pub.status_topic("solar/", "sim-delta2-01"), "solar/site/sim-delta2-01/status")
        with self.assertRaises(ValueError):
            pub.telemetry_topic("solar/", "sim-delta2-01", "other")


class PublisherTests(unittest.TestCase):
    def test_setup_sets_last_will_reconnect_delay_and_no_tls_in_local_mode(self):
        p, client, _ = connected()
        self.assertIn(("will_set", "solar/site/sim-delta2-01/status", canonical_json({"online": False}), 1, True), client.calls)
        self.assertIn(("reconnect_delay_set", 1, 30), client.calls)
        self.assertNotIn("tls_set", client.names())
        self.assertIn(("connect_async", "127.0.0.1", 18831), client.calls)
        self.assertIn(("publish", "solar/site/sim-delta2-01/status", canonical_json({"online": True}), 1, True), client.calls)
        p.close()

    def test_three_publishes_use_one_client_and_the_contract_topic_payload_qos(self):
        p, client, factory = connected()
        recs = records(3)
        results = [p.publish(r) for r in recs]
        self.assertEqual(len(factory.clients), 1)
        self.assertEqual(client.names().count("connect_async"), 1)
        self.assertEqual([r.outcome for r in results], [Outcome.ACKED] * 3)
        self.assertEqual([r.sample_id for r in results], [r["sample_id"] for r in recs])
        sent = client.telemetry()
        self.assertEqual(len(sent), 3)
        for call, rec in zip(sent, recs):
            self.assertEqual(call, ("publish", "solar/site/sim-delta2-01/telemetry/ecoflow_v1/simulated",
                                    canonical_json(rec), 1, False))
        self.assertEqual([i.waited for i in client.infos[1:]], [5.0] * 3)   # every wait has a limit
        p.close()

    def test_client_exception_becomes_error_and_never_escapes(self):
        p, client, _ = connected()
        client.publish_error = RuntimeError("socket gone")
        result = p.publish(records(1)[0])
        self.assertEqual((result.outcome, result.detail), (Outcome.ERROR, "RuntimeError"))
        client.publish_error = None
        client.info_kw = {"wait_error": RuntimeError("queue full")}
        self.assertEqual(p.publish(records(1)[0]).outcome, Outcome.ERROR)
        client.info_kw = {"rc": 15}
        self.assertEqual(p.publish(records(1)[0]).outcome, Outcome.ERROR)
        bad = dict(records(1)[0], extra=float("nan"))                        # cannot be encoded: still no exception
        client.info_kw = {}
        self.assertEqual(p.publish(bad).outcome, Outcome.ERROR)
        p.close()

    def test_timeout_and_not_connected(self):
        p, client, _ = connected()
        client.info_kw = {"published": False}
        result = p.publish(records(1)[0], timeout_s=0.25)
        self.assertEqual((result.outcome, client.infos[-1].waited), (Outcome.TIMEOUT, 0.25))
        client.info_kw = {"rc": 4}
        self.assertEqual(p.publish(records(1)[0]).outcome, Outcome.NOT_CONNECTED)
        client.info_kw = {}
        client.on_disconnect(client, None, None, 0, None)                     # the broker went away
        before = len(client.telemetry())
        self.assertEqual(p.publish(records(1)[0]).outcome, Outcome.NOT_CONNECTED)
        self.assertEqual(len(client.telemetry()), before)                     # nothing was handed to the client
        p.close()

    def test_publish_before_connect_and_without_connack(self):
        factory = Factory(connack=False)
        p = Publisher(PublisherConfig.from_env({}), factory)
        self.assertEqual(p.publish(records(1)[0]).outcome, Outcome.NOT_CONNECTED)
        self.assertEqual(factory.clients, [])
        start = time.monotonic()
        self.assertFalse(p.connect(timeout_s=0.2))
        self.assertLess(time.monotonic() - start, 0.7)
        self.assertEqual(p.publish(records(1)[0]).outcome, Outcome.NOT_CONNECTED)
        p.close()

    def test_refused_records(self):
        p, client, _ = connected()
        good = records(1)[0]
        no_id = {k: v for k, v in good.items() if k != "sample_id"}
        cases = {"missing sample_id": no_id, "bad sample_id": dict(good, sample_id="not-an-id"),
                 "another station": dict(good, station_id="other-station"),
                 "label does not match source": dict(good, label="REAL"),
                 "source does not match label": dict(good, source="real"),
                 "unknown source": dict(good, source="guess"), "not a record": ["x"]}
        for name, rec in cases.items():
            with self.subTest(name):
                self.assertEqual(p.publish(rec).outcome, Outcome.REFUSED)
        self.assertIsNone(p.publish(no_id).sample_id)
        self.assertEqual(client.telemetry(), [])
        p.close()

    def test_timeout_must_be_a_finite_number_above_zero(self):
        p, _, _ = connected()
        for bad in (0, -1, math.nan, math.inf, "5", None, True):
            with self.subTest(bad=bad), self.assertRaises(ValueError):
                p.publish(records(1)[0], timeout_s=bad)
        p.close()

    def test_close_twice_is_safe_and_always_cleans_up(self):
        p, client, _ = connected()
        p.close()
        p.close()
        self.assertEqual((client.names().count("disconnect"), client.names().count("loop_stop")), (1, 1))
        offline = [c for c in client.calls if c[0] == "publish" and c[2] == canonical_json({"online": False})]
        self.assertEqual(len(offline), 1)
        self.assertEqual(p.publish(records(1)[0]).outcome, Outcome.NOT_CONNECTED)
        self.assertFalse(p.connect(timeout_s=0.1))

        p2, client2, _ = connected()                                          # an error during close still cleans up
        client2.publish_error = RuntimeError("socket gone")
        p2.close()
        self.assertEqual(client2.names()[-2:], ["disconnect", "loop_stop"])

        Publisher(PublisherConfig.from_env({}), Factory()).close()            # never connected: nothing to do

    def test_context_manager_closes(self):
        factory = Factory()
        with Publisher(PublisherConfig.from_env({}), factory) as p:
            self.assertTrue(p.connect(timeout_s=1.0))
        self.assertEqual(factory.clients[0].names()[-2:], ["disconnect", "loop_stop"])


@unittest.skipUnless(HAVE_PAHO, "paho-mqtt is not installed (gate G1)")
class RealPahoTests(unittest.TestCase):
    def test_version2_constructor_works(self):
        client = pub._paho_client(PublisherConfig.from_env({}))
        self.assertTrue(callable(client.connect_async) and callable(client.will_set))

    def test_connect_to_a_closed_local_port_fails_in_time_and_leaves_no_threads(self):
        with socket.socket() as s:                                            # a port that is closed right now
            s.bind(("127.0.0.1", 0))
            port = s.getsockname()[1]
        before = threading.active_count()
        p = Publisher(PublisherConfig.from_env({"MQTT_PORT": str(port)}))
        start = time.monotonic()
        self.assertFalse(p.connect(timeout_s=1.0))
        self.assertLess(time.monotonic() - start, 1.5)
        self.assertEqual(p.publish(records(1)[0]).outcome, Outcome.NOT_CONNECTED)
        p.close()
        self.assertEqual(threading.active_count(), before)


if __name__ == "__main__":
    unittest.main()
