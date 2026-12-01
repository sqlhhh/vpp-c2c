"""SIMULATED - offline reference build, not a real device run.

Bounded waits and cleanup, using real paho only against IPv4 loopback.
Socket permission failures deliberately fail rather than skip these checks.
"""

import json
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

from ecoflow_ref.common import Outcome
from ecoflow_ref.normalizer import normalize
from ecoflow_ref.publisher import ConfigError, Publisher, PublisherConfig, status_topic
from ecoflow_ref.simulator import simulate

try:
    import paho.mqtt.client as mqtt
except ImportError:
    mqtt = None

TIMEOUT = 0.25


def record():
    return normalize(next(iter(simulate('charge', 'step8-bounds', seed=8, count=1))))


class Info:
    def __init__(self, mid):
        self.mid, self.rc = mid, 0
        self.done = threading.Event()

    def wait_for_publish(self, timeout=None):
        self.done.wait(timeout)

    def is_published(self):
        return self.done.is_set()


class Client:
    """Fake PUBACK source with an actual stoppable worker, no network sockets."""
    def __init__(self, ack_delay=None, reason=0, synchronous=False):
        self.ack_delay, self.reason, self.synchronous = ack_delay, reason, synchronous
        self.calls, self.mid = [], 0
        self.stop = threading.Event()
        self.ready = threading.Event()
        self.jobs = []
        self.socket_open = False
        self.thread = None
        self.error = None
        self.on_publish = None

    def will_set(self, *args, **kwargs):
        pass

    def reconnect_delay_set(self, **kwargs):
        pass

    def connect_async(self, host, port, **kwargs):
        assert host == '127.0.0.1'
        self.socket_open = True

    def loop_start(self):
        self.thread = threading.Thread(target=self._loop, name='step8-fake-loop')
        self.thread.start()
        self.on_connect(self, None, {}, 0, None)

    def _loop(self):
        while not self.stop.is_set():
            self.ready.wait(0.01)
            self.ready.clear()
            while self.jobs:
                info = self.jobs.pop(0)
                if not self.stop.wait(self.ack_delay):
                    self._ack(info)

    def _ack(self, info):
        if self.on_publish:
            self.on_publish(self, None, info.mid, self.reason, None)
        # paho marks info complete even for a failed MQTT 5 PUBACK.
        info.done.set()

    def publish(self, topic, payload, qos, retain):
        self.calls.append(('publish', topic, payload, qos, retain))
        if self.error == 'publish':
            raise RuntimeError('publish failed')
        self.mid += 1
        info = Info(self.mid)
        if topic.endswith('/status'):
            info.done.set()
        elif self.synchronous:
            self._ack(info)
        elif self.ack_delay is not None:
            self.jobs.append(info)
            self.ready.set()
        if self.error in ('wait_for_publish', 'is_published'):
            setattr(info, self.error, mock.Mock(side_effect=RuntimeError(self.error)))
        return info

    def disconnect(self):
        self.calls.append(('disconnect',))
        self.socket_open = False

    def loop_stop(self):
        self.calls.append(('loop_stop',))
        self.stop.set()
        self.ready.set()
        self.thread.join(0.5)


class BoundsTests(unittest.TestCase):
    def setUp(self):
        self.before = threading.active_count()
        self.publishers = []
        self.clients = []
        self.addCleanup(self.cleanup)

    def cleanup(self):
        for publisher in self.publishers:
            publisher.close(TIMEOUT)
            client = publisher._client
            calls = list(client.calls) if isinstance(client, Client) else None
            publisher.close(TIMEOUT)
            if calls is not None:
                self.assertEqual(client.calls, calls, 'second close must do nothing')
        deadline = time.monotonic() + 1
        while threading.active_count() != self.before and time.monotonic() < deadline:
            time.sleep(0.01)
        self.assertEqual(threading.active_count(), self.before)
        for client in self.clients:
            self.assertFalse(client.socket_open)
            self.assertFalse(client.thread.is_alive())
            self.assertEqual(client.calls.count(('disconnect',)), 1)
            self.assertEqual(client.calls.count(('loop_stop',)), 1)

    def bounded(self, function, *args, **kwargs):
        start = time.monotonic()
        result = function(*args, **kwargs)
        self.assertLess(time.monotonic() - start, TIMEOUT + 0.5)
        return result

    def fake(self, **kwargs):
        client = Client(**kwargs)
        publisher = Publisher(PublisherConfig.from_env({'MQTT_HOST': '127.0.0.1'}), lambda cfg: client)
        self.publishers.append(publisher)
        self.clients.append(client)
        self.assertTrue(publisher.connect(TIMEOUT))
        return publisher, client

    def test_puback_never_arrives_times_out(self):
        publisher, _ = self.fake()
        start = time.monotonic()
        result = self.bounded(publisher.publish, record(), TIMEOUT)
        self.assertEqual(result.outcome, Outcome.TIMEOUT)
        self.assertGreaterEqual(time.monotonic() - start, TIMEOUT * 0.9)

    def test_puback_before_deadline_is_acked(self):
        publisher, client = self.fake(ack_delay=0.04)
        result = self.bounded(publisher.publish, record(), TIMEOUT)
        self.assertEqual(result.outcome, Outcome.ACKED)
        self.assertEqual(result.mid, client.mid)

    def test_failed_puback_is_error(self):
        publisher, _ = self.fake(ack_delay=0.04, reason=128)
        self.assertEqual(self.bounded(publisher.publish, record(), TIMEOUT).outcome, Outcome.ERROR)

    def test_failed_puback_before_publish_returns_is_error(self):
        publisher, _ = self.fake(reason=128, synchronous=True)
        self.assertEqual(self.bounded(publisher.publish, record(), TIMEOUT).outcome, Outcome.ERROR)

    @unittest.skipUnless(mqtt is not None, 'paho-mqtt is not installed (gate G1)')
    def test_paho_failure_reason_object_is_error(self):
        from paho.mqtt.reasoncodes import ReasonCode
        from paho.mqtt.packettypes import PacketTypes
        reason = ReasonCode(PacketTypes.PUBACK, 'Not authorized')
        publisher, _ = self.fake(ack_delay=0.04, reason=reason)
        self.assertEqual(self.bounded(publisher.publish, record(), TIMEOUT).outcome, Outcome.ERROR)

    def test_clean_close_publishes_offline_and_is_idempotent(self):
        publisher, client = self.fake(ack_delay=0.04)
        self.bounded(publisher.close, TIMEOUT)
        messages = [call for call in client.calls if call[0] == 'publish']
        self.assertEqual(messages[-1][1], status_topic('solar/', 'sim-delta2-01'))
        self.assertEqual(json.loads(messages[-1][2]), {'online': False})
        self.assertEqual(messages[-1][3:], (1, True))

    def test_client_method_exceptions_do_not_escape_publish(self):
        for method in ('publish', 'wait_for_publish', 'is_published'):
            with self.subTest(method=method):
                publisher, client = self.fake(synchronous=True)
                client.error = method
                self.assertEqual(self.bounded(publisher.publish, record(), TIMEOUT).outcome, Outcome.ERROR)
                publisher.close(TIMEOUT)

    def test_invalid_timeouts_raise_value_error(self):
        publisher, _ = self.fake()
        for value in (0, -0.25, None, float('inf'), float('nan')):
            with self.subTest(value=value), self.assertRaises(ValueError):
                publisher.publish(record(), value)

    def test_aws_without_allow_flag_creates_no_client(self):
        factory = mock.Mock()
        with self.assertRaises(ConfigError):
            Publisher(PublisherConfig.from_env({'MQTT_MODE': 'aws'}), factory).connect(TIMEOUT)
        factory.assert_not_called()

    def test_non_loopback_local_config_is_refused_before_client(self):
        factory = mock.Mock()
        with self.assertRaises(ConfigError):
            Publisher(PublisherConfig.from_env({'MQTT_HOST': 'broker.invalid'}), factory).connect(TIMEOUT)
        factory.assert_not_called()


@unittest.skipUnless(mqtt is not None, 'paho-mqtt is not installed (gate G1)')
class RealPahoBoundsTests(unittest.TestCase):
    def check_port(self, port, accepted=None):
        before = threading.active_count()
        publisher = Publisher(PublisherConfig.from_env({'MQTT_HOST': '127.0.0.1', 'MQTT_PORT': str(port)}))
        try:
            for call, expected in ((lambda: publisher.connect(TIMEOUT), False),
                                   (lambda: publisher.publish(record(), TIMEOUT).outcome, Outcome.NOT_CONNECTED)):
                start = time.monotonic()
                self.assertEqual(call(), expected)
                self.assertLess(time.monotonic() - start, TIMEOUT + 0.5)
            if accepted:
                self.assertTrue(accepted.wait(TIMEOUT), 'silent server must accept the connection')
        finally:
            client = publisher._client
            network_socket = client.socket()
            with mock.patch.object(client, 'disconnect', wraps=client.disconnect) as disconnect, \
                    mock.patch.object(client, 'loop_stop', wraps=client.loop_stop) as loop_stop:
                publisher.close(TIMEOUT)
                publisher.close(TIMEOUT)
                self.assertEqual(disconnect.call_count, 1)
                self.assertEqual(loop_stop.call_count, 1)
            deadline = time.monotonic() + 1
            while threading.active_count() != before and time.monotonic() < deadline:
                time.sleep(0.01)
            self.assertEqual(threading.active_count(), before)
            self.assertIsNone(client.socket())
            if network_socket is not None:
                self.assertEqual(network_socket.fileno(), -1)
            self.assertIsNone(client._thread)

    def test_real_paho_closed_port_bounds_and_cleanup(self):
        # Reserving a non-listening port avoids another process claiming it.
        with socket.socket() as reserved:
            reserved.bind(('127.0.0.1', 0))
            self.check_port(reserved.getsockname()[1])
        self.assertEqual(reserved.fileno(), -1)

    def test_real_paho_silent_tcp_bounds_and_cleanup(self):
        before = threading.active_count()
        stop, accepted = threading.Event(), threading.Event()
        connections = []
        with socket.socket() as listener:
            listener.bind(('127.0.0.1', 0))
            listener.listen(1)
            listener.settimeout(0.2)

            def silent_server():
                while not stop.is_set():
                    try:
                        connection, _ = listener.accept()
                    except socket.timeout:
                        continue
                    connections.append(connection)
                    with connection:
                        accepted.set()
                        while not stop.wait(0.2):
                            pass
                    return

            thread = threading.Thread(target=silent_server, name='step8-silent-server')
            thread.start()
            try:
                self.check_port(listener.getsockname()[1], accepted)
            finally:
                stop.set()
                thread.join(1)
        self.assertFalse(thread.is_alive())
        self.assertEqual(threading.active_count(), before)
        self.assertEqual(listener.fileno(), -1)
        self.assertTrue(connections)
        self.assertTrue(all(connection.fileno() == -1 for connection in connections))


if __name__ == '__main__':
    unittest.main()
