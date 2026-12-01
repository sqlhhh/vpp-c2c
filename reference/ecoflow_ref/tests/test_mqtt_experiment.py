"""Actual MQTT 3.1.1 wire tests against a synthetic IPv4 loopback broker."""
import contextlib
import hashlib
import hmac
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import io
import json
import os
import signal
import socket
import tempfile
from pathlib import Path
from types import SimpleNamespace
import struct
import threading
import time
import unittest
from unittest.mock import patch
from ecoflow_ref import mqtt_experiment as exp

try:
    import paho.mqtt.client as mqtt
except ImportError:
    mqtt = None


def packet(kind, body):
    n, size = len(body), bytearray()
    while True:
        digit, n = n % 128, n // 128
        size.append(digit | (128 if n else 0))
        if not n:
            return bytes([kind]) + size + body


def string(value):
    raw = value.encode()
    return struct.pack('!H', len(raw)) + raw


def exact(conn, size):
    result = b''
    while len(result) < size:
        data = conn.recv(size - len(result))
        if not data:
            raise EOFError()
        result += data
    return result


def read_packet(conn):
    kind, size, factor = exact(conn, 1)[0], 0, 1
    for _ in range(4):
        digit = exact(conn, 1)[0]
        size += (digit & 127) * factor
        if not digit & 128:
            return kind, exact(conn, size)
        factor *= 128
    raise ValueError()


class Mock:
    def __init__(self, mode='normal', reports=()):
        self.reports = reports
        self.mode = mode
        self.requests, self.publishes, self.subscriptions, self.errors = [], [], [], []
        self.sock = socket.socket()
        self.sock.bind(('127.0.0.1', 0))
        self.sock.listen()
        self.sock.settimeout(1)
        self.connection = None
        owner = self
        class Handler(BaseHTTPRequestHandler):
            def do_GET(self):
                owner.requests.append((self.path, dict(self.headers)))
                if owner.mode == 'silent_cert':
                    time.sleep(0.5)
                    return
                raw = json.dumps({'code': '0', 'data': {
                    'certificateAccount': 'mock-account', 'certificatePassword': 'mock-password',
                    'url': 'forbidden.invalid' if owner.mode == 'foreign' else '127.0.0.1',
                    'port': owner.sock.getsockname()[1], 'protocol': 'mqtt'}}).encode()
                self.send_response(429 if owner.mode == 'http_failure' else 200)
                self.send_header('Content-Length', str(len(raw)))
                self.end_headers()
                self.wfile.write(raw)
            def log_message(self, *args):
                pass
        self.http = ThreadingHTTPServer(('127.0.0.1', 0), Handler)
        self.http_thread = threading.Thread(target=self.http.serve_forever, daemon=True)
        self.thread = threading.Thread(target=self.broker, daemon=True)

    def send(self, conn, topic, body, retained=False):
        conn.sendall(packet(0x31 if retained else 0x30, string(topic) + json.dumps(body).encode()))

    def broker(self):
        try:
            conn, _ = self.sock.accept()
            self.connection = conn
            conn.settimeout(2)
            with conn:
                kind, body = read_packet(conn)
                assert kind == 0x10
                conn.sendall(packet(0x20, b'\x00\x00'))
                kind, body = read_packet(conn)
                assert kind == 0x82
                mid, rest = body[:2], body[2:]
                while rest:
                    length = struct.unpack('!H', rest[:2])[0]
                    self.subscriptions.append(rest[2:2 + length].decode())
                    rest = rest[3 + length:]
                if self.mode == 'silent_suback':
                    time.sleep(0.5)
                    return
                codes = bytes(
                    128 if self.mode == 'reject'
                    or (self.mode == 'partial_reject' and topic.endswith('/get_reply'))
                    else 0
                    for topic in self.subscriptions
                )
                if self.mode == 'short_suback':
                    codes = codes[:-1]
                conn.sendall(packet(0x90, mid + codes))
                base = '/open/mock-account/mock-serial/'
                self.send(conn, base + 'quota', {'moduleType': 1, 'params': {'wattsInSum': 100}}, True)
                self.send(conn, base + 'status', {'time': 123, 'params': {'status': 1}})
                if self.mode == 'partial_reject' and len(self.subscriptions) == 2:
                    self.send(conn, base + 'quota', {'moduleType': 1, 'params': {'wattsInSum': 101}})
                for report in self.reports:
                    self.send(conn, base + 'quota', report)
                while True:
                    kind, body = read_packet(conn)
                    if kind >> 4 == 14:
                        return
                    if kind >> 4 == 12:
                        conn.sendall(packet(0xD0, b''))
                        continue
                    if kind >> 4 != 3:
                        continue
                    length = struct.unpack('!H', body[:2])[0]
                    topic = body[2:2 + length].decode()
                    payload = json.loads(body[2 + length:])
                    self.publishes.append((time.monotonic(), topic, payload, kind))
                    if self.mode == 'disconnect':
                        return
                    if self.mode == 'no_reply':
                        continue
                    self.send(conn, base + 'get_reply', {'id': payload['id'], 'params': {'pd.wattsInSum': 101}})
                    self.send(conn, base + 'quota', {'moduleType': 1, 'params': {'wattsInSum': 101,
                        'nested': {'echo': 'mock-secret'}, 'mock-password': 2}})
        except (EOFError, OSError):
            pass
        except Exception as exc:
            self.errors.append(type(exc).__name__)

    def __enter__(self):
        self.http_thread.start()
        self.thread.start()
        return self

    def __exit__(self, *args):
        self.http.shutdown()
        self.http.server_close()
        self.sock.close()
        if self.connection:
            try:
                self.connection.shutdown(socket.SHUT_RDWR)
            except OSError:
                pass
        self.thread.join(2)
        self.http_thread.join(1)


class ExperimentTests(unittest.TestCase):
    def invoke(self, mock, duration='0.55', passive=False, record_values=False):
        out, err = io.StringIO(), io.StringIO()
        real_connect = socket.socket.connect
        def loopback_only(sock, address):
            self.assertEqual(address[0], '127.0.0.1')
            return real_connect(sock, address)
        with patch.object(socket.socket, 'connect', loopback_only), \
                patch.object(exp, 'load_config', side_effect=AssertionError('private config forbidden')), \
                contextlib.redirect_stdout(out), contextlib.redirect_stderr(err):
            started = time.monotonic()
            args = ['--mock-port', str(mock.http.server_port), '--app-closed',
                    '--client-id', 'stable-local-test', '--duration', duration, '--interval', '0.15']
            if passive:
                args.append('--passive')
            if record_values:
                args.append('--record-values')
            code = exp.main(args)
        self.assertLess(time.monotonic() - started, float(duration) + 0.4)
        events = [json.loads(line) for line in out.getvalue().splitlines()]
        for secret in ('mock-access', 'mock-secret', 'mock-serial', 'mock-account', 'mock-password', 'stable-local-test'):
            self.assertNotIn(secret, out.getvalue() + err.getvalue())
        self.assertFalse(mock.errors)
        return code, events

    def test_record_values_dry_run_and_active_get_gate(self):
        with patch.object(exp, 'load_config', side_effect=AssertionError()), \
                patch.object(socket.socket, 'connect', side_effect=AssertionError()):
            for flags in (['--dry-run'], ['--passive', '--dry-run']):
                with contextlib.redirect_stdout(io.StringIO()) as out:
                    self.assertEqual(exp.main(flags + ['--record-values']), 0)
                plan, _ = json.JSONDecoder().raw_decode(out.getvalue())
                if '--passive' not in flags:
                    # A GET plan must not promise values that main() would refuse.
                    self.assertNotIn('value_allowlist', plan)
                    self.assertTrue(plan['record_values'].startswith('refused'))
                    continue
                # Exact owner-approved allowlist, 2026-11-29.
                self.assertEqual(plan['value_allowlist'], {
                    'pdStatus': ['wattsInSum', 'wattsOutSum', 'inputWatts', 'outputWatts', 'soc', 'remainTime'],
                    'invStatus': ['inputWatts', 'outputWatts'],
                    'bmsStatus': ['soc', 'f32ShowSoc', 'inputWatts', 'outputWatts'],
                    'emsStatus': ['lcdShowSoc', 'f32LcdShowSoc', 'chgState', 'chgLinePlug', 'sysChgDsgState'],
                    'mpptStatus': ['inWatts']})
            with contextlib.redirect_stderr(io.StringIO()):
                self.assertEqual(exp.main(['--owner-go', '--app-closed', '--record-values']), 2)

    def test_values_filter_without_paho(self):
        out = io.StringIO()
        journal = exp.Journal(out, exp.Config('key-access', 'key-secret', 'serial-private'),
                              time.monotonic(), record_values=True)
        cases = [(value, 'invalid') for value in
                 (True, False, float('nan'), float('inf'), -float('inf'),
                  1000001, -1000001, 10**400, 'key-secret',
                  {'secret': 'serial-private'}, ['key-access'], None)]
        cases += [(0, 0), (888, 888), (-1.5, -1.5), (1e6, 1e6), (-1e6, -1e6)]
        for value, expected in cases:
            message = SimpleNamespace(payload=json.dumps({'typeCode': 'pdStatus', 'params': {
                'inputWatts': value, 'source': 'key-secret', 'other': 456789,
                'nested': {'inputWatts': 123456}}}).encode(), retain=False, dup=False)
            journal.message('quota', message, None)
            event = json.loads(out.getvalue().splitlines()[-1])
            self.assertEqual(event['values'], {'inputWatts': expected})
        for code in ('emsStatus', 'unknown', 1, None):
            journal.message('quota', SimpleNamespace(payload=json.dumps({
                'typeCode': code, 'params': {'inputWatts': 999999}}).encode(),
                retain=False, dup=False), None)
            self.assertEqual(json.loads(out.getvalue().splitlines()[-1])['values'], {})
        for forbidden in ('key-secret', 'serial-private', 'key-access', '456789', '123456', '999999'):
            self.assertNotIn(forbidden, out.getvalue())

    def test_default_message_bytes_unchanged(self):
        out = io.StringIO()
        journal = exp.Journal(out, exp.Config('key-access', 'key-secret', 'serial-private'), 10)
        message = SimpleNamespace(payload=b'{"moduleType":1,"typeCode":"pdStatus","params":{"inputWatts":888}}',
                                  retain=False, dup=False)
        with patch.object(exp, 'datetime') as clock, patch.object(exp.time, 'monotonic', return_value=11):
            clock.now.return_value.isoformat.return_value = 'fixed-utc'
            journal.message('quota', message, None)
        expected = {'utc': 'fixed-utc', 'elapsed_s': 1, 'event': 'message', 'topic': 'quota',
                    'module': {'moduleType': 1, 'typeCode': 'pdStatus'}, 'fields': ['inputWatts'],
                    'identical_payload': False, 'reply_code': None, 'changed_fields': ['inputWatts'],
                    'retained': False, 'duplicate': False, 'correlated': False,
                    'measurement_age': 'unknown', 'source_time_unvalidated': None}
        self.assertEqual(out.getvalue(), json.dumps(expected, sort_keys=True) + '\n')

    @unittest.skipUnless(mqtt is not None, 'paho-mqtt not installed')
    def test_wire_record_values_allowlist_and_invalid_values(self):
        expected = {
            'pdStatus': dict(wattsInSum=888, wattsOutSum=0, inputWatts=-1.5,
                             outputWatts=1e6, soc=82, remainTime=-1e6),
            'invStatus': dict(inputWatts=0, outputWatts=2.5),
            'bmsStatus': dict(soc=82, f32ShowSoc=82.5, inputWatts=0, outputWatts=1),
            'emsStatus': dict(lcdShowSoc=82, f32LcdShowSoc=82.5, chgState=1,
                              chgLinePlug=0, sysChgDsgState=2),
            'mpptStatus': dict(inWatts=0),
        }
        reports = [{'typeCode': module, 'params': {**values, 'secret': 'mock-password',
                    'serial': 'mock-serial', 'source': 'mock-access', 'notAllowed': 654321,
                    'nested': {'inputWatts': 123456}}} for module, values in expected.items()]
        invalids = [True, False, float('nan'), float('inf'), -float('inf'),
                    1000001, -1000001, 10**400, 'mock-secret',
                    {'secret': 'mock-password'}, ['mock-account'], None]
        reports += [{'typeCode': 'pdStatus', 'params': {'inputWatts': value}} for value in invalids]
        reports += [{'typeCode': code, 'params': {'inputWatts': 777777, 'soc': 444444}}
                    for code in ('mpptStatus', 'emsStatus', 'unknown', 1, None)]
        with Mock(reports=reports) as mock:
            code, events = self.invoke(mock, passive=True, record_values=True)
        self.assertEqual(code, 0)
        self.assertEqual(mock.publishes, [])
        messages = [e for e in events if e['event'] == 'message'][2:]
        self.assertEqual(len(messages), len(reports))
        self.assertEqual([e['values'] for e in messages[:5]], list(expected.values()))
        self.assertTrue(all(e['values'] == {'inputWatts': 'invalid'}
                            for e in messages[5:5 + len(invalids)]))
        self.assertTrue(all(e['values'] == {} for e in messages[5 + len(invalids):]))
        self.assertTrue(all(e['measurement_age'] == 'unknown' for e in messages))
        text = json.dumps(events)
        for forbidden in ('654321', '123456', '777777', '444444', '1000001', 'NaN', 'Infinity'):
            self.assertNotIn(forbidden, text)
        # Same reports without opt-in still produce only the historical evidence.
        with Mock(reports=reports) as mock:
            code, events = self.invoke(mock, passive=True)
        self.assertEqual(code, 0)
        self.assertTrue(all('values' not in e for e in events))

    def test_dry_run_never_loads_credentials_or_connects(self):
        for args in ([], ['--dry-run', '--owner-go', '--client-id', 'private-client']):
            with patch.object(exp, 'load_config', side_effect=AssertionError()), \
                    patch.object(socket.socket, 'connect', side_effect=AssertionError()), \
                    contextlib.redirect_stdout(io.StringIO()) as out:
                self.assertEqual(exp.main(args), 0)
            self.assertNotIn('private-client', out.getvalue())
            self.assertIn('/open/***/***/get', out.getvalue())

    def test_passive_dry_run_lists_no_publish(self):
        with patch.object(exp, 'load_config', side_effect=AssertionError()), \
                patch.object(socket.socket, 'connect', side_effect=AssertionError()), \
                contextlib.redirect_stdout(io.StringIO()) as out:
            self.assertEqual(exp.main(['--dry-run', '--passive', '--owner-go']), 0)
        plan, _ = json.JSONDecoder().raw_decode(out.getvalue())
        self.assertEqual(plan['subscribe'], ['/open/***/***/quota', '/open/***/***/status'])
        self.assertEqual(plan['max_gets'], 0)
        self.assertIsNone(plan['publish_topic'])
        self.assertIsNone(plan['proposed_unverified_payload'])

    def test_bounds_and_app_gate(self):
        for args in (['--duration', '301'], ['--duration', 'nan'], ['--interval', '0'],
                     ['--interval', 'inf'], ['--duration', '-1'], ['--interval', '0.01']):
            with contextlib.redirect_stderr(io.StringIO()), self.assertRaises(SystemExit):
                exp.main(args)
        with patch.object(exp, 'load_config', side_effect=AssertionError()), contextlib.redirect_stderr(io.StringIO()):
            self.assertEqual(exp.main(['--owner-go', '--client-id', 'stable']), 2)

    @unittest.skipUnless(mqtt is not None, 'paho-mqtt not installed')
    def test_wire_roundtrip_signing_cadence_and_logs(self):
        with Mock() as mock:
            code, events = self.invoke(mock)
        self.assertEqual(code, 0)
        self.assertEqual(len(mock.requests), 1)
        path, headers = mock.requests[0]
        self.assertEqual(path, exp.CERT_PATH)
        auth = {key: headers[key] for key in ('accessKey', 'nonce', 'timestamp')}
        canonical = '&'.join(f'{key}={auth[key]}' for key in sorted(auth))
        self.assertEqual(headers['sign'], hmac.new(b'mock-secret', canonical.encode(), hashlib.sha256).hexdigest())
        self.assertEqual(set(mock.subscriptions), {'/open/mock-account/mock-serial/' + k
                                                  for k in ('quota', 'status', 'get_reply')})
        self.assertGreaterEqual(len(mock.publishes), 2)
        self.assertLessEqual(len(mock.publishes), 4)
        for stamp, topic, payload, flags in mock.publishes:
            self.assertTrue(topic.endswith('/get'))
            self.assertEqual(flags, 0x30)
            self.assertEqual(payload, exp.get_payload(payload['id']))
        for first, second in zip(mock.publishes, mock.publishes[1:]):
            self.assertGreater(second[0] - first[0], 0.10)
        suback = next(e for e in events if e['event'] == 'suback')
        self.assertEqual(suback['codes'], {'quota': 0, 'status': 0, 'get_reply': 0})
        messages = [e for e in events if e['event'] == 'message']
        self.assertTrue(any(e['retained'] for e in messages))
        self.assertTrue(any(e['correlated'] for e in messages))
        self.assertTrue(any('nested.echo' in e['fields'] for e in messages))
        self.assertTrue(all(e['measurement_age'] == 'unknown' for e in messages))
        self.assertEqual(events[-1]['reason'], 'duration_cap')

    @unittest.skipUnless(mqtt is not None, 'paho-mqtt not installed')
    def test_passive_wire_roundtrip_has_no_publishes(self):
        # Mirrors the live broker outcome: only get_reply would be rejected.
        with Mock('partial_reject') as mock:
            code, events = self.invoke(mock, passive=True)
        self.assertEqual(code, 0)
        self.assertEqual(mock.subscriptions, ['/open/mock-account/mock-serial/quota',
                                              '/open/mock-account/mock-serial/status'])
        self.assertEqual([path for path, _ in mock.requests], [exp.CERT_PATH])
        self.assertEqual(mock.publishes, [])
        self.assertEqual(events[0]['trial'], 'passive')
        self.assertEqual(next(e for e in events if e['event'] == 'suback')['codes'],
                         {'quota': 0, 'status': 0})
        messages = [e for e in events if e['event'] == 'message']
        self.assertTrue(any(e['topic'] == 'status' for e in messages))
        self.assertTrue(any(e['topic'] == 'quota' and e['retained'] for e in messages))
        self.assertTrue(any(e['topic'] == 'quota' and not e['retained']
                            and e['changed_fields'] == ['wattsInSum'] for e in messages))
        self.assertTrue(all(e['measurement_age'] == 'unknown' for e in messages))
        self.assertEqual(events[-1]['reason'], 'duration_cap')
        self.assertEqual(events[-1]['phase'], 'collect')

    @unittest.skipUnless(mqtt is not None, 'paho-mqtt not installed')
    def test_suback_failure_and_silence_publish_nothing(self):
        for mode, expected in (
            ('reject', {'quota': 128, 'status': 128, 'get_reply': 128}),
            ('partial_reject', {'quota': 0, 'status': 0, 'get_reply': 128}),
        ):
            with self.subTest(mode=mode), Mock(mode) as mock:
                code, events = self.invoke(mock)
                self.assertEqual(code, 1)
                self.assertEqual(mock.publishes, [])
                suback = next(e for e in events if e['event'] == 'suback')
                self.assertEqual(suback['codes'], expected)
                self.assertEqual(events[-1]['failure'], 'suback_rejected')
                self.assertEqual(events[-1]['phase'], 'await_suback')

        with Mock('silent_suback') as mock:
            code, events = self.invoke(mock, '0.3')
            self.assertEqual(code, 0)
            self.assertEqual(mock.publishes, [])
            self.assertEqual(events[-1]['reason'], 'duration_cap')
            self.assertEqual(events[-1]['phase'], 'await_suback')

    @unittest.skipUnless(mqtt is not None, 'paho-mqtt not installed')
    def test_suback_count_mismatch_does_not_attribute_results_to_topics(self):
        with Mock('short_suback') as mock:
            code, events = self.invoke(mock)
            self.assertEqual(code, 1)
            self.assertEqual(mock.publishes, [])
        mismatch = next(e for e in events if e['event'] == 'suback_mismatch')
        self.assertTrue(mismatch['packet_id_matches'])
        self.assertEqual(mismatch['result_count'], 2)
        self.assertFalse(any(e['event'] == 'suback' for e in events))
        self.assertEqual(events[-1]['failure'], 'suback_mismatch')

    @unittest.skipUnless(mqtt is not None, 'paho-mqtt not installed')
    def test_http_failure_or_foreign_broker_no_mqtt(self):
        for mode in ('http_failure', 'foreign'):
            with Mock(mode) as mock:
                code, events = self.invoke(mock)
            self.assertEqual(code, 1)
            self.assertEqual(len(mock.requests), 1)
            self.assertFalse(mock.publishes)
            self.assertFalse(mock.subscriptions)

    @unittest.skipUnless(mqtt is not None, 'paho-mqtt not installed')
    def test_deadline_includes_certification(self):
        with Mock('silent_cert') as mock:
            code, events = self.invoke(mock, '0.2')
        self.assertEqual(code, 0)
        self.assertEqual(events[-1]['reason'], 'duration_cap')
        self.assertFalse(mock.subscriptions)

    def test_message_replays_malformed_and_late_replies(self):
        out = io.StringIO()
        journal = exp.Journal(out, exp.Config('private-access', 'private-secret', 'private-serial'), time.monotonic())
        def message(body, retain=False):
            return SimpleNamespace(payload=json.dumps(body).encode(), retain=retain, dup=False)
        body = {'id': 'old', 'params': {'nested': {'watts': 0}}, 'time': 99}
        self.assertFalse(journal.message('get_reply', message(body), 'current'))
        self.assertTrue(journal.message('get_reply', message(body), 'old'))
        self.assertFalse(journal.message('get_reply', message(body, True), 'old'))
        self.assertFalse(journal.message('quota', message([]), None))
        self.assertFalse(journal.message('quota', SimpleNamespace(payload=b'x' * 65537), None))
        events = [json.loads(line) for line in out.getvalue().splitlines()]
        self.assertTrue(events[1]['identical_payload'])
        self.assertEqual(events[1]['changed_fields'], [])
        self.assertEqual(events[0]['fields'], ['nested.watts'])
        self.assertEqual(events[-1]['event'], 'invalid_message')

    def test_string_type_codes_keep_independent_scopes(self):
        out = io.StringIO()
        journal = exp.Journal(out, exp.Config('key-access', 'key-secret', 'serial-private'), time.monotonic())
        for code, value in (('bmsStatus', 10), ('emsStatus', 20), ('bmsStatus', 10), ('emsStatus', 20),
                            (7, 1), ('A_09', 1), ('x' * 32, 1), ('x' * 33, 1), ('bad/code', 1), ('', 1)):
            journal.message('quota', SimpleNamespace(payload=json.dumps(
                {'moduleType': 2, 'typeCode': code, 'params': {'soc': value}}).encode(),
                retain=False, dup=False), None)
        events = [json.loads(line) for line in out.getvalue().splitlines()]
        self.assertEqual([e['module']['typeCode'] for e in events[:7]],
                         ['bmsStatus', 'emsStatus', 'bmsStatus', 'emsStatus', 7, 'A_09', 'x' * 32])
        self.assertEqual([e['changed_fields'] for e in events[:4]], [['soc'], ['soc'], [], []])
        self.assertEqual([e['identical_payload'] for e in events[:4]], [False, False, True, True])
        self.assertTrue(all('typeCode' not in e['module'] for e in events[7:]))

    def test_exact_flat_and_nested_field_cap(self):
        for count in (512, 513, 700):
            for nested in (False, True):
                with self.subTest(count=count, nested=nested):
                    out = io.StringIO()
                    journal = exp.Journal(out, exp.Config('key-access', 'key-secret', 'serial-private'), time.monotonic())
                    params = {f'k{i}': i for i in range(count)}
                    if nested:
                        params = {'nested': params}
                    journal.message('quota', SimpleNamespace(payload=json.dumps({'params': params}).encode(),
                                    retain=False, dup=False), None)
                    event = json.loads(out.getvalue())
                    self.assertEqual(event['event'], 'message' if count == 512 else 'invalid_message')
                    if count == 512:
                        self.assertEqual(len(event['fields']), 512)

    @unittest.skipUnless(mqtt is not None, 'paho-mqtt not installed')
    def test_certification_redacts_sign_without_corrupting_jsonl(self):
        certify = exp.certification
        def checked(cfg, mock, journal):
            result = certify(cfg, mock, journal)
            self.assertNotIn('123456', journal.red.values)
            self.assertNotIn('1234567890', journal.red.values)
            for number in (9123456789, 1234567890):
                journal.emit('clock_probe', source_time_unvalidated=number)
            journal.emit('sign_probe', field=journal.red.values[-1])
            return result
        with Mock() as mock, patch.object(exp.secrets, 'randbelow', return_value=23456), \
                patch.object(exp.time, 'time_ns', return_value=1234567890000000), \
                patch.object(exp, 'certification', checked):
            code, events = self.invoke(mock)
        self.assertEqual(code, 0)  # invoke parses every line, including all wire reports.
        self.assertEqual([e['source_time_unvalidated'] for e in events if e['event'] == 'clock_probe'],
                         [9123456789, 1234567890])
        self.assertEqual(next(e['field'] for e in events if e['event'] == 'sign_probe'), '***')

    @unittest.skipUnless(mqtt is not None, 'paho-mqtt not installed')
    def test_wire_ping_logs_only_exact_messages(self):
        loop = mqtt.Client.loop
        sent = []
        def ping_loop(client, *args, **kwargs):
            rc = loop(client, *args, **kwargs)
            if client.is_connected() and not sent:
                sent.append(True)
                for text in ('Sending PINGREQ private-topic', 'Received PINGRESP extra',
                             'private-topic', ' Sending PINGREQ'):
                    client.on_log(client, None, 0, text)
                client._send_pingreq()  # Real wire PINGREQ/PINGRESP without a 30 s wait.
            return rc
        with Mock() as mock, patch.object(mqtt.Client, 'loop', ping_loop):
            code, events = self.invoke(mock, passive=True)
        self.assertEqual(code, 0)
        pings = [e for e in events if e['event'] in ('ping_sent', 'ping_ack')]
        self.assertEqual([e['event'] for e in pings], ['ping_sent', 'ping_ack'])
        self.assertTrue(all(set(e) == {'event', 'utc', 'elapsed_s'} for e in pings))
        self.assertLessEqual(pings[0]['elapsed_s'], pings[1]['elapsed_s'])
        self.assertNotIn('private-topic', json.dumps(events))
        self.assertEqual(mock.publishes, [])

    @unittest.skipUnless(mqtt is not None, 'paho-mqtt not installed')
    def test_final_pending_timeout_and_real_run_reason(self):
        run = exp.run
        reasons = []
        def checked(*args):
            reason = run(*args)
            reasons.append(reason)
            return reason
        with Mock('no_reply') as mock, patch.object(exp, 'run', checked):
            code, events = self.invoke(mock)
        self.assertEqual(code, 0)
        self.assertEqual(reasons, ['duration_cap'])
        self.assertEqual(events[-2]['event'], 'reply_timeout')
        self.assertEqual(sum(e['event'] == 'reply_timeout' for e in events), len(mock.publishes))
        self.assertEqual(events[-1]['reason'], 'duration_cap')
        self.assertLess(events[-1]['elapsed_s'], 0.55)

    @unittest.skipUnless(mqtt is not None, 'paho-mqtt not installed')
    def test_exhausted_publish_budget_still_collects(self):
        # Force a lower budget to exercise the guard independently of slot arithmetic.
        with Mock() as mock, patch.object(exp.math, 'ceil', return_value=1):
            code, events = self.invoke(mock)
        self.assertEqual(code, 0)
        self.assertEqual(len(mock.publishes), 1)
        self.assertTrue(any(e.get('correlated') for e in events))
        self.assertEqual(events[-1]['reason'], 'duration_cap')
        self.assertGreaterEqual(events[-1]['elapsed_s'], 0.49)

    @unittest.skipUnless(mqtt is not None, 'paho-mqtt not installed')
    def test_alarm_during_cleanup_and_stop_is_blocked_and_drained(self):
        disconnect, emit = mqtt.Client.disconnect, exp.Journal.emit
        for mode in ('normal', 'http_failure', 'silent_cert'):
            with self.subTest(mode=mode):
                handler = signal.getsignal(signal.SIGALRM)
                mask = signal.pthread_sigmask(signal.SIG_BLOCK, set())
                def alarm_here():
                    self.assertIn(signal.SIGALRM, signal.pthread_sigmask(signal.SIG_BLOCK, set()))
                    os.kill(os.getpid(), signal.SIGALRM)
                def cleanup(client, *args, **kwargs):
                    alarm_here()
                    return disconnect(client, *args, **kwargs)
                def stopping(journal, event, **fields):
                    if event == 'stop':
                        alarm_here()
                    return emit(journal, event, **fields)
                with Mock(mode) as mock, patch.object(mqtt.Client, 'disconnect', cleanup), \
                        patch.object(exp.Journal, 'emit', stopping):
                    code, events = self.invoke(mock, duration='0.2')
                self.assertEqual(code, 1 if mode == 'http_failure' else 0)
                self.assertEqual(sum(e['event'] == 'stop' for e in events), 1)
                self.assertEqual(signal.getsignal(signal.SIGALRM), handler)
                self.assertEqual(signal.pthread_sigmask(signal.SIG_BLOCK, set()), mask)
                self.assertNotIn(signal.SIGALRM, signal.sigpending())

    def test_log_mode_and_no_overwrite(self):
        with tempfile.TemporaryDirectory(dir=Path(__file__).parent) as folder:
            path = Path(folder) / 'events.jsonl'
            with contextlib.redirect_stderr(io.StringIO()):
                self.assertEqual(exp.main(['--mock-port', '1', '--app-closed', '--client-id', 'local',
                                           '--log', str(path), '--duration', '0.2']), 1)
            self.assertEqual(path.stat().st_mode & 0o777, 0o600)
            content = path.read_bytes()
            with contextlib.redirect_stderr(io.StringIO()):
                self.assertEqual(exp.main(['--mock-port', '1', '--app-closed', '--client-id', 'local',
                                           '--log', str(path)]), 1)
            self.assertEqual(path.read_bytes(), content)

    @unittest.skipUnless(mqtt is not None, 'paho-mqtt not installed')
    def test_reply_timeouts_and_disconnect_no_reconnect(self):
        for mode in ('no_reply', 'disconnect'):
            with Mock(mode) as mock:
                code, events = self.invoke(mock)
            self.assertEqual(len(mock.requests), 1)
            self.assertEqual(code, 1 if mode == 'disconnect' else 0)
            if mode == 'no_reply':
                self.assertTrue(any(e['event'] == 'reply_timeout' for e in events))
            else:
                self.assertEqual(events[-1]['phase'], 'collect')
                self.assertEqual(events[-1]['failure'], 'mqtt_disconnected')


if __name__ == '__main__':
    unittest.main()
