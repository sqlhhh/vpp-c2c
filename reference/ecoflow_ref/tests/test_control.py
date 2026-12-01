"""SIMULATED replies only: fake HTTP server binds 127.0.0.1; temp HOME; fake clock.

No EcoFlow call and no device command. The signature oracle (recursive flattening +
hashlib HMAC pads) is independent of control.flatten/sign_body. Official vectors come
from the public General Information asset (G:9-10, G:21-25) and DELTA 2 asset (D:19-24)
snapshotted in evidence/push_docs_2026-11-29/.
"""
import contextlib
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import io
import json
import os
from pathlib import Path
import socket
import stat
import sys
import tempfile
import threading
import unittest
from unittest.mock import patch

_PACKAGE_PARENT = str(Path(__file__).resolve().parents[2])  # .../vpp-c2c
if _PACKAGE_PARENT not in sys.path:
    sys.path.insert(0, _PACKAGE_PARENT)

from ecoflow_ref import control
from ecoflow_ref import first_contact as fc
from ecoflow_ref.tests import test_first_contact as fixtures

ACCESS, SECRET, SERIAL = fixtures.ACCESS, fixtures.SECRET, fixtures.SERIAL
EN, XB, VOL, FREQ = control.AC_QUOTAS


def oracle_pairs(value, prefix=''):
    if isinstance(value, dict):
        return [p for k, v in value.items() for p in oracle_pairs(v, f'{prefix}.{k}' if prefix else k)]
    if isinstance(value, list):
        return [p for i, v in enumerate(value) for p in oracle_pairs(v, f'{prefix}[{i}]')]
    return [(prefix, str(value))]


def oracle_sign(body, nonce, timestamp, access=ACCESS, secret=SECRET):
    text = '&'.join(f'{k}={v}' for k, v in sorted(oracle_pairs(body)))
    return fixtures.independent_hmac(f'{text}&accessKey={access}&nonce={nonce}&timestamp={timestamp}', secret)


def config_reply(enabled=1, xboost=1, vol=117, freq=61, **extra):
    data = {VOL: vol, XB: xboost, EN: enabled, FREQ: freq, **extra}
    return 200, json.dumps({'code': '0', 'message': 'Success', 'data': data, 'tid': ''}).encode()


class ControlTests(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.home = Path(self.temp.name)
        for item in (patch.dict(os.environ, {'HOME': str(self.home)}),
                     patch.object(control, '_sleep', self.fake_sleep),
                     patch.object(control, '_monotonic', lambda: self.clock)):
            item.start()
            self.addCleanup(item.stop)
        self.envfile = self.home / '.config/vpp/ecoflow.env'
        self.envfile.parent.mkdir(parents=True)
        self.write_env()
        self.journals = self.home / 'journals'
        self.journals.mkdir()
        self.clock, self.sleeps = 1000.0, []
        self.requests, self.read_replies, self.put_reply = [], [], None
        self.ac = {EN: 1, XB: 1, VOL: 117, FREQ: 61}
        self.apply_put = True

    def fake_sleep(self, seconds):
        self.sleeps.append(seconds)
        self.clock += seconds

    def write_env(self, host='api-a.ecoflow.com'):
        self.envfile.write_text(f'ECOFLOW_ACCESS_KEY={ACCESS}\nECOFLOW_SECRET_KEY={SECRET}\n'
                                f'ECOFLOW_SN={SERIAL}\nECOFLOW_API_HOST={host}\n')
        self.envfile.chmod(0o600)

    def respond(self, request):
        if request['method'] == 'POST':
            reply = self.read_replies.pop(0) if self.read_replies else config_reply(**{
                'enabled': self.ac[EN], 'xboost': self.ac[XB], 'vol': self.ac[VOL], 'freq': self.ac[FREQ]})
        elif request['method'] == 'PUT':
            reply = self.put_reply
            if reply is None:
                if self.apply_put:
                    self.ac[EN] = json.loads(request['body'])['params']['enabled']
                reply = (200, b'{"code":"0","message":"Success"}')
        else:
            reply = (405, b'')
        return reply(request) if callable(reply) else reply

    def server(self):
        owner = self

        class Handler(BaseHTTPRequestHandler):
            def handle_any(self):
                body = self.rfile.read(int(self.headers.get('Content-Length', 0)))
                request = {'method': self.command, 'path': self.path, 'headers': dict(self.headers),
                           'body': body, 'clock': owner.clock}
                owner.requests.append(request)
                code, raw = owner.respond(request)
                self.send_response(code)
                if code == 302:
                    self.send_header('Location', 'https://example.invalid/never-contact')
                self.send_header('Content-Length', str(len(raw)))
                self.end_headers()
                self.wfile.write(raw)

            do_GET = do_POST = do_PUT = handle_any

            def log_message(self, *args):
                pass

        server = ThreadingHTTPServer(('127.0.0.1', 0), Handler)
        thread = threading.Thread(target=server.serve_forever, daemon=True)
        thread.start()
        self.addCleanup(server.server_close)
        self.addCleanup(thread.join)
        self.addCleanup(server.shutdown)
        self.write_env(f'127.0.0.1:{server.server_port}')
        return server

    def invoke(self, *args):
        stdout, stderr = io.StringIO(), io.StringIO()
        with contextlib.redirect_stdout(stdout), contextlib.redirect_stderr(stderr):
            rc = control.main(list(args))
        return rc, stdout.getvalue(), stderr.getvalue()

    def live(self, state='off', name='j.jsonl'):
        phrase = 'AC-OUTPUT-OFF' if state == 'off' else 'AC-OUTPUT-ON'
        return self.invoke(state, '--owner-go', '--confirm', phrase, '--journal', str(self.journals / name))

    def events(self, name='j.jsonl'):
        return [json.loads(line) for line in (self.journals / name).read_text().splitlines()]

    def methods(self):
        return [r['method'] for r in self.requests]

    def assert_no_secrets(self, *texts):
        material = ''.join(texts) + ''.join(p.read_text() for p in self.journals.iterdir() if p.is_file())
        signs = [r['headers'].get('sign') for r in self.requests if r['headers'].get('sign')]
        for value in (ACCESS, SECRET, SERIAL, *signs):
            self.assertNotIn(value, material)

    # --- Official documentation vectors -------------------------------------------------

    def test_official_step8_known_answer(self):
        # G:21-25: documented public example credentials, body and expected signature.
        cfg = fc.Config('Fp4SvIprYSDPXtYJidEtUAd1o', 'WIbFEKre0s6sLnh4ei7SPUeYnptHG6V', '123456789')
        body = {'sn': '123456789', 'params': {'cmdSet': 11, 'id': 24, 'eps': 0}}
        headers = control.sign_body(cfg, body, nonce=345164, timestamp=1671171709428)
        self.assertEqual(headers['sign'], '07c13b65e037faf3b153d51613638fa80003c4c38d2407379a7f52851af1473e')
        self.assertEqual((headers['nonce'], headers['timestamp']), ('345164', '1671171709428'))

    def test_official_flattening_example(self):
        # G:9-13 example object and its documented expansion.
        body = {'name': 'demo1', 'ids': [1, 2, 3], 'deviceInfo': {'id': 1},
                'deviceList': [{'id': 1}, {'id': 2}]}
        pairs = control.flatten(body)
        self.assertEqual('&'.join(f'{k}={pairs[k]}' for k in sorted(pairs)),
                         'deviceInfo.id=1&deviceList[0].id=1&deviceList[1].id=2&ids[0]=1&ids[1]=2&ids[2]=3&name=demo1')

    def test_bodies_match_delta2_examples(self):
        cfg = fc.Config(ACCESS, SECRET, 'R331ZEB4ZEAL0528')
        doc_set = {'id': 123456789, 'version': '1.0', 'sn': 'R331ZEB4ZEAL0528', 'moduleType': 5,
                   'operateType': 'acOutCfg',
                   'params': {'enabled': 0, 'xboost': 0, 'out_voltage': 30, 'out_freq': 1}}  # D:19-21
        built = control.set_body(cfg, 0, 123456789)
        # Same keys in the same order as the official example; values: target + KEEP.
        self.assertEqual(json.dumps(list(built)), json.dumps(list(doc_set)))
        self.assertEqual(json.dumps(list(built['params'])), json.dumps(list(doc_set['params'])))
        self.assertEqual({k: v for k, v in built.items() if k != 'params'},
                         {k: v for k, v in doc_set.items() if k != 'params'})
        # Community "leave unchanged" values (tolwi/hassio-ecoflow-cloud delta2.py, c0d5ad9334).
        self.assertEqual(built['params'], {'enabled': 0, 'xboost': 255, 'out_voltage': -1, 'out_freq': 255})
        self.assertEqual(control.set_body(cfg, 1, 1)['params']['enabled'], 1)
        self.assertEqual(json.dumps(control.read_body(cfg)), json.dumps(
            {'sn': 'R331ZEB4ZEAL0528', 'params': {'quotas': [
                'mppt.cfgAcEnabled', 'mppt.cfgAcXboost', 'mppt.cfgAcOutVol', 'mppt.cfgAcOutFreq']}}))  # D:21-23
        control.allow_control(cfg, 'PUT', control.QUOTA_PATH, built)
        control.allow_control(cfg, 'POST', control.QUOTA_PATH, control.read_body(cfg))

    def test_flat_signature_equals_first_contact_primitive(self):
        cfg = fc.load_config()
        self.assertEqual(control.sign_body(cfg, {'sn': SERIAL}, nonce=123456, timestamp=1795435200000),
                         fc.signed_headers(cfg, fc.QUOTA_PATH, {'sn': SERIAL}, nonce=123456, timestamp=1795435200000))

    def test_flatten_refuses_unsigned_shapes(self):
        for body in ([], {}, {'a': True}, {'a': 1.0}, {'a': None}, {'a': []}, {'a': {}},
                     {'a.b': 1, 'a': {'b': 2}}, {'': 1}):
            with self.subTest(body=body), self.assertRaises(fc.ProbeError):
                control.flatten(body)

    # --- Allowlists ---------------------------------------------------------------------

    def test_first_contact_read_allowlist_not_widened(self):
        cfg = fc.load_config()
        for method in ('PUT', 'POST'):
            with self.assertRaises(fc.ProbeError):
                fc.allow_read(cfg, control.QUOTA_PATH, {'sn': SERIAL}, method)

    def test_control_allowlist_refuses_everything_else(self):
        cfg = fc.load_config()
        good = control.set_body(cfg, 1, 1795435200000)
        control.allow_control(cfg, 'PUT', control.QUOTA_PATH, good)

        def variant(**changes):
            body = json.loads(json.dumps(good))
            params = changes.pop('params', {})
            body.update(changes)
            body['params'].update(params)
            return body

        refused = [
            ('GET', control.QUOTA_PATH, control.read_body(cfg)),
            ('PUT', control.QUOTA_PATH + '?x=1', good),
            ('PUT', fc.QUOTA_PATH, good),
            ('POST', control.QUOTA_PATH, {'sn': SERIAL, 'params': {'quotas': list(control.AC_QUOTAS)[::-1]}}),
            ('POST', control.QUOTA_PATH, {'sn': SERIAL, 'params': {'quotas': [*control.AC_QUOTAS, 'pd.soc']}}),
            ('POST', control.QUOTA_PATH, {'sn': 'another', 'params': {'quotas': list(control.AC_QUOTAS)}}),
            ('POST', control.QUOTA_PATH, good),
            ('PUT', control.QUOTA_PATH, control.read_body(cfg)),
            ('PUT', control.QUOTA_PATH, variant(operateType='acChgCfg')),
            ('PUT', control.QUOTA_PATH, variant(moduleType=1)),
            ('PUT', control.QUOTA_PATH, variant(moduleType=5.0)),
            ('PUT', control.QUOTA_PATH, variant(sn='another')),
            ('PUT', control.QUOTA_PATH, variant(version='2.0')),
            ('PUT', control.QUOTA_PATH, variant(id=True)),
            ('PUT', control.QUOTA_PATH, variant(id='1')),
            ('PUT', control.QUOTA_PATH, variant(extra=1)),
            ('PUT', control.QUOTA_PATH, variant(params={'enabled': 2})),
            ('PUT', control.QUOTA_PATH, variant(params={'enabled': True})),
            ('PUT', control.QUOTA_PATH, variant(params={'xboost': '255'})),
            ('PUT', control.QUOTA_PATH, variant(params={'xboost': 0})),
            ('PUT', control.QUOTA_PATH, variant(params={'xboost': 1})),
            ('PUT', control.QUOTA_PATH, variant(params={'out_voltage': 0})),
            ('PUT', control.QUOTA_PATH, variant(params={'out_voltage': 120})),
            ('PUT', control.QUOTA_PATH, variant(params={'out_voltage': -1.0})),
            ('PUT', control.QUOTA_PATH, variant(params={'out_freq': 60})),
            ('PUT', control.QUOTA_PATH, variant(params={'out_freq': 255.0})),
            ('PUT', control.QUOTA_PATH, variant(params={'standbyMins': 1})),
        ]
        for method, path, body in refused:
            with self.subTest(method=method, path=path, body=body), self.assertRaises(fc.ProbeError):
                control.allow_control(cfg, method, path, body)
        missing = json.loads(json.dumps(good))
        del missing['params']['out_freq']
        with self.assertRaises(fc.ProbeError):
            control.allow_control(cfg, 'PUT', control.QUOTA_PATH, missing)
        with patch('socket.create_connection', side_effect=AssertionError('must not connect')), \
                self.assertRaises(fc.ProbeError):
            control.send_once(cfg, 'PUT', variant(operateType='quietMode'), control.Redactor(cfg))

    # --- Gates and offline dry run --------------------------------------------------------

    def test_gates_refuse_before_config_socket_or_file(self):
        j = str(self.journals / 'gate.jsonl')
        cases = (
            ('off', '--owner-go', '--journal', j),
            ('off', '--owner-go', '--confirm', 'AC-OUTPUT-ON', '--journal', j),
            ('on', '--owner-go', '--confirm', 'AC-OUTPUT-OFF', '--journal', j),
            ('off', '--owner-go', '--confirm', 'ac-output-off', '--journal', j),
            ('off', '--owner-go', '--confirm', 'AC-OUTPUT-OFF '),
            ('off', '--owner-go', '--confirm', 'AC-OUTPUT-OFF'),
            ('off', '--confirm', 'AC-OUTPUT-OFF'),
            ('off', '--dry-run', '--owner-go', '--confirm', 'AC-OUTPUT-OFF', '--journal', j),
            ('off', '--owner-go', '--confirm', 'AC-OUTPUT-OFF', '--read-current', '--journal', j),
            ('off', '--read-current'),
            ('off', '--journal', j),
        )
        with patch('socket.socket', side_effect=AssertionError('socket opened')), \
                patch.object(fc, 'load_config', side_effect=AssertionError('config read')):
            for args in cases:
                with self.subTest(args=args):
                    rc, out, err = self.invoke(*args)
                    self.assertEqual(rc, 2)
                    self.assertIn('No command sent', err)
        self.assertEqual(list(self.journals.iterdir()), [])
        with contextlib.redirect_stderr(io.StringIO()), self.assertRaises(SystemExit):
            control.main(['toggle'])

    def test_offline_dry_run_opens_no_socket_and_writes_nothing(self):
        self.envfile.unlink()
        before = sorted(self.home.rglob('*'))
        for state, enabled in (('off', 0), ('on', 1)):
            for extra in ((), ('--dry-run',)):
                with self.subTest(state=state, extra=extra), \
                        patch('socket.socket', side_effect=AssertionError('socket opened')), \
                        patch('socket.getaddrinfo', side_effect=AssertionError('DNS lookup')):
                    rc, out, err = self.invoke(state, *extra)
                self.assertEqual((rc, err), (0, ''))
                self.assertEqual(out.count('POST https://api-a.ecoflow.com/iot-open/sign/device/quota'), 1)
                self.assertEqual(out.count('PUT https://api-a.ecoflow.com/iot-open/sign/device/quota'), 1)
                self.assertIn('"sn":"***"', out)
                self.assertIn('sign=***', out)
                self.assertIn(f'"params":{{"enabled":{enabled},"xboost":255,"out_voltage":-1,"out_freq":255}}}}', out)
                self.assertIn('SOURCE NOTE', out)
                self.assertIn('no connection opened', out)
                for value in (ACCESS, SECRET, SERIAL):
                    self.assertNotIn(value, out)
        self.assertEqual(sorted(self.home.rglob('*')), before)

    def test_missing_env_or_external_host_refused_before_journal(self):
        self.envfile.unlink()
        self.assertEqual(self.live()[0], 2)
        for host in ('example.invalid', '127.0.0.2:80', 'localhost:80'):
            self.write_env(host)
            with patch('socket.create_connection', side_effect=AssertionError('must not connect')):
                self.assertEqual(self.live()[0], 2)
        self.assertEqual(list(self.journals.iterdir()), [])

    # --- Live path on loopback --------------------------------------------------------------

    def test_live_exact_body_signature_keep_values_and_unchanged_readback(self):
        self.server()
        for n, (state, start, xboost, vol, freq) in enumerate((
                ('off', 1, 1, 117, 61), ('on', 0, 0, 230, 50), ('off', 1, 0, 100, 60), ('on', 0, 1, 30, 1))):
            with self.subTest(state=state, xboost=xboost, vol=vol, freq=freq):
                self.requests.clear()
                self.ac = {EN: start, XB: xboost, VOL: vol, FREQ: freq}
                target = 0 if state == 'off' else 1
                rc, out, err = self.live(state, f'{n}.jsonl')
                self.assertEqual((rc, err), (0, ''), out)
                self.assertEqual(self.methods(), ['POST', 'PUT', 'POST', 'POST'])
                put = self.requests[1]
                sent = json.loads(put['body'])
                expected = {'id': sent['id'], 'version': '1.0', 'sn': SERIAL, 'moduleType': 5,
                            'operateType': 'acOutCfg',
                            'params': {'enabled': target, 'xboost': 255, 'out_voltage': -1, 'out_freq': 255}}
                self.assertEqual(put['body'], json.dumps(expected, separators=(',', ':')).encode())
                self.assertIs(type(sent['id']), int)
                printed = put['body'].decode().replace(f'"sn":"{SERIAL}"', '"sn":"***"').replace(
                    f'{{"id":{sent["id"]},', '{"id":<UTC milliseconds>,')
                self.assertIn('  body: ' + printed, out)
                read = json.dumps({'sn': SERIAL, 'params': {'quotas': list(control.AC_QUOTAS)}},
                                  separators=(',', ':')).encode()
                for request in self.requests:
                    headers = request['headers']
                    self.assertEqual(request['path'], '/iot-open/sign/device/quota')
                    self.assertEqual(headers['Content-Type'], 'application/json;charset=UTF-8')
                    self.assertEqual(headers['accessKey'], ACCESS)
                    self.assertRegex(headers['nonce'], r'^[1-9][0-9]{5}$')
                    self.assertRegex(headers['timestamp'], r'^[0-9]{13}$')
                    self.assertEqual(headers['sign'], oracle_sign(json.loads(request['body']),
                                                                  headers['nonce'], headers['timestamp']))
                    if request['method'] == 'POST':
                        self.assertEqual(request['body'], read)
                self.assertIn(f'Current (signed read): cfgAcEnabled={start} cfgAcXboost={xboost} '
                              f'cfgAcOutVol={vol} cfgAcOutFreq={freq}', out)
                self.assertEqual(out.count(f'cfgAcEnabled={target} matches target {target}; '
                                           'X-Boost/voltage/frequency unchanged.'), 2)
                self.assert_no_secrets(out, err)

    def test_readbacks_at_3_and_10_seconds_after_put(self):
        self.server()
        rc, out, _ = self.live('off')
        self.assertEqual(rc, 0, out)
        self.assertEqual([r['clock'] - self.requests[1]['clock'] for r in self.requests[1:]], [0, 3, 10])
        self.assertEqual(self.sleeps, [3, 7])

    def test_journal_is_new_mode_600_ordered_and_secret_free(self):
        self.server()
        rc, out, err = self.live('off')
        self.assertEqual(rc, 0)
        path = self.journals / 'j.jsonl'
        self.assertEqual(stat.S_IMODE(path.stat().st_mode), 0o600)
        events = self.events()
        self.assertEqual([e['event'] for e in events],
                         ['start', 'current', 'put_intent', 'put_result', 'readback_3s', 'readback_10s', 'end'])
        self.assertIn('"sn":"***"', events[2]['body_masked'])
        self.assertEqual(events[1]['config'], {EN: 1, XB: 1, VOL: 117, FREQ: 61})
        self.assertIs(events[-1]['ok'], True)
        self.assert_no_secrets(out, err)

    def test_existing_symlink_or_bad_parent_journal_refused_before_connection(self):
        self.server()
        existing = self.journals / 'j.jsonl'
        existing.write_text('keep')
        rc, _, err = self.live('off')
        self.assertEqual(rc, 2)
        self.assertIn('NEW file', err)
        self.assertEqual(existing.read_text(), 'keep')
        target = self.home / 'target.txt'
        target.write_text('keep')
        (self.journals / 'link.jsonl').symlink_to(target)
        self.assertEqual(self.live('off', 'link.jsonl')[0], 2)
        self.assertEqual(target.read_text(), 'keep')
        (self.home / 'realdir').mkdir()
        (self.journals / 'linkdir').symlink_to(self.home / 'realdir', target_is_directory=True)
        self.assertEqual(self.live('off', 'linkdir/j.jsonl')[0], 2)
        self.assertEqual(self.live('off', 'nodir/j.jsonl')[0], 2)
        self.assertEqual(list((self.home / 'realdir').iterdir()), [])
        self.assertEqual(self.requests, [])

    def test_noop_refused_without_put(self):
        self.server()
        for n, (state, enabled) in enumerate((('off', 0), ('on', 1))):
            with self.subTest(state=state):
                self.requests.clear()
                self.ac[EN] = enabled
                rc, out, _ = self.live(state, f'{n}.jsonl')
                self.assertEqual(rc, 2)
                self.assertEqual(self.methods(), ['POST'])
                self.assertIn(f'already {state.upper()} (no-op); no command sent', out)
                self.assertEqual(self.events(f'{n}.jsonl')[-1]['reason'], 'no-op: already at target')

    def test_missing_ambiguous_or_failed_current_read_refused_without_put(self):
        self.server()
        good = '"mppt.cfgAcEnabled":1,"mppt.cfgAcXboost":1,"mppt.cfgAcOutFreq":61'
        cases = (
            ((200, json.dumps({'code': '0', 'data': {EN: 1, XB: 1, VOL: 117}}).encode()), 'missing mppt.cfgAcOutFreq'),
            (config_reply(**{'inv.cfgAcOutVol': 117}), 'extra quota keys'),
            (config_reply(vol='117'), 'not a JSON integer'),
            (config_reply(vol=117.0), 'not a JSON integer'),
            ((200, ('{"code":"0","data":{%s,"mppt.cfgAcOutVol":1.17e2}}' % good).encode()), 'not a JSON integer'),
            (config_reply(xboost=True), 'not a JSON integer'),
            (config_reply(freq=None), 'not a JSON integer'),
            (config_reply(enabled=2), 'outside documented 0/1'),
            (config_reply(xboost=-1), 'outside documented 0/1'),
            (config_reply(vol=0), 'not a positive configured value'),
            (config_reply(freq=-60), 'not a positive configured value'),
            ((200, ('{"code":"0","data":{%s,"mppt.cfgAcOutVol":NaN}}' % good).encode()), 'invalid JSON'),
            ((200, ('{"code":"0","data":{%s,"mppt.cfgAcOutVol":117,"mppt.cfgAcOutVol":120}}' % good).encode()),
             'duplicate JSON keys'),
            ((200, b'{"code":"0","data":[1,1,117,61]}'), 'data is not an object'),
            ((200, json.dumps({'code': '1006', 'message': SECRET}).encode()), 'API error code "1006"'),
            ((200, b'{"data":{}}'), 'missing code'),
            ((200, b'not-json'), 'invalid JSON'),
            ((500, SECRET.encode()), 'HTTP 500'),
            ((302, b''), 'HTTP 302; no retry or redirect'),
            ((200, b' ' * 70000), 'larger than 64 KiB'),
        )
        for n, (reply, reason) in enumerate(cases):
            with self.subTest(reason=reason, n=n):
                self.requests.clear()
                self.read_replies[:] = [reply]
                rc, out, err = self.live('off', f'{n}.jsonl')
                self.assertEqual(rc, 2)
                self.assertEqual(self.methods(), ['POST'])
                self.assertIn('no command sent', out)
                self.assertIn(reason, out)
                self.assert_no_secrets(out, err)

    def test_put_failures_are_not_retried_and_still_read_back(self):
        self.server()
        cases = (
            ((500, SECRET.encode()), 'HTTP 500'),
            ((302, b''), 'HTTP 302; no retry or redirect'),
            ((200, json.dumps({'code': '1006', 'message': SECRET + SERIAL}).encode()), 'API error code "1006"'),
            ((200, b'not-json'), 'invalid JSON'),
            ((200, b'{"message":"Success"}'), 'unexpected API reply (missing code)'),
        )
        for n, (reply, reason) in enumerate(cases):
            with self.subTest(reason=reason):
                self.requests.clear()
                self.ac[EN] = 1
                self.put_reply = reply
                rc, out, err = self.live('off', f'{n}.jsonl')
                self.assertEqual(rc, 1)
                self.assertEqual(self.methods(), ['POST', 'PUT', 'POST', 'POST'])
                self.assertIn(f'PUT: NOT accepted ({reason}', out)
                self.assertIn('NOT CONFIRMED', out)
                self.assert_no_secrets(out, err)

    def test_put_timeout_or_connection_error_single_attempt(self):
        self.server()
        original = control.http.client.HTTPConnection.request
        for n, (error, reason) in enumerate(((socket.timeout(SECRET), 'timeout after 10 s'),
                                             (OSError(SECRET), 'connection/TLS/read error'))):
            puts = []

            def flaky(conn, method, url, body=None, headers=None, **kw):
                if method == 'PUT':
                    puts.append(body)
                    raise error
                return original(conn, method, url, body=body, headers=headers or {}, **kw)

            with self.subTest(reason=reason), patch.object(control.http.client.HTTPConnection, 'request', flaky):
                self.requests.clear()
                rc, out, err = self.live('off', f'{n}.jsonl')
                self.assertEqual(rc, 1)
                self.assertEqual(len(puts), 1)
                self.assertEqual(self.methods(), ['POST', 'POST', 'POST'])
                self.assertIn(f'PUT: NOT accepted ({reason}; no retry); physical state uncertain', out)
                self.assert_no_secrets(out, err)

    def test_readback_mismatch_changed_or_unreadable_is_not_confirmed(self):
        self.server()
        cases = (
            ('device ignored PUT', False, [], 'MISMATCH vs target 0'),
            ('voltage changed', True, [config_reply(), config_reply(0), config_reply(0, vol=120)], 'CHANGED'),
            ('3 s unreadable', True, [config_reply(), (500, b''), config_reply(0)], 'Readback 3 s: unreadable (HTTP 500'),
            ('10 s ambiguous', True, [config_reply(), config_reply(0), config_reply(0, freq='61')], 'Readback 10 s: unreadable'),
            ('10 s reverted', True, [config_reply(), config_reply(0), config_reply(1)], 'Readback 10 s: cfgAcEnabled=1 MISMATCH'),
            # A device that applied the KEEP values literally must never count as confirmed.
            ('keep values applied literally', True,
             [config_reply(), config_reply(0, xboost=255, vol=-1, freq=255),
              config_reply(0, xboost=255, vol=-1, freq=255)], 'Readback 10 s: unreadable'),
            ('xboost cleared', True, [config_reply(), config_reply(0, xboost=0), config_reply(0, xboost=0)], 'CHANGED'),
        )
        for n, (label, apply_put, replies, expected) in enumerate(cases):
            with self.subTest(label):
                self.requests.clear()
                self.ac = {EN: 1, XB: 1, VOL: 117, FREQ: 61}
                self.apply_put = apply_put
                self.read_replies[:] = replies
                rc, out, _ = self.live('off', f'{n}.jsonl')
                self.assertEqual(rc, 1, out)
                self.assertEqual(self.methods(), ['POST', 'PUT', 'POST', 'POST'])
                self.assertIn(expected, out)
                self.assertIn('NOT CONFIRMED', out)
                self.assertIs(self.events(f'{n}.jsonl')[-1]['ok'], False)

    def test_slow_device_3s_mismatch_then_10s_match(self):
        self.server()
        self.apply_put = False
        self.read_replies[:] = [config_reply(1), config_reply(1), config_reply(0)]
        rc, out, _ = self.live('off')
        self.assertEqual(rc, 0, out)
        self.assertIn('Readback 3 s: cfgAcEnabled=1 MISMATCH vs target 0', out)
        self.assertIn('Readback 10 s: cfgAcEnabled=0 matches target 0', out)

    def test_interrupt_reports_state_and_never_retries(self):
        self.server()
        # Ctrl-C during the 3 s readback wait: PUT was attempted, so the state is uncertain.
        with patch.object(control, '_sleep', side_effect=KeyboardInterrupt):
            rc, out, err = self.live('off', 'after.jsonl')
        self.assertEqual(rc, 1)
        self.assertEqual(self.methods(), ['POST', 'PUT'])
        self.assertIn('Interrupted after the PUT attempt; physical state uncertain', err)
        self.assertEqual(self.events('after.jsonl')[-1]['event'], 'interrupted')
        self.assertIs(self.events('after.jsonl')[-1]['after_put_attempt'], True)
        # Ctrl-C before the PUT: refused, no command.
        self.requests.clear()
        self.ac[EN] = 1
        with patch.object(control, 'print_plan', side_effect=KeyboardInterrupt):
            rc, out, err = self.live('off', 'before.jsonl')
        self.assertEqual(rc, 2)
        self.assertEqual(self.methods(), ['POST'])
        self.assertIn('interrupted; no command sent', err)
        self.assertIs(self.events('before.jsonl')[-1]['after_put_attempt'], False)
        self.assert_no_secrets(out, err)

    def test_read_current_dry_run_one_post_no_put(self):
        self.server()
        self.ac = {EN: 0, XB: 0, VOL: 230, FREQ: 50}
        rc, out, err = self.invoke('on', '--read-current', '--journal', str(self.journals / 'r.jsonl'))
        self.assertEqual((rc, err), (0, ''))
        self.assertEqual(self.methods(), ['POST'])
        self.assertIn('  body: {"id":<UTC milliseconds>,"version":"1.0","sn":"***","moduleType":5,'
                      '"operateType":"acOutCfg","params":{"enabled":1,"xboost":255,"out_voltage":-1,"out_freq":255}}', out)
        self.assertIn('one signed read only; no command sent', out)
        self.assertEqual([e['event'] for e in self.events('r.jsonl')], ['start', 'current', 'end'])
        self.assert_no_secrets(out, err)

    def test_secret_and_signature_echoes_redacted_everywhere(self):
        self.server()

        def echo(request):
            sign = request['headers']['sign']
            return 200, json.dumps({'code': '0', 'message': [ACCESS, SECRET, SERIAL, sign],
                                    'data': {EN: self.ac[EN], XB: 1, VOL: 117, FREQ: 61}}).encode()

        def put_echo(request):
            self.ac[EN] = 0
            return 200, json.dumps({'code': '0', 'message': [ACCESS, SECRET, SERIAL, request['headers']['sign']]}).encode()

        self.read_replies[:] = [echo, echo, echo]
        self.put_reply = put_echo
        rc, out, err = self.live('off')
        self.assertEqual(rc, 0, out)
        self.assertIn('***', (self.journals / 'j.jsonl').read_text())
        self.assert_no_secrets(out, err)

    def test_proxy_environment_ignored(self):
        self.server()
        with patch.dict(os.environ, {'http_proxy': 'http://example.invalid:9',
                                     'https_proxy': 'http://example.invalid:9'}):
            rc, out, _ = self.live('off')
        self.assertEqual(rc, 0, out)
        self.assertEqual(len(self.requests), 4)

    def test_real_host_uses_https_443_timeout_10_and_closes(self):
        with patch.object(control.http.client, 'HTTPSConnection') as connection:
            connection.return_value.request.side_effect = OSError(SECRET)
            rc, out, err = self.live('off')
        self.assertEqual(rc, 2)
        connection.assert_called_once_with('api-a.ecoflow.com', 443, timeout=10)
        self.assertEqual(connection.return_value.close.call_count, 1)
        self.assertIn('connection/TLS/read error', out)
        self.assertNotIn(SECRET, out + err)

    def test_loopback_connections_use_timeout_10(self):
        self.server()
        with patch.object(control.http.client, 'HTTPConnection', wraps=control.http.client.HTTPConnection) as made:
            self.assertEqual(self.live('off')[0], 0)
        self.assertEqual(made.call_count, 4)
        for call in made.call_args_list:
            self.assertEqual(call.args[0], '127.0.0.1')
            self.assertEqual(call.kwargs['timeout'], 10)


if __name__ == '__main__':
    unittest.main()
