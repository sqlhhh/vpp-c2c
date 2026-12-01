"""SIMULATED replies only: fake HTTP server binds 127.0.0.1; temp HOME.

No EcoFlow call. Signature oracle implements HMAC pads using hashlib directly,
independently of production hmac.new and its canonical-string construction.
"""
import contextlib
import hashlib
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
from urllib.parse import parse_qs, urlsplit

_PACKAGE_PARENT = str(Path(__file__).resolve().parents[2])  # .../vpp-c2c
if _PACKAGE_PARENT not in sys.path:
    sys.path.insert(0, _PACKAGE_PARENT)

from ecoflow_ref import first_contact as fc

ACCESS = 'TEST-access-8cf2'
SECRET = 'TEST-secret-44e1'
SERIAL = 'SIMULATED-DELTA2'


def independent_hmac(message, key=SECRET):
    key_bytes = key.encode()
    if len(key_bytes) > 64:
        key_bytes = hashlib.sha256(key_bytes).digest()
    block = key_bytes.ljust(64, b'\x00')
    inner = bytes(b ^ 0x36 for b in block)
    outer = bytes(b ^ 0x5c for b in block)
    return hashlib.sha256(outer + hashlib.sha256(inner + message.encode()).digest()).hexdigest()


class FirstContactTests(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.home = Path(self.temp.name)
        home_patch = patch.dict(os.environ, {'HOME': str(self.home)})
        home_patch.start()
        self.addCleanup(home_patch.stop)
        self.envfile = self.home / '.config/vpp/ecoflow.env'
        self.envfile.parent.mkdir(parents=True)
        self.write_env()
        self.requests = []
        self.replies = {}

    def write_env(self, host='api-a.ecoflow.com'):
        self.envfile.write_text(f'ECOFLOW_ACCESS_KEY={ACCESS}\nECOFLOW_SECRET_KEY={SECRET}\nECOFLOW_SN={SERIAL}\nECOFLOW_API_HOST={host}\n')
        self.envfile.chmod(0o600)

    def server(self):
        owner = self

        class Handler(BaseHTTPRequestHandler):
            def do_GET(self):
                owner.requests.append((self.path, dict(self.headers)))
                parsed = urlsplit(self.path)
                default = {'code': '0', 'data': ([{'sn': SERIAL, 'online': 1}]
                           if parsed.path == fc.LIST_PATH else
                           {'pd.wattsInSum': 0, 'pd.wattsOutSum': 58, 'inv.inputWatts': 0,
                            'inv.outputWatts': 57, 'extra': 7})}
                response = owner.replies.get(parsed.path, (200, json.dumps(default).encode()))
                if callable(response):
                    response = response(self)
                code, body = response
                self.send_response(code)
                if code == 302:
                    self.send_header('Location', 'https://example.invalid/never-contact')
                self.send_header('Content-Length', str(len(body)))
                self.end_headers()
                self.wfile.write(body)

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
            rc = fc.main(list(args))
        return rc, stdout.getvalue(), stderr.getvalue()

    def saved(self):
        return list((self.home / 'vpp_private/first_contact').glob('*/*.json'))

    def test_signature_known_answer(self):
        cfg = fc.load_config()
        for path, params, prefix in ((fc.LIST_PATH, {}, ''),
                                    (fc.QUOTA_PATH, {'sn': SERIAL}, 'sn=SIMULATED-DELTA2&')):
            with self.subTest(path=path):
                expected = independent_hmac(prefix + 'accessKey=TEST-access-8cf2&nonce=123456&timestamp=1795435200000')
                headers = fc.signed_headers(cfg, path, params, nonce=123456, timestamp=1795435200000)
                self.assertEqual(headers['sign'], expected)
                self.assertEqual(headers['nonce'], '123456')
                self.assertEqual(headers['timestamp'], '1795435200000')

    def test_allowlist_refuses_every_other_path_query_or_method(self):
        cfg = fc.load_config()
        for path, params, method in (
                ('/iot-open/sign/device/quota', {'sn': SERIAL}, 'PUT'),
                ('/iot-open/sign/certification', {}, 'GET'),
                (fc.LIST_PATH + '?sn=x', {}, 'GET'),
                (fc.LIST_PATH, {'sn': SERIAL}, 'GET'),
                (fc.QUOTA_PATH, {}, 'GET'),
                (fc.QUOTA_PATH, {'sn': 'another'}, 'GET'),
                (fc.QUOTA_PATH, {'sn': SERIAL, 'extra': '1'}, 'GET'),
                (fc.LIST_PATH, {}, 'POST')):
            with self.subTest(path=path, params=params, method=method):
                with self.assertRaises(fc.ProbeError):
                    fc.allow_read(cfg, path, params, method)
        with patch('socket.create_connection', side_effect=AssertionError('must not connect')):
            with self.assertRaises(fc.ProbeError):
                fc.read_once(cfg, '/refused', {}, self.home, 'bad.json', fc.Redactor(cfg))

    def test_missing_env_refused(self):
        self.envfile.unlink()
        self.assertEqual(self.invoke('--dry-run')[0], 2)

    def test_wrong_env_permissions_refused(self):
        for mode in (0o644, 0o640, 0o400, 0o700, 0o660):
            with self.subTest(mode=oct(mode)):
                self.envfile.chmod(mode)
                rc, _, err = self.invoke('--dry-run')
                self.assertEqual(rc, 2)
                self.assertIn('mode 600', err)

    def test_symlink_env_refused(self):
        target = self.home / 'target'
        self.envfile.rename(target)
        self.envfile.symlink_to(target)
        self.assertEqual(self.invoke('--dry-run')[0], 2)

    def test_env_default_host_and_optional_quotes(self):
        self.envfile.write_text(f'# comment\nECOFLOW_ACCESS_KEY="{ACCESS}"\nECOFLOW_SECRET_KEY={SECRET}\nECOFLOW_SN={SERIAL}\n')
        self.assertEqual(fc.load_config().host, 'api-a.ecoflow.com')
        self.assertEqual(fc.load_config().access, ACCESS)

    def test_blank_host_line_uses_default_but_other_blanks_refused(self):
        # The MONDAY_FIRST_CONTACT.md template shows ECOFLOW_API_HOST= blank.
        self.write_env(host='')
        self.assertEqual(fc.load_config().host, 'api-a.ecoflow.com')
        self.assertEqual(self.invoke('--dry-run')[0], 0)
        self.envfile.write_text(f'ECOFLOW_ACCESS_KEY={ACCESS}\nECOFLOW_SECRET_KEY=\nECOFLOW_SN={SERIAL}\n')
        rc, out, err = self.invoke('--dry-run')
        self.assertEqual(rc, 2)
        self.assertNotIn(ACCESS, out + err)

    def test_bad_env_entries_are_not_echoed(self):
        for content in (f'BAD_{SECRET}=value\n', f'ECOFLOW_ACCESS_KEY={ACCESS}\n',
                        f'ECOFLOW_SECRET_KEY={SECRET}\nECOFLOW_SECRET_KEY={SECRET}\n'):
            self.envfile.write_text(content)
            rc, out, err = self.invoke('--dry-run')
            self.assertEqual(rc, 2)
            self.assertNotIn(SECRET, out + err)
            self.assertNotIn(ACCESS, out + err)

    def test_external_host_or_url_refused(self):
        for host in ('example.invalid', 'https://api-a.ecoflow.com', 'api-a.ecoflow.com/evil',
                     '127.0.0.2:80', '127.0.0.1:0', '127.0.0.1:65536', 'localhost:80'):
            self.write_env(host)
            with patch('socket.create_connection', side_effect=AssertionError('must not connect')):
                self.assertEqual(self.invoke()[0], 2)

    def test_dry_run_opens_no_socket_and_writes_nothing(self):
        with patch('socket.socket', side_effect=AssertionError('socket opened')), \
                patch('socket.getaddrinfo', side_effect=AssertionError('DNS lookup')):
            rc, out, err = self.invoke('--dry-run')
        self.assertEqual(rc, 0)
        self.assertEqual(err, '')
        self.assertEqual(out.count('GET https://'), 2)
        self.assertIn('sign=***', out)
        for value in (ACCESS, SECRET, SERIAL):
            self.assertNotIn(value, out)
        self.assertFalse((self.home / 'vpp_private').exists())

    def test_success_real_http_signature_summary_and_private_modes(self):
        self.server()
        with patch.dict(os.environ, {'http_proxy': 'http://example.invalid:9',
                                     'https_proxy': 'http://example.invalid:9'}):
            rc, out, err = self.invoke()
        self.assertEqual((rc, err), (0, ''))
        self.assertIn('Device online: yes', out)
        for key, value in zip(fc.MAPPED_KEYS, (0, 58, 0, 57)):
            self.assertIn(f'{key}: present, value={value}', out)
        self.assertIn('Other quota keys: 1', out)
        self.assertEqual(len(self.requests), 2)
        for target, headers in self.requests:
            query = parse_qs(urlsplit(target).query)
            prefix = f'sn={SERIAL}&' if query else ''
            expected = independent_hmac(prefix + f'accessKey={ACCESS}&nonce={headers["nonce"]}&timestamp={headers["timestamp"]}')
            self.assertEqual(headers['sign'], expected)
            self.assertNotIn(expected, out + err)
        self.assertEqual(len(self.saved()), 2)
        for path in self.saved():
            self.assertEqual(stat.S_IMODE(path.stat().st_mode), 0o600)
            for directory in (path.parent, path.parent.parent, path.parent.parent.parent):
                self.assertEqual(stat.S_IMODE(directory.stat().st_mode), 0o700)
            self.assertIsInstance(json.loads(path.read_bytes()), dict)

    def test_offline_missing_null_and_other_count(self):
        self.server()
        self.replies[fc.LIST_PATH] = (200, json.dumps({'code': 0, 'data': [{'sn': SERIAL, 'online': 0}]}).encode())
        self.replies[fc.QUOTA_PATH] = (200, b'{"code":0,"data":{"inv.outputWatts":null,"other1":1,"other2":2}}')
        rc, out, _ = self.invoke()
        self.assertEqual(rc, 0)
        self.assertIn('Device online: no', out)
        self.assertIn('pd.wattsInSum: missing', out)
        self.assertIn('inv.outputWatts: present, value=null', out)
        self.assertIn('Other quota keys: 2', out)

    def test_credential_and_signature_echoes_redacted_everywhere(self):
        self.server()
        def echoed(handler):
            sign = handler.headers['sign']
            return 200, json.dumps({'code': 0, 'data': {'inv.outputWatts': ACCESS,
                                  'echo': [ACCESS, SECRET, sign], SECRET: 'hidden'}}).encode()
        self.replies[fc.LIST_PATH] = echoed
        self.replies[fc.QUOTA_PATH] = echoed
        _, out, err = self.invoke()
        material = (out + err).encode() + b''.join(path.read_bytes() for path in self.saved())
        for value in (ACCESS, SECRET, *(h['sign'] for _, h in self.requests)):
            self.assertNotIn(value.encode(), material)
        self.assertIn(b'***', material)

    def test_raw_reply_bytes_preserved_except_redaction(self):
        self.server()
        raw = b' { "code" : 0, "data" : {} }\n'
        self.replies[fc.QUOTA_PATH] = (200, raw)
        self.invoke()
        quota = next(p for p in self.saved() if p.name == 'quota_all.json')
        self.assertEqual(quota.read_bytes(), raw)

    def test_http_errors_redirects_and_api_errors_one_try_each(self):
        self.server()
        for status, raw, expected in (
                (401, (ACCESS + SECRET).encode(), 'HTTP 401'),
                (503, b'error', 'HTTP 503'), (302, b'redirect', 'HTTP 302'),
                (200, json.dumps({'code': 'AUTH_FAILED', 'message': SECRET}).encode(), 'API error code "AUTH_FAILED"'),
                (200, b'not-json', 'invalid JSON'), (200, b'{}', 'missing code')):
            self.requests.clear()
            self.replies[fc.LIST_PATH] = (status, raw)
            rc, out, err = self.invoke()
            self.assertEqual(rc, 1)
            self.assertIn(expected, out)
            self.assertIn('Device online: unknown', out)
            self.assertEqual(len(self.requests), 2)
            self.assertNotIn(SECRET, out + err)
            self.assertNotIn(ACCESS, out + err)

    def test_api_code_echo_is_redacted(self):
        self.server()
        self.replies[fc.QUOTA_PATH] = (200, json.dumps({'code': SECRET}).encode())
        rc, out, err = self.invoke()
        self.assertEqual(rc, 1)
        self.assertNotIn(SECRET, out + err)
        self.assertIn('API error code "***"', out)

    def test_timeouts_and_connection_errors_no_retry(self):
        for error, expected in ((socket.timeout(SECRET), 'timeout after 10 s'),
                                (OSError(SECRET), 'connection/TLS/read')):
            with patch.object(fc.http.client.HTTPSConnection, 'request', side_effect=error) as request:
                rc, out, err = self.invoke()
            self.assertEqual(rc, 1)
            self.assertEqual(request.call_count, 2)
            self.assertIn(expected, out)
            self.assertNotIn(SECRET, out + err)
            self.assertIn('Other quota keys: unknown', out)

    def test_timeout_argument_is_ten_seconds(self):
        with patch.object(fc.http.client, 'HTTPSConnection') as connection:
            connection.return_value.request.side_effect = OSError()
            self.invoke()
        self.assertEqual(connection.call_count, 2)
        for call in connection.call_args_list:
            self.assertEqual(call.kwargs['timeout'], 10)
        self.assertEqual(connection.return_value.close.call_count, 2)

    def test_storage_inside_git_or_symlink_refused_before_connection(self):
        for git_marker in (self.home / '.git',):
            git_marker.write_text('gitdir: simulated\n')
            with patch('socket.socket', side_effect=AssertionError('must not connect')):
                self.assertEqual(self.invoke()[0], 2)
            git_marker.unlink()
        outside = self.home / 'outside'
        outside.mkdir()
        (self.home / 'vpp_private').symlink_to(outside, target_is_directory=True)
        self.assertEqual(self.invoke()[0], 2)
        self.assertEqual(list(outside.iterdir()), [])


if __name__ == '__main__':
    unittest.main()
