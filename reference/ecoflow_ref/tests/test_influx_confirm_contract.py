"""SIMULATED step 13 acceptance contract, using only a loopback fake HTTP server.

Missing writer skips; a broken import or missing API fails. No live database,
credentials or stack is needed. A timeout has status None (no HTTP response).
"""

import importlib.util
import json
import queue
import sys
import threading
import unittest
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from urllib.parse import parse_qs, urlsplit

_PACKAGE_PARENT = str(Path(__file__).resolve().parents[2])  # .../vpp-c2c
if _PACKAGE_PARENT not in sys.path:
    sys.path.insert(0, _PACKAGE_PARENT)

_WRITER_PRESENT = importlib.util.find_spec("ecoflow_ref.influx_writer") is not None
if _WRITER_PRESENT:
    from ecoflow_ref.influx_writer import InfluxWriter

SKIP_REASON = "influx_writer.py not written yet (step 13)"
SAMPLE_ID = "simulated:00000000-0000-4000-8000-000000000001"
OTHER_ID = "simulated:00000000-0000-4000-8000-000000000002"
RECEIVED = "2026-11-14T12:00:00Z"
BUCKET = "ecoflow_simulated"
# Synthetic sentinel, never a credential read from run/secrets.
TOKEN = "fake-step12-token"
LINE = ('ecoflow_station,label=SIMULATED,model=DELTA\\ 2,sample_id=' + SAMPLE_ID
        + ',source=simulated,station_id=sim-delta2-01 '
        + 'schema_version=1i,station_input_w=500.0,station_input_w_status="fresh" 1794657600')
CSV_HEADER = ('#datatype,string,long,string,string,string\n'
              '#group,false,false,true,true,false\n'
              '#default,_result,,,,\n'
              ',result,table,_field,_value,sample_id\n')


class FakeHandler(BaseHTTPRequestHandler):
    def log_message(self, *args):
        pass

    def do_POST(self):
        body = self.rfile.read(int(self.headers.get("Content-Length", "0")))
        self.server.requests.put((self.command, self.path, self.headers, body))
        if self.server.hold_response:
            self.server.release.wait(2)
        response = self.server.response_body
        self.send_response(self.server.response_status)
        self.send_header("Content-Type", "application/csv")
        self.send_header("Content-Length", str(len(response)))
        self.end_headers()
        try:
            self.wfile.write(response)
        except (BrokenPipeError, ConnectionResetError):
            pass  # Expected when the timeout test closes its client socket.


@unittest.skipUnless(_WRITER_PRESENT, SKIP_REASON)
class InfluxConfirmContractTests(unittest.TestCase):
    def setUp(self):
        self.server = ThreadingHTTPServer(("127.0.0.1", 0), FakeHandler)
        self.server.requests = queue.Queue()
        self.server.release = threading.Event()
        self.server.hold_response = False
        self.server.response_status = 204
        self.server.response_body = b""
        self.thread = threading.Thread(target=self.server.serve_forever,
                                       kwargs={"poll_interval": 0.01}, daemon=True)
        self.thread.start()
        self.addCleanup(self.close_server)
        self.url = f"http://127.0.0.1:{self.server.server_port}"
        self.writer = InfluxWriter(url=self.url, org="vpp test", token=TOKEN, timeout_s=0.2)

    def close_server(self):
        self.server.release.set()
        self.server.shutdown()
        self.server.server_close()
        self.thread.join(timeout=2)

    def respond(self, body, status=200):
        self.server.response_status = status
        self.server.response_body = body.encode("utf-8")

    def request(self, endpoint):
        method, path, headers, body = self.server.requests.get(timeout=1)
        self.assertEqual(method, "POST")
        parsed = urlsplit(path)
        self.assertEqual(parsed.path, endpoint)
        self.assertEqual(headers["Authorization"], "Token " + TOKEN)
        return parse_qs(parsed.query), headers, body

    def test_write_exact_request_and_204(self):
        result = self.writer.write(BUCKET, LINE)
        self.assertIs(result.ok, True)
        self.assertEqual(result.status, 204)
        self.assertNotIn(TOKEN, result.detail)
        params, _, body = self.request("/api/v2/write")
        self.assertEqual(params, {"org": ["vpp test"], "bucket": [BUCKET], "precision": ["s"]})
        self.assertEqual(body, LINE.encode("utf-8"))

    def test_write_http_errors_redact_echoed_token(self):
        for status in (400, 401, 500):
            with self.subTest(status=status):
                self.respond("server echoed Authorization: Token " + TOKEN, status)
                result = self.writer.write(BUCKET, LINE)
                self.assertIs(result.ok, False)
                self.assertEqual(result.status, status)
                self.assertIsInstance(result.detail, str)
                self.assertNotIn(TOKEN, result.detail)

    def test_write_timeout_returns_failure_without_exception(self):
        self.server.hold_response = True
        result = self.writer.write(BUCKET, LINE)
        self.assertIs(result.ok, False)
        self.assertIsNone(result.status)
        self.assertIsInstance(result.detail, str)
        self.assertNotIn(TOKEN, result.detail)
        self.request("/api/v2/write")

    def test_confirm_matching_row_and_query_contract(self):
        self.respond(CSV_HEADER + ',,0,station_input_w_status,fresh,' + SAMPLE_ID + '\n')
        self.assertIs(self.writer.confirm(BUCKET, SAMPLE_ID, RECEIVED), True)
        params, headers, body = self.request("/api/v2/query")
        self.assertEqual(params, {"org": ["vpp test"]})
        self.assertEqual(headers["Accept"], "application/csv")
        self.assertIn("application/json", headers["Content-Type"])
        payload = json.loads(body)
        self.assertEqual(payload["type"], "flux")
        flux = payload["query"]
        for value in (BUCKET, "ecoflow_station", "sample_id", SAMPLE_ID,
                      "2026-11-14T11:59:59Z", "2026-11-14T12:00:01Z"):
            self.assertIn(value, flux)
        self.assertRegex(flux, r'limit\(\s*n\s*:\s*1\s*\)\s*$')

    def test_confirm_requires_exact_sample_id_in_data_row(self):
        cases = ["", CSV_HEADER, "# comment " + SAMPLE_ID + "\n" + CSV_HEADER,
                 CSV_HEADER + ',,0,station_input_w_status,fresh,' + OTHER_ID + '\n',
                 CSV_HEADER + ',,0,station_input_w_status,fresh,' + SAMPLE_ID + '-suffix\n',
                 CSV_HEADER + ',,0,station_input_w_status,' + SAMPLE_ID + ',' + OTHER_ID + '\n',
                 'sample_id\n', 'error,reference\nquery failed,123\n']
        for body in cases:
            with self.subTest(body=body):
                self.respond(body)
                self.assertIs(self.writer.confirm(BUCKET, SAMPLE_ID, RECEIVED), False)
        self.respond(CSV_HEADER + ',,0,station_input_w_status,fresh,' + SAMPLE_ID + '\n', 500)
        self.assertIs(self.writer.confirm(BUCKET, SAMPLE_ID, RECEIVED), False)

    def test_count_samples_parses_count_and_query(self):
        for count in (0, 7):
            with self.subTest(count=count):
                self.respond('#datatype,string,long,long\n#group,false,false,false\n'
                             '#default,_result,,\n,result,table,_value\n,,0,' + str(count) + '\n')
                result = self.writer.count_samples(BUCKET, RECEIVED, "2026-11-14T13:00:00Z")
                self.assertIs(type(result), int)
                self.assertEqual(result, count)
                params, headers, body = self.request("/api/v2/query")
                self.assertEqual(params, {"org": ["vpp test"]})
                self.assertEqual(headers["Accept"], "application/csv")
                payload = json.loads(body)
                self.assertEqual(payload["type"], "flux")
                for value in (BUCKET, "station_input_w_status", "sample_id", "distinct",
                              "count", RECEIVED, "2026-11-14T13:00:00Z"):
                    self.assertIn(value, payload["query"])

    def test_count_samples_returns_none_on_errors(self):
        for status, body in ((500, "error"), (401, "unauthorized"), (200, ""),
                             (200, ',result,table,_value\n,,0,not-a-count\n'),
                             (200, 'error,reference\nfailed,123\n')):
            with self.subTest(status=status, body=body):
                self.respond(body, status)
                self.assertIsNone(self.writer.count_samples(BUCKET, RECEIVED, RECEIVED))

    def test_query_timeouts_are_false_or_none(self):
        self.server.hold_response = True
        self.assertIs(self.writer.confirm(BUCKET, SAMPLE_ID, RECEIVED), False)
        self.assertIsNone(self.writer.count_samples(BUCKET, RECEIVED, RECEIVED))

    def test_refuses_non_loopback_and_https_urls(self):
        for url in ("http://192.0.2.1:18086", "http://example.invalid:18086",
                    "http://0.0.0.0:18086", "https://127.0.0.1:18086",
                    "https://localhost:18086", "https://[::1]:18086"):
            with self.subTest(url=url), self.assertRaises(ValueError):
                InfluxWriter(url=url, org="vpp", token=TOKEN, timeout_s=0.2)


if __name__ == "__main__":
    unittest.main()
