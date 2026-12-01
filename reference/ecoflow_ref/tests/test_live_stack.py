"""Live checks of the private local stack (step 13). SIMULATED self-test data only.

Skips unless ECOFLOW_REF_STACK=1. Start the stack first:
    reference/ecoflow_ref/local_stack/stack.sh start
    ECOFLOW_REF_STACK=1 python3 -m unittest discover -s reference/ecoflow_ref/tests

Loopback only (environment proxies are ignored). Secrets are read from
RUN_DIR/secrets and never printed. The self-test point goes to bucket
ecoflow_simulated as measurement ecoflow_selftest, never ecoflow_station, and its
sample_id prefix "selftest:" can never pass the contract's sample_id rule.
MQTT uses the G2 mosquitto_pub/mosquitto_sub clients, so paho is not needed.
"""

import base64
from datetime import datetime, timezone
import json
import os
from pathlib import Path
import shutil
import subprocess
import sys
import time
import unittest
import urllib.error
import urllib.request
import uuid

_PACKAGE_PARENT = str(Path(__file__).resolve().parents[2])  # .../vpp-c2c
if _PACKAGE_PARENT not in sys.path:
    sys.path.insert(0, _PACKAGE_PARENT)

from ecoflow_ref.influx_writer import (  # noqa: E402
    InfluxWriter, load_local_config, writer_from_config)
from ecoflow_ref.normalizer import format_utc  # noqa: E402

LIVE = os.environ.get("ECOFLOW_REF_STACK") == "1"
SKIP_REASON = "live stack checks need ECOFLOW_REF_STACK=1 and stack.sh start"
WORK_DIR = Path(__file__).resolve().parents[3]
RUN_DIR = Path(os.environ.get("RUN_DIR") or WORK_DIR / "run").resolve()
PORTS = {"mosquitto": 18831, "influxd": 18086, "grafana": 13000}
INFLUX = "http://127.0.0.1:18086"
GRAFANA = "http://127.0.0.1:13000"
BUCKET = "ecoflow_simulated"
SELFTEST_MEASUREMENT = "ecoflow_selftest"
TOPIC = "ecoflow_ref/selftest"
SIMULATED_LINE = "SIMULATED - offline reference build, not a real device run."
_OPENER = urllib.request.build_opener(urllib.request.ProxyHandler({}))


def _get_json(url, headers=None):
    request = urllib.request.Request(url)
    for key, value in (headers or {}).items():
        request.add_header(key, value)
    try:
        with _OPENER.open(request, timeout=5) as response:
            return response.status, json.loads(response.read())
    except urllib.error.HTTPError as error:
        error.close()
        return error.code, None


def _client(name):
    found = shutil.which(name) or shutil.which(name, path="/usr/bin:/usr/sbin:/usr/local/bin")
    if found is None:
        raise unittest.SkipTest(f"{name} not installed (gate G2)")
    return found


def _listeners(port):
    """Local addresses of LISTEN sockets on <port> from /proc/net/tcp{,6}."""
    found = []
    for table in ("/proc/net/tcp", "/proc/net/tcp6"):
        try:
            lines = Path(table).read_text().splitlines()[1:]
        except OSError:
            continue
        for line in lines:
            fields = line.split()
            local, state = fields[1], fields[3]
            address, port_hex = local.rsplit(":", 1)
            if state == "0A" and int(port_hex, 16) == port:
                found.append((table, address))
    return found


def _selftest_line(sample_id, epoch_s):
    return (f"{SELFTEST_MEASUREMENT},label=SIMULATED,sample_id={sample_id},source=simulated "
            f'note="{SIMULATED_LINE}",selftest=1i,station_input_w_status="selftest" {epoch_s}')


@unittest.skipUnless(LIVE, SKIP_REASON)
class LiveStackTests(unittest.TestCase):

    def test_ports_listen_on_loopback_only(self):
        for name, port in PORTS.items():
            with self.subTest(service=name, port=port):
                found = _listeners(port)
                self.assertTrue(found, f"{name} is not listening on {port}")
                # 0100007F is 127.0.0.1 in /proc/net/tcp byte order; no IPv6 listener allowed.
                self.assertEqual(found, [("/proc/net/tcp", "0100007F")] * len(found))

    def test_influxdb_health(self):
        status, body = _get_json(INFLUX + "/health")
        self.assertEqual(status, 200)
        self.assertEqual(body.get("status"), "pass")

    def test_grafana_health(self):
        status, body = _get_json(GRAFANA + "/api/health")
        self.assertEqual(status, 200)
        self.assertEqual(body.get("database"), "ok")

    def test_grafana_influx_datasource_provisioned_and_working(self):
        password = (RUN_DIR / "secrets" / "grafana_admin_password").read_text().strip()
        auth = {"Authorization": "Basic " + base64.b64encode(
            ("admin:" + password).encode()).decode()}
        status, body = _get_json(GRAFANA + "/api/datasources/uid/ecoflow-ref-influx", auth)
        self.assertEqual(status, 200)
        self.assertEqual((body["type"], body["url"]), ("influxdb", INFLUX))
        self.assertEqual(body["jsonData"]["version"], "Flux")
        self.assertEqual(body["jsonData"]["organization"], "vpp")
        self.assertEqual(body["jsonData"]["defaultBucket"], BUCKET)
        status, health = _get_json(GRAFANA + "/api/datasources/uid/ecoflow-ref-influx/health", auth)
        self.assertEqual(status, 200)
        self.assertEqual(health.get("status"), "OK")

    def test_mosquitto_pub_sub_round_trip(self):
        sub_bin, pub_bin = _client("mosquitto_sub"), _client("mosquitto_pub")
        nonce = uuid.uuid4().hex
        payload = f"SIMULATED selftest {nonce}"
        common = ["-h", "127.0.0.1", "-p", str(PORTS["mosquitto"]), "-t", TOPIC, "-q", "1"]
        sub = subprocess.Popen([sub_bin, *common, "-C", "1", "-W", "15",
                                "-i", "ecoflow-ref-selftest-sub-" + nonce[:8]],
                               stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True)
        try:
            deadline = time.monotonic() + 10
            # Publish until the subscriber has its subscription and exits after one message.
            while sub.poll() is None and time.monotonic() < deadline:
                subprocess.run([pub_bin, *common, "-m", payload,
                                "-i", "ecoflow-ref-selftest-pub-" + nonce[:8]],
                               check=True, capture_output=True, timeout=5)
                try:
                    sub.wait(timeout=0.3)
                except subprocess.TimeoutExpired:
                    pass
            out, err = sub.communicate(timeout=5)
        finally:
            if sub.poll() is None:
                sub.kill()
                sub.communicate()
        self.assertEqual(sub.returncode, 0, err)
        self.assertEqual(out.strip(), payload)

    def test_selftest_point_written_and_confirmed(self):
        config = load_local_config(RUN_DIR)
        self.assertEqual((config["org"], config["bucket"]), ("vpp", BUCKET))
        writer = writer_from_config(config)
        moment = datetime.now(timezone.utc).replace(microsecond=0)
        received_at = format_utc(moment)
        epoch_s = int(moment.timestamp())
        ids = ["selftest:" + str(uuid.uuid4()) for _ in range(2)]
        # Two distinct ids plus one rewrite of the first: distinct count must be 2.
        lines = "\n".join(_selftest_line(sid, epoch_s) for sid in ids + ids[:1])
        result = writer.write(BUCKET, lines)
        self.assertTrue(result.ok, f"write failed: status {result.status}")
        self.assertEqual(result.status, 204)
        confirmed = False
        for _ in range(10):
            confirmed = writer.confirm(BUCKET, ids[0], received_at, measurement=SELFTEST_MEASUREMENT)
            if confirmed:
                break
            time.sleep(0.3)
        self.assertTrue(confirmed, "self-test point not found by confirm()")
        # Never in ecoflow_station: the default measurement does not find it.
        self.assertFalse(writer.confirm(BUCKET, ids[0], received_at))
        stop = format_utc(datetime.fromtimestamp(epoch_s + 1, timezone.utc))
        self.assertEqual(writer.count_samples(BUCKET, received_at, stop,
                                              measurement=SELFTEST_MEASUREMENT), 2)

    def test_write_with_wrong_token_is_refused(self):
        writer = InfluxWriter(token="not-the-local-token-" + uuid.uuid4().hex, timeout_s=5)
        result = writer.write(BUCKET, _selftest_line("selftest:" + str(uuid.uuid4()), int(time.time())))
        self.assertFalse(result.ok)
        self.assertEqual(result.status, 401)
        self.assertNotIn("not-the-local-token-", result.detail)


if __name__ == "__main__":
    unittest.main()
