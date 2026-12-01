"""One-time local onboarding of the private InfluxDB 2 (STEPS_7_PLUS.md section 3.8).

Standard library only. Loopback only (environment proxies ignored). Run by
``stack.sh start`` after influxd answers /health:

    python3 -I influx_setup.py --run-dir <abs RUN_DIR> [--url http://127.0.0.1:18086]

First run: org ``vpp``, bucket ``ecoflow_simulated`` with 30-day retention, a
random password and token from ``secrets``. They are saved to
``<run-dir>/secrets/influx.json`` (mode 600) and never printed or logged.
First and later runs ensure ecoflow_real exists with the same 30-day retention.
Existing credentials and simulated data are kept. Exit codes: 0 ok, 1 error, 2 inconsistent state
(needs ``stack.sh reset``). Real and simulated data use separate buckets.
"""

import argparse
import json
import os
from pathlib import Path
import secrets
import sys
import time
import urllib.error
import urllib.parse
import urllib.request

ORG = "vpp"
BUCKET = "ecoflow_simulated"
RETENTION_S = 30 * 24 * 3600
USERNAME = "vpp-admin"
LOOPBACK_HOSTS = ("127.0.0.1", "localhost", "::1")

_OPENER = urllib.request.build_opener(urllib.request.ProxyHandler({}))


def _check_url(url):
    parts = urllib.parse.urlsplit(url)
    if parts.scheme != "http" or parts.hostname not in LOOPBACK_HOSTS or parts.path not in ("", "/"):
        raise SystemExit("influx_setup: refusing a non-loopback URL")
    return url.rstrip("/")


def _request(url, method="GET", body=None, token=None, timeout=5.0):
    data = None if body is None else json.dumps(body).encode("utf-8")
    req = urllib.request.Request(url, data=data, method=method)
    if data is not None:
        req.add_header("Content-Type", "application/json")
    if token is not None:
        req.add_header("Authorization", "Token " + token)
    try:
        with _OPENER.open(req, timeout=timeout) as resp:
            return resp.status, resp.read(1 << 20)
    except urllib.error.HTTPError as err:
        try:
            return err.code, err.read(1 << 20)
        finally:
            err.close()


def wait_healthy(base, deadline_s):
    end = time.monotonic() + deadline_s
    while time.monotonic() < end:
        try:
            status, raw = _request(base + "/health", timeout=2.0)
            if status == 200 and json.loads(raw).get("status") == "pass":
                return True
        except (OSError, ValueError):
            pass
        time.sleep(0.5)
    return False


def _write_secret(path, payload):
    """Create the file with mode 600 from the start (never world-readable)."""
    path.parent.mkdir(mode=0o700, parents=True, exist_ok=True)
    os.chmod(path.parent, 0o700)
    tmp = path.with_name(path.name + ".tmp")
    if tmp.exists():
        tmp.unlink()
    fd = os.open(tmp, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600)
    with os.fdopen(fd, "w", encoding="utf-8") as handle:
        json.dump(payload, handle, sort_keys=True)
        handle.flush()
        os.fsync(handle.fileno())
    return tmp


def _bucket_ok(base, token):
    query = urllib.parse.urlencode({"org": ORG, "name": BUCKET})
    status, raw = _request(base + "/api/v2/buckets?" + query, token=token)
    if status != 200:
        return False, f"bucket lookup HTTP {status}"
    buckets = json.loads(raw).get("buckets") or []
    if len(buckets) != 1:
        return False, "bucket missing"
    rules = buckets[0].get("retentionRules") or []
    seconds = rules[0].get("everySeconds") if rules else 0
    return True, f"bucket {BUCKET} present, retention {seconds} s"


def _ensure_real_bucket(base, token):
    """Idempotent upgrade using the existing operator token; never echo responses."""
    query = urllib.parse.urlencode({"org": ORG, "name": "ecoflow_real"})
    status, raw = _request(base + "/api/v2/buckets?" + query, token=token)
    # InfluxDB 2.x answers a name filter that matches nothing with 404 (not 200 + []).
    if status == 200 and json.loads(raw).get("buckets"):
        return True
    if status not in (200, 404):
        return False
    status, raw = _request(base + "/api/v2/orgs?" + urllib.parse.urlencode({"org": ORG}),
                           token=token)
    orgs = json.loads(raw).get("orgs", []) if status == 200 else []
    if len(orgs) != 1:
        return False
    status, _ = _request(base + "/api/v2/buckets", method="POST", token=token, body={
        "orgID": orgs[0]["id"], "name": "ecoflow_real",
        "retentionRules": [{"type": "expire", "everySeconds": RETENTION_S}]})
    return status == 201


def ensure_real_bucket(base, token):
    try:
        ok = _ensure_real_bucket(base, token)
    except Exception:
        # Network errors and response bodies can contain secrets.
        ok = False
    if not ok:
        print("influx_setup: could not ensure ecoflow_real bucket", file=sys.stderr)
    return ok


def main(argv=None):
    parser = argparse.ArgumentParser(description="Local InfluxDB onboarding (no secrets printed).")
    parser.add_argument("--run-dir", required=True)
    parser.add_argument("--url", default="http://127.0.0.1:18086")
    parser.add_argument("--wait-s", type=float, default=60.0)
    args = parser.parse_args(argv)

    base = _check_url(args.url)
    run_dir = Path(args.run_dir)
    if not run_dir.is_absolute():
        raise SystemExit("influx_setup: --run-dir must be absolute")
    secret_path = run_dir / "secrets" / "influx.json"

    if not wait_healthy(base, args.wait_s):
        print("influx_setup: InfluxDB /health did not pass in time", file=sys.stderr)
        return 1
    status, raw = _request(base + "/api/v2/setup")
    if status != 200:
        print(f"influx_setup: GET /api/v2/setup HTTP {status}", file=sys.stderr)
        return 1
    allowed = bool(json.loads(raw).get("allowed"))

    if not allowed:
        if not secret_path.exists():
            print("influx_setup: InfluxDB is already set up but run/secrets/influx.json is missing; "
                  "run stack.sh reset", file=sys.stderr)
            return 2
        token = json.loads(secret_path.read_text(encoding="utf-8"))["token"]
        ok, note = _bucket_ok(base, token)
        if not ok:
            print(f"influx_setup: existing setup does not accept the saved token ({note})", file=sys.stderr)
            return 2
        if not ensure_real_bucket(base, token):
            return 1
        print(f"influx_setup: existing setup kept ({note}); ecoflow_real ready")
        return 0

    if secret_path.exists():
        print("influx_setup: run/secrets/influx.json exists but InfluxDB is not set up; "
              "run stack.sh reset", file=sys.stderr)
        return 2
    token = secrets.token_urlsafe(48)
    payload = {"url": base, "org": ORG, "bucket": BUCKET, "username": USERNAME,
               "password": secrets.token_urlsafe(24), "token": token}
    tmp = _write_secret(secret_path, payload)
    try:
        status, _ = _request(base + "/api/v2/setup", method="POST", timeout=15.0, body={
            "username": USERNAME, "password": payload["password"], "org": ORG,
            "bucket": BUCKET, "retentionPeriodSeconds": RETENTION_S, "token": token})
        if status != 201:
            print(f"influx_setup: POST /api/v2/setup HTTP {status}", file=sys.stderr)
            tmp.unlink()
            return 1
        os.replace(tmp, secret_path)
    except BaseException:
        if tmp.exists():
            tmp.unlink()
        raise
    ok, note = _bucket_ok(base, token)
    if not ok:
        print(f"influx_setup: setup done but the bucket check failed ({note})", file=sys.stderr)
        return 1
    if not ensure_real_bucket(base, token):
        return 1
    print(f"influx_setup: first setup done: org {ORG}, {note}; secrets in run/secrets (mode 600)")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
