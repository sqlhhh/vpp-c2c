"""Loopback-only InfluxDB 2 writer and confirmer (standard library ``urllib``).

STEPS_7_PLUS.md section 3.7. All data written by this offline reference build is
SIMULATED. The writer talks only to ``http://127.0.0.1``, ``http://localhost`` or
``http://[::1]``: any other scheme or host raises ``ValueError`` at construction.
Environment proxies are ignored and redirects are refused, so no request can be
sent anywhere except the loopback URL given.

Secrets: the token is kept in a private attribute, is never part of ``repr``,
and is removed from every ``detail`` string (server bodies can echo headers).

Result conventions (the step 12 contract tests, ``tests/test_influx_confirm_contract.py``):
- ``write`` never raises. ``status`` is the HTTP status, or ``None`` when no HTTP
  response exists (timeout, refused connection, bad input).
- ``confirm`` is True only when a CSV data row has exactly that ``sample_id`` in
  the ``sample_id`` column. Errors, timeouts and non-200 answers are False.
- ``count_samples`` returns an ``int`` or ``None`` on any error. Its Flux query
  unions a zero row, so an empty range yields 0 rather than an empty answer.
"""

import csv
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
import io
import json
import math
import os
from pathlib import Path
import stat
import urllib.error
import urllib.parse
import urllib.request

from .normalizer import format_utc, parse_utc

DEFAULT_URL = "http://127.0.0.1:18086"
DEFAULT_ORG = "vpp"
DEFAULT_BUCKET = "ecoflow_simulated"
STATION_MEASUREMENT = "ecoflow_station"
COUNT_FIELD = "station_input_w_status"  # written for every stored point (section 3.6)
LOOPBACK_HOSTS = ("127.0.0.1", "localhost", "::1")
_DETAIL_LIMIT = 300
_BODY_LIMIT = 1 << 20  # never read more than 1 MiB of a query answer
_REDACTED = "[redacted]"


@dataclass(frozen=True)
class WriteResult:
    ok: bool
    status: int | None
    detail: str = ""


class _RefuseRedirects(urllib.request.HTTPRedirectHandler):
    """A 3xx answer becomes an HTTPError; the request is never re-sent elsewhere."""

    def redirect_request(self, req, fp, code, msg, headers, newurl):
        return None


def check_loopback_url(url):
    """Return the base URL (scheme://host[:port]) or raise ValueError."""
    if not isinstance(url, str):
        raise ValueError("InfluxDB URL must be a string")
    parts = urllib.parse.urlsplit(url)
    if parts.scheme != "http":
        raise ValueError("InfluxDB URL must use http:// on a loopback host")
    try:
        port = parts.port
    except ValueError:
        raise ValueError("InfluxDB URL has an invalid port") from None
    if (parts.hostname not in LOOPBACK_HOSTS or parts.username is not None
            or parts.password is not None or parts.query or parts.fragment
            or parts.path not in ("", "/")):
        raise ValueError("InfluxDB URL must be http://127.0.0.1, http://localhost "
                         "or http://[::1] with an optional port and no path")
    host = "[::1]" if parts.hostname == "::1" else parts.hostname
    return f"http://{host}" + (f":{port}" if port is not None else "")


def flux_string(value):
    """Quote a Flux string literal (escapes backslash, quote and ${ interpolation)."""
    if not isinstance(value, str):
        raise ValueError("Flux string value must be str")
    escaped = value.replace("\\", "\\\\").replace('"', '\\"').replace("${", "\\${")
    escaped = escaped.replace("\n", "\\n").replace("\r", "\\r").replace("\t", "\\t")
    return '"' + escaped + '"'


def flux_time(value):
    """Return an RFC 3339 UTC literal for a contract timestamp or aware datetime."""
    if isinstance(value, datetime):
        if value.tzinfo is None:
            raise ValueError("datetime must be timezone-aware")
        moment = value.astimezone(timezone.utc)
        if moment.microsecond:
            return moment.strftime("%Y-%m-%dT%H:%M:%S.%fZ")
        return format_utc(moment)
    moment = parse_utc(value)
    if moment is None:
        raise ValueError("time must be YYYY-MM-DDTHH:MM:SSZ or an aware datetime")
    return format_utc(moment)


def _whole_second(value):
    if isinstance(value, datetime):
        if value.tzinfo is None:
            raise ValueError("datetime must be timezone-aware")
        return value.astimezone(timezone.utc).replace(microsecond=0)
    moment = parse_utc(value)
    if moment is None:
        raise ValueError("received_at must be YYYY-MM-DDTHH:MM:SSZ or an aware datetime")
    return moment


def _csv_tables(text):
    """Yield (header, row) for each data row of (annotated) InfluxDB CSV.

    Annotation rows start with '#'. A blank line ends a table; the next
    non-annotation row is a new header. The first row of each table is its header.
    """
    header = None
    for row in csv.reader(io.StringIO(text, newline="")):
        if not row or all(cell == "" for cell in row):
            header = None
            continue
        if row[0].startswith("#"):
            continue
        if header is None:
            header = row
            continue
        yield header, row


class InfluxWriter:
    """POST line protocol and Flux queries to a loopback InfluxDB 2."""

    def __init__(self, url=DEFAULT_URL, org=DEFAULT_ORG, token=None, timeout_s=5.0):
        self.url = check_loopback_url(url)
        if not isinstance(org, str) or not org:
            raise ValueError("org must be a non-empty string")
        if not isinstance(token, str) or not token or any(c in token for c in "\r\n"):
            raise ValueError("token must be a non-empty single-line string")
        if (isinstance(timeout_s, bool) or not isinstance(timeout_s, (int, float))
                or not math.isfinite(timeout_s) or timeout_s <= 0):
            raise ValueError("timeout_s must be a finite number above 0")
        self.org = org
        self.timeout_s = float(timeout_s)
        self._token = token
        # ProxyHandler({}) ignores http_proxy and friends; traffic stays on loopback.
        self._opener = urllib.request.build_opener(
            urllib.request.ProxyHandler({}), _RefuseRedirects())

    def __repr__(self):
        return f"InfluxWriter(url={self.url!r}, org={self.org!r}, token=<hidden>)"

    # ---- public API -------------------------------------------------------

    def write(self, bucket, line):
        """Write one or more line-protocol lines (precision s). Never raises."""
        try:
            if not isinstance(bucket, str) or not bucket:
                return WriteResult(False, None, "bucket must be a non-empty string")
            if not isinstance(line, str) or not line:
                return WriteResult(False, None, "line must be a non-empty string")
            query = urllib.parse.urlencode({"org": self.org, "bucket": bucket, "precision": "s"})
            status, text = self._post("/api/v2/write?" + query, line.encode("utf-8"),
                                      {"Content-Type": "text/plain; charset=utf-8",
                                       "Accept": "application/json"})
        except Exception as exc:  # timeouts, refused connections, anything else
            return WriteResult(False, None, self._detail(f"{type(exc).__name__}: {exc}"))
        if status == 204:
            return WriteResult(True, 204, "")
        return WriteResult(False, status, self._detail(f"HTTP {status}: {text}"))

    def confirm(self, bucket, sample_id, received_at, measurement=STATION_MEASUREMENT):
        """True only if a stored row with exactly ``sample_id`` is found.

        The range is received_at -1 s .. +1 s (stop is exclusive in Flux; the
        point's time is received_at at whole seconds, see storage.to_point).
        """
        try:
            moment = _whole_second(received_at)
            flux = (f"from(bucket: {flux_string(bucket)})\n"
                    f"  |> range(start: {flux_time(moment - timedelta(seconds=1))}, "
                    f"stop: {flux_time(moment + timedelta(seconds=1))})\n"
                    f"  |> filter(fn: (r) => r._measurement == {flux_string(measurement)})\n"
                    f"  |> filter(fn: (r) => r.sample_id == {flux_string(sample_id)})\n"
                    f"  |> limit(n: 1)")
            status, text = self._query(flux)
        except Exception:
            return False
        if status != 200:
            return False
        for header, row in _csv_tables(text):
            if "sample_id" not in header or "error" in header:
                continue
            index = header.index("sample_id")
            if index < len(row) and row[index] == sample_id:
                return True
        return False

    def count_samples(self, bucket, start, stop, measurement=STATION_MEASUREMENT):
        """Distinct sample_id count on the always-present status field, or None."""
        try:
            data = (f"from(bucket: {flux_string(bucket)})\n"
                    f"  |> range(start: {flux_time(start)}, stop: {flux_time(stop)})\n"
                    f"  |> filter(fn: (r) => r._measurement == {flux_string(measurement)}"
                    f" and r._field == {flux_string(COUNT_FIELD)})\n"
                    f"  |> group()\n"
                    f"  |> distinct(column: \"sample_id\")\n"
                    f"  |> count()\n"
                    f"  |> keep(columns: [\"_value\"])")
            # The zero row makes an empty range answer 0 instead of no table.
            flux = ('import "array"\n'
                    f"data = {data}\n"
                    'zero = array.from(rows: [{_value: 0}])\n'
                    'union(tables: [data, zero]) |> group() |> sum(column: "_value")')
            status, text = self._query(flux)
        except Exception:
            return None
        if status != 200:
            return None
        values = []
        for header, row in _csv_tables(text):
            if "_value" not in header or "error" in header:
                return None
            index = header.index("_value")
            cell = row[index] if index < len(row) else ""
            if not cell.isascii() or not cell.isdigit():
                return None
            values.append(int(cell))
        if len(values) != 1:
            return None
        return values[0]

    # ---- transport ---------------------------------------------------------

    def _query(self, flux):
        body = json.dumps({"query": flux, "type": "flux"}).encode("utf-8")
        query = urllib.parse.urlencode({"org": self.org})
        return self._post("/api/v2/query?" + query, body,
                          {"Content-Type": "application/json", "Accept": "application/csv"})

    def _post(self, path_and_query, body, headers):
        request = urllib.request.Request(self.url + path_and_query, data=body, method="POST")
        for key, value in headers.items():
            request.add_header(key, value)
        request.add_header("Authorization", "Token " + self._token)
        try:
            with self._opener.open(request, timeout=self.timeout_s) as response:
                return response.status, self._read(response)
        except urllib.error.HTTPError as error:
            try:
                return error.code, self._read(error)
            finally:
                error.close()

    @staticmethod
    def _read(response):
        return response.read(_BODY_LIMIT).decode("utf-8", errors="replace")

    def _detail(self, text):
        text = str(text).replace(self._token, _REDACTED)
        text = " ".join(text.split())[:_DETAIL_LIMIT]
        return text.replace(self._token, _REDACTED)


def load_local_config(run_dir):
    """Read ``<run_dir>/secrets/influx.json`` (written by local_stack/influx_setup.py).

    Refuses a file that group or others can read. Returns a dict with url, org,
    bucket and token (plus the setup user's name and password). Never print it.
    """
    path = Path(run_dir) / "secrets" / "influx.json"
    info = os.stat(path)
    if stat.S_IMODE(info.st_mode) & 0o077:
        raise PermissionError(f"{path} must be mode 600 (owner only)")
    config = json.loads(path.read_text(encoding="utf-8"))
    if not isinstance(config, dict):
        raise ValueError(f"{path} must hold a JSON object")
    for key in ("url", "org", "bucket", "token"):
        if not isinstance(config.get(key), str) or not config[key]:
            raise ValueError(f"{path} is missing {key}")
    check_loopback_url(config["url"])
    return config


def writer_from_config(config, timeout_s=5.0):
    return InfluxWriter(url=config["url"], org=config["org"], token=config["token"],
                        timeout_s=timeout_s)
