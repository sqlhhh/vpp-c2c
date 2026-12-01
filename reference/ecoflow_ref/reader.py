"""Bounded read-only acquisition feeding the normalizer; no import-time I/O.

Based on poll_supervised_2026-11-23.py. No credentials are loaded here. Inject
an acquisition callable for simulation, or explicitly construct CloudReads.
Real hosts require fresh owner permission for EACH run; never schedule those
unattended. CloudReads preserves first_contact's private reply storage, GET
allowlist, timeout, and one attempt per endpoint (no retry/redirect).
"""
from copy import deepcopy
from dataclasses import dataclass, field
from datetime import datetime, timezone
import math
import time
import uuid

from . import first_contact as fc
from .common import canonical_json
from .normalizer import MODEL, SCHEMA_VERSION, STATION_ID_RE, normalize, format_utc

POWER_KEYS = ('pd.wattsInSum', 'pd.wattsOutSum', 'inv.inputWatts', 'inv.outputWatts')


def _positive(value, name):
    if type(value) not in (int, float) or not math.isfinite(value) or value <= 0:
        raise ValueError(f'{name} must be finite and positive')
    return value


@dataclass(frozen=True)
class Snapshot:
    # Raw quota content and online flag must never appear in default logging.
    data: dict = field(repr=False)
    online: bool | None = None


@dataclass(frozen=True)
class ReadResult:
    attempt: int
    record: dict | None = field(default=None, repr=False)
    stale: bool = False
    unchanged_s: float = 0
    online: bool | None = None
    error: str | None = None
    envelope: dict | None = field(default=None, repr=False)


class StaleDetector:
    """Heuristic only: identical entire quota data + any nonzero watt field.

    A first/changed observation is UNKNOWN freshness, never proof of fresh
    telemetry. Idle repeats do not trip this detector. Acquisition failures
    preserve the fingerprint and age across gaps; normalization failures reset
    the observation window. Use monotonic time, independently of UTC clock changes.
    """
    def __init__(self, stale_after_s=300):
        self.threshold = _positive(stale_after_s, 'stale_after_s')
        self.reset()

    def reset(self):
        self._fingerprint = None
        self._since = None
        self._last = None

    def observe(self, data, now):
        if type(now) not in (int, float) or not math.isfinite(now):
            raise ValueError('observation time must be finite')
        if self._last is not None and now < self._last:
            raise ValueError('observation time must be monotonic')
        fingerprint = canonical_json(data)
        if fingerprint != self._fingerprint:
            self._fingerprint, self._since = fingerprint, now
        self._last = now
        age = now - self._since
        powered = any(type(data.get(k)) in (int, float) and
                      math.isfinite(data[k]) and data[k] > 0 for k in POWER_KEYS)
        return powered and age > self.threshold, age


class CloudReads:
    """One device-list + one quota GET per call. Private storage created lazily.

    ``owner_go`` is an explicit per-run acknowledgement, not stored permission.
    Local mock requests are always labelled simulated downstream. No env loader
    or command-line real mode is provided by this module.
    """
    def __init__(self, cfg, *, owner_go=False):
        scheme, _, _ = fc.endpoint(cfg.host)
        if scheme == 'https' and owner_go is not True:
            raise fc.ProbeError('Real-device run requires fresh owner go.')
        self.simulated = scheme == 'http'
        self._cfg = cfg
        self._redactor = fc.Redactor(cfg)
        self._directory = None
        self._bound = False

    def __call__(self, attempt):
        if self._directory is None:
            self._directory = fc.private_run_dir()
        # Both endpoints get one attempt, even when the first fails.
        devices = fc.read_once(self._cfg, fc.LIST_PATH, {}, self._directory,
                               f'{attempt:06d}_device_list.json', self._redactor)
        quota = fc.read_once(self._cfg, fc.QUOTA_PATH, {'sn': self._cfg.sn},
                             self._directory, f'{attempt:06d}_quota_all.json', self._redactor)
        if devices is None or quota is None:
            return None
        rows = devices.get('data')
        if not isinstance(rows, list) or not isinstance(quota.get('data'), dict):
            return None
        device = next((d for d in rows if isinstance(d, dict) and
                       d.get('sn') == self._cfg.sn), None)
        if device is None:
            return None
        flag = device.get('online')
        online = bool(flag) if type(flag) is bool or type(flag) is int and flag in (0, 1) else None
        return Snapshot(quota['data'], online)


class Reader:
    """One finite poll run. Yields normalized records or safe failure results.

    Fixed monotonic slots, max_reads counts attempts including failures; stop
    at three consecutive failed acquisitions/normalizations. Missed slots are
    skipped rather than issuing a catch-up burst. No retry or fallback source.
    """
    def __init__(self, acquire, *, station_id, max_reads=20, interval_s=30,
                 stale_after_s=300, simulated=True, clock=time.monotonic,
                 sleep=time.sleep, utcnow=lambda: datetime.now(timezone.utc)):
        if type(max_reads) is not int or max_reads < 1:
            raise ValueError('max_reads must be a positive integer')
        if type(station_id) is not str or not STATION_ID_RE.fullmatch(station_id):
            raise ValueError('invalid station_id; use a public alias, never a serial')
        if type(simulated) is not bool:
            raise ValueError('simulated must be boolean')
        if isinstance(acquire, CloudReads) and simulated != acquire.simulated:
            raise ValueError('source must match transport')
        self.acquire, self.station_id = acquire, station_id
        self.max_reads, self.interval = max_reads, _positive(interval_s, 'interval_s')
        if not simulated and (self.interval < 30 or max_reads > 120):
            raise ValueError('non-simulated runs require interval_s >= 30 and max_reads <= 120')
        self.detector = StaleDetector(stale_after_s)
        self.simulated = simulated
        self.clock, self.sleep, self.utcnow = clock, sleep, utcnow
        self._used = False
        if isinstance(acquire, CloudReads):
            if acquire._bound:
                raise ValueError('CloudReads is single-run; obtain fresh permission for a new run')
            acquire._bound = True

    def poll(self):
        if self._used:
            raise ValueError('Reader is single-run; construct a new reader for each run')
        self._used = True
        deadline, failures = self.clock(), 0
        for attempt in range(self.max_reads):
            self.sleep(max(0, deadline - self.clock()))
            acquired = False
            try:
                snapshot = self.acquire(attempt)
                if not isinstance(snapshot, Snapshot) or not isinstance(snapshot.data, dict):
                    raise ValueError('read failed')
                acquired = True
                received = format_utc(self.utcnow().replace(microsecond=0))
                source = 'simulated' if self.simulated else 'real'
                # Reception is not measurement time. Never stamp vendor data fresh
                # merely because GET succeeded or online == 1.
                env = dict(schema_version=SCHEMA_VERSION, sample_id=f'{source}:{uuid.uuid4()}',
                           station_id=self.station_id, model=MODEL, source=source,
                           simulated=self.simulated, received_at=received,
                           data=deepcopy(snapshot.data))
                stale, age = self.detector.observe(snapshot.data, self.clock())
                if stale:
                    env['snapshot_stale'] = True
                record = normalize(env)
                result = ReadResult(attempt, record, stale, age, snapshot.online,
                                    envelope=env)
                failures = 0
            except Exception:
                # Do not echo exception text, raw payloads, serials or credentials.
                if acquired:
                    self.detector.reset()
                failures += 1
                result = ReadResult(attempt, error='read_or_normalize_failed')
            yield result
            if failures == 3:
                break
            deadline += self.interval
            now = self.clock()
            if deadline < now:
                deadline += math.ceil((now - deadline) / self.interval) * self.interval
