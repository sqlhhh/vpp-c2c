"""Live producer: EcoFlow MQTT quota feed -> normalizer -> outbox -> publisher -> local broker.

    PYTHONPATH=vpp-c2c python -m ecoflow_ref.run_live --owner-go --client-id ID \
        --run NAME --count 360 --interval-s 10 [--run-dir run] [--log-file F]

Owner decision 2026-11-29: the MQTT ``/quota`` feed is the real source (passive run #2,
PASSIVE_MQTT_RUN2_RESULTS_2026-11-29.md, tracked a timed unplug within ~9 s with the app
closed; HTTP ``quota/all`` froze with the app closed on 2026-11-23).

Passive and bounded: one signed certification GET (reused from ``mqtt_experiment``), then
a subscription to the device's ``/quota`` topic only. Opt-in ``--http-seed`` adds one
device-list and quota/all GET pair before waiting for data, with unknown snapshot age. Nothing is ever published to
EcoFlow. Each run needs a fresh ``--owner-go``; without it the CLI prints its plan only.

Field mapping. The DELTA 2 guide's "Report Device Quota" section lists module reports
under PD, BMS-bmsStatus, BMS-emsStatus, INV and MPPT, matching the HTTP quota prefixes
``pd``, ``bms_bmsStatus``, ``bms_emsStatus``, ``inv`` and ``mppt``. Only the contract's
six source keys are kept, each updated only by its own module's report.

Slots. After the first mapped report (or a successful seed) arrives, one envelope is built every
``--interval-s`` from the latest reported values (``count`` slots in total; a late slot is
emitted late, never skipped, so accounting stays ``planned == count``). The device reports
on change, so a quiet module keeps its last value while the link is up. Measurement age
stays unknown (CONTRACT.md rule 4: no validated source clock). ``snapshot_stale`` is set
when the EcoFlow link is down (gap record) or when the existing ``StaleDetector`` sees
identical powered data for longer than ``--stale-after-s``. A link down for longer than
``--max-outage-s`` ends the run (exit 6); paho reconnects with 2-30 s backoff before that.

No credential, serial, certificate account, broker host, topic or raw payload is logged.
Exit codes: 0 drained, 2 refused, 3 drain timeout, 4 stopped by signal, 5 no first data,
6 feed lost, 7 setup, subscription or runtime failure (safe diagnostic only).
"""

import argparse
import contextlib
import io
import json
import logging
import math
import os
import re
import signal
import sys
import threading
import time
import uuid
from datetime import datetime, timezone
from pathlib import Path

from .first_contact import Config, ProbeError, load_config
from .normalizer import MODEL, SCHEMA_VERSION, SOURCE_KEYS, STATION_ID_RE, format_utc, normalize
from .reader import CloudReads, Snapshot, StaleDetector

log = logging.getLogger("ecoflow_ref.run_live")

MODULE_PREFIX = {"pdStatus": "pd", "bmsStatus": "bms_bmsStatus", "emsStatus": "bms_emsStatus",
                 "invStatus": "inv", "mpptStatus": "mppt"}
# typeCode -> {module-local param: contract source key}
WANTED = {}
for _key in SOURCE_KEYS:
    _prefix, _field = _key.split(".", 1)
    for _code, _p in MODULE_PREFIX.items():
        if _p == _prefix:
            WANTED.setdefault(_code, {})[_field] = _key
MAX_BYTES = 65536
MAX_ABS = 1_000_000
MAX_RUN_S = 4 * 3600
MAX_BACKOFF_S = 30.0
CLIENT_ID_RE = re.compile(r"[A-Za-z0-9_-]{1,64}")


def utc_now():
    return datetime.now(timezone.utc)


def _number(value):
    """Finite int/float (never bool) within +-MAX_ABS, else None."""
    if type(value) is int:
        return value if abs(value) <= MAX_ABS else None
    if type(value) is float and math.isfinite(value) and abs(value) <= MAX_ABS:
        return value
    return None


def _value(key, raw):
    value = _number(raw)
    if (value is None or (key.endswith("lcdShowSoc") and not 0 <= value <= 100)
            or (key not in ("pd.remainTime", "bms_emsStatus.lcdShowSoc") and value < 0)):
        return None
    return value


def seed_from_cloud(cfg, state, *, simulated):
    """One CloudReads attempt; HTTP diagnostics and values never enter the live log."""
    try:
        # CloudReads performs one device-list GET and one quota/all GET, no retry.
        # Its first-contact console diagnostics are intentionally suppressed here.
        with contextlib.redirect_stdout(io.StringIO()):
            snapshot = CloudReads(cfg, owner_go=not simulated)(0)
        if not isinstance(snapshot, Snapshot) or not isinstance(snapshot.data, dict):
            raise ValueError("seed failed")
        count = state.seed(snapshot.data)
    except Exception:
        log.warning("http_seed_failed")
        return
    log.info("seeded %d keys from cloud snapshot (age unknown)", count)


class FeedState:
    """Latest reported value per contract key, shared with the paho thread. Values are never logged."""

    def __init__(self, clock=time.monotonic):
        self.clock = clock
        self._lock = threading.Lock()
        self._values = {}
        self.connected = False
        self.ever_connected = False
        self.refused = False
        self.down_since = clock()
        self.counts = {"messages": 0, "mapped": 0, "unmapped": 0, "invalid": 0,
                       "bad_values": 0, "retained_ignored": 0, "connects": 0, "disconnects": 0}

    def _count(self, name, n=1):
        with self._lock:
            self.counts[name] += n

    def apply(self, payload, retained=False):
        """Fold one /quota payload into the state. Returns the number of keys updated."""
        if retained:
            # A retained report has no arrival-time meaning; never treat it as current.
            self._count("retained_ignored")
            return 0
        if not isinstance(payload, (bytes, bytearray)) or len(payload) > MAX_BYTES:
            self._count("invalid")
            return 0
        try:
            body = json.loads(payload)
        except (ValueError, UnicodeDecodeError, RecursionError):
            self._count("invalid")
            return 0
        params = body.get("params") if isinstance(body, dict) else None
        if not isinstance(params, dict):
            self._count("invalid")
            return 0
        code = body.get("typeCode")
        wanted = WANTED.get(code, {}) if isinstance(code, str) else {}
        updates, bad = {}, 0
        for field, key in wanted.items():
            if field in params:
                value = _value(key, params[field])
                if value is None:
                    bad += 1
                else:
                    updates[key] = value
        with self._lock:
            self.counts["messages"] += 1
            self.counts["mapped" if updates else "unmapped"] += 1
            self.counts["bad_values"] += bad
            self._values.update(updates)
        return len(updates)

    def seed(self, data):
        """Fill missing contract values atomically; MQTT wins before and after seeding."""
        values = {key: value for key in SOURCE_KEYS if key in data
                  and (value := _value(key, data[key])) is not None}
        with self._lock:
            missing = {key: value for key, value in values.items() if key not in self._values}
            self._values.update(missing)
        return len(missing)

    def mark(self, up, refused=False):
        with self._lock:
            if up and not self.connected:
                self.counts["connects"] += 1
                self.ever_connected = True
            if not up and self.connected:
                self.counts["disconnects"] += 1
                self.down_since = self.clock()
            self.connected = up
            self.refused = self.refused or refused

    def snapshot(self):
        """(values copy, link up, seconds down or 0.0)."""
        with self._lock:
            down = 0.0 if self.connected else self.clock() - self.down_since
            return dict(self._values), self.connected, down

    def is_refused(self):
        with self._lock:
            return self.refused

    def counts_copy(self):
        with self._lock:
            return dict(self.counts)


class LiveFeed:
    """Passive EcoFlow MQTT subscription to one device's /quota topic. Never publishes."""

    def __init__(self, cfg, state, *, client_id, mock=False):
        import paho.mqtt.client as mqtt
        from .mqtt_experiment import certification

        self.mqtt, self.state = mqtt, state
        account, password, host, port = certification(cfg, mock)
        self._topic = f"/open/{account}/{cfg.sn}/quota"
        self._address = (host, port)
        self._sub_mid = None
        client = mqtt.Client(mqtt.CallbackAPIVersion.VERSION2, client_id=client_id,
                             protocol=mqtt.MQTTv311)
        client.username_pw_set(account, password)
        client.connect_timeout = 10
        client.reconnect_delay_set(min_delay=2, max_delay=30)
        if not mock:
            client.tls_set()  # system trust store + hostname/certificate verification
        client.on_connect, client.on_subscribe = self._connected, self._subscribed
        client.on_message, client.on_disconnect = self._message, self._disconnected
        self.client = client

    # Callbacks run on the paho thread: never raise, never log identifiers.
    def _connected(self, client, userdata, flags, reason, properties):
        try:
            if reason.is_failure:
                self.state.mark(False, refused=True)
                log.warning("EcoFlow CONNACK refused (code %d)", reason.value)
                return
            rc, self._sub_mid = client.subscribe(self._topic, 0)
            if rc != self.mqtt.MQTT_ERR_SUCCESS:
                self.state.mark(False, refused=True)
                log.warning("EcoFlow subscribe not queued (rc %d)", int(rc))
        except Exception:
            self.state.mark(False, refused=True)
            log.warning("EcoFlow connect callback failed")

    def _subscribed(self, client, userdata, mid, reasons, properties):
        try:
            if mid != self._sub_mid or len(reasons) != 1 or reasons[0].is_failure:
                log.error("EcoFlow quota subscription refused or mismatched")
                self.state.mark(False, refused=True)
                return
            self.state.mark(True)
            log.info("EcoFlow quota feed subscribed")
        except Exception:
            self.state.mark(False, refused=True)
            log.warning("EcoFlow subscribe callback failed")

    def _message(self, client, userdata, message):
        try:
            if message.topic == self._topic:
                self.state.apply(message.payload, retained=bool(message.retain))
        except Exception:
            self.state._count("invalid")

    def _disconnected(self, client, userdata, flags, reason, properties):
        try:
            self.state.mark(False)
            log.warning("EcoFlow feed disconnected (code %d); paho will reconnect", reason.value)
        except Exception:
            pass

    def start(self):
        self.client.connect(*self._address, keepalive=30)
        self.client.loop_start()

    def stop(self):
        self.client.on_disconnect = None
        try:
            self.client.disconnect()
        finally:
            self.client.loop_stop()


class LiveProducer:
    """One slot every interval: envelope -> normalize check -> outbox -> drain with backoff."""

    def __init__(self, state, outbox, publisher, run, *, station_id, count, interval_s,
                 simulated, stale_after_s=300, max_outage_s=120, timeout_s=5.0,
                 clock=time.monotonic, wall=utc_now, sleep=time.sleep):
        if type(station_id) is not str or not STATION_ID_RE.fullmatch(station_id):
            raise ValueError("invalid station_id; use a public alias, never a serial")
        self.state, self.outbox, self.publisher, self.run = state, outbox, publisher, run
        self.station_id, self.count, self.interval = station_id, count, interval_s
        self.simulated, self.max_outage_s, self.timeout_s = simulated, max_outage_s, timeout_s
        self.detector = StaleDetector(stale_after_s)
        self.clock, self.wall, self.sleep = clock, wall, sleep
        self.emitted = 0
        self.outcomes = {}
        self.reasons = {"ok": 0, "feed_down": 0, "unchanged": 0}
        self._last_second = None
        self._stop = False

    def request_stop(self, signum=None, frame=None):
        self._stop = True

    def envelope(self):
        """Build and validate one envelope from the current state, or None before any data."""
        source = "simulated" if self.simulated else "real"
        moment = self.wall().replace(microsecond=0)
        while self._last_second is not None and moment <= self._last_second:
            # received_at is the storage time index (precision s): never reuse a second.
            self.sleep((self._last_second - self.wall()).total_seconds() + 1.001)
            moment = self.wall().replace(microsecond=0)
        # Snapshot after waiting: callbacks may change values/link during the wait.
        values, up, _ = self.state.snapshot()
        if not values:
            return None, None
        self._last_second = moment
        env = dict(schema_version=SCHEMA_VERSION, sample_id=f"{source}:{uuid.uuid4()}",
                   station_id=self.station_id, model=MODEL, source=source,
                   simulated=self.simulated,
                   received_at=format_utc(moment), data=values)
        stale, _ = self.detector.observe(values, self.clock())
        reason = "ok"
        if not up:
            env["snapshot_stale"], reason = True, "feed_down"
        elif stale:
            env["snapshot_stale"], reason = True, "unchanged"
        normalize(env)  # raises Rejection; never enqueue an envelope the contract refuses
        return env, reason

    def _drain(self, backoff, next_drain):
        pending = self.outbox.counts()["pending"]
        if pending and self.clock() >= next_drain:
            try:
                report = self.outbox.drain(self.publisher, timeout_s=self.timeout_s)
            except Exception:
                log.warning("drain raised; backing off")
                report = None
            if report is None or report.failed:
                backoff = min(MAX_BACKOFF_S, backoff * 2 or 1.0)
                return backoff, self.clock() + backoff, (report.remaining if report else pending)
            return 0.0, next_drain, report.remaining
        return backoff, next_drain, pending

    def run_slots(self, first_data_timeout_s=60.0, drain_timeout_s=120.0):
        """Returns an exit code (see module docstring)."""
        waited = self.clock()
        while True:
            if self._stop:
                return 4
            values, up, down = self.state.snapshot()
            if self.state.is_refused():
                log.error("EcoFlow quota subscription refused; nothing to emit")
                return 7
            if not up and down >= self.max_outage_s:
                log.error("EcoFlow outage limit reached before first data")
                return 6
            if values:
                break
            if self.clock() - waited > first_data_timeout_s:
                log.error("no mapped quota report within %.0f s", first_data_timeout_s)
                return 5
            self.sleep(0.1)
        # With --http-seed this can be the seed, not an MQTT report; see feed counts at exit.
        log.info("first data (MQTT report or HTTP seed) after %.1f s; %d slots every %g s",
                 self.clock() - waited, self.count, self.interval)
        origin = self.clock()
        backoff, next_drain, deadline = 0.0, origin, None
        while not self._stop:
            if self.state.is_refused():
                log.error("EcoFlow subscription failed; pending rows kept")
                return 7
            _, up, down = self.state.snapshot()
            if not up and down >= self.max_outage_s:
                log.error("EcoFlow outage limit reached; pending rows kept")
                return 6
            if self.emitted < self.count and self.clock() >= origin + self.emitted * self.interval:
                env, reason = self.envelope()
                result = self.outbox.enqueue(env, self.run)
                self.emitted += 1
                self.reasons[reason] += 1
                self.outcomes[result.state] = self.outcomes.get(result.state, 0) + 1
                log.info("slot %d/%d %s -> %s%s", self.emitted, self.count, reason, result.state,
                         f" ({result.code})" if result.code else "")
            backoff, next_drain, pending = self._drain(backoff, next_drain)
            if self.emitted == self.count:
                if pending == 0:
                    return 0
                deadline = deadline or self.clock() + drain_timeout_s
                if self.clock() >= deadline:
                    log.error("drain timeout: %d rows still pending (kept in the outbox)", pending)
                    return 3
            waits = [0.5]
            if self.emitted < self.count:
                waits.append(origin + self.emitted * self.interval - self.clock())
            if pending:
                waits.append(next_drain - self.clock())
            self.sleep(max(0.02, min(waits)))
        log.warning("stopped by signal; %d of %d slots emitted", self.emitted, self.count)
        return 4


def plan(args, station_id):
    return {
        "mode": "synthetic-loopback" if args.mock_port else "owner-supervised-live",
        "source": "simulated (mock)" if args.mock_port else "real",
        "ecoflow": {"certification": "one signed GET; no redirects/retries",
                    "subscribe": ["/open/***/***/quota"], "publish": None,
                    "reconnect": "paho 2-30 s backoff; run ends after --max-outage-s down"},
        "http_seed": args.http_seed,
        "slots": args.count, "interval_s": args.interval_s,
        "duration_s": args.count * args.interval_s,
        "station_id": station_id, "client_id": "***",
        "kept_fields": list(SOURCE_KEYS),
        "stale": f"link down, or identical powered data > {args.stale_after_s} s",
        "measurement_age": "unknown; receipt time does not establish measurement time",
    }


def _bounded(low, high):
    def parse(text):
        value = float(text)
        if not math.isfinite(value) or not low <= value <= high:
            raise argparse.ArgumentTypeError(f"must be between {low} and {high}")
        return value
    return parse


def _main(argv=None, publisher_factory=None):
    parser = argparse.ArgumentParser(prog="python -m ecoflow_ref.run_live",
                                     description="Live EcoFlow MQTT quota feed through the outbox.")
    parser.add_argument("--dry-run", action="store_true")
    parser.add_argument("--owner-go", action="store_true", help="fresh owner authorization for THIS run")
    parser.add_argument("--mock-port", type=int, help="synthetic certification on 127.0.0.1 only")
    parser.add_argument("--http-seed", action="store_true",
                        help="one startup cloud snapshot, age unknown; MQTT always wins")
    parser.add_argument("--client-id", default="")
    parser.add_argument("--run", default="")
    parser.add_argument("--count", type=int, default=0)
    parser.add_argument("--interval-s", type=_bounded(1, 300), default=10.0)
    parser.add_argument("--stale-after-s", type=_bounded(1, 3600), default=300.0)
    parser.add_argument("--max-outage-s", type=_bounded(1, 1800), default=120.0)
    parser.add_argument("--first-data-timeout-s", type=_bounded(1, 600), default=60.0)
    parser.add_argument("--run-dir", default="run")
    parser.add_argument("--outbox", default=None, help="default <run-dir>/outbox.sqlite")
    parser.add_argument("--timeout-s", type=_bounded(0.1, 60), default=5.0, help="CONNACK/PUBACK wait")
    parser.add_argument("--drain-timeout-s", type=_bounded(1, 3600), default=120.0)
    parser.add_argument("--log-file", default=None)
    args = parser.parse_args(argv)

    station_id = os.environ.get("STATION_ID", "")
    if args.dry_run or not (args.owner_go or args.mock_port):
        print(json.dumps(plan(args, station_id or "<STATION_ID unset>"), indent=2))
        print("Dry run: no credentials loaded, connections opened, or files created.")
        return 0
    problems = []
    if not re.fullmatch(r"[A-Za-z0-9][A-Za-z0-9_-]{0,63}", args.run):
        problems.append("--run must be a plain name")
    if type(args.count) is not int or args.count < 1 or args.count * args.interval_s > MAX_RUN_S:
        problems.append(f"--count must be >= 1 and count * interval <= {MAX_RUN_S} s")
    if not CLIENT_ID_RE.fullmatch(args.client_id):
        problems.append("--client-id: stable installation-specific ID, 1-64 letters/digits/_/-")
    if not STATION_ID_RE.fullmatch(station_id):
        problems.append("STATION_ID env: public alias required, never a serial")
    elif not args.mock_port and station_id.startswith("sim-"):
        problems.append("STATION_ID: a real run must not use a sim- station alias")
    if args.mock_port is not None and not 1 <= args.mock_port <= 65535:
        problems.append("--mock-port: invalid port")
    if problems:
        for problem in problems:
            print("Refused:", problem, file=sys.stderr)
        return 2

    handlers = [logging.StreamHandler(sys.stderr)]
    if args.log_file:
        Path(args.log_file).parent.mkdir(parents=True, exist_ok=True)
        handlers = [logging.FileHandler(args.log_file, encoding="utf-8")]
    logging.basicConfig(level=logging.INFO, handlers=handlers, force=True,
                        format="%(asctime)s %(levelname)s run_live %(message)s")

    run_dir = Path(args.run_dir)
    run_file = run_dir / "runs" / f"{args.run}.json"
    if run_file.exists():
        print("Refused: run already exists; a live run cannot be resumed, use a new --run",
              file=sys.stderr)
        return 2
    simulated = args.mock_port is not None
    label = "SIMULATED" if simulated else "REAL"

    from .outbox import Outbox
    from .publisher import Publisher, PublisherConfig

    state = FeedState()
    feed = outbox = publisher = None
    code = 7
    try:
        cfg = (Config("mock-access", "mock-secret", "mock-serial", f"127.0.0.1:{args.mock_port}")
               if simulated else load_config())
        try:
            feed = LiveFeed(cfg, state, client_id=args.client_id, mock=simulated)
            feed.start()
        except (ProbeError, OSError, ValueError):
            log.error("EcoFlow certification or connection failed (no retry)")
            print("EcoFlow certification or connection failed (no retry).", file=sys.stderr)
            return 7
        run_file.parent.mkdir(parents=True, exist_ok=True)
        run_file.write_text(json.dumps({
            "label": label, "run": args.run, "station_id": station_id, "count": args.count,
            "interval_s": args.interval_s, "source": "simulated" if simulated else "real",
            "feed": "ecoflow-mqtt-quota", "created_at": format_utc(utc_now().replace(microsecond=0)),
        }, indent=2, sort_keys=True) + "\n", encoding="utf-8")
        outbox = Outbox(args.outbox or str(run_dir / "outbox.sqlite"))
        if publisher_factory is None:
            publisher = Publisher(PublisherConfig.from_env())
            if not publisher.connect(timeout_s=args.timeout_s):
                log.warning("local broker not connected yet; drains back off")
        else:
            publisher = publisher_factory()
        if args.http_seed:
            seed_from_cloud(cfg, state, simulated=simulated)
        producer = LiveProducer(state, outbox, publisher, args.run, station_id=station_id,
                                count=args.count, interval_s=args.interval_s, simulated=simulated,
                                stale_after_s=args.stale_after_s, max_outage_s=args.max_outage_s,
                                timeout_s=args.timeout_s)
        log.info("%s live run %s: %d slots every %g s, station %s", label, args.run, args.count,
                 args.interval_s, station_id)
        old_handlers = {sig: signal.signal(sig, producer.request_stop)
                        for sig in (signal.SIGTERM, signal.SIGINT)}
        try:
            code = producer.run_slots(args.first_data_timeout_s, args.drain_timeout_s)
        finally:
            for sig, handler in old_handlers.items():
                signal.signal(sig, handler)
        log.info("slots %s; outbox %s; feed %s", producer.reasons, producer.outcomes,
                 json.dumps(state.counts_copy(), sort_keys=True))
        log.info("outbox counts for run %s: %s", args.run,
                 json.dumps(outbox.counts(args.run), sort_keys=True))
    finally:
        for resource, method in ((feed, "stop"), (publisher, "close"), (outbox, "close")):
            if resource is not None and hasattr(resource, method):
                try:
                    getattr(resource, method)()
                except Exception:
                    log.error("resource cleanup failed")
                    code = 7
    log.info("done, exit %d", code)
    return code


def main(argv=None, publisher_factory=None):
    try:
        return _main(argv, publisher_factory)
    except KeyboardInterrupt:
        return 4
    except Exception:
        # Never print exception text/tracebacks: remote errors may contain identifiers.
        print("Live producer failed; pending rows kept. No raw error details printed.",
              file=sys.stderr)
        return 7


if __name__ == "__main__":
    sys.exit(main())
