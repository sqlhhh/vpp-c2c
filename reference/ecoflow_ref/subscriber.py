"""MQTT subscriber: broker -> admit -> ledger -> InfluxDB, for the offline reference build (step 14).

STEPS_7_PLUS.md sections 3.2, 3.6 and 3.7. Real records require an explicit --allow-real opt-in.

Path of one message (``Subscriber.handle``)
    1. ``storage.admit`` (strict JSON, record rules, topic check, real records refused by default).
       A refusal goes to ``Ledger.reject(code, ...)`` and the message is acknowledged:
       a bad payload never crashes the subscriber and is never written to InfluxDB.
    2. ``Ledger.observe`` commits the record as ``received`` (or counts a duplicate/conflict).
    3. ``to_point`` -> ``writer.write`` -> ``writer.confirm`` -> ``Ledger.mark_stored``.
       Any failure here leaves the row ``received``. The retry pass (every ``retry_s``,
       default 5 s) runs the same steps on ``Ledger.pending()``.
    4. The message is acknowledged (MQTT PUBACK) only after the ledger commit of step 1
       or step 2 (manual ack, paho ``Client(manual_ack=True)`` and ``client.ack``).
       If the ledger itself fails, the message is not acknowledged: the broker keeps it
       in the session (``clean_session=False``) and sends it again after the next
       reconnect. MQTT 3.1.1 brokers resend unacknowledged QoS 1 messages only when a
       session resumes, so such a message waits for the next reconnect.

MQTT settings: protocol 3.1.1, fixed client id ``ecoflow-ref-subscriber``,
``clean_session=False``, subscription ``<root>site/+/telemetry/ecoflow_v1/+`` at QoS 1.
The broker must be on a loopback host. The network loop runs in the main thread
(``client.loop``), so the ledger's SQLite connection is used by one thread only.
Simulated points go only to ``ecoflow_simulated``; opted-in real points only to ``ecoflow_real``.

SIGTERM or SIGINT stops the loop cleanly: disconnect, close the ledger, log the counts.
The InfluxDB token comes from ``run/secrets/influx.json`` and is never logged.

Command line (from the work dir, venv python):
    PYTHONPATH=vpp-c2c python -m ecoflow_ref.subscriber [--run-dir run] [--log-file run/logs/subscriber.log]
"""

import argparse
import logging
import os
import signal
import sys
import time
from pathlib import Path

from .publisher import LOCAL_PORT, LOOPBACK_HOSTS
from .storage import (BUCKETS, DEFAULT_ROOT, RECORD_ERROR_CODES, Ledger, RecordError, admit,
                      to_point, validate_topic_root)

CLIENT_ID = "ecoflow-ref-subscriber"
SIM_BUCKET = BUCKETS["simulated"]
DEFAULT_RETRY_S = 5.0
KEEPALIVE_S = 60

log = logging.getLogger("ecoflow_ref.subscriber")


def subscription_topic(root=DEFAULT_ROOT):
    validate_topic_root(root)
    return f"{root}site/+/telemetry/ecoflow_v1/+"


def build_client(client_id=CLIENT_ID):
    """paho client: MQTT 3.1.1, fixed id, persistent session, manual acknowledgment."""
    import paho.mqtt.client as mqtt

    return mqtt.Client(callback_api_version=mqtt.CallbackAPIVersion.VERSION2,
                       client_id=client_id, clean_session=False,
                       protocol=mqtt.MQTTv311, manual_ack=True)


def _failed(reason_code):
    flag = getattr(reason_code, "is_failure", None)
    return bool(flag) if flag is not None else reason_code != 0


class Subscriber:
    """Message handling and retry logic. ``client`` is paho-like (tests pass a fake)."""

    def __init__(self, ledger, writer, client=None, root=DEFAULT_ROOT, retry_s=DEFAULT_RETRY_S,
                 allow_real=False):
        validate_topic_root(root)
        self.ledger = ledger
        self.writer = writer
        self.client = client
        self.root = root
        self.topic = subscription_topic(root)
        self.retry_s = retry_s
        self.allow_real = allow_real
        self.stats = {"messages": 0, "new": 0, "duplicate": 0, "conflict": 0, "rejected": 0,
                      "stored": 0, "store_failed": 0, "ledger_errors": 0, "acks": 0}
        self._stop = False

    # ---- paho callbacks (VERSION2) ------------------------------------------------
    def on_connect(self, client, userdata, flags, reason_code, properties=None):
        if _failed(reason_code):
            log.warning("connect refused by broker: %s", reason_code)
            return
        result = client.subscribe(self.topic, qos=1)
        log.info("connected (session present=%s); subscribe %s qos 1 -> %s",
                 getattr(flags, "session_present", None), self.topic, result)

    def on_disconnect(self, client, userdata, flags=None, reason_code=None, properties=None):
        log.info("disconnected: %s", reason_code)

    def on_message(self, client, userdata, message):
        try:
            topic = message.topic
        except UnicodeDecodeError:
            topic = "<topic is not UTF-8>"
        self.handle(topic, message.payload, message.mid, message.qos)

    # ---- one message --------------------------------------------------------------
    def handle(self, topic, payload, mid=None, qos=1):
        """Process one message; returns new|duplicate|conflict|rejected|ledger_error. Never raises."""
        self.stats["messages"] += 1
        try:
            record = admit(topic, payload, root=self.root, allow_real=self.allow_real)
        except RecordError as exc:
            return self._reject(exc.code, topic, payload, mid, qos, exc.message)
        except Exception as exc:  # noqa: BLE001  a bad payload must never crash the subscriber
            return self._reject("invalid_json", topic, payload, mid, qos,
                                f"{type(exc).__name__} while admitting")
        sample_id = record["sample_id"]
        try:
            result = self.ledger.observe(record)  # committed before return
        except Exception as exc:  # noqa: BLE001
            self.stats["ledger_errors"] += 1
            log.error("ledger observe failed for %s (%s: %s); not acknowledged, the broker keeps it",
                      sample_id, type(exc).__name__, exc)
            return "ledger_error"
        self.stats[result] += 1
        if result == "conflict":
            log.warning("CONFLICT %s: same sample_id, different content; not written", sample_id)
        elif self._still_received(sample_id):
            self.store(record)
        else:
            log.info("duplicate %s already stored", sample_id)
        self._ack(mid, qos)
        return result

    def _reject(self, code, topic, payload, mid, qos, why):
        if code not in RECORD_ERROR_CODES:
            code = "invalid_json"
        try:
            self.ledger.reject(code, topic if isinstance(topic, str) else repr(topic),
                               bytes(payload) if isinstance(payload, (bytes, bytearray)) else b"")
        except Exception as exc:  # noqa: BLE001
            self.stats["ledger_errors"] += 1
            log.error("ledger reject failed (%s: %s); not acknowledged", type(exc).__name__, exc)
            return "ledger_error"
        self.stats["rejected"] += 1
        log.warning("REJECT %s on %s: %s", code, topic, why)
        self._ack(mid, qos)
        return "rejected"

    def _still_received(self, sample_id):
        row = self.ledger.get(sample_id)
        return row is not None and row["state"] == "received"

    def _ack(self, mid, qos):
        if self.client is None or mid is None or qos == 0:
            return
        try:
            self.client.ack(mid, qos)
            self.stats["acks"] += 1
        except Exception as exc:  # noqa: BLE001
            log.error("ack for mid %s failed (%s: %s)", mid, type(exc).__name__, exc)

    # ---- storing --------------------------------------------------------------------
    def store(self, record):
        """to_point -> write -> confirm -> mark_stored. True when stored; never raises."""
        sample_id = record.get("sample_id")
        try:
            point = to_point(record)
            if (point.bucket != BUCKETS[record["source"]]
                    or (point.bucket != SIM_BUCKET and not self.allow_real)):
                if self.allow_real:
                    log.error("refusing to write %s: source %s requires bucket %s, got %s",
                              sample_id, record["source"], BUCKETS[record["source"]], point.bucket)
                else:
                    log.error("refusing to write %s to bucket %s (only %s in this build)",
                              sample_id, point.bucket, SIM_BUCKET)
                self.stats["store_failed"] += 1
                return False
            written = self.writer.write(point.bucket, point.line)
            if not written.ok:
                log.warning("write failed for %s: status=%s %s; stays received",
                            sample_id, written.status, written.detail)
                self.stats["store_failed"] += 1
                return False
            if not self.writer.confirm(point.bucket, sample_id, record["received_at"]):
                log.warning("write of %s not confirmed by query; stays received", sample_id)
                self.stats["store_failed"] += 1
                return False
            self.ledger.mark_stored(sample_id)
        except Exception as exc:  # noqa: BLE001  a storage failure leaves the row received
            log.warning("store of %s failed (%s: %s); stays received",
                        sample_id, type(exc).__name__, exc)
            self.stats["store_failed"] += 1
            return False
        self.stats["stored"] += 1
        log.info("stored %s", sample_id)
        return True

    def retry_pending(self):
        """One retry pass over ``Ledger.pending()``. Returns (tried, stored)."""
        try:
            pending = self.ledger.pending()
        except Exception as exc:  # noqa: BLE001
            log.error("ledger pending() failed (%s: %s)", type(exc).__name__, exc)
            return 0, 0
        stored = 0
        for record in pending:
            if self._stop:
                break
            stored += bool(self.store(record))
        if pending:
            log.info("retry pass: %d pending, %d stored", len(pending), stored)
        return len(pending), stored

    # ---- main loop -------------------------------------------------------------------
    def request_stop(self, signum=None, frame=None):
        self._stop = True

    def run(self, host="127.0.0.1", port=LOCAL_PORT, clock=time.monotonic):
        """Connect, then loop until ``request_stop`` (SIGTERM/SIGINT). Returns 0."""
        client = self.client
        client.on_connect = self.on_connect
        client.on_disconnect = self.on_disconnect
        client.on_message = self.on_message
        client.connect_async(host, port, keepalive=KEEPALIVE_S)  # stores the address only
        connected = False
        backoff = 0.0
        next_connect = clock()
        next_retry = clock()
        while not self._stop:
            now = clock()
            if not connected and now >= next_connect:
                try:
                    client.reconnect()  # opens the socket and sends CONNECT
                    connected = True
                    backoff = 0.0
                except Exception as exc:  # noqa: BLE001  broker down: back off 1, 2, 4 ... 30 s
                    backoff = min(30.0, backoff * 2 or 1.0)
                    next_connect = now + backoff
                    log.warning("broker not reachable (%s: %s); retry in %.0f s",
                                type(exc).__name__, exc, backoff)
            if connected:
                try:
                    rc = client.loop(timeout=0.5)
                except Exception as exc:  # noqa: BLE001
                    rc = exc
                if rc != 0:
                    connected = False
                    backoff = min(30.0, backoff * 2 or 1.0)
                    next_connect = clock() + backoff
                    log.warning("connection lost (%s); reconnect in %.0f s", rc, backoff)
            else:
                time.sleep(0.2)
            if clock() >= next_retry:
                self.retry_pending()
                next_retry = clock() + self.retry_s
        try:
            client.disconnect()
        except Exception:  # noqa: BLE001
            pass
        return 0


def install_signal_handlers(subscriber):
    signal.signal(signal.SIGTERM, subscriber.request_stop)
    signal.signal(signal.SIGINT, subscriber.request_stop)


def main(argv=None):
    parser = argparse.ArgumentParser(prog="python -m ecoflow_ref.subscriber",
                                     description="SIMULATED telemetry: local broker -> ledger -> InfluxDB.")
    parser.add_argument("--allow-real", action="store_true",
                        help="admit REAL records into ecoflow_real only (default: off)")
    parser.add_argument("--run-dir", default="run")
    parser.add_argument("--ledger", default=None, help="default <run-dir>/ledger.sqlite")
    parser.add_argument("--host", default=os.environ.get("MQTT_HOST") or "127.0.0.1")
    parser.add_argument("--port", type=int, default=int(os.environ.get("MQTT_PORT") or LOCAL_PORT))
    parser.add_argument("--root", default=os.environ.get("MQTT_TOPIC_ROOT") or DEFAULT_ROOT)
    parser.add_argument("--retry-s", type=float, default=DEFAULT_RETRY_S)
    parser.add_argument("--log-file", default=None)
    args = parser.parse_args(argv)
    if args.host not in LOOPBACK_HOSTS:
        parser.error("--host must be a loopback address in this build")
    validate_topic_root(args.root)

    handlers = [logging.StreamHandler(sys.stderr)]  # with --log-file, stderr keeps only crashes
    if args.log_file:
        Path(args.log_file).parent.mkdir(parents=True, exist_ok=True)
        handlers = [logging.FileHandler(args.log_file, encoding="utf-8")]
    logging.basicConfig(level=logging.INFO, handlers=handlers,
                        format="%(asctime)s %(levelname)s subscriber %(message)s")

    from .influx_writer import load_local_config, writer_from_config

    writer = writer_from_config(load_local_config(args.run_dir))
    ledger = Ledger(args.ledger or str(Path(args.run_dir) / "ledger.sqlite"))
    subscriber = Subscriber(ledger, writer, build_client(), root=args.root, retry_s=args.retry_s,
                            allow_real=args.allow_real)
    install_signal_handlers(subscriber)
    log.info("%s subscriber start: pid %d, broker %s:%d, topic %s, ledger %s",
             "REAL-enabled" if args.allow_real else "SIMULATED", os.getpid(), args.host, args.port, subscriber.topic, ledger.path)
    try:
        subscriber.run(args.host, args.port)
        subscriber.retry_pending()
        log.info("stopping: stats %s", subscriber.stats)
        log.info("ledger counts %s", ledger.counts())
    finally:
        ledger.close()
    log.info("stopped cleanly")
    return 0


if __name__ == "__main__":
    sys.exit(main())
