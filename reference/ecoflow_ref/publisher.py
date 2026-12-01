"""MQTT publisher for the offline reference build (step 7).

It replaces the legacy ``src/mqtt_publisher.py`` without editing it. Five legacy defects are fixed here:

1. Config names: AWS mode reads ``AWS_ROOT_CA``, ``AWS_CERT`` and ``AWS_PRIVATE_KEY``, the names in ``.env.example``.
2. ``MQTT_HOST``, ``MQTT_PORT`` and ``MQTT_TOPIC_ROOT`` are honoured; nothing is hard-coded.
3. One client and one connection per ``Publisher``, however many records are sent.
4. CONNACK and PUBACK waits have a time limit (``timeout_s``). Synchronous client,
   factory, cleanup and lock calls have no enforced total deadline.
5. ``close()`` always disconnects and stops the network thread, also after an error.

This module never reads a ``.env`` file: ``PublisherConfig.from_env`` reads only the mapping it is given (or ``os.environ``).
paho-mqtt is imported only when the default client factory is called, so the module imports without it.

AWS mode is switched off in this build: it needs ``ECOFLOW_REF_ALLOW_AWS=1`` and no task sets that flag.
Real and simulated records use separate topics.

A note on duplicates: after TIMEOUT the message may still sit in the client's queue and reach the broker later.
The producer's outbox keeps the row pending and sends it again, so the same ``sample_id`` can arrive twice.
That is expected; the future subscriber must deduplicate through the ledger by
``sample_id`` (ledger behavior tested in step 12).
"""

import math
import os
import threading
from dataclasses import dataclass, field

from . import normalizer
from .common import Outcome, PublishResult, canonical_json
from .storage import validate_topic_root

LOOPBACK_HOSTS = ("127.0.0.1", "::1", "localhost")
LOCAL_PORT = 18831
AWS_PORT = 8883
LABELS = {"simulated": "SIMULATED", "real": "REAL"}
ONLINE = canonical_json({"online": True})
OFFLINE = canonical_json({"online": False})
_RC_SUCCESS = 0
_RC_NO_CONN = 4  # paho MQTT_ERR_NO_CONN


class ConfigError(ValueError):
    """The publisher settings are missing, malformed or not allowed in this build."""


def _get(env, name, default=None):
    value = env.get(name)
    return default if value is None or value == "" else value


def _port(text, default):
    if text is None:
        return default
    try:
        port = int(str(text), 10)
    except ValueError:
        raise ConfigError(f"MQTT_PORT is not a number: {text!r}") from None
    return port


@dataclass(frozen=True)
class PublisherConfig:
    mode: str = "local"
    host: str = "127.0.0.1"
    port: int = LOCAL_PORT
    topic_root: str = "solar/"
    station_id: str = "sim-delta2-01"
    client_id: str = "ecoflow-ref-publisher"
    ca_path: str | None = None
    cert_path: str | None = None
    key_path: str | None = None

    allow_aws: bool = field(default=False, init=False, repr=False)

    def validate(self):
        """Check every construction path before a client can be created."""
        if self.mode not in ("local", "aws"):
            raise ConfigError("MQTT_MODE must be local or aws")
        if self.mode == "local" and self.host not in LOOPBACK_HOSTS:
            raise ConfigError("local mode requires a loopback MQTT_HOST")
        if type(self.port) is not int or not 1 <= self.port <= 65535:
            raise ConfigError("MQTT_PORT must be an integer from 1 through 65535")
        try:
            validate_topic_root(self.topic_root)
        except ValueError as exc:
            raise ConfigError(str(exc)) from None
        if type(self.station_id) is not str or not normalizer.STATION_ID_RE.fullmatch(self.station_id):
            raise ConfigError("STATION_ID has characters that are not allowed, or is too long")
        if self.mode == "aws":
            if self.allow_aws is not True:
                raise ConfigError("AWS mode is switched off in this build")
            required = {"AWS_IOT_ENDPOINT": self.host, "AWS_ROOT_CA": self.ca_path,
                        "AWS_CERT": self.cert_path, "AWS_PRIVATE_KEY": self.key_path}
            missing = sorted(name for name, value in required.items()
                             if type(value) is not str or not value)
            if missing:
                raise ConfigError("AWS mode needs " + ", ".join(missing))

    @classmethod
    def from_env(cls, env=None):
        """Read the given mapping (or os.environ), then validate without opening files."""
        env = os.environ if env is None else env
        mode = _get(env, "MQTT_MODE", "local")
        aws = mode == "aws"
        config = cls(
            mode=mode,
            host=_get(env, "AWS_IOT_ENDPOINT", "") if aws else _get(env, "MQTT_HOST", "127.0.0.1"),
            port=_port(_get(env, "MQTT_PORT"), AWS_PORT if aws else LOCAL_PORT),
            topic_root=_get(env, "MQTT_TOPIC_ROOT", "solar/"),
            station_id=_get(env, "STATION_ID", "sim-delta2-01"),
            client_id=_get(env, "MQTT_CLIENT_ID", "ecoflow-ref-publisher"),
            ca_path=_get(env, "AWS_ROOT_CA") if aws else None,
            cert_path=_get(env, "AWS_CERT") if aws else None,
            key_path=_get(env, "AWS_PRIVATE_KEY") if aws else None)
        object.__setattr__(config, "allow_aws", env.get("ECOFLOW_REF_ALLOW_AWS") == "1")
        config.validate()
        return config


def telemetry_topic(root, station_id, source):
    if source not in normalizer.SOURCES:
        raise ValueError(f"source must be one of {normalizer.SOURCES}")
    return f"{root}site/{station_id}/telemetry/ecoflow_v1/{source}"


def status_topic(root, station_id):
    return f"{root}site/{station_id}/status"


def _paho_client(config):
    """Default client factory. paho is imported here, not when this module is imported."""
    import paho.mqtt.client as mqtt

    return mqtt.Client(callback_api_version=mqtt.CallbackAPIVersion.VERSION2, client_id=config.client_id)


def _check_timeout(timeout_s):
    ok = isinstance(timeout_s, (int, float)) and not isinstance(timeout_s, bool) and math.isfinite(timeout_s) and timeout_s > 0
    if not ok:
        raise ValueError("timeout_s must be a finite number above 0")


def _failed(reason_code):
    flag = getattr(reason_code, "is_failure", None)
    return bool(flag) if flag is not None else reason_code != 0


class Publisher:
    """One MQTT client for many records. ``client_factory(config)`` returns a paho-like client (tests pass a fake)."""

    def __init__(self, config, client_factory=None):
        config.validate()
        self.config = config
        self._factory = client_factory or _paho_client
        self._status_topic = status_topic(config.topic_root, config.station_id)
        self._client = None
        self._lock = threading.Lock()
        self._connected = threading.Event()
        self._started = False
        self._closed = False
        self._ack_lock = threading.Lock()
        self._active_publishes = 0
        self._failed_acks = {}

    # --- callbacks (paho callback API version 2); they run on the client's network thread
    def _on_connect(self, client, userdata, flags, reason_code, properties=None):
        if _failed(reason_code):
            return
        self._connected.set()
        try:
            client.publish(self._status_topic, ONLINE, qos=1, retain=True)
        except Exception:  # noqa: BLE001  a status message must never break the network thread
            pass

    def _on_disconnect(self, client, userdata, flags=None, reason_code=None, properties=None):
        self._connected.clear()

    def _on_publish(self, client, userdata, mid, reason_code, properties=None):
        # paho completes MQTTMessageInfo even when a PUBACK rejects the message.
        # Capture callbacks before publish() returns too; do not hold this lock
        # across client calls (paho has its own locks on the network thread).
        with self._ack_lock:
            if self._active_publishes and _failed(reason_code):
                self._failed_acks[mid] = True

    def _build(self):
        cfg = self.config
        client = self._factory(cfg)
        client.will_set(self._status_topic, payload=OFFLINE, qos=1, retain=True)
        client.reconnect_delay_set(min_delay=1, max_delay=30)
        if cfg.mode == "aws":
            client.tls_set(ca_certs=cfg.ca_path, certfile=cfg.cert_path, keyfile=cfg.key_path)
        client.on_connect = self._on_connect
        client.on_disconnect = self._on_disconnect
        client.on_publish = self._on_publish
        return client

    def connect(self, timeout_s=5.0):
        """Start the connection and wait at most ``timeout_s`` for the broker's CONNACK. True when connected."""
        _check_timeout(timeout_s)
        try:
            with self._lock:
                if self._closed:
                    return False
                if self._client is None:
                    self._client = self._build()
                if not self._started:
                    self._client.connect_async(self.config.host, self.config.port, keepalive=60)
                    self._client.loop_start()
                    self._started = True
        except Exception:  # noqa: BLE001  never raises for a runtime failure
            return False
        return self._connected.wait(timeout_s)

    def publish(self, record, timeout_s=5.0):
        """Send one normalized record. ACKED only after the broker's PUBACK, waiting at most ``timeout_s``."""
        _check_timeout(timeout_s)
        sample_id = record.get("sample_id") if isinstance(record, dict) else None
        if not isinstance(sample_id, str) or not normalizer._SAMPLE_ID_RE.fullmatch(sample_id):
            return PublishResult(Outcome.REFUSED, None, detail="no valid sample_id")
        if record.get("station_id") != self.config.station_id:
            return PublishResult(Outcome.REFUSED, sample_id, detail="record is for another station")
        source = record.get("source")
        if not isinstance(source, str) or source not in LABELS or record.get("label") != LABELS[source]:
            return PublishResult(Outcome.REFUSED, sample_id, detail="label does not match source")
        if (sample_id.split(":", 1)[0] != source
                or record.get("simulated") is not (source == "simulated")):
            return PublishResult(Outcome.REFUSED, sample_id, detail="sample provenance does not match source")
        client = self._client
        if client is None or self._closed or not self._connected.is_set():
            return PublishResult(Outcome.NOT_CONNECTED, sample_id, detail="not connected")
        mid = None
        with self._ack_lock:
            self._active_publishes += 1
        try:
            topic = telemetry_topic(self.config.topic_root, self.config.station_id, source)
            info = client.publish(topic, canonical_json(record), qos=1, retain=False)
            mid = getattr(info, "mid", None)
            if info.rc == _RC_NO_CONN:
                return PublishResult(Outcome.NOT_CONNECTED, sample_id, mid, "client reports no connection")
            if info.rc != _RC_SUCCESS:
                return PublishResult(Outcome.ERROR, sample_id, mid, f"client refused the message (rc={info.rc})")
            info.wait_for_publish(timeout_s)
            if info.is_published():
                with self._ack_lock:
                    if self._failed_acks.get(mid):
                        return PublishResult(Outcome.ERROR, sample_id, mid, "broker rejected PUBACK")
                return PublishResult(Outcome.ACKED, sample_id, mid)
            return PublishResult(Outcome.TIMEOUT, sample_id, mid, f"no PUBACK within {timeout_s} s")
        except Exception as exc:  # noqa: BLE001  never raises for a runtime failure
            return PublishResult(Outcome.ERROR, sample_id, detail=type(exc).__name__)
        finally:
            with self._ack_lock:
                self._failed_acks.pop(mid, None)
                self._active_publishes -= 1
                if not self._active_publishes:
                    self._failed_acks.clear()

    def close(self, timeout_s=5.0):
        """Publish the offline status, disconnect and stop the network thread. Safe to call twice."""
        _check_timeout(timeout_s)
        with self._lock:
            if self._closed:
                return
            self._closed = True
            client = self._client
        if client is None:
            return
        try:
            if self._connected.is_set():
                client.publish(self._status_topic, OFFLINE, qos=1, retain=True).wait_for_publish(timeout_s)
        except Exception:  # noqa: BLE001  the two steps below must run whatever happened here
            pass
        for step in (client.disconnect, client.loop_stop):
            try:
                step()
            except Exception:  # noqa: BLE001
                pass
        self._connected.clear()

    def __enter__(self):
        return self

    def __exit__(self, *exc):
        self.close()
        return False
