"""Bounded, owner-gated MQTT experiment for passive listening or GET requests.

No network or credential-file access by default. Mock mode permits IPv4 loopback
only and uses synthetic credentials. See MQTT_EXPERIMENT.md for the unverified
DELTA 2 request envelope and the distinction between receipt and measurement age.
"""
import argparse
from datetime import datetime, timezone
import hashlib
import hmac
import http.client
import json
import math
import os
import re
import secrets
import signal
import ssl
import struct
import sys
import time

from .first_contact import Config, ProbeError, Redactor, endpoint, load_config

CERT_PATH = '/iot-open/sign/certification'
QUOTAS = ('pd.wattsInSum', 'pd.wattsOutSum', 'inv.inputWatts',
          'inv.outputWatts', 'bms_emsStatus.lcdShowSoc', 'pd.remainTime')
VALUE_ALLOWLIST = {
    'pdStatus': ('wattsInSum', 'wattsOutSum', 'inputWatts', 'outputWatts', 'soc', 'remainTime'),
    'invStatus': ('inputWatts', 'outputWatts'),
    'bmsStatus': ('soc', 'f32ShowSoc', 'inputWatts', 'outputWatts'),
    'emsStatus': ('lcdShowSoc', 'f32LcdShowSoc', 'chgState', 'chgLinePlug', 'sysChgDsgState'),
    'mpptStatus': ('inWatts',),
}
MAX_BYTES = 65536


class Deadline(BaseException):
    pass


class ExperimentError(ProbeError):
    """Expected failure with a fixed, safe-to-log code."""

    def __init__(self, code):
        super().__init__(code)
        self.code = code


def stop_alarm():
    # A process-directed alarm can reach another thread and queue a Python
    # handler on the main thread even when its own mask blocks SIGALRM.
    signal.pthread_sigmask(signal.SIG_BLOCK, {signal.SIGALRM})
    signal.setitimer(signal.ITIMER_REAL, 0)
    signal.signal(signal.SIGALRM, signal.SIG_IGN)


def bounded_number(value):
    number = float(value)
    if not math.isfinite(number) or not 0 < number <= 300:
        raise argparse.ArgumentTypeError('must be finite, greater than zero and at most 300')
    return number


def port_number(value):
    port = int(value)
    if not 1 <= port <= 65535:
        raise argparse.ArgumentTypeError('invalid port')
    return port


def subscription_kinds(passive):
    return ('quota', 'status') if passive else ('quota', 'status', 'get_reply')


def plan(args):
    result = {
        'mode': 'synthetic-loopback' if args.mock_port else 'owner-supervised-live',
        'trial': 'passive' if args.passive else 'get',
        'duration_s': args.duration, 'interval_s': None if args.passive else args.interval,
        'max_gets': 0 if args.passive else math.ceil(args.duration / args.interval),
        'app': 'closed throughout; owner observes device display independently',
        'certification': 'one signed GET ' + CERT_PATH + '; no redirects/retries',
        'headers': {k: '***' for k in ('accessKey', 'nonce', 'timestamp', 'sign')},
        'secret_key': '***', 'broker': '***', 'certificateAccount': '***',
        'certificatePassword': '***', 'client_id': '***', 'serial': '***',
        'subscribe': ['/open/***/***/' + kind for kind in subscription_kinds(args.passive)],
        'publish_topic': None if args.passive else '/open/***/***/get',
        'proposed_unverified_payload': None if args.passive else get_payload('request-N'),
        'policy': ('subscribe only; no MQTT publishes or reconnects' if args.passive else
                   'QoS 0 GET, retain false, wait for SUBACK; one pending GET; no reconnect'),
        'measurement_age': 'unknown; receipt time does not establish measurement time',
        'logging': 'JSONL UTC + elapsed + field paths/change evidence; no raw values/credentials',
    }

    if args.record_values and not args.passive:
        # Mirror main(): a GET run refuses the flag, so do not plan values for it.
        result['record_values'] = 'refused: requires --passive; GET remains blocked (F2)'
    elif args.record_values:
        result['value_allowlist'] = VALUE_ALLOWLIST
        result['logging'] = ('JSONL field paths/change evidence + allowlisted numbers only; '
                             'finite int/float, not bool, abs <= 1e6; otherwise invalid; '
                             'no raw credentials/source strings; measurement age unknown')
    return result


def get_payload(request_id):
    # Proposed common selected-quota envelope. No DELTA Pro operateType or
    # app-emulation/wakeup command. Device support/cache bypass remain untested.
    return {'id': request_id, 'version': '1.0', 'from': 'VPP',
            'params': {'quotas': list(QUOTAS)}}


def certification(cfg, mock, journal=None):
    scheme, host, port = endpoint(cfg.host)
    if mock and (scheme != 'http' or host != '127.0.0.1'):
        raise ProbeError('Mock certification requires literal IPv4 loopback.')
    if not mock and scheme != 'https':
        raise ProbeError('Live certification requires approved HTTPS region.')
    headers = {'accessKey': cfg.access, 'nonce': str(secrets.randbelow(900000) + 100000),
               'timestamp': str(time.time_ns() // 1_000_000)}
    canonical = '&'.join(f'{k}={headers[k]}' for k in sorted(headers))
    headers['sign'] = hmac.new(cfg.secret.encode(), canonical.encode(), hashlib.sha256).hexdigest()
    if journal is not None:
        journal.red.values.append(headers['sign'])
    conn = (http.client.HTTPConnection if mock else http.client.HTTPSConnection)(host, port, timeout=10)
    try:
        conn.request('GET', CERT_PATH, headers=headers)
        response = conn.getresponse()
        if response.status != 200:
            raise ProbeError('Certification HTTP failure; stop without retry/redirect.')
        raw = response.read(MAX_BYTES + 1)
        if len(raw) > MAX_BYTES:
            raise ProbeError('Certification reply too large.')
        data = json.loads(raw)
        if not isinstance(data, dict) or str(data.get('code')) != '0':
            raise ProbeError('Certification denied; stop without retry.')
        data = data.get('data')
        if not isinstance(data, dict):
            raise ProbeError('Malformed certification.')
        account, password, url = (data.get(k) for k in ('certificateAccount', 'certificatePassword', 'url'))
        if (not isinstance(account, str) or not re.fullmatch(r'[A-Za-z0-9_.@-]{1,256}', account)
                or not isinstance(password, str) or not password or len(password) > 1024
                or not isinstance(url, str)):
            raise ProbeError('Malformed certification credentials.')
        # Vendor docs return a hostname in url, not an arbitrary URI. Fail closed.
        if not re.fullmatch(r'[A-Za-z0-9.-]{1,253}', url):
            raise ProbeError('Certification broker hostname refused.')
        port = int(data.get('port', 0))
        if not 1 <= port <= 65535:
            raise ProbeError('Certification port refused.')
        if mock:
            if url != '127.0.0.1' or data.get('protocol') != 'mqtt':
                raise ProbeError('Mock broker must be literal IPv4 loopback with mqtt protocol.')
        elif (data.get('protocol') != 'mqtts' or
              not url.endswith('.ecoflow.com')):
            raise ProbeError('Live broker requires mqtts and an EcoFlow hostname; no guessed fallback.')
        return account, password, url, port
    except BaseException:
        stop_alarm()
        raise
    finally:
        cleanup_mask = signal.pthread_sigmask(signal.SIG_BLOCK, {signal.SIGALRM})
        try:
            conn.close()
        finally:
            signal.pthread_sigmask(signal.SIG_SETMASK, cleanup_mask)


class Journal:
    def __init__(self, stream, cfg, started, duration=300, record_values=False):
        self.record_values = record_values
        self.stream, self.started = stream, started
        self.deadline = started + duration
        self.phase = 'certification'
        self.red = Redactor(cfg)
        self.red.values.append(cfg.sn)
        self.previous = {}
        self.count = 0
        self.last_payload = {}

    def emit(self, event, **fields):
        self.count += 1
        if self.count > 5000 and event != 'stop':
            raise ProbeError('Event budget exhausted.')
        record = {'utc': datetime.now(timezone.utc).isoformat(),
                  'elapsed_s': round(time.monotonic() - self.started, 3), 'event': event, **fields}
        self.stream.write(self.red.text(json.dumps(record, sort_keys=True)) + '\n')
        self.stream.flush()

    def message(self, kind, message, pending):
        if len(message.payload) > MAX_BYTES:
            self.emit('invalid_message', topic=kind, reason='too_large')
            return False
        try:
            body = json.loads(message.payload)
            if not isinstance(body, dict) or not isinstance(body.get('params', {}), dict):
                raise ValueError()
            fields = {}
            def walk(obj, prefix='', depth=0):
                if depth > 8:
                    raise ValueError()
                for key, value in obj.items():
                    if not isinstance(key, str) or len(key) > 128:
                        raise ValueError()
                    name = prefix + key
                    if isinstance(value, dict):
                        walk(value, name + '.', depth + 1)
                    else:
                        if len(fields) >= 512:
                            raise ValueError()
                        fields[name] = hashlib.sha256(json.dumps(value, sort_keys=True).encode()).hexdigest()
            walk(body.get('params', {}))
        except (ValueError, TypeError, RecursionError):
            self.emit('invalid_message', topic=kind, reason='shape_or_json')
            return False
        # Preserve module-local names. No unsupported module->HTTP mapping.
        module = {k: body[k] for k in ('moduleType', 'typeCode') if type(body.get(k)) is int}
        type_code = body.get('typeCode')
        if isinstance(type_code, str) and re.fullmatch(r'[A-Za-z0-9_]{1,32}', type_code):
            module['typeCode'] = type_code
        scope = (kind, tuple(sorted(module.items())))
        digest = hashlib.sha256(message.payload).digest()
        repeated = self.last_payload.get(scope) == digest
        self.last_payload[scope] = digest
        prior = self.previous.setdefault(scope, {})
        changed = sorted(k for k, value in fields.items() if prior.get(k) != value)
        prior.update(fields)
        matched = (kind == 'get_reply' and pending is not None and
                   str(body.get('id')) == pending and not message.retain)
        source_time = body.get('time')
        reply_code = body.get('code')
        if isinstance(reply_code, str) and re.fullmatch(r'-?[0-9]{1,8}', reply_code):
            reply_code = int(reply_code)
        recorded = {}
        if self.record_values:
            params = body.get('params', {})
            for field in VALUE_ALLOWLIST.get(module.get('typeCode'), ()):
                if field in params:
                    value = params[field]
                    # Bound integers before isfinite: arbitrarily large JSON ints
                    # must not overflow float conversion. Never traverse objects.
                    recorded[field] = (value if type(value) in (int, float)
                                       and abs(value) <= 1e6 and math.isfinite(value)
                                       else 'invalid')
        self.emit('message', topic=kind, module=module, fields=sorted(fields),
                  identical_payload=repeated,
                  reply_code=reply_code if type(reply_code) is int else None,
                  changed_fields=changed, retained=bool(message.retain), duplicate=bool(message.dup),
                  correlated=matched, measurement_age='unknown',
                  source_time_unvalidated=source_time if type(source_time) in (int, float) and math.isfinite(source_time) else None,
                  **({'values': recorded} if self.record_values else {}),
                  **({'status': body['params'].get('status')}
                     if kind == 'status' and type(body.get('params', {}).get('status')) is int
                     and body['params']['status'] in (0, 1) else {}))
        return matched


def run(args, cfg, journal):
    import paho.mqtt.client as mqtt
    account, password, host, port = certification(cfg, bool(args.mock_port), journal)
    journal.red.values.extend((account, password, args.client_id, host))
    journal.emit('certification_ok')
    base = f'/open/{account}/{cfg.sn}'
    topic_kinds = subscription_kinds(args.passive)
    topics = {base + '/' + kind: kind for kind in topic_kinds}
    journal.phase = 'mqtt_connect'
    client = mqtt.Client(mqtt.CallbackAPIVersion.VERSION2, client_id=args.client_id,
                         protocol=mqtt.MQTTv311, reconnect_on_failure=False)
    client.username_pw_set(account, password)
    client.connect_timeout = 10
    if not args.mock_port:
        client.tls_set()  # system trust store + hostname/certificate verification
    state = {'ready': False, 'sub_mid': None, 'pending': None, 'sent': 0}

    def connected(c, userdata, flags, reason, properties):
        if reason != 0:
            journal.emit('connack_refused', code=reason.value)
            raise ExperimentError('connack_refused')
        journal.emit('connected')
        journal.phase = 'subscribe'
        rc, mid = c.subscribe([(topic, 0) for topic in topics])
        if rc != mqtt.MQTT_ERR_SUCCESS:
            journal.emit('subscribe_failed', code=int(rc))
            raise ExperimentError('subscribe_failed')
        state['sub_mid'] = mid
        journal.phase = 'await_suback'
        journal.emit('subscribe_queued', topics=list(topic_kinds))

    def subscribed(c, userdata, mid, reasons, properties):
        matches = mid == state['sub_mid']
        if not matches or len(reasons) != len(topic_kinds):
            journal.emit('suback_mismatch', packet_id_matches=matches,
                         result_count=len(reasons))
            raise ExperimentError('suback_mismatch')
        journal.emit('suback', codes={kind: result.value
                                     for kind, result in zip(topic_kinds, reasons)})
        if any(result.is_failure for result in reasons):
            raise ExperimentError('suback_rejected')
        state['ready'] = True
        journal.phase = 'collect'
        journal.emit('subscribed')

    def received(c, userdata, message):
        if message.topic not in topics:
            return
        if journal.message(topics[message.topic], message, state['pending']):
            state['pending'] = None

    def disconnected(c, userdata, flags, reason, properties):
        journal.emit('disconnected', code=reason.value)
        raise ExperimentError('mqtt_disconnected')

    def logged(c, userdata, level, buf):
        # Never emit buf: every other paho log line may contain identifiers.
        if buf == 'Sending PINGREQ':
            journal.emit('ping_sent')
        elif buf == 'Received PINGRESP':
            journal.emit('ping_ack')

    def pump(timeout):
        rc = client.loop(timeout=timeout)
        if rc != mqtt.MQTT_ERR_SUCCESS:
            journal.emit('mqtt_loop_failed', code=int(rc))
            raise ExperimentError('mqtt_loop_failed')

    client.on_connect, client.on_subscribe = connected, subscribed
    client.on_message, client.on_disconnect = received, disconnected
    client.on_log = logged
    # Both controls derive from the same deadline; reserve a small cleanup margin.
    deadline = journal.deadline - min(0.05, args.duration / 10)
    try:
        client.connect(host, port, keepalive=30)
        setup_deadline = min(deadline, time.monotonic() + 10)
        while not state['ready']:
            now = time.monotonic()
            if now >= deadline:
                return 'duration_cap'
            if now >= setup_deadline:
                raise ExperimentError('mqtt_setup_timeout')
            pump(min(0.05, setup_deadline - now))
        if args.passive:
            while time.monotonic() < deadline:
                pump(min(0.1, max(0, deadline - time.monotonic())))
            return 'duration_cap'
        origin = time.monotonic()
        slot = 0
        while time.monotonic() < deadline:
            now = time.monotonic()
            if (now >= origin + slot * args.interval
                    and state['sent'] < math.ceil(args.duration / args.interval)):
                if state['pending'] is not None:
                    journal.emit('reply_timeout')
                    state['pending'] = None
                # Skip missed slots instead of catching up in bursts.
                slot = int((now - origin) // args.interval) + 1
                request_id = str(time.time_ns())
                payload = get_payload(request_id)
                # The only publish in this module: exact GET topic, fixed read envelope.
                result = client.publish(base + '/get', json.dumps(payload), qos=0, retain=False)
                if result.rc != mqtt.MQTT_ERR_SUCCESS:
                    journal.emit('get_publish_failed', code=int(result.rc))
                    raise ExperimentError('get_publish_failed')
                state['pending'] = request_id
                state['sent'] += 1
                journal.emit('get_sent', sequence=state['sent'])
            # Exhausting the publish budget still allows reply collection to the cap.
            wake = deadline if state['sent'] >= math.ceil(args.duration / args.interval) else min(
                deadline, origin + slot * args.interval)
            pump(min(0.05, max(0, wake - time.monotonic())))
        return 'duration_cap'
    finally:
        stop_alarm()
        # No network thread, reconnect, or blocking shutdown loop.
        client.on_disconnect = None
        client.on_log = None
        try:
            client.disconnect()
        finally:
            if state['pending'] is not None:
                state['pending'] = None
                journal.emit('reply_timeout')


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--dry-run', action='store_true')
    parser.add_argument('--passive', action='store_true', help='subscribe to quota and status without publishing')
    parser.add_argument('--record-values', action='store_true',
                        help='passive only: save bounded allowlisted numbers (measurement age unknown)')
    parser.add_argument('--owner-go', action='store_true', help='fresh owner authorization for THIS sitting')
    parser.add_argument('--app-closed', action='store_true', help='owner confirms app closed throughout')
    parser.add_argument('--duration', type=bounded_number, default=300.0)
    parser.add_argument('--interval', type=bounded_number, default=30.0)
    parser.add_argument('--client-id', default='')
    parser.add_argument('--mock-port', type=port_number, help='synthetic HTTP certification on 127.0.0.1 only')
    parser.add_argument('--log', help='new JSONL file; mode 600, refuses overwrite/symlink')
    args = parser.parse_args(argv)
    if not args.passive and args.interval < (0.1 if args.mock_port else 5):
        parser.error('interval minimum: live 5 s; synthetic mock 0.1 s')
    if args.dry_run or not (args.owner_go or args.mock_port):
        print(json.dumps(plan(args), indent=2))
        print('Dry run: no credentials loaded, connections opened, or files created.')
        return 0
    if args.record_values and not args.passive:
        print('Refused: --record-values requires --passive for an active run.', file=sys.stderr)
        return 2
    if not args.app_closed:
        print('Refused: confirm app closed with --app-closed.', file=sys.stderr)
        return 2
    if not re.fullmatch(r'[A-Za-z0-9_-]{1,64}', args.client_id):
        print('Refused: supply a stable installation-specific --client-id (1-64 letters/digits/_/-).', file=sys.stderr)
        return 2
    if not all(hasattr(signal, name) for name in ('setitimer', 'pthread_sigmask', 'sigwait')):
        print('Refused: POSIX deadline support required.', file=sys.stderr)
        return 2
    stream = None
    old_handler = signal.getsignal(signal.SIGALRM)
    journal = None
    old_mask = signal.pthread_sigmask(signal.SIG_BLOCK, set())
    try:
        cfg = (Config('mock-access', 'mock-secret', 'mock-serial', f'127.0.0.1:{args.mock_port}')
               if args.mock_port else load_config())
        if not re.fullmatch(r'[A-Za-z0-9_-]{1,128}', cfg.sn):
            raise ProbeError('Serial refused: invalid topic component.')
        stream = (os.fdopen(os.open(args.log, os.O_WRONLY | os.O_CREAT | os.O_EXCL | os.O_NOFOLLOW, 0o600), 'w')
                  if args.log else sys.stdout)
        journal = Journal(stream, cfg, time.monotonic(), args.duration, record_values=args.record_values)
        journal.emit('start', simulated=bool(args.mock_port), duration_s=args.duration,
                     interval_s=None if args.passive else args.interval, app_closed=True,
                     trial='passive' if args.passive else 'get',
                     envelope=None if args.passive else 'proposed_unverified')
        def expired(signum, frame):
            stop_alarm()
            raise Deadline()
        signal.signal(signal.SIGALRM, expired)
        remaining = journal.deadline - time.monotonic()
        if remaining <= 0:
            raise Deadline()
        signal.setitimer(signal.ITIMER_REAL, min(300, remaining))
        reason = run(args, cfg, journal)
        stop_alarm()
        journal.emit('stop', reason=reason,
                     phase=journal.phase)
        return 0
    except Deadline:
        stop_alarm()
        if journal:
            journal.emit('stop', reason='duration_cap', phase=journal.phase)
        return 0
    except KeyboardInterrupt:
        stop_alarm()
        if journal:
            journal.emit('stop', reason='owner_interrupt')
        return 130
    except Exception as error:
        stop_alarm()
        # Only log locally defined diagnostics, never raw exception text.
        if journal:
            if isinstance(error, ExperimentError):
                failure = error.code
            elif isinstance(error, ssl.SSLError):
                failure = 'tls_error'
            elif isinstance(error, OSError):
                failure = 'io_error'
            elif isinstance(error, (ValueError, struct.error)):
                failure = 'invalid_response'
            elif isinstance(error, ProbeError):
                failure = 'probe_refused'
            else:
                failure = 'unexpected_error'
            journal.emit('stop', reason='failure_no_retry', phase=journal.phase, failure=failure)
        print('Experiment failed; stopped without retry. No raw error details printed.', file=sys.stderr)
        return 1
    finally:
        stop_alarm()
        # Consume an alarm queued during cleanup before restoring the caller's handler.
        if signal.SIGALRM in signal.sigpending():
            signal.sigwait({signal.SIGALRM})
        try:
            if stream is not None and stream is not sys.stdout:
                stream.close()
        finally:
            signal.signal(signal.SIGALRM, old_handler)
            signal.pthread_sigmask(signal.SIG_SETMASK, old_mask)


if __name__ == '__main__':
    raise SystemExit(main())
