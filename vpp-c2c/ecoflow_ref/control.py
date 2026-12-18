"""Turn the DELTA 2 AC output off or on through the EcoFlow cloud API (acOutCfg).

Default is an offline dry run: no connection, no file. A live run reads the current
AC settings, sends one PUT, then reads the settings back after 3 s and 10 s.

Request format and signing come from the EcoFlow developer docs (General Information,
and the DELTA 2 page under "Set AC discharge"). Two things the docs don't settle:
  * the quota query is listed as GET in one place and POST in another. We use POST.
  * there's no documented "leave unchanged" value for the other AC fields, so we only
    set `enabled` and send xboost=255, out_voltage=-1, out_freq=255. Those are the
    values tolwi/hassio-ecoflow-cloud uses for the same command (devices/internal/delta2.py).
    We still read the settings first to check they didn't change.

Each request has a 10 s timeout, no retries, redirects or proxies. The serial number,
keys and signature are never printed.

Exit codes: 0 = dry run ok, or command confirmed by both readbacks
            1 = command sent but not confirmed (check the device)
            2 = refused or stopped before anything was sent
"""

import argparse
from dataclasses import dataclass
from datetime import datetime, timezone
import hashlib
import hmac
import http.client
import json
import os
from pathlib import Path
import secrets
import socket
import sys
import time

from . import first_contact as fc

QUOTA_PATH = '/iot-open/sign/device/quota'  # PUT to set, POST to read
CONTENT_TYPE = 'application/json;charset=UTF-8'
AC_QUOTAS = ('mppt.cfgAcEnabled', 'mppt.cfgAcXboost', 'mppt.cfgAcOutVol', 'mppt.cfgAcOutFreq')
ENABLED, XBOOST, VOLTAGE, FREQUENCY = AC_QUOTAS
# "leave unchanged" values, see the note at the top
KEEP = {'xboost': 255, 'out_voltage': -1, 'out_freq': 255}
TARGETS = {'off': (0, 'AC-OUTPUT-OFF'), 'on': (1, 'AC-OUTPUT-ON')}
READBACK_DELAYS = (3, 10)
TIMEOUT = fc.TIMEOUT
MAX_REPLY = 65536
DOC_GAP = ('SOURCE NOTE: the official SET/READ examples (D:20-24) do not document a voltage/frequency '
           'round trip, so only enabled is set; xboost=255, out_voltage=-1, out_freq=255 are the '
           'community "leave unchanged" values (tolwi/hassio-ecoflow-cloud c0d5ad9334), not official.')

_sleep = time.sleep  # tests replace these with a fake clock
_monotonic = time.monotonic


class _Duplicate(ValueError):
    pass


@dataclass(frozen=True)
class Reply:
    status: int | None = None
    raw: bytes | None = None
    error: str | None = None


class Redactor(fc.Redactor):
    """Same as first_contact's redactor, but also hides the serial number."""

    def __init__(self, cfg):
        super().__init__(cfg)
        self.values.append(cfg.sn)


def flatten(body):
    """Flatten the body for signing: nested objects become a.b, lists become a[0]."""
    if not isinstance(body, dict) or not body:
        raise fc.ProbeError('Signed body must be a nonempty JSON object.')
    pairs = {}
    stack = [('', body)]
    while stack:
        prefix, value = stack.pop()
        if isinstance(value, dict):
            if not value:
                raise fc.ProbeError('Empty object has no documented signed form.')
            for key, item in value.items():
                if type(key) is not str or not key:
                    raise fc.ProbeError('Signed body keys must be nonempty strings.')
                stack.append((f'{prefix}.{key}' if prefix else key, item))
        elif isinstance(value, list):
            if not value:
                raise fc.ProbeError('Empty array has no documented signed form.')
            stack.extend((f'{prefix}[{index}]', item) for index, item in enumerate(value))
        elif type(value) in (int, str):
            if prefix in pairs:
                raise fc.ProbeError('Flattened key collision refused.')
            pairs[prefix] = str(value)
        else:
            raise fc.ProbeError('Only string and integer values are signed.')
    return pairs


def sign_body(cfg, body, *, nonce=None, timestamp=None):
    """Same signing as first_contact.signed_headers, but over the flattened JSON body."""
    pairs = flatten(body)
    auth = {'accessKey': cfg.access,
            'nonce': str(nonce if nonce is not None else secrets.randbelow(900000) + 100000),
            'timestamp': str(timestamp if timestamp is not None else time.time_ns() // 1_000_000)}
    query = '&'.join(f'{k}={pairs[k]}' for k in sorted(pairs))
    canonical = (query + '&' if query else '') + '&'.join(f'{k}={auth[k]}' for k in sorted(auth))
    auth['sign'] = hmac.new(cfg.secret.encode('utf-8'), canonical.encode('utf-8'), hashlib.sha256).hexdigest()
    return auth


def read_body(cfg):
    return {'sn': cfg.sn, 'params': {'quotas': list(AC_QUOTAS)}}


def set_body(cfg, enabled, message_id):
    # only 'enabled' changes, the rest are the KEEP values
    return {'id': message_id, 'version': '1.0', 'sn': cfg.sn, 'moduleType': 5,
            'operateType': 'acOutCfg', 'params': {'enabled': enabled, **KEEP}}


def _int(value):
    return type(value) is int


def _valid_set(cfg, body):
    if not isinstance(body, dict) or list(body) != ['id', 'version', 'sn', 'moduleType', 'operateType', 'params']:
        return False
    params = body['params']
    return (_int(body['id']) and body['id'] > 0 and body['version'] == '1.0' and body['sn'] == cfg.sn
            and _int(body['moduleType']) and body['moduleType'] == 5 and body['operateType'] == 'acOutCfg'
            and isinstance(params, dict) and list(params) == ['enabled', 'xboost', 'out_voltage', 'out_freq']
            and all(_int(v) for v in params.values())
            and params['enabled'] in (0, 1)
            and all(params[k] == v for k, v in KEEP.items()))


def allow_control(cfg, method, path, body):
    """Only the AC-config POST read and the acOutCfg PUT, both for the configured serial."""
    if path == QUOTA_PATH:
        if method == 'POST' and isinstance(body, dict) and list(body) == ['sn', 'params'] \
                and body == read_body(cfg) and list(body['params']) == ['quotas']:
            return
        if method == 'PUT' and _valid_set(cfg, body):
            return
    raise fc.ProbeError('Request refused by AC-control allowlist.')


def send_once(cfg, method, body, redactor):
    """One signed request; never retried, redirected or proxied."""
    allow_control(cfg, method, QUOTA_PATH, body)
    headers = sign_body(cfg, body)
    redactor.add_signature(headers['sign'])
    headers['Content-Type'] = CONTENT_TYPE
    data = json.dumps(body, separators=(',', ':'), ensure_ascii=True).encode('utf-8')
    scheme, host, port = fc.endpoint(cfg.host)
    connection = (http.client.HTTPSConnection if scheme == 'https' else http.client.HTTPConnection)(
        host, port, timeout=TIMEOUT)
    try:
        connection.request(method, QUOTA_PATH, body=data, headers=headers)
        reply = connection.getresponse()
        raw = reply.read(MAX_REPLY + 1)
        if len(raw) > MAX_REPLY:
            return Reply(reply.status, None, 'reply larger than 64 KiB')
        return Reply(reply.status, raw)
    except (TimeoutError, socket.timeout):
        return Reply(error='timeout after 10 s')
    except (OSError, http.client.HTTPException):
        return Reply(error='connection/TLS/read error')
    finally:
        connection.close()


def _no_duplicates(pairs):
    result = {}
    for key, value in pairs:
        if key in result:
            raise _Duplicate()
        result[key] = value
    return result


def _reject_constant(_):
    raise ValueError('non-finite number')


def _api_payload(reply, redactor):
    """(payload, None) for a 2xx JSON object with code 0, else (None, static reason)."""
    if reply.error:
        return None, reply.error + '; no retry'
    if not 200 <= reply.status < 300:
        return None, f'HTTP {int(reply.status)}; no retry or redirect'
    try:
        payload = json.loads(reply.raw, object_pairs_hook=_no_duplicates, parse_constant=_reject_constant)
    except _Duplicate:
        return None, 'duplicate JSON keys (ambiguous)'
    except (ValueError, UnicodeError, RecursionError):
        return None, 'invalid JSON reply'
    if not isinstance(payload, dict) or 'code' not in payload:
        return None, 'unexpected API reply (missing code)'
    if str(payload['code']) != '0':
        code = redactor.text(json.dumps(payload['code'], ensure_ascii=True))[:64]
        return None, f'API error code {code}; no retry'
    return payload, None


def parse_config(reply, redactor):
    """Reply must have exactly the four AC quotas as ints (switches 0/1, V and Hz > 0)."""
    payload, reason = _api_payload(reply, redactor)
    if payload is None:
        return None, reason
    data = payload.get('data')
    if not isinstance(data, dict):
        return None, 'reply data is not an object'
    missing = [k for k in AC_QUOTAS if k not in data]
    if missing:
        return None, 'missing ' + ', '.join(missing)
    if len(data) != len(AC_QUOTAS):
        return None, 'unexpected extra quota keys (ambiguous)'
    for key in AC_QUOTAS:
        if not _int(data[key]):
            return None, f'{key} is not a JSON integer (non-numeric or ambiguous)'
    for key in (ENABLED, XBOOST):
        if data[key] not in (0, 1):
            return None, f'{key} outside documented 0/1 (ambiguous)'
    for key in (VOLTAGE, FREQUENCY):
        if data[key] <= 0:
            return None, f'{key} is not a positive configured value (ambiguous)'
    return {key: data[key] for key in AC_QUOTAS}, None


class Journal:
    """Create the journal file (new file, mode 600) before connecting. Lines are redacted JSON."""

    def __init__(self, path, redactor):
        path = Path(path)
        parent = path.parent
        if not path.name or parent.is_symlink() or not parent.is_dir():
            raise fc.ProbeError('Journal refused: parent must be an existing, non-symlink directory.')
        try:
            fd = os.open(path, os.O_WRONLY | os.O_CREAT | os.O_EXCL | os.O_NOFOLLOW | os.O_CLOEXEC, 0o600)
        except OSError:
            raise fc.ProbeError('Journal refused: path exists, is a symlink, or cannot be created; '
                                'give a NEW file.') from None
        os.fchmod(fd, 0o600)  # O_CREAT|O_EXCL guarantees a new regular file.
        self.stream = os.fdopen(fd, 'w', encoding='utf-8')
        self.redactor = redactor

    def write(self, event, **fields):
        record = {'utc': datetime.now(timezone.utc).isoformat(timespec='milliseconds'), 'event': event, **fields}
        self.stream.write(self.redactor.text(json.dumps(record, sort_keys=True, ensure_ascii=True)) + '\n')
        self.stream.flush()
        os.fsync(self.stream.fileno())

    def close(self):
        self.stream.close()


def _reply_fields(reply, redactor):
    text = None if reply.raw is None else redactor.text(reply.raw.decode('utf-8', 'replace'))
    return {'http_status': reply.status, 'transport_error': reply.error, 'reply_redacted': text}


def masked(body):
    return json.dumps({**body, 'sn': '***'}, separators=(',', ':'), ensure_ascii=True)


def print_plan(cfg, enabled):
    scheme, _, _ = fc.endpoint(cfg.host)
    url = f'{scheme}://{cfg.host}{QUOTA_PATH}'
    auth = f'  Content-Type: {CONTENT_TYPE}; accessKey=*** nonce=<random> timestamp=<UTC milliseconds> sign=***'
    print(f'POST {url}  (read current AC config; one try, timeout 10 s)')
    print(auth)
    print('  body: ' + masked(read_body(cfg)))
    print(f'PUT {url}  (only if current cfgAcEnabled differs; one try, no retry, no redirect)')
    print(auth)
    print('  body: ' + masked(set_body(cfg, enabled, 1)).replace('{"id":1,', '{"id":<UTC milliseconds>,', 1))
    print('Readbacks: the same POST 3 s and 10 s after the PUT; compare mppt.cfgAcEnabled with the target.')


def _print_config(label, config):
    print(f'{label}: cfgAcEnabled={config[ENABLED]:d} cfgAcXboost={config[XBOOST]:d} '
          f'cfgAcOutVol={config[VOLTAGE]:d} cfgAcOutFreq={config[FREQUENCY]:d}')


def _read(cfg, redactor, journal, label):
    reply = send_once(cfg, 'POST', read_body(cfg), redactor)
    config, reason = parse_config(reply, redactor)
    journal.write(label, ok=config is not None, reason=reason, config=config, **_reply_fields(reply, redactor))
    return config, reason


def _check_gates(args):
    _, phrase = TARGETS[args.state]
    live = args.owner_go
    if args.dry_run and live:
        raise fc.ProbeError('Choose --dry-run or --owner-go, not both.')
    if args.confirm is not None and not live:
        raise fc.ProbeError('--confirm is only valid together with --owner-go.')
    if live and args.confirm != phrase:
        raise fc.ProbeError(f'Live {args.state.upper()} needs --owner-go --confirm {phrase} (exact, matching the target).')
    if live and args.read_current:
        raise fc.ProbeError('--read-current is a dry-run option; live mode always reads first.')
    if (live or args.read_current) and not args.journal:
        raise fc.ProbeError('Any mode that contacts the API needs --journal NEW_FILE.')
    if args.journal and not (live or args.read_current):
        raise fc.ProbeError('Offline dry run writes nothing; --journal needs --read-current or live mode.')


def _live(cfg, redactor, journal, enabled, current, body):
    reply = send_once(cfg, 'PUT', body, redactor)
    payload, reason = _api_payload(reply, redactor)
    accepted = payload is not None
    journal.write('put_result', accepted=accepted, reason=reason, **_reply_fields(reply, redactor))
    print('PUT: accepted (code 0); one try.' if accepted
          else f'PUT: NOT accepted ({reason}); physical state uncertain.')
    start = _monotonic()
    results = []
    for delay in READBACK_DELAYS:
        remaining = start + delay - _monotonic()
        if remaining > 0:
            _sleep(remaining)
        config, why = _read(cfg, redactor, journal, f'readback_{delay}s')
        if config is None:
            print(f'Readback {delay} s: unreadable ({why}).')
            results.append(None)
            continue
        match = config[ENABLED] == enabled
        same = all(config[k] == current[k] for k in (XBOOST, VOLTAGE, FREQUENCY))
        print(f'Readback {delay} s: cfgAcEnabled={config[ENABLED]:d} '
              f'{"matches" if match else "MISMATCH vs"} target {enabled:d}; '
              f'X-Boost/voltage/frequency {"unchanged" if same else "CHANGED"}.')
        results.append((match, same))
    # Exit 0 needs: PUT code 0, both readbacks ok, the 10 s readback at the target and the
    # other settings unchanged. A mismatch at 3 s alone is fine (the device can be slow).
    ok = (accepted and None not in results and results[-1][0]
          and all(same for _, same in results))
    journal.write('end', ok=ok)
    print('Summary: ' + ('PUT accepted and the 10 s readback matches the target; other AC settings unchanged.'
                         if ok else 'NOT CONFIRMED; physical state uncertain. Check the device; no automatic retry.'))
    print('Readback confirms configuration only; confirm the physical output at the device (photos, live watts).')
    return 0 if ok else 1


def main(argv=None):
    parser = argparse.ArgumentParser(description='DELTA 2 AC output off/on: one acOutCfg command; default offline dry run.')
    parser.add_argument('state', choices=sorted(TARGETS), help='target AC output state')
    parser.add_argument('--dry-run', action='store_true', help='default: offline plan; no connection, no file')
    parser.add_argument('--read-current', action='store_true',
                        help='dry run with ONE signed read to show the exact body; no command sent')
    parser.add_argument('--owner-go', action='store_true', help='live run: someone is at the device and approves')
    parser.add_argument('--confirm', help='live: AC-OUTPUT-OFF or AC-OUTPUT-ON, matching the target')
    parser.add_argument('--journal', help='NEW file (mode 600) for read/live modes')
    args = parser.parse_args(argv)
    enabled, _ = TARGETS[args.state]
    journal, sent = None, False
    try:
        _check_gates(args)
        cfg = fc.load_config()
        redactor = Redactor(cfg)
        mode = 'LIVE' if args.owner_go else ('dry run with one signed read' if args.read_current else 'offline dry run')
        print(f'AC output push test ({mode}): target {args.state.upper()} (acOutCfg enabled={enabled:d}).')
        print('Body signing matches the signing example in the EcoFlow developer docs.')
        print(DOC_GAP)
        if not (args.owner_go or args.read_current):
            print_plan(cfg, enabled)
            print('Dry run: no connection opened; no file created. The current AC configuration comes from '
                  'the signed read (preview it with --read-current --journal NEW_FILE).')
            return 0
        journal = Journal(args.journal, redactor)
        journal.write('start', mode=mode, target=args.state, enabled=enabled)
        current, reason = _read(cfg, redactor, journal, 'current')
        if current is None:
            journal.write('refused', reason='current configuration not usable')
            print(f'Refused: current AC configuration not usable ({reason}); no command sent.')
            return 2
        _print_config('Current (signed read)', current)
        if current[ENABLED] == enabled:
            journal.write('refused', reason='no-op: already at target')
            print(f'Refused: AC output is already {args.state.upper()} (no-op); no command sent.')
            return 2
        print_plan(cfg, enabled)
        if not args.owner_go:
            journal.write('end', ok=True, note='dry run; no command sent')
            print('Dry run: one signed read only; no command sent.')
            return 0
        body = set_body(cfg, enabled, time.time_ns() // 1_000_000)
        allow_control(cfg, 'PUT', QUOTA_PATH, body)
        journal.write('put_intent', body_masked=masked(body))
        sent = True  # From here an OSError may follow a delivered PUT.
        return _live(cfg, redactor, journal, enabled, current, body)
    except fc.ProbeError as exc:
        print(f'AC control refused: {exc} No command sent.', file=sys.stderr)
        return 2
    except OSError:
        if sent:
            print('Journal write failed after the PUT attempt; physical state uncertain. Check the device.',
                  file=sys.stderr)
            return 1
        print('AC control refused: journal write failed; no command sent.', file=sys.stderr)
        return 2
    except KeyboardInterrupt:
        # Ctrl-C (e.g. during the readback waits) must not end in a bare traceback.
        if journal is not None:
            try:
                journal.write('interrupted', after_put_attempt=sent)
            except OSError:
                pass
        if sent:
            print('Interrupted after the PUT attempt; physical state uncertain. Check the device; '
                  'no automatic retry.', file=sys.stderr)
            return 1
        print('AC control interrupted; no command sent.', file=sys.stderr)
        return 2
    finally:
        if journal is not None:
            journal.close()


if __name__ == '__main__':
    raise SystemExit(main())
