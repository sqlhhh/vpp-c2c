"""DELTA 2 AC output push test: ONE acOutCfg command, enabled 0|1 only (standard library).

BUILD 2026-11-29. Sending a command needs the owner's separate explicit go AT THE DEVICE.
Default is an offline dry run: no connection, no file. The lab unit completed a supervised OFF/ON cycle on November 29.
JSON-body signing reproduces the official Step 8 example (tests).

Official public sources, snapshots in evidence/push_docs_2026-11-29/ (G = General
Information 1194.b2f37454.chunk.js, D = DELTA 2 7339.951d470a.chunk.js; line N of the
*.lines.txt snapshot = characters (N-1)*160 .. N*160-1 of the decompressed asset):
  G:44-55  Setting device's function: PUT /iot-open/sign/device/quota,
           Content-Type application/json;charset=UTF-8, body {sn, params: SetCmdRequest}.
  G:56-69  Query quota: POST /iot-open/sign/device/quota, body {sn, params: GetCmdRequest}.
  G:7-25   Signing: ASCII-sorted key=value pairs joined by '&'; nested values flattened
           as a.b, a[0], a[0].b; then accessKey, nonce, timestamp; HMAC-SHA256 with the
           secret key; hexadecimal. JSON content type => request data is the body (Step 7).
  D:19-25  "Set AC discharge": SetCmdRequest {id, version "1.0", sn, moduleType 5,
           operateType "acOutCfg", params {enabled, xboost, out_voltage, out_freq}};
           GetCmdRequest quotas mppt.cfgAcEnabled, mppt.cfgAcXboost, mppt.cfgAcOutVol,
           mppt.cfgAcOutFreq; GetCmdResponse example.
  D:119, D:138, D:124-125, D:135  int fields: AC switch 0/1, X-Boost 0/1, voltage (V),
           frequency (Hz).
DOCUMENTATION GAPS (not resolved by this script):
  * D:8 labels the quota query GET; G:57 says POST. POST is used, with no fallback.
  * D:20-21 SET example out_voltage=30, out_freq=1; D:24 READ example cfgAcOutVol=40,
    cfgAcOutFreq=50. The read->write round trip is undocumented, so read values are NOT
    sent back (the first build passed them through until November 29, 2026).
KEEP VALUES (community prior art, not official): the SET body carries only `enabled` from
the target; xboost=255, out_voltage=-1, out_freq=255 are the "leave unchanged" values used
for this exact command by tolwi/hassio-ecoflow-cloud, devices/internal/delta2.py lines
216-220 (AC switch) and 227-231 (X-Boost switch), commit c0d5ad9334 (2026-06-01); its
public-API DELTA 2 class (devices/public/delta2.py) inherits them. That project sends the
body over MQTT /set; this script sends the same SetCmdRequest by the documented PUT (G:44-55).
The current configuration is still read first: for the no-op check and to prove that
X-Boost/voltage/frequency are unchanged in both readbacks.

Requests (only these; first_contact's read-only allowlist is unchanged):
  1. POST quota with the four AC quotas (current configuration), one try.
  2. Only if the read is strict-valid and the target differs: PUT acOutCfg, one try.
  3. POST readbacks 3 s and 10 s after the PUT returns.
Timeout 10 s each; no retries, redirects or proxies. The serial, keys, canonical string
and signature are never printed or journaled (literal, URL- and JSON-escaped echoes are
redacted). Exit: 0 dry run ok, or PUT code 0 with both readbacks readable, the 10 s
readback at the target and X-Boost/voltage/frequency unchanged; 1 command attempted but
not confirmed, including Ctrl-C after the PUT attempt (state uncertain: check the device);
2 refused or interrupted before the PUT, no command sent.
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

QUOTA_PATH = '/iot-open/sign/device/quota'  # G:44-46 (PUT) and G:56-58 (POST)
CONTENT_TYPE = 'application/json;charset=UTF-8'  # G:46-47, G:58-59
AC_QUOTAS = ('mppt.cfgAcEnabled', 'mppt.cfgAcXboost', 'mppt.cfgAcOutVol', 'mppt.cfgAcOutFreq')  # D:22-23
ENABLED, XBOOST, VOLTAGE, FREQUENCY = AC_QUOTAS
# "Leave unchanged" values (see KEEP VALUES above). Key order follows D:19-21.
KEEP = {'xboost': 255, 'out_voltage': -1, 'out_freq': 255}
TARGETS = {'off': (0, 'AC-OUTPUT-OFF'), 'on': (1, 'AC-OUTPUT-ON')}
READBACK_DELAYS = (3, 10)
TIMEOUT = fc.TIMEOUT
MAX_REPLY = 65536
DOC_GAP = ('SOURCE NOTE: the official SET/READ examples (D:20-24) do not document a voltage/frequency '
           'round trip, so only enabled is set; xboost=255, out_voltage=-1, out_freq=255 are the '
           'community "leave unchanged" values (tolwi/hassio-ecoflow-cloud c0d5ad9334), not official.')

_sleep = time.sleep          # Indirection for tests (fake clock); never patched in production.
_monotonic = time.monotonic


class _Duplicate(ValueError):
    pass


@dataclass(frozen=True)
class Reply:
    status: int | None = None
    raw: bytes | None = None
    error: str | None = None


class Redactor(fc.Redactor):
    """first_contact's redactor plus the serial (never printed by this script)."""

    def __init__(self, cfg):
        super().__init__(cfg)
        self.values.append(cfg.sn)


def flatten(body):
    """G:9-13 and G:22-24: objects -> a.b, arrays -> a[0]. Scalars: str or non-bool int."""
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
    """first_contact.signed_headers' canonical construction applied to the flattened body."""
    pairs = flatten(body)
    auth = {'accessKey': cfg.access,
            'nonce': str(nonce if nonce is not None else secrets.randbelow(900000) + 100000),
            'timestamp': str(timestamp if timestamp is not None else time.time_ns() // 1_000_000)}
    query = '&'.join(f'{k}={pairs[k]}' for k in sorted(pairs))
    canonical = (query + '&' if query else '') + '&'.join(f'{k}={auth[k]}' for k in sorted(auth))
    auth['sign'] = hmac.new(cfg.secret.encode('utf-8'), canonical.encode('utf-8'), hashlib.sha256).hexdigest()
    return auth


def read_body(cfg):
    return {'sn': cfg.sn, 'params': {'quotas': list(AC_QUOTAS)}}  # D:21-23


def set_body(cfg, enabled, message_id):
    # Key order follows D:19-21. Only 'enabled' comes from the target; the rest are KEEP values.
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
    """Strict: exactly the four quotas, each a JSON integer; 0/1 switches; positive V/Hz."""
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
    """New owner-chosen file, mode 600, opened before any connection; redacted JSON lines."""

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
    # 0 needs: PUT code 0, both readbacks readable, 10 s readback at target, others unchanged
    # in both. A 3 s mismatch alone is reported but tolerated (slow device application).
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
    parser.add_argument('--owner-go', action='store_true', help='live: owner is at the device and approves')
    parser.add_argument('--confirm', help='live: AC-OUTPUT-OFF or AC-OUTPUT-ON, matching the target')
    parser.add_argument('--journal', help='NEW file (mode 600) for read/live modes')
    args = parser.parse_args(argv)
    enabled, _ = TARGETS[args.state]
    journal, sent = None, False
    try:
        _check_gates(args)
        mode = 'LIVE' if args.owner_go else ('dry run with one signed read' if args.read_current else 'offline dry run')
        print(f'AC output push test ({mode}): target {args.state.upper()} (acOutCfg enabled={enabled:d}).')
        print('The November 29 hardware drill recorded AC off/on and configuration readbacks on one lab unit.')
        print(DOC_GAP)
        if not (args.owner_go or args.read_current):
            print_plan(fc.Config('', '', 'preview'), enabled)
            print('Dry run: no connection opened; no file created. The current AC configuration comes from '
                  'the signed read (preview it with --read-current --journal NEW_FILE).')
            return 0
        cfg = fc.load_config()
        redactor = Redactor(cfg)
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
