"""One-shot READ-ONLY EcoFlow DELTA 2 first contact (standard library).

UNVERIFIED until the first real run: signing follows the community convention
identified in CONTRACT.md (tolwi/hassio-ecoflow-cloud and MichelFR/ha-ecoflow-iot),
not a verified portal specification. No online source was fetched for this build.

Exact canonical string, before URL encoding (values are literal strings):
  device list: accessKey=<access>&nonce=<nonce>&timestamp=<epoch milliseconds>
  all quota:   sn=<serial>&accessKey=<access>&nonce=<nonce>&timestamp=<epoch milliseconds>
Sort query parameter names lexicographically, join key=value pairs with '&';
append '&' only if query parameters exist, then append the authentication fields
in lexicographic order: accessKey, nonce, timestamp. Encode this canonical string
as UTF-8. HMAC-SHA256 uses the UTF-8 secret key as key and these bytes as message;
its lowercase hexadecimal digest is the 'sign' header. The canonical string and
signature are NEVER output. Only the sn query is URL encoded for transmission.
Each request has its own six-digit random nonce and millisecond timestamp.

Only GET device/list and GET device/quota/all for the configured SN are allowed.
Two reads, one attempt each, timeout 10 s; no retries, polling, proxy or redirect.
Replies retain their original bytes except credential/signature redaction (***).
They are private observations, not normalizer envelopes or simulated evidence.
This script does not enable real data in the pipeline or change device settings.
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
import re
import secrets
import socket
import stat
import sys
import time
from urllib.parse import quote, urlencode

LIST_PATH = '/iot-open/sign/device/list'
QUOTA_PATH = '/iot-open/sign/device/quota/all'
MAPPED_KEYS = ('pd.wattsInSum', 'pd.wattsOutSum', 'inv.inputWatts', 'inv.outputWatts')
TIMEOUT = 10


class ProbeError(ValueError):
    """Safe static diagnostic: never includes request or environment contents."""


@dataclass(repr=False, frozen=True)
class Config:
    access: str
    secret: str
    sn: str
    host: str = 'api-a.ecoflow.com'


def load_config():
    """Read a regular, non-symlink, owner-only file; never execute shell syntax."""
    path = Path.home() / '.config/vpp/ecoflow.env'
    try:
        fd = os.open(path, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK)
        with os.fdopen(fd, 'r', encoding='utf-8') as stream:
            info = os.fstat(stream.fileno())
            if (not stat.S_ISREG(info.st_mode) or stat.S_IMODE(info.st_mode) != 0o600
                    or info.st_uid != os.getuid()):
                raise ProbeError('Env file must be a regular file owned by you with mode 600; use chmod 600.')
            content = stream.read()
    except (OSError, UnicodeError):
        raise ProbeError('Cannot read ~/.config/vpp/ecoflow.env (missing, symlink, or inaccessible).') from None
    values = {}
    allowed = {'ECOFLOW_ACCESS_KEY', 'ECOFLOW_SECRET_KEY', 'ECOFLOW_SN', 'ECOFLOW_API_HOST'}
    for line in content.splitlines():
        line = line.strip()
        if not line or line.startswith('#'):
            continue
        key, sep, value = line.partition('=')
        key, value = key.strip(), value.strip()
        if key not in allowed or not sep or key in values:
            raise ProbeError('Invalid or duplicate env-file entry; use the four documented NAME=value lines.')
        if len(value) >= 2 and value[0] == value[-1] and value[0] in "\"'":
            value = value[1:-1]
        if key == 'ECOFLOW_API_HOST' and not value:
            continue  # The Monday template shows this line blank: blank = Americas default.
        if not value or any(ord(c) < 33 or ord(c) > 126 for c in value):
            raise ProbeError('Env values must be nonempty printable ASCII without whitespace.')
        values[key] = value
    if not all(values.get(k) for k in ('ECOFLOW_ACCESS_KEY', 'ECOFLOW_SECRET_KEY', 'ECOFLOW_SN')):
        raise ProbeError('Env file needs ECOFLOW_ACCESS_KEY, ECOFLOW_SECRET_KEY and ECOFLOW_SN.')
    cfg = Config(values['ECOFLOW_ACCESS_KEY'], values['ECOFLOW_SECRET_KEY'],
                 values['ECOFLOW_SN'], values.get('ECOFLOW_API_HOST', 'api-a.ecoflow.com'))
    endpoint(cfg.host)  # Validate before signing or opening any connection.
    return cfg


def endpoint(host):
    if host in ('api-a.ecoflow.com', 'api-e.ecoflow.com'):
        return 'https', host, 443
    match = re.fullmatch(r'127\.0\.0\.1:([0-9]{1,5})', host)
    if match and 1 <= int(match[1]) <= 65535:
        return 'http', '127.0.0.1', int(match[1])
    raise ProbeError('API host refused: use api-a.ecoflow.com or api-e.ecoflow.com (127.0.0.1:port for local tests only).')


def allow_read(cfg, path, params, method='GET'):
    if method == 'GET' and ((path == LIST_PATH and params == {}) or
                            (path == QUOTA_PATH and params == {'sn': cfg.sn})):
        return
    raise ProbeError('Request refused by read-only allowlist.')


def signed_headers(cfg, path, params, *, nonce=None, timestamp=None):
    allow_read(cfg, path, params)
    auth = {'accessKey': cfg.access,
            'nonce': str(nonce if nonce is not None else secrets.randbelow(900000) + 100000),
            'timestamp': str(timestamp if timestamp is not None else time.time_ns() // 1_000_000)}
    query = '&'.join(f'{k}={params[k]}' for k in sorted(params))
    canonical = (query + '&' if query else '') + '&'.join(f'{k}={auth[k]}' for k in sorted(auth))
    auth['sign'] = hmac.new(cfg.secret.encode('utf-8'), canonical.encode('utf-8'), hashlib.sha256).hexdigest()
    return auth


class Redactor:
    def __init__(self, cfg):
        self.values = [cfg.access, cfg.secret]

    def add_signature(self, signature):
        self.values.append(signature)

    def clean(self, raw):
        # Cover literal, URL-encoded and JSON-escaped echoes, including JSON keys.
        variants = {v for value in self.values for v in
                    (value, quote(value, safe=''), json.dumps(value)[1:-1])}
        for value in sorted(variants, key=len, reverse=True):
            raw = raw.replace(value.encode('utf-8'), b'***')
        return raw

    def text(self, value):
        return self.clean(str(value).encode('utf-8')).decode('utf-8')


def private_run_dir():
    """Refuse repository ancestors and symlinks, including a redirected HOME."""
    home = Path.home()
    stamp = datetime.now(timezone.utc).strftime('%Y%m%dT%H%M%S.%fZ')
    target = home / 'vpp_private' / 'first_contact' / stamp
    # Check before creating anything; .git may be a directory or a worktree file.
    for path in (target, *target.parents):
        marker = path / '.git'
        # Empty .git placeholders are not repositories (the sandbox uses them
        # to reserve protected paths). Worktrees have a file; repos have HEAD.
        in_repo = marker.is_file() or (marker / 'HEAD').exists()
        bare_repo = (path / 'HEAD').is_file() and (path / 'objects').is_dir()
        if path.is_symlink() or in_repo or bare_repo:
            raise ProbeError('Private reply location refused: symlink or git repository ancestor.')
    for path in (home / 'vpp_private', home / 'vpp_private/first_contact', target):
        path.mkdir(mode=0o700, exist_ok=path != target)
        if not path.is_dir() or path.is_symlink():
            raise ProbeError('Private reply directory refused.')
        path.chmod(0o700)
    return target


def save_reply(directory, name, raw, redactor):
    with os.fdopen(os.open(directory / name, os.O_WRONLY | os.O_CREAT | os.O_EXCL | os.O_NOFOLLOW, 0o600), 'wb') as out:
        os.fchmod(out.fileno(), 0o600)
        out.write(redactor.clean(raw))


def read_once(cfg, path, params, directory, name, redactor):
    allow_read(cfg, path, params)
    headers = signed_headers(cfg, path, params)
    redactor.add_signature(headers['sign'])
    scheme, host, port = endpoint(cfg.host)
    connection = (http.client.HTTPSConnection if scheme == 'https' else http.client.HTTPConnection)(
        host, port, timeout=TIMEOUT)
    target = path + ('?' + urlencode(params) if params else '')
    label = 'device list' if path == LIST_PATH else 'all quota'
    try:
        connection.request('GET', target, headers=headers)
        reply = connection.getresponse()
        raw = reply.read()
        save_reply(directory, name, raw, redactor)
        if not 200 <= reply.status < 300:
            print(f'{label}: HTTP {reply.status}; reply saved; no retry or redirect.')
            return None
        try:
            payload = json.loads(raw)
        except (ValueError, UnicodeError):
            print(f'{label}: invalid JSON reply; reply saved.')
            return None
        if not isinstance(payload, dict) or 'code' not in payload:
            print(f'{label}: unexpected API reply (missing code); reply saved.')
            return None
        if str(payload['code']) != '0':
            # Code only; vendor messages could contain credentials or private data.
            code = redactor.text(json.dumps(payload['code'], ensure_ascii=True))
            print(f'{label}: API error code {code}; check account/region/permissions; no retry.')
            return None
        return payload
    except (TimeoutError, socket.timeout):
        print(f'{label}: timeout after 10 s; no retry.')
    except (OSError, http.client.HTTPException):
        print(f'{label}: connection/TLS/read or private-file error; no retry.')
    finally:
        connection.close()
    return None


def print_summary(cfg, devices, quota, redactor):
    online = 'unknown (device-list read failed or SN absent)'
    if devices is not None and isinstance(devices.get('data'), list):
        device = next((d for d in devices['data'] if isinstance(d, dict) and d.get('sn') == cfg.sn), None)
        if device is not None:
            status = device.get('online')
            if status is True or type(status) is int and status == 1:
                online = 'yes'
            elif status is False or type(status) is int and status == 0:
                online = 'no'
            else:
                online = 'unknown (online flag missing or unrecognized)'
    print(f'Device online: {online}')
    data = quota.get('data') if quota else None
    valid = isinstance(data, dict)
    for key in MAPPED_KEYS:
        if valid and key in data:
            print(redactor.text(f'{key}: present, value={json.dumps(data[key], ensure_ascii=True)}'))
        else:
            print(f'{key}: missing')
    count = sum(k not in MAPPED_KEYS for k in data) if valid else 'unknown (quota read failed or data is not an object)'
    print(f'Other quota keys: {count}')


def main(argv=None):
    parser = argparse.ArgumentParser(description='Read-only DELTA 2 first contact; two reads, no retries.')
    parser.add_argument('--dry-run', action='store_true', help='show redacted plan; open no connection and save nothing')
    args = parser.parse_args(argv)
    try:
        cfg = load_config()
        redactor = Redactor(cfg)
        print('Signing and watt mappings: UNVERIFIED until the first real run.')
        if args.dry_run:
            scheme, _, _ = endpoint(cfg.host)
            for path, suffix in ((LIST_PATH, ''), (QUOTA_PATH, '?sn=***')):
                print(redactor.text(f'GET {scheme}://{cfg.host}{path}{suffix}'))
                print('  accessKey=*** nonce=<random> timestamp=<UTC milliseconds> sign=***; timeout=10 s; one try')
            print('Dry run: no connection opened; no reply files created.')
            return 0
        directory = private_run_dir()
        devices = read_once(cfg, LIST_PATH, {}, directory, 'device_list.json', redactor)
        quota = read_once(cfg, QUOTA_PATH, {'sn': cfg.sn}, directory, 'quota_all.json', redactor)
        print_summary(cfg, devices, quota, redactor)
        print('Replies saved privately under ~/vpp_private/first_contact/ (credential echoes redacted).')
        return 0 if devices is not None and quota is not None else 1
    except ProbeError as exc:
        print(f'First contact refused: {exc}', file=sys.stderr)
        return 2
    except OSError:
        print('First contact refused: cannot create private reply storage.', file=sys.stderr)
        return 2


if __name__ == '__main__':
    raise SystemExit(main())
