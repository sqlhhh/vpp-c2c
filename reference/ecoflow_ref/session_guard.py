"""Read-only Linux process/broker preflight for real_session.sh. Prints PIDs only.

No connections are opened and no process is signalled. Inspection errors fail closed.
"""
import argparse
from pathlib import Path
import os
import re
import subprocess
import sys

MODULES = ('ecoflow_ref.subscriber', 'ecoflow_ref.run_live', 'ecoflow_ref.mqtt_experiment')


def process_module(argv):
    for module in MODULES:
        if any(argv[i:i + 2] == ['-m', module] for i in range(len(argv) - 1)):
            return module
        # Review probes also launch isolated Python with an inline bootstrap.
        # A trailing '-c' in an unrelated command must not abort the whole scan.
        if '-c' in argv[:-1]:
            code = argv[argv.index('-c') + 1]
            if re.search(r'\bfrom\s+' + re.escape(module) + r'\s+import\b', code):
                return module
        script = module.replace('.', '/') + '.py'
        if any(arg == script or arg.endswith('/' + script) for arg in argv):
            return module
    return None


def processes(proc_root=Path('/proc')):
    found = {}
    for entry in proc_root.iterdir():
        if not entry.name.isdecimal() or int(entry.name) == os.getpid():
            continue
        try:
            # Module names are ASCII; a non-UTF-8 argument elsewhere must not refuse every session.
            raw = entry.joinpath('cmdline').read_bytes()
            argv = raw.decode('utf-8', 'replace').rstrip('\0').split('\0')
        except (FileNotFoundError, ProcessLookupError):
            continue
        module = process_module(argv)
        if module:
            found[int(entry.name)] = (module, argv)
    return found


def owned_subscriber(found, pid, ledger):
    module, argv = found.get(pid, (None, []))
    return module == MODULES[0] and any(
        argv[i:i + 2] == ['--ledger', str(ledger)] for i in range(len(argv) - 1))


def broker_clients(port):
    # Both ends are included so ss can name client PIDs as well as the broker PID.
    result = subprocess.run(['ss', '-Htnp', 'state', 'established',
                             f'( sport = :{port} or dport = :{port} )'],
                            capture_output=True, text=True, check=True)
    return bool(result.stdout.strip()), {int(pid) for pid in re.findall(r'pid=(\d+)', result.stdout)}


def check(mode, found, *, pid=None, ledger=None, clients=False, client_pids=()):
    allowed = pid if mode in ('live', 'finish') and owned_subscriber(found, pid, ledger) else None
    offenders = set(found) - ({allowed} if allowed is not None else set())
    if mode == 'finish':
        return allowed is not None, set() if allowed is not None else ({pid} if pid else set())
    if mode == 'live' and allowed is None:
        if pid:
            offenders.add(pid)
        return False, offenders
    if clients:
        offenders.update(client_pids)
    return not offenders and not clients, offenders


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('mode', choices=('prep', 'live', 'finish'))
    parser.add_argument('--pid-file', type=Path)
    parser.add_argument('--ledger', type=Path)
    parser.add_argument('--port', type=int, default=18831)
    args = parser.parse_args(argv)
    try:
        pid = int(args.pid_file.read_text().strip()) if args.pid_file else None
        found = processes()
        clients, pids = broker_clients(args.port) if args.mode == 'prep' else (False, set())
        ok, offenders = check(args.mode, found, pid=pid, ledger=args.ledger,
                              clients=clients, client_pids=pids)
        for offender in sorted(offenders):
            print(offender)
        return 0 if ok else 2
    except (OSError, ValueError, IndexError, subprocess.SubprocessError):
        return 2  # Fail closed without command lines, addresses or private paths.


if __name__ == '__main__':
    sys.exit(main())
