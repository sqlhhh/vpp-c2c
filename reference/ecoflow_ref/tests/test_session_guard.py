"""Offline process-table fixtures only: never inspect or signal real processes."""
import contextlib
import io
from pathlib import Path
import tempfile
import unittest
from unittest.mock import patch

from ecoflow_ref import session_guard as sg


class SessionGuardTests(unittest.TestCase):
    def subscriber(self, ledger='/session/ledger.sqlite'):
        return (sg.MODULES[0], ['python', '-m', sg.MODULES[0], '--ledger', ledger])

    def test_every_conflicting_module_and_bootstrap_is_found(self):
        for module in sg.MODULES:
            self.assertEqual(sg.process_module(['python', '-I', '-m', module]), module)
            self.assertEqual(sg.process_module(['python', module.replace('.', '/') + '.py']), module)
            self.assertEqual(sg.process_module(['python', '-I', '-c', f'from {module} import main\nmain([])']), module)
        self.assertIsNone(sg.process_module(['python', '-m', 'ecoflow_ref.session_guard']))
        self.assertIsNone(sg.process_module(['python', 'unrelated.py']))

    def test_prep_refuses_every_process_and_established_clients(self):
        for module in sg.MODULES:
            self.assertEqual(sg.check('prep', {42: (module, [])}), (False, {42}))
        self.assertEqual(sg.check('prep', {}, clients=True, client_pids={90}), (False, {90}))
        self.assertEqual(sg.check('prep', {}, clients=True), (False, set()))  # PID hidden: fail closed
        self.assertEqual(sg.check('prep', {}), (True, set()))

    def test_live_exempts_only_own_recorded_subscriber(self):
        ledger = Path('/session/ledger.sqlite')
        own = self.subscriber()
        self.assertEqual(sg.check('live', {42: own}, pid=42, ledger=ledger), (True, set()))
        for module in sg.MODULES:
            self.assertEqual(sg.check('live', {42: own, 43: (module, [])}, pid=42, ledger=ledger),
                             (False, {43}))
        self.assertEqual(sg.check('live', {42: self.subscriber('/other')}, pid=42, ledger=ledger),
                         (False, {42}))
        self.assertEqual(sg.check('live', {}, pid=42, ledger=ledger), (False, {42}))

    def test_ss_filter_and_pid_only_diagnostic(self):
        import subprocess
        with patch.object(sg.subprocess, 'run', return_value=subprocess.CompletedProcess([], 0,
                          '127.0.0.1:18831 users:(("private",pid=90,fd=1))\n', '')) as run:
            self.assertEqual(sg.broker_clients(18831), (True, {90}))
            self.assertIn('( sport = :18831 or dport = :18831 )', run.call_args.args[0])
        out = io.StringIO()
        with patch.object(sg, 'processes', return_value={42: self.subscriber()}), \
                patch.object(sg, 'broker_clients', return_value=(True, {90})), \
                contextlib.redirect_stdout(out):
            self.assertEqual(sg.main(['prep']), 2)
        self.assertEqual(out.getvalue(), '42\n90\n')

    def test_process_scan_disappearing_process_and_bootstrap(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            (root / '43').mkdir()
            (root / '44').mkdir()
            (root / '43/cmdline').write_bytes(b'python\0-I\0-c\0from ecoflow_ref.subscriber import main\0')
            self.assertEqual(set(sg.processes(root)), {43})

    def test_unrelated_odd_command_lines_do_not_abort_the_scan(self):
        # A trailing -c or a non-UTF-8 argument in another process must not refuse every session.
        self.assertIsNone(sg.process_module(['tool', '-c']))
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            for pid, cmdline in ((50, b'tool\0-c\0'), (51, b'cat\0caf\xe9\0'),
                                 (52, b'python\0-m\0ecoflow_ref.run_live\0\xff\0')):
                (root / str(pid)).mkdir()
                (root / str(pid) / 'cmdline').write_bytes(cmdline)
            self.assertEqual({pid: module for pid, (module, _) in sg.processes(root).items()},
                             {52: 'ecoflow_ref.run_live'})

    def test_inspection_error_refuses_without_details(self):
        out = io.StringIO()
        with patch.object(sg, 'processes', side_effect=PermissionError('private')), \
                contextlib.redirect_stdout(out):
            self.assertEqual(sg.main(['prep']), 2)
        self.assertEqual(out.getvalue(), '')
