"""SIMULATED reconciliation tests: real SQLite APIs, no running stack."""
import io
import json
from contextlib import redirect_stdout
from pathlib import Path
import subprocess
import sys
import tempfile
import types
import unittest
from unittest.mock import patch

_PACKAGE_PARENT = str(Path(__file__).resolve().parents[2])  # .../vpp-c2c
if _PACKAGE_PARENT not in sys.path:
    sys.path.insert(0, _PACKAGE_PARENT)

from ecoflow_ref.common import Outcome, PublishResult
from ecoflow_ref.normalizer import normalize
from ecoflow_ref.outbox import Outbox
from ecoflow_ref.simulator import simulate
from ecoflow_ref.storage import Ledger
from ecoflow_ref.soak_account import main, reconcile


class Ack:
    def publish(self, record, timeout_s):
        return PublishResult(Outcome.ACKED, record['sample_id'])


class SoakTests(unittest.TestCase):
    def setUp(self):
        temp = tempfile.TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        self.root = Path(temp.name)
        self.outpath, self.ledgerpath = self.root / 'out.sqlite', self.root / 'ledger.sqlite'
        self.out = Outbox(self.outpath, max_pending=3)
        self.ledger = Ledger(self.ledgerpath)
        self.addCleanup(self.out.close)
        self.addCleanup(self.ledger.close)
        self.envelopes = simulate('charge', 'soak', count=3, interval_s=10)

    def populate(self, missing=None, drain=True, stored=True):
        for i, env in enumerate(self.envelopes):
            self.out.enqueue(env, 'soak')
            if i != missing:
                record = normalize(env)
                self.ledger.observe(record)
                if stored:
                    self.ledger.mark_stored(record['sample_id'])
        if drain:
            self.out.drain(Ack())

    def report(self, **kwargs):
        params = dict(run='soak', outbox=self.outpath, ledger=self.ledgerpath,
                      interval_s=10, planned=3, influx_count=3)
        params.update(kwargs)
        return reconcile(**params)

    def assert_fail(self, result, text, sample_id=None):
        self.assertEqual((result['status'], result['exit_code']), ('FAIL', 1))
        matched = [f for f in result['failures'] if text in f['rule']]
        self.assertTrue(matched, result)
        if sample_id:
            self.assertIn(sample_id, matched[0]['sample_ids'])

    def test_clean_pass_and_read_only(self):
        self.populate()
        before = (self.out.counts(), self.ledger.counts())
        result = self.report()
        self.assertEqual((result['status'], result['exit_code']), ('PASS', 0))
        self.assertEqual(result['counts']['produced'], 3)
        self.assertEqual(result['largest_gap_s'], 10)
        self.assertEqual(before, (self.out.counts(), self.ledger.counts()))

    def test_missing_acked_id(self):
        self.populate(missing=1)
        self.assert_fail(self.report(influx_count=2), 'missing from ledger',
                         self.envelopes[1]['sample_id'])

    def test_conflict(self):
        self.populate()
        changed = normalize(self.envelopes[1])
        changed['station_input_w'] += 1
        self.assertEqual(self.ledger.observe(changed), 'conflict')
        self.assert_fail(self.report(), 'conflicts', changed['sample_id'])

    def test_no_influx_count_is_incomplete_even_with_failure(self):
        self.populate(missing=1)
        report = self.report(influx_count=None)
        self.assertEqual((report['status'], report['exit_code']), ('INCOMPLETE', 2))
        self.assertTrue(report['failures'])

    def test_large_gap_names_both_endpoints(self):
        self.envelopes = simulate('charge', 'soak', count=3, interval_s=21)
        self.populate()
        result = self.report()
        self.assert_fail(result, 'gap', self.envelopes[0]['sample_id'])
        self.assertEqual(result['largest_gap_s'], 21)
        self.assertEqual(len(result['gaps']), 2)
        self.assertIn(self.envelopes[1]['sample_id'], result['gaps'][0]['sample_ids'])

    def test_duplicates_pass_and_count(self):
        self.populate()
        for _ in range(2):
            self.ledger.observe(normalize(self.envelopes[0]))
        report = self.report()
        self.assertEqual(report['status'], 'PASS')
        self.assertEqual(report['counts']['duplicates'], 2)

    def test_queue_full(self):
        self.populate(drain=False)
        extra = simulate('charge', 'dropped', count=1)[0]
        self.assertEqual(self.out.enqueue(extra, 'soak').state, 'refused_full')
        self.out.drain(Ack())
        result = self.report(planned=4)
        self.assert_fail(result, 'dropped_queue_full')
        self.assertEqual(result['counts']['dropped_queue_full'], 1)

    def test_pending_and_not_stored(self):
        self.populate(drain=False, stored=False)
        report = self.report(influx_count=0)
        self.assert_fail(report, 'outbox pending', self.envelopes[0]['sample_id'])
        self.assert_fail(report, 'received but not stored', self.envelopes[0]['sample_id'])

    def test_extra_unowned_id_is_not_hidden(self):
        self.populate()
        extra = normalize(simulate('charge', 'extra', count=1)[0])
        self.ledger.observe(extra)
        self.ledger.mark_stored(extra['sample_id'])
        self.assert_fail(self.report(influx_count=4), 'extra ledger', extra['sample_id'])

    def test_known_other_run_excluded(self):
        self.populate()
        for env in simulate('charge', 'other', count=2):
            self.out.enqueue(env, 'other')
            self.ledger.observe(normalize(env))
        self.assertEqual(self.report()['status'], 'PASS')

    def test_subscriber_reject_fails_globally(self):
        self.populate()
        self.ledger.reject('invalid_json', 'test', b'bad')
        self.assert_fail(self.report(), 'subscriber rejects')

    def test_planned_and_influx_mismatch(self):
        self.populate()
        self.assert_fail(self.report(planned=4), '!= planned')
        self.assert_fail(self.report(influx_count=2), 'count != stored')

    def test_rejected_acquisition_counted(self):
        self.populate()
        env = simulate('charge', 'bad', count=1)[0]
        env['data']['pd.wattsInSum'] = -1
        self.out.enqueue(env, 'soak')
        report = self.report(planned=4)
        self.assertEqual(report['status'], 'PASS')
        self.assertEqual(report['counts']['rejected_by_code'], {'invalid_measurement': 1})

    def test_gap_exact_boundary_passes(self):
        self.envelopes = simulate('charge', 'soak', count=3, interval_s=20)
        self.populate()
        self.assertEqual(self.report()['status'], 'PASS')

    def test_missing_file_not_created_and_unknown_run(self):
        absent = self.root / 'absent.sqlite'
        self.assertEqual(self.report(outbox=absent)['status'], 'INCOMPLETE')
        self.assertFalse(absent.exists())
        self.assertEqual(self.report(run='absent')['status'], 'INCOMPLETE')

    def test_invalid_inputs(self):
        self.populate()
        for kw in ({'interval_s': 0}, {'interval_s': float('nan')},
                   {'planned': -1}, {'influx_count': -1}):
            with self.subTest(kw=kw):
                self.assertEqual(self.report(**kw)['status'], 'INCOMPLETE')

    def test_config_uses_writer_and_range(self):
        self.populate()
        config = self.root / 'influx.json'
        config.write_text(json.dumps(dict(org='vpp', token='fake-secret')))
        calls = []
        class Writer:
            def __init__(self, **kwargs):
                pass
            def count_samples(self, *args):
                calls.append(args)
                return 3
        module = types.ModuleType('ecoflow_ref.influx_writer')
        module.InfluxWriter = Writer
        with patch.dict(sys.modules, {'ecoflow_ref.influx_writer': module}):
            report = self.report(influx_count=None, influx_config=config)
        self.assertEqual(report['status'], 'PASS')
        self.assertEqual(calls[0][0], 'ecoflow_simulated')
        self.assertEqual(calls[0][1], self.envelopes[0]['received_at'])
        self.assertNotIn('fake-secret', json.dumps(report))

    def test_missing_config_is_incomplete(self):
        self.populate()
        report = self.report(influx_count=None, influx_config=self.root / 'missing.json')
        self.assertEqual(report['status'], 'INCOMPLETE')

    def test_cli_json_and_text_exit_codes(self):
        self.populate(missing=1)
        args = ['--run', 'soak', '--outbox', str(self.outpath), '--ledger',
                str(self.ledgerpath), '--interval-s', '10', '--planned', '3']
        for suffix, code in ((['--influx-count', '2'], 1), ([], 2)):
            output = io.StringIO()
            with redirect_stdout(output):
                self.assertEqual(main(args + suffix + ['--json']), code)
            self.assertEqual(json.loads(output.getvalue())['exit_code'], code)
        output = io.StringIO()
        with redirect_stdout(output):
            self.assertEqual(main(args + ['--influx-count', '2']), 1)
        self.assertIn(self.envelopes[1]['sample_id'], output.getvalue())

    def test_invalid_rejected_timestamp_is_incomplete(self):
        self.populate()
        env = simulate('charge', 'invalid-time', count=1)[0]
        env['received_at'] = 'bad'
        self.out.enqueue(env, 'soak')
        self.assertEqual(self.report(planned=4)['status'], 'INCOMPLETE')

    def test_nan_interval_json_is_valid(self):
        output = io.StringIO()
        with redirect_stdout(output):
            code = main(['--run', 'soak', '--outbox', str(self.outpath),
                         '--ledger', str(self.ledgerpath), '--interval-s', 'nan',
                         '--planned', '3', '--json'])
        self.assertEqual(code, 2)
        self.assertIsNone(json.loads(output.getvalue())['interval_s'])

    def test_help_without_site_packages(self):
        # -S ensures even a machine with paho installed cannot import it.
        script = ('import sys; sys.path.insert(0, ' + repr(_PACKAGE_PARENT) + '); '
                  'from ecoflow_ref.soak_account import main; main(["--help"])')
        result = subprocess.run([sys.executable, '-S', '-c', script],
                                capture_output=True, text=True)
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertIn('--influx-config', result.stdout)


if __name__ == '__main__':
    unittest.main()
