"""Offline REAL downstream contract: synthetic records only, fake writer and setup HTTP."""
import copy
import io
import json
from contextlib import redirect_stdout
from pathlib import Path
import sys
import tempfile
import unittest
from unittest.mock import patch

sys.path.insert(0, str(Path(__file__).resolve().parents[2]))
from ecoflow_ref import subscriber, soak_account
from ecoflow_ref.common import canonical_json
from ecoflow_ref.local_stack import influx_setup
from ecoflow_ref.normalizer import normalize
from ecoflow_ref.storage import Ledger, Point, to_point
from ecoflow_ref.tests.test_subscriber import FakeWriter, records, topic_of
from ecoflow_ref.tests import test_soak_account as soak_tests


class RealSubscriberTests(unittest.TestCase):
    def setUp(self):
        temp = tempfile.TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        self.ledger = Ledger(Path(temp.name) / 'ledger.sqlite')
        self.addCleanup(self.ledger.close)
        self.writer = FakeWriter()
        self.sim = records(1)[0]
        self.real = copy.deepcopy(self.sim)
        self.real.update(source='real', label='REAL', simulated=False,
                         station_id='lab-delta2-01',
                         sample_id=self.sim['sample_id'].replace('simulated:', 'real:'))

    def test_opt_in_and_both_buckets(self):
        default = subscriber.Subscriber(self.ledger, self.writer)
        self.assertEqual(default.handle(topic_of(self.real), canonical_json(self.real)), 'rejected')
        self.assertEqual(self.writer.writes, [])
        enabled = subscriber.Subscriber(self.ledger, self.writer, allow_real=True)
        for record in (self.real, self.sim):
            self.assertEqual(enabled.handle(topic_of(record), canonical_json(record)), 'new')
        self.assertEqual([b for b, _ in self.writer.writes], ['ecoflow_real', 'ecoflow_simulated'])
        self.assertEqual([b for b, _, _ in self.writer.confirms], ['ecoflow_real', 'ecoflow_simulated'])
        self.assertIn('source=real', self.writer.writes[0][1])
        self.assertIn('label=REAL', self.writer.writes[0][1])

    def test_no_cross_bucket_write_even_enabled(self):
        enabled = subscriber.Subscriber(self.ledger, self.writer, allow_real=True)
        for record, wrong in ((self.sim, 'ecoflow_real'), (self.real, 'ecoflow_simulated')):
            with patch.object(subscriber, 'to_point', return_value=Point(wrong, to_point(record).line)):
                self.assertFalse(enabled.store(record))
        self.assertEqual(self.writer.writes, [])

    def test_pending_real_cannot_escape_default_gate(self):
        self.ledger.observe(self.real)
        disabled = subscriber.Subscriber(self.ledger, self.writer)
        self.assertEqual(disabled.retry_pending(), (1, 0))
        enabled = subscriber.Subscriber(self.ledger, self.writer, allow_real=True)
        self.assertEqual(enabled.retry_pending(), (1, 1))
        self.assertEqual(self.writer.writes[0][0], 'ecoflow_real')

    def test_cli_flag_and_default_start_logs(self):
        self.ledger.observe(self.real)
        for flag, banner in (([], 'SIMULATED'), (['--allow-real'], 'REAL-enabled')):
            with patch('ecoflow_ref.influx_writer.load_local_config', return_value={}), \
                 patch('ecoflow_ref.influx_writer.writer_from_config', return_value=self.writer), \
                 patch.object(subscriber, 'build_client', return_value=None), \
                 patch.object(subscriber, 'install_signal_handlers'), \
                 patch.object(subscriber.Subscriber, 'run', return_value=0), \
                 self.assertLogs(subscriber.log, level='INFO') as logs:
                self.assertEqual(subscriber.main(['--ledger', str(self.ledger.path)] + flag), 0)
            self.assertTrue(any(banner + ' subscriber start:' in line for line in logs.output))
            self.assertEqual(len(self.writer.writes), bool(flag))

    def test_stale_real_preserves_quality_and_numeric_gaps(self):
        from ecoflow_ref.simulator import simulate
        env = simulate('charge', 'stale-real', count=1)[0]
        env.update(source='real', simulated=False, station_id='lab-delta2-01',
                   sample_id=env['sample_id'].replace('simulated:', 'real:'), snapshot_stale=True)
        record = normalize(env)
        enabled = subscriber.Subscriber(self.ledger, self.writer, allow_real=True)
        self.assertEqual(enabled.handle(topic_of(record), canonical_json(record)), 'new')
        bucket, line = self.writer.writes[0]
        self.assertEqual(bucket, 'ecoflow_real')
        self.assertIn('station_input_w_status="stale"', line)
        self.assertNotIn('station_input_w=', line)
        self.assertIsNone(record['quality']['station_input_w']['measured_at'])


class RealSoakTests(unittest.TestCase):
    setUp = soak_tests.SoakTests.setUp
    populate = soak_tests.SoakTests.populate
    report = soak_tests.SoakTests.report
    assert_fail = soak_tests.SoakTests.assert_fail
    # Reuse the existing SQLite fixture, only add tests for the real path.
    def make_real(self):
        for env in self.envelopes:
            env.update(source='real', simulated=False, station_id='lab-delta2-01',
                       sample_id=env['sample_id'].replace('simulated:', 'real:'))

    def test_real_pass_and_query_bucket(self):
        self.make_real()
        self.populate()
        config = self.root / 'influx.json'
        config.write_text(json.dumps(dict(org='vpp', token='synthetic-secret')))
        with patch('ecoflow_ref.influx_writer.InfluxWriter') as writer:
            writer.return_value.count_samples.return_value = 3
            report = self.report(source='real', influx_count=None, influx_config=config)
        self.assertEqual(report['status'], 'PASS')
        self.assertEqual(report['bucket'], 'ecoflow_real')
        self.assertTrue(report['label'].startswith('REAL'))
        self.assertEqual(writer.return_value.count_samples.call_args.args[0], 'ecoflow_real')
        args = ['--source', 'real', '--run', 'soak', '--outbox', str(self.outpath),
                '--ledger', str(self.ledgerpath), '--interval-s', '10', '--planned', '3',
                '--influx-count', '3', '--json']
        output = io.StringIO()
        with redirect_stdout(output):
            self.assertEqual(soak_account.main(args), 0)
        self.assertEqual(json.loads(output.getvalue())['source'], 'real')

    def test_real_rejects_simulated(self):
        self.populate()
        self.assert_fail(self.report(source='real'), 'non-real')

    def test_default_rejects_real(self):
        self.make_real()
        self.populate()
        self.assert_fail(self.report(), 'non-simulated')

    def test_real_same_gap_rule(self):
        self.make_real()
        self.envelopes[2]['received_at'] = '2026-11-20T00:30:00Z'
        self.populate()
        self.assert_fail(self.report(source='real'), 'gap >')


class RealSetupTests(unittest.TestCase):
    def test_bucket_creation_and_idempotent_upgrade(self):
        # Real InfluxDB 2.x answers a missing bucket name with 404 (local loopback test 2026-11-29).
        lookups = {'missing-404': (404, b'{"code":"not found","message":"bucket not found"}'),
                   'missing-empty': (200, b'{"buckets":[]}'),
                   'existing': (200, b'{"buckets":[{"id":"real"}]}')}
        for case, lookup in lookups.items():
            existing = case == 'existing'
            with self.subTest(case=case):
                replies = [lookup]
                if not existing:
                    replies += [(200, b'{"orgs":[{"id":"org-id"}]}'), (201, b'{}')]
                with patch.object(influx_setup, '_request', side_effect=replies) as request:
                    self.assertTrue(influx_setup.ensure_real_bucket('http://127.0.0.1:18086', 'test-token'))
                if not existing:
                    body = request.call_args.kwargs['body']
                    self.assertEqual(body['name'], 'ecoflow_real')
                    self.assertEqual(body['retentionRules'][0]['everySeconds'], influx_setup.RETENTION_S)
                else:
                    self.assertEqual(request.call_count, 1)
        for status in (401, 500):
            with self.subTest(lookup_status=status), \
                 patch.object(influx_setup, '_request', return_value=(status, b'{}')) as request, \
                 patch('sys.stderr', new_callable=io.StringIO):
                self.assertFalse(influx_setup.ensure_real_bucket('http://127.0.0.1:18086', 'test-token'))
                self.assertEqual(request.call_count, 1)

    def test_existing_install_ensures_real_without_rewriting_secrets(self):
        with tempfile.TemporaryDirectory() as temp:
            secrets = Path(temp) / 'secrets'
            secrets.mkdir()
            file = secrets / 'influx.json'
            file.write_text('{"token":"test-token"}')
            before = file.read_bytes()
            with patch.object(influx_setup, 'wait_healthy', return_value=True), \
                 patch.object(influx_setup, '_request', return_value=(200, b'{"allowed":false}')), \
                 patch.object(influx_setup, '_bucket_ok', return_value=(True, 'present')), \
                 patch.object(influx_setup, 'ensure_real_bucket', return_value=True) as ensure, \
                 redirect_stdout(io.StringIO()):
                self.assertEqual(influx_setup.main(['--run-dir', temp]), 0)
            ensure.assert_called_once()
            self.assertEqual(file.read_bytes(), before)

    def test_first_setup_ensures_real_bucket(self):
        with tempfile.TemporaryDirectory() as temp:
            responses = [(200, b'{"allowed":true}'), (201, b'{}')]
            with patch.object(influx_setup, 'wait_healthy', return_value=True), \
                 patch.object(influx_setup, '_request', side_effect=responses), \
                 patch.object(influx_setup, '_bucket_ok', return_value=(True, 'present')), \
                 patch.object(influx_setup, 'ensure_real_bucket', return_value=True) as ensure, \
                 redirect_stdout(io.StringIO()) as output:
                self.assertEqual(influx_setup.main(['--run-dir', temp]), 0)
            ensure.assert_called_once()
            config = json.loads((Path(temp) / 'secrets/influx.json').read_text())
            self.assertNotIn(config['token'], output.getvalue())
            self.assertNotIn(config['password'], output.getvalue())
            self.assertEqual(config['bucket'], 'ecoflow_simulated')


class RealDashboardTests(unittest.TestCase):
    def test_dashboard_targets_and_quality_gaps(self):
        path = Path(subscriber.__file__).parent / 'local_stack/grafana/dashboards/ecoflow_real.json'
        dashboard = json.loads(path.read_text())
        self.assertEqual(dashboard['uid'], 'ecoflow-ref-real')
        self.assertIn('# REAL DATA', dashboard['panels'][0]['options']['content'])
        queries = '\n'.join(t['query'] for p in dashboard['panels'] for t in p.get('targets', []))
        self.assertNotIn('ecoflow_simulated', queries)
        for panel in dashboard['panels']:
            for target in panel.get('targets', []):
                self.assertIn('from(bucket: "ecoflow_real")', target['query'])
                self.assertIn('r.label == "REAL"', target['query'])
            if panel['type'] == 'timeseries':
                self.assertFalse(panel['fieldConfig']['defaults']['custom']['spanNulls'])
                self.assertIn('spine', panel['targets'][0]['query'])
        for field in ('station_input_w', 'station_output_w', 'ac_input_w', 'ac_output_w',
                      'battery_soc_pct', 'battery_remain_time_min'):
            self.assertIn(field, queries)
        self.assertIn('stale', json.dumps(dashboard))
        self.assertIn('unknown', json.dumps(dashboard))
