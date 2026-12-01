"""Synthetic readings, fake clocks and loopback only; no real config access."""
from copy import deepcopy
from datetime import datetime, timezone
import contextlib
import io
import unittest
from unittest.mock import patch

from ecoflow_ref import first_contact as fc
from ecoflow_ref.reader import CloudReads, Reader, Snapshot, StaleDetector
from ecoflow_ref.simulator import simulate
from ecoflow_ref.storage import validate_record, to_point
from ecoflow_ref.tests import test_first_contact as fixtures


def data(scenario='charge'):
    return simulate(scenario, 'reader', count=1)[0]['data']


class ReaderTests(unittest.TestCase):
    def reader(self, acquire, **kwargs):
        self.now = 0
        def sleep(delay):
            self.now += delay
        return Reader(acquire, station_id='sim-reader', clock=lambda: self.now,
                      sleep=sleep, utcnow=lambda: datetime(2026, 11, 23, tzinfo=timezone.utc), **kwargs)

    def test_frozen_charging_online_true_boundary_and_quality(self):
        snapshot = Snapshot(data(), True)
        original = deepcopy(snapshot.data)
        reader = self.reader(lambda _: snapshot, max_reads=4, interval_s=30, stale_after_s=60)
        rows = list(reader.poll())
        self.assertEqual([r.stale for r in rows], [False, False, False, True])
        self.assertEqual([r.unchanged_s for r in rows], [0, 30, 60, 90])
        self.assertTrue(all(r.online for r in rows))
        self.assertEqual(rows[0].record['quality']['station_input_w'],
                         {'status': 'unknown', 'measured_at': None})
        for name, quality in rows[-1].record['quality'].items():
            self.assertEqual(quality, {'status': 'stale', 'measured_at': None})
            self.assertIsNone(rows[-1].record[name])
        validate_record(rows[-1].record)
        point = to_point(rows[-1].record)
        self.assertIsNotNone(point)
        self.assertEqual(snapshot.data, original)
        self.assertEqual(len({r.record['sample_id'] for r in rows}), 4)
        self.assertTrue(all(r.record['simulated'] for r in rows))
        self.assertNotIn('pd.', repr(rows))
        with self.assertRaises(ValueError):
            list(reader.poll())

    def test_idle_repeats_and_offline_are_unknown(self):
        for row in self.reader(lambda _: Snapshot(data('idle'), False), max_reads=5,
                               interval_s=100, stale_after_s=1).poll():
            self.assertFalse(row.stale)
            self.assertFalse(row.online)
            self.assertEqual(row.record['quality']['station_input_w']['status'], 'unknown')

    def test_each_power_key_and_quota_change_reset(self):
        keys = ('pd.wattsInSum', 'pd.wattsOutSum', 'inv.inputWatts', 'inv.outputWatts')
        for key in keys:
            detector = StaleDetector(10)
            raw = dict.fromkeys(keys, 0)
            raw[key] = 23
            self.assertFalse(detector.observe(raw, 0)[0])
            self.assertTrue(detector.observe(raw, 11)[0])
            raw['extra'] = 1
            self.assertEqual(detector.observe(raw, 12), (False, 0))
            self.assertTrue(detector.observe(raw, 23)[0])
            raw[key] = 0
            self.assertFalse(detector.observe(raw, 99)[0])

    def test_failures_stop_at_three_no_retry_or_exception_echo(self):
        calls = []
        def acquire(i):
            calls.append(i)
            raise OSError('PRIVATE SERIAL SECRET')
        rows = list(self.reader(acquire, max_reads=20).poll())
        self.assertEqual(calls, [0, 1, 2])
        self.assertTrue(all(r.error == 'read_or_normalize_failed' for r in rows))
        self.assertNotIn('PRIVATE', repr(rows))

    def test_success_resets_failure_count_and_gap_preserves_timer(self):
        calls = []
        def acquire(i):
            calls.append(self.now)
            return None if i in (1, 2, 4, 5) else Snapshot(data())
        rows = list(self.reader(acquire, max_reads=7, interval_s=10, stale_after_s=1).poll())
        self.assertEqual(len(rows), 7)
        self.assertEqual(calls, list(range(0, 70, 10)))
        self.assertEqual([r.stale for r in rows], [False, False, False, True, False, False, True])
        self.assertEqual([rows[i].unchanged_s for i in (0, 3, 6)], [0, 30, 60])

    def test_default_frozen_run_is_stale_after_one_failed_acquisition(self):
        rows = list(self.reader(lambda i: None if i == 10 else Snapshot(data())).poll())
        self.assertEqual(len(rows), 20)
        self.assertIsNotNone(rows[10].error)
        self.assertEqual([r.attempt for r in rows if r.stale], list(range(11, 20)))
        self.assertEqual(rows[11].unchanged_s, 330)

    def test_non_simulated_bounds_constructor_only(self):
        def forbidden(_):
            self.fail('constructor must not acquire')
        with patch('socket.create_connection', side_effect=AssertionError('network forbidden')):
            for interval, count in ((29, 20), (30, 121), (1e-9, 10**9)):
                with self.assertRaises(ValueError):
                    Reader(forbidden, station_id='test', simulated=False,
                           interval_s=interval, max_reads=count)
            Reader(forbidden, station_id='test', simulated=False, interval_s=30, max_reads=120)
            Reader(forbidden, station_id='test', interval_s=1e-9, max_reads=10**9)

    def test_exact_multiple_read_duration_keeps_on_time_slot(self):
        starts = []
        def acquire(_):
            starts.append(self.now)
            self.now += 60
            return Snapshot(data())
        list(self.reader(acquire, max_reads=3, interval_s=30).poll())
        self.assertEqual(starts, [0, 60, 120])

    def test_normalization_failure_resets_observation_window(self):
        def acquire(i):
            return Snapshot({'pd.wattsInSum': -1}) if i == 2 else Snapshot(data())
        rows = list(self.reader(acquire, max_reads=5, stale_after_s=30).poll())
        self.assertIsNotNone(rows[2].error)
        self.assertEqual([rows[i].unchanged_s for i in (0, 1, 3, 4)], [0, 30, 0, 30])
        self.assertFalse(any(r.stale for r in rows))

    def test_normalization_failures_count(self):
        for raw in ({}, {'pd.wattsInSum': -1}, {'pd.wattsInSum': float('nan')}, []):
            rows = list(self.reader(lambda _: Snapshot(raw), max_reads=9).poll())
            self.assertEqual(len(rows), 3)
            self.assertTrue(all(r.record is None for r in rows))

    def test_slow_reads_skip_slots(self):
        starts = []
        def acquire(_):
            starts.append(self.now)
            self.now += 35
            return Snapshot(data())
        list(self.reader(acquire, max_reads=3, interval_s=30).poll())
        self.assertEqual(starts, [0, 60, 120])

    def test_policy_validation(self):
        for name in ('interval_s', 'stale_after_s'):
            for value in (0, -1, True, float('inf'), float('nan')):
                with self.assertRaises(ValueError):
                    Reader(lambda _: None, station_id='test', **{name: value})
        for value in (0, -1, True, 1.5):
            with self.assertRaises(ValueError):
                Reader(lambda _: None, station_id='test', max_reads=value)
        detector = StaleDetector()
        detector.observe(data(), 5)
        with self.assertRaises(ValueError):
            detector.observe(data(), 4)

    def test_real_host_refused_before_any_io(self):
        with patch('socket.create_connection', side_effect=AssertionError('network forbidden')):
            with patch.object(fc, 'private_run_dir', side_effect=AssertionError('files forbidden')):
                with self.assertRaises(fc.ProbeError):
                    CloudReads(fc.Config('fake-access', 'fake-secret', 'fake-sn'))

    def test_loopback_transport_to_normalizer_and_private_files(self):
        # Reuse only the existing fake-server fixture, never its real-host config.
        fixture = fixtures.FirstContactTests()
        fixture.setUp()
        try:
            server = fixture.server()
            cfg = fc.Config('FAKE-ACCESS', 'FAKE-SECRET', 'SIMULATED-DELTA2',
                            f'127.0.0.1:{server.server_port}')
            acquire = CloudReads(cfg)
            with self.assertRaises(ValueError):
                self.reader(acquire, simulated=False)
            rows = list(self.reader(acquire, max_reads=2, stale_after_s=1).poll())
            self.assertEqual(len(fixture.requests), 4)
            self.assertEqual([r[0].split('?')[0] for r in fixture.requests],
                             [fc.LIST_PATH, fc.QUOTA_PATH] * 2)
            self.assertTrue(rows[-1].stale)
            self.assertTrue(rows[0].record['simulated'])
            self.assertEqual(rows[0].record['station_output_w'], 58)
            saved = fixture.saved()
            self.assertEqual(len(saved), 4)
            self.assertTrue(all(p.stat().st_mode & 0o777 == 0o600 for p in saved))
            with self.assertRaises(ValueError):
                self.reader(acquire)
            fixture.replies[fc.LIST_PATH] = (503, b'{"code":"unavailable"}')
            fixture.requests.clear()
            with contextlib.redirect_stdout(io.StringIO()):
                failures = list(self.reader(CloudReads(cfg), max_reads=20).poll())
            self.assertEqual(len(failures), 3)
            self.assertEqual(len(fixture.requests), 6)
            self.assertTrue(all(r.error for r in failures))
        finally:
            fixture.doCleanups()


if __name__ == '__main__':
    unittest.main()
