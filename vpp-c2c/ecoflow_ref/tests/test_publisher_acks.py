"""Test publisher ACK handling with synthetic records and fake clients."""

import copy
from contextlib import closing
import json
from pathlib import Path
import sqlite3
import sys
import tempfile
import unittest
from unittest.mock import Mock

_PACKAGE_PARENT = str(Path(__file__).resolve().parents[2])  # .../vpp-c2c
if _PACKAGE_PARENT not in sys.path:
    sys.path.insert(0, _PACKAGE_PARENT)

from ecoflow_ref.common import Outcome, PublishResult, canonical_json, content_sha256
from ecoflow_ref.normalizer import normalize
from ecoflow_ref.outbox import Outbox, OutboxConflict
from ecoflow_ref.publisher import ConfigError, Publisher, PublisherConfig, telemetry_topic
from ecoflow_ref.simulator import simulate
from ecoflow_ref.soak_account import reconcile
from ecoflow_ref.storage import Ledger, RecordError, admit, parse_topic


class Ack:
    def publish(self, record, timeout_s):
        return PublishResult(Outcome.ACKED, record['sample_id'])


class AccountingCase(unittest.TestCase):
    def setUp(self):
        temp = tempfile.TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        self.root = Path(temp.name)
        self.outpath = self.root / 'out.sqlite'
        self.ledgerpath = self.root / 'ledger.sqlite'
        self.out = Outbox(self.outpath)
        self.ledger = Ledger(self.ledgerpath)
        self.addCleanup(self.out.close)
        self.addCleanup(self.ledger.close)
        self.env = simulate('charge', 'a1', count=1)[0]
        self.sid = self.env['sample_id']

    def populate(self, changed=None):
        self.out.enqueue(self.env, 'a1')
        self.out.drain(Ack())
        record = normalize(self.env)
        if changed:
            changed(record)
        self.ledger.observe(record)
        self.ledger.mark_stored(self.sid)

    def report(self, planned=1):
        return reconcile('a1', self.outpath, self.ledgerpath, 10, planned, influx_count=1)

    def assert_rule(self, rule, planned=1):
        result = self.report(planned)
        self.assertEqual(result['status'], 'FAIL', result)
        matches = [f for f in result['failures'] if rule in f['rule']]
        self.assertTrue(matches, result)
        self.assertIn(self.sid, matches[0]['sample_ids'])

    def sql(self, path, statement, args=()):
        with closing(sqlite3.connect(path)) as conn:
            with conn:
                conn.execute(statement, args)


class ChangedRecordTests(AccountingCase):
    def test_first_delivery_mutation(self):
        self.populate(lambda r: r.update(station_input_w=r['station_input_w'] + 1))
        self.assertEqual(self.ledger.counts()['conflicts'], 0)
        self.assert_rule('outbox and ledger content differ')

    def test_stored_hashes_recomputed_from_json(self):
        self.populate()
        original = normalize(self.env)
        changed = copy.deepcopy(original)
        changed['station_input_w'] += 1
        for path, table in ((self.outpath, 'outbox'), (self.ledgerpath, 'received')):
            with self.subTest(table=table):
                self.sql(path, f'UPDATE {table} SET record_json = ?',
                         (canonical_json(changed).decode(),))
                self.assert_rule('outbox and ledger content differ')
                self.sql(path, f'UPDATE {table} SET record_json = ?',
                         (canonical_json(original).decode(),))

    def test_strict_json_rejects_duplicate_keys(self):
        self.populate()
        self.sql(self.ledgerpath, 'UPDATE received SET record_json = ?',
                 ('{"source":"simulated","source":"simulated"}',))
        self.assert_rule('outbox and ledger content differ')


class RejectedRecordTests(AccountingCase):
    def test_rejected_first_conflicts_with_valid_or_changed_reject(self):
        bad = copy.deepcopy(self.env)
        bad['data']['pd.wattsInSum'] = -1
        self.assertEqual(self.out.enqueue(bad, 'a1').state, 'rejected')
        before = self.out.counts()
        self.assertEqual(self.out.enqueue(bad, 'other').state, 'rejected')
        for value in (self.env, dict(bad, model='wrong')):
            with self.subTest(value=value):
                with self.assertRaises(OutboxConflict):
                    self.out.enqueue(value, 'a1')
        self.assertEqual(self.out.counts(), before)
        self.assertIsNone(self.out.get(self.sid))

    def test_accepted_first_keeps_original(self):
        self.out.enqueue(self.env, 'a1')
        bad = dict(self.env, model='wrong')
        with self.assertRaises(OutboxConflict):
            self.out.enqueue(bad, 'a1')
        self.assertEqual(self.out.enqueue(self.env, 'other').state, 'duplicate')
        self.assertEqual(json.loads(self.out.get(self.sid)['envelope_json']), self.env)

    def test_no_usable_id_deduplicates_by_hash(self):
        for sid in (None, 123):
            bad = dict(self.env, sample_id=sid)
            self.out.enqueue(bad, 'a1')
            self.out.enqueue(bad, 'a1')
        self.assertEqual(sum(self.out.counts()['rejected'].values()), 2)

    def test_accounting_detects_preexisting_reused_id(self):
        self.populate()
        bad = dict(self.env, model='wrong')
        self.sql(self.outpath,
                 'INSERT INTO rejects VALUES (?, ?, ?, ?, ?, ?)',
                 (content_sha256(bad), 'a1', self.sid, 'invalid_envelope',
                  canonical_json(bad).decode(), '2026-11-17T00:00:00Z'))
        self.assert_rule('sample id appears more than once', planned=2)


class PublisherConfigTests(unittest.TestCase):
    def test_direct_configuration_refused_before_factory(self):
        for kwargs in ({'host': '192.0.2.1'}, {'mode': 'aws'}, {'mode': 'bogus'},
                       {'port': 0}, {'port': 65536}, {'port': True},
                       {'station_id': 'bad/station'}, {'topic_root': '/solar/'}):
            with self.subTest(kwargs=kwargs):
                factory = Mock()
                with self.assertRaises(ConfigError):
                    p = Publisher(PublisherConfig(**kwargs), factory)
                    p.connect(timeout_s=0.001)
                factory.assert_not_called()

    def test_from_env_rejects_same_invalid_settings(self):
        for env in ({'MQTT_HOST': '192.0.2.1'}, {'MQTT_MODE': 'aws'},
                    {'MQTT_PORT': '65536'}, {'STATION_ID': 'bad/station'}):
            with self.subTest(env=env):
                with self.assertRaises(ConfigError):
                    PublisherConfig.from_env(env)


class M2(unittest.TestCase):
    def test_bad_roots_refused_at_each_boundary(self):
        for root in ('/solar/', 'solar/+/', 'solar/#/', 'solar/\x00/', 'solar', '', None):
            with self.subTest(root=root):
                factory = Mock()
                with self.assertRaises(ConfigError):
                    Publisher(PublisherConfig(topic_root=root), factory)
                factory.assert_not_called()
                with self.assertRaises(ValueError):
                    parse_topic('unused', root)
                with self.assertRaises(ValueError):
                    admit('unused', b'{}', root)

    def test_valid_roots_round_trip(self):
        record = normalize(simulate('charge', 'roots', count=1)[0])
        for root in ('solar/', 'custom/path/'):
            cfg = PublisherConfig.from_env({'MQTT_TOPIC_ROOT': root})
            topic = telemetry_topic(cfg.topic_root, record['station_id'], record['source'])
            self.assertEqual(admit(topic, canonical_json(record), root), record)


class M3(unittest.TestCase):
    def test_prefix_and_boolean_mismatches_refused_before_send(self):
        original = normalize(simulate('charge', 'provenance', count=1)[0])
        for changes in ({'sample_id': original['sample_id'].replace('simulated:', 'real:')},
                        {'simulated': False}, {'simulated': 1}, {'simulated': None}):
            with self.subTest(changes=changes):
                factory = Mock()
                publisher = Publisher(PublisherConfig(), factory)
                # A connected client can still receive a rejected PUBACK.
                client = Mock()
                client.publish.return_value.rc = 0
                client.publish.return_value.mid = 1
                client.publish.return_value.is_published.return_value = True
                publisher._client = client
                publisher._connected.set()
                self.assertEqual(publisher.publish(dict(original, **changes)).outcome, Outcome.REFUSED)
                client.publish.assert_not_called()
                factory.assert_not_called()


class M4(unittest.TestCase):
    def test_non_utf8_json_refused(self):
        record = normalize(simulate('charge', 'encoding', count=1)[0])
        topic = telemetry_topic('solar/', record['station_id'], record['source'])
        for encoding in ('utf-16', 'utf-32', 'utf-16-le', 'utf-32-le'):
            with self.subTest(encoding=encoding):
                with self.assertRaises(RecordError) as caught:
                    admit(topic, json.dumps(record).encode(encoding))
                self.assertEqual(caught.exception.code, 'invalid_json')
        self.assertEqual(admit(topic, bytearray(canonical_json(record))), record)


class M5(AccountingCase):
    def test_synthetic_real_only_run_fails(self):
        self.env.update(source='real', simulated=False,
                        sample_id=self.sid.replace('simulated:', 'real:'))
        self.sid = self.env['sample_id']
        self.populate()
        self.assert_rule('non-simulated record in an offline run')

    def test_either_store_non_simulated_fails(self):
        self.populate()
        original = normalize(self.env)
        for path, table in ((self.outpath, 'outbox'), (self.ledgerpath, 'received')):
            with self.subTest(table=table):
                record = dict(original, source='real')
                self.sql(path, f'UPDATE {table} SET record_json = ?, record_sha256 = ?',
                         (canonical_json(record).decode(), content_sha256(record)))
                self.assert_rule('non-simulated record in an offline run')
                self.sql(path, f'UPDATE {table} SET record_json = ?, record_sha256 = ?',
                         (canonical_json(original).decode(), content_sha256(original)))
