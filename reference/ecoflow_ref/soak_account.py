"""Read-only source-separated reconciliation; run after producer/subscriber stop.

Run membership comes from all outbox/reject IDs. Unowned ledger IDs are
conservatively extras; known other-run IDs are excluded. Subscriber rejects
have no IDs, so their count is ledger-wide. Use dedicated files for a soak.
Missing inputs take precedence over failures (which are still reported).
Counts alone do not prove duration, log cleanliness or absence of intervention.
"""

import argparse
from collections import Counter
from contextlib import closing
from datetime import timedelta
import json
import math
from pathlib import Path
from urllib.parse import urlsplit
import sqlite3

from .common import content_sha256
from .normalizer import Rejection, loads_strict, parse_utc

LABEL = "SIMULATED - offline reference build, not a real device run."


def _read(path, queries):
    # mode=ro prevents an absent input from becoming a new empty database.
    with closing(sqlite3.connect(Path(path).resolve().as_uri() + '?mode=ro',
                                uri=True, timeout=5)) as conn:
        conn.row_factory = sqlite3.Row
        conn.execute('BEGIN')
        if conn.execute('PRAGMA user_version').fetchone()[0] != 1:
            raise ValueError('unsupported database version')
        return [[dict(row) for row in conn.execute(query)] for query in queries]


def reconcile(run, outbox, ledger, interval_s, planned, influx_count=None,
              influx_config=None, source="simulated"):
    """Return a JSON-safe report, including status and exit_code. Never writes DBs."""
    report = dict(label=LABEL, run=run, planned=planned, interval_s=interval_s,
                  counts={}, failures=[], missing_inputs=[])
    if not math.isfinite(interval_s):
        report['interval_s'] = None
    failures, missing = report['failures'], report['missing_inputs']

    def fail(rule, ids=()):
        failures.append(dict(rule=rule, sample_ids=sorted(set(ids)),
                             ids_unavailable=not bool(ids)))

    def finish():
        code = 2 if missing else 1 if failures else 0
        report.update(status=('PASS', 'FAIL', 'INCOMPLETE')[code], exit_code=code)
        return report

    if source not in ("simulated", "real"):
        missing.append("source must be simulated or real")
        return finish()
    report["source"] = source
    report["bucket"] = "ecoflow_" + source
    if source == "real":
        report["label"] = "REAL - EcoFlow MQTT quota run; measurement age unknown."
    if (not run or not math.isfinite(interval_s) or interval_s <= 0
            or type(planned) is not int or planned <= 0):
        missing.append('valid run, positive finite interval and positive planned count required')
        return finish()
    if influx_count is not None and (type(influx_count) is not int or influx_count < 0):
        missing.append('InfluxDB count must be a nonnegative integer')
        return finish()
    if influx_count is not None and influx_config is not None:
        missing.append('supply only one InfluxDB count source')
        return finish()
    try:
        rows, rejects, counters = _read(outbox, [
            'SELECT * FROM outbox', 'SELECT * FROM rejects', 'SELECT * FROM counters'])
        received, conflicts, subscriber_rejects = _read(ledger, [
            'SELECT * FROM received', 'SELECT * FROM conflicts', 'SELECT code FROM rejects'])
    except (OSError, sqlite3.Error, ValueError):
        missing.append('outbox or ledger missing, unreadable or incompatible')
        return finish()
    try:
        selected = [r for r in rows if r['run'] == run]
        rejected = [r for r in rejects if r['run'] == run]
        other_ids = {r['sample_id'] for r in rows + rejects if r['run'] != run}
        own_ids = {r['sample_id'] for r in selected + rejected if r['sample_id']}
        other_ids -= own_ids
        relevant = [r for r in received if r['sample_id'] not in other_ids]
        conflict_rows = [r for r in conflicts if r['sample_id'] not in other_ids]
        acked = {r['sample_id'] for r in selected if r['state'] == 'acked'}
        pending = {r['sample_id'] for r in selected if r['state'] == 'pending'}
        ledger_ids = {r['sample_id'] for r in relevant}
        repeated = {sid for sid, count in Counter(
            r['sample_id'] for r in selected + rejected if r['sample_id']).items()
                    if count > 1}
        if repeated:
            fail('sample id appears more than once', repeated)
        ledger_by_id = {r['sample_id']: r for r in relevant}
        differing = set()
        for row in selected:
            sid = row['sample_id']
            if sid not in ledger_by_id:
                continue
            delivery = ledger_by_id[sid]
            if row['record_sha256'] != delivery['record_sha256']:
                differing.add(sid)
            for stored_row in (row, delivery):
                try:
                    record = loads_strict(stored_row['record_json'])
                    if content_sha256(record) != stored_row['record_sha256']:
                        differing.add(sid)
                except (Rejection, TypeError, ValueError, OverflowError):
                    differing.add(sid)
        if differing:
            fail('outbox and ledger content differ', differing)
        wrong_source = set()
        for row in selected + relevant:
            try:
                record = loads_strict(row['record_json'])
            except Rejection:
                # Matched corrupt content already fails H1. Other corrupt rows
                # cannot establish the requested source provenance.
                record = None
            if (not isinstance(record, dict) or record.get('source') != source
                    or record.get('simulated') is not (source == 'simulated')):
                wrong_source.add(row['sample_id'])
        if wrong_source:
            fail('non-simulated record in an offline run' if source == 'simulated'
                 else 'non-real record in a real run', wrong_source)
        unstored = {r['sample_id'] for r in relevant if r['state'] != 'stored'}
        dropped = sum(r['dropped_queue_full'] for r in counters if r['run'] == run)
        produced = len(selected) + len(rejected)
        stored = len(ledger_ids - unstored)
        report['counts'] = dict(produced=produced, acked=len(acked), pending=len(pending),
            rejected=len(rejected), rejected_by_code=dict(Counter(r['code'] for r in rejected)),
            dropped_queue_full=dropped, received=len(ledger_ids), stored=stored,
            received_but_not_stored=len(unstored), duplicates=sum(r['duplicates'] for r in relevant),
            conflicts=sum(r['seen'] for r in conflict_rows),
            subscriber_rejects=dict(Counter(r['code'] for r in subscriber_rejects)))
        report['scope'] = 'outbox run IDs; unowned ledger IDs included; subscriber rejects ledger-wide'
        if not selected and not rejected and not dropped:
            missing.append('run not found in outbox')
        if produced != len(acked) + len(pending) + len(rejected):
            fail('produced != acked + pending + rejected', own_ids)
        if pending:
            fail('outbox pending after drain', pending)
        if acked - ledger_ids:
            fail('acked IDs missing from ledger', acked - ledger_ids)
        if ledger_ids - acked:
            fail('extra ledger IDs', ledger_ids - acked)
        if unstored:
            fail('received but not stored', unstored)
        if conflict_rows:
            fail('ledger conflicts', [r['sample_id'] for r in conflict_rows])
        if subscriber_rejects:
            fail('subscriber rejects (schema does not retain sample IDs)')
        if dropped:
            fail('dropped_queue_full > 0 (schema does not retain dropped IDs)')
        if produced + dropped != planned:
            fail('produced + dropped != planned', own_ids)
        # Include rejected acquisitions when their receipt timestamp is available.
        times = []
        for row in selected + rejected:
            envelope = json.loads(row['envelope_json'])
            try:
                moment = parse_utc(envelope['received_at'])
                if moment is None:
                    raise ValueError('invalid receipt time')
                times.append((moment, row['sample_id']))
            except (KeyError, TypeError, ValueError):
                missing.append('received_at unavailable for sample ' + str(row['sample_id']))
        times.sort(key=lambda item: item[0])
        gaps = []
        for left, right in zip(times, times[1:]):
            gap = (right[0] - left[0]).total_seconds()
            if gap > 2 * interval_s:
                ids = [sid for sid in (left[1], right[1]) if sid]
                gaps.append(dict(seconds=gap, sample_ids=ids))
                fail('received_at gap > 2 x interval', ids)
        report['gaps'] = gaps
        report['largest_gap_s'] = max(((b[0] - a[0]).total_seconds()
                                      for a, b in zip(times, times[1:])), default=0)
        if influx_config is not None:
            # Step 13 owns HTTP/token handling. Lazy import keeps G0 and --help independent.
            # count_samples is time-scoped, so overlapping other runs are ambiguous.
            if not times:
                missing.append('InfluxDB query requires a receipt time range')
            else:
                start, stop = times[0][0], times[-1][0] + timedelta(seconds=1)
                overlap = any(start <= parse_utc(json.loads(r['envelope_json'])['received_at']) < stop
                              for r in rows if r['run'] != run)
                if overlap:
                    missing.append('InfluxDB time range overlaps another run; supply a run-scoped count')
                else:
                    influx_count = _influx_count(influx_config, start, stop, report["bucket"])
        report['counts']['influx_distinct'] = influx_count
        if influx_count is None:
            missing.append('InfluxDB distinct sample_id count unavailable')
        elif influx_count != stored:
            fail('InfluxDB distinct count != stored (count cannot identify missing IDs)', ledger_ids)
    except (KeyError, TypeError, ValueError, OverflowError):
        missing.append('invalid or incompatible accounting records')
    return finish()


def _influx_count(config_path, start, stop, bucket="ecoflow_simulated"):
    try:
        from .influx_writer import InfluxWriter
        config = json.loads(Path(config_path).read_text(encoding='utf-8'))
        url = config.get('url', 'http://127.0.0.1:18086')
        parsed = urlsplit(url)
        if (parsed.scheme != 'http' or parsed.hostname != '127.0.0.1'
                or parsed.username or parsed.password or parsed.query or parsed.fragment
                or parsed.path not in ('', '/')):
            return None
        writer = InfluxWriter(url=url,
                              org=config['org'], token=config['token'])
        count = writer.count_samples(bucket,
                                     start.strftime('%Y-%m-%dT%H:%M:%SZ'),
                                     stop.strftime('%Y-%m-%dT%H:%M:%SZ'))
        return count if type(count) is int and count >= 0 else None
    except Exception:
        # Config, network and writer exceptions can contain secrets; never echo them.
        return None


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--source', choices=('simulated', 'real'), default='simulated')
    parser.add_argument('--run', required=True)
    parser.add_argument('--outbox', required=True)
    parser.add_argument('--ledger', required=True)
    parser.add_argument('--interval-s', required=True, type=float)
    parser.add_argument('--planned', required=True, type=int)
    influx = parser.add_mutually_exclusive_group()
    influx.add_argument('--influx-count', type=int)
    influx.add_argument('--influx-config')
    parser.add_argument('--json', action='store_true')
    args = parser.parse_args(argv)
    result = reconcile(args.run, args.outbox, args.ledger, args.interval_s,
                       args.planned, args.influx_count, args.influx_config, args.source)
    if args.json:
        print(json.dumps(result, sort_keys=True, allow_nan=False))
    else:
        print(result['label'])
        print(result['status'])
        print(json.dumps(result['counts'], sort_keys=True))
        for failure in result['failures']:
            print(failure['rule'] + ': ' + (', '.join(failure['sample_ids']) or 'IDs unavailable'))
        for message in result['missing_inputs']:
            print('Missing: ' + message)
        if 'largest_gap_s' in result:
            print('largest_gap_s:', result['largest_gap_s'])
    return result['exit_code']


if __name__ == '__main__':
    raise SystemExit(main())
