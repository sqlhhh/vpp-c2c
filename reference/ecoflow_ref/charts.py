"""SIMULATED run-scoped InfluxDB SVG receipts; Python standard library only.

Receipt time is the simulator's storage index, not device measurement time or
observed database arrival. Freshness is reconstructed from that index; this
does not measure transport latency. Missing values and acquisition gaps remain
gaps. No resampling, interpolation or fabricated acquisitions are performed.
"""
import argparse
from datetime import datetime, timezone
from html import escape
import json
import math
from pathlib import Path
import sqlite3

from .influx_writer import _csv_tables, flux_string, load_local_config, writer_from_config

LABEL = 'SIMULATED - offline reference build, not a real device run.'
TITLE = 'SIMULATED DATA - offline reference build, not a real device'
FIELDS = ('station_input_w', 'station_output_w', 'ac_input_w', 'ac_output_w')
COLORS = ('#56d6d0', '#ffb45b', '#9bafff', '#ef8fba')


def timestamp(value):
    return datetime.fromisoformat(value.replace('Z', '+00:00')).timestamp()


def parse_rows(text, allowed):
    rows = {}
    for header, values in _csv_tables(text):
        row = dict(zip(header, values))
        if 'error' in row:
            raise ValueError('InfluxDB returned an error table')
        sid = row.get('sample_id')
        if sid not in allowed:
            raise ValueError('query returned an ID outside the selected run')
        item = dict(sample_id=sid, time=timestamp(row['_time']))
        for field in FIELDS:
            cell = row.get(field, '')
            value = float(cell) if cell else None
            if value is not None and (not math.isfinite(value) or value < 0):
                raise ValueError('invalid watt value returned by InfluxDB')
            item[field] = value
        if sid in rows and rows[sid] != item:
            raise ValueError('conflicting query rows')
        rows[sid] = item
    return sorted(rows.values(), key=lambda row: (row['time'], row['sample_id']))


def segments(rows, field, interval):
    """Separate paths at nulls and at acquisition gaps > 2 x interval."""
    result, current = [], []
    for row in rows:
        value = row[field]
        if value is None or (current and row['time']-current[-1][0] > 2*interval):
            if current:
                result.append(current)
            current = []
        if value is not None:
            current.append((row['time'], value))
    if current:
        result.append(current)
    return result


def freshness(rows, stop):
    """Sawtooth age from stored receipt timestamps; unknown before first point."""
    result = []
    for i, row in enumerate(rows):
        end = rows[i+1]['time'] if i+1 < len(rows) else stop
        result.extend(((row['time'], 0), (end, max(0, end-row['time']))))
    return result


def text(x, y, value, size=15, color='#b7c7d9', extra=''):
    return f'<text x="{x}" y="{y}" font-size="{size}" fill="{color}" {extra}>{escape(str(value))}</text>'


def svg_header(height, run, subtitle, notice=None):
    return [f'<svg xmlns="http://www.w3.org/2000/svg" width="1440" height="{height}" viewBox="0 0 1440 {height}">',
            '<!-- '+LABEL+' -->', '<title>'+TITLE+'</title>',
            '<rect width="1440" height="100%" fill="#0b1422"/>',
            '<g font-family="Arial, sans-serif">',
            '<rect x="32" y="28" width="1376" height="5" rx="2" fill="#56d6d0"/>',
            text(48, 76, TITLE, 27, '#f3f7fc'),
            text(48, 108, run+'  |  '+subtitle, 17),
            text(48, 136, notice or 'Source: local InfluxDB / ecoflow_simulated. Time = simulated received_at (storage index).',
                 15, '#ffb45b' if notice else '#b7c7d9')]


def panel(parts, top, height, heading, color, points, start, stop, ymax):
    left, right, bottom = 110, 1380, top+height-42
    ytop = top+43
    parts.extend(['<rect x="48" y="'+str(top)+'" width="1344" height="'+str(height)+'" rx="12" fill="#132237"/>',
                  text(68, top+28, heading, 18, color)])
    for i in range(5):
        v = ymax*i/4
        y = bottom-(bottom-ytop)*i/4
        parts.extend([f'<path d="M {left} {y} H {right}" stroke="#293a50"/>',
                      text(left-14, y+5, f'{v:g}', 12, extra='text-anchor="end"')])
    for i in range(7):
        t = start+(stop-start)*i/6
        x = left+(right-left)*i/6
        parts.append(text(x, bottom+23, datetime.fromtimestamp(t, timezone.utc).strftime('%H:%M:%S'), 12, extra='text-anchor="middle"'))
    for sequence in points:
        xy = [(left+(t-start)/(stop-start)*(right-left), bottom-v/ymax*(bottom-ytop)) for t, v in sequence]
        path = ' '.join(('M' if i == 0 else 'L')+f'{x:.2f},{y:.2f}' for i, (x, y) in enumerate(xy))
        parts.append(f'<path d="{path}" fill="none" stroke="{color}" stroke-width="1.7"/>')
        if len(xy) == 1:
            parts.append(f'<circle cx="{xy[0][0]:.2f}" cy="{xy[0][1]:.2f}" r="2.5" fill="{color}"/>')


def render(rows, run, start, stop, interval, output, notice=None):
    output.mkdir(parents=True, exist_ok=True)
    subtitle = f'{len(rows)} stored acquisitions | {interval:g} s planned interval | UTC'
    parts = svg_header(1110, run, subtitle, notice)
    for i, (field, color) in enumerate(zip(FIELDS, COLORS)):
        maximum = max((r[field] for r in rows if r[field] is not None), default=1)
        ymax = max(10, math.ceil(maximum*1.12/10)*10)
        panel(parts, 164+i*216, 202, 'SIMULATED / '+field+' (W)', color,
              segments(rows, field, interval), start, stop, ymax)
    parts += [text(48, 1060, 'Missing fields and receipt gaps > 2 x interval break the line. Zero remains zero; no gaps are filled.', 15),
              text(48, 1086, 'Seeded charge scenario. Community field mappings unverified on the lab unit. No real device or AWS tested.', 15), '</g></svg>']
    (output/'watts.svg').write_text('\n'.join(parts)+'\n')
    age = freshness(rows, stop)
    parts = svg_header(650, run, subtitle, notice)
    panel(parts, 170, 342, 'SIMULATED / seconds since last stored receipt timestamp', '#56d6d0',
          [age] if age else [], start, stop, max(12, max((v for _, v in age), default=1)*1.15))
    parts += [text(48, 550, 'Age rises between stored timestamps and resets to zero at each sample. Unknown before the first sample.', 16),
              text(48, 580, 'Reconstructed from simulated received_at, not observed arrival time; this does not measure delivery latency.', 16),
              text(48, 610, 'SIMULATED software evidence only. No real device or AWS tested.', 16), '</g></svg>']
    (output/'freshness.svg').write_text('\n'.join(parts)+'\n')


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--run', required=True)
    parser.add_argument('--outbox', required=True)
    parser.add_argument('--stack-run-dir', required=True)
    parser.add_argument('--output', required=True)
    parser.add_argument('--stop', help='UTC exclusive query/chart stop; default current time')
    parser.add_argument('--notice', help='Visible evidence limitation shown on both charts')
    args = parser.parse_args(argv)
    with sqlite3.connect(Path(args.outbox).resolve().as_uri()+'?mode=ro', uri=True) as conn:
        selected = conn.execute('select sample_id, envelope_json from outbox where run=?', (args.run,)).fetchall()
    if not selected:
        parser.error('no acquired samples for selected SIMULATED run')
    envelopes = [json.loads(row[1]) for row in selected]
    if any(e['source'] != 'simulated' for e in envelopes):
        parser.error('non-simulated acquisition refused')
    settings = json.loads((Path(args.outbox).parent/'runs'/(args.run+'.json')).read_text())
    start = settings['start']
    stop = args.stop or datetime.now(timezone.utc).isoformat()
    if timestamp(stop) <= timestamp(start):
        parser.error('stop must follow start')
    allowed = {row[0] for row in selected}
    ids = ','.join(flux_string(sid) for sid in sorted(allowed))
    fields = ','.join(flux_string(f) for f in FIELDS+('station_input_w_status',))
    query = ('// '+LABEL+'\nfrom(bucket: "ecoflow_simulated")\n'
        f'  |> range(start: time(v: {flux_string(start)}), stop: time(v: {flux_string(stop)}))\n'
        '  |> filter(fn: (r) => r._measurement == "ecoflow_station" and r.label == "SIMULATED" and r.source == "simulated")\n'
        f'  |> filter(fn: (r) => contains(value: r.sample_id, set: [{ids}]))\n'
        f'  |> filter(fn: (r) => contains(value: r._field, set: [{fields}]))\n'
        '  |> map(fn: (r) => ({r with _value: if r._field == "station_input_w_status" then 0.0 else float(v: r._value)}))\n'
        '  |> group()\n  |> pivot(rowKey: ["_time", "sample_id"], columnKey: ["_field"], valueColumn: "_value")\n'
        '  |> sort(columns: ["_time"])')
    config = load_local_config(args.stack_run_dir)
    writer = writer_from_config(config, timeout_s=30)
    try:
        status, csv_text = writer._query(query)
    except Exception:
        raise SystemExit('SIMULATED InfluxDB query failed (details withheld to protect credentials)') from None
    if status != 200:
        raise SystemExit('SIMULATED InfluxDB query failed, HTTP '+str(status))
    rows = parse_rows(csv_text, allowed)
    if not rows:
        raise SystemExit('SIMULATED query returned no samples; no chart produced')
    output = Path(args.output)
    render(rows, args.run, timestamp(start), timestamp(stop), settings['interval_s'], output, args.notice)
    (output/'query.flux').write_text(query+'\n')
    (output/'influx_rows.csv').write_text(LABEL+'\n'+csv_text)
    summary = dict(label=LABEL, run=args.run, query_start=start, query_stop=stop,
                   acquisitions_in_outbox=len(allowed), samples_in_influx=len(rows),
                   missing_influx_ids=sorted(allowed-{r['sample_id'] for r in rows}),
                   nulls={f: sum(r[f] is None for r in rows) for f in FIELDS},
                   largest_receipt_gap_s=max((b['time']-a['time'] for a, b in zip(rows, rows[1:])), default=0),
                   freshness_basis='reconstructed simulated received_at, not observed database arrival')
    (output/'query_summary.json').write_text(json.dumps(summary, indent=2)+'\n')
    print(json.dumps(summary, sort_keys=True))
    return 0


if __name__ == '__main__':
    raise SystemExit(main())
