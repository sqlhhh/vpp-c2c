"""SIMULATED chart semantics: preserve missing values and acquisition gaps."""
import sys
from pathlib import Path
import tempfile
import unittest
import xml.etree.ElementTree as ET

sys.path.insert(0, str(Path(__file__).resolve().parents[2]))
from ecoflow_ref.charts import FIELDS, TITLE, freshness, parse_rows, render, segments


class ChartTests(unittest.TestCase):
    def test_null_and_long_gap_break_lines_zero_preserved(self):
        rows = [dict(time=t, station_input_w=v) for t, v in
                [(0, 0), (10, 4), (20, None), (30, 7), (70, 9)]]
        self.assertEqual(segments(rows, 'station_input_w', 10),
                         [[(0, 0), (10, 4)], [(30, 7)], [(70, 9)]])

    def test_csv_repeated_tables_and_missing_field(self):
        data = (',result,table,_time,sample_id,station_input_w\n'
                ',_result,0,2026-11-21T00:00:00Z,simulated:a,0\n\n'
                ',result,table,_time,sample_id,ac_input_w\n'
                ',_result,1,2026-11-21T00:00:10Z,simulated:b,7\n')
        rows = parse_rows(data, {'simulated:a', 'simulated:b'})
        self.assertEqual(rows[0]['station_input_w'], 0)
        self.assertIsNone(rows[0]['ac_input_w'])
        self.assertIsNone(rows[1]['station_input_w'])
        with self.assertRaises(ValueError):
            parse_rows(data, {'simulated:a'})

    def test_nonfinite_and_negative_watts_refused(self):
        for value in ('nan', 'inf', '-1'):
            with self.subTest(value=value), self.assertRaises(ValueError):
                parse_rows('_time,sample_id,station_input_w\n2026-11-21T00:00:00Z,a,'+value+'\n', {'a'})

    def test_freshness_keeps_long_pause_and_tail(self):
        rows = [dict(time=10), dict(time=40)]
        self.assertEqual(freshness(rows, 50), [(10, 0), (40, 30), (40, 0), (50, 10)])
        self.assertEqual(freshness([], 50), [])

    def test_svg_is_valid_labelled_and_escapes_run(self):
        rows = [dict(time=0, sample_id='simulated:a', **{f: 0 for f in FIELDS})]
        with tempfile.TemporaryDirectory() as directory:
            render(rows, 'SIMULATED <test>', 0, 60, 10, Path(directory))
            for name in ('watts.svg', 'freshness.svg'):
                root = ET.parse(Path(directory)/name).getroot()
                self.assertEqual(root.find('{http://www.w3.org/2000/svg}title').text, TITLE)
                self.assertIn('SIMULATED <test>', ''.join(root.itertext()))


if __name__ == '__main__':
    unittest.main()
