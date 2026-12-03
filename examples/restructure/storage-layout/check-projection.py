"""Compare the two SQL results with the partition/bucket scanner's rows."""
from datetime import datetime
from pathlib import Path
import re
import sys

sys.path.insert(0, str(Path(__file__).resolve().parents[2] / 'common'))
from flink_tableau import result_tables

HEADERS = ['event_id', 'order_id', 'event_type', 'event_time', 'customer_id',
           'total_amount', 'shipping_address', 'event_day']
PROJECTION = ['event_day', 'order_id', 'total_amount']


def verify(evidence):
    expected = []
    for line in (evidence / 'layout.log').read_text().splitlines():
        if line.startswith('ROW|'):
            row = dict(field.split('=', 1) for field in line.split('|')[1:])
            timestamp = datetime.fromisoformat(row['event_time'].replace('Z', '+00:00'))
            expected.append([row['event_id'], row['order_id'], row['event_type'],
                             timestamp.strftime('%Y-%m-%d %H:%M:%S.%f')[:-3],
                             row['customer_id'], row['amount'], row['address'], row['day']])
    ordered = sorted(expected, key=lambda row: (row[-1], row[1]))
    selected = [[row[-1], row[1], row[5]] for row in ordered if row[-1] == '2026-08-05']
    full = (evidence / 'full-rows.log').read_text()
    projection = (evidence / 'projection.log').read_text()
    # EXPLAIN prints its own multiline table before the projected SELECT.
    sections = re.split(r'^1 row in set(?: \([^)\n]+\))?$', projection, flags=re.M)
    if len(sections) != 2:
        raise ValueError('Missing or ambiguous EXPLAIN result')
    if len(ordered) != 16 or result_tables(full, {'full': HEADERS})['full'] != ordered:
        raise ValueError('Full SQL rows differ from the 16 scanned rows')
    if len(selected) != 8 or result_tables(sections[1], {'selected': PROJECTION})['selected'] != selected:
        raise ValueError('Projected SQL rows differ from the eight selected scanner rows')


if __name__ == '__main__':
    verify(Path(sys.argv[1]))
