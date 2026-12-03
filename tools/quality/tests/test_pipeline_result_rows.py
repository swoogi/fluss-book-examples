"""Exercise the order and checkpoint observation CLIs with Flink batch output."""
import os
from pathlib import Path
import subprocess
import sys
import tempfile
import unittest

LABS = Path(__file__).resolve().parents[3] / 'examples/restructure'
HISTORY = """| event_id | order_id | customer_id | order_version | event_time | order_status | amount | _log_offset |
| e1 | ord-00000001 | cus-000001 | 1 | 2026-10-01 00:00:01.000 | created | 15000.00 | 0 |
| e2 | ord-00000002 | cus-000002 | 1 | 2026-10-01 00:00:02.000 | created | 18000.00 | 1 |
2 rows in set (3.31 seconds)
"""
CURRENT = """| order_id | customer_id | order_status | amount | last_event_id | order_version | last_event_time |
| ord-00000001 | cus-000001 | created | 15000.00 | e1 | 1 | 2026-10-01 00:00:01.000 |
| ord-00000002 | cus-000002 | created | 18000.00 | e2 | 1 | 2026-10-01 00:00:02.000 |
2 rows in set (2.53 seconds)
"""
PROGRESS = """| order_id | processed_count | sum_order_version | last_offset |
| ord-00000001 | 1 | 1 | 0 |
| ord-00000002 | 1 | 1 | 1 |
2 rows in set (2.36 seconds)
"""


def with_extra(table, row):
    return table.replace('2 rows in set', row + '\n3 rows in set')


class PipelineResultTests(unittest.TestCase):
    def test_reader_observes_each_complete_select(self):
        with tempfile.TemporaryDirectory() as directory:
            docker = Path(directory, 'docker')
            docker.write_text('#!/bin/sh\nprintf "%s" "$SQL_RESULT"\n')
            docker.chmod(0o755)
            for lab, stage in (('order-pipeline', 'created'), ('checkpoint-recovery', 'initial')):
                aggregate = PROGRESS if lab == 'checkpoint-recovery' else ''
                seeded = HISTORY + '> FROM orders_latest;Empty set (1.08 seconds)\n'
                if aggregate:
                    seeded += 'Flink SQL> Empty set (1.12 seconds)\n'
                cases = [
                    (stage, HISTORY + CURRENT + aggregate, None),
                    ('seeded', seeded, None),
                    ('seeded', seeded.rsplit('\n', 2)[0] + '\n', 'missing or incomplete'),
                    (stage, HISTORY + CURRENT.replace('2 rows in set', '3 rows in set')
                     + aggregate, 'row count differs'),
                    (stage, with_extra(HISTORY, '| x1 | alt-key | cus | 1 | t | paid | 5 | 2 |')
                     + CURRENT + aggregate, 'extra history rows'),
                    (stage, HISTORY + with_extra(CURRENT, '| alt-key | cus | paid | 5 | x1 | 1 | t |')
                     + aggregate, 'extra current rows'),
                ]
                if aggregate:
                    cases.append((stage, HISTORY + CURRENT
                                  + with_extra(aggregate, '| alt-key | 1 | 1 | 9 |'),
                                  'extra progress rows'))
                for observed_stage, output, error in cases:
                    with self.subTest(lab=lab, stage=observed_stage, error=error):
                        result = subprocess.run(
                            [sys.executable, 'check.py', 'observe', '--stage', observed_stage],
                            cwd=LABS / lab, capture_output=True, text=True, timeout=8,
                            env={**os.environ, 'PATH': directory + os.pathsep + os.environ['PATH'],
                                 'SQL_RESULT': output})
                        self.assertEqual(result.returncode == 0, error is None,
                                         result.stdout + result.stderr)
                        self.assertEqual(f'PASS {observed_stage}:' in result.stdout, error is None)
                        if error:
                            self.assertIn(error, result.stderr)
