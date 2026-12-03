"""Check the reader's observation command against unexpected SQL result rows."""
import os
from pathlib import Path
import subprocess
import sys
import tempfile
import unittest

LAB = Path(__file__).resolve().parents[3] / 'examples/restructure/first-storage'
CREATED = """| event_id | order_id | order_status |
| e1 | ord-00000001 | created |
| e2 | ord-00000002 | created |
2 rows in set (3.61 seconds)
| order_id | order_status | last_event_id |
| ord-00000001 | created | e1 |
| ord-00000002 | created | e2 |
2 rows in set (2.51 seconds)
| order_id | order_status | last_event_id |
| ord-00000002 | created | e2 |
1 row in set (1.24 seconds)
| check_name | observed_value |
| point_count | 1 |
1 row in set (0.72 seconds)
"""


class FirstStorageObservationTests(unittest.TestCase):
    def test_created_stage_checks_all_returned_rows(self):
        with tempfile.TemporaryDirectory() as temp:
            docker = Path(temp, 'docker')
            docker.write_text('#!/bin/sh\nprintf "%s" "$SQL_RESULT"\n')
            docker.chmod(0o755)
            for section, extra in (
                ('baseline', ''),
                ('history', '| e5 | ord-00000003 | created |'),
                ('current', '| other-key | created | e5 |'),
                ('point', '| other-key | created | e5 |'),
            ):
                with self.subTest(section=section):
                    output = CREATED
                    if extra:
                        end_marker = {'history': '2 rows in set (3.61 seconds)',
                                      'current': '2 rows in set (2.51 seconds)',
                                      'point': '1 row in set (1.24 seconds)'}[section]
                        summary = end_marker.replace('2 rows', '3 rows').replace('1 row ', '2 rows ')
                        output = output.replace(end_marker, extra + '\n' + summary)
                    result = subprocess.run(
                        [sys.executable, 'check.py', 'observe', '--stage', 'created'],
                        cwd=LAB, env={**os.environ, 'PATH': temp + os.pathsep + os.environ['PATH'],
                                      'SQL_RESULT': output}, capture_output=True, text=True)
                    self.assertEqual(result.returncode == 0, section == 'baseline',
                                     result.stdout + result.stderr)
                    self.assertEqual('PASS created:' in result.stdout, section == 'baseline')
