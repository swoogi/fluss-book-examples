"""The six-run comparison must reject exclusions and mislabeled conditions."""
import json
from pathlib import Path
import subprocess
import tempfile
import unittest

LAB = Path(__file__).resolve().parents[3] / 'examples/restructure/load-comparison'
ORDER = [('a01', 1), ('b01', 64), ('b02', 64), ('a02', 1), ('a03', 1), ('b03', 64)]


class LoadComparisonStatusTests(unittest.TestCase):
    def test_statuses_must_match_measured_conditions(self):
        for changed in ({'status': 'excluded'}, {'max_app_in_flight': 64}):
            with self.subTest(changed=changed), tempfile.TemporaryDirectory() as directory:
                evidence = Path(directory)
                plan = [{'run_id': run, 'max_app_in_flight': cap} for run, cap in ORDER]
                statuses = [dict(item, status='executed') for item in plan]
                statuses[0].update(changed)
                (evidence / 'plan.json').write_text(json.dumps({'order': plan}))
                (evidence / 'environment.json').write_text('{"fixed": {}}')
                (evidence / 'run-statuses.json').write_text(json.dumps(statuses))
                result = subprocess.run([str(LAB / 'compare-results.sh'), directory],
                                        capture_output=True, text=True)
                self.assertNotEqual(result.returncode, 0)
                failure = json.loads((evidence / 'comparison-failure.json').read_text())
                self.assertEqual(failure['error'], 'run status or condition differs: a01')
                self.assertFalse((evidence / 'comparison.md').exists())


if __name__ == '__main__':
    unittest.main()
