"""The six-run comparison must reject exclusions and mislabeled conditions."""
import importlib.util
import json
from pathlib import Path
import subprocess
import tempfile
import unittest
from unittest.mock import patch

LAB = Path(__file__).resolve().parents[3] / 'examples/restructure/load-comparison'
ORDER = [('a01', 1), ('b01', 64), ('b02', 64), ('a02', 1), ('a03', 1), ('b03', 64)]


class LoadComparisonStatusTests(unittest.TestCase):
    def test_failed_recheck_removes_reports_and_success_clears_failure(self):
        spec = importlib.util.spec_from_file_location('compare_results', LAB / 'compare_results.py')
        module = importlib.util.module_from_spec(spec)
        spec.loader.exec_module(module)
        good = {'runs': [], 'conditions': {}}
        with tempfile.TemporaryDirectory() as directory:
            evidence = Path(directory)
            report = evidence / 'comparison.md'
            summary = evidence / 'comparison.json'
            failure = evidence / 'comparison-failure.json'
            raw = evidence / 'raw.csv'
            raw.write_text('measurement')
            with patch.object(module, 'compare', side_effect=[good, ValueError('missing sample'), good]):
                module.publish_comparison(evidence)
                self.assertTrue(report.exists() and summary.exists())
                with self.assertRaisesRegex(ValueError, 'missing sample'):
                    module.publish_comparison(evidence)
                self.assertFalse(report.exists())
                self.assertFalse(summary.exists())
                self.assertEqual(json.loads(failure.read_text())['status'], 'excluded')
                module.publish_comparison(evidence)
            self.assertTrue(report.exists())
            self.assertEqual(json.loads(summary.read_text()), good)
            self.assertFalse(failure.exists())
            self.assertEqual(raw.read_text(), 'measurement')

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
