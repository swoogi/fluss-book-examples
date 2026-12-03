"""Failure evidence and the comparison deadline must survive SQL client failures."""
import contextlib
import importlib.util
import io
from pathlib import Path
import subprocess
import tempfile
import time
from types import SimpleNamespace
import unittest
from unittest.mock import patch

ROOT = Path(__file__).resolve().parents[3]
SPEC = importlib.util.spec_from_file_location(
    'lookup_freshness', ROOT / 'examples/restructure/lookup-freshness/check.py')
LOOKUP = importlib.util.module_from_spec(SPEC)
SPEC.loader.exec_module(LOOKUP)


class ComparisonFailureTest(unittest.TestCase):
    def test_timeout_preserves_partial_output(self):
        with tempfile.TemporaryDirectory() as directory:
            evidence = Path(directory)
            args = SimpleNamespace(evidence=evidence, deadline=None)
            failure = subprocess.TimeoutExpired('sql-client', 1,
                output=b'partially observed rows\n', stderr=b'connection stalled\n')
            with patch.object(LOOKUP, 'a', args, create=True), \
                 patch.object(LOOKUP.subprocess, 'run', side_effect=failure), \
                 contextlib.redirect_stdout(io.StringIO()):
                with self.assertRaisesRegex(RuntimeError, 'partial SQL output preserved'):
                    LOOKUP.sql('observe-cache.sql', 'fault', cap=1)
            self.assertEqual((evidence / 'fault.log').read_text(),
                             'partially observed rows\nconnection stalled\n')
            self.assertTrue((evidence / 'fault-timeout.json').is_file())

    def test_expired_budget_cannot_submit_another_sql_job(self):
        args = SimpleNamespace(evidence=None, deadline=time.monotonic()-1)
        with patch.object(LOOKUP, 'a', args, create=True), \
             patch.object(LOOKUP.subprocess, 'run') as execute:
            with self.assertRaisesRegex(RuntimeError, 'deadline reached'):
                LOOKUP.sql('06-e3-cache.sql', 'late-event')
            execute.assert_not_called()

    def test_hit_increase_requires_the_same_metric_source(self):
        before = dict(job_id='a', vertex_id='join', subtask=0,
                      metric_ids={'hitCount': 'join.hitCount'}, hitCount=0)
        after = {**before, 'hitCount': 1}
        self.assertTrue(LOOKUP.cache_hit_increased(before, after))
        self.assertFalse(LOOKUP.cache_hit_increased(before, before))
        for field, value in [('job_id', 'b'), ('vertex_id', 'other'),
                             ('subtask', 1), ('metric_ids', {'hitCount': 'other.hitCount'})]:
            with self.subTest(field=field), self.assertRaisesRegex(RuntimeError, field):
                LOOKUP.cache_hit_increased(before, {**after, field: value})


if __name__ == '__main__':
    unittest.main()
