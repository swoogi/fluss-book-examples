"""Exercise the reader-facing retry paths with controlled service responses."""
from contextlib import ExitStack
import importlib.util
import json
from pathlib import Path
import subprocess
from tempfile import TemporaryDirectory
from types import SimpleNamespace
import unittest
from unittest.mock import patch
from urllib.error import URLError

EXAMPLES = Path(__file__).resolve().parents[3] / 'examples/restructure'


def runner(chapter):
    path = EXAMPLES / chapter / 'run-smoke.py'
    spec = importlib.util.spec_from_file_location(chapter, path)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


class ReaderRetries(unittest.TestCase):
    def setUp(self):
        self.directory = TemporaryDirectory()
        self.addCleanup(self.directory.cleanup)
        self.evidence = Path(self.directory.name)
        self.elapsed = 0
        stack = ExitStack()
        self.addCleanup(stack.close)
        stack.enter_context(patch('time.monotonic', side_effect=lambda: self.elapsed))
        stack.enter_context(patch('time.sleep', side_effect=self.advance))

    def advance(self, seconds):
        self.elapsed += seconds

    def test_lake_rows(self):
        lake = runner('lakehouse-union')
        lake.args = SimpleNamespace(evidence=self.evidence)
        ready = subprocess.CompletedProcess([], 0, '\n'.join(lake.FROZEN), '')
        pending = subprocess.CompletedProcess([], 1, '', 'Paimon table unavailable')
        for responses in ([ready], [pending, ready], [pending] * 90):
            with self.subTest(responses=responses), patch.object(
                lake.subprocess, 'run', side_effect=responses
            ) as read:
                self.elapsed = 0
                if responses[-1] is ready:
                    self.assertEqual(lake.wait_for_lake('probe', lake.FROZEN), lake.FROZEN)
                else:
                    with self.assertRaisesRegex(RuntimeError, 'Timed out.*CalledProcessError'):
                        lake.wait_for_lake('probe', lake.FROZEN)
                    self.assertEqual(self.elapsed, 180)
                    self.assertIn('unavailable', (self.evidence / 'probe.log').read_text())
                self.assertEqual(read.call_count, len(responses))

    def test_recovery_reads(self):
        recovery = runner('storage-restart')
        recovery.args = SimpleNamespace(evidence=self.evidence)
        header = 'order_id customer_id order_status amount last_event_id order_version last_event_time'
        rows = ['|' + '|'.join(header.split()) + '|']
        rows.extend('|' + row + '|' for row in recovery.EXPECTED)
        output = '\n'.join([*rows, '2 rows in set'])
        success = (subprocess.CompletedProcess([], 0), output)
        for scenario in ('immediate', 'rest-then-ready', 'sql-then-ready', 'rest-unavailable', 'sql-unavailable'):
            with self.subTest(scenario=scenario):
                self.elapsed = 0
                def job_list(timeout):
                    if scenario == 'rest-unavailable' or (scenario == 'rest-then-ready' and self.elapsed == 0):
                        raise URLError('Flink REST unavailable')
                    return {}

                def sql(*args, **kwargs):
                    if scenario == 'sql-unavailable' or (scenario == 'sql-then-ready' and self.elapsed == 0):
                        self.advance(min(60, kwargs['deadline'] - self.elapsed))
                        raise subprocess.TimeoutExpired('SQL client', kwargs['timeout'])
                    return success

                with patch.object(recovery, 'jobs', side_effect=job_list), patch.object(recovery, 'sql', side_effect=sql):
                    if scenario.endswith('unavailable'):
                        with self.assertRaises((RuntimeError, TimeoutError)):
                            recovery.wait_for_recovery()
                        self.assertEqual(self.elapsed, 180)
                    else:
                        self.assertEqual(recovery.wait_for_recovery(), recovery.EXPECTED)
                attempts = json.loads((self.evidence / 'recovery-attempts.json').read_text())
                if scenario == 'immediate':
                    self.assertEqual(len(attempts), 1)
                else:
                    self.assertGreater(len(attempts), 1)
                    self.assertIn(scenario.split('-')[0] + '_error', attempts[0])
                if scenario == 'sql-then-ready':
                    self.assertTrue((self.evidence / 'recovery-attempt-1-job-cancel-results.json').exists())

    def test_reused_lake_directory_stays_intact(self):
        old = self.evidence / 'summary.json'
        old.write_bytes(b'previous run\n')
        script = EXAMPLES / 'lakehouse-union/run-smoke.sh'
        result = subprocess.run([str(script), str(self.evidence)], capture_output=True, text=True)
        self.assertEqual(result.returncode, 2)
        self.assertIn('must be empty', result.stderr)
        self.assertEqual(list(self.evidence.iterdir()), [old])
        self.assertEqual(old.read_bytes(), b'previous run\n')
