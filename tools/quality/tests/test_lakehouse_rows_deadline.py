"""The Paimon row wait bounds both the Compose client and the in-container probe."""
import os
from pathlib import Path
import subprocess
import tempfile
import unittest

LABS = Path(__file__).resolve().parents[3] / 'examples' / 'restructure'
ROWS = LABS / 'lakehouse-union' / 'expected' / 'frozen.rows'


class LakehouseRowsDeadlineTests(unittest.TestCase):
    def run_probe(self, lab, limit, delay, extra_row=None):
        with tempfile.TemporaryDirectory() as directory:
            docker = Path(directory) / 'docker'
            docker.write_text(
                '#!/bin/sh\n'
                'printf "%s\\n" "$@" > "$ARGS_FILE"\n'
                'sleep "$PROBE_DELAY"\n'
                'cat "$ROWS_FILE"\n'
                + ('echo "$EXTRA_ROW"\n' if extra_row else '')
            )
            docker.chmod(0o755)
            args_file = Path(directory) / 'args'
            env = dict(os.environ, PATH=directory + ':' + os.environ['PATH'],
                       ROWS_FILE=str(ROWS), ARGS_FILE=str(args_file),
                       PROBE_DELAY=str(delay), EXTRA_ROW=extra_row or '')
            result = subprocess.run(
                [str(LABS / lab / 'wait-for-rows.sh'), 'expected/frozen.rows', str(limit)],
                env=env, capture_output=True, text=True, timeout=5,
            )
            args = args_file.read_text().splitlines()
            probe_timeout = args[args.index('timeout') + 1]
            return result, probe_timeout

    def test_late_matching_rows_fail_in_both_chapters(self):
        for lab in ('lakehouse-union', 'observability'):
            with self.subTest(lab=lab):
                result, timeout = self.run_probe(lab, limit=1, delay=8)
                self.assertEqual(result.returncode, 124, result.stderr)
                self.assertEqual(timeout, '1s')
                self.assertNotIn('Lake rows matched', result.stdout)

    def test_unexpected_paimon_row_prevents_match(self):
        extra = ROWS.read_text().splitlines()[0].replace('ord-00000001', 'other-order')
        for lab in ('lakehouse-union', 'observability'):
            with self.subTest(lab=lab):
                result, _ = self.run_probe(lab, limit=1, delay=0, extra_row=extra)
                self.assertNotEqual(result.returncode, 0)
                self.assertNotIn('Lake rows matched', result.stdout)

    def test_rows_returned_before_the_deadline_match(self):
        result, timeout = self.run_probe('lakehouse-union', limit=180, delay=0)
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertIn('Lake rows matched', result.stdout)
        self.assertEqual(timeout, '60s')
