"""Run the reader CLI with controlled SQL, metadata and TaskManager responses."""
import hashlib
from http.server import BaseHTTPRequestHandler, HTTPServer
import json
import os
from pathlib import Path
import subprocess
import tempfile
import threading
import unittest

LAB = Path(__file__).resolve().parents[3] / 'examples/restructure/remote-log'

DOCKER = """#!/bin/sh
case "$*" in
  "inspect taskmanager")
    printf '[{"Id":"%s","Created":"2026-01-01","State":{"Status":"running"},"NetworkSettings":{"Networks":{"lab":{"IPAddress":"10.1.0.2"}}}}]' "$READER" ;;
  "inspect rustfs") echo '[{"State":{"Health":{"Status":"healthy"}}}]' ;;
  *"ps -a -q taskmanager") echo taskmanager ;;
  *"ps -a -q rustfs") echo rustfs ;;
  *"exec -T taskmanager"*|*"logs --no-color"*) exit 0 ;;
  *"java -cp "*) printf 'earliest_offset=0\\nlatest_offset_exclusive=200\\n' ;;
  *"sql-client.sh -f "*) cat "$ROWS" ;;
  *) echo "Unexpected Docker call: $*" >&2; exit 2 ;;
esac
"""


class TaskManagers(BaseHTTPRequestHandler):
    def do_GET(self):
        if self.path != '/taskmanagers':
            self.send_error(404)
            return
        self.send_response(200)
        self.end_headers()
        self.wfile.write(b'{"taskmanagers":[{"id":"10.1.0.2:1234"}]}')

    def log_message(self, *args):
        pass


class RemoteLogRecoveryTests(unittest.TestCase):
    def setUp(self):
        temp = tempfile.TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        self.root = Path(temp.name)
        docker = self.root / 'docker'
        docker.write_text(DOCKER)
        docker.chmod(0o755)
        http = HTTPServer(('127.0.0.1', 0), TaskManagers)
        thread = threading.Thread(target=http.serve_forever, daemon=True)
        thread.start()
        self.addCleanup(http.server_close)
        self.addCleanup(http.shutdown)
        self.env = {**os.environ, 'PATH': str(self.root) + os.pathsep + os.environ['PATH'],
                    'FLINK_UI_PORT': str(http.server_port)}

        # An event's sequence need not equal its Fluss offset.
        sequences = [1, 0, *range(2, 200)]
        self.payloads = [(seq, ''.join(hashlib.sha256(f'{seq}:{n}'.encode()).hexdigest()
                                      for n in range(64))) for seq in sequences]

    def read(self, name, payloads, baseline=None):
        evidence = self.root / name
        evidence.mkdir()
        (evidence / 'reader-generation.json').write_text(json.dumps({'container_id': name}))
        sql = evidence / 'fixture.sql-output'
        sql.write_text('| _log_offset | seq | payload |\n' +
                       ''.join(f'| {i} | {seq} | {payload} |\n'
                               for i, (seq, payload) in enumerate(payloads)) +
                       f'{len(payloads)} rows in set (1.0 seconds)\n')
        args = [str(LAB / 'verify-read.sh'), str(evidence)]
        if baseline is not None:
            args.append(str(baseline))
        result = subprocess.run(args, cwd=LAB, capture_output=True, text=True, timeout=15,
                                env={**self.env, 'READER': name, 'ROWS': str(sql)})
        return result, evidence

    def test_recovered_offsets_must_match_the_healthy_read(self):
        result, healthy = self.read('healthy', self.payloads)
        self.assertEqual(0, result.returncode, result.stderr)
        original = (healthy / 'result.json').read_bytes()

        result, recovered = self.read('recovered', self.payloads, healthy)
        self.assertEqual(0, result.returncode, result.stderr)
        self.assertEqual('recovery-matches-healthy',
                         json.loads((recovered / 'result.json').read_text())['result'])
        swapped = [self.payloads[1], self.payloads[0], *self.payloads[2:]]
        for name, rows, baseline, message in [
                ('swapped', swapped, healthy, 'differ at offset=0'),
                ('missing-baseline', self.payloads, self.root / 'absent', 'No such file'),
                ('truncated', self.payloads[:-1], healthy, 'offsets must cover'),
                ('corrupt-payload', [(1, 'bad'), *self.payloads[1:]], healthy, 'payload differs')]:
            with self.subTest(name=name):
                result, failed = self.read(name, rows, baseline)
                self.assertNotEqual(0, result.returncode)
                self.assertNotIn('PASS', result.stdout)
                self.assertIn(message, json.loads((failed / 'failure.json').read_text())['error'])
                self.assertFalse((failed / 'result.json').exists())
        self.assertEqual(original, (healthy / 'result.json').read_bytes())
