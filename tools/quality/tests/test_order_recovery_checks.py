"""Test the reader's restart command and the shared seven-column order result."""
import json
import os
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
import subprocess
import sys
import tempfile
import threading
import unittest

EXAMPLES = Path(__file__).resolve().parents[3] / 'examples'
sys.path.insert(0, str(EXAMPLES / 'common'))
from order_rows import COLUMNS, order_rows

LABS = EXAMPLES / 'restructure'
EXPECTED = (LABS / 'lakehouse-union/expected/frozen.rows').read_text().splitlines()


class OrderRecoveryChecks(unittest.TestCase):
    def test_unexpected_order_survives_sql_parsing(self):
        rows = [row.replace('T00:', ' 00:').replace('Z', '.000') for row in EXPECTED]
        extra = rows[0].replace('ord-00000001', 'other-order')
        for projected in (rows, [*rows, extra]):
            sql = '\n'.join(['|' + '|'.join(COLUMNS) + '|',
                             *['|' + row + '|' for row in projected],
                             f'{len(projected)} rows in set (0.12 seconds)'])
            parsed = order_rows(sql)
            self.assertEqual(parsed == EXPECTED, len(projected) == 2)
            self.assertEqual(len(parsed), len(projected))

    def start_with_overviews(self, counts, limit):
        class Handler(BaseHTTPRequestHandler):
            def do_GET(self):
                self.server.paths.append(self.path)
                count = counts.pop(0) if len(counts) > 1 else counts[0]
                self.send_response(200)
                self.end_headers()
                self.wfile.write(json.dumps({'taskmanagers': count}).encode())

            def log_message(self, *args):
                pass

        with ThreadingHTTPServer(('127.0.0.1', 0), Handler) as server:
            server.paths = []
            thread = threading.Thread(target=server.serve_forever, daemon=True)
            thread.start()
            try:
                with tempfile.TemporaryDirectory() as directory:
                    docker = Path(directory) / 'docker'
                    docker.write_text('#!/bin/sh\nexit 0\n')
                    docker.chmod(0o755)
                    env = dict(os.environ, PATH=directory + ':' + os.environ['PATH'],
                               FLINK_UI_PORT=str(server.server_port))
                    env.pop('FLINK_REST_URL', None)
                    result = subprocess.run([str(LABS / 'storage-restart/start.sh'),
                                             '--timeout', str(limit)], env=env,
                                            capture_output=True, text=True, timeout=limit + 3)
                return result, server.paths
            finally:
                server.shutdown()
                thread.join()

    def test_start_waits_for_registration(self):
        result, paths = self.start_with_overviews([0, 1], 6)
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertEqual(json.loads(result.stdout)['taskmanagers'], 1)
        self.assertEqual(paths, ['/overview', '/overview'])

    def test_start_rejects_unregistered_cluster(self):
        result, paths = self.start_with_overviews([0], 1)
        self.assertNotEqual(result.returncode, 0)
        self.assertIn('Timed out after 1s', result.stderr)
        self.assertEqual(paths, ['/overview'])


if __name__ == '__main__':
    unittest.main()
