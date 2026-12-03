#!/usr/bin/env python3
"""Read-only readiness/query probes. Service changes belong to shell commands."""
import argparse
from datetime import datetime, timezone
import hashlib
import json
import os
from pathlib import Path
import re
import subprocess
import time
import urllib.request

ROOT = Path(__file__).resolve().parent
COMPOSE = ['docker', 'compose', '-f', str(ROOT / 'docker-compose.yml')]
REST = 'http://127.0.0.1:' + os.environ.get('FLINK_UI_PORT', '18094')
p = argparse.ArgumentParser(description=__doc__)
p.add_argument('mode', choices=['ready', 'reader-ready', 'read', 'failure'])
p.add_argument('--evidence', type=Path)
p.add_argument('--baseline', type=Path, help='healthy read directory for the recovery comparison')
a = p.parse_args()
if a.baseline and (a.mode != 'read' or not a.baseline.is_absolute()):
    p.error('--baseline requires read mode and an absolute healthy read directory')
if a.mode != 'ready' and (not a.evidence or not a.evidence.is_absolute()):
    p.error('this mode requires an absolute --evidence directory')
if a.baseline and a.baseline.resolve() == a.evidence.resolve():
    p.error('healthy and recovered evidence directories must differ')
if a.evidence:
    a.evidence.mkdir(parents=True, exist_ok=True)


def command(args, timeout=15, required=True, env=None):
    result = subprocess.run(args, capture_output=True, text=True,
                            timeout=timeout, env=env)
    if required and result.returncode:
        raise RuntimeError(result.stdout + result.stderr)
    return result


def save(name, value):
    if a.evidence:
        text = value if isinstance(value, str) else json.dumps(value, indent=2) + '\n'
        (a.evidence / name).write_text(text)


def request(path):
    with urllib.request.urlopen(REST + path, timeout=3) as response:
        return json.load(response)


def container(service):
    cid = command(COMPOSE + ['ps', '-a', '-q', service]).stdout.strip()
    if not cid:
        raise RuntimeError(service + ': no container')
    return json.loads(command(['docker', 'inspect', cid]).stdout)[0]


def reader_state():
    info = container('taskmanager')
    addresses = [n['IPAddress'] for n in info['NetworkSettings']['Networks'].values()]
    managers = request('/taskmanagers').get('taskmanagers', [])
    # Confirm the new container's IP, rather than an old registration still counted.
    registered = [m for m in managers if any(ip and (ip in m.get('id', '')
                  or ip in m.get('path', '')) for ip in addresses)]
    if info['State']['Status'] != 'running' or len(registered) != 1:
        raise RuntimeError('new TaskManager not registered yet')
    files = command(COMPOSE + ['exec', '-T', 'taskmanager', 'sh', '-ec',
                    'if [ -d /tmp/fluss ]; then find /tmp/fluss -type f; fi']).stdout
    if files.strip():
        raise RuntimeError('reader temporary files exist; recreate TaskManager')
    return {'container_id': info['Id'], 'created': info['Created'],
            'addresses': addresses, 'registered': registered,
            'temporary_directory': '/tmp/fluss', 'temporary_files': [],
            'mounts': info.get('Mounts', []),
            'observed_at': datetime.now(timezone.utc).isoformat()}


def ready(reader_only=False):
    deadline = time.monotonic() + (80 if reader_only else 150)
    last_error = ''
    while time.monotonic() < deadline:
        try:
            overview = request('/overview')
            if overview.get('taskmanagers') != 1 or overview.get('slots-total') != 2:
                raise RuntimeError('Flink needs one TaskManager and two slots')
            if reader_only:
                state = reader_state()
                save('reader-generation.json', state)
                save('flink-overview.json', overview)
                print('reader=registered cache=empty container=' + state['container_id'])
                return
            for service, pattern in [
                ('coordinator-server', 'Registered Coordinator leader CoordinatorAddress'),
                ('tablet-server', 'Registered tablet server 0')]:
                logs = command(COMPOSE + ['logs', '--no-color', service]).stdout
                if pattern not in logs:
                    raise RuntimeError(service + ': registration not observed')
            info = container('rustfs')
            if info['State'].get('Health', {}).get('Status') != 'healthy':
                raise RuntimeError('RustFS health check not ready')
            print('cluster=ready tablet_server_id=0 taskmanagers=1 slots=2 rustfs=healthy')
            return
        except (OSError, ValueError, RuntimeError, subprocess.TimeoutExpired) as error:
            last_error = str(error)
        time.sleep(2)
    raise RuntimeError('readiness observation deadline: ' + last_error)


def expected_payload(seq):
    return ''.join(hashlib.sha256(f'{seq}:{block}'.encode()).hexdigest()
                   for block in range(64))


def query(failure=False):
    marker = a.evidence / 'reader-generation.json'
    if not marker.exists():
        raise RuntimeError('run fresh-reader.sh with this evidence directory first')
    generation = json.loads(marker.read_text())
    if generation.get('probe_started'):
        raise RuntimeError('this reader generation was already used; recreate the reader')
    current = reader_state()
    if current['container_id'] != generation['container_id']:
        raise RuntimeError('reader container differs from the fresh-reader evidence')
    rustfs = container('rustfs')
    if failure and rustfs['State']['Status'] not in ['exited', 'created']:
        raise RuntimeError('stop-storage.sh must stop RustFS before the failure query')
    if not failure and rustfs['State'].get('Health', {}).get('Status') != 'healthy':
        raise RuntimeError('RustFS must be healthy for a successful read')
    started = datetime.now(timezone.utc).isoformat()
    generation['probe_started'] = started
    save('reader-generation.json', generation)
    env = os.environ.copy()
    env['SQL_CLIENT_TIMEOUT_SECONDS'] = '35' if failure else '120'
    result = command([str(ROOT / 'run-sql.sh'), 'sql/observe.sql'],
                     timeout=155, required=False, env=env)
    output = result.stdout + result.stderr
    save('sql-read.log', output)
    logs = command(COMPOSE + ['logs', '--no-color', '--since', started,
                              'taskmanager', 'jobmanager'], timeout=30).stdout
    save('reader-query.log', logs)
    if failure:
        if result.returncode == 0:
            raise RuntimeError('bounded read succeeded while RustFS was stopped')
        # A deadline or row mismatch alone never qualifies as an S3 fault.
        remote = re.search(r'Failed to download remote log segment', logs)
        network = re.search(r'Connection refused|ConnectTimeoutException|'
                            r'Unable to execute HTTP request|NoHttpResponseException|'
                            r'S3Exception.*(?:[45][0-9]{2}|Status Code)', logs)
        endpoint = re.search(r'rustfs(?::|/).*9000|s3://fluss/remote-data', logs)
        if not (remote and network and endpoint):
            raise RuntimeError('no remote-download + S3/HTTP endpoint/error evidence; '
                               'inspect sql-read.log and reader-query.log')
        summary = {'result': 'remote-access-error-observed',
                   'sql_exit_code': result.returncode,
                   'sql_deadline_seconds': 35,
                   'diagnostic': network.group(0),
                   'reader_container': current['container_id'],
                   'rustfs_status': rustfs['State']['Status'],
                   'storage_restored_by_probe': False}
        save('result.json', summary)
        print('expected_failure=remote-access-error sql_exit=' + str(result.returncode))
        print('diagnostic=' + network.group(0))
        print('RustFS remains stopped; restore-storage.sh is a separate command.')
        return
    if result.returncode:
        raise RuntimeError('SQL read failed; see ' + str(a.evidence / 'sql-read.log'))
    rows = []
    saw_header = False
    for line in output.splitlines():
        if not line.startswith('|'):
            continue
        cells = [cell.strip() for cell in line.strip().strip('|').split('|')]
        if cells == ['_log_offset', 'seq', 'payload'] and not saw_header:
            saw_header = True
            continue
        if (not saw_header or len(cells) != 3
                or not all(re.fullmatch(r'[0-9]+', value) for value in cells[:2])):
            raise RuntimeError('unexpected row in the SQL offset/seq/payload result')
        offset, seq = int(cells[0]), int(cells[1])
        if cells[2] != expected_payload(seq):
            raise RuntimeError(f'full payload differs at offset={offset} seq={seq}; '
                               f'observed chars={len(cells[2])}')
        rows.append({'offset': offset, 'seq': seq, 'payload_bytes': len(cells[2]),
                     'payload_sha256': hashlib.sha256(cells[2].encode()).hexdigest()})
    if [r['offset'] for r in rows] != list(range(200)):
        raise RuntimeError('actual SQL offsets must cover [0,200) exactly once in order')
    if sorted(r['seq'] for r in rows) != list(range(200)):
        raise RuntimeError('fixture sequences must cover [0,200) exactly once')
    metadata = command([str(ROOT / 'observe-metadata.sh')], timeout=45).stdout
    save('metadata-after-read.log', metadata)
    if not re.search(r'^earliest_offset=0$', metadata, re.M) or not re.search(
            r'^latest_offset_exclusive=200$', metadata, re.M):
        raise RuntimeError('earliest/latest metadata differs from the fixed input boundary')
    downloads = re.findall(r'Successfully downloaded remote log segment file.*', logs)
    summary = {'result': 'full-payload-and-offsets-match', 'rows': 200,
               'actual_offset_start': 0, 'actual_offset_last': 199,
               'reader_container': current['container_id'],
               'remote_download_diagnostics': downloads, 'row_checks': rows,
               'author_review': 'pending'}
    if a.baseline:
        baseline = json.loads((a.baseline / 'result.json').read_text())
        if baseline.get('result') != 'full-payload-and-offsets-match':
            raise RuntimeError('baseline must be a successful healthy read')
        reader = baseline.get('reader_container')
        if not reader or reader == current['container_id']:
            raise RuntimeError('recovery requires a different reader from the healthy read')
        healthy_rows = baseline.get('row_checks')
        if not isinstance(healthy_rows, list) or len(healthy_rows) != len(rows):
            raise RuntimeError('healthy baseline must contain all 200 row checks')
        for healthy, recovered in zip(healthy_rows, rows):
            if healthy != recovered:
                raise RuntimeError(f"healthy and recovered rows differ at offset={recovered['offset']}")
        summary.update(result='recovery-matches-healthy', baseline_reader_container=reader)
    save('result.json', summary)
    if a.baseline:
        print('recovery_matches_healthy=200 offsets_with_same_seq_and_payload')
    print('PASS rows=200 actual_offsets=[0,200) sequences=[0,200) full_payload_bytes=4096')
    for row in rows[:2] + rows[-2:]:
        print('ROW ' + json.dumps(row))
    print('remote_download_diagnostics=' + str(len(downloads)))
    print('full_SQL_output=' + str(a.evidence / 'sql-read.log'))


try:
    if a.mode in ['ready', 'reader-ready']:
        ready(a.mode == 'reader-ready')
    else:
        query(a.mode == 'failure')
except Exception as error:
    save('failure.json', {'error': str(error), 'mode': a.mode})
    raise
