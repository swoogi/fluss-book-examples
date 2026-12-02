#!/usr/bin/env python3
"""E1 full regression: mutates only its dedicated project, reuses D2 SQL/controls."""
import argparse
import json
import os
from pathlib import Path
import re
import subprocess
import threading
import time
from observe_metrics import capture, get, prometheus_url, ranges, rest_url, utc

ROOT = Path(__file__).resolve().parent
BASE = Path(os.environ['E1_BASE_DIR'])
FROZEN = (BASE / 'expected/frozen.rows').read_text().splitlines()
LATEST = (BASE / 'expected/latest.rows').read_text().splitlines()
parser = argparse.ArgumentParser(description=__doc__)
parser.add_argument('--evidence', required=True, type=Path)
parser.add_argument('--skip-build', action='store_true', help='Reuse the already built D2 image.')
args = parser.parse_args()
if not args.evidence.is_absolute():
    parser.error('--evidence must be absolute')
if args.evidence.exists() and any(args.evidence.iterdir()):
    parser.error('--evidence must be a new/empty directory; preserve earlier captures')
args.evidence.mkdir(parents=True, exist_ok=True)
start_epoch = time.time()
markers = []
phase = 'preparation'
stop = threading.Event()
sampler = None


def save(name, value):
    (args.evidence / name).write_text(json.dumps(value, indent=2) + '\n')


def mark(label, **details):
    global phase
    phase = label
    markers.append({'phase': label, 'utc': utc(), 'epoch': time.time(), **details})
    save('markers.json', markers)
    print(label, flush=True)


def command(script, label, *arguments, timeout=180):
    result = subprocess.run([str(ROOT / script), *arguments], capture_output=True,
                            text=True, timeout=timeout)
    (args.evidence / (label + '.log')).write_text(result.stdout + result.stderr)
    if result.returncode:
        raise RuntimeError(f'{label} exited {result.returncode}; see saved log')
    return result.stdout


def wait(label, read, predicate, seconds):
    deadline = time.monotonic() + seconds
    last = None
    while time.monotonic() < deadline:
        try:
            last = read()
        except (OSError, ValueError, subprocess.SubprocessError):
            last = None
        if predicate(last):
            return last
        stop.wait(min(2, max(0, deadline - time.monotonic())))
    raise RuntimeError(f'{label}: timeout {seconds}s; last={last}')


def sample_loop():
    index = 0
    while not stop.is_set():
        try:
            capture(args.evidence / 'samples' / f'{index:05d}', phase)
        except Exception as error:
            save('sampler-error.json', {'utc': utc(), 'error': str(error)})
        index += 1
        stop.wait(2)


def sql(filename, label):
    return command('run-sql.sh', label, filename, timeout=150)


def rows(output):
    # Same seven-column result contract as D2; SQL and fixtures stay in D2.
    pattern = re.compile(
        r'\|\s*(ord-\d+)\s*\|\s*(cus-\d+)\s*\|\s*(\w+)\s*\|'
        r'\s*(\d+\.\d{2})\s*\|\s*(e\d+)\s*\|\s*(\d+)\s*\|'
        r'\s*(2026-\d\d-\d\d[ T]\d\d:\d\d:\d\d(?:\.\d+)?Z?)\s*\|')
    result = []
    for match in pattern.finditer(output):
        values = list(match.groups())
        timestamp = values[-1].replace(' ', 'T')
        if not timestamp.endswith('Z'):
            timestamp += 'Z'
        values[-1] = re.sub(r'\.000Z$', 'Z', timestamp)
        result.append('|'.join(values))
    return sorted(result)


def lake(label):
    output = command('observe-lake.sh', label, timeout=75)
    result = sorted(line.strip() for line in output.splitlines() if line.startswith('ord-'))
    (args.evidence / (label + '.rows')).write_text('\n'.join(result) + '\n')
    return result


def observe(label, expected_lake, expected_union, job_id, expected_state):
    mark(label, job_id=job_id, expected_state=expected_state)
    state = get(rest_url() + '/jobs/' + job_id)
    if state.get('state') != expected_state:
        raise RuntimeError(f'{label}: unexpected job state {state.get("state")}')
    union = rows(command('observe-union.sh', 'union-' + label, timeout=150))
    lake_rows = lake('lake-' + label)
    metadata = json.loads(command('observe-metadata.sh', 'snapshot-' + label, timeout=75))
    if union != expected_union or lake_rows != expected_lake:
        raise RuntimeError(f'{label}: full seven-column rows differ from fixture')
    save('snapshot-' + label + '.json', metadata)
    save('phase-' + label + '.json', {'utc': utc(), 'job': state, 'union_rows': union,
                                    'lake_rows': lake_rows, 'snapshot': metadata})
    # Snapshot readers can run longer than one scrape: preserve both start/end markers.
    metrics = capture(args.evidence / ('metrics-' + label), label)
    mark(label + '-observed', job_id=job_id, observation_start=metrics['started_utc'],
         observation_end=metrics['ended_utc'])
    return metadata


def start_tiering(label):
    text = command('start-tiering.sh', label, timeout=90)
    identifiers = re.findall(r'[0-9a-f]{32}', text.lower())
    if not identifiers:
        raise RuntimeError('No submitted tiering job ID in ' + label)
    identifier = identifiers[-1]
    command('wait-for-job-state.sh', 'running-' + label, identifier, 'RUNNING',
            '--timeout', '180', timeout=195)
    return identifier


def targets_ready():
    targets = get(prometheus_url() + '/api/v1/targets').get('data', {}).get('activeTargets', [])
    return targets if len(targets) == 4 and all(t.get('health') == 'up' for t in targets) else None


try:
    existing = command('compose.sh', 'empty-environment', 'ps', '-a', '-q')
    volumes = command('volume-list.sh', 'empty-volumes')
    if existing.strip() or volumes.strip():
        raise RuntimeError('E1 requires empty containers/volumes; save evidence then cleanup.sh')
    if not args.skip_build:
        command('compose.sh', 'build', 'build', 'jobmanager', timeout=900)
    command('start.sh', 'start', timeout=180)
    command('wait-for-flink.sh', 'flink-overview', '--timeout', '90', timeout=105)
    save('targets-ready.json', wait('four reporter targets', targets_ready, bool, 90))
    sampler = threading.Thread(target=sample_loop, daemon=True)
    sampler.start()
    mark('initial-writing')
    sql('01-setup.sql', 'setup')
    sql('02-write-initial.sql', 'initial-e1-e2')
    mark('initial-tiering')
    first_id = start_tiering('tiering-initial')
    command('wait-for-rows.sh', 'wait-initial', 'expected/frozen.rows', '180', timeout=255)
    initial = observe('initial', FROZEN, FROZEN, first_id, 'RUNNING')
    mark('cancelling', job_id=first_id)
    command('cancel-tiering.sh', 'cancel-tiering', first_id, timeout=90)
    frozen = observe('frozen', FROZEN, FROZEN, first_id, 'CANCELED')
    mark('lagging-writing', job_id=first_id)
    sql('04-write-updates.sql', 'updates-e3-e4')
    lagging = observe('lagging', FROZEN, LATEST, first_id, 'CANCELED')
    if frozen['snapshot_id'] != lagging['snapshot_id']:
        raise RuntimeError('Paimon snapshot advanced while tiering was canceled')
    if frozen['offset_file'] != lagging['offset_file']:
        raise RuntimeError('Paimon offset sidecar changed while tiering was canceled')
    # Preserve >=2 fresh Prometheus scrapes in the stable stopped state, bounded 12s.
    observed = []
    def stopped_scrapes():
        target_set = get(prometheus_url() + '/api/v1/targets')['data']['activeTargets']
        latest = tuple(t['lastScrape'] for t in sorted(target_set, key=lambda t: t['scrapeUrl']))
        if latest not in observed:
            observed.append(latest)
        return observed
    wait('two fresh scrapes while canceled', stopped_scrapes, lambda value: len(value) >= 2, 12)
    capture(args.evidence / 'metrics-lagging-stable', 'lagging-stable')
    mark('resuming')
    second_id = start_tiering('tiering-catchup')
    command('wait-for-rows.sh', 'wait-final', 'expected/latest.rows', '180', timeout=255)
    final = observe('caught-up', LATEST, LATEST, second_id, 'RUNNING')
    if final['snapshot_id'] <= frozen['snapshot_id']:
        raise RuntimeError('Caught-up snapshot did not advance')
    before = frozen['offset_file'].get('bucket_offsets', [])
    after = final['offset_file'].get('bucket_offsets', [])
    if not before or len(before) != len(after) or not all(
            end > begin for begin, end in zip(before, after)):
        raise RuntimeError('Caught-up bucket offsets did not advance')
    stop.set()
    sampler.join(timeout=60)
    metric_ranges = ranges(args.evidence / 'metric-ranges.json', start_epoch, time.time())
    save('summary.json', {'status': 'core-path-executed', 'author_review': 'pending',
        'fluss': '1.0.0', 'flink': '2.3.0', 'java': '17', 'paimon': '2.0.0',
        'first_job_id': first_id, 'second_job_id': second_id,
        'initial_snapshot_id': initial['snapshot_id'], 'frozen_snapshot_id': frozen['snapshot_id'],
        'lagging_snapshot_id': lagging['snapshot_id'], 'final_snapshot_id': final['snapshot_id'],
        'frozen_bucket_offsets': before, 'final_bucket_offsets': after,
        'query_availability': {name: value['availability']
                               for name, value in metric_ranges['queries'].items()},
        'elapsed_seconds': round(time.time() - start_epoch, 2),
        'limits': ['Missing metrics remain missing; no zero substitution.',
                   'Reporter up is not Flink job state; REST job snapshots are stored separately.',
                   'No production latency, sizing, security, replication, or multi-host claim.']})
    print('PASS: E1 data/job path and reporter reachability; inspect actual series before conclusions')
except Exception as error:
    save('failure.json', {'utc': utc(), 'error': str(error)})
    raise
finally:
    stop.set()
    if sampler:
        sampler.join(timeout=60)
    try:
        command('save-logs.sh', 'save-logs', str(args.evidence / 'containers.log'), timeout=75)
    except Exception as error:
        save('log-save-error.json', {'error': str(error)})
