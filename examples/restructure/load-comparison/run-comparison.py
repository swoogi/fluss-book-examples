#!/usr/bin/env python3
"""Six interleaved runs in one empty, dedicated Fluss 1.0 environment."""
import argparse
import json
import os
from pathlib import Path
import re
import subprocess
import threading
import time
import urllib.request
from observe_environment import COMPOSE, ROOT, capture, output, utc

ORDER = [('a01', 1), ('b01', 64), ('b02', 64), ('a02', 1), ('a03', 1), ('b03', 64)]
parser = argparse.ArgumentParser(description=__doc__)
parser.add_argument('--evidence', required=True, type=Path)
parser.add_argument('--skip-build', action='store_true')
args = parser.parse_args()
if not args.evidence.is_absolute():
    parser.error('--evidence must be absolute')
if args.evidence.exists() and any(args.evidence.iterdir()):
    parser.error('--evidence must be new/empty')
args.evidence.mkdir(parents=True, exist_ok=True)
# Set the path before config capture so Compose scalar interpolation stays identical.
os.environ['E3_RESULT_DIR'] = str(args.evidence / 'results')
(args.evidence / 'results').mkdir()
started = time.time()


def save(name, value):
    (args.evidence / name).write_text(json.dumps(value, indent=2) + '\n')


def command(script, label, *arguments, timeout=120):
    try:
        result = subprocess.run([str(ROOT / script), *arguments], capture_output=True,
                                text=True, timeout=timeout)
    except subprocess.TimeoutExpired as error:
        stdout = error.stdout or b''
        stderr = error.stderr or b''
        if isinstance(stdout, bytes):
            stdout = stdout.decode(errors='replace')
        if isinstance(stderr, bytes):
            stderr = stderr.decode(errors='replace')
        (args.evidence / (label + '.log')).write_text(stdout + stderr)
        raise
    (args.evidence / (label + '.log')).write_text(result.stdout + result.stderr)
    if result.returncode:
        raise RuntimeError(f'{label} exited {result.returncode}; see evidence log')
    return result.stdout


def ready():
    url = f"http://127.0.0.1:{os.getenv('COORDINATOR_METRICS_PORT', '19259')}/metrics"
    with urllib.request.urlopen(url, timeout=5) as response:
        metrics = response.read().decode()
    return re.search(r'^fluss_coordinator_activeTabletServerCount(?:\{[^\n]*\})?\s+1(?:\.0)?$',
                     metrics, re.MULTILINE) is not None


def wait_ready():
    deadline = time.monotonic() + 90
    while time.monotonic() < deadline:
        try:
            if ready():
                return
        except OSError:
            pass
        time.sleep(2)
    raise RuntimeError('Coordinator did not report one active TabletServer within 90s')


def sample_resources(run_id, stop, identifiers):
    path = args.evidence / ('resources-' + run_id + '.jsonl')
    with path.open('w') as handle:
        while not stop.is_set():
            began = time.time()
            sample = {'run_id': run_id, 'started_epoch': began, 'started_utc': utc()}
            try:
                raw = output(['docker', 'stats', '--no-stream', '--format', '{{json .}}',
                              *identifiers], timeout=10)
                sample['containers'] = [json.loads(line) for line in raw.splitlines() if line]
                sample['status'] = 'observed'
            except (OSError, ValueError, subprocess.SubprocessError) as error:
                sample['status'] = 'request-error'
                sample['error'] = str(error)
            sample['ended_epoch'] = time.time()
            sample['ended_utc'] = utc()
            handle.write(json.dumps(sample) + '\n')
            handle.flush()
            stop.wait(0.5)


try:
    existing = command('compose.sh', 'empty-containers', 'ps', '-a', '-q')
    volumes = output(['docker', 'volume', 'ls', '--filter',
                      'label=com.docker.compose.project=fluss-book-load-comparison',
                      '--format', '{{.Name}}'])
    if existing.strip() or volumes.strip():
        raise RuntimeError('Save results, cleanup.sh, then start from empty E3 environment')
    if not args.skip_build:
        command('compose.sh', 'build', 'build', 'benchmark-client', timeout=900)
    command('start.sh', 'start', timeout=120)
    wait_ready()
    baseline = capture()
    save('environment.json', baseline)
    save('plan.json', {'status': 'running', 'started_utc': utc(),
        'order': [{'run_id': run_id, 'max_app_in_flight': cap} for run_id, cap in ORDER],
        'fixed': {'seed': 20261001, 'records': 2000, 'warmup_records': 200,
                  'payload_bytes': 128, 'bucket_count': 1, 'replication_factor': 1,
                  'client_writer_batch_timeout': '5ms', 'client_writer_acks': 'all',
                  'client_writer_rpc_in_flight_per_bucket': 5},
        'limits': {'readiness_seconds': 90, 'host_per_run_seconds': 120,
                   'java_write_seconds': 90, 'java_scan_seconds': 30},
        'measurement': 'client-append-future-and-flush', 'author_review': 'pending'})
    statuses = []
    identifiers = [server['container_id'] for server in baseline['servers'].values()]
    for run_id, cap in ORDER:
        before = capture()
        save('environment-before-' + run_id + '.json', before)
        if before['fixed'] != baseline['fixed']:
            raise RuntimeError('Environment drift before ' + run_id)
        if any(server['state']['OOMKilled'] or not server['state']['Running']
               for server in before['servers'].values()):
            raise RuntimeError('Server state unsafe before ' + run_id)
        stop = threading.Event()
        sampler = threading.Thread(target=sample_resources,
                                   args=(run_id, stop, identifiers), daemon=True)
        sampler.start()
        print(f'run={run_id} max_app_in_flight={cap}', flush=True)
        began = time.time()
        try:
            command('run-one.sh', 'client-' + run_id, run_id, str(cap),
                    str(args.evidence / 'results'), timeout=120)
        except Exception as error:
            statuses.append({'run_id': run_id, 'status': 'excluded', 'reason': str(error),
                             'started_epoch': began, 'ended_epoch': time.time()})
            # Bound a timed-out Docker run: remove only this dedicated client container.
            subprocess.run(['docker', 'rm', '-f', 'fluss-book-load-' + run_id],
                           capture_output=True, timeout=15)
            save('run-statuses.json', statuses)
            raise
        finally:
            stop.set()
            sampler.join(timeout=15)
        after = capture()
        save('environment-after-' + run_id + '.json', after)
        if after['fixed'] != baseline['fixed']:
            raise RuntimeError('Environment drift after ' + run_id)
        if any(server['state']['OOMKilled'] or not server['state']['Running']
               for server in after['servers'].values()):
            raise RuntimeError('Server state unsafe after ' + run_id)
        statuses.append({'run_id': run_id, 'max_app_in_flight': cap, 'status': 'executed',
                         'started_epoch': began, 'ended_epoch': time.time()})
        save('run-statuses.json', statuses)
    command('compare-results.sh', 'comparison', str(args.evidence), timeout=30)
    save('summary.json', {'status': 'six-runs-executed', 'author_review': 'pending',
                         'elapsed_seconds': round(time.time() - started, 2),
                         'comparison_path': 'comparison.json', 'runs': statuses})
    print('PASS: six verified runs; inspect recorded variation and resource windows')
except Exception as error:
    save('failure.json', {'utc': utc(), 'error': str(error)})
    raise
finally:
    try:
        command('save-logs.sh', 'save-logs', str(args.evidence / 'containers.log'), timeout=60)
    except Exception as error:
        save('log-save-error.json', {'error': str(error)})
