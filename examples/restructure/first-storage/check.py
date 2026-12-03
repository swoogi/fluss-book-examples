#!/usr/bin/env python3
"""Observe/validate existing state; smoke mode explicitly writes fixture stages."""
import argparse
import json
from pathlib import Path
import re
import subprocess
import time
import urllib.request

ROOT = Path(__file__).resolve().parent
COMPOSE = ['docker', 'compose', '-f', str(ROOT / 'docker-compose.yml')]
CONTRACT = ROOT.parent / 'order-contract/fixtures.json'
STAGES = ['empty', 'created', 'paid', 'cancelled', 'deleted']
p = argparse.ArgumentParser(description=__doc__)
p.add_argument('mode', choices=['ready', 'observe', 'smoke'])
p.add_argument('--stage', choices=STAGES)
p.add_argument('--rest-url', default='http://127.0.0.1:18085')
p.add_argument('--evidence', type=Path)
a = p.parse_args()
if a.mode == 'observe' and not a.stage:
    p.error('observe requires --stage')
if a.mode == 'smoke' and not a.evidence:
    p.error('smoke requires --evidence')
if a.evidence:
    a.evidence.mkdir(parents=True, exist_ok=True)


def save(name, data):
    if a.evidence:
        (a.evidence / name).write_text(json.dumps(data, indent=2) + '\n')


def sql(name, label, required=True):
    result = subprocess.run([str(ROOT / 'run-sql.sh'), 'sql/' + name],
                            capture_output=True, text=True, timeout=135)
    output = result.stdout + result.stderr
    print(output, flush=True)
    if a.evidence:
        (a.evidence / (label + '.log')).write_text(output)
    if required and result.returncode:
        raise RuntimeError(f'{label}: SQL exit {result.returncode}')
    return result


def ready():
    deadline = time.monotonic() + 90
    while time.monotonic() < deadline:
        try:
            with urllib.request.urlopen(a.rest_url + '/overview', timeout=3) as r:
                overview = json.load(r)
            if overview.get('taskmanagers', 0) >= 1 and overview.get('slots-total', 0) >= 1:
                print('Flink ready: TaskManager and slots registered', flush=True)
                save('flink-overview.json', overview)
                return
        except (OSError, ValueError):
            pass
        time.sleep(2)
    raise RuntimeError('Flink readiness timeout (90s); inspect compose logs')


def expected(stage):
    fixture = json.loads(CONTRACT.read_text())
    assert fixture['contract_id'] == 'book-orders-v1'
    n = {'empty': 0, 'created': 2, 'paid': 3, 'cancelled': 4, 'deleted': 4}[stage]
    events = fixture['events'][:n]
    history = sorted([[e['event_id'], e['order_id'], e['order_status']] for e in events])
    current = {}
    for e in events:
        current[e['order_id']] = [e['order_id'], e['order_status'], e['event_id']]
    if stage == 'deleted':
        del current['ord-00000002']
    return {'history': history, 'current': sorted(current.values()),
            'point_count': int('ord-00000002' in current)}


def observed(output):
    history, current, point, counts = [], [], [], []
    active = None
    pk_tables = 0
    for line in output.splitlines():
        if re.match(r'^\d+ rows? in set\b', line):
            active = None
        if not line.startswith('|'):
            continue
        cells = [x.strip() for x in line.strip('|').split('|')]
        if active == 'history':
            history.append(cells)
        elif active == 'current':
            current.append(cells)
        elif active == 'point':
            point.append(cells)
        elif active == 'count':
            counts.append(cells)
        elif cells == ['event_id', 'order_id', 'order_status']:
            active = 'history'
        elif cells == ['order_id', 'order_status', 'last_event_id']:
            pk_tables += 1
            active = 'current' if pk_tables == 1 else 'point'
        elif cells == ['check_name', 'observed_value']:
            active = 'count'
    if len(counts) != 1 or len(counts[0]) != 2 or counts[0][0] != 'point_count':
        raise RuntimeError('Point count output missing/ambiguous')
    if sorted(point) != sorted(row for row in current if row[0] == 'ord-00000002'):
        raise RuntimeError(f'Point lookup differs from the current table: {point}')
    return {'history': sorted(history), 'current': sorted(current),
            'point_count': int(counts[0][1])}


def observe(stage):
    actual = observed(sql('observe.sql', 'observe-' + stage).stdout)
    wanted = expected(stage)
    save('observe-' + stage + '.json', {'stage': stage, 'actual': actual, 'expected': wanted})
    if actual != wanted:
        raise RuntimeError(f'{stage}: values differ; actual={actual}; expected={wanted}')
    print('PASS ' + stage + ': full history/current rows and point count match', flush=True)
    return actual


try:
    if a.mode == 'ready':
        ready()
    elif a.mode == 'observe':
        observe(a.stage)
    else:
        ready()
        sql('01-create.sql', 'create')
        results = {'empty': observe('empty')}
        for name, stage in [('02-insert-created.sql', 'created'),
                            ('03-insert-paid.sql', 'paid'),
                            ('04-insert-cancelled.sql', 'cancelled'),
                            ('05-delete-current.sql', 'deleted')]:
            sql(name, stage)
            results[stage] = observe(stage)
        failure = sql('negative-delete-log.sql', 'negative-delete-log', required=False)
        if failure.returncode == 0 or "log table doesn't support delete" not in (failure.stdout + failure.stderr).lower():
            raise RuntimeError('Expected unsupported DELETE on Log Table was not observed')
        save('negative-delete-log.json', {'exit_code': failure.returncode,
                                         'observed_error': next(line for line in
                                         (failure.stdout + failure.stderr).splitlines()
                                         if "Log Table doesn't support DELETE" in line)})
        results['after_rejected_log_delete'] = observe('deleted')
        save('summary.json', {'status': 'reader-path-executed', 'author_review': 'pending',
                             'contract_id': 'book-orders-v1', 'projection_only': True,
                             'stages': results})
except Exception as error:
    save('failure.json', {'error': str(error)})
    raise
finally:
    if a.mode == 'smoke':
        logs = subprocess.run(COMPOSE + ['logs', '--no-color'], capture_output=True,
                              text=True, timeout=30)
        (a.evidence / 'containers.log').write_text(logs.stdout + logs.stderr)
