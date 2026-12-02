#!/usr/bin/env python3
"""Controlled lookup freshness example and read-only observation commands."""
import argparse
from datetime import datetime
import json
import os
from pathlib import Path
import subprocess
import time
from urllib.parse import urlencode
from urllib.request import Request, urlopen

ROOT = Path(__file__).resolve().parent
COMPOSE = ['docker', 'compose', '-f', str(ROOT / 'docker-compose.yml')]
FIXTURE = ROOT.parent / 'order-contract/fixtures.json'
CASES = ('none', 'cache')
STAGES = ('initial', 'primed', 'updated', 'final')
PIPELINES = {'none': 'book-lookup-none', 'cache': 'book-lookup-cache'}


def save(name, data):
    if a.evidence:
        (a.evidence / name).write_text(json.dumps(data, indent=2) + '\n')


def api(path):
    remaining = left()
    if remaining <= 0:
        raise RuntimeError('shared 180s comparison deadline reached')
    with urlopen(a.rest_url + path, timeout=min(3, remaining)) as response:
        return json.load(response)


def left():
    if a.deadline is None:
        return 180
    return max(0, int(a.deadline - time.monotonic()))


def sql(name, label, cap=45):
    remaining = left()
    if remaining <= 0:
        raise RuntimeError(label + ': shared 180s comparison deadline reached')
    outer = min(cap, remaining)
    client = max(1, outer - 8)
    env = dict(os.environ, SQL_CLIENT_TIMEOUT_SECONDS=str(client))
    try:
        result = subprocess.run(
            [str(ROOT / 'run-sql.sh'), 'sql/' + name],
            capture_output=True, text=True, timeout=outer, env=env)
    except subprocess.TimeoutExpired as error:
        chunks = (error.stdout or '', error.stderr or '')
        output = ''.join(x.decode(errors='replace') if isinstance(x, bytes) else x
                         for x in chunks)
        print(output, end='', flush=True)
        if a.evidence:
            (a.evidence / (label + '.log')).write_text(output)
            save(label + '-timeout.json', {
                'error': 'SQL client outer timeout', 'timeout_seconds': outer})
        raise RuntimeError(label + ': timed out; partial SQL output preserved') from error
    output = result.stdout + result.stderr
    print(output, end='', flush=True)
    if a.evidence:
        (a.evidence / (label + '.log')).write_text(output)
    if result.returncode:
        raise RuntimeError(f'{label}: SQL exit {result.returncode}')
    return output


def wait(label, read, accept, limit=60):
    end = time.monotonic() + min(limit, left())
    last = None
    while time.monotonic() < end:
        try:
            last = read()
            if accept(last):
                print('PASS ' + label, flush=True)
                return last
        except (OSError, ValueError, KeyError):
            pass
        time.sleep(min(1, max(0, end - time.monotonic())))
    raise RuntimeError(f'{label}: timed out; last={last}')


def ready():
    overview = wait(
        'Flink registered', lambda: api('/overview'),
        lambda x: x.get('taskmanagers', 0) >= 1 and x.get('slots-total', 0) >= 2,
        90)
    save('flink-overview.json', overview)


def job_list(case):
    name = PIPELINES[case]
    return [j for j in api('/jobs/overview').get('jobs', [])
            if j['name'] == name and j['state'] == 'RUNNING']


def current_job(case):
    jobs = job_list(case)
    if len(jobs) != 1:
        raise RuntimeError(f'{case}: expected one running job, found {len(jobs)}')
    return jobs[0]


def running(case):
    def fully_running():
        jobs = job_list(case)
        if len(jobs) != 1:
            return None
        tasks = jobs[0].get('tasks', {})
        return jobs[0] if tasks.get('running') == tasks.get('total') else None

    job = wait(case + ' tasks running', fully_running, bool, 60)
    detail = api('/jobs/' + job['jid'])
    if any(v.get('parallelism') != 1 for v in detail.get('vertices', [])):
        raise RuntimeError('Actual operator parallelism is not one')
    active = [j for j in api('/jobs/overview').get('jobs', [])
              if j['name'].startswith('book-lookup-') and j['state'] == 'RUNNING']
    if len(active) != 1:
        raise RuntimeError('Expected exactly one persistent lookup job')
    save(case + '-running.json', detail)
    print(f"{case} job {job['jid']}: actual parallelism=1", flush=True)
    return detail


def cancel(case):
    job = current_job(case)
    jid = job['jid']
    request = Request(a.rest_url + '/jobs/' + jid + '?mode=cancel', method='PATCH')
    with urlopen(request, timeout=5) as response:
        response.read()
    detail = wait(case + ' canceled', lambda: api('/jobs/' + jid),
                  lambda x: x.get('state') == 'CANCELED', 45)
    save(case + '-canceled.json', detail)


def fmt_time(text):
    return datetime.fromisoformat(text.replace('Z', '+00:00')).strftime(
        '%Y-%m-%d %H:%M:%S.%f')[:-3]


def fixture_rows():
    fixture = json.loads(FIXTURE.read_text())
    if fixture['contract_id'] != 'book-orders-v1':
        raise RuntimeError('Unexpected fixture contract')
    customers = [[x['customer_id'], x['customer_name'], x['customer_tier'],
                  fmt_time(x['updated_at'])] for x in fixture['customers']]
    events = {x['event_id']: [
        x['event_id'], x['order_id'], x['customer_id'], str(x['order_version']),
        fmt_time(x['event_time']), x['order_status'], x['amount']]
        for x in fixture['events']}
    return fixture, sorted(customers), events


def enriched(event, customer):
    return event + [customer[1], customer[2], customer[3]]


def expected(case, stage):
    fixture, base_customers, events = fixture_rows()
    cust = {row[0]: row for row in base_customers}
    update = fixture['customer_update']
    gold = [update['customer_id'], update['customer_name'], update['customer_tier'],
            fmt_time(update['updated_at'])]
    event_ids = {'initial': [], 'primed': ['e1'], 'updated': ['e1'],
                 'final': ['e1', 'e3']}[stage]
    if stage in ('updated', 'final'):
        cust[gold[0]] = gold
    output = []
    for event_id in event_ids:
        row = events[event_id]
        joined_customer = (base_customers[0]
                           if event_id == 'e1' or case == 'cache'
                           else cust[row[2]])
        output.append(enriched(row, joined_customer))
    return {'customers': sorted(cust.values()),
            'events': sorted(events[k] for k in event_ids),
            'enriched': sorted(output)}


HEADERS = {
    'customers': ['customer_id', 'customer_name', 'customer_tier', 'updated_at'],
    'events': ['event_id', 'order_id', 'customer_id', 'order_version',
               'event_time', 'order_status', 'amount'],
    'enriched': ['event_id', 'order_id', 'customer_id', 'order_version',
                 'event_time', 'order_status', 'amount', 'customer_name',
                 'customer_tier', 'updated_at'],
}


def parse(output):
    actual = {'customers': [], 'events': [], 'enriched': []}
    active = None
    for line in output.splitlines():
        if not line.startswith('|'):
            continue
        cells = [x.strip() for x in line.strip('|').split('|')]
        if cells == HEADERS['customers']:
            active = 'customers'
        elif cells == HEADERS['events']:
            active = 'events'
        elif cells == HEADERS['enriched']:
            active = 'enriched'
        elif active and cells and set(''.join(cells)) <= set('-+'):
            continue
        elif active and len(cells) == len(HEADERS[active]) and cells[0] not in ('',):
            actual[active].append(cells)
    return {key: sorted(value) for key, value in actual.items()}


def observe(case, stage):
    sql_file = 'observe-' + case + '.sql'
    wanted = expected(case, stage)
    end = time.monotonic() + min(100, left())
    last = None
    attempt = 0
    while time.monotonic() < end:
        attempt += 1
        remain = int(end - time.monotonic())
        if remain < 10:
            break
        output = sql(sql_file, f'observe-{case}-{stage}-{attempt}',
                     cap=min(35, remain - 3))
        last = parse(output)
        save(f'observe-{case}-{stage}.json', {
            'actual': last, 'expected': wanted, 'stage': stage})
        if last == wanted:
            print(f'PASS {case}/{stage}: all fixture rows match', flush=True)
            return last
        time.sleep(min(1, max(0, end - time.monotonic())))
    raise RuntimeError(f'{case}/{stage}: timeout; actual={last}; expected={wanted}')


def metric_snapshot(case):
    job = current_job(case)
    detail = api('/jobs/' + job['jid'])
    candidates = []
    suffixes = ('hitCount', 'missCount', 'numCachedRecords')
    for vertex in detail.get('vertices', []):
        vertex_id = vertex['id']
        base = f"/jobs/{job['jid']}/vertices/{vertex_id}/subtasks/0/metrics"
        available = api(base)
        ids = {suffix: [x['id'] for x in available
                        if x.get('id', '').endswith(suffix)]
               for suffix in suffixes}
        if all(len(ids[suffix]) == 1 for suffix in suffixes):
            candidates.append((vertex_id, base,
                               {suffix: ids[suffix][0] for suffix in suffixes}))
    if len(candidates) != 1:
        raise RuntimeError('Expected one vertex exposing all cache metrics; '
                           f'found {len(candidates)}')
    vertex_id, base, ids = candidates[0]
    values = api(base + '?' + urlencode({'get': ','.join(ids.values())}))
    lookup = {x.get('id'): x.get('value') for x in values}
    result = {name: int(lookup[metric_id]) for name, metric_id in ids.items()}
    result.update({'job_id': job['jid'], 'vertex_id': vertex_id,
                   'subtask': 0, 'metric_ids': ids})
    save('cache-metrics-' + str(int(time.time() * 1000)) + '.json', result)
    print('cache metrics: ' + json.dumps(result, sort_keys=True), flush=True)
    return result


def prepare_case(case):
    sql(f'01-create-{case}.sql', f'{case}-create', cap=30)
    sql(f'02-seed-{case}.sql', f'{case}-seed', cap=30)
    observe(case, 'initial')


def compare_case(case):
    running(case)
    observe(case, 'initial')
    a.deadline = time.monotonic() + 180
    compare_started = time.monotonic()
    status = 'failed'
    try:
        sql(f'04-e1-{case}.sql', f'{case}-e1', cap=30)
        observe(case, 'primed')
        before_update = (wait(
            'cache primed metrics', lambda: metric_snapshot(case),
            lambda x: x['missCount'] >= 1 and x['numCachedRecords'] == 1, 30)
            if case == 'cache' else None)
        sql(f'05-update-customer-{case}.sql', f'{case}-customer-update', cap=30)
        observe(case, 'updated')
        sql(f'06-e3-{case}.sql', f'{case}-e3', cap=30)
        observe(case, 'final')
        after_e3 = (wait(
            'cache hit metrics', lambda: metric_snapshot(case),
            lambda x: x['hitCount'] > before_update['hitCount'], 30)
            if case == 'cache' else None)
        if case == 'cache':
            save('cache-metric-comparison.json', {
                'after_e1_before_customer_update': before_update,
                'after_e3': after_e3,
                'hit_delta': after_e3['hitCount'] - before_update['hitCount'],
                'miss_delta': after_e3['missCount'] - before_update['missCount'],
                'elapsed_seconds': round(time.monotonic() - compare_started, 3)})
        if left() <= 0:
            raise RuntimeError('comparison deadline reached before final confirmation')
        status = 'passed'
        return {'case': case, 'expected_final': expected(case, 'final'),
                'metrics_after_e1': before_update, 'metrics_after_e3': after_e3,
                'elapsed_seconds': round(time.monotonic() - compare_started, 3),
                'limit_seconds': 180}
    finally:
        save('comparison-timing-' + case + '.json', {
            'status': status,
            'elapsed_seconds': round(time.monotonic() - compare_started, 3),
            'limit_seconds': 180})
        a.deadline = None


def logs():
    if not a.evidence:
        return
    result = subprocess.run(COMPOSE + ['logs', '--no-color'],
                            capture_output=True, text=True, timeout=15)
    (a.evidence / 'containers.log').write_text(result.stdout + result.stderr)


def main():
    global a
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('mode', choices=['ready', 'running', 'cancel', 'observe',
                                         'compare', 'smoke'])
    parser.add_argument('--case', choices=CASES, default='none')
    parser.add_argument('--stage', choices=STAGES)
    parser.add_argument('--rest-url', default='http://127.0.0.1:18087')
    parser.add_argument('--evidence', type=Path)
    a = parser.parse_args()
    a.deadline = None
    a.started_at = time.monotonic()
    if a.mode == 'observe' and not a.stage:
        parser.error('observe requires --stage initial|primed|updated|final')
    if a.mode == 'smoke' and not a.evidence:
        parser.error('smoke requires --evidence')
    if a.evidence:
        a.evidence.mkdir(parents=True, exist_ok=True)
    try:
        if a.mode == 'ready':
            ready()
        elif a.mode == 'running':
            running(a.case)
        elif a.mode == 'cancel':
            cancel(a.case)
        elif a.mode == 'observe':
            observe(a.case, a.stage)
        elif a.mode == 'compare':
            results = compare_case(a.case)
            save('comparison-' + a.case + '.json', results)
        else:
            ready()
            for case in CASES:
                prepare_case(case)
            results = []
            for case in CASES:
                sql(f'03-start-{case}.sql', f'{case}-start', cap=35)
                running(case)
                results.append(compare_case(case))
                cancel(case)
            save('summary.json', {
                'status': 'executed', 'author_review': 'pending',
                'technical_review': 'pending', 'contract_id': 'book-orders-v1',
                'expiry_probe': 'not-run', 'cases': results,
                'comparison_limit_seconds_per_case': 180,
                'elapsed_seconds': round(time.monotonic() - a.started_at, 3)})
    except Exception as error:
        save('failure.json', {'error': str(error),
                              'elapsed_seconds': round(time.monotonic() - a.started_at, 3)})
        if a.evidence:
            try:
                save('jobs-at-failure.json', api('/jobs/overview'))
            except (OSError, ValueError):
                pass
        raise
    finally:
        if a.mode == 'smoke':
            try:
                logs()
            except (OSError, subprocess.SubprocessError):
                pass


if __name__ == '__main__':
    main()
