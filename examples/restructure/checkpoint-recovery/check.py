#!/usr/bin/env python3
"""SQL recovery lab: explicit changes, read-only observation and full regression."""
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
PIPELINE = 'book-order-recovery'
STAGES = ('seeded', 'initial', 'final')


def save(name, data):
    if a.evidence:
        (a.evidence / name).write_text(json.dumps(data, indent=2) + '\n')


def session():
    path = a.evidence / 'session.json'
    if not path.exists():
        raise RuntimeError('No session.json; run checkpoint with the same evidence path')
    return json.loads(path.read_text())


def left():
    return 180 if a.deadline is None else max(0, a.deadline - time.monotonic())


def api(path, payload=None, method=None):
    remaining = left()
    if remaining <= 0:
        raise RuntimeError('Recovery controller deadline reached')
    body = None if payload is None else json.dumps(payload).encode()
    request = Request(a.rest_url + path, data=body, method=method)
    if body is not None:
        request.add_header('Content-Type', 'application/json')
    with urlopen(request, timeout=min(5, remaining)) as response:
        data = response.read()
        return json.loads(data) if data else None


def wait(label, read, accept, seconds=90):
    deadline = time.monotonic() + min(seconds, left())
    last = None
    while time.monotonic() < deadline:
        try:
            last = read()
            if accept(last):
                print('PASS ' + label, flush=True)
                return last
        except (OSError, ValueError, KeyError):
            pass
        time.sleep(min(1, max(0, deadline - time.monotonic())))
    raise RuntimeError(f'{label}: timeout {seconds}s; last={last}')


def sql(name, label, cap=50):
    outer = min(cap, int(left()))
    if outer < 10:
        raise RuntimeError(label + ': insufficient time remaining')
    env = dict(os.environ, SQL_CLIENT_TIMEOUT_SECONDS=str(outer - 8))
    try:
        result = subprocess.run(
            [str(ROOT / 'run-sql.sh'), 'sql/' + name], capture_output=True,
            text=True, timeout=outer, env=env)
    except subprocess.TimeoutExpired as error:
        chunks = (error.stdout or '', error.stderr or '')
        output = ''.join(x.decode(errors='replace') if isinstance(x, bytes) else x
                         for x in chunks)
        print(output, end='', flush=True)
        if a.evidence:
            (a.evidence / (label + '.log')).write_text(output)
            save(label + '-timeout.json', {'timeout_seconds': outer,
                                          'error': 'SQL client outer timeout'})
        raise RuntimeError(label + ': timeout; partial output preserved') from error
    output = result.stdout + result.stderr
    print(output, end='', flush=True)
    if a.evidence:
        (a.evidence / (label + '.log')).write_text(output)
    if result.returncode:
        raise RuntimeError(f'{label}: SQL exit {result.returncode}')
    return output


def compose(args, label):
    result = subprocess.run(COMPOSE + args, capture_output=True,
                            text=True, timeout=min(30, left()))
    output = result.stdout + result.stderr
    print(output, end='', flush=True)
    if a.evidence:
        (a.evidence / (label + '.log')).write_text(output)
    if result.returncode:
        raise RuntimeError(f'{label}: Compose exit {result.returncode}')


def ready():
    overview = wait('TaskManager registered', lambda: api('/overview'),
                    lambda x: x.get('taskmanagers') == 1
                    and x.get('slots-total', 0) >= 4)
    save('flink-overview.json', overview)
    return overview


def job_list():
    return [j for j in api('/jobs/overview').get('jobs', [])
            if j['name'] == PIPELINE and j['state'] != 'CANCELED']


def current_job():
    jobs = job_list()
    if len(jobs) != 1:
        raise RuntimeError(f'Expected exactly one {PIPELINE} job; found {len(jobs)}')
    return jobs[0]


def running(jid=None):
    def read():
        job = current_job() if jid is None else api('/jobs/' + jid)
        detail = api('/jobs/' + job['jid']) if 'jid' in job else job
        return detail
    detail = wait('SQL recovery tasks RUNNING', read,
                  lambda x: x.get('state') == 'RUNNING'
                  and bool(x.get('vertices'))
                  and all(v.get('status') == 'RUNNING' for v in x['vertices']), 90)
    if any(v.get('parallelism') != 1 for v in detail['vertices']):
        raise RuntimeError('Actual vertex parallelism is not one')
    save('running-job.json', detail)
    print('Job ' + detail['jid'] + ': all vertices parallelism=1', flush=True)
    return detail


def fmt_time(text):
    return datetime.fromisoformat(text.replace('Z', '+00:00')).strftime(
        '%Y-%m-%d %H:%M:%S.%f')[:-3]


def expected(stage):
    fixture = json.loads(FIXTURE.read_text())
    if fixture['contract_id'] != 'book-orders-v1':
        raise RuntimeError('Unexpected fixture contract')
    ids = fixture['recovery']['checkpoint_after']
    if stage == 'final':
        ids = ids + fixture['recovery']['append_after_checkpoint']
    events = [e for e in fixture['events'] if e['event_id'] in ids]
    history = [[e['event_id'], e['order_id'], e['customer_id'],
                str(e['order_version']), fmt_time(e['event_time']),
                e['order_status'], e['amount']] for e in events]
    current = {}
    for event in events:
        current[event['order_id']] = [
            event['order_id'], event['customer_id'], event['order_status'],
            event['amount'], event['event_id'], str(event['order_version']),
            fmt_time(event['event_time'])]
    progress = (fixture['recovery']['after_restore'] if stage == 'final'
                else fixture['recovery']['before_checkpoint'])
    return {'history': sorted(history),
            'current': [] if stage == 'seeded' else sorted(current.values()),
            'progress': [] if stage == 'seeded' else
                sorted([[str(x) for x in row] for row in progress])}


HEADERS = {
    'history': ['event_id', 'order_id', 'customer_id', 'order_version',
                'event_time', 'order_status', 'amount', '_log_offset'],
    'current': ['order_id', 'customer_id', 'order_status', 'amount',
                'last_event_id', 'order_version', 'last_event_time'],
    'progress': ['order_id', 'processed_count', 'sum_order_version', 'last_offset'],
}


def parse(output):
    actual = {'history': [], 'current': [], 'progress': [], 'log_positions': []}
    active = None
    for line in output.splitlines():
        if not line.startswith('|'):
            continue
        cells = [x.strip() for x in line.strip('|').split('|')]
        if cells in HEADERS.values():
            active = next(k for k, v in HEADERS.items() if v == cells)
        elif active == 'history' and cells[0].startswith('e'):
            if len(cells) != 8:
                raise RuntimeError('History columns truncated or missing')
            actual['history'].append(cells[:7])
            actual['log_positions'].append([cells[0], cells[1], int(cells[7])])
        elif active in ('current', 'progress') and cells[0].startswith('ord-'):
            if len(cells) != len(HEADERS[active]):
                raise RuntimeError('Result columns truncated or missing')
            actual[active].append(cells)
    for key in ('history', 'current', 'progress'):
        actual[key].sort()
    return actual


def matches(actual, wanted):
    if actual['history'] != wanted['history'] or actual['current'] != wanted['current']:
        return False
    if [row[:3] for row in actual['progress']] != wanted['progress']:
        return False
    offsets = actual['log_positions']
    ids = [row[0] for row in offsets]
    wanted_ids = [row[0] for row in wanted['history']]
    if sorted(ids) != sorted(wanted_ids) or len(set(row[2] for row in offsets)) != len(offsets):
        return False
    for order_id in {row[1] for row in offsets}:
        by_event = {row[0]: row[2] for row in offsets}
        same_order = [by_event[row[0]] for row in wanted['history']
                      if row[1] == order_id]
        if any(x >= y for x, y in zip(same_order, same_order[1:])):
            return False
    if wanted['progress']:
        for row in actual['progress']:
            order_offsets = [x[2] for x in offsets if x[1] == row[0]]
            if not order_offsets or int(row[3]) != max(order_offsets):
                return False
    return True


def observe(stage):
    wanted = expected(stage)
    end = time.monotonic() + min(120, left())
    last = None
    attempt = 0
    while time.monotonic() < end:
        attempt += 1
        remaining = int(end - time.monotonic())
        if remaining < 12:
            break
        last = parse(sql('observe.sql', f'observe-{stage}-{attempt}',
                         min(50, remaining - 3)))
        save('observe-' + stage + '.json', {
            'stage': stage, 'actual': last, 'expected': wanted})
        if matches(last, wanted):
            print('PASS ' + stage + ': full rows and measured offset relations match',
                  flush=True)
            return last
        time.sleep(min(1, max(0, end - time.monotonic())))
    raise RuntimeError(f'{stage}: timeout 120s; actual={last}; expected={wanted}')


def metric_snapshot(jid, label):
    """Preserve source-chain counters and operator counters with their actual IDs."""
    detail = api('/jobs/' + jid)
    plan = api('/jobs/' + jid + '/plan')
    nodes = plan.get('plan', {}).get('nodes', [])
    source_ids = {n['id'] for n in nodes if not n.get('inputs')}
    sources = [v for v in detail.get('vertices', [])
               if v['id'] in source_ids or v['name'].startswith('Source:')]
    if not sources:
        raise RuntimeError('No source vertex identified from REST plan')
    records = []
    for vertex in sources:
        vertex_id = vertex['id']
        base = f'/jobs/{jid}/vertices/{vertex_id}'
        vertex_detail = api(base)
        subtask = api(base + '/subtasks/0')
        available = api(base + '/subtasks/0/metrics')
        ids = [x['id'] for x in available
               if x.get('id', '').endswith('numRecordsOut')]
        values = (api(base + '/subtasks/0/metrics?' +
                      urlencode({'get': ','.join(ids)})) if ids else [])
        save(label + '-' + vertex_id + '-vertex.json', vertex_detail)
        save(label + '-' + vertex_id + '-subtask.json', subtask)
        save(label + '-' + vertex_id + '-available-metrics.json', available)
        records.append({'vertex_id': vertex_id, 'vertex_name': vertex['name'],
                        'subtask': 0, 'attempt': subtask.get('attempt'),
                        'taskmanager_id': subtask.get('taskmanager-id'),
                        'sampled_at_epoch_ms': int(time.time() * 1000),
                        'metrics': values,
                        'chain_metric_id': 'numRecordsOut',
                        'source_operator_metric_ids': [
                            x for x in ids if x.startswith('Source__')
                            and x.endswith('.numRecordsOut')],
                        'operator_metric_ids': [x for x in ids
                                                if x != 'numRecordsOut']})
    result = {'job_id': jid, 'source_vertex_count': len(sources),
              'sources': records, 'plan': plan,
              'interpretation': 'numRecordsOut is a task/chain metric; qualified '
                                'IDs retain the actual operator scope. Fixture '
                                'barriers use the qualified Source__ operator only.'}
    save(label + '-job.json', detail)
    save(label + '-sources.json', result)
    print('Source evidence: ' + json.dumps(records, ensure_ascii=False), flush=True)
    return result


def source_barrier(jid, label, expected_records, previous=None):
    """Require fresh qualified Source operator counters for this fixture."""
    previous_by_id = ({x['vertex_id']: x for x in previous['sources']}
                      if previous else {})
    def accept(snapshot):
        if previous and set(previous_by_id) != {
                x['vertex_id'] for x in snapshot['sources']}:
            return False
        for source in snapshot['sources']:
            metrics = {x['id']: x['value'] for x in source['metrics']}
            source_ids = source['source_operator_metric_ids']
            if len(source_ids) != 1 or source_ids[0] not in metrics:
                return False
            try:
                if int(metrics[source_ids[0]]) != expected_records:
                    return False
            except (TypeError, ValueError):
                return False
            if previous:
                before = previous_by_id[source['vertex_id']]
                old_attempt, new_attempt = before.get('attempt'), source.get('attempt')
                attempt_changed = (isinstance(old_attempt, int)
                    and isinstance(new_attempt, int) and new_attempt > old_attempt)
                old_tm, new_tm = before.get('taskmanager_id'), source.get('taskmanager_id')
                tm_changed = bool(old_tm and new_tm and old_tm != new_tm)
                if not (attempt_changed or tm_changed):
                    return False
        return True
    snapshot = wait(label + ' fresh qualified Source operator numRecordsOut',
                    lambda: metric_snapshot(jid, label), accept, 60)
    save(label + '-counter-barrier.json', {
        'expected_records_per_source_vertex': expected_records,
        'scope': 'qualified Source operator numRecordsOut; task/chain reference only',
        'fresh_attempt_or_taskmanager_required': bool(previous),
        'actual': snapshot})
    return snapshot


def sink_barrier(jid, label, expected_records, previous=None):
    """Both sink tasks must consume the fixture rows in a fresh execution."""
    def read():
        detail = api('/jobs/' + jid)
        result = []
        for vertex in detail['vertices']:
            if not vertex['name'].startswith('Sink('):
                continue
            base = f"/jobs/{jid}/vertices/{vertex['id']}/subtasks/0"
            task = api(base)
            metric = api(base + '/metrics?get=numRecordsIn')
            result.append({'vertex_id': vertex['id'], 'name': vertex['name'],
                'attempt': task.get('attempt'),
                'taskmanager_id': task.get('taskmanager-id'),
                'numRecordsIn': int(metric[0]['value']) if metric else None})
        save(label + '-sinks.json', result)
        return result
    old = {x['vertex_id']: x for x in previous} if previous else {}
    def accept(tasks):
        if len(tasks) != 2 or any(t['numRecordsIn'] != expected_records for t in tasks):
            return False
        if not previous:
            return True
        return all(t['vertex_id'] in old and (
            t['attempt'] > old[t['vertex_id']]['attempt'] or
            t['taskmanager_id'] != old[t['vertex_id']]['taskmanager_id']) for t in tasks)
    return wait(label + ' sink consumption', read, accept, 60)


def checkpoint():
    detail = running()
    actual = observe('initial')
    jid = detail['jid']
    before = source_barrier(jid, 'before-checkpoint', len(actual['history']))
    trigger = api('/jobs/' + jid + '/checkpoints', {})
    save('checkpoint-trigger-request.json', trigger)
    request_id = trigger['request-id']
    def trigger_done():
        value = api(f'/jobs/{jid}/checkpoints/{request_id}')
        save('checkpoint-trigger-status.json', value)
        return value
    operation = wait('manual checkpoint trigger completed', trigger_done,
                     lambda x: x.get('status', {}).get('id') == 'COMPLETED', 90)
    if operation.get('operation', {}).get('failureCause'):
        raise RuntimeError('Manual checkpoint failed: ' + json.dumps(operation))
    checkpoint_id = operation['operation']['checkpointId']
    completed = wait('checkpoint detail COMPLETED',
        lambda: api(f'/jobs/{jid}/checkpoints/details/{checkpoint_id}'),
        lambda x: x.get('status') == 'COMPLETED', 120)
    save('checkpoint-details.json', completed)
    checkpoints = api('/jobs/' + jid + '/checkpoints')
    save('checkpoint-completed-list.json', checkpoints)
    state = {'job_id': jid, 'checkpoint_id': checkpoint_id,
             'checkpoint_trigger_id': request_id,
             'checkpoint_saved_at_epoch_ms': int(time.time() * 1000),
             'job_start_time_epoch_ms': detail['start-time'],
             'initial': actual, 'before_checkpoint_sources': before,
             'failure_observed': False}
    save('session.json', state)
    print(f'Checkpoint {checkpoint_id} saved for job {jid}', flush=True)
    return state


def checkpoint_guard(state):
    checkpoints = api('/jobs/' + state['job_id'] + '/checkpoints')
    save('before-failure-checkpoints.json', checkpoints)
    latest = checkpoints.get('latest', {}).get('completed', {})
    if latest.get('id') != state['checkpoint_id']:
        raise RuntimeError('Latest completed checkpoint changed; cleanup and restart '
                           'from the empty lab to preserve the intended boundary')
    if checkpoints.get('counts', {}).get('in_progress', 0):
        raise RuntimeError('A checkpoint is in progress; failure boundary is not fixed')
    job_start = state.get('job_start_time_epoch_ms')
    if job_start is None:
        job_start = api('/jobs/' + state['job_id'])['start-time']
    if time.time() * 1000 - job_start >= 3600000:
        raise RuntimeError('One-hour job checkpoint guard expired; repeat from empty lab')


def fail_taskmanager():
    state = session()
    if state.get('failure_observed'):
        raise RuntimeError('Task loss already recorded for this session')
    running(state['job_id'])
    final_before = observe('final')
    for position in state['initial']['log_positions']:
        if position not in final_before['log_positions']:
            raise RuntimeError('Initial log positions changed before failure')
    before = source_barrier(state['job_id'], 'before-failure',
                            len(final_before['history']))
    before_sinks = sink_barrier(state['job_id'], 'before-failure',
                                len(final_before['history']))
    checkpoint_guard(state)
    compose(['kill', '--signal', 'SIGKILL', 'taskmanager'], 'kill-taskmanager')
    # Ensure the Compose service stays stopped even if its restart policy changes.
    compose(['stop', '--timeout', '1', 'taskmanager'], 'stop-taskmanager')
    lost = wait('all SQL tasks left RUNNING',
                lambda: api('/jobs/' + state['job_id']),
                lambda x: bool(x.get('vertices'))
                and all(v.get('status') != 'RUNNING' for v in x['vertices']), 90)
    overview = wait('TaskManager unregistered', lambda: api('/overview'),
                    lambda x: x.get('taskmanagers') == 0, 90)
    save('during-failure-job.json', lost)
    save('during-failure-overview.json', overview)
    state.update({'failure_observed': True, 'before_failure': final_before,
                  'before_failure_sources': before,
                  'before_failure_sinks': before_sinks})
    save('session.json', state)
    return state


def restore_taskmanager():
    state = session()
    if not state.get('failure_observed'):
        raise RuntimeError('Run fail-taskmanager and confirm task loss first')
    jid = state['job_id']
    compose(['start', 'taskmanager'], 'start-taskmanager')
    restored = wait('same checkpoint restored',
                    lambda: api('/jobs/' + jid + '/checkpoints'),
                    lambda x: x.get('latest', {}).get('restored', {}).get('id')
                    == state['checkpoint_id'], 120)
    save('after-restore-checkpoints.json', restored)
    running(jid)
    final = observe('final')
    if final != state['before_failure']:
        raise RuntimeError('History/current/progress changed across restoration')
    replay_rows = len(final['history']) - len(state['initial']['history'])
    after = source_barrier(jid, 'after-restore', replay_rows,
                           previous=state['before_failure_sources'])
    after_sinks = sink_barrier(jid, 'after-restore', replay_rows,
                              previous=state['before_failure_sinks'])
    final = observe('final')
    if final != state['before_failure']:
        raise RuntimeError('Final SQL rows differ after fresh sink consumption')
    before_attempts = {s['vertex_id']: s.get('attempt')
                       for s in state['before_failure_sources']['sources']}
    comparisons = [{'vertex_id': s['vertex_id'],
                    'before_attempt': before_attempts.get(s['vertex_id']),
                    'after_attempt': s.get('attempt'),
                    'before_taskmanager_id': next(
                        b.get('taskmanager_id')
                        for b in state['before_failure_sources']['sources']
                        if b['vertex_id'] == s['vertex_id']),
                    'after_taskmanager_id': s.get('taskmanager_id')}
                   for s in after['sources']]
    exposed = [c for c in comparisons if isinstance(c['before_attempt'], int)
               and isinstance(c['after_attempt'], int)]
    if exposed and any(c['after_attempt'] <= c['before_attempt']
                       and c['before_taskmanager_id'] == c['after_taskmanager_id']
                       for c in exposed):
        raise RuntimeError('REST source task attempt did not advance')
    save('source-attempt-comparison.json', comparisons)
    state.update({'restored_checkpoint_id': restored['latest']['restored']['id'],
                  'after_restore': final, 'after_restore_sources': after,
                  'source_attempt_comparison': comparisons,
                  'after_restore_sinks': after_sinks})
    save('session.json', state)
    print('PASS restored: saved ID equals restored ID; full SQL rows match', flush=True)
    return state


def cancel():
    job = current_job()
    jid = job['jid']
    api('/jobs/' + jid + '?mode=cancel', method='PATCH')
    detail = wait('recovery job CANCELED', lambda: api('/jobs/' + jid),
                  lambda x: x.get('state') == 'CANCELED', 45)
    save('canceled-job.json', detail)


def run_recovery():
    """Changes checkpoint, input and TM state; prints intermediate SQL and rows."""
    a.deadline = time.monotonic() + 480
    try:
        checkpoint()
        sql('04-append.sql', 'append-after-checkpoint')
        fail_taskmanager()
        return restore_taskmanager()
    finally:
        a.deadline = None


def logs():
    if a.evidence:
        result = subprocess.run(COMPOSE + ['logs', '--no-color'],
                                capture_output=True, text=True, timeout=20)
        (a.evidence / 'containers.log').write_text(result.stdout + result.stderr)


def main():
    global a
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('mode', choices=['ready', 'running', 'observe', 'sources',
        'checkpoint', 'fail-taskmanager', 'restore-taskmanager', 'cancel',
        'run-recovery', 'smoke'])
    parser.add_argument('--stage', choices=STAGES)
    parser.add_argument('--rest-url', default='http://127.0.0.1:18088')
    parser.add_argument('--evidence', type=Path)
    a = parser.parse_args()
    a.deadline = None
    started = time.monotonic()
    if a.mode == 'observe' and not a.stage:
        parser.error('observe requires --stage seeded|initial|final')
    if a.mode in ('checkpoint', 'fail-taskmanager', 'restore-taskmanager',
                   'run-recovery', 'smoke') and not a.evidence:
        parser.error(a.mode + ' requires --evidence for checkpoint/session evidence')
    if a.evidence:
        a.evidence.mkdir(parents=True, exist_ok=True)
    try:
        if a.mode == 'ready': ready()
        elif a.mode == 'running': running()
        elif a.mode == 'observe': observe(a.stage)
        elif a.mode == 'sources': metric_snapshot(current_job()['jid'], 'source-observation')
        elif a.mode == 'checkpoint': checkpoint()
        elif a.mode == 'fail-taskmanager': fail_taskmanager()
        elif a.mode == 'restore-taskmanager': restore_taskmanager()
        elif a.mode == 'cancel': cancel()
        elif a.mode == 'run-recovery': run_recovery()
        else:
            ready()
            sql('01-create.sql', 'create')
            sql('02-seed.sql', 'seed')
            observe('seeded')
            sql('03-start.sql', 'start-pipeline')
            running()
            result = run_recovery()
            cancel()
            save('summary.json', {
                'status': 'executed', 'contract_id': 'book-orders-v1',
                'author_review': 'pending', 'technical_review': 'pending',
                'versions': {'fluss': '1.0.0',
                             'flink': api('/overview')['flink-version']},
                'recovery': result,
                'elapsed_seconds': round(time.monotonic() - started, 3),
                'limits': [
                    'Serialized source checkpoint offsets are not decoded.',
                    'Task/chain fanout counters differ from qualified Source counters.',
                    'Fixture source counter barriers are not external exactly-once proof.',
                    'Final PK/COUNT agreement is not proof for all external outputs.',
                    'One TM process failure; no HA or shared-volume-loss claim.']})
    except Exception as error:
        save('failure.json', {'error': str(error),
                             'elapsed_seconds': round(time.monotonic() - started, 3)})
        if a.evidence:
            try:
                save('jobs-at-failure.json', api('/jobs/overview'))
                logs()
            except (OSError, ValueError, subprocess.SubprocessError):
                pass
        raise
    finally:
        if a.mode == 'smoke':
            try: logs()
            except (OSError, subprocess.SubprocessError): pass


if __name__ == '__main__':
    main()
