#!/usr/bin/env python3
"""Read-only observation and explicit pipeline control/regression commands."""
import argparse
from datetime import datetime
import json
import os
from pathlib import Path
import subprocess
import time
import urllib.request

ROOT = Path(__file__).resolve().parent
COMPOSE = ['docker', 'compose', '-f', str(ROOT / 'docker-compose.yml')]
FIXTURE = ROOT.parent / 'order-contract/fixtures.json'
STAGES = ['seeded', 'created', 'paid', 'cancelled', 'reverse-paid', 'reverse-created']


def save(name, data):
    if a.evidence:
        (a.evidence / name).write_text(json.dumps(data, indent=2) + '\n')


def api(path, method=None):
    with urllib.request.urlopen(urllib.request.Request(a.rest_url + path,
                                method=method), timeout=3) as response:
        return json.load(response)


def sql(name, label, limit=120, outer_limit=None):
    env = dict(os.environ, SQL_CLIENT_TIMEOUT_SECONDS=str(limit))
    try:
        r = subprocess.run([str(ROOT / 'run-sql.sh'), 'sql/' + name],
                           capture_output=True, text=True,
                           timeout=outer_limit or limit+10, env=env)
    except subprocess.TimeoutExpired as error:
        parts = [error.stdout or '', error.stderr or '']
        output = ''.join(x.decode(errors='replace') if isinstance(x,bytes) else x for x in parts)
        print(output, flush=True)
        if a.evidence:
            (a.evidence / (label + '.log')).write_text(output)
            save(label + '-timeout.json', {'error':'SQL client timeout',
                                          'outer_limit_seconds':outer_limit or limit+10})
        raise RuntimeError(label + ': SQL client timeout; partial output preserved') from error
    output = r.stdout + r.stderr
    print(output, flush=True)
    if a.evidence:
        (a.evidence / (label + '.log')).write_text(output)
    if r.returncode:
        raise RuntimeError(f'{label}: SQL exit {r.returncode}; inspect output/log')
    return r.stdout


def wait(label, read, accept, limit):
    end = time.monotonic() + limit
    last = None
    while time.monotonic() < end:
        try:
            last = read()
            if accept(last):
                print('PASS ' + label, flush=True)
                return last
        except (OSError, ValueError):
            pass
        time.sleep(min(2, max(0, end-time.monotonic())))
    raise RuntimeError(f'{label}: timeout {limit}s; last={last}')


def ready():
    x = wait('Flink registered', lambda: api('/overview'),
             lambda x: x.get('taskmanagers', 0) >= 1 and x.get('slots-total', 0) >= 2, 90)
    save('flink-overview.json', x)


def jobs(case):
    return [x for x in api('/jobs/overview')['jobs']
            if x['name'] == 'book-orders-' + case and x['state'] == 'RUNNING']


def running(case):
    xs = wait(case + ' tasks running', lambda: jobs(case),
              lambda xs: len(xs) == 1 and xs[0]['tasks']['running'] == xs[0]['tasks']['total'], 60)
    x = api('/jobs/' + xs[0]['jid'])
    if any(v['parallelism'] != 1 for v in x['vertices']):
        raise RuntimeError('Actual source/sink parallelism is not one')
    active = [j for j in api('/jobs/overview')['jobs']
              if j['name'].startswith('book-orders-') and j['state'] == 'RUNNING']
    if len(active) != 1:
        raise RuntimeError('More than one pipeline is running; cancel normal first')
    save(case + '-running.json', x)
    print(case + ' job ' + x['jid'] + ': source/sink parallelism=1', flush=True)
    return x


def cancel(case):
    xs = jobs(case)
    if len(xs) != 1:
        raise RuntimeError(f'{case}: expected one running job, found {len(xs)}')
    jid = xs[0]['jid']
    api('/jobs/' + jid + '?mode=cancel', method='PATCH')
    x = wait(case + ' canceled', lambda: api('/jobs/' + jid),
             lambda x: x['state'] == 'CANCELED', 60)
    save(case + '-canceled.json', x)


def expected(stage):
    fixture = json.loads(FIXTURE.read_text())
    assert fixture['contract_id'] == 'book-orders-v1'
    events = fixture['events'][:4]
    ids = {'seeded': ['e1','e2'], 'created': ['e1','e2'],
           'paid': ['e1','e2','e3'], 'cancelled': ['e1','e2','e3','e4'],
           'reverse-paid': ['e3'], 'reverse-created': ['e3','e1']}[stage]
    es = [next(e for e in events if e['event_id'] == eid) for eid in ids]
    history, current = [], {}
    for e in es:
        stamp = datetime.fromisoformat(e['event_time'].replace('Z','+00:00')).strftime('%Y-%m-%d %H:%M:%S.%f')[:-3]
        history.append([e['event_id'],e['order_id'],e['customer_id'],str(e['order_version']),stamp,e['order_status'],e['amount']])
        current[e['order_id']] = [e['order_id'],e['customer_id'],e['order_status'],e['amount'],e['event_id'],str(e['order_version']),stamp]
    return {'history': sorted(history), 'current': [] if stage == 'seeded' else sorted(current.values())}


def parse(output):
    history, current, offsets = [], [], []
    active = None
    for line in output.splitlines():
        if not line.startswith('|'):
            continue
        cells = [x.strip() for x in line.strip('|').split('|')]
        if cells[0] == 'event_id':
            active = 'history'
        elif cells[0] == 'order_id':
            active = 'current'
        elif active == 'history' and cells[0].startswith('e'):
            if len(cells) != 8:
                raise RuntimeError('History columns truncated or missing')
            history.append(cells[:7]); offsets.append([cells[0],int(cells[7])])
        elif active == 'current' and cells[0].startswith('ord-'):
            if len(cells) != 7:
                raise RuntimeError('Current columns truncated or missing')
            current.append(cells)
    return {'history': sorted(history), 'current': sorted(current), 'log_positions': offsets}


def observe(stage):
    case = 'reverse' if stage.startswith('reverse') else 'normal'
    end = time.monotonic() + 120
    wanted = expected(stage)
    last = None
    while time.monotonic() < end:
        remaining = int(end-time.monotonic())
        if remaining < 12:
            break
        last = parse(sql('observe-' + case + '.sql', 'observe-' + stage,
                         min(45,remaining-10), outer_limit=remaining))
        save('observe-' + stage + '.json', {'stage': stage,'actual': last,'expected': wanted})
        if all(last[k] == v for k,v in wanted.items()):
            if stage == 'reverse-created':
                positions = last['log_positions']
                if [x[0] for x in positions] != ['e3','e1'] or positions[0][1] >= positions[1][1]:
                    raise RuntimeError('Reverse delivery offsets do not confirm e3 then e1')
            print('PASS ' + stage + ': complete history/current rows match', flush=True)
            return last
        time.sleep(min(2,max(0,end-time.monotonic())))
    raise RuntimeError(f'{stage}: timeout 120s; last={last}; expected={wanted}')



def main():
    global a
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument('mode', choices=['ready', 'running', 'observe', 'cancel', 'smoke'])
    p.add_argument('--stage', choices=STAGES)
    p.add_argument('--case', choices=['normal', 'reverse'], default='normal')
    p.add_argument('--rest-url', default='http://127.0.0.1:18086')
    p.add_argument('--evidence', type=Path)
    a = p.parse_args()
    if a.mode == 'observe' and not a.stage:
        p.error('observe requires --stage')
    if a.mode == 'smoke' and not a.evidence:
        p.error('smoke requires --evidence')
    if a.evidence:
        a.evidence.mkdir(parents=True, exist_ok=True)

    try:
        if a.mode == 'ready': ready()
        elif a.mode == 'running': running(a.case)
        elif a.mode == 'cancel': cancel(a.case)
        elif a.mode == 'observe': observe(a.stage)
        else:
            ready(); sql('01-create.sql','create'); sql('02-seed.sql','seed')
            results = {'seeded': observe('seeded')}
            sql('03-start-normal.sql','start-normal'); running('normal')
            results['created'] = observe('created')
            sql('04-append-paid.sql','append-paid'); results['paid'] = observe('paid')
            sql('05-append-cancelled.sql','append-cancelled'); results['cancelled'] = observe('cancelled')
            cancel('normal')
            sql('06-start-reverse.sql','start-reverse'); running('reverse')
            sql('07-reverse-paid.sql','reverse-paid'); results['reverse-paid'] = observe('reverse-paid')
            sql('08-reverse-created.sql','reverse-created'); results['reverse-created'] = observe('reverse-created')
            cancel('reverse')
            save('summary.json', {'status':'executed','author_review':'pending','contract_id':'book-orders-v1','stages':results})
    except Exception as error:
        save('failure.json', {'error':str(error)})
        if a.evidence:
            try: save('jobs-at-failure.json',api('/jobs/overview'))
            except (OSError,ValueError): pass
        raise
    finally:
        if a.mode == 'smoke':
            logs = subprocess.run(COMPOSE + ['logs','--no-color'],capture_output=True,text=True,timeout=30)
            (a.evidence/'containers.log').write_text(logs.stdout+logs.stderr)


if __name__ == "__main__":
    main()
