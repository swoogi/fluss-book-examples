#!/usr/bin/env python3
"""Read-only HTTP metric/job snapshots; never submits or changes a job or table."""
import argparse
from datetime import datetime, timezone
import json
import os
from pathlib import Path
import time
import urllib.parse
import urllib.request

ROOT = Path(__file__).resolve().parent
QUERIES = json.loads((ROOT / 'queries.json').read_text())


def utc():
    return datetime.now(timezone.utc).isoformat()


def get(url, as_json=True):
    with urllib.request.urlopen(url, timeout=5) as response:
        value = response.read().decode()
    return json.loads(value) if as_json else value


def attempt(url, as_json=True):
    started = utc()
    try:
        value = get(url, as_json)
        if as_json and isinstance(value, dict) and value.get('status') == 'error':
            raise ValueError('API rejected request: ' + str(value))
        return {'started_utc': started, 'ended_utc': utc(),
                'url': url, 'value': value}
    except (OSError, ValueError) as error:
        return {'started_utc': started, 'ended_utc': utc(),
                'url': url, 'error': str(error)}


def urls():
    return {
        'coordinator': f"http://127.0.0.1:{os.getenv('COORDINATOR_METRICS_PORT', '19249')}/metrics",
        'tablet': f"http://127.0.0.1:{os.getenv('TABLET_METRICS_PORT', '19250')}/metrics",
        'jobmanager': f"http://127.0.0.1:{os.getenv('JOBMANAGER_METRICS_PORT', '19251')}/metrics",
        'taskmanager': f"http://127.0.0.1:{os.getenv('TASKMANAGER_METRICS_PORT', '19252')}/metrics",
    }


def prometheus_url():
    return os.getenv('PROMETHEUS_URL',
                     f"http://127.0.0.1:{os.getenv('PROMETHEUS_PORT', '19090')}")


def rest_url():
    return os.getenv('FLINK_REST_URL',
                     f"http://127.0.0.1:{os.getenv('FLINK_UI_PORT', '18085')}")


def capture(output, label):
    """Keep full labels/samples, missing results, raw HELP/TYPE, and REST states."""
    output.mkdir(parents=True, exist_ok=False)
    observed = {'label': label, 'started_utc': utc(), 'epoch': time.time(),
                'raw_endpoints': {}, 'queries': {}}
    for name, url in urls().items():
        response = attempt(url, as_json=False)
        body = response.pop('value', None)
        if body is not None:
            filename = name + '.prom'
            (output / filename).write_text(body)
            response['raw_file'] = filename
        observed['raw_endpoints'][name] = response
    observed['targets'] = attempt(prometheus_url() + '/api/v1/targets')
    observed['jobs'] = attempt(rest_url() + '/jobs/overview')
    for name, definition in QUERIES.items():
        url = prometheus_url() + '/api/v1/query?' + urllib.parse.urlencode(
            {'query': definition['query']})
        response = attempt(url)
        series = response.get('value', {}).get('data', {}).get('result', [])
        response['availability'] = ('request-error' if 'error' in response else
                                    'observed' if series else 'missing-sample')
        response['definition'] = definition
        observed['queries'][name] = response
    observed['ended_utc'] = utc()
    (output / 'observation.json').write_text(json.dumps(observed, indent=2) + '\n')
    return observed


def ranges(output, start, end):
    result = {'start_epoch': start, 'end_epoch': end, 'step_seconds': 2, 'queries': {}}
    for name, definition in QUERIES.items():
        url = prometheus_url() + '/api/v1/query_range?' + urllib.parse.urlencode(
            {'query': definition['query'], 'start': start, 'end': end, 'step': 2})
        response = attempt(url)
        series = response.get('value', {}).get('data', {}).get('result', [])
        response['availability'] = ('request-error' if 'error' in response else
                                    'observed' if series else 'missing-sample')
        response['definition'] = definition
        result['queries'][name] = response
    output.write_text(json.dumps(result, indent=2) + '\n')
    return result


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--output', type=Path, required=True)
    parser.add_argument('--label', default='manual-observation')
    args = parser.parse_args()
    if not args.output.is_absolute():
        parser.error('--output must be absolute; use a new observation directory')
    snapshot = capture(args.output, args.label)
    print(json.dumps({name: value['availability']
                      for name, value in snapshot['queries'].items()}, indent=2))


if __name__ == '__main__':
    main()
