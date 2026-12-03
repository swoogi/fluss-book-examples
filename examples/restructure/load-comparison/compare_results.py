#!/usr/bin/env python3
"""Read saved E3 results only; adapted from CH28 comparison/validation checks."""
import argparse
import csv
import fcntl
import json
import math
import os
from pathlib import Path
import re
import statistics
import tempfile

ORDER = [('a01', 1), ('b01', 64), ('b02', 64), ('a02', 1), ('a03', 1), ('b03', 64)]
FIXED = ('seed', 'records', 'warmup_records', 'payload_bytes', 'payload_sha256',
         'measurement', 'in_flight_definition', 'client_writer_batch_timeout',
         'client_writer_acks', 'client_writer_rpc_in_flight_per_bucket', 'bucket_count',
         'replication_factor', 'java_version')
COMPARISON_ERRORS = (OSError, ValueError, KeyError, TypeError, ArithmeticError, csv.Error)
METRICS = ('write_records_per_second', 'append_ack_latency_p50_ms',
           'append_ack_latency_p95_ms', 'append_ack_latency_p99_ms')
BINS_MS = [0, 0.1, 0.5, 1, 2, 5, 10, 25, 50, 100, 250, 1000, math.inf]


def load(path):
    return json.loads(path.read_text())


def require(condition, reason):
    if not condition:
        raise ValueError(reason)


def percentile(values, p):
    return sorted(values)[max(0, math.ceil(len(values) * p / 100) - 1)]


def memory_mib(raw):
    match = re.match(r'([0-9.]+)\s*([A-Za-z]+)', raw.split('/')[0].strip())
    require(match is not None, 'unreadable Docker memory: ' + raw)
    value, unit = float(match[1]), match[2]
    factors = {'B': 1 / 1024**2, 'kB': 1000 / 1024**2, 'KB': 1000 / 1024**2,
               'KiB': 1 / 1024, 'MB': 1000**2 / 1024**2, 'MiB': 1,
               'GB': 1000**3 / 1024**2, 'GiB': 1024}
    require(unit in factors, 'unknown Docker memory unit: ' + unit)
    return value * factors[unit]


def resources(path, result):
    intervals = [json.loads(line) for line in path.read_text().splitlines() if line]
    observed = [item for item in intervals if item.get('status') == 'observed']
    require(observed, 'no observed server resource sample for ' + result['run_id'])
    container_samples = [sample for item in observed for sample in item['containers']]
    require(container_samples, 'empty server resource samples')
    begun = result['write_started_epoch_ms'] / 1000
    ended = result['write_finished_epoch_ms'] / 1000
    overlapping = [item for item in observed if item['started_epoch'] <= ended
                   and item['ended_epoch'] >= begun]
    return {'intervals': len(observed), 'container_samples': len(container_samples),
            'request_errors': sum(item.get('status') != 'observed' for item in intervals),
            'intervals_overlapping_write': len(overlapping),
            'peak_cpu_percent_whole_client_run': max(float(sample['CPUPerc'].rstrip('%'))
                                                    for sample in container_samples),
            'peak_memory_mib_whole_client_run': max(memory_mib(sample['MemUsage'])
                                                   for sample in container_samples),
            'scope': 'whole client run including warmup/metadata/scan; Docker sampling windows differ from write window'}


def summarize(values):
    mean = statistics.mean(values)
    return {'median': statistics.median(values), 'min': min(values), 'max': max(values),
            'cv_percent': statistics.pstdev(values) / mean * 100 if mean else 0}


def compare(evidence):
    plan = load(evidence / 'plan.json')
    require([(item['run_id'], item['max_app_in_flight']) for item in plan['order']] == ORDER,
            'planned interleaved order differs')
    baseline = load(evidence / 'environment.json')['fixed']
    status = load(evidence / 'run-statuses.json')
    require([item['run_id'] for item in status] == [item[0] for item in ORDER],
            'actual run order or count differs')
    for entry, (run_id, cap) in zip(status, ORDER):
        require(entry.get('status') == 'executed' and entry.get('max_app_in_flight') == cap,
                'run status or condition differs: ' + run_id)
    runs = []
    raw_histograms = {}
    for run_id, cap in ORDER:
        result = load(evidence / 'results' / ('result-' + run_id + '.json'))
        require(result.get('verified') is True and result.get('status') == 'completed',
                'unverified/excluded result: ' + run_id)
        require(result['run_id'] == run_id and result['max_app_in_flight'] == cap,
                'run identity/condition mismatch')
        require(result['max_in_flight'] == cap, 'compatibility field disagrees with app cap')
        require(result['write_errors'] == 0, 'append errors: ' + run_id)
        total = result['records'] + result['warmup_records']
        for field in ['verified_rows', 'verified_payloads', 'verified_event_ids',
                      'verified_offsets', 'latest_offset']:
            require(result.get(field) == total, field + ': ' + run_id)
        require(result['sequence_sum'] == total * (total - 1) // 2, 'sequence sum mismatch')
        require(result['latency_samples'] == result['records'], 'missing latency samples')
        require(result['write_finished_epoch_ms'] >= result['write_started_epoch_ms'],
                'invalid wall-clock write bounds')
        for phase in ['before', 'after']:
            environment = load(evidence / ('environment-' + phase + '-' + run_id + '.json'))
            require(environment['fixed'] == baseline, 'environment drift: ' + run_id)
            require(all(server['state']['Running'] and not server['state']['OOMKilled']
                        for server in environment['servers'].values()), 'server state unsafe')
        with (evidence / 'results' / ('latencies-' + run_id + '.csv')).open() as handle:
            samples = list(csv.DictReader(handle))
        require(len(samples) == result['records'], 'raw sample count: ' + run_id)
        values = []
        for index, sample in enumerate(samples):
            require(int(sample['sample_index']) == index, 'raw sample index mismatch')
            require(int(sample['sequence_no']) == index + result['warmup_records'],
                    'raw sample sequence mismatch')
            latency = int(sample['append_ack_ns'])
            require(latency > 0, 'nonpositive raw latency')
            values.append(latency / 1_000_000)
        for p in [50, 95, 99, 100]:
            require(math.isclose(result[f'append_ack_latency_p{p}_ms'], percentile(values, p),
                                 rel_tol=1e-10, abs_tol=1e-9), 'raw percentile mismatch')
        require(math.isclose(result['write_records_per_second'],
                             result['records'] / result['write_elapsed_seconds'], rel_tol=1e-10),
                'throughput mismatch')
        raw_histograms[run_id] = [{'lower_inclusive_ms': low,
            'upper_exclusive_ms': None if math.isinf(high) else high,
            'samples': sum(low <= value < high for value in values)}
            for low, high in zip(BINS_MS, BINS_MS[1:])]
        result['resources'] = resources(evidence / ('resources-' + run_id + '.jsonl'), result)
        runs.append(result)
    for run in runs[1:]:
        require(all(run[field] == runs[0][field] for field in FIXED),
                'uncontrolled parameter difference: ' + run['run_id'])
    for field, value in plan['fixed'].items():
        require(runs[0][field] == value, 'result differs from planned fixed parameter: ' + field)
    conditions = {}
    for cap in [1, 64]:
        selected = [run for run in runs if run['max_app_in_flight'] == cap]
        require(len(selected) == 3, 'need three runs per condition')
        conditions[str(cap)] = {'max_app_in_flight': cap, 'runs': [run['run_id'] for run in selected],
            'metrics': {metric: summarize([run[metric] for run in selected]) for metric in METRICS}}
    return {'status': 'comparison-prepared', 'author_review': 'pending',
            'measurement': runs[0]['measurement'], 'single_variable': 'max_app_in_flight',
            'fixed': {field: runs[0][field] for field in FIXED}, 'runs': runs,
            'conditions': conditions, 'latency_bins': raw_histograms,
            'limits': ['Single client, bucket, TabletServer, RF1, local volumes.',
                       '5ms lab batch timeout is shared by both conditions; default is 100ms.',
                       'No externally fixed input rate: closed-loop workload is capped by pending futures.',
                       'CPU/memory samples include whole client run and may miss a short write window.',
                       'No throughput threshold, product comparison, SQL end-to-end latency, or adoption recommendation.']}


def markdown_report(summary):
    lines = ['# E3 single-variable comparison', '', 'Observed repetitions and variation; author interpretation pending.', '',
             '| run | app cap | records/s | p50 ms | p95 ms | p99 ms | resource intervals |',
             '|---|---:|---:|---:|---:|---:|---:|']
    for run in summary['runs']:
        lines.append(f"| {run['run_id']} | {run['max_app_in_flight']} | "
            f"{run['write_records_per_second']:.3f} | {run['append_ack_latency_p50_ms']:.3f} | "
            f"{run['append_ack_latency_p95_ms']:.3f} | {run['append_ack_latency_p99_ms']:.3f} | "
            f"{run['resources']['intervals']} |")
    lines.extend(['', '| app cap | metric | median | minimum | maximum | CV % |',
                  '|---:|---|---:|---:|---:|---:|'])
    for cap, condition in summary['conditions'].items():
        for name, stats in condition['metrics'].items():
            lines.append(f"| {cap} | {name} | {stats['median']:.3f} | {stats['min']:.3f} | "
                         f"{stats['max']:.3f} | {stats['cv_percent']:.2f} |")
    lines.extend(['', 'Resource peaks cover the entire client run, not only measured append.',
                  'Missing write-window resource samples remain missing.',
                  'These local observations do not establish production SLO or capacity.', ''])
    return '\n'.join(lines)


def publish_comparison(evidence):
    # Serialize rechecks in this evidence directory. Clear only derived results.
    directory = os.open(evidence, os.O_RDONLY | os.O_DIRECTORY)
    try:
        fcntl.flock(directory, fcntl.LOCK_EX)
        report = evidence / 'comparison.md'
        summary_file = evidence / 'comparison.json'
        failure = evidence / 'comparison-failure.json'
        for previous in (report, summary_file, failure):
            previous.unlink(missing_ok=True)
        with tempfile.TemporaryDirectory(dir=evidence) as staging:
            pending = Path(staging)
            try:
                summary = compare(evidence)
                report_text = markdown_report(summary)
                (pending / report.name).write_text(report_text)
                (pending / summary_file.name).write_text(json.dumps(summary, indent=2) + '\n')
                (pending / summary_file.name).replace(summary_file)
                (pending / report.name).replace(report)
            except COMPARISON_ERRORS as error:
                report.unlink(missing_ok=True)
                summary_file.unlink(missing_ok=True)
                (pending / failure.name).write_text(
                    json.dumps({'status': 'excluded', 'error': str(error)}, indent=2) + '\n')
                (pending / failure.name).replace(failure)
                raise
        return report_text
    finally:
        os.close(directory)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('evidence', type=Path)
    args = parser.parse_args()
    try:
        print(publish_comparison(args.evidence))
    except COMPARISON_ERRORS as error:
        raise SystemExit(str(error)) from error


if __name__ == '__main__':
    main()
