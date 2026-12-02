#!/usr/bin/env python3
"""Read-only fixed environment capture; no server or table mutation."""
import argparse
from datetime import datetime, timezone
import hashlib
import json
import platform
from pathlib import Path
import subprocess

ROOT = Path(__file__).resolve().parent
COMPOSE = ['docker', 'compose', '-f', str(ROOT / 'docker-compose.yml')]


def utc():
    return datetime.now(timezone.utc).isoformat()


def output(argv, timeout=20):
    return subprocess.run(argv, check=True, text=True, capture_output=True,
                          timeout=timeout).stdout.strip()


def capture():
    info = json.loads(output(['docker', 'info', '--format',
        '{"cpus":{{.NCPU}},"memory_bytes":{{.MemTotal}},'
        '"storage_driver":{{json .Driver}},"docker_root":{{json .DockerRootDir}},'
        '"os":{{json .OperatingSystem}},"arch":{{json .Architecture}},'
        '"kernel":{{json .KernelVersion}}}']))
    config = output(COMPOSE + ['config'])
    images = {}
    for tag in ['apache/fluss:1.0.0', 'zookeeper:3.9.2',
                'apache-fluss-book/load-comparison:1.0.0-java17']:
        image = json.loads(output(['docker', 'image', 'inspect', tag]))[0]
        images[tag] = {'id': image['Id'], 'repo_digests': image.get('RepoDigests', [])}
    servers = {}
    for service in ['coordinator-server', 'tablet-server']:
        identifier = output(COMPOSE + ['ps', '-q', service])
        if not identifier:
            raise RuntimeError(service + ' is not running')
        server = json.loads(output(['docker', 'inspect', identifier]))[0]
        servers[service] = {'container_id': server['Id'], 'image_id': server['Image'],
            'state': server['State'], 'restart_count': server['RestartCount'],
            'resource_limits': {key: server['HostConfig'].get(key) for key in
                                ['Memory', 'MemorySwap', 'NanoCpus', 'CpuPeriod', 'CpuQuota']},
            'mounts': sorted(
                [{key: mount.get(key) for key in ['Type', 'Name', 'Destination']}
                 for mount in server['Mounts']],
                key=lambda mount: (mount.get('Destination') or '',
                                   mount.get('Name') or '', mount.get('Type') or ''))}
    storage = {}
    for name, argv in {
        'tablet_data_kib': COMPOSE + ['exec', '-T', 'tablet-server', 'du', '-sk', '/tmp/fluss/data'],
        'tablet_filesystem': COMPOSE + ['exec', '-T', 'tablet-server', 'df', '-Pk', '/tmp/fluss/data'],
    }.items():
        try:
            storage[name] = {'status': 'observed', 'raw': output(argv)}
        except (OSError, subprocess.SubprocessError) as error:
            storage[name] = {'status': 'missing', 'error': str(error)}
    fixed = {'host_os': platform.system(), 'host_arch': platform.machine(),
             'docker': info, 'compose_sha256': hashlib.sha256(config.encode()).hexdigest(),
             'images': images,
             'servers': {name: {key: value[key] for key in
                               ['container_id', 'image_id', 'restart_count', 'resource_limits', 'mounts']}
                         | {'started_at': value['state']['StartedAt']}
                         for name, value in servers.items()}}
    return {'captured_utc': utc(), 'fixed': fixed, 'servers': servers, 'storage': storage,
            'docker_version': output(['docker', 'version', '--format', '{{.Server.Version}}']),
            'compose_version': output(['docker', 'compose', 'version', '--short']),
            'background_workload_note': 'Other host/VM processes are uncontrolled; run one lab at a time.'}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--output', type=Path, required=True)
    args = parser.parse_args()
    if not args.output.is_absolute() or args.output.exists():
        parser.error('--output must be a new absolute path')
    args.output.parent.mkdir(parents=True, exist_ok=True)
    args.output.write_text(json.dumps(capture(), indent=2) + '\n')


if __name__ == '__main__':
    main()
