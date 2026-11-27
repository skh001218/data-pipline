"""Pinned Docker lifecycle for the demo, not an enabled native PG provider."""
import json
import re
import subprocess
from time import monotonic
from typing import Any

from .demo_postgres_once import prepare_demo_once

IMAGE_ID = 'sha256:e754b839f447639b7004895f4d8a4bfcb4e9dbe3a1bc035f27f646562a16fd61'
_LABEL = 'io.elp.demo.run'
_DOCKER = ('/usr/bin/docker', '--host=unix:///var/run/docker.sock')
# Bypass the image entrypoint: no root stage, network listener or external configs.
_BOOT = ('set -eu; umask 077; test "$(id -u):$(id -g)" = "$1"; '
         'initdb -D /var/lib/postgresql/data -U postgres --auth-local=peer --auth-host=reject --no-instructions; '
         'exec postgres -D /var/lib/postgresql/data -c listen_addresses= '
         '-c unix_socket_directories=/var/run/postgresql -c unix_socket_permissions=0700 '
         '-c temp_file_limit=8192 -c max_connections=5')


class DockerRefused(RuntimeError):
    """Fixed reason only: no Docker stderr, environment, or inspect payload."""


def blocked_packet(run_id: str) -> dict[str, object]:
    # No authority is created by metadata, and a Docker lifecycle alone cannot write.
    prepare_demo_once(run_id)
    return dict(run_id=run_id, image_id=IMAGE_ID, execution_enabled=False, provider_bound=False,
                uid_gid_confirmed=False, required_volume_overlay='/var/lib/postgresql',
                blocker='same_session_unix_socket_transport_unbound')


def _ids(passwd: str, group: str) -> tuple[int, int]:
    """Decode approved passwd/group evidence from the effective pinned image fs."""
    users = [line.split(':') for line in passwd.splitlines() if line.startswith('postgres:')]
    groups = [line.split(':') for line in group.splitlines() if line.startswith('postgres:')]
    if (len(users) != 1 or len(groups) != 1 or len(users[0]) != 7 or len(groups[0]) != 4
            or users[0][3] != groups[0][2]
            or any(not re.fullmatch('[1-9][0-9]{0,9}', n) or int(n) >= 2**32 - 1 for n in users[0][2:4])):
        raise DockerRefused('image_pg_identity_unconfirmed')
    return int(users[0][2]), int(users[0][3])


def _tmpfs(ids: tuple[int, int]) -> dict[str, str]:
    uid, gid = ids
    return {path: f'rw,nosuid,nodev,noexec,size={size}m,uid={uid},gid={gid},mode=0700'
            for path, size in (('/var/lib/postgresql', 192), ('/var/run/postgresql', 4), ('/tmp', 8))}


def _create_argv(run_id: str, ids: tuple[int, int]) -> tuple[str, ...]:
    prepare_demo_once(run_id)
    user = f'{ids[0]}:{ids[1]}'
    return ('create', '--pull=never', '--network=none', '--restart=no', '--read-only', '--no-healthcheck',
            '--cap-drop=ALL', '--security-opt=no-new-privileges', '--memory=512m', '--memory-swap=512m',
            '--cpus=1', '--pids-limit=64', '--shm-size=32m', '--log-driver=local',
            '--log-opt=max-size=1m', '--log-opt=max-file=2', f'--user={user}',
            f'--name=elp-demo-{run_id}', f'--label={_LABEL}={run_id}',
            *(f'--tmpfs={path}:{options}' for path, options in _tmpfs(ids).items()),
            '--entrypoint=/bin/sh', IMAGE_ID, '-c', _BOOT, 'elp-demo', user)


def _verify(doc: dict[str, Any], container_id: str, run_id: str, ids: tuple[int, int], state: str) -> None:
    # Inspect the stopped container before start and reject even an automatic anonymous volume.
    try:
        host, config, network = (doc[k] for k in ('HostConfig', 'Config', 'NetworkSettings'))
        tmpfs = _tmpfs(ids)
        valid = (doc['Id'] == container_id and doc['Image'] == IMAGE_ID
                 and doc['Name'] == f'/elp-demo-{run_id}' and doc['State']['Status'] == state
                 and config['User'] == f'{ids[0]}:{ids[1]}' and config['Labels'][_LABEL] == run_id
                 and host['NetworkMode'] == 'none' and not host['PortBindings']
                 and host['PublishAllPorts'] is False and not any((host['Binds'], host['Mounts'], host['VolumesFrom']))
                 and not any((network['Ports'] or {}).values()) and not (set(network['Networks']) - {'none'})
                 and all(not net.get('IPAddress') and not net.get('GlobalIPv6Address') for net in network['Networks'].values())
                 and host['Tmpfs'] == tmpfs
                 and all(m['Type'] == 'tmpfs' and m['Destination'] in tmpfs for m in doc['Mounts'])
                 and host['Privileged'] is False and host['ReadonlyRootfs'] is True
                 and host['RestartPolicy']['Name'] == 'no' and host['CapDrop'] == ['ALL']
                 and host['LogConfig'] == {'Type': 'local', 'Config': {'max-size': '1m', 'max-file': '2'}}
                 and host['SecurityOpt'] in (['no-new-privileges'], ['no-new-privileges=true'])
                 and tuple(host[k] for k in ('Memory','MemorySwap','NanoCpus','PidsLimit','ShmSize'))
                 == (536870912,536870912,1000000000,64,33554432))
    except (KeyError, TypeError, AttributeError):
        valid = False
    if not valid:
        raise DockerRefused('container_scope_unconfirmed')


class _DockerLifecycle:
    """Concrete private CLI operations; a separately authorized caller is not yet wired."""

    def __init__(self, run_id: str):
        self.plan = prepare_demo_once(run_id)
        self.deadline = monotonic() + self.plan.bounds[3]
        self.create_attempted = False
        self.started_id: str | None = None

    def _call(self, *args: str) -> str:
        remaining = min(15.0, self.deadline - monotonic())
        if remaining <= 0:
            raise DockerRefused('docker_deadline')
        try:
            completed = subprocess.run([*_DOCKER, *args], capture_output=True, timeout=remaining,
                                       check=False, env={'PATH': '/usr/bin:/bin', 'LANG': 'C'})
            if completed.returncode == 0:
                return completed.stdout.decode('utf-8', 'strict').strip()
        except (OSError, UnicodeError, subprocess.TimeoutExpired):
            pass
        raise DockerRefused('docker_command_unconfirmed')

    def _inspect(self, container_id: str, ids: tuple[int, int], state: str) -> None:
        if not re.fullmatch('[0-9a-f]{64}', container_id):
            raise DockerRefused('container_scope_unconfirmed')
        try:
            docs = json.loads(self._call('container', 'inspect', container_id))
            if not isinstance(docs, list) or len(docs) != 1:
                raise ValueError
        except ValueError:
            raise DockerRefused('container_scope_unconfirmed') from None
        _verify(docs[0], container_id, self.plan.run_id, ids, state)

    def _create_and_start(self, ids: tuple[int, int]) -> str:
        # Call only after approved image evidence and a consumed one-use claim.
        if self.create_attempted:
            raise DockerRefused('create_already_attempted')
        self.create_attempted = True
        container_id = self._call(*_create_argv(self.plan.run_id, ids))
        self._inspect(container_id, ids, 'created')
        self._call('start', container_id)
        self._inspect(container_id, ids, 'running')
        self.started_id = container_id
        return container_id

    def _remove_after_close(self, container_id: str, ids: tuple[int, int], *, status: str) -> bool:
        # Only a closed and resolved workload may enter this operation. Never use force, prune or names.
        if (container_id != self.started_id
                or status not in {'fixture_match', 'readback_mismatch', 'readback_failed'}):
            raise DockerRefused('resource_recovery_held')
        self._inspect(container_id, ids, 'running')
        # Request graceful shutdown and hold on timeout; never escalate to SIGKILL.
        self._call('kill', '--signal=SIGTERM', container_id)
        self._call('wait', container_id)
        self._inspect(container_id, ids, 'exited')
        self._call('rm', container_id)
        return self._call('container', 'ls', '--all', '--no-trunc', '--filter',
                          f'id={container_id}', '--format', '{{.ID}}') == ''
