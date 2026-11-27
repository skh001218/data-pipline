"""Double Docker command IO; never contact a daemon or PostgreSQL."""
import json
import subprocess

import pytest

from generalization import demo_postgres_docker as docker

from generalization.demo_postgres_docker import (
    IMAGE_ID, DockerRefused, _create_argv, _ids, _verify, blocked_packet,
)
from test_demo_postgres_catalog import RUN

CID = 'a' * 64
PASSWD = 'postgres:x:123:456::/var/lib/postgresql:/bin/sh\n'
GROUP = 'postgres:x:456:\n'


def observation():
    # Independent expected daemon observations, rather than echoing generated arguments.
    mounts = {
        '/var/lib/postgresql': 'rw,nosuid,nodev,noexec,size=192m,uid=123,gid=456,mode=0700',
        '/var/run/postgresql': 'rw,nosuid,nodev,noexec,size=4m,uid=123,gid=456,mode=0700',
        '/tmp': 'rw,nosuid,nodev,noexec,size=8m,uid=123,gid=456,mode=0700',
    }
    return dict(Id=CID, Image=IMAGE_ID, Name=f'/elp-demo-{RUN}', Mounts=[],
                State={'Status': 'created'}, NetworkSettings={'Ports': {}, 'Networks': {}},
                Config={'User': '123:456', 'Labels': {'io.elp.demo.run': RUN}, 'ExposedPorts': {'5432/tcp': {}}},
                HostConfig=dict(NetworkMode='none', PortBindings={}, PublishAllPorts=False, Binds=None,
                                Mounts=None, VolumesFrom=None, Tmpfs=mounts, Privileged=False, ReadonlyRootfs=True,
                                RestartPolicy={'Name': 'no'}, Memory=536870912, MemorySwap=536870912,
                                NanoCpus=1000000000, PidsLimit=64, ShmSize=33554432, CapDrop=['ALL'],
                                SecurityOpt=['no-new-privileges'],
                                LogConfig={'Type':'local', 'Config':{'max-size':'1m', 'max-file':'2'}}))


def test_create_pins_image_uid_and_parent_volume_before_start():
    packet = blocked_packet(RUN)
    assert packet['execution_enabled'] is False and packet['provider_bound'] is False
    ids = _ids(PASSWD, GROUP)
    args = _create_argv(RUN, ids)
    assert ('--pull=never' in args and '--network=none' in args and '--user=123:456' in args)
    assert any(arg.startswith('--tmpfs=/var/lib/postgresql:') for arg in args)
    assert not any(arg in ('--privileged', '--publish', '-p', '-v', '--mount', '--rm') for arg in args)
    assert args.count(IMAGE_ID) == 1 and args[-1] == '123:456'
    _verify(observation(), CID, RUN, ids, 'created')


def test_wrong_uid_auto_volume_or_resource_identity_is_refused():
    for passwd, group in [('', GROUP), (PASSWD.replace('123', '0'), GROUP), (PASSWD, GROUP*2)]:
        with pytest.raises(DockerRefused, match='^image_pg_identity_unconfirmed$'):
            _ids(passwd, group)
    ids = _ids(PASSWD, GROUP)
    for field, value in [('Id', 'b'*64), ('Mounts', [{'Type': 'volume', 'Destination': '/var/lib/postgresql'}])]:
        seen = observation()
        seen[field] = value
        with pytest.raises(DockerRefused, match='^container_scope_unconfirmed$'):
            _verify(seen, CID, RUN, ids, 'created')


def test_real_cli_methods_double_only_verify_admission_hold_and_absence(monkeypatch):
    calls = []
    state = 'created'
    auto_volume = True

    def fake_run(argv, **kwargs):
        nonlocal state
        args = tuple(argv[2:])
        calls.append(args)
        assert tuple(argv[:2]) == ('/usr/bin/docker', '--host=unix:///var/run/docker.sock')
        assert 0 < kwargs['timeout'] <= 15 and kwargs['env'] == {'PATH': '/usr/bin:/bin', 'LANG': 'C'}
        output = ''
        if args[0] == 'create':
            state = 'created'
            output = CID
        elif args[:2] == ('container', 'inspect'):
            assert args[2:] == (CID,)
            info = observation()
            info['State'] = {'Status': state}
            if auto_volume:
                info['Mounts'] = [{'Type':'volume', 'Destination':'/var/lib/postgresql'}]
            output = json.dumps([info])
        elif args[0] == 'start':
            assert args == ('start', CID)
            state = 'running'
        elif args[0] == 'kill':
            assert args == ('kill', '--signal=SIGTERM', CID)
            state = 'exited'
        elif args[0] in {'wait', 'rm'}:
            assert args[1:] == (CID,) and state == 'exited'
        else:
            assert args == ('container', 'ls', '--all', '--no-trunc', '--filter', f'id={CID}', '--format', '{{.ID}}')
        return subprocess.CompletedProcess(argv, 0, output.encode(), b'')

    monkeypatch.setattr(docker.subprocess, 'run', fake_run)
    ids = _ids(PASSWD, GROUP)
    blocked = docker._DockerLifecycle(RUN)
    with pytest.raises(DockerRefused, match='container_scope_unconfirmed'):
        blocked._create_and_start(ids)
    assert len(calls) == 2  # An anonymous volume is refused before start.
    with pytest.raises(DockerRefused, match='create_already_attempted'):
        blocked._create_and_start(ids)
    assert len(calls) == 2

    auto_volume = False
    lifecycle = docker._DockerLifecycle(RUN)
    assert lifecycle._create_and_start(ids) == CID
    before = len(calls)
    with pytest.raises(DockerRefused, match='resource_recovery_held'):
        lifecycle._remove_after_close(CID, ids, status='load_commit_unknown')
    assert len(calls) == before
    assert lifecycle._remove_after_close(CID, ids, status='fixture_match') is True
    assert [args[0] for args in calls[before:]] == ['container', 'kill', 'wait', 'container', 'rm', 'container']
