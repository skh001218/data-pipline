"""Build a disabled P0 synthetic PostgreSQL run plan. No engine or DB I/O."""
import hashlib
import json
import re


FIXTURE_SHA256 = {
    'cdc.json': 'c825c7566059bbd89fdddff7d65127c05d6b190e33e10a32650b1872025cf900',
    'incremental.json': 'ec884c1db45721945fc39757cdab8cec61bd65220be66e32a517db085ebaddf5',
    'oracle.py': '19af60baa9ea9732f83e3997338dae6bbfc3005fb09a3d7f30e4fabbf63454ae',
}

# The isolated image would use a same-UID Unix socket only. No password, host
# TCP authentication or external input is passed to the bootstrap shell.
_BOOT = ('umask 077; initdb -D "$PGDATA" --username=postgres --auth-local=peer '
         '--auth-host=reject --no-instructions && exec postgres -D "$PGDATA" "$@"')


def prepare(fixtures_dir, run_id, image_id):
    """Verify existing fixture bytes and render a preview for later admission."""
    if not isinstance(run_id, str) or not re.fullmatch(r'[0-9a-f]{32}', run_id):
        raise ValueError('invalid_run_id')
    if not isinstance(image_id, str) or not re.fullmatch(r'sha256:[0-9a-f]{64}', image_id):
        raise ValueError('image_id_not_pinned')
    observed = {}
    fixtures = {}
    for name, expected in FIXTURE_SHA256.items():
        # Read only enough bytes for these small fixture files; reject arbitrary replacements.
        with (fixtures_dir / name).open('rb') as handle:
            data = handle.read(16385)
        digest = hashlib.sha256(data).hexdigest()
        if len(data) > 16384 or digest != expected:
            raise ValueError(f'fixture_pin_mismatch:{name}')
        observed[name] = digest
        if name.endswith('.json'):
            # 해시를 검사한 동일 바이트만 SQL 시나리오에 연결한다.
            fixtures[name] = json.loads(data)

    from .p0_cdc_scenario import build_scenario as build_cdc
    from .p0_incremental_scenario import build_scenario as build_incremental

    label = f'io.elp.p0.run={run_id}'
    # Create preview deliberately has no host mount, port, restart or auto-remove.
    args = ['docker', 'create', '--pull=never', '--network=none', '--restart=no',
            f'--name=elp-p0-{run_id}', f'--label={label}', '--read-only', '--no-healthcheck',
            '--memory=512m', '--memory-swap=512m', '--cpus=1', '--pids-limit=64', '--shm-size=32m',
            '--cap-drop=ALL', '--security-opt=no-new-privileges', '--user=999:999',
            '--tmpfs=/var/lib/postgresql:rw,nosuid,nodev,noexec,size=192m,uid=999,gid=999,mode=0700',
            '--tmpfs=/var/run/postgresql:rw,nosuid,nodev,noexec,size=4m,uid=999,gid=999,mode=0700',
            '--tmpfs=/tmp:rw,nosuid,nodev,noexec,size=8m,uid=999,gid=999,mode=0700',
            '--log-driver=local', '--log-opt=max-size=1m', '--log-opt=max-file=2',
            '--env=PGDATA=/var/lib/postgresql/18/docker', '--entrypoint=/bin/sh', image_id,
            '-c', _BOOT, 'elp-p0-bootstrap', '-c', 'listen_addresses=',
            '-c', 'unix_socket_directories=/var/run/postgresql', '-c', 'wal_level=logical',
            '-c', 'max_replication_slots=1', '-c', 'max_slot_wal_keep_size=32MB',
            '-c', 'max_wal_senders=1', '-c', 'max_connections=8', '-c', 'shared_buffers=32MB',
            '-c', 'statement_timeout=10000', '-c', 'lock_timeout=1000',
            '-c', 'idle_in_transaction_session_timeout=10000', '-c', 'temp_file_limit=16MB']
    return {'authorization': 'not_granted', 'native_status': 'not_run', 'run_id': run_id,
            'run_label': label, 'image_id': image_id, 'image_verified': False,
            'fixture_sha256': observed, 'create_argv_preview': args,
            'scenario_preview': {'cdc': build_cdc(fixtures['cdc.json']),
                                 'incremental': build_incremental(fixtures['incremental.json'])},
            'decoder': None, 'client_deadline_seconds': 120,
            'recovery': {'retry_limit': 0, 'first_failure': 'persist_before_removal',
                         'match': ['new_full_container_id', 'run_label', 'image_id'],
                         'ownership_unknown': 'stop_without_removal',
                         'verify_absent_after_removal': ['container', 'volumes', 'port_bindings'],
                         'scoped_cleanup_only': True}}
