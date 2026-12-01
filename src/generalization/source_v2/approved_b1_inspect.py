"""Connection provider for the owned B1 preserved-sample PostgreSQL sandbox."""

from hashlib import sha256
import json
import os
from pathlib import Path
import stat
import sys

from .inspect_offline import _requirements

APPROVAL_ENV = 'ELP_B1_INSPECT_APPROVAL_FD'
SCHEMA = 'b1 inspect'
ROLE = 'b1_reader'
DATABASE = 'postgres'
SOCKET = '.s.PGSQL.5432'
SAMPLE_LIMIT = 128
CONNECTION = {'kind': 'postgres', 'read_from': 'replica_or_cdc',
              'secret_ref': 'LOCAL_TEST_REFERENCE'}
TABLES = {'access_log "sample"', 'access_log "duplicate"', 'access_log "unconstrained"'}
TYPES = {'event_id': 'text', 'event_ts_utc': 'timestamp with time zone',
         'action': 'text', 'line_no': 'integer'}
_APPROVAL_KEYS = {'version', 'config_sha256', 'socket_dir_fd', 'socket_identity',
                  'postmaster_pid', 'postmaster_start', 'network_identity',
                  'system_identifier', 'database', 'role', 'schema', 'sample_limit'}
# Linux UAPI values, also available on Python builds exposing the seal constants.
_SEALS = 0x000F  # WRITE, GROW, SHRINK and SEAL
_GET_SEALS = 1034
_HBA = b'local postgres b1_reader trust\nlocal postgres fixture_admin trust\n'
_STARTUP_OPTIONS = {
    b'listen_addresses=', b'port=5432', b'unix_socket_directories=/s',
    b'unix_socket_permissions=0700', b'hba_file=/pg/data/pg_hba.conf',
}
_OPTIONAL_STARTUP_OPTIONS = {b'log_connections=receipt', b'shared_buffers=16MB'}

_SESSION = """
SELECT session_user, current_user, current_database(), inet_server_addr() IS NULL,
       (pg_control_system()).system_identifier::text,
       current_setting('transaction_read_only') = 'on',
       current_setting('statement_timeout') = '3s',
       current_setting('lock_timeout') = '1s',
       has_schema_privilege(%s, 'USAGE')
"""

# The dedicated reader cannot assume another role or write persistent objects in
# the isolated cluster. Check database access and user objects before sampling.
_WRITES = """
SELECT rolsuper OR rolcreaterole OR rolcreatedb OR rolreplication OR rolbypassrls
    OR EXISTS (SELECT FROM pg_auth_members WHERE member = r.oid)
    OR EXISTS (
        SELECT FROM pg_database AS d WHERE
            has_database_privilege(d.oid, 'CREATE, TEMP')
            OR (d.datname <> current_database() AND d.datallowconn
                AND has_database_privilege(d.oid, 'CONNECT'))
    )
    OR EXISTS (
        SELECT FROM pg_namespace AS n
        WHERE has_schema_privilege(n.oid, 'CREATE') OR pg_has_role(n.nspowner, 'USAGE')
    )
    OR EXISTS (
        SELECT FROM pg_class AS c JOIN pg_namespace AS n ON n.oid = c.relnamespace
        WHERE n.nspname NOT IN ('pg_catalog', 'information_schema')
          AND CASE WHEN c.relkind = 'S' THEN
              has_sequence_privilege(c.oid, 'USAGE, UPDATE')
              WHEN c.relkind IN ('r', 'p', 'v', 'm', 'f') THEN
              pg_has_role(c.relowner, 'USAGE')
              OR has_table_privilege(c.oid, 'INSERT, UPDATE, DELETE, TRUNCATE, TRIGGER')
              OR has_any_column_privilege(c.oid, 'INSERT, UPDATE')
              ELSE false END
    )
    OR EXISTS (
        SELECT FROM pg_proc AS p JOIN pg_namespace AS n ON n.oid = p.pronamespace
        WHERE (n.nspname NOT IN ('pg_catalog', 'information_schema') OR p.prosecdef)
          AND has_function_privilege(p.oid, 'EXECUTE')
    )
FROM pg_roles AS r WHERE r.rolname = current_user
"""


class ApprovalError(Exception):
    """A required B1 approval or local isolation pin is absent or stale."""


class SessionError(Exception):
    """The bounded connection did not establish the attested read session."""


def _identity(info):
    return [info.st_dev, info.st_ino]


def _unique_object(pairs):
    result = dict(pairs)
    if len(result) != len(pairs):
        raise ApprovalError
    return result


def read_approval():
    """Read the sealed, one-invocation descriptor inherited from the B1 launcher."""
    value = os.environ.get(APPROVAL_ENV)
    if value is None:
        return None
    if sys.platform != 'linux':
        raise ApprovalError
    import fcntl

    try:
        fd = int(value)
        info = os.fstat(fd)
        if (fd < 3 or not stat.S_ISREG(info.st_mode) or info.st_uid != os.getuid()
                or not 0 < info.st_size <= 4096
                or fcntl.fcntl(fd, _GET_SEALS) & _SEALS != _SEALS):
            raise ApprovalError
        approval = json.loads(os.pread(fd, info.st_size, 0), object_pairs_hook=_unique_object)
        if not isinstance(approval, dict) or approval.keys() != _APPROVAL_KEYS:
            raise ApprovalError
        return approval
    except (OSError, ValueError, RecursionError):
        raise ApprovalError from None


def _endpoint(approval):
    """Check the Unix endpoint and the owning postmaster before libpq is called."""
    fd = approval['socket_dir_fd']
    pid = approval['postmaster_pid']
    if type(fd) is not int or fd < 3 or type(pid) is not int or pid < 2:
        raise ApprovalError
    proc = Path(f'/proc/{pid}')
    directory = os.fstat(fd)
    sock = os.stat(SOCKET, dir_fd=fd, follow_symlinks=False)
    network = (proc / 'ns/net').stat()
    start = (proc / 'stat').read_text().rsplit(')', 1)[1].split()[19]
    interfaces = (proc / 'net/dev').read_text().splitlines()[2:]
    if (not stat.S_ISDIR(directory.st_mode) or directory.st_uid != os.getuid()
            or stat.S_IMODE(directory.st_mode) != 0o700
            or not stat.S_ISSOCK(sock.st_mode) or sock.st_uid != os.getuid()
            or stat.S_IMODE(sock.st_mode) != 0o700
            or _identity(sock) != approval['socket_identity']
            or _identity(directory) != _identity((proc / 'root/s').stat())
            or (proc / 'status').stat().st_uid != os.getuid()
            or (proc / 'comm').read_text().strip() != 'postgres'
            or start != approval['postmaster_start']
            or _identity(network) != approval['network_identity']
            or _identity(network) == _identity(Path('/proc/self/ns/net').stat())
            or [line.split(':', 1)[0].strip() for line in interfaces] != ['lo']):
        raise ApprovalError
    argv = (proc / 'cmdline').read_bytes().rstrip(b'\0').split(b'\0')
    options = set(argv[4::2])
    if (argv[1:3] != [b'-D', b'/pg/data']
            or argv[3::2] != [b'-c'] * len(options)
            or not _STARTUP_OPTIONS <= options <= _STARTUP_OPTIONS | _OPTIONAL_STARTUP_OPTIONS):
        raise ApprovalError

    # The listening kernel socket must belong to this exact postmaster.
    sockets = (line.split() for line in (proc / 'net/unix').read_text().splitlines()[1:])
    listeners = {f'socket:[{entry[6]}]' for entry in sockets
                 if len(entry) == 8 and entry[3] == '00010000' and entry[7] == f'/s/{SOCKET}'}
    if not any(os.readlink(entry) in listeners for entry in (proc / 'fd').iterdir()):
        raise ApprovalError

    data = proc / 'root/pg/data'
    with (data / 'global/pg_control').open('rb') as control:
        system_id = str(int.from_bytes(control.read(8), sys.byteorder))
    with (data / 'pg_hba.conf').open('rb') as hba:
        if system_id != approval['system_identifier'] or hba.read(len(_HBA) + 1) != _HBA:
            raise ApprovalError
    return f'/proc/self/fd/{fd}'


def _compatible(_table, role, column, type_name):
    return role == 'event_stream' and TYPES.get(column) == type_name


def inspect_approved(config, raw, approval):
    if (type(approval['version']) is not int or approval['version'] != 1
            or approval['database'] != DATABASE or approval['role'] != ROLE
            or approval['schema'] != SCHEMA or approval['sample_limit'] != SAMPLE_LIMIT
            or approval['config_sha256'] != sha256(raw).hexdigest()
            or not isinstance(approval['system_identifier'], str)
            or not approval['system_identifier'].isascii()
            or not approval['system_identifier'].isdigit()
            or any(key.startswith('PG') for key in os.environ)
            or config['source_id'] != 'nasa_http' or config['connection'] != CONNECTION
            or not config['tables'] or config['tables'].keys() - TABLES
            or any(spec['role'] != 'event_stream' or spec.get('time') != 'event_ts_utc'
                   for spec in config['tables'].values())
            or any(set(spec['columns']) - TYPES.keys() for spec in _requirements(config).values())):
        raise ApprovalError
    try:
        host = _endpoint(approval)
    except (OSError, ValueError, IndexError):
        raise ApprovalError from None

    from psycopg import Error, connect
    from .inspect_postgres import inspect_catalog

    # A fixed placeholder bypasses password-file lookup. require_auth rejects challenges.
    try:
        with connect(host=host, port=5432, dbname=DATABASE, user=ROLE,
                     require_auth='none', password='unused-for-local-trust', connect_timeout=3,
                     options='-c default_transaction_read_only=on -c search_path=pg_catalog '
                             '-c statement_timeout=3000 -c lock_timeout=1000') as db:
            try:
                with db.cursor() as cursor:
                    cursor.execute(_SESSION, (SCHEMA,))
                    expected = (ROLE, ROLE, DATABASE, True, approval['system_identifier'],
                                True, True, True, True)
                    if cursor.fetchone() != expected:
                        raise SessionError
                    cursor.execute(_WRITES)
                    writes = cursor.fetchone()
                    return inspect_catalog(config, cursor, schema=SCHEMA,
                                           type_compatible=_compatible,
                                           account_writes=writes[0] if writes else None,
                                           sample_limit=SAMPLE_LIMIT)
            finally:
                db.rollback()
    except Error:
        raise SessionError from None
