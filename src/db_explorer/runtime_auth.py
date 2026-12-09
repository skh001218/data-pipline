"""Installation-scoped composition of the authentication API and delivery worker."""

from contextlib import contextmanager
import json
import os
from pathlib import Path
from queue import Full, Queue
from secrets import token_bytes
from tempfile import NamedTemporaryFile
from threading import Event, Thread

from db_explorer.admission import Admission
from db_explorer.auth import AuthStore
from db_explorer.catalog_read import build_masks, build_reader
from db_explorer.http_auth import AuthAPI
from db_explorer.mail import build_mailer
from db_explorer.mart_artifacts import MartArtifactProvider, read_mart_artifact
from db_explorer.targets import TargetRegistry


def _secret(state):
    path = state / 'auth.key'
    if not path.exists():
        # Publish a complete installation key without replacing a concurrently created key.
        with NamedTemporaryFile(dir=state) as temporary:
            temporary.write(token_bytes(32))
            temporary.flush()
            os.fsync(temporary.fileno())
            try:
                os.link(temporary.name, path)
            except FileExistsError:
                pass
    fd = os.open(path, os.O_RDONLY | os.O_NOFOLLOW)
    with os.fdopen(fd, 'rb') as handle:
        stats = os.fstat(handle.fileno())
        secret = handle.read(33)
    if len(secret) != 32 or stats.st_mode & 0o077 or stats.st_uid != os.geteuid():
        raise ValueError('invalid authentication key permissions or length')
    return secret


@contextmanager
def mail_queue(store, mailer):
    pending = Queue(maxsize=32)

    def send():
        while (item := pending.get()) is not None:
            email, code = item
            try:
                if store.can_deliver_code(email, code):
                    mailer.send_code(email, code)
            except Exception:
                store.delivery_failed(email, code)
            finally:
                del email, code, item
                pending.task_done()
        pending.task_done()

    worker = Thread(target=send, name='otp-mail', daemon=True)
    worker.start()
    try:
        # Registration status is never exposed through provider latency or errors.
        yield lambda email, code: pending.put_nowait((email, code))
    finally:
        # Production stops can leave in-memory challenges undelivered; those expire normally.
        try:
            pending.put(None, timeout=1)
        except Full:
            pass
        worker.join(timeout=2)


def _unique_fields(pairs):
    fields = dict(pairs)
    if len(fields) != len(pairs):
        raise ValueError('duplicate installation configuration field')
    return fields


def _retail_targets(registry, configured):
    if (type(configured) is not list or len(configured) > 256 or
            any(type(key) is not str for key in configured) or len(set(configured)) != len(configured)):
        raise ValueError('invalid Retail mart connection list')
    targets = frozenset(registry.resolve(key) for key in configured)
    if any(target.tab != 'mart' or target.engine != 'postgresql' for target in targets):
        raise ValueError('Retail mart connection must be a PostgreSQL mart')
    return targets


def _country_bindings(registry, configured, artifact_root):
    if type(configured) is not list or len(configured) > 256:
        raise ValueError('invalid Country mart bindings')
    if not configured:
        return {}
    from db_explorer.country_mart_catalog import CountryInstallationReceipt

    result = {}
    required = {'connection', 'version', 'ref', 'checksum'}
    for row in configured:
        if type(row) is not dict or not required <= row.keys() <= required | {'lineage_artifact', 'sql_artifact'}:
            raise ValueError('invalid Country mart binding fields')
        target = registry.resolve(row['connection'])
        if target in result or target.tab != 'mart' or target.engine != 'postgresql':
            raise ValueError('Country binding requires a unique PostgreSQL mart connection')
        version, ref, checksum = row['version'], row['ref'], row['checksum']
        if (type(version) is not int or version <= 0
                or ref != f'postgres:gold_retail_slack.country_daily_sales:v{version}'
                or type(checksum) is not str or len(checksum) != 64
                or any(char not in '0123456789abcdef' for char in checksum)):
            raise ValueError('invalid Country publication identity')
        comparison = None
        for field in ('lineage_artifact', 'sql_artifact'):
            if field in row and artifact_root is None:
                raise ValueError('Country artifacts require an installation mount')
        raw = read_mart_artifact(artifact_root, row['lineage_artifact']) if 'lineage_artifact' in row else None
        if raw is not None:
            try:
                comparison = json.loads(raw, object_pairs_hook=_unique_fields)
            except (UnicodeDecodeError, ValueError):
                # Invalid evidence must not look like an authenticated raw/Silver bound cut.
                comparison = {}
            if not isinstance(comparison, dict):
                comparison = {}
        sql_bytes = read_mart_artifact(artifact_root, row['sql_artifact']) if 'sql_artifact' in row else None
        result[target] = (CountryInstallationReceipt(version=version, ref=ref, checksum=checksum,
                                                     comparison=comparison), sql_bytes)
    return result


def _query_options(registry, configured, configured_masks):
    """Only explicitly enabled, bounded mart targets may reach their adapter."""
    if (type(configured) is not list or len(configured) > 256 or
            any(type(key) is not str for key in configured) or len(set(configured)) != len(configured)):
        raise ValueError('invalid query connection list')
    if not configured:
        return {}
    permitted = frozenset(registry.resolve(key) for key in configured)
    if any(target.tab != 'mart' or
           not (target.engine == 'postgresql' or target.engine == 'clickhouse' and target.database == 'rt')
           for target in permitted):
        raise ValueError('query connection must be a PostgreSQL mart or a registered realtime mart')
    from db_explorer.mart_catalog import B5_SERVING_RELATION, REALTIME_MARTS

    masks = build_masks(registry, configured_masks)

    def run(target, handle, statement):
        if target.engine == 'clickhouse':
            from db_explorer.query_clickhouse import run_query as run_realtime_query

            return run_realtime_query(handle, statement, masks=masks.get(target.id, {}))
        # The adapter independently proves the pinned mart and bound columns at execution.
        from db_explorer.query_postgres import run_query

        result = run_query(handle.connection, statement, masks=masks.get(target.id, {}))
        # Exact bigint values must survive browser JSON parsing and CSV export.
        result['rows'] = [[str(cell) if type(cell) is int and abs(cell) > 9_007_199_254_740_991 else cell
                           for cell in row] for row in result['rows']]
        return result

    def relations(target):
        if target not in permitted:
            return []
        names = [name.split('.', 1) for name in REALTIME_MARTS] if target.engine == 'clickhouse' else [B5_SERVING_RELATION]
        return [{'schema': schema, 'name': name} for schema, name in names]

    return {'query_runner': run, 'query_targets': permitted.__contains__, 'query_relations': relations}


@contextmanager
def configured_auth(config_path, state_path, *, connector=None, mail_relay=None, require_mail_relay=False,
                    artifact_root=None, ddl_root=None, slack_directory=None, collection_connector=None,
                    owned_transport=None, pins_path=None):
    if config_path is None:
        yield AuthAPI()
        return
    with Path(config_path).open('rb') as handle:
        content = handle.read(65_537)
    if len(content) > 65_536:
        raise ValueError('installation configuration too large')
    config = json.loads(content, object_pairs_hook=_unique_fields)
    owned_config = config.get('user_connections')
    if 'user_connections' in config and type(owned_config) is not dict:
        raise ValueError('user_connections must be an object')
    registry = TargetRegistry(config.get('connections', []))
    bindings = config.get('mart_artifacts', [])
    if bindings != [] and artifact_root is None:
        raise ValueError('mart artifacts require an installation mount')
    provider = MartArtifactProvider(registry, artifact_root, bindings) if artifact_root is not None else None
    definitions = config.get('table_ddl_history', [])
    if definitions != [] and ddl_root is None:
        raise ValueError('table DDL history requires an installation mount')
    history = None
    if ddl_root is not None:
        from db_explorer.ddl_history import DDLHistoryProvider

        history = DDLHistoryProvider(registry, ddl_root, definitions)
    mask_rules = config.get('masks', [])
    retail_targets = _retail_targets(registry, config.get('retail_mart_connections', []))
    country_bindings = _country_bindings(registry, config.get('country_mart_connections', []), artifact_root)
    if set(country_bindings).intersection(retail_targets):
        raise ValueError('Country and Retail archive catalogs require distinct connection IDs')
    query_options = _query_options(registry, config.get('query_connections', []), mask_rules)
    if query_options and any(query_options['query_targets'](target) for target in retail_targets.union(country_bindings)):
        raise ValueError('Retail mart connections cannot enable the SQL query pane')
    mail = config.get('mail')
    if not mail:
        yield AuthAPI()
        return
    approved_users = config.get('approved_user_emails')
    if ((isinstance(mail, dict) and mail.get('provider') == 'resend') or 'approved_user_emails' in config):
        if type(approved_users) is not list:
            raise ValueError('An explicit approved_user_emails list is required')
    if not state_path:
        raise ValueError('configured authentication requires a state directory')
    state = Path(state_path)
    if not state.is_dir() or state.stat().st_uid != os.geteuid() or state.stat().st_mode & 0o077:
        raise ValueError('authentication must use a private installation state directory')
    store = AuthStore(state / 'auth.sqlite3', admin_email=config['admin_email'], secret=_secret(state),
                      approved_user_emails=approved_users)
    slack_users = None
    slack_email_users = None
    email_registry = config.get('slack_email_registry', False)
    if type(email_registry) is not bool or (email_registry and 'slack_workspace_id' not in config):
        raise ValueError('Slack email registration requires an explicit workspace')
    if 'slack_workspace_id' in config:
        from db_explorer.slack_registry import SlackRegistry
        from db_explorer.slack_users_api import SlackUsersAPI

        shared = SlackRegistry(state / 'slack-users.sqlite3', workspace_id=config['slack_workspace_id'],
                               directory=slack_directory)
        if email_registry:
            from db_explorer.slack_email_users_api import SlackEmailUsersAPI

            slack_email_users = SlackEmailUsersAPI(shared)
        else:
            slack_users = SlackUsersAPI(shared)
    mailer = build_mailer(mail, relay_socket=mail_relay, require_relay=require_mail_relay)
    with mail_queue(store, mailer) as enqueue:
        source_admin = None
        user_connections = None
        wizard_enabled = owned_config is None and config.get('source_wizard') is True
        if owned_config is not None:
            from db_explorer.user_connection_store import UserConnectionStore
            from db_explorer.user_connections import UserConnections

            if connector is None or collection_connector is None or owned_transport is None:
                raise ValueError('user connection mode requires the isolated database relays')
            installed_ids = owned_config.get('installed_destinations', [])
            if (type(installed_ids) is not list or any(type(value) is not str for value in installed_ids)
                    or len(set(installed_ids)) != len(installed_ids)):
                raise ValueError('invalid user connection destination list')
            fixed = {}
            if installed_ids:
                if not pins_path:
                    raise ValueError('installed user destinations require the egress pin manifest')
                with Path(pins_path).open('rb') as handle:
                    raw_pins = handle.read(65_537)
                if len(raw_pins) > 65_536:
                    raise ValueError('egress pin manifest is too large')
                pins = json.loads(raw_pins, object_pairs_hook=_unique_fields)
                fixed = {identifier: pins[f'db-{identifier}'] for identifier in installed_ids}
            owned_store = UserConnectionStore(state / 'user-connections.sqlite3', state / 'user-connections.key')
            user_connections = UserConnections(owned_store, registry, fixed, collection_connector, owned_transport)
        # Wizard-enabled installations must not silently fall back to the
        # unscoped legacy registry when collection is not configured.
        current_scope = (lambda: {}) if wizard_enabled else None
        if wizard_enabled and connector is not None and collection_connector is not None:
            from db_explorer.source_admin import SourceAdmin
            from db_explorer.source_store import SourceStore

            version_store = SourceStore(state / 'sources.sqlite3', state / 'sources.key')
            load_root = state / 'source-loads'
            load_root.mkdir(mode=0o700, exist_ok=True)
            if load_root.is_symlink() or load_root.stat().st_uid != os.geteuid() or load_root.stat().st_mode & 0o077:
                raise ValueError('source loads require a private directory')
            source_admin = SourceAdmin(registry, collection_connector, store=version_store, load_root=load_root)
            current_scope = version_store.operational_scope
        reader = build_reader(registry, mask_rules, provider, ddl_history=history, current_scope=current_scope,
                              retail_targets=retail_targets, country_bindings=country_bindings,
                              stage2_enabled=user_connections is not None)
        admission = (Admission(store, registry, connector, reader, current_scope=current_scope,
                               user_connections=user_connections, **query_options)
                     if connector is not None else None)
        admin_connections = registry.admin_connections() if user_connections is None else ()
        api = AuthAPI(store, enqueue, admin_connections, admission, slack_users=slack_users,
                      source_admin=source_admin, user_connections_enabled=user_connections is not None,
                      slack_email_users=slack_email_users)
        if admission is None:
            # Until deployment provides a verified egress transport, do not dial databases.
            yield api
            return
        stop = Event()

        def expire_leases():
            while not stop.wait(5):
                admission.reap()
                if source_admin is not None:
                    source_admin.reap()

        reaper = Thread(target=expire_leases, name='db-leases', daemon=True)
        reaper.start()
        try:
            yield api
        finally:
            stop.set()
            reaper.join(timeout=2)
            if source_admin is not None:
                source_admin.close()
            admission.leases.close()
