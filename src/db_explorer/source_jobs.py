"""Validate administrator drafts and append source versions with isolated baselines."""

from concurrent.futures import ThreadPoolExecutor
from contextlib import closing
from dataclasses import dataclass
from datetime import datetime, timezone
from hashlib import sha256
import json
from pathlib import Path
from secrets import token_hex, token_urlsafe
from threading import Lock
from time import monotonic

from .source_config import SourceConfigError, compile_source_config
from .source_first_load import _MAX_RELATIONS, CollectionMode, FirstLoadError, SelectedRelation, run_first_load
from .source_probe import probe_postgres
from .source_store import VersionConflict


_CHANGE_FIELDS = {
    'add': {'tables', 'relations', 'terms'},
    'remove': {'objectIds'},
    'change_mode': {'table'},
    'suspend': set(),
    'resume': set(),
}
_MODE_FIELDS = ('mode', 'keyColumn', 'timeColumn')
_FIRST_LOAD_FAILURES = {
    'bronze_count_mismatch', 'bronze_failed', 'bronze_rows_mismatch', 'byte_limit_exceeded',
    'connection_not_idle', 'iceberg_unavailable', 'invalid_limits_or_selection', 'invalid_selection',
    'invalid_source_key', 'progress_failed', 'row_limit_exceeded', 'silver_count_mismatch',
    'silver_failed', 'silver_rows_mismatch', 'source_count_mismatch', 'source_read_failed',
    'source_relation_changed_or_nonlocal', 'target_directory_failed',
}
_COLLECTION_OUTCOMES = """
CREATE TABLE IF NOT EXISTS source_collection_outcomes (
    source_id TEXT NOT NULL,
    version INTEGER NOT NULL,
    verified_at TEXT,
    failure_code TEXT,
    CHECK ((verified_at IS NULL) != (failure_code IS NULL)),
    PRIMARY KEY (source_id, version),
    FOREIGN KEY (source_id, version) REFERENCES source_loads (source_id, version)
)
"""


def read_collection_status(store, version):
    """Read the last verified baseline and the latest attempt for this source version."""
    key = (version.source_id, version.version)
    with closing(store._connect()) as connection:
        connection.execute('BEGIN')
        state = connection.execute(
            'SELECT status FROM source_loads WHERE source_id = ? AND version = ?', key,
        ).fetchone()
        state = state[0] if state else None
        verified_at, failure = None, None
        if connection.execute(
            "SELECT 1 FROM sqlite_master WHERE type = 'table' AND name = 'source_collection_outcomes'",
        ).fetchone():
            latest = connection.execute(
                """SELECT failure_code FROM source_collection_outcomes
                   WHERE source_id = ? AND version <= ? ORDER BY version DESC LIMIT 1""", key,
            ).fetchone()
            failure = latest[0] if latest else None
            verified = connection.execute(
                """SELECT verified_at FROM source_collection_outcomes
                   WHERE source_id = ? AND version <= ? AND verified_at IS NOT NULL
                   ORDER BY version DESC LIMIT 1""", key,
            ).fetchone()
            verified_at = verified[0] if verified else None
    if (failure is not None and failure not in _FIRST_LOAD_FAILURES) or (state == 'failed' and failure is None):
        failure = 'first_load_failed'
    return state, {
        'lastVerifiedCollectionAt': verified_at,
        'collectionFailureCode': failure,
        # A verified baseline completion time provides no ongoing watermark.
        'ongoingCollectionLagSeconds': None,
    }


@dataclass(frozen=True)
class _Validation:
    expires: float
    digest: bytes
    config: dict


def _digest(payload):
    return sha256(json.dumps(payload, sort_keys=True, separators=(',', ':'), allow_nan=False).encode()).digest()


class SourceJobs:
    def __init__(self, admin, store, directory, *, clock=monotonic):
        self.admin, self.store, self.directory = admin, store, Path(directory)
        self._clock = clock
        self._lock = Lock()
        self._tickets = {}
        self._submissions = {}
        self._jobs = {}
        self._closed = False
        self._pool = ThreadPoolExecutor(max_workers=1, thread_name_prefix='source-first-load')

    def close(self):
        with self._lock:
            self._closed = True
            self._tickets.clear()
        self._pool.shutdown(wait=True)

    def read_job(self, job_id):
        with self._lock:
            job = self._jobs.get(job_id)
            if job is None:
                return 404, {'code': 'job_missing'}
            return 200, {key: job[key] for key in ('status', 'percent', 'counts', 'code') if key in job}

    def _collect_old(self, now):
        for key in [key for key, value in self._tickets.items() if value.expires <= now]:
            self._tickets.pop(key)
        for key in [key for key, value in self._jobs.items()
                    if value['status'] in ('succeeded', 'failed') and value['expires'] <= now]:
            self._submissions.pop(self._jobs.pop(key)['submission'])

    def validate(self, payload, token):
        change = 'action' in payload
        try:
            status, config = self._validate_change(payload, token) if change else self._validate_connect(payload, token)
            if status != 200:
                return status, config
            digest = _digest(payload)
        except SourceConfigError as error:
            return 422, {'code': error.code}
        except (TypeError, ValueError):
            return 422, {'code': 'invalid_request'}
        ticket = token_urlsafe(24)
        with self._lock:
            now = self._clock()
            self._collect_old(now)
            if self._closed:
                return 503, {'code': 'not_configured'}
            if len(self._tickets) >= 32:
                return 429, {'code': 'validation_limit'}
            self._tickets[self.admin._owner(token), change, ticket] = _Validation(now + 180, digest, config)
        return 200, {'validationId': ticket}

    def _validate_connect(self, payload, token):
        if payload.keys() != {'name', 'probeId', 'tables', 'relations', 'terms'}:
            return 400, {'code': 'invalid_request'}
        name, tables = payload['name'], payload['tables']
        if (type(name) is not str or not name.strip() or len(name) > 120 or not name.isprintable()
                or type(tables) is not list or not 1 <= len(tables) <= 20
                or any(type(t) is not dict or type(t.get('objectId')) is not str for t in tables)):
            return 400, {'code': 'invalid_request'}
        probe = self.admin._get(payload, token)
        if probe is None:
            return 404, {'code': 'probe_expired'}
        status, inspection = self.admin._inspect(probe, [t['objectId'] for t in tables])
        if status != 200:
            return status, inspection
        return 200, compile_source_config(
            source_id='src_' + token_hex(12), verified_inspect=inspection,
            tables=tables, relations=payload['relations'], terms=payload['terms'],
        )

    def _validate_change(self, payload, token):
        action = payload.get('action')
        if (type(action) is not str or action not in _CHANGE_FIELDS
                or payload.keys() != {'sourceId', 'baseVersion', 'action'} | _CHANGE_FIELDS[action]):
            return 400, {'code': 'invalid_request'}
        status, version = self.admin._source_version(payload)
        if status != 200:
            return status, version
        config = version.config
        retained = {table['objectId']: table for table in config['tables']}
        suspended = config.get('status') == 'suspended'
        if action in ('suspend', 'resume'):
            if suspended == (action == 'suspend'):
                return 422, {'code': 'invalid_state'}
        elif action == 'remove':
            ids = payload['objectIds']
            if type(ids) is not list or not ids or any(type(item) is not str for item in ids):
                return 400, {'code': 'invalid_request'}
            removed = set(ids)
            if len(removed) != len(ids) or not removed <= retained.keys():
                return 422, {'code': 'unknown_table'}
            # Keep only identity metadata for retired tables, not their columns or data.
            config.setdefault('stoppedTables', []).extend(
                {key: table[key] for key in ('objectId', 'schema', 'name')}
                for object_id, table in retained.items() if object_id in removed
            )
            config['tables'] = [table for key, table in retained.items() if key not in removed]
            config['relations'] = [row for row in config['relations']
                                   if all(row[end]['objectId'] not in removed for end in ('from', 'to'))]
            config['terms'] = [row for row in config['terms'] if row['objectId'] not in removed]
        else:
            status, config = self._validate_table_edit(config, retained, payload, version, token)
            if status != 200:
                return status, config
        status, latest = self.admin._source_version(payload)
        return (200, config) if status == 200 else (status, latest)

    def _validate_table_edit(self, config, retained, payload, version, token):
        add = payload['action'] == 'add'
        tables = payload['tables'] if add else [payload['table']]
        if (type(tables) is not list or not 1 <= len(tables) <= 20
                or any(type(table) is not dict or type(table.get('objectId')) is not str for table in tables)
                or (add and any(type(payload[key]) is not list for key in ('relations', 'terms')))):
            return 400, {'code': 'invalid_request'}
        ids = [table['objectId'] for table in tables]
        if add and (retained.keys() & set(ids) or len(retained) + len(ids) > _MAX_RELATIONS):
            return 422, {'code': 'invalid_selection'}
        if not add and ids[0] not in retained:
            return 422, {'code': 'unknown_table'}
        probe = self.admin._retained_probe(version, token)
        status, inspection = self.admin._inspect(probe, ids)
        if status != 200:
            return status, inspection
        compiled = compile_source_config(
            source_id=version.source_id, verified_inspect=inspection, tables=tables,
            relations=payload['relations'] if add else (), terms=payload['terms'] if add else (),
        )
        config['cdcCapability'] = 'supported' if any(row['cdc'] for row in probe.objects) else 'unsupported'
        if add:
            identities = {(table['schema'], table['name']) for table in retained.values()}
            if any((table['schema'], table['name']) in identities for table in compiled['tables']):
                return 422, {'code': 'invalid_selection'}
            if 'stoppedTables' in config:
                config['stoppedTables'] = [table for table in config['stoppedTables'] if table['objectId'] not in ids]
            for key in ('tables', 'relations', 'terms'):
                config[key].extend(compiled[key])
        else:
            updated = compiled['tables'][0]
            saved = retained[ids[0]]
            if any(updated[key] != saved[key] for key in ('schema', 'name')):
                return 422, {'code': 'unknown_table'}
            if all(updated[key] == saved[key] for key in _MODE_FIELDS):
                return 422, {'code': 'invalid_selection'}
            columns = {column['name'] for column in updated['columns']}
            targets = [row[end] for row in config['relations'] for end in ('from', 'to')] + config['terms']
            if any(row['objectId'] == ids[0] and row['column'] is not None and row['column'] not in columns
                   for row in targets):
                return 422, {'code': 'invalid_columns'}
            retained[ids[0]] = updated
            config['tables'] = list(retained.values())
        return 200, config

    def _change_load(self, base, config, request):
        action = request['action']
        old_config = base.config
        previous = self.store.load_state(base.source_id, base.version)
        pending = set()
        if previous != 'active':
            prior_pending = old_config.get('baselinePending')
            pending.update(prior_pending if prior_pending is not None else
                           (table['objectId'] for table in old_config['tables']))
        if action == 'add':
            pending.update(table['objectId'] for table in request['tables'])
        pending_tables = [table for table in config['tables'] if table['objectId'] in pending]
        suspended = action == 'suspend' or (old_config.get('status') == 'suspended' and action != 'resume')
        load_tables = pending_tables if action in ('add', 'resume') and not suspended else []
        if pending_tables:
            config['baselinePending'] = [table['objectId'] for table in pending_tables]
        else:
            config.pop('baselinePending', None)
        config['action'] = action
        config['status'] = ('suspended' if suspended else 'connecting' if load_tables
                            else 'failed' if pending_tables else 'active')
        load_status = None if load_tables or (suspended and pending_tables) else (
            'failed' if pending_tables else 'active'
        )
        return load_tables, load_status

    def start(self, payload, actor, token, *, change=False):
        ticket = payload.get('validationId')
        if type(ticket) is not str or len(ticket) > 100:
            return 400, {'code': 'invalid_request'}
        request = {key: value for key, value in payload.items() if key != 'validationId'}
        try:
            digest = _digest(request)
        except (ValueError, TypeError):
            return 400, {'code': 'invalid_request'}
        submission = (self.admin._owner(token), change, ticket)
        with self._lock:
            now = self._clock()
            self._collect_old(now)
            replay = self._submissions.get(submission)
            if replay is not None and replay[0] == digest:
                return 202, {'jobId': replay[1]}
            snapshot = self._tickets.get(submission)
            if snapshot is None or snapshot.digest != digest:
                return 409, {'code': 'validation_changed'}
            if self._closed:
                return 503, {'code': 'not_configured'}
            active = [job for job in self._jobs.values() if job['status'] in ('queued', 'running')]
            config = snapshot.config.copy()
            credential = {}
            if change:
                status, base = self.admin._source_version(request)
                if status != 200:
                    return status, base
                if any(job['source_id'] == base.source_id for job in active):
                    return 409, {'code': 'source_busy'}
                source_id = base.source_id
                expected_version = base.version
                load_tables, load_status = self._change_load(base, config, request)
                target = self.admin._retained_connection(config)[0] if load_tables else None
            else:
                probe = self.admin._get(request, token)
                if probe is None:
                    return 404, {'code': 'probe_expired'}
                config.update(name=request['name'], action='connect', status='connecting',
                              cdcCapability='supported' if any(row['cdc'] for row in probe.objects) else 'unsupported',
                              target_id=probe.target.id, username=probe.username)
                expected_version, target = 0, probe.target
                source_id = config['source_id']
                load_tables, load_status = config['tables'], None
                credential = {'collection_credential': probe.password}
            if len(self._jobs) >= 64 or (load_tables and len(active) >= 4):
                return 429, {'code': 'job_limit'}
            job = token_urlsafe(24)
            try:
                version = self.store.save(source_id, config, actor=actor, expected_version=expected_version,
                                          load_status=load_status, **credential)
            except VersionConflict:
                return 409, {'code': 'version_conflict'}
            self._jobs[job] = {
                'status': 'queued' if load_tables else 'succeeded', 'percent': 0 if load_tables else 100,
                'expires': now + 3600, 'source_id': version.source_id, 'submission': submission,
            }
            self._submissions[submission] = (digest, job)
            self._tickets.pop(submission)
            if load_tables:
                self._pool.submit(self._run, job, version, target, load_tables)
        # The credential is now persisted as ciphertext; retire its memory lease.
        if not change:
            self.admin.revoke(token)
        return 202, {'jobId': job}

    def _update(self, job, **fields):
        with self._lock:
            self._jobs[job].update(fields)

    def _record_collection(self, version, *, failure=None):
        state = 'failed' if failure else 'active'
        verified_at = None if failure else datetime.now(timezone.utc).isoformat(timespec='milliseconds')
        # Commit telemetry and the load state together without changing the saved config.
        with closing(self.store._connect()) as connection, connection:
            connection.execute('BEGIN IMMEDIATE')
            connection.execute(_COLLECTION_OUTCOMES)
            key = (version.source_id, version.version)
            connection.execute('INSERT INTO source_loads VALUES (?, ?, ?)', (*key, state))
            connection.execute('INSERT INTO source_collection_outcomes VALUES (?, ?, ?, ?)',
                               (*key, verified_at, failure))

    def _run(self, job, version, target, tables):
        self._update(job, status='running', percent=0)
        config = version.config
        try:
            password = self.store.get_collection_credential(version.source_id, version.version)
            with closing(self.admin._connect(target, config['username'], password)) as lease:
                selections = []
                for table in tables:
                    inspected = probe_postgres(lease.connection, table['schema'], table['name'])
                    key = (table['keyColumn'],) if table['keyColumn'] is not None else ()
                    selections.append(SelectedRelation(inspected, key, CollectionMode(table['mode'])))
                phases = {'source_read': 25, 'bronze_written': 50, 'bronze_verified': 70, 'silver_verified': 95}
                result = run_first_load(lease.connection, selections, self.directory / job,
                                        progress=lambda event: self._update(job, percent=phases.get(event.phase, 10)))
            counts = [{'schema': row.schema, 'table': row.table, 'source': row.source_count,
                       'bronze': row.bronze_count, 'silver': row.silver_count} for row in result.relations]
            self._record_collection(version)
            self._update(job, status='succeeded', percent=100, counts=counts)
        except Exception as error:
            code = (error.code if isinstance(error, FirstLoadError) and isinstance(error.code, str)
                    and error.code in _FIRST_LOAD_FAILURES else 'first_load_failed')
            try:
                self._record_collection(version, failure=code)
            finally:
                self._update(job, status='failed', code=code)
