"""Synthetic Slack ingress boundary for explicitly selected source metadata."""

from dataclasses import dataclass
import re
import sqlite3
from urllib.parse import urlsplit


_IDENTIFIER = re.compile(r'[a-z_][a-z0-9_]{0,62}', re.ASCII)
_REFERENCE_PART = r'(?:[a-z_][a-z0-9_]*|"(?:[^"]|"")+")'
_DOTTED = re.compile(rf'(?<![\w.]){_REFERENCE_PART}(?:\s*\.\s*{_REFERENCE_PART})+(?![\w.])',
                     re.IGNORECASE | re.ASCII)
_ADDRESS_OR_SECRET = re.compile(
    r'\b(?:postgres(?:ql)?|mysql|mariadb|mssql|sqlserver|clickhouse|rediss?|mongodb(?:\+srv)?|jdbc)\s*:'
    r'|\b(?:password|passwd|pwd|dsn|host|hostname|port|dbname|username|user|server|'
    r'database[_ -]?url|connection[_ -]?string)[\s\"\']*[:=]'
    r'|(?:비밀번호|암호|접속\s*정보|DB\s*주소)\s*[:=：＝]'
    r'|\b(?:\d{1,3}\.){3}\d{1,3}\b|\[[0-9a-f:]+\]:\d+'
    r'|\b[a-z0-9_-]+(?:\.[a-z0-9_-]+)*:\d{2,5}\b|\blocalhost\b'
    r'|\bhttps?://[^\s/<>]+(?:@|:\d)|\b[^\s:@<>]+:[^\s@<>]+@[^\s<>]+', re.IGNORECASE,
)


@dataclass(frozen=True)
class ConnectedSource:
    source_id: str
    connection_name: str
    tables: tuple[tuple[str, tuple[str, ...]], ...]
    version: int

    def callback_context(self):
        return {'source_id': self.source_id, 'connection_name': self.connection_name,
                'tables': dict(self.tables), 'metrics': ()}


@dataclass(frozen=True)
class ScopeDecision:
    message: str
    link: str | None = None


def connected_snapshot(store, source_id):
    """Project the current successfully loaded SourceStore version's metadata."""
    try:
        version = store.get(source_id)
        if version is None or version.source_id != source_id:
            return None
        config = version.config
        if config['status'] not in ('active', 'connecting'):
            return None
        if store.load_state(source_id, version.version) != 'active':
            return None
        name = config['name']
        if not isinstance(name, str) or not name.strip() or not name.isprintable() or _ADDRESS_OR_SECRET.search(name):
            return None
        tables = _project_tables(config['tables'])
        # The two store lookups use separate reads. Confirm the version is
        # still current after checking its load state and projecting metadata.
        if store.get(source_id) != version:
            return None
    except (AttributeError, KeyError, OSError, TypeError, ValueError, sqlite3.Error):
        return None
    return ConnectedSource(source_id, name, tables, version.version)


def _project_tables(configured_tables):
    if not isinstance(configured_tables, list):
        raise ValueError('invalid table metadata')
    projected = {}
    for table in configured_tables:
        schema, name = table['schema'], table['name']
        columns = table['columns']
        if not isinstance(columns, list):
            raise ValueError('invalid column metadata')
        names = tuple(column['name'] for column in columns)
        if any(not isinstance(column, str) for column in names) or len(names) != len(set(names)):
            raise ValueError('invalid column names')
        # The structured selector grammar cannot refer safely to quoted or
        # case-sensitive identifiers. Do not normalize them into another table.
        if _IDENTIFIER.fullmatch(schema) and _IDENTIFIER.fullmatch(name):
            relation = f'{schema}.{name}'
            if relation in projected:
                raise ValueError('duplicate table metadata')
            projected[relation] = tuple(column for column in names if _IDENTIFIER.fullmatch(column))
    return tuple((relation, columns) for relation, columns in projected.items() if columns)


def authorize_source(text, *, source_id, relations, metrics, snapshot, explorer_url):
    """Resolve verified selectors before calling preparation or execution.

    Ingress must supply structured selectors covering every requested object.
    Pass no selectors for free text without a complete authoritative binding.
    The returned data includes no raw request text or connection credentials.
    """
    scope = _authorize(text, source_id=source_id, relations=relations, metrics=metrics,
                       snapshot=snapshot, explorer_url=explorer_url)
    return scope if isinstance(scope, ScopeDecision) else scope.callback_context()


def _authorize(text, *, source_id, relations, metrics, snapshot, explorer_url):
    # Slack wraps URLs in angle brackets; scan both displayed and raw forms.
    if not isinstance(text, str) or len(text) > 8192 or _ADDRESS_OR_SECRET.search(text):
        return ScopeDecision('Slack에서는 접속 정보를 다루지 않아요')
    url = urlsplit(explorer_url)
    if url.scheme != 'https' or not url.hostname or url.username or url.password or url.query or url.fragment:
        raise ValueError('invalid configured explorer link')
    denied = ScopeDecision('아직 연결되지 않은 데이터예요. DB 탐색 화면의 소스 연결에서 관리자에게 연결을 요청해 주세요', explorer_url)
    if not isinstance(source_id, str) or not _IDENTIFIER.fullmatch(source_id):
        return denied
    # Mart registration is independent of SourceStore. The wizard has no
    # verified link from a current source version to a metric registration
    # and its complete input relations.
    if not isinstance(relations, (tuple, list)) or not isinstance(metrics, (tuple, list)) or metrics:
        return denied
    if not relations or any(not isinstance(item, str) for item in relations):
        return denied
    # A qualified reference in the message must agree with the selected tables.
    if not set(_DOTTED.findall(text)) <= set(relations):
        return denied
    try:
        source = snapshot(source_id)
        if not isinstance(source, ConnectedSource) or source.source_id != source_id:
            return denied
        tables = dict(source.tables)
        if not set(relations) <= tables.keys():
            return denied
        selected = tuple((relation, tables[relation]) for relation in dict.fromkeys(relations))
    except Exception:
        # The ingress reply never includes lookup diagnostics or request text.
        return denied
    return ConnectedSource(source.source_id, source.connection_name, selected, source.version)


def dispatch_scoped_request(text, *, source_id, relations, metrics, snapshot, explorer_url, prepare, execute):
    """Connect preflight to work callbacks without retaining denied messages."""
    if isinstance(relations, (tuple, list)):
        relations = tuple(relations)
    if isinstance(metrics, (tuple, list)):
        metrics = tuple(metrics)
    scope = dict(source_id=source_id, relations=relations, metrics=metrics, snapshot=snapshot,
                 explorer_url=explorer_url)
    initial = _authorize(text, **scope)
    if isinstance(initial, ScopeDecision):
        return initial
    prepared = prepare(text, initial.callback_context())
    # Wizard mutations can stop a source or remove an object while the model
    # prepares a request. Never execute against a stale projection.
    current = _authorize(text, **scope)
    if isinstance(current, ScopeDecision):
        return current
    if current != initial:
        return ScopeDecision('연결된 데이터가 변경되었어요. 다시 요청해 주세요', explorer_url)
    return execute(prepared, current.callback_context())
