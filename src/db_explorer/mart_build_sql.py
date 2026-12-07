"""Verify SQL evidence at an independently admitted batch mart publication head.

The publisher calls build_sql_receipt with bytes captured by the build and
commits its digest with the publication. The catalog reads that digest and the
head together, then resolves the version's artifacts and calls published_build_sql.
A provider's artifact bytes alone are insufficient to prove execution.
"""

from collections.abc import Callable
from dataclasses import asdict, dataclass, field
from datetime import date
from hashlib import sha256
import json
import re
from typing import Literal

from nl_mart.sql_allowlist import TABLES, _Parser, _TOKEN


_MAX_BYTES = 1024 * 1024
_DAY = re.compile(r"[0-9]{4}-[0-9]{2}-[0-9]{2}")
_AGGREGATE = re.compile(r"\b(?:count|sum|min|max)\s*\(", re.ASCII | re.IGNORECASE)
SqlPair = tuple[bytes | None, bytes | None]
RegenerateSQL = Callable[[bytes, str], SqlPair]


@dataclass(frozen=True)
class PublicationHead:
    """Identity and engine revision from the admitted publication snapshot."""

    connection_id: str
    binding_id: str
    mart_id: str
    published_generation: str
    published_version: str
    operation: str
    adapter_revision: str


@dataclass(frozen=True)
class BuildSqlArtifacts:
    """Versioned execution inputs retained by the publisher.

    full_sql and incremental_sql are the captured query bytes for each scope.
    An incremental publication can lack a captured full build. affected_days
    describes externally applied UTC day scope, when recorded by the build.
    """

    config: bytes
    dialect: Literal["sqlite", "postgresql"]
    refresh_mode: Literal["full", "incremental"]
    full_sql: bytes | None = None
    incremental_sql: bytes | None = None
    cross_sql: bytes | None = None
    affected_days: tuple[str, ...] | None = None


def _digest(raw: bytes) -> str:
    return sha256(raw).hexdigest()


def _artifact_text(raw: bytes) -> str:
    if type(raw) is not bytes or not 0 < len(raw) <= _MAX_BYTES or b"\0" in raw:
        raise ValueError("invalid build artifact")
    value = raw.decode("utf-8")
    if not value.strip():
        raise ValueError("empty build artifact")
    return value


def _valid_day(value: object) -> bool:
    if type(value) is not str or not _DAY.fullmatch(value):
        return False
    try:
        date.fromisoformat(value)
    except ValueError:
        return False
    return True


def build_sql_receipt(head: PublicationHead, artifacts: BuildSqlArtifacts) -> str:
    """Hash exact artifacts and their publication binding for atomic storage.

    Invoke after the build and quality gate using trusted execution inputs and
    only persist the digest in the publication transaction. Regenerated SQL,
    draft approval and standalone validation are insufficient inputs.
    """
    if type(head) is not PublicationHead or type(artifacts) is not BuildSqlArtifacts:
        raise ValueError("invalid publication evidence")
    identity = asdict(head)
    if any(type(value) is not str or not 0 < len(value) <= 256 or not value.isprintable()
           or not value.strip() for value in identity.values()):
        raise ValueError("invalid publication identity")
    if artifacts.dialect not in ("sqlite", "postgresql") or artifacts.refresh_mode not in ("full", "incremental"):
        raise ValueError("invalid build mode or dialect")
    custom = head.operation == "custom"
    incremental = artifacts.refresh_mode == "incremental"
    if incremental != (artifacts.incremental_sql is not None) or (incremental and custom):
        raise ValueError("invalid incremental evidence")
    if (not incremental and artifacts.full_sql is None) or (not custom and artifacts.cross_sql is not None):
        raise ValueError("invalid full build evidence")

    days = artifacts.affected_days
    if days is not None:
        if (not incremental or type(days) is not tuple or len(days) > 4096
                or not all(_valid_day(day) for day in days)
                or days != tuple(sorted(set(days)))):
            raise ValueError("invalid affected days")

    _artifact_text(artifacts.config)
    statement_digests = {}
    for name in ("full_sql", "incremental_sql", "cross_sql"):
        raw = getattr(artifacts, name)
        if raw is not None:
            _artifact_text(raw)
            statement_digests[name] = _digest(raw)
    receipt = {
        "format": "db-explorer/build-sql/1",
        "publication": identity,
        "dialect": artifacts.dialect,
        "refresh_mode": artifacts.refresh_mode,
        "config_sha256": _digest(artifacts.config),
        "statements": statement_digests,
        "affected_days": days,
    }
    return _digest(json.dumps(receipt, sort_keys=True, separators=(",", ":")).encode("utf-8"))


@dataclass
class _Summary:
    sources: list[str] = field(default_factory=list)
    joins: list[dict] = field(default_factory=list)
    conditions: list[dict] = field(default_factory=list)
    group_by: list[dict] = field(default_factory=list)
    measures: list[dict] = field(default_factory=list)

    def source(self, relation):
        if relation not in self.sources:
            self.sources.append(relation)

    def join(self, scope, relation, condition):
        self.joins.append({"scope": scope, "type": "INNER", "relation": relation, "condition": condition})

    def condition(self, scope, expression):
        self.conditions.append({"scope": scope, "expression": expression})

    def group(self, scope, expression):
        self.group_by.append({"scope": scope, "expression": expression})

    def measure(self, scope, name, expression):
        self.measures.append({"scope": scope, "name": name, "expression": expression})


class _CustomSummary(_Parser):
    """Collect clause spans from the same grammar that validates L4 execution."""

    def __init__(self, raw: bytes):
        super().__init__(raw)
        self.text = raw.decode("ascii")
        self.spans = [match.span() for match in _TOKEN.finditer(self.text) if match.lastgroup != "space"]
        self.scope = None
        self.sections = {None: _Summary()}
        self.join_relation = None

    def fragment(self, start):
        return self.text[self.spans[start][0]:self.spans[self.pos - 1][1]]

    def cte(self, base_count):
        self.scope = self.token.value
        self.sections[self.scope] = _Summary()
        result = super().cte(base_count)
        self.scope = None
        return result

    def source(self, scope, sources):
        joining = self.tokens[self.pos - 1].value == "join"
        super().source(scope, sources)
        if joining:
            self.join_relation = sources[-1]

    def expression(self):
        start = self.pos
        super().expression()
        expression = self.fragment(start)
        section = self.sections[self.scope]
        if self.token.value != "as":
            section.group(self.scope, expression)
        elif _AGGREGATE.search(expression):
            section.measure(self.scope, self.tokens[self.pos + 1].value, expression)

    def predicates(self):
        start = self.pos
        clause = self.tokens[start - 1].value
        super().predicates()
        section = self.sections[self.scope]
        if clause == "on":
            section.join(self.scope, self.join_relation, self.fragment(start))
        else:
            section.condition(self.scope, self.fragment(start))

    def summary(self):
        select = self.parse()
        sections = dict(select.ctes)
        summary = _Summary()
        visited = set()

        def include(scope, node):
            if scope in visited:
                return
            visited.add(scope)
            for relation in node.sources:
                if relation in TABLES:
                    summary.source(relation)
                else:
                    include(relation, sections[relation])
            section = self.sections[scope]
            summary.joins.extend(section.joins)
            summary.conditions.extend(section.conditions)
            summary.group_by.extend(section.group_by)
            summary.measures.extend(section.measures)

        include(None, select)
        return asdict(summary)


# The current operator lane supports the bounded B5 models. Match each complete
# statement and extract the relevant spans. A changed model needs a matching
# summarizer before its evidence can be displayed.
_SQLITE_FULL = re.compile(r"""
    \s*(?:--[^\r\n]*[\r\n]+)?\s*
    select\s+(?P<grain>date\("event_ts_utc"\))\s+as\s+"event_day",\s*
    (?P<count>count\(\*\))\s+as\s+"event_count",\s*
    (?P<total>sum\("amount_minor"\))\s+as\s+"amount_minor_sum"\s+
    from\s+(?P<source>temp\."synthetic_aggregate_events")\s+
    group\s+by\s+(?P=grain)\s+order\s+by\s+"event_day"\s*;?\s*
""", re.VERBOSE)

_PG_FULL = re.compile(r"""
    \s*SELECT\s+(?P<grain>\(created_at\s+AT\s+TIME\s+ZONE\s+'UTC'\)::date::text),\s*
    (?P<count>count\(\*\)),\s*(?P<total>sum\(\(payload::jsonb->>'amount_minor'\)::bigint\)::bigint)\s+
    FROM\s+(?P<source>b2\.app_events)\s+GROUP\s+BY\s+1\s+ORDER\s+BY\s+1\s*;?\s*
""", re.VERBOSE)

# dbt may qualify the source with the database and quote relation components.
_PG_SILVER = r'(?:(?:"[a-z_][a-z_0-9]*"|[a-z_][a-z_0-9]*)\.)?(?:silver|"silver")\.'
_PG_INCREMENTAL = re.compile(rf"""
    \s*(?:create\s+table\s+(?:"[a-z_][a-z_0-9]*"\.)?
        (?:"t2_b5_data_convergence"|t2_b5_data_convergence)\.
        (?P<quote>")?daily_(?P<target>[a-z0-9_]{{1,40}})(?(quote)")\s+as\s+)?
    with\s+run\s+as\s*\(\s*
        select\s+run_id,\s*previous_run_id,\s*config_sha256\s+
        from\s+(?P<runs>{_PG_SILVER}(?:b5_data_path_runs|"b5_data_path_runs"))\s+
        where\s+(?P<run_filter>run_id\s*=\s*'(?P<run>[a-z0-9_]{{1,40}})')\s*
    \),\s*events\s+as\s*\(\s*
        select\s+run_id,\s*event_id,\s*\(event_ts_utc\s+at\s+time\s+zone\s+'UTC'\)::date\s+as\s+event_day,\s*amount_minor\s+
        from\s+(?P<events>{_PG_SILVER}(?:events_common|"events_common"))\s+
        where\s+(?P<event_filter>source_id\s*=\s*'rees46'\s+
          and\s+source_table\s*=\s*'b2\.app_events'\s+
          and\s+run_id\s+in\s*\(select\s+run_id\s+from\s+run\s+union\s+all\s+
                                  select\s+previous_run_id\s+from\s+run\))\s*
    \),\s*affected\s+as\s*\(\s*
        select\s+distinct\s+current\.event_day\s+
        from\s+events\s+current\s+join\s+run\s+on\s+(?P<current_join>current\.run_id\s*=\s*run\.run_id)\s+
        where\s+(?P<affected_filter>not\s+exists\s*\(\s*select\s+1\s+from\s+events\s+previous\s+
          where\s+previous\.run_id\s*=\s*run\.previous_run_id\s+and\s+previous\.event_id\s*=\s*current\.event_id\s*\))\s*
    \)\s*
    select\s+e\.event_day,\s*(?P<count>count\(\*\))\s+as\s+event_count,\s*
        (?P<total>sum\(e\.amount_minor\)::bigint)\s+as\s+amount_minor_sum,\s*
        run\.config_sha256,\s*run\.run_id\s+as\s+refresh_run_id\s+
    from\s+run\s+join\s+events\s+e\s+on\s+(?P<events_join>e\.run_id\s*=\s*run\.run_id)\s+
    join\s+affected\s+a\s+on\s+(?P<days_join>a\.event_day\s*=\s*e\.event_day)\s+
    group\s+by\s+(?P<day>e\.event_day),\s*(?P<config>run\.config_sha256),\s*(?P<run_id>run\.run_id)\s*;?\s*
""", re.VERBOSE)


def _operator_summary(text, dialect, *, incremental):
    text = text.strip()
    summary = _Summary()
    if incremental and dialect == "postgresql":
        match = _PG_INCREMENTAL.fullmatch(text)
        if not match or match["target"] not in (None, match["run"]):
            raise ValueError("unsupported incremental statement")
        summary.source(match["runs"])
        summary.source(match["events"])
        for scope, key in (("run", "run_filter"), ("events", "event_filter"), ("affected", "affected_filter")):
            summary.condition(scope, match[key])
        summary.join("affected", "run", match["current_join"])
        summary.join(None, "events", match["events_join"])
        summary.join(None, "affected", match["days_join"])
        for key in ("day", "config", "run_id"):
            summary.group(None, match[key])
    else:
        match = (_SQLITE_FULL if dialect == "sqlite" else _PG_FULL).fullmatch(text)
        if not match:
            raise ValueError("unsupported full build statement")
        summary.source(match["source"])
        summary.group(None, match["grain"])
    sqlite_or_incremental = dialect == "sqlite" or incremental
    summary.measure(None, "event_count" if sqlite_or_incremental else None, match["count"])
    summary.measure(None, "amount_minor_sum" if sqlite_or_incremental else None, match["total"])
    return asdict(summary)


def _statement(raw, dialect, operation, *, incremental=False):
    text = _artifact_text(raw)
    if operation == "custom" and dialect == "sqlite":
        summary = _CustomSummary(raw).summary()
    elif operation == "aggregate":
        summary = _operator_summary(text, dialect, incremental=incremental)
    else:
        raise ValueError("unsupported build SQL")
    return {"status": "ok", "sql": text, "sql_sha256": _digest(raw), "summary": summary}


def _missing(reason):
    return {"status": "missing", "reason": reason}


def b5_incremental_build_sql(evidence, config):
    """Render evidence already verified against the B5 publication transaction."""
    try:
        if _digest(config) != evidence["config_sha256"]:
            return _missing("config_digest_mismatch")
        incremental = _statement(evidence["incremental_sql"], "postgresql", "aggregate", incremental=True)
        incremental["affected_days"] = evidence["affected_days"]
        incremental["dbt_days"] = evidence["dbt_days"]
        config_text = _artifact_text(config)
    except (ValueError, TypeError, KeyError):
        return _missing("sql_summary_unavailable")
    return {**_missing("full_sql_not_recorded"), "kind": "operator", "dialect": "postgresql",
            "refresh_mode": "incremental", "published_generation": evidence["published_generation"],
            "published_version": evidence["published_version"], "config": config_text,
            "full": _missing("full_sql_not_recorded"), "incremental": incremental}


def published_build_sql(
    head: PublicationHead | None,
    *,
    receipt_sha256: str | None = None,
    config_sha256: str | None = None,
    artifacts: BuildSqlArtifacts | None = None,
    approved_sql_sha256: str | None = None,
    regenerate: RegenerateSQL | None = None,
) -> dict:
    """Read a publication while leaving database and filesystem access to callers.

    Supply trusted head, receipt and config digests from the same verified
    publication. For custom, supply the registered approval's SQL digest.
    For operators, regenerate returns (full_sql, incremental_sql) from the
    exact config, adapter revision and independently pinned run inputs, with
    None for scopes absent from the receipt. An incremental-only receipt
    leaves the full query explicitly missing.
    """
    if head is None:
        return _missing("unpublished")
    if receipt_sha256 is None or artifacts is None:
        return _missing("execution_receipt_missing")
    try:
        digest = build_sql_receipt(head, artifacts)
    except (ValueError, TypeError):
        return _missing("invalid_execution_evidence")
    if digest != receipt_sha256:
        return _missing("execution_receipt_mismatch")
    if _digest(artifacts.config) != config_sha256:
        return _missing("config_digest_mismatch")

    custom = head.operation == "custom"
    if custom:
        if _digest(artifacts.full_sql) != approved_sql_sha256:
            return _missing("approved_sql_digest_mismatch")
    else:
        if regenerate is None:
            return _missing("operator_regeneration_missing")
        try:
            regenerated = regenerate(artifacts.config, head.adapter_revision)
        except (ValueError, TypeError, OSError, RuntimeError):
            return _missing("operator_regeneration_failed")
        if (type(regenerated) is not tuple or len(regenerated) != 2
                or not all(value is None or type(value) is bytes for value in regenerated)
                or regenerated != (artifacts.full_sql, artifacts.incremental_sql)):
            return _missing("operator_regeneration_mismatch")

    try:
        full = (_statement(artifacts.full_sql, artifacts.dialect, head.operation)
                if artifacts.full_sql is not None else _missing("full_sql_not_recorded"))
        incremental = None
        if artifacts.incremental_sql is not None:
            incremental = _statement(artifacts.incremental_sql, artifacts.dialect, head.operation, incremental=True)
            incremental["affected_days"] = (list(artifacts.affected_days)
                                            if artifacts.affected_days is not None else None)
        cross = (_statement(artifacts.cross_sql, artifacts.dialect, head.operation)
                 if artifacts.cross_sql is not None else None)
    except ValueError:
        return _missing("sql_summary_unavailable")

    result = {"status": "ok"} if artifacts.full_sql is not None else _missing("full_sql_not_recorded")
    return {**result, "published_generation": head.published_generation,
            "published_version": head.published_version,
            "kind": "approved_sql" if custom else "operator", "dialect": artifacts.dialect,
            "refresh_mode": artifacts.refresh_mode, "config_sha256": config_sha256,
            "full": full, "incremental": incremental, "cross_validation": cross,
            **({"config": _artifact_text(artifacts.config)} if not custom else {})}
