"""Exercise Stage 2 with newly registered PostgreSQL sources and local results."""

from collections import Counter
from contextlib import closing
from dataclasses import asdict, dataclass, replace
from datetime import date, timedelta
from decimal import Decimal
from hashlib import sha256
import json
import sqlite3
from time import monotonic, sleep
from types import SimpleNamespace

import psycopg
import pytest
from psycopg import sql

from db_explorer.source_admin import SourceAdmin
from db_explorer.source_store import SourceStore
from db_explorer.stage2_source import SourceProvenance, resolve_stage2_source
from db_explorer.targets import TargetRegistry
from nl_mart.approval import Action, Actor, Outcome, Status
from nl_mart.data_pipline_design import DesignReview
from nl_mart.local_publication import MartTarget
from nl_mart.offline_adapter import RawResponse, ScriptedAdapter
from nl_mart.slack_user_gate import CurrentPermission, Permission, SlackUserGate
from nl_mart.stage2_gold_store import Stage2GoldStore, create_stage2_gold_store, provision_stage2_gold_store
from nl_mart.stage2_publication_binding import PublicationContext, PublicationEnrollment, PublicationSource
from nl_mart.stage2_query import QueryConfirmation, QueryIntent, QueryStatus, SlackQueryContext
from test_stage2_gold_store import postgres  # noqa: F401 - shared pytest fixture


@dataclass(frozen=True)
class SourceTable:
    schema: str
    table: str
    day: str
    amount: str
    amount_type: str
    mart: str
    values: tuple[tuple[int, str, int | Decimal, str], ...]

    @property
    def relation(self):
        return f"{self.schema}.{self.table}"

    @property
    def columns(self):
        return ("row_id", self.day, self.amount, "private_note")


SOURCES = (
    SourceTable("shipping", "parcel_tally", "dispatched_on", "pieces", "bigint", "daily_dispatches", (
        (901151, "2031-02-10", 8172413901234567890, "private-parcel-harbor"),
        (901152, "2031-02-10", 7931521901234567890, "private-parcel-bridge"),
        (901153, "2031-02-11", -6291571, "private-parcel-depot"),
        (901154, "2031-02-14", 4836171, "private-parcel-airfield"),
    )),
    SourceTable("billing", "credit_ledger", "posted_on", "credit", "numeric(38,9)", "daily_credits", (
        (902261, "2032-03-20", Decimal("730014502317890123.000000007"), "private-credit-north"),
        (902262, "2032-03-20", Decimal("-63004621329.123456789"), "private-credit-west"),
        (902263, "2032-03-21", Decimal("38193244.802409613"), "private-credit-south"),
        (902264, "2032-03-24", Decimal("62590071.246802468"), "private-credit-east"),
    )),
)
ACTOR = Actor("C456", "U123")
CONTEXT = PublicationContext(ACTOR, "1796688000.000001")
QUERY_CONTEXT = SlackQueryContext(ACTOR.user_id, ACTOR.channel_id, CONTEXT.thread_id)
OTHER_THREAD = "1796688000.000002"


@dataclass(frozen=True)
class RegisteredDemo:
    table: SourceTable
    provenance: SourceProvenance
    enrollment: PublicationEnrollment
    target: MartTarget
    metric: str

    def gold_role(self, access):
        return f"{self.enrollment.gold_target}_{access}"


def _create_source(admin, table):
    schema = sql.Identifier(table.schema)
    relation = sql.Identifier(table.schema, table.table)
    admin.execute(sql.SQL("CREATE SCHEMA {}").format(schema))
    admin.execute(sql.SQL("""
        CREATE TABLE {} (row_id bigint PRIMARY KEY, {} date NOT NULL,
                         {} {} NOT NULL, private_note text NOT NULL)
    """).format(relation, sql.Identifier(table.day), sql.Identifier(table.amount), sql.SQL(table.amount_type)))
    with admin.cursor() as cursor:
        cursor.executemany(
            sql.SQL("INSERT INTO {} VALUES (%s, %s, %s, %s)").format(relation), table.values,
        )
    admin.execute(sql.SQL("GRANT USAGE ON SCHEMA {} TO stage2_source_reader").format(schema))
    admin.execute(sql.SQL("GRANT SELECT ON {} TO stage2_source_reader").format(relation))


def _submit_source(source_admin, jobs, connection, table):
    def request(method, action, payload):
        return source_admin(method, f"/api/admin/sources/{action}", "fixture-admin", "fixture-session", payload)

    status, probe = request("POST", "probe", {"connection": connection})
    assert status == 200, probe
    status, discovered = request("POST", "discover", {"probeId": probe["probeId"]})
    assert status == 200, discovered
    (selected,) = [
        obj for obj in discovered["objects"] if (obj["schema"], obj["name"]) == (table.schema, table.table)
    ]
    payload = {
        "name": table.relation,
        "probeId": probe["probeId"],
        "tables": [{"objectId": selected["id"], "mode": "snapshot", "keyColumn": "row_id", "timeColumn": None}],
        "relations": [],
        "terms": [],
    }
    status, validation = request("POST", "validate", payload)
    assert status == 200, validation
    status, submission = request("POST", "connect", {**payload, **validation})
    assert status == 202, submission

    deadline = monotonic() + 20
    while True:
        status, progress = jobs.read_job(submission["jobId"])
        assert status == 200, progress
        if progress["status"] not in ("queued", "running"):
            break
        assert monotonic() < deadline, progress
        sleep(0.02)
    count = len(table.values)
    assert progress == {"status": "succeeded", "percent": 100, "counts": [
        {"schema": table.schema, "table": table.table, "source": count, "bronze": count, "silver": count},
    ]}

    (version,) = [version for version in jobs.store.latest() if version.config["name"] == table.relation]
    assert version.version == 1
    assert jobs.store.load_state(version.source_id, version.version) == "active"
    provenance = SourceProvenance(version.source_id, version.version, version.config_sha256,
                                  selected["id"], table.relation)
    evidence, digest = jobs.read_first_load_receipt(provenance)
    assert evidence.provenance == provenance
    assert evidence.result.directory == jobs.directory / submission["jobId"]
    enrollment = PublicationEnrollment(
        PublicationSource(version.source_id, version.version, table.relation, digest),
        f"gold_{version.source_id}",
    )
    return RegisteredDemo(table, provenance, enrollment, MartTarget(version.source_id, table.mart),
                          f"{table.mart}.total")


def _provision_gold(admin, params, demo):
    schema = sql.Identifier(demo.enrollment.gold_target)
    state, versions, daily = (sql.Identifier(demo.enrollment.gold_target, name)
                              for name in ("stage2_state", "stage2_versions", "stage2_daily"))
    reader, writer = (sql.Identifier(demo.gold_role(access)) for access in ("reader", "writer"))
    for role in (reader, writer):
        admin.execute(sql.SQL("CREATE ROLE {} LOGIN").format(role))
    admin.execute(sql.SQL("CREATE SCHEMA {} AUTHORIZATION stage2_provisioner").format(schema))
    provision_stage2_gold_store(
        demo.enrollment, target=demo.target, metric_id=demo.metric,
        connect=lambda: psycopg.connect(**params, user="stage2_provisioner"),
    )
    admin.execute(sql.SQL("GRANT USAGE ON SCHEMA {} TO {}, {}").format(schema, reader, writer))
    admin.execute(sql.SQL("GRANT SELECT ON {}, {}, {} TO {}").format(state, versions, daily, reader))
    admin.execute(sql.SQL("GRANT SELECT ON {}, {} TO {}").format(state, versions, writer))
    admin.execute(sql.SQL("GRANT INSERT ON {}, {} TO {}").format(versions, daily, writer))
    admin.execute(sql.SQL("GRANT UPDATE (committed_version, registered_version) ON {} TO {}").format(state, writer))


@pytest.fixture(scope="module")
def registered_sources(postgres, tmp_path_factory):
    pytest.importorskip("pyiceberg.catalog.sql")
    admin, params = postgres
    assert admin.execute("SELECT inet_server_addr(), current_setting('listen_addresses')").fetchone() == (None, "")
    admin.execute("CREATE ROLE stage2_source_reader LOGIN")
    admin.execute("ALTER ROLE stage2_source_reader SET default_transaction_read_only = on")
    for table in SOURCES:
        _create_source(admin, table)

    connection = {
        "engine": "postgresql", "host": "stage2-source.invalid", "port": params["port"],
        "database": params["dbname"], "username": "stage2_source_reader",
        "password": "fixture-unix-socket", "tls": "disable",
    }
    target = {key: connection[key] for key in ("engine", "host", "port", "database", "tls")}
    registry = TargetRegistry([dict(target, id="stage2-source", name="Stage 2 source", tab="operational")])
    source_connections = []

    def connect_source(selected, username, password):
        # Keep the real catalog and collection SQL on the disposable Unix socket.
        assert selected == registry.resolve("stage2-source")
        assert (username, password) == (connection["username"], connection["password"])
        source_connections.append(selected.id)
        conn = psycopg.connect(**params, user=username)
        return SimpleNamespace(connection=conn, close=conn.close)

    directory = tmp_path_factory.mktemp("stage2-demo")
    store = SourceStore(directory / "registry.sqlite", directory / "credential.key")
    load_root = directory / "loads"
    load_root.mkdir()
    source_admin = SourceAdmin(registry, connect_source, store=store, load_root=load_root)
    with closing(source_admin):
        jobs = source_admin._jobs
        demos = {table.table: _submit_source(source_admin, jobs, connection, table) for table in SOURCES}
        for demo in demos.values():
            _provision_gold(admin, params, demo)
        yield admin, params, jobs, demos, source_connections


def _assert_first_load(admin, jobs, demo):
    from pyiceberg.catalog.sql import SqlCatalog
    from sqlalchemy.engine import URL

    table = demo.table
    source = resolve_stage2_source(
        jobs.store, source_id=demo.target.source_id, relation=table.relation, load_root=jobs.directory,
        first_load=jobs.read_first_load_evidence,
    )
    assert source.provenance == demo.provenance
    artifacts = source.artifacts
    assert artifacts.silver_table == "relation_1"
    assert sha256(artifacts.silver_database.read_bytes()).hexdigest() == demo.enrollment.source.silver_identity

    with SqlCatalog(
        artifacts.bronze_catalog_name, uri=URL.create("sqlite", database=str(artifacts.bronze_catalog)),
        **{"py-io-impl": "pyiceberg.io.pyarrow.PyArrowFileIO"},
    ) as catalog:
        bronze = catalog.load_table(artifacts.bronze_identifier)
        assert bronze.current_snapshot() is not None
        bronze_rows = sorted((row["row_number"], row["source_key"], row["payload"])
                             for row in bronze.scan().to_arrow().to_pylist())
    with closing(sqlite3.connect(artifacts.silver_database.as_uri() + "?mode=ro", uri=True)) as silver:
        silver_rows = silver.execute(
            "SELECT row_number, source_key, payload FROM relation_1 ORDER BY row_number",
        ).fetchall()
    assert silver_rows == bronze_rows

    rows = []
    for index, (row_number, source_key, payload) in enumerate(bronze_rows, start=1):
        row = json.loads(payload, parse_float=Decimal)
        assert row_number == index
        assert json.loads(source_key) == {"row_id": row["row_id"]}
        rows.append((row["row_id"], date.fromisoformat(row[table.day]), row[table.amount], row["private_note"]))
    selected_columns = sql.SQL(", ").join(map(sql.Identifier, table.columns))
    source_rows = admin.execute(sql.SQL("SELECT {} FROM {}").format(
        selected_columns, sql.Identifier(table.schema, table.table),
    )).fetchall()
    assert len(rows) == len(table.values)
    assert Counter(rows) == Counter(source_rows)
    return artifacts


def _gold_state(admin, demo):
    schema = demo.enrollment.gold_target
    state, versions, daily = [sql.Identifier(schema, name)
                              for name in ("stage2_state", "stage2_versions", "stage2_daily")]
    return (
        admin.execute(sql.SQL("SELECT committed_version, registered_version FROM {}").format(state)).fetchone(),
        admin.execute(sql.SQL("SELECT count(*) FROM {}").format(versions)).fetchone()[0],
        admin.execute(sql.SQL("SELECT count(*) FROM {}").format(daily)).fetchone()[0],
    )


def _source_totals(admin, table):
    day, amount = map(sql.Identifier, (table.day, table.amount))
    return admin.execute(sql.SQL("SELECT {day}, SUM({amount}) FROM {relation} GROUP BY {day} ORDER BY {day}").format(
        day=day, amount=amount, relation=sql.Identifier(table.schema, table.table),
    )).fetchall()


@pytest.mark.parametrize("table_name", [table.table for table in SOURCES])
def test_stage2_demo_registered_source_to_slack(table_name, registered_sources, monkeypatch):
    from nl_mart import stage2_service
    from nl_mart.stage2_service import Stage2CreateCard, Stage2QueryCard, Stage2Service

    admin, params, jobs, demos, source_connections = registered_sources
    demo = demos[table_name]
    other = next(candidate for name, candidate in demos.items() if name != table_name)
    table = demo.table
    artifacts = _assert_first_load(admin, jobs, demo)
    expected = _source_totals(admin, table)
    assert len(expected) == 3
    # The request dates are separate from the source row values.
    start = expected[0][0] - timedelta(days=1)
    end = expected[1][0] + timedelta(days=1)
    intent = QueryIntent(demo.metric, start, end)
    source_connect_count = len(source_connections)

    sent = []
    gold_connections = []
    row_reads = []
    silver_reads = []
    store_read_silver = stage2_service.read_stage2_silver
    store_read_rows = Stage2GoldStore.read_rows

    def read_silver(artifacts, **kwargs):
        silver_reads.append((artifacts, kwargs))
        return store_read_silver(artifacts, **kwargs)

    def read_rows(store, release, start, end):
        row_reads.append((release, start, end))
        return store_read_rows(store, release, start, end)

    monkeypatch.setattr(stage2_service, "read_stage2_silver", read_silver)
    monkeypatch.setattr(Stage2GoldStore, "read_rows", read_rows)

    def connect_gold(candidate, access):
        gold_connections.append((candidate.target, access))
        return psycopg.connect(**params, user=candidate.gold_role(access))

    def open_gold(candidate, enrollment):
        assert enrollment == candidate.enrollment
        return create_stage2_gold_store(
            enrollment, target=candidate.target, metric_id=candidate.metric,
            connect_read=lambda: connect_gold(candidate, "reader"),
            connect_write=lambda: connect_gold(candidate, "writer"),
        )

    def send_rows(context, rows):
        sent.append((context, list(rows)))

    usage = []
    gate = SlackUserGate(
        allowed_channels=(ACTOR.channel_id,),
        read_permission={ACTOR.user_id: CurrentPermission(Permission.QUERY_CREATE, True)}.get,
        write_usage=usage.append,
    )

    def service(candidate, model):
        return Stage2Service(
            jobs=jobs, gate=gate, target=candidate.target, metric_id=candidate.metric,
            relation=candidate.table.relation, date_column=candidate.table.day,
            measure_column=candidate.table.amount, gold_schema=candidate.enrollment.gold_target,
            open_gold=lambda enrollment: open_gold(candidate, enrollment), model=model, send_rows=send_rows,
            explorer_url="https://explorer.fixture.invalid/",
        )

    request = f"Total {table.amount} by {table.day} from {table.relation}"
    query_request = f"Show the daily {table.amount} totals from {start} through {end}"
    model = ScriptedAdapter([
        RawResponse(json.dumps({
            "route": "operator", "interpretation": request, "definitions": {},
            "marts": [{"name": table.mart, "op": "aggregate", "grains": ["day"], "measures": [f"sum_{table.amount}"]}],
        })),
        RawResponse(json.dumps({"metric": demo.metric, "start": start.isoformat(), "end": end.isoformat()})),
    ])
    stage2 = service(demo, model)
    other_service = service(other, ScriptedAdapter([]))

    review = stage2.start_design(request, CONTEXT)
    assert isinstance(review.detail, DesignReview)
    assert review.detail.kind == "examples"
    assert review.model_output() == {"status": "review_required"}
    draft = stage2.follow_design(review.continuation, {"example_calculation": "confirm"}, CONTEXT)
    assert draft.model_output() == {"status": "draft_validated"}
    create_card = stage2.prepare_create(draft, CONTEXT)
    assert isinstance(create_card, Stage2CreateCard)
    assert (create_card.source_id, create_card.source_version, create_card.relation, create_card.gold_schema) == (
        demo.provenance.source_id, demo.provenance.version, table.relation, demo.enrollment.gold_target,
    )
    assert not {"draft_digest", "model_notice"}.intersection(asdict(create_card))
    assert isinstance(other_service.prepare_create(draft, CONTEXT), Outcome)
    assert other_service.create(create_card.token, CONTEXT, Action.CREATE).status == Status.UNAPPROVED
    assert stage2.create(create_card.token, replace(CONTEXT, thread_id=OTHER_THREAD), Action.CREATE).status == (
        Status.UNAPPROVED
    )
    assert gold_connections == silver_reads == row_reads == sent == []
    assert _gold_state(admin, demo) == ((None, None), 0, 0)

    publication = stage2.create(create_card.token, CONTEXT, Action.CREATE)
    assert publication.status == Status.PUBLISHED, publication
    assert stage2.create(create_card.token, CONTEXT, Action.CREATE).status == Status.UNAPPROVED
    assert silver_reads == [(artifacts, dict(
        expected_sha256=demo.enrollment.source.silver_identity,
        expected_source_count=len(table.values), expected_bronze_count=len(table.values),
        expected_silver_count=len(table.values), day_column=table.day, amount_column=table.amount,
    ))]
    assert row_reads == sent == []
    assert _gold_state(admin, demo) == ((1, 1), 1, len(expected))

    store = open_gold(demo, demo.enrollment)
    committed = store.read_committed(demo.target)
    assert committed is not None
    assert store.read_registered(demo.metric) == committed
    published = admin.execute(sql.SQL("SELECT day, total FROM {} WHERE version = %s ORDER BY day").format(
        sql.Identifier(demo.enrollment.gold_target, "stage2_daily"),
    ), (committed.version,)).fetchall()
    assert published == expected

    connections_before_wrong_metric = list(gold_connections)
    assert stage2.prepare_query(replace(intent, metric=other.metric), QUERY_CONTEXT) == QueryStatus.DENIED
    assert gold_connections == connections_before_wrong_metric
    view_card = stage2.start_query(query_request, QUERY_CONTEXT)
    assert isinstance(view_card, Stage2QueryCard)
    assert (view_card.metric, view_card.start, view_card.end) == (demo.metric, start, end)
    assert "model_notice" not in asdict(view_card)
    assert all(access == "reader" for _, access in gold_connections[len(connections_before_wrong_metric):])
    connections_before_invalid_views = list(gold_connections)
    assert other_service.view(view_card.token, QUERY_CONTEXT) == QueryStatus.UNCONFIRMED
    assert stage2.view(view_card.token, replace(QUERY_CONTEXT, thread_id=OTHER_THREAD)) == QueryStatus.UNCONFIRMED
    assert gold_connections == connections_before_invalid_views
    assert row_reads == sent == []

    assert stage2.view(view_card.token, QUERY_CONTEXT) == QueryStatus.SENT
    assert stage2.view(view_card.token, QUERY_CONTEXT) == QueryStatus.UNCONFIRMED
    stale_card = stage2.prepare_query(intent, QUERY_CONTEXT)
    assert isinstance(stale_card, QueryConfirmation)
    admin.execute(sql.SQL("UPDATE {} SET registered_version = NULL").format(
        sql.Identifier(demo.enrollment.gold_target, "stage2_state"),
    ))
    assert stage2.prepare_query(intent, QUERY_CONTEXT) == QueryStatus.UNAVAILABLE
    assert stage2.view(stale_card.token, QUERY_CONTEXT) == QueryStatus.UNAVAILABLE
    assert row_reads == [(committed, start, end)]
    assert sent == [(QUERY_CONTEXT, [{"day": day, "total": total} for day, total in expected[:2]])]
    assert len(source_connections) == source_connect_count
    assert {target for target, _ in gold_connections} == {demo.target}

    assert [json.loads(call.prompt)["request"] for call in model.requests] == [request, query_request]
    payload = json.dumps([asdict(call) for call in model.requests], ensure_ascii=False)
    for registered in SOURCES:
        for row in registered.values:
            for value in row:
                assert str(value) not in payload
    for _, total in expected:
        assert str(total) not in payload
