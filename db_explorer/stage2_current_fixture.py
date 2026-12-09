"""Publish the P1-6 game mart through the offline Stage 2 approval service."""
from contextlib import closing, contextmanager
import json
from pathlib import Path
from time import monotonic, sleep
from types import SimpleNamespace

import psycopg
from psycopg import sql

from db_explorer.source_admin import SourceAdmin
from db_explorer.source_store import SourceStore
from db_explorer.stage2_source import SourceProvenance
from db_explorer.targets import TargetRegistry
from nl_mart.approval import Action, Actor, Status
from nl_mart.local_publication import MartTarget
from nl_mart.offline_adapter import RawResponse, ScriptedAdapter
from nl_mart.slack_user_gate import CurrentPermission, Permission, SlackUserGate
from nl_mart.stage2_filming_gold import provision_stage2_filming_registry
from nl_mart.stage2_filming_gold_binding import bind_stage2_filming_gold
from nl_mart.stage2_publication_binding import PublicationContext, PublicationEnrollment, PublicationSource
from nl_mart.stage2_service import Stage2CreateCard, Stage2Service


ROOT = Path(__file__).resolve().parents[1]
RELATION = 'game_demo.purchases'
MART = 'dm_daily_payment_by_product_type'
CATEGORY = 'product_type'
READER = 'fixture_reader'
WRITER = 'stage2_current_writer'
SOURCE_READER = 'stage2_current_source_reader'

PURCHASES = """
    CREATE ROLE stage2_current_writer LOGIN;
    CREATE ROLE stage2_current_source_reader LOGIN;
    CREATE SCHEMA game_demo;
    CREATE TABLE game_demo.purchases (
        purchase_id integer GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
        purchased_at timestamptz NOT NULL,
        product_type text NOT NULL,
        paid_amount numeric(12,2) NOT NULL,
        payment_status text NOT NULL
    );
    INSERT INTO game_demo.purchases (purchased_at, product_type, paid_amount, payment_status) VALUES
        ('2026-10-31 15:30Z', 'CURRENCY', 400.25, 'COMPLETED'),
        ('2026-11-01 02:00Z', 'CURRENCY', 699.75, 'COMPLETED'),
        ('2026-11-01 03:00Z', 'SKIN', 5500, 'COMPLETED'),
        ('2026-11-02 01:00Z', 'SEASON_PASS', 11000, 'COMPLETED'),
        ('2026-11-03 01:00Z', 'CURRENCY', 2200, 'COMPLETED'),
        ('2026-11-08 01:00Z', 'SKIN', 5500, 'COMPLETED'),
        ('2026-11-09 01:00Z', 'SEASON_PASS', 11000, 'COMPLETED'),
        ('2026-11-10 01:00Z', 'CURRENCY', 11000, 'COMPLETED'),
        ('2026-11-10 02:00Z', 'CURRENCY', 900, 'CANCELLED'),
        ('2026-11-10 03:00Z', 'SKIN', 700, 'PENDING');
    GRANT USAGE ON SCHEMA game_demo TO stage2_current_source_reader;
    GRANT SELECT ON game_demo.purchases TO stage2_current_source_reader;
"""


def load_source(admin, connection):
    def request(action, payload, expected=200):
        status, data = admin('POST', '/api/admin/sources/' + action, 'fixture-admin', 'fixture-session', payload)
        assert status == expected, (action, status, data)
        return data

    probe = request('probe', {'connection': connection})
    discovered = request('discover', {'probeId': probe['probeId']})
    [table] = [item for item in discovered['objects'] if (item['schema'], item['name']) == ('game_demo', 'purchases')]
    draft = {'name': RELATION, 'probeId': probe['probeId'], 'relations': [], 'terms': [],
             'tables': [{'objectId': table['id'], 'mode': 'snapshot', 'keyColumn': 'purchase_id', 'timeColumn': None}]}
    job = request('connect', {**draft, **request('validate', draft)}, expected=202)
    jobs = admin._jobs
    deadline = monotonic() + 20
    while True:
        status, progress = jobs.read_job(job['jobId'])
        assert status == 200, progress
        if progress['status'] not in ('queued', 'running'):
            break
        assert monotonic() < deadline, progress
        sleep(0.05)
    assert progress['status'] == 'succeeded', progress
    [version] = jobs.store.latest()
    provenance = SourceProvenance(version.source_id, version.version, version.config_sha256, table['id'], RELATION)
    _, digest = jobs.read_first_load_receipt(provenance)
    source = PublicationSource(version.source_id, version.version, RELATION, digest)
    return PublicationEnrollment(source, 'gold_' + source.source_id)


@contextmanager
def current_publication(compose, stage, database, explorer_url):
    def connect(user='postgres'):
        return psycopg.connect(host=str(stage / 'pg-socket'), hostaddr='', port=5432, dbname=database,
                               user=user, connect_timeout=5, autocommit=True)

    endpoint = {'engine': 'postgresql', 'host': 'source.fixture.invalid', 'port': 5432,
                'database': database, 'tls': 'disable'}
    targets = TargetRegistry([dict(endpoint, id='purchases', name='Fixture purchases', tab='operational')])
    credentials = dict(endpoint, username=SOURCE_READER, password='fixture-unix-socket')

    def connect_source(target, user, password):
        assert target == targets.resolve('purchases')
        assert (user, password) == (SOURCE_READER, credentials['password'])
        conn = connect(user)
        return SimpleNamespace(connection=conn, close=conn.close)

    store = SourceStore(stage / 'sources.sqlite', stage / 'source.key')
    loads = stage / 'loads'
    loads.mkdir()
    with connect() as operator, closing(SourceAdmin(targets, connect_source, store=store, load_root=loads)) as admin:
        operator.execute(PURCHASES)
        enrollment = load_source(admin, credentials)
        schema = enrollment.gold_target
        target = MartTarget(enrollment.source.source_id, MART)
        registry, mart = sql.Identifier(schema, 'mart_registry'), sql.Identifier(schema, MART)
        operator.execute(sql.SQL('CREATE SCHEMA {}').format(sql.Identifier(schema)))
        provision_stage2_filming_registry(enrollment, connect=connect)
        for script in ('publisher.sql', 'explorer-reader.sql'):
            compose('exec', '-T', 'pg', 'psql', '-X', '-U', 'postgres', '-d', database,
                    '-v', f'gold_schema={schema}', '-v', f'writer_role={WRITER}', '-v', f'reader_role={READER}',
                    payload=(ROOT / 'examples/stage2-filming-registry' / script).read_text())
        with connect(READER) as reader:
            assert reader.execute(sql.SQL('SELECT count(*) FROM {}').format(registry)).fetchone() == (0,)
            assert reader.execute('SELECT to_regclass(%s)', (mart.as_string(),)).fetchone() == (None,)

        def approve():
            design = json.loads((ROOT / 'tests/fixtures/stage2_game_category_replay.json').read_text())['design']
            actor = Actor(channel_id='C123', user_id='U123')
            context = PublicationContext(actor, 'fixture-thread')
            metric = MART + '.total'
            open_gold = bind_stage2_filming_gold(
                enrollment, target=target, metric_id=metric, category_column=CATEGORY,
                connect_read=lambda: connect(READER), connect_write=lambda: connect(WRITER),
            )
            service = Stage2Service(
                jobs=admin._jobs, gate=SlackUserGate(
                    allowed_channels=(actor.channel_id,),
                    read_permission={actor.user_id: CurrentPermission(Permission.QUERY_CREATE, True)}.get,
                    write_usage=lambda event: None,
                ),
                target=target, metric_id=metric, relation=RELATION, gold_schema=schema, explorer_url=explorer_url,
                open_gold=lambda selected: open_gold(selected, target=target, metric_id=metric, category_column=CATEGORY),
                model=ScriptedAdapter([RawResponse(json.dumps(design['response']))]),
                date_column='purchased_at', measure_column='paid_amount', timezone='Asia/Seoul',
                category_column=CATEGORY, filter_column='payment_status', filter_value='COMPLETED',
                send_rows=lambda *_: None, send_presentation=lambda *_: None,
                chart_font=stage / 'unused-chart-font.ttf',
            )
            review = service.start_design(design['request'], context)
            assert review.model_output() == {'status': 'review_required'}, review
            draft = service.follow_design(review.continuation, design['answer'], context)
            assert draft.model_output() == {'status': 'draft_validated'}, draft
            card = service.prepare_create(draft, context)
            assert isinstance(card, Stage2CreateCard), card
            result = service.create(card.token, context, Action.CREATE)
            assert result.status is Status.PUBLISHED, result

            expected = operator.execute("""
                SELECT (purchased_at AT TIME ZONE 'Asia/Seoul')::date AS day, product_type, sum(paid_amount)
                  FROM game_demo.purchases WHERE payment_status = 'COMPLETED'
                 GROUP BY 1, 2 ORDER BY 1, 2
            """).fetchall()
            with connect(READER) as reader:
                [head] = reader.execute(sql.SQL('SELECT * FROM {}').format(registry)).fetchall()
                assert head[:-1] == (MART, MART, 'day', 'category', 'total', '원', RELATION, 1), head
                rows = reader.execute(sql.SQL('SELECT version, day, category, total FROM {} ORDER BY day, category')
                                      .format(mart)).fetchall()
                assert rows == [(1, *row) for row in expected], rows
                assert reader.execute('SELECT pg_get_userbyid(relowner) FROM pg_class WHERE oid = %s::regclass',
                                      (mart.as_string(),)).fetchone() == (WRITER,)
            return [[day.isoformat(), category, format(total, '.2f')] for day, category, total in expected]

        yield target.source_id, approve
