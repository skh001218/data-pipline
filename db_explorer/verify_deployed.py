"""Prove the Compose admission path with disposable PostgreSQL and a private TLS SMTP sink."""
import ast
from concurrent.futures import ThreadPoolExecutor, TimeoutError as FutureTimeout
from datetime import datetime
from decimal import Decimal
from hashlib import sha256
import http.cookiejar
from ipaddress import ip_address, ip_network
import json
import os
from pathlib import Path
import re
from secrets import token_hex
import socketserver
import ssl
import subprocess
import sys
from tempfile import TemporaryDirectory
import time
import urllib.error
import urllib.request
from uuid import uuid4


ROOT = Path(__file__).resolve().parent.parent
ADMIN = 'admin@fixture.test'
READER = 'reader@fixture.test'
OTHER_READER = 'other-reader@fixture.test'
APPROVED_SQL = 'SELECT count(*) AS items FROM public.items;\n'
ORIGINAL_DDL = 'CREATE TABLE public.items (id integer PRIMARY KEY, private_note text);\r\n'
CHANGED_DDL = (
    'ALTER TABLE public.items ADD COLUMN label text;\n',
    'ALTER TABLE public.items ADD CONSTRAINT fixture_id_positive CHECK (id > 0);\n',
)
COUNTRY_VIEW = 'gold_retail_slack.country_daily_sales'
COUNTRY_TYPES = {
    'business_date': 'date', 'country': 'text', 'lines': 'bigint', 'cancel_lines': 'bigint',
    'net_amount': 'numeric', 'cancel_amount': 'numeric', 'normal_orders': 'bigint',
    'sales_excluding_cancellations': 'numeric',
}
COUNTRY_FILTER = "Fixture O'Brien %_"
COUNTRY_MASKED_VALUE = '987654321.25'
STAGE2_DATABASE = 'stage2_fixture'
STAGE2_SOURCE = 'src_000000000000000000000001'
STAGE2_SCHEMA = 'gold_' + STAGE2_SOURCE
STAGE2_MART = 'dm_daily_payment'
STAGE2_METRIC = STAGE2_MART + '.total'
STAGE2_CATEGORY_MART = 'dm_daily_payment_by_product_type'
STAGE2_CATEGORY_METRIC = STAGE2_CATEGORY_MART + '.total'
STAGE2_CATEGORY_COLUMN = 'product_type'
STAGE2_RELATION = 'game_demo.purchases'
STAGE2_SOURCE_STAMP = json.dumps((1, STAGE2_RELATION, 'file:///fixture/private/synthetic-game-silver-v1'))
STAGE2_ROWS = [['2026-11-01', '19.75'], ['2026-11-02', '100.00'], ['2026-11-03', '0.25']]
# Fixed aggregates from the game handoff, independent of the synthetic purchase events below.
STAGE2_CATEGORY_ROWS = [
    ['2026-11-01', 'CURRENCY', '1100.00'],
    ['2026-11-01', 'SKIN', '5500.00'],
    ['2026-11-02', 'SEASON_PASS', '11000.00'],
    ['2026-11-03', 'CURRENCY', '2200.00'],
    ['2026-11-08', 'SKIN', '5500.00'],
    ['2026-11-09', 'SEASON_PASS', '11000.00'],
    ['2026-11-10', 'CURRENCY', '11000.00'],
]

STAGE2_CURRENT_DATABASE = 'stage2_current_fixture'
STAGE2_CURRENT_WRITER = 'stage2_current_writer'


def ctl_schema():
    tree = ast.parse((ROOT / 'src/generalization/b5_batch_ctl.py').read_text())
    return next(ast.literal_eval(node.value) for node in tree.body if isinstance(node, ast.Assign)
                and any(isinstance(target, ast.Name) and target.id == 'CTL_DDL' for target in node.targets))


def b5_fixture_rows():
    model = (ROOT / 'src/generalization/b5_batch_runtime_config.json').read_bytes()
    context = {'dag_id': 'batch_refresh', 'run_id': 'fixture', 'input_version': 'fixture',
               'start': '2026-12-01T00:00:00+00:00', 'end': '2026-12-02T00:00:00+00:00'}
    canonical = lambda obj: json.dumps(obj, sort_keys=True, separators=(',', ':'))
    generation = sha256(canonical(context).encode()).hexdigest()
    run = 'fixture_run'
    # The deployment fixture tests the read boundary, not dbt's write path.
    # test_b5_build_sql_capture verifies the latter with real dbt invocations.
    template = (ROOT / 'dbt/b5_data_path/models/daily_event_totals.sql').read_text()
    _, start, body = template.partition('\nwith run as')
    statement = (start + body).replace("{{ source('silver', 'b5_data_path_runs') }}", 'silver.b5_data_path_runs').replace(
        "{{ source('silver', 'events_common') }}", 'silver.events_common').replace('{{ run_id }}', run)
    digest = sha256(statement.encode()).hexdigest()
    days = ['2026-12-02']
    evidence = {'format': 'b5/dbt-build-sql/1', 'sql': statement, 'sql_sha256': digest,
                'recompiled_sql_sha256': digest, 'dbt_invocation_id': 'fixture-run',
                'dbt_compile_invocation_id': 'fixture-compile', 'dbt_project_sha256': 'fixture',
                'dbt_version': 'fixture', 'silver_run': run, 'affected_days': days, 'dbt_days': days}
    silver = canonical({'context': context, 'stage': 'refresh_silver', 'parent': 'bronze',
                        'payload': {'silver_run': run}})
    gold = canonical({'context': context, 'stage': 'refresh_gold', 'parent': 'impact',
                      'payload': {'silver_run': run, 'dbt_verified': True, 'build_sql': evidence, 'days': days}})
    head = sha256(gold.encode()).hexdigest()
    quality = canonical({'context': context, 'stage': 'check_quality', 'parent': head,
                         'payload': {'candidate_ref': head, 'passed': True}})
    silver_ref, quality_ref = (sha256(item.encode()).hexdigest() for item in (silver, quality))
    publish = canonical({'context': context, 'stage': 'publish', 'parent': quality_ref,
                         'payload': {'version': head, 'build_sql_sha256': sha256(canonical(evidence).encode()).hexdigest()}})
    publish_ref = sha256(publish.encode()).hexdigest()
    return f"""
       INSERT INTO b5_fixture.refresh_stage (ref,stage,body) VALUES
         ('bronze',NULL,NULL),('{head}','refresh_gold',$proof${gold}$proof$),
         ('{publish_ref}','publish',$proof${publish}$proof$),
         ('{silver_ref}','refresh_silver','{silver}'),('{quality_ref}','check_quality','{quality}');
       INSERT INTO silver.b5_data_path_runs (run_id) VALUES ('{run}');
       CREATE TABLE b5_fixture.gold (event_day date PRIMARY KEY, event_count bigint, amount_minor_sum bigint);
       INSERT INTO b5_fixture.gold VALUES ('2026-12-01',42,1400),('2026-12-02',56,1500);
       CREATE TABLE b5_fixture.refresh_head (singleton integer PRIMARY KEY, version text);
       INSERT INTO b5_fixture.refresh_head VALUES (1,'{head}');
       INSERT INTO ctl.source_registry
       (binding_id, source_id, source_table, system_identifier, source_config_sha256, model_config_sha256, input_version)
       VALUES ('b5-binding','rees46','b2.app_events','fixture','','{sha256(model).hexdigest()}','fixture');
       INSERT INTO ctl.capture_run
       (binding_id,generation,bronze_ref,base_head,bronze_head,overlap_seconds,baseline_rows,added_rows)
       VALUES ('b5-binding','{generation}','bronze','{{}}','{{}}',900,0,2);
       INSERT INTO ctl.refresh_run (binding_id,generation,silver_run,silver_ref,candidate_ref,quality_ref,
                                    quality_passed,publish_ref,published_at,affected_days)
       VALUES ('b5-binding','{generation}','{run}','{silver_ref}','{head}','{quality_ref}',true,
               '{publish_ref}','2026-12-02T01:00:00Z',$days${canonical(days)}$days$);
       INSERT INTO ctl.mart_registry (binding_id,mart_id,operation,adapter_revision,published_generation,published_version)
       VALUES ('b5-binding','daily_event_totals','aggregate','v21.6/b5-backend-80afe22588e0-runtime-1','{generation}','{head}');
       GRANT USAGE ON SCHEMA b5_fixture TO fixture_reader;
       GRANT SELECT ON ALL TABLES IN SCHEMA b5_fixture TO fixture_reader;
    """, head, statement


class SMTP(socketserver.StreamRequestHandler):
    def handle(self):
        def reply(value):
            self.wfile.write(value + b'\r\n')
        reply(b'220 private test sink')
        while line := self.rfile.readline(16384):
            command = line.split(maxsplit=1)[0].upper()
            if command == b'DATA':
                reply(b'354 end with dot')
                body = bytearray()
                while (row := self.rfile.readline(16384)) not in (b'', b'.\r\n'):
                    body.extend(row)
                    if len(body) > 16384:
                        return
                match = re.search(rb'(?<![0-9])[0-9]{6}(?![0-9])', body)
                if match is None:
                    reply(b'554 no fixture code')
                    return
                for address in (ADMIN, READER, OTHER_READER):
                    if ('To: ' + address).encode() in body:
                        Path('/capture', address).write_bytes(match[0])
                reply(b'250 captured locally')
            elif command == b'QUIT':
                reply(b'221 bye')
                return
            elif command in (b'EHLO', b'HELO', b'MAIL', b'RCPT', b'RSET'):
                reply(b'250 okay')
            else:
                reply(b'500 unsupported')


def serve_sink():
    tls = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
    tls.load_cert_chain('/fixture/cert.pem', '/fixture/key.pem')
    with socketserver.ThreadingTCPServer(('0.0.0.0', 4465), SMTP) as server:
        server.socket = tls.wrap_socket(server.socket, server_side=True, do_handshake_on_connect=False)
        server.serve_forever()


def retry(action):
    for _ in range(50):
        try:
            return action()
        except (OSError, subprocess.CalledProcessError):
            time.sleep(0.3)
    raise RuntimeError('fixture readiness timed out')


def fixture_certificate(stage, *names):
    cert, key = stage / 'cert.pem', stage / 'key.pem'
    subprocess.run(['openssl', 'req', '-x509', '-newkey', 'rsa:2048', '-nodes', '-days', '1',
                    '-subj', '/CN=' + names[0].split(':', 1)[1], '-addext', 'subjectAltName=' + ','.join(names),
                    '-keyout', str(key), '-out', str(cert)], check=True, capture_output=True)
    key.chmod(0o444)  # Only the fixture-specific read-only mounts can traverse this private directory.
    return cert, key


def tls_fixture(stage, *hosts):
    cert, key = fixture_certificate(stage, 'DNS:localhost', 'IP:127.0.0.1', 'DNS:sink',
                                    *(f'DNS:{host}' for host in hosts))
    stage.joinpath('mail').mkdir(mode=0o755)
    stage.joinpath('capture').mkdir(mode=0o700)
    return cert, key


def https_fixture_client(url, cert):
    context = ssl.create_default_context(cafile=str(cert))
    def client():
        jar = http.cookiejar.CookieJar()
        opener = urllib.request.build_opener(urllib.request.HTTPSHandler(context=context),
                                              urllib.request.HTTPCookieProcessor(jar))
        def request(path, body=None, csrf=''):
            request = urllib.request.Request(url + path, None if body is None else json.dumps(body).encode(),
                                             headers={'Content-Type': 'application/json', 'X-CSRF-Token': csrf})
            try:
                response = opener.open(request, timeout=14)
            except urllib.error.HTTPError as error:
                response = error
            with response:
                return response.status, json.load(response)
        return request, jar

    return client


def login_fixture_user(stage, request, email):
    csrf = request('/api/session')[1]['csrf']
    assert request('/api/auth/request', {'email': email}, csrf)[0] == 202
    # Read only the in-memory-equivalent private fixture capture; never print codes.
    code = retry(lambda: stage.joinpath('capture', email).read_text())
    status, value = request('/api/auth/verify', {'email': email, 'code': code}, csrf)
    assert status == 200
    return value['csrf']


def check_owned_subnet(subnet):
    network_ids = subprocess.check_output(['docker', 'network', 'ls', '-q'], text=True).split()
    networks = json.loads(subprocess.check_output(['docker', 'network', 'inspect', *network_ids], text=True))
    candidate = ip_network(subnet)
    for network in networks:
        for config in network['IPAM']['Config'] or ():
            if config.get('Subnet') and candidate.overlaps(ip_network(config['Subnet'])):
                raise RuntimeError(f'Fixture subnet {subnet} overlaps Docker network {network["Name"]}; no fixture started')
    print(f'PASS Docker subnet preflight {subnet}: no overlap with existing networks', flush=True)


def postgres_fixture(directory, address, *, logical=False):
    return {'image': 'postgres:18.7', 'pull_policy': 'never',
            'environment': {'POSTGRES_PASSWORD': token_hex(24)},
            'networks': {'databases': {'ipv4_address': address}}, 'volumes': [f'{directory}:/fixture:ro'],
            'command': ['sh', '-ec', 'install -o postgres -m 600 /fixture/key.pem /tmp/key.pem; '
                        'install -o postgres -m 644 /fixture/cert.pem /tmp/cert.pem; '
                        'exec docker-entrypoint.sh postgres -c ssl=on -c ssl_cert_file=/tmp/cert.pem -c ssl_key_file=/tmp/key.pem'
                        + (' -c wal_level=logical' if logical else '')]}


def country_oracle(compose):
    def query(sql):
        return compose('exec', '-T', 'pg', 'psql', '-U', 'postgres', '-At', '-v', 'ON_ERROR_STOP=1',
                       payload=sql).stdout.strip()

    version, count = map(int, query(f'''
        SELECT version, (SELECT count(*) FROM {COUNTRY_VIEW})
          FROM gold_retail_slack.country_daily_head WHERE singleton;
    ''').split('|'))
    assert (version, count) == (1, 3237)
    assert query(f'SELECT count(*) FROM {COUNTRY_VIEW} WHERE cancel_amount = {COUNTRY_MASKED_VALUE}') == str(count)
    columns = dict(line.split('|') for line in query('''
        SELECT column_name, data_type FROM information_schema.columns
         WHERE table_schema = 'gold_retail_slack' AND table_name = 'country_daily_sales'
         ORDER BY ordinal_position;
    ''').splitlines())
    assert list(columns.items()) == list(COUNTRY_TYPES.items())

    def rows(*, where='', order='business_date, country COLLATE "C"', limit=20):
        # Query the serving view directly. The casts mirror the HTTPS JSON types for dates and numerics.
        result = query(f'''
            SELECT coalesce(json_agg(page), '[]') FROM (
                SELECT business_date, country, lines, cancel_lines, net_amount::text,
                       NULL AS cancel_amount, normal_orders, sales_excluding_cancellations::text
                  FROM {COUNTRY_VIEW} AS serving {where} ORDER BY {order} LIMIT {limit}
            ) AS page;
        ''')
        return json.loads(result)

    first = rows(limit=200)
    descending = rows(order='serving.net_amount DESC, business_date, country COLLATE "C"')
    filtered = rows(where=f'WHERE country = $country${COUNTRY_FILTER}$country$')
    assert len(first) == 200 and len(descending) == 20 and len(filtered) == 3
    assert descending[0]['net_amount'] == '3236.25'
    assert first[0] == {'business_date': '2020-01-01', 'country': 'Fixture A', 'lines': 10,
                        'cancel_lines': 1, 'net_amount': '0.25', 'cancel_amount': None,
                        'normal_orders': 9, 'sales_excluding_cancellations': '0.75'}
    return {'version': version, 'count': count, 'columns': list(columns), 'first': first,
            'descending': descending, 'filtered': filtered, 'filter': COUNTRY_FILTER,
            'masked_value': COUNTRY_MASKED_VALUE}


def stage2_pg(compose, statement, *, database=STAGE2_DATABASE):
    return compose('exec', '-T', 'pg', 'psql', '-X', '-U', 'postgres', '-d', database,
                   '-qAt', '-v', 'ON_ERROR_STOP=1', payload=statement).stdout.strip()


def provision_stage2_fixture(compose):
    schema = STAGE2_SCHEMA
    owner = schema + '_owner'
    stage2_pg(compose, f'CREATE DATABASE {STAGE2_DATABASE};', database='postgres')
    stage2_pg(compose, f"""
        BEGIN;
        CREATE ROLE {owner} NOLOGIN;
        CREATE ROLE stage2_fixture_writer NOLOGIN;
        CREATE SCHEMA {schema} AUTHORIZATION {owner};
        SET LOCAL ROLE {owner};
        -- Scalar daily totals contract from provision_stage2_gold_store.
        CREATE TABLE {schema}.stage2_versions (
            version bigint PRIMARY KEY CHECK (version > 0),
            ref text NOT NULL UNIQUE,
            checksum text NOT NULL,
            idempotency_key text NOT NULL UNIQUE,
            source_stamp text NOT NULL
        );
        CREATE TABLE {schema}.stage2_daily (
            version bigint NOT NULL REFERENCES {schema}.stage2_versions (version),
            day date NOT NULL,
            total numeric NOT NULL,
            PRIMARY KEY (version, day)
        );
        CREATE TABLE {schema}.stage2_state (
            singleton boolean PRIMARY KEY DEFAULT TRUE CHECK (singleton),
            source_id text NOT NULL,
            mart_name text NOT NULL,
            metric_id text NOT NULL,
            committed_version bigint REFERENCES {schema}.stage2_versions (version),
            registered_version bigint REFERENCES {schema}.stage2_versions (version)
        );
        INSERT INTO {schema}.stage2_state (source_id, mart_name, metric_id)
        VALUES ('{STAGE2_SOURCE}', '{STAGE2_MART}', '{STAGE2_METRIC}');
        -- Category totals use their own state, release history and rows in the same owned schema.
        CREATE TABLE {schema}.stage2_category_versions (
            version bigint PRIMARY KEY CHECK (version > 0),
            ref text NOT NULL UNIQUE,
            checksum text NOT NULL,
            idempotency_key text NOT NULL UNIQUE,
            source_stamp text NOT NULL,
            data_as_of timestamptz CHECK (pg_catalog.isfinite(data_as_of)),
            category_policy_sha256 text COLLATE pg_catalog."C" CHECK (category_policy_sha256 ~ '^[0-9a-f]{{64}}$')
        );
        CREATE TABLE {schema}.stage2_category_daily (
            version bigint NOT NULL REFERENCES {schema}.stage2_category_versions (version),
            day date NOT NULL,
            category text COLLATE pg_catalog."C" NOT NULL CHECK (
                char_length(category) BETWEEN 1 AND 100
                AND category = btrim(category) AND category !~ '[[:cntrl:]]'
            ),
            total numeric NOT NULL CHECK (total > '-Infinity'::numeric AND total < 'Infinity'::numeric),
            PRIMARY KEY (version, day, category)
        );
        CREATE TABLE {schema}.stage2_category_state (
            singleton boolean PRIMARY KEY DEFAULT TRUE CHECK (singleton),
            source_id text NOT NULL,
            mart_name text NOT NULL,
            metric_id text NOT NULL,
            category_column text COLLATE pg_catalog."C" NOT NULL CHECK (category_column = '{STAGE2_CATEGORY_COLUMN}'),
            committed_version bigint REFERENCES {schema}.stage2_category_versions (version),
            registered_version bigint REFERENCES {schema}.stage2_category_versions (version)
        );
        INSERT INTO {schema}.stage2_category_state (source_id, mart_name, metric_id, category_column)
        VALUES ('{STAGE2_SOURCE}', '{STAGE2_CATEGORY_MART}', '{STAGE2_CATEGORY_METRIC}', '{STAGE2_CATEGORY_COLUMN}');
        GRANT USAGE ON SCHEMA {schema} TO fixture_reader, stage2_fixture_writer;
        GRANT SELECT (singleton, source_id, mart_name, metric_id, committed_version, registered_version)
            ON {schema}.stage2_state TO fixture_reader;
        GRANT SELECT (version, day, total) ON {schema}.stage2_daily TO fixture_reader;
        GRANT SELECT (version, ref, checksum, source_stamp) ON {schema}.stage2_versions TO fixture_reader;
        GRANT SELECT ON {schema}.stage2_state, {schema}.stage2_versions TO stage2_fixture_writer;
        GRANT INSERT ON {schema}.stage2_versions, {schema}.stage2_daily TO stage2_fixture_writer;
        GRANT UPDATE (committed_version, registered_version) ON {schema}.stage2_state TO stage2_fixture_writer;
        GRANT SELECT (singleton, source_id, mart_name, metric_id, category_column, committed_version, registered_version)
            ON {schema}.stage2_category_state TO fixture_reader;
        GRANT SELECT (version, day, category, total) ON {schema}.stage2_category_daily TO fixture_reader;
        GRANT SELECT (version, ref, checksum, source_stamp) ON {schema}.stage2_category_versions TO fixture_reader;
        GRANT SELECT ON {schema}.stage2_category_state, {schema}.stage2_category_versions TO stage2_fixture_writer;
        GRANT INSERT ON {schema}.stage2_category_versions, {schema}.stage2_category_daily TO stage2_fixture_writer;
        GRANT UPDATE (committed_version, registered_version) ON {schema}.stage2_category_state TO stage2_fixture_writer;
        COMMIT;
    """)
    assert stage2_pg(compose, f"""
        SELECT pg_get_userbyid(nspowner),
               has_schema_privilege('fixture_reader', oid, 'USAGE'),
               has_schema_privilege('fixture_reader', oid, 'CREATE'),
               has_column_privilege('fixture_reader', '{schema}.stage2_versions', 'idempotency_key', 'SELECT'),
               has_table_privilege('fixture_reader', '{schema}.stage2_daily', 'INSERT,UPDATE,DELETE,TRUNCATE'),
               has_any_column_privilege('fixture_reader', '{schema}.stage2_state', 'UPDATE')
        FROM pg_namespace WHERE nspname = '{schema}';
    """) == f'{owner}|t|f|f|f|f'
    assert stage2_pg(compose, f"""
        SELECT source_id, mart_name, metric_id, committed_version IS NULL, registered_version IS NULL,
               (SELECT count(*) FROM {schema}.stage2_versions),
               (SELECT count(*) FROM {schema}.stage2_daily)
        FROM {schema}.stage2_state WHERE singleton;
    """) == f'{STAGE2_SOURCE}|{STAGE2_MART}|{STAGE2_METRIC}|t|t|0|0'
    assert stage2_pg(compose, f"""
        SELECT c.relname, pg_get_userbyid(c.relowner),
               has_table_privilege('fixture_reader', c.oid, 'SELECT,INSERT,UPDATE,DELETE,TRUNCATE'),
               has_any_column_privilege('fixture_reader', c.oid, 'INSERT,UPDATE'),
               string_agg(a.attname, ',' ORDER BY a.attnum)
                   FILTER (WHERE has_column_privilege('fixture_reader', c.oid, a.attnum, 'SELECT'))
        FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace
        JOIN pg_attribute a ON a.attrelid = c.oid AND a.attnum > 0 AND NOT a.attisdropped
        WHERE n.nspname = '{schema}' AND c.relname IN (
            'stage2_category_daily', 'stage2_category_state', 'stage2_category_versions'
        )
        GROUP BY c.oid, c.relname, c.relowner ORDER BY c.relname;
    """).splitlines() == [
        f'stage2_category_daily|{owner}|f|f|version,day,category,total',
        f'stage2_category_state|{owner}|f|f|singleton,source_id,mart_name,metric_id,category_column,'
        'committed_version,registered_version',
        f'stage2_category_versions|{owner}|f|f|version,ref,checksum,source_stamp',
    ]
    assert stage2_pg(compose, f"""
        SELECT source_id, mart_name, metric_id, category_column,
               committed_version IS NULL, registered_version IS NULL,
               (SELECT count(*) FROM {schema}.stage2_category_versions),
               (SELECT count(*) FROM {schema}.stage2_category_daily)
        FROM {schema}.stage2_category_state WHERE singleton;
    """) == f'{STAGE2_SOURCE}|{STAGE2_CATEGORY_MART}|{STAGE2_CATEGORY_METRIC}|{STAGE2_CATEGORY_COLUMN}|t|t|0|0'


def publish_stage2_fixture(compose):
    schema = STAGE2_SCHEMA
    ref = uuid4().hex
    checksum = sha256(json.dumps(STAGE2_ROWS, separators=(',', ':')).encode()).hexdigest()
    values = ', '.join(f"(1, DATE '{day}', {total})" for day, total in reversed(STAGE2_ROWS))
    stage2_pg(compose, f"""
        BEGIN;
        SET LOCAL ROLE stage2_fixture_writer;
        SELECT 1 FROM {schema}.stage2_state
        WHERE singleton AND committed_version IS NULL AND registered_version IS NULL FOR UPDATE;
        INSERT INTO {schema}.stage2_versions (version, ref, checksum, idempotency_key, source_stamp)
        VALUES (1, '{ref}', '{checksum}', 'synthetic-stage2-web-v1', '{STAGE2_SOURCE_STAMP}');
        INSERT INTO {schema}.stage2_daily (version, day, total) VALUES {values};
        UPDATE {schema}.stage2_state SET committed_version = 1, registered_version = 1
        WHERE singleton AND committed_version IS NULL AND registered_version IS NULL;
        COMMIT;
    """)
    # A fresh PostgreSQL session verifies both pointers and observes the published rows as the browser role.
    receipt = json.loads(stage2_pg(compose, f"""
        BEGIN READ ONLY;
        SET LOCAL ROLE fixture_reader;
        SELECT json_build_object(
            'version', v.version, 'ref', v.ref, 'checksum', v.checksum, 'source_stamp', v.source_stamp,
            'count', count(*), 'rows', json_agg(json_build_object('day', d.day, 'total', d.total::text) ORDER BY d.day)
        )
        FROM {schema}.stage2_state s
        JOIN {schema}.stage2_versions v ON v.version = s.committed_version AND v.version = s.registered_version
        JOIN {schema}.stage2_daily d ON d.version = v.version
        WHERE s.singleton AND s.source_id = '{STAGE2_SOURCE}' AND s.mart_name = '{STAGE2_MART}'
          AND s.metric_id = '{STAGE2_METRIC}'
        GROUP BY v.version, v.ref, v.checksum, v.source_stamp;
        COMMIT;
    """) or 'null')
    assert receipt == {
        'version': 1, 'ref': ref, 'checksum': checksum, 'source_stamp': STAGE2_SOURCE_STAMP,
        'count': len(STAGE2_ROWS), 'rows': [dict(day=day, total=total) for day, total in STAGE2_ROWS],
    }
    print('PASS Stage2 PostgreSQL: committed and registered pointers, exact receipt and reader rows', flush=True)
    return receipt


def publish_stage2_category_fixture(compose):
    schema = STAGE2_SCHEMA
    ref = uuid4().hex
    payload = ('categories', STAGE2_CATEGORY_COLUMN, None, None, STAGE2_CATEGORY_ROWS)
    checksum = sha256(json.dumps(payload, separators=(',', ':')).encode()).hexdigest()
    stage2_pg(compose, f"""
        BEGIN;
        SET LOCAL ROLE stage2_fixture_writer;
        SELECT 1 FROM {schema}.stage2_category_state
        WHERE singleton AND committed_version IS NULL AND registered_version IS NULL FOR UPDATE;
        INSERT INTO {schema}.stage2_category_versions (version, ref, checksum, idempotency_key, source_stamp)
        VALUES (1, '{ref}', '{checksum}', 'synthetic-stage2-category-web-v1', '{STAGE2_SOURCE_STAMP}');
        -- Synthetic events preserve the demo aggregates, including an early KST purchase and split payments.
        WITH purchases (purchased_at, product_type, paid_amount, payment_status) AS (
            VALUES
                (TIMESTAMPTZ '2026-11-10 12:00+09', 'CURRENCY',     6500.00, 'COMPLETED'),
                (TIMESTAMPTZ '2026-11-01 12:00+09', 'SKIN',         5500.00, 'COMPLETED'),
                (TIMESTAMPTZ '2026-11-01 00:15+09', 'CURRENCY',     1100.00, 'COMPLETED'),
                (TIMESTAMPTZ '2026-11-02 12:00+09', 'SEASON_PASS', 11000.00, 'COMPLETED'),
                (TIMESTAMPTZ '2026-11-03 12:00+09', 'CURRENCY',     2200.00, 'COMPLETED'),
                (TIMESTAMPTZ '2026-11-03 12:30+09', 'CURRENCY',      900.00, 'CANCELED'),
                (TIMESTAMPTZ '2026-11-08 12:00+09', 'SKIN',         5500.00, 'COMPLETED'),
                (TIMESTAMPTZ '2026-11-08 12:30+09', 'SEASON_PASS',  8000.00, 'REFUNDED'),
                (TIMESTAMPTZ '2026-11-09 12:00+09', 'SEASON_PASS', 11000.00, 'COMPLETED'),
                (TIMESTAMPTZ '2026-11-10 12:30+09', 'CURRENCY',     4500.00, 'COMPLETED')
        )
        INSERT INTO {schema}.stage2_category_daily (version, day, category, total)
        SELECT 1, (purchased_at AT TIME ZONE 'Asia/Seoul')::date, product_type, sum(paid_amount)
        FROM purchases WHERE payment_status = 'COMPLETED' GROUP BY 2, 3;
        UPDATE {schema}.stage2_category_state SET committed_version = 1, registered_version = 1
        WHERE singleton AND committed_version IS NULL AND registered_version IS NULL;
        COMMIT;
    """)
    receipt = json.loads(stage2_pg(compose, f"""
        BEGIN READ ONLY;
        SET LOCAL ROLE fixture_reader;
        SELECT json_build_object(
            'version', v.version, 'ref', v.ref, 'checksum', v.checksum, 'source_stamp', v.source_stamp,
            'count', count(*), 'rows', json_agg(
                json_build_object('day', d.day, '{STAGE2_CATEGORY_COLUMN}', d.category, 'total', d.total::text)
                ORDER BY d.day, d.category
            )
        )
        FROM {schema}.stage2_category_state s
        JOIN {schema}.stage2_category_versions v ON v.version = s.committed_version AND v.version = s.registered_version
        JOIN {schema}.stage2_category_daily d ON d.version = v.version
        WHERE s.singleton AND s.source_id = '{STAGE2_SOURCE}' AND s.mart_name = '{STAGE2_CATEGORY_MART}'
          AND s.metric_id = '{STAGE2_CATEGORY_METRIC}' AND s.category_column = '{STAGE2_CATEGORY_COLUMN}'
        GROUP BY v.version, v.ref, v.checksum, v.source_stamp;
        COMMIT;
    """) or 'null')
    assert receipt == {
        'version': 1, 'ref': ref, 'checksum': checksum, 'source_stamp': STAGE2_SOURCE_STAMP,
        'count': 7, 'rows': [{'day': day, STAGE2_CATEGORY_COLUMN: category, 'total': total}
                             for day, category, total in STAGE2_CATEGORY_ROWS],
    }
    assert sum(Decimal(row['total']) for row in receipt['rows']) == Decimal('47300.00')
    print('PASS Stage2 category PostgreSQL: independent receipt and seven completed payment totals summing to 47300',
          flush=True)
    return receipt


def verify_stage2_current_deployment(compose, browser, stage, cert, url, secret):
    schema = STAGE2_SCHEMA
    mart = STAGE2_CATEGORY_MART
    writer = STAGE2_CURRENT_WRITER

    def pg(statement):
        return stage2_pg(compose, statement, database=STAGE2_CURRENT_DATABASE)

    stage2_pg(compose, f"""
        CREATE ROLE fixture_reader LOGIN PASSWORD '{secret}';
        CREATE DATABASE {STAGE2_CURRENT_DATABASE};
    """, database='postgres')
    pg(f"""
        BEGIN;
        CREATE ROLE {schema}_owner NOLOGIN;
        CREATE ROLE {writer} NOLOGIN;
        CREATE SCHEMA {schema} AUTHORIZATION {schema}_owner;
        SET LOCAL ROLE {schema}_owner;
        CREATE TABLE {schema}.mart_registry (
            mart_name text PRIMARY KEY,
            table_name text NOT NULL,
            time_column text NOT NULL,
            category_column text,
            metric_column text NOT NULL,
            metric_unit text NOT NULL,
            source_ref text NOT NULL,
            current_version int NOT NULL,
            published_at timestamptz NOT NULL
        );
        RESET ROLE;
        GRANT USAGE, CREATE ON SCHEMA {schema} TO {writer};
        GRANT INSERT ON {schema}.mart_registry TO {writer};
        GRANT USAGE ON SCHEMA {schema} TO fixture_reader;
        GRANT SELECT ON {schema}.mart_registry TO fixture_reader;
        ALTER DEFAULT PRIVILEGES FOR ROLE {writer} IN SCHEMA {schema} GRANT SELECT ON TABLES TO fixture_reader;
        COMMIT;
    """)
    assert pg(f"""
        SET ROLE fixture_reader;
        SELECT count(*), to_regclass('{schema}.{mart}') IS NULL FROM {schema}.mart_registry;
    """) == '0|t'

    def publish():
        values = ', '.join(f"(1, '{day}', '{category}', {total})" for day, category, total in STAGE2_CATEGORY_ROWS)
        pg(f"""
            BEGIN;
            SET LOCAL ROLE {writer};
            CREATE TABLE {schema}.{mart} (
                version int NOT NULL, day date NOT NULL, category text NOT NULL, total numeric NOT NULL,
                PRIMARY KEY (version, day, category)
            );
            INSERT INTO {schema}.{mart} VALUES {values};
            INSERT INTO {schema}.mart_registry
                (mart_name, table_name, time_column, category_column, metric_column, metric_unit,
                 source_ref, current_version, published_at)
            VALUES ('{mart}', '{mart}', 'day', 'category', 'total', 'KRW', '{STAGE2_RELATION}', 1, now());
            COMMIT;
        """)
        assert pg(f"""
            SET ROLE fixture_reader;
            SELECT count(*) FROM {schema}.mart_registry;
            SELECT count(*), sum(total)::numeric(12,2) FROM {schema}.{mart} WHERE version = 1;
        """).splitlines() == ['1', '7|47300.00']
        return STAGE2_CATEGORY_ROWS

    admin, _ = https_fixture_client(url, cert)()
    assert retry(lambda: admin('/healthz')) == (200, {'status': 'ok'})
    csrf = login_fixture_user(stage, admin, ADMIN)
    assert admin('/api/admin/users', {'email': READER, 'action': 'add'}, csrf)[0] == 200
    rendezvous = stage / 'stage2-current'
    rendezvous.mkdir(mode=0o700)
    payload = {'url': url, 'password': secret, 'viewer': READER, 'capture': str(stage / 'capture'),
               'stage2_current': {'mart': mart, 'directory': str(rendezvous)}}
    run_owned_browser([browser, '-B', str(ROOT / 'db_explorer/verify_user_connections_browser.py'), str(cert)],
                      payload, compose=compose, rendezvous=rendezvous, publish=publish)


def run_owned_browser(command, payload, *, compose, rendezvous, publish=None):
    def run_browser():
        subprocess.run(command, input=json.dumps(payload), text=True, check=True,
                       timeout=160 if rendezvous else 120)

    if rendezvous is None:
        run_browser()
        return
    with ThreadPoolExecutor(max_workers=1) as executor:
        result = executor.submit(run_browser)
        deadline = time.monotonic() + 110
        while not (rendezvous / 'before').is_file():
            try:
                result.result(timeout=0.1)
            except FutureTimeout:
                if time.monotonic() < deadline:
                    continue
                raise AssertionError('Stage2 browser did not reach the pre-publication checkpoint') from None
            raise AssertionError('Stage2 browser exited before requesting publication')
        if publish is None:
            daily = publish_stage2_fixture(compose)
            category = publish_stage2_category_fixture(compose)
            assert daily['ref'] != category['ref'] and daily['checksum'] != category['checksum']
            receipts = {STAGE2_MART: daily, STAGE2_CATEGORY_MART: category}
        else:
            receipts = publish()
        pending = rendezvous / 'receipt.tmp'
        pending.write_text(json.dumps(receipts))
        pending.replace(rendezvous / 'receipt.json')
        result.result()


def verify_owned_deployment(compose, browser, stage, cert, url, secret, note, dynamic_host, dynamic_ip,
                            dynamic_cert, country_sql, country, *, verify_stage2, stage2_image):
    def pg(service, sql):
        return compose('exec', '-T', service, 'psql', '-U', 'postgres', '-At', '-v', 'ON_ERROR_STOP=1',
                       payload=sql).stdout.strip()

    retry(lambda: compose('exec', '-T', dynamic_host, 'pg_isready', '-h', '127.0.0.1'))
    pg(dynamic_host, f"""
        CREATE ROLE fixture_reader LOGIN PASSWORD '{secret}';
        CREATE TABLE public.dynamic_items (id integer PRIMARY KEY);
        INSERT INTO public.dynamic_items VALUES (42);
        GRANT SELECT ON public.dynamic_items TO fixture_reader;
    """)
    grants = pg('pg', """
        SELECT has_table_privilege('fixture_writer','public.items','INSERT'),
               has_table_privilege('fixture_reader','public.items','INSERT'),
               has_database_privilege('fixture_reader','postgres','TEMP');
    """)
    assert grants == 't|f|t'
    assert https_fixture_client(url, cert)()[0]('/healthz') == (200, {'status': 'ok'})
    print(f'PASS trusted loopback Compose HTTPS {url}', flush=True)
    payload = {'url': url, 'password': secret, 'masked_value': note,
               'admin': ADMIN, 'viewer': READER, 'other_viewer': OTHER_READER,
               'capture': str(stage / 'capture'), 'country_sql': country_sql, 'country': country,
               'dynamic_host': dynamic_host, 'dynamic_ip': dynamic_ip, 'dynamic_ca': dynamic_cert.read_text()}
    rendezvous = None
    if verify_stage2:
        rendezvous = stage / 'stage2-web'
        rendezvous.mkdir(mode=0o700)
        payload['stage2'] = {'database': STAGE2_DATABASE, 'directory': str(rendezvous),
                             'mart': STAGE2_MART, 'category_mart': STAGE2_CATEGORY_MART, 'schema': STAGE2_SCHEMA,
                             'allow_missing': bool(stage2_image) and
                             os.environ.get('DBX_VERIFY_STAGE2_EXPECT_MISSING') == '1'}
    run_owned_browser([browser, '-B', str(ROOT / 'db_explorer/verify_user_connections_browser.py'), str(cert)],
                      payload, compose=compose, rendezvous=rendezvous)

    for service in ('pg', dynamic_host):
        assert pg(service, 'SELECT (SELECT count(*) FROM pg_catalog.pg_publication), '
                           '(SELECT count(*) FROM pg_catalog.pg_replication_slots);') == '0|0'
    scan = """from pathlib import Path
import os, sys
state = Path(os.environ['DB_EXPLORER_STATE_DIR'])
secret = sys.stdin.buffer.read()
assert (state / 'user-connections.sqlite3').is_file()
assert not any(state.glob('source-loads*')) and not any(state.glob('sources.*'))
assert all(secret not in path.read_bytes() for path in state.rglob('*') if path.is_file())
"""
    compose('exec', '-T', 'db-explorer', 'python', '-c', scan, payload=secret)
    assert secret not in compose('logs', '--no-color').stdout
    for service in ('db-explorer', 'egress', 'pg', 'sink', dynamic_host):
        container = compose('ps', '-q', service).stdout.strip()
        ports = subprocess.check_output(['docker', 'inspect', '-f', '{{json .HostConfig.PortBindings}}', container], text=True)
        assert not json.loads(ports)
    assert compose('exec', '-T', 'db-explorer', 'python', '-c',
                   'import os; assert os.listdir("/sys/class/net") == ["lo"]').returncode == 0
    print('PASS source no-load: no load state, source registry, PostgreSQL publications or replication slots', flush=True)
    print('PASS isolation: loopback-only Explorer, no database/SMTP/egress host ports or plaintext fixture password in state/logs',
          flush=True)


def verify(stage, *, realtime):
    sys.path.insert(0, str(ROOT / 'src'))
    # Direct-script execution resolves this sibling fixture from sys.path[0].
    from custom_sql_fixture import APPROVED_SQL as SAMPLE_SQL, CROSS_SQL, build_custom_sql_fixture  # pyright: ignore[reportMissingImports]

    primary = SAMPLE_SQL.replace(b'\r\n', b'\n')
    verify_current = os.environ.get('DBX_VERIFY_STAGE2_CURRENT') == '1'
    verify_source = not verify_current and os.environ.get('DBX_VERIFY_SOURCE_WIZARD') == '1'
    verify_ddl = not verify_current and os.environ.get('DBX_VERIFY_TABLE_DDL') == '1'
    verify_query = not verify_current and os.environ.get('DBX_VERIFY_BATCH_QUERY') == '1'
    verify_rt_query = not verify_current and realtime and os.environ.get('DBX_VERIFY_REALTIME_QUERY') == '1'
    verify_owned = not verify_current and os.environ.get('DBX_VERIFY_USER_CONNECTIONS') == '1'
    verify_stage2 = not verify_current and os.environ.get('DBX_VERIFY_STAGE2_WEB') == '1'
    stage2_image = os.environ.get('DBX_VERIFY_STAGE2_IMAGE')
    verify_country = not verify_current and (verify_owned or os.environ.get('DBX_VERIFY_COUNTRY') == '1')
    if verify_stage2 and not verify_owned:
        raise SystemExit('DBX_VERIFY_STAGE2_WEB=1 requires DBX_VERIFY_USER_CONNECTIONS=1 in basic mode')
    if stage2_image and not (verify_stage2 or verify_current):
        raise SystemExit('DBX_VERIFY_STAGE2_IMAGE requires DBX_VERIFY_STAGE2_WEB=1 or DBX_VERIFY_STAGE2_CURRENT=1')
    if verify_current and realtime:
        raise SystemExit('DBX_VERIFY_STAGE2_CURRENT=1 requires basic mode')
    if verify_current and not stage2_image:
        raise SystemExit('DBX_VERIFY_STAGE2_CURRENT=1 requires a local DBX_VERIFY_STAGE2_IMAGE')
    if verify_owned and (realtime or verify_source or verify_ddl or verify_query
                         or os.environ.get('DBX_VERIFY_REALTIME_QUERY') == '1'):
        raise SystemExit('DBX_VERIFY_USER_CONNECTIONS=1 requires basic mode with no legacy add-ons except Country')
    if verify_owned or verify_current:
        browser = os.environ.get('DBX_VERIFY_BROWSER_PYTHON')
        if not browser or not os.access(browser, os.X_OK):
            mode = 'DBX_VERIFY_STAGE2_CURRENT' if verify_current else 'DBX_VERIFY_USER_CONNECTIONS'
            raise SystemExit(f'{mode}=1 requires an executable DBX_VERIFY_BROWSER_PYTHON with Chromium')
    cert, key = tls_fixture(stage, 'pg')
    artifacts = stage / 'artifacts'
    artifacts.mkdir(mode=0o755)
    if not verify_current:
        source = f'''source_id: fixture-source
definitions:
  meaning: Each row is one stored item.
marts:
  - name: fixture-mart
    op: custom
    sql_sha256: {sha256(APPROVED_SQL.encode()).hexdigest()}
    approved_by: fixture-reviewer
    approved_at: "2026-12-01T00:00:00Z"
  - name: published-custom
    op: custom
    sql_sha256: {sha256(primary).hexdigest()}
    approved_by: fixture-reviewer
    approved_at: "2026-12-01T00:00:00Z"
'''
        (artifacts / 'source.yaml').write_text(source)
        (artifacts / 'approved.sql').write_text(APPROVED_SQL)
        (artifacts / 'published-custom.sql').write_bytes(primary)
        custom = build_custom_sql_fixture(connection_id='batch', binding_id='published-binding', mart_id='published-custom',
            adapter_revision='verification', context={'run_id': 'synthetic-custom'}, candidate_ref='custom-candidate',
            source_config=source.encode(), approved_sql=primary, approved_sql_sha256=sha256(primary).hexdigest(), cross_sql=CROSS_SQL)
    ddl_bindings = []
    ddl = stage / 'ddl'
    if verify_ddl:
        ddl.mkdir(mode=0o755)

        def artifact(name, text):
            raw = text.encode('utf-8')
            path = ddl / name
            path.write_bytes(raw)
            path.chmod(0o444)
            return {'file': name, 'sha256': sha256(raw).hexdigest()}

        ddl_bindings.append({'connection': 'source', 'schema': 'public', 'table': 'items',
                             'original': artifact('create.sql', ORIGINAL_DDL), 'changes': [
                                 {'revision': revision, **artifact(f'{revision}.sql', text)}
                                 for revision, text in zip(('applied-002', 'applied-003'), CHANGED_DDL, strict=True)
                             ]})
    for path in artifacts.iterdir():
        path.chmod(0o444)
    network = '10.83.246' if verify_owned else '10.83.248' if realtime else '10.83.247'
    subnet = network + '.0/24'
    connections = [{'id': 'source', 'name': 'Fixture', 'engine': 'postgresql', 'tab': 'operational', 'host': 'pg',
                    'port': 5432, 'database': 'postgres', 'tls': 'verify-full'},
                   {'id': 'batch', 'name': 'Batch fixture', 'engine': 'postgresql', 'tab': 'mart', 'host': 'pg',
                    'port': 5432, 'database': 'postgres', 'tls': 'verify-full'}]
    pins = {'db-source': network + '.51', 'db-batch': network + '.51', 'mail': network + '.52'}
    country_bindings = []
    country_sql = '\nSELECT 42 AS synthetic_value\n'
    country_ref = 'postgres:gold_retail_slack.country_daily_sales:v1'
    country_checksum = sha256(b'isolated synthetic country output').hexdigest()
    country_pin = {}
    if verify_country:
        country_pin = {
            'relation': 'retail_gold_work.silver', 'relation_oid': '123', 'upstream_version': 1,
            'generation': 'airflow:' + 'a' * 64, 'binding_id': 'b' * 64, 'boundary': 'c' * 64,
            'pin_sha256': 'd' * 64, 'bronze': {'baseline_id': 1234, 'item': {'snapshot': None}, 'iceberg': {
                'baseline': {'table': 'bronze.online_retail_ii_snapshot'},
                'entity': {'table': 'bronze.online_retail_ii_customer_changes'},
                'item': {'table': 'bronze.retail_order_items_events'},
            }},
        }
        comparison = {'status': 'matched_operating_raw_oracle_to_pinned_operating_silver',
                      'raw': {'pin': {'relation': 'retail.order_items'}}, 'silver': country_pin,
                      'row_fingerprints_match_certified_cut': ['order_items']}
        for name, text in (('country.sql', country_sql), ('country.json', json.dumps(comparison))):
            path = artifacts / name
            path.write_text(text)
            path.chmod(0o444)
        for identifier, name in (('country', 'Country fixture'), ('country-no-sql', 'Country fixture without SQL')):
            connections.append(dict(id=identifier, name=name, engine='postgresql', tab='mart', host='pg',
                                    port=5432, database='postgres', tls='verify-full'))
            pins['db-' + identifier] = pins['db-source']
            country_bindings.append(dict(connection=identifier, version=1, ref=country_ref,
                                         checksum=country_checksum, lineage_artifact='country.json'))
        country_bindings[0]['sql_artifact'] = 'country.sql'
    if realtime:
        connections.append({'id': 'realtime', 'name': 'Realtime fixture', 'engine': 'clickhouse', 'tab': 'mart',
                            'host': 'clickhouse-fixture', 'port': 8123, 'database': 'rt', 'tls': 'disable'})
        pins['db-realtime'] = network + '.10'
    install = {'admin_email': ADMIN, 'source_wizard': verify_source, 'mail': {
        'provider': 'smtp', 'from_email': 'sender@fixture.test', 'smtp_host': 'sink',
        'smtp_security': 'tls', 'smtp_port': 4465}, 'connections': connections,
        'masks': [{'connection': 'source', 'schema': 'public', 'table': 'items', 'columns': ['private_note']},
                  {'connection': 'batch', 'schema': 'b5_fixture', 'table': 'gold', 'columns': ['amount_minor_sum']}]
                 + ([{'connection': identifier, 'schema': 'gold_retail_slack', 'table': 'country_daily_sales',
                      'columns': ['cancel_amount']} for identifier in ('country', 'country-no-sql')]
                    if verify_country else [])
                 + ([{'connection': 'realtime', 'schema': 'rt', 'table': 'events_1m', 'columns': ['result']}]
                    if verify_rt_query else []),
        'table_ddl_history': ddl_bindings, 'country_mart_connections': country_bindings,
        'query_connections': (['batch'] if verify_query else []) + (['realtime'] if verify_rt_query else []),
        'mart_artifacts': [{'connection': 'batch', 'binding_id': 'fixture-binding', 'mart_id': 'fixture-mart',
                            'source_config': 'source.yaml', 'approved_sql': 'approved.sql'},
                           {'connection': 'batch', 'binding_id': 'published-binding', 'mart_id': 'published-custom',
                            'source_config': 'source.yaml', 'approved_sql': 'published-custom.sql'}]}
    if verify_current:
        install.update(
            connections=[dict(id='stage2-current', name='Stage2 current fixture', engine='postgresql',
                              tab='mart', host='pg', port=5432, database=STAGE2_CURRENT_DATABASE, tls='verify-full')],
            user_connections={'installed_destinations': ['stage2-current']},
            user_egress={'enabled': True, 'allow_private': True, 'private_cidrs': [subnet]},
            masks=[], mart_artifacts=[],
        )
        pins = {'db-stage2-current': pins['db-source'], 'mail': pins['mail']}
    if verify_owned:
        installed = ['source', 'country']
        if verify_stage2:
            connections.append(dict(id='stage2', name='Stage2 game fixture', engine='postgresql', tab='mart',
                                    host='pg', port=5432, database=STAGE2_DATABASE, tls='verify-full'))
            pins['db-stage2'] = pins['db-source']
            installed.append('stage2')
        install.update(user_connections={'installed_destinations': installed},
                       user_egress={'enabled': True, 'allow_private': True, 'private_cidrs': [subnet]},
                       connections=[row for row in connections if row['id'] in installed],
                       masks=[row for row in install['masks'] if row['connection'] in installed],
                       country_mart_connections=country_bindings[:1], mart_artifacts=[])
        installed_pins = {'db-' + identifier for identifier in installed} | {'mail'}
        pins = {key: value for key, value in pins.items() if key in installed_pins}
    stage.joinpath('install.json').write_text(json.dumps(install))
    stage.joinpath('pins.json').write_text(json.dumps(pins))
    for filename in ('install.json', 'pins.json', 'cert.pem'):
        stage.joinpath(filename).chmod(0o444)
    environment = {k: v for k, v in os.environ.items() if not k.startswith(('COMPOSE_', 'DB_EXPLORER_'))}
    environment.update(DB_EXPLORER_CERT_FILE=str(cert), DB_EXPLORER_KEY_FILE=str(key),
                       DB_EXPLORER_CONFIG_FILE=str(stage / 'install.json'), DB_EXPLORER_PINS_FILE=str(stage / 'pins.json'),
                       DB_EXPLORER_MAIL_SECRET_DIR=str(stage / 'mail'), DB_EXPLORER_HOST_PORT='0',
                       DB_EXPLORER_ARTIFACT_DIR=str(artifacts),
                       DB_EXPLORER_DATABASE_SUBNET=subnet, DB_EXPLORER_CLICKHOUSE_IP=network + '.10')
    fixture_mount = f'{stage}:/fixture:ro'
    ch_admin = token_hex(24)
    overlay = {'services': {
        'db-explorer': {'environment': {'PGSSLROOTCERT': '/tls/tls.crt', 'SSL_CERT_FILE': '/tls/tls.crt'}},
        'clickhouse-fixture': {'pull_policy': 'never', 'environment': {'CLICKHOUSE_DEFAULT_ACCESS_MANAGEMENT': '1',
                                'CLICKHOUSE_PASSWORD': ch_admin}},
        'pg': postgres_fixture(stage, network + '.51', logical=verify_source),
        'sink': {'image': 'python:3.13.13-slim', 'pull_policy': 'never',
                 'networks': {'databases': {'ipv4_address': pins['mail']}},
                 'volumes': [fixture_mount, f'{stage / "capture"}:/capture', f'{__file__}:/fixture_sink.py:ro'],
                 'command': ['python', '-B', '/fixture_sink.py', 'sink']}}}
    if verify_owned:
        dynamic_host, dynamic_ip = 'pg-owned-dynamic', network + '.53'
        assert ip_address(dynamic_ip) not in {ip_address(value) for value in pins.values()}
        dynamic_tls = stage / 'dynamic-tls'
        dynamic_tls.mkdir()
        dynamic_cert, _ = fixture_certificate(dynamic_tls, 'DNS:' + dynamic_host)
        overlay['services'][dynamic_host] = postgres_fixture(dynamic_tls, dynamic_ip)
    if stage2_image:
        overlay['services']['db-explorer'].update(image=stage2_image, pull_policy='never')
    if verify_current:
        # The Explorer image also contains the ingress and egress entry points.
        for service in ('ingress', 'egress'):
            overlay['services'][service] = {'image': stage2_image, 'pull_policy': 'never'}
    override = stage / 'fixture.json'
    override.write_text(json.dumps(overlay))
    project = ('dbx-owned-' if verify_owned else 'dbx-deployed-') + uuid4().hex[:12]
    print('Owned fixture:', project, flush=True)
    profile = ['--profile', 'realtime'] if realtime else []
    prefix = ['docker', 'compose', '--env-file', '/dev/null', '-p', project, *profile,
              '-f', str(ROOT / 'db_explorer/compose.yaml'), '-f', str(ROOT / 'db_explorer/compose.artifacts.yaml'),
              '-f', str(override)]
    if verify_ddl:
        environment['DB_EXPLORER_DDL_DIR'] = str(ddl)
        prefix.extend(('-f', str(ROOT / 'db_explorer/compose.ddl.yaml')))

    def compose(*args, payload=None, checked=True, timeout=35):
        return subprocess.run([*prefix, *args], env=environment, cwd=ROOT, input=payload,
                              check=checked, capture_output=True, text=True, timeout=timeout)

    secret = token_hex(24)
    note = token_hex(16)
    if not verify_current:
        b5_rows, b5_head, b5_statement = b5_fixture_rows()
    if verify_owned or verify_current:
        check_owned_subnet(subnet)
    if stage2_image:
        expected_image = subprocess.check_output(
            ['docker', 'image', 'inspect', '--format', '{{.Id}}', stage2_image], text=True, timeout=10).strip()
    try:
        if verify_current:
            build = compose('up', '-d', '--no-build', '--pull', 'never', timeout=100, checked=False)
        elif stage2_image:
            compose('build', 'ingress', 'egress', timeout=100)
            build = compose('up', '-d', '--no-build', '--pull', 'never', timeout=100, checked=False)
        else:
            build = compose('up', '-d', '--build', timeout=100, checked=False)
        if build.returncode:
            raise RuntimeError('fixture startup failed: ' + build.stderr[-3500:])
        if stage2_image:
            container = compose('ps', '-q', 'db-explorer').stdout.strip()
            actual_image = subprocess.check_output(
                ['docker', 'inspect', '--format', '{{.Image}}', container], text=True, timeout=10).strip()
            assert actual_image == expected_image
        retry(lambda: compose('exec', '-T', 'pg', 'pg_isready', '-h', '127.0.0.1'))
        if verify_current:
            url = 'https://' + compose('port', 'ingress', '8443').stdout.strip()
            verify_stage2_current_deployment(compose, browser, stage, cert, url, secret)
            return
        compose('exec', '-T', 'pg', 'psql', '-U', 'postgres', '-v', 'ON_ERROR_STOP=1', payload=f"""
            {'GRANT' if verify_owned else 'REVOKE'} TEMP ON DATABASE postgres {'TO' if verify_owned else 'FROM'} PUBLIC;
            {ORIGINAL_DDL}
            {''.join(CHANGED_DDL) if verify_ddl else ''}
            CREATE TABLE public.no_ddl_history (id integer);
            GRANT SELECT ON public.no_ddl_history TO PUBLIC;
            CREATE TABLE public.no_ddl_permission (id integer);
            INSERT INTO public.items (id, private_note) SELECT item, '{note}' FROM generate_series(1, 250) AS item;
            GRANT SELECT ON public.items TO PUBLIC;
            CREATE VIEW public.items_view AS SELECT id FROM public.items;
            GRANT SELECT ON public.items_view TO PUBLIC;
            CREATE ROLE fixture_reader LOGIN PASSWORD '{secret}';
            CREATE ROLE fixture_writer LOGIN PASSWORD '{secret}';
            GRANT INSERT ON public.items TO fixture_writer;
            CREATE ROLE b5_stage_writer;
            CREATE SCHEMA b5_fixture;
            CREATE SCHEMA silver;
            CREATE TABLE b5_fixture.refresh_stage (ref text PRIMARY KEY, stage text, body text);
            CREATE TABLE silver.b5_data_path_runs (run_id text PRIMARY KEY);
            {ctl_schema()}
            INSERT INTO ctl.source_registry
            (binding_id, source_id, source_table, system_identifier, source_config_sha256, model_config_sha256, input_version)
            VALUES ('fixture-binding','fixture-source','public.items','fixture','{sha256(source.encode()).hexdigest()}', '', 'fixture');
            INSERT INTO ctl.mart_registry (binding_id, mart_id, operation, adapter_revision)
            VALUES ('fixture-binding', 'fixture-mart', 'custom', 'verification');
            BEGIN;
            INSERT INTO b5_fixture.refresh_stage (ref, stage, body) VALUES
                ('custom-bronze', NULL, NULL), ('custom-silver', NULL, NULL), ('custom-candidate', NULL, NULL),
                ('{custom['quality_ref']}', 'check_quality', $custom${custom['quality_body']}$custom$),
                ('{custom['publish_ref']}', 'publish', $custom${custom['publish_body']}$custom$);
            INSERT INTO silver.b5_data_path_runs (run_id) VALUES ('custom-run');
            INSERT INTO ctl.source_registry
                (binding_id,source_id,source_table,system_identifier,source_config_sha256,model_config_sha256,input_version)
                VALUES ('published-binding','fixture-source','public.orders','fixture','{sha256(source.encode()).hexdigest()}','','fixture');
            INSERT INTO ctl.capture_run
                (binding_id,generation,bronze_ref,base_head,bronze_head,overlap_seconds,baseline_rows,added_rows)
                VALUES ('published-binding','{custom['generation']}','custom-bronze','{{}}','{{}}',0,0,1);
            INSERT INTO ctl.refresh_run
                (binding_id,generation,silver_run,silver_ref,candidate_ref,quality_ref,quality_passed,publish_ref,published_at)
                VALUES ('published-binding','{custom['generation']}','custom-run','custom-silver','custom-candidate',
                        '{custom['quality_ref']}',true,'{custom['publish_ref']}','2026-12-02T01:00:00Z');
            INSERT INTO ctl.mart_registry (binding_id,mart_id,operation,adapter_revision,published_generation,published_version)
                VALUES ('published-binding','published-custom','custom','verification','{custom['generation']}','custom-candidate');
            COMMIT;
            GRANT USAGE ON SCHEMA ctl TO fixture_reader;
            GRANT SELECT ON ALL TABLES IN SCHEMA ctl TO fixture_reader;
            {b5_rows}
        """)
        country = None
        if verify_country:
            binding_json = json.dumps({'silver_pin': country_pin,
                                       'execution_sql_sha256': sha256(country_sql.encode()).hexdigest()})
            compose('exec', '-T', 'pg', 'psql', '-U', 'postgres', '-v', 'ON_ERROR_STOP=1', payload=f"""
                CREATE SCHEMA gold_retail_slack;
                CREATE TABLE gold_retail_slack.country_daily_head (singleton boolean, version bigint);
                CREATE TABLE gold_retail_slack.country_daily_publication (version bigint, ref text, checksum text, source_binding jsonb);
                INSERT INTO gold_retail_slack.country_daily_head VALUES (true, 1);
                INSERT INTO gold_retail_slack.country_daily_publication VALUES
                    (1, '{country_ref}', '{country_checksum}', $binding${binding_json}$binding$::jsonb);
                CREATE TABLE gold_retail_slack.country_daily_rows AS
                    SELECT 1::bigint AS version,
                           date '2020-01-01' + i / 3 AS business_date,
                           CASE WHEN i % 3 = 2 AND i >= 3228 THEN $country${COUNTRY_FILTER}$country$
                                WHEN i % 3 = 2 AND i >= 3219 THEN 'Fixture O''Brien XX'
                                ELSE 'Fixture ' || chr(65 + i % 3) END AS country,
                           (i + 10)::bigint AS lines,
                           (1 + i % 4)::bigint AS cancel_lines,
                           i + 0.25 AS net_amount,
                           {COUNTRY_MASKED_VALUE} AS cancel_amount,
                           (i + 9)::bigint AS normal_orders,
                           i + 0.75 AS sales_excluding_cancellations
                      FROM generate_series(3236, 0, -1) AS fixture(i);
                CREATE VIEW {COUNTRY_VIEW} AS
                    SELECT business_date, country, lines, cancel_lines, net_amount, cancel_amount,
                           normal_orders, sales_excluding_cancellations
                      FROM gold_retail_slack.country_daily_rows
                     WHERE version = (SELECT version FROM gold_retail_slack.country_daily_head WHERE singleton);
                GRANT USAGE ON SCHEMA gold_retail_slack TO fixture_reader;
                GRANT SELECT ON {COUNTRY_VIEW}, gold_retail_slack.country_daily_head,
                                gold_retail_slack.country_daily_publication TO fixture_reader;
            """)
            country = country_oracle(compose)
        if verify_stage2:
            provision_stage2_fixture(compose)
        if verify_source:
            compose('exec', '-T', 'pg', 'psql', '-U', 'postgres', '-v', 'ON_ERROR_STOP=1', payload=f"""
                GRANT TEMP ON DATABASE postgres TO PUBLIC;
                CREATE SCHEMA u4c;
                CREATE TABLE u4c.orders (id int PRIMARY KEY, created_at timestamptz NOT NULL);
                INSERT INTO u4c.orders VALUES (1, '2026-12-01 00:00:00Z'), (2, '2026-12-02 00:00:00Z');
                CREATE TABLE u4c.refunds (id int PRIMARY KEY);
                INSERT INTO u4c.refunds VALUES (1);
                GRANT USAGE ON SCHEMA u4c TO fixture_reader;
                GRANT SELECT ON u4c.orders, u4c.refunds TO fixture_reader;
                CREATE ROLE fixture_collector LOGIN REPLICATION PASSWORD '{secret}';
                GRANT USAGE ON SCHEMA u4c TO fixture_collector;
                GRANT SELECT ON u4c.orders, u4c.refunds TO fixture_collector;
                CREATE PUBLICATION u4c_orders FOR TABLE u4c.orders;
            """)
        def clickhouse(sql):
            return compose('exec', '-T', 'clickhouse-fixture', 'sh', '-ec',
                           'exec clickhouse-client --user "$CLICKHOUSE_USER" --password "$CLICKHOUSE_PASSWORD" --multiquery',
                           payload=sql)
        if realtime:
            retry(lambda: clickhouse('SELECT 1'))
            clickhouse((ROOT / 'realtime/clickhouse.sql').read_text() + f"""
            CREATE TABLE rt.sample (id UInt8) ENGINE = Memory;
            INSERT INTO rt.sample VALUES (42);
            INSERT INTO rt.window_revisions VALUES
                ('events_1m', 60000, 120000, 'view', 1, '{{}}', 'provisional', 120000, 'stream'),
                ('events_1m', 60000, 120000, 'purchase', 18446744073709551615, '{{}}', 'final', 180000, 'close');
            CREATE USER fixture_reader IDENTIFIED WITH sha256_password BY '{secret}' SETTINGS readonly=2;
            CREATE USER fixture_writer IDENTIFIED WITH sha256_password BY '{secret}' SETTINGS readonly=2;
            GRANT SELECT ON rt.* TO fixture_reader;
            GRANT INSERT ON rt.sample TO fixture_writer;
        """)
        url = 'https://' + compose('port', 'ingress', '8443').stdout.strip()
        if verify_owned:
            verify_owned_deployment(compose, browser, stage, cert, url, secret, note, dynamic_host, dynamic_ip,
                                    dynamic_cert, country_sql, country,
                                    verify_stage2=verify_stage2, stage2_image=stage2_image)
            return
        client = https_fixture_client(url, cert)
        admin, admin_cookies = client()
        reader, reader_cookies = client()
        assert retry(lambda: admin('/healthz')) == (200, {'status': 'ok'})
        a = login_fixture_user(stage, admin, ADMIN)
        assert admin('/api/admin/users', {'email': READER, 'action': 'add'}, a)[0] == 200
        r = login_fixture_user(stage, reader, READER)
        if verify_country:
            browser = os.environ['DBX_VERIFY_BROWSER_PYTHON']
            subprocess.run([browser, '-B', str(ROOT / 'db_explorer/verify_country_browser.py'), str(cert)],
                           input=json.dumps({'url': url, 'password': secret, 'sql': country_sql, 'country': country,
                                             'cookies': {cookie.name: cookie.value for cookie in reader_cookies}}),
                           text=True, check=True, timeout=75)
        if verify_source:
            browser = os.environ['DBX_VERIFY_BROWSER_PYTHON']
            source_count = int(compose('exec', '-T', 'pg', 'psql', '-U', 'postgres', '-At', '-c',
                                       'SELECT count(*) FROM u4c.orders').stdout.strip())
            hidden_oid = compose('exec', '-T', 'pg', 'psql', '-U', 'postgres', '-At', '-c',
                                 "SELECT 'public.items'::regclass::oid").stdout.strip()
            wal, writer, reader_writes, reader_replication = compose(
                'exec', '-T', 'pg', 'psql', '-U', 'postgres', '-At', '-c',
                "SELECT current_setting('wal_level'), has_table_privilege('fixture_writer','public.items','INSERT'), "
                "has_table_privilege('fixture_reader','u4c.orders','INSERT,UPDATE,DELETE,TRUNCATE'), "
                "(SELECT rolreplication FROM pg_roles WHERE rolname='fixture_reader')",
            ).stdout.strip().split('|')
            assert (writer, reader_writes) == ('t', 'f')
            published = compose('exec', '-T', 'pg', 'psql', '-U', 'postgres', '-At', '-c',
                                "SELECT tablename FROM pg_publication_tables WHERE pubname='u4c_orders'"
                                " AND schemaname='u4c'").stdout.splitlines()
            replicates = compose('exec', '-T', 'pg', 'psql', '-U', 'postgres', '-At', '-c',
                                 "SELECT rolreplication FROM pg_roles WHERE rolname='fixture_collector'").stdout.strip()
            assert wal == 'logical' and replicates == 't' and published == ['orders']
            subprocess.run([browser, '-B', str(ROOT / 'db_explorer/verify_source_wizard_browser.py'), str(cert)],
                           input=json.dumps({'url': url, 'password': secret, 'count': source_count,
                                             'wal': wal, 'reader_replication': reader_replication == 't',
                                             'published': published,
                                             'hidden_id': f'table:{hidden_oid}', 'reader_csrf': r, 'admin_csrf': a,
                                             'admin_actor': ADMIN,
                                             'admin': {cookie.name: cookie.value for cookie in admin_cookies},
                                             'reader': {cookie.name: cookie.value for cookie in reader_cookies}}),
                           text=True, check=True, timeout=85)
            # The existing baseline exercises legacy admission separately. This
            # scenario intentionally keeps the wizard scope enabled throughout.
            assert secret not in compose('logs', '--no-color').stdout
            scan = """from pathlib import Path
import os, sys
secret = sys.stdin.buffer.read()
state = Path(os.environ['DB_EXPLORER_STATE_DIR'])
assert (state / 'sources.sqlite3').is_file()
assert all(secret not in path.read_bytes() for path in state.rglob('*') if path.is_file())
assert len(list((state / 'source-loads').glob('*/silver.sqlite'))) == 2
"""
            compose('exec', '-T', 'db-explorer', 'python', '-c', scan, payload=secret)
            assert compose('exec', '-T', 'pg', 'psql', '-U', 'postgres', '-At', '-c',
                           'SELECT count(*) FROM b5_fixture.gold').stdout.strip() == '2'
            assert compose('exec', '-T', 'pg', 'psql', '-U', 'postgres', '-At', '-c',
                           'SELECT count(*) FROM pg_replication_slots').stdout.strip() == '0'
            print('PASS U4c: no plaintext credential in temporary state or logs; first-load files and fixture mart remain.', flush=True)
            return
        def connect(request, csrf, username, id='source'):
            return request('/api/explorer/connect', {'id': id, 'username': username, 'password': secret}, csrf)
        assert connect(admin, a, 'fixture_reader')[0] == 403
        assert connect(reader, r, 'fixture_reader', 'unregistered')[0] == 404
        assert connect(reader, r, 'fixture_writer') == (403, {'error': 'read_only_required'})
        assert connect(reader, r, 'fixture_reader') == (200, {'status': 'connected', 'id': 'source', 'tls': 'verify-full'})
        def read(request, csrf, op, args=None, id='source'):
            return request('/api/explorer/read', {'id': id, 'op': op, 'args': args or {}}, csrf)
        assert read(admin, a, 'pg.tree')[0] == 403
        assert read(reader, r, 'query', {'sql': 'SELECT 1'})[0] == 404
        query_path = '/api/explorer/query'
        batch_statement = {'id': 'batch', 'sql': 'SELECT * FROM b5_fixture.gold ORDER BY event_day'}
        assert reader(query_path, batch_statement, '')[0] == 403
        assert admin(query_path, batch_statement, a)[0] == 403
        assert reader(query_path, batch_statement, r)[0] == (409 if verify_query else 404)
        status, body = read(reader, r, 'pg.tree')
        assert status == 200
        schema = next(item for item in body['data']['schemas'] if item['name'] == 'public')
        table = next(item for item in schema['tables'] if item['name'] == 'items')
        direct = compose('exec', '-T', 'pg', 'psql', '-U', 'postgres', '-At', '-c',
                         "SELECT count(*) FROM information_schema.tables WHERE table_schema = 'public' AND table_type = 'BASE TABLE';").stdout.strip()
        assert schema['counts']['tables'] == int(direct)
        status, body = read(reader, r, 'pg.describe', {'object_id': table['id']})
        assert status == 200 and body['data']['columns'][0]['primary_key']
        ddl_status, ddl_body = read(reader, r, 'pg.definition', {'object_id': table['id']})
        assert ddl_status == 200 and ddl_body['data']['source'] == 'registered_table_ddl'
        if verify_ddl:
            result = ddl_body['data']
            expected_bindings = ddl_bindings[0]
            assert result['status'] == 'ok'
            assert result['original'] == {'text': ORIGINAL_DDL, 'sha256': expected_bindings['original']['sha256']}
            assert result['changes'] == [
                {'text': sql, 'sha256': entry['sha256'], 'revision': entry['revision']}
                for sql, entry in zip(CHANGED_DDL, expected_bindings['changes'], strict=True)
            ]
            assert 'label' in {col['name'] for col in body['data']['columns']}
            print('PASS HTTPS table DDL: byte-preserved original and two applied revisions in registered order.', flush=True)
        else:
            assert ddl_body['data'] == {'source': 'registered_table_ddl', 'status': 'missing',
                                        'original': None, 'changes': []}
        for name, expected_status in (('no_ddl_history', 200), ('no_ddl_permission', 403)):
            oid = next(item['id'] for item in schema['tables'] if item['name'] == name)
            status, result = read(reader, r, 'pg.definition', {'object_id': oid})
            assert status == expected_status
            if status == 200:
                assert result['data']['status'] == 'missing' and result['data']['original'] is None
        status, body = read(reader, r, 'pg.preview', {'object_id': table['id'], 'limit': 250, 'sort_by': 'id'})
        assert status == 200 and note not in json.dumps(body)
        preview = body['data']
        expected = compose('exec', '-T', 'pg', 'psql', '-U', 'postgres', '-At', '-c',
                           'SELECT id FROM public.items ORDER BY id LIMIT 200;').stdout.splitlines()
        assert [entry['id'] for entry in preview['rows']] == [int(item) for item in expected]
        assert preview['limit_reached'] and preview['masked_columns'] == ['private_note']
        assert all(entry['private_note'] is None for entry in preview['rows'])
        # F-33: compare the new page and ordering through the deployed HTTPS API.
        for offset, descending, expected in ((0, False, range(1, 21)), (20, False, range(21, 41)),
                                              (0, True, range(250, 230, -1))):
            code, simple = read(reader, r, 'pg.simple_preview', {
                'object_id': table['id'], 'offset': offset, 'search': '',
                'sort_by': 'id', 'descending': descending,
            })
            assert code == 200 and simple['data']['offset'] == offset
            assert [entry['id'] for entry in simple['data']['rows']] == list(expected)
            assert simple['data']['has_more'] and all(entry['private_note'] is None for entry in simple['data']['rows'])
        code, simple = read(reader, r, 'pg.simple_preview', {
            'object_id': table['id'], 'offset': 0, 'search': note,
        })
        assert code == 200 and simple['data']['rows'] == [], 'masked text must not be searchable'
        code, simple = read(reader, r, 'pg.simple_preview', {
            'object_id': table['id'], 'offset': 0, 'search': '250',
        })
        assert code == 200 and [entry['id'] for entry in simple['data']['rows']] == [250]
        view_id = next(item['id'] for item in schema['views'] if item['name'] == 'items_view')
        rejected, _ = read(reader, r, 'pg.simple_preview', {'object_id': view_id, 'offset': 0, 'search': ''})
        assert isinstance(rejected, int) and 400 <= rejected < 500
        print('PASS HTTPS simple preview: bounded sorted pages and masked search exclusion.', flush=True)
        assert read(reader, r, 'pg.exact_count', {'object_id': table['id']}) == (200, {'data': {'row_count': 250}})
        print('PASS HTTPS operating catalog versus direct PostgreSQL: tree count, PK, first 200 IDs, row cap and mask.', flush=True)
        ok, connected = connect(reader, r, 'fixture_reader', 'batch')
        assert ok == 200 and (connected.get('queryAvailable') is True) == verify_query
        if verify_query:
            assert reader(query_path, {**batch_statement, 'id': 'source'}, r)[0] == 404
            query_status, response = reader(query_path, batch_statement, r)
            data = response.get('data', {})
            assert query_status == 200 and data.get('status') == 'success', (query_status, response)
            assert data['columns'] == ['event_day', 'event_count']
            assert data['rows'] == [['2026-12-01', 42], ['2026-12-02', 56]]
            for sql in ('DELETE FROM b5_fixture.gold', 'SELECT amount_minor_sum FROM b5_fixture.gold'):
                http_status, response = reader(query_path, {**batch_statement, 'sql': sql}, r)
                assert http_status == 200 and response['data']['status'] == 'rejected'
                assert response['data']['rows'] == []
            print('PASS HTTPS batch query: lease and CSRF, direct values, denied write and masked projection.', flush=True)
            # One owned fixture connection holds the lock; no untrusted SQL is sent to it.
            with ThreadPoolExecutor(max_workers=1) as pool:
                lock = pool.submit(compose, 'exec', '-T', 'pg', 'psql', '-U', 'postgres', '-v', 'ON_ERROR_STOP=1',
                                   payload='BEGIN; LOCK TABLE b5_fixture.gold IN ACCESS EXCLUSIVE MODE; '
                                           'SELECT pg_sleep(12); ROLLBACK;', timeout=17)

                def lock_ready():
                    observed = compose('exec', '-T', 'pg', 'psql', '-U', 'postgres', '-At', '-c',
                                       "SELECT EXISTS (SELECT FROM pg_locks WHERE granted AND "
                                       "mode='AccessExclusiveLock' AND relation='b5_fixture.gold'::regclass)")
                    if observed.stdout.strip() != 't':
                        raise OSError('owned fixture lock is not granted yet')
                    return True

                assert retry(lock_ready)
                result_status, blocked = reader(query_path, batch_statement, r)
                assert result_status == 200 and blocked['data']['status'] == 'timeout', blocked
                assert blocked['data']['reason'] == 'timeout' and blocked['data']['rows'] == []
                lock.result()
            result_status, recovered = reader(query_path, batch_statement, r)
            assert result_status == 200 and recovered['data']['rows'] == data['rows']
            print('PASS HTTPS batch query: server stopped a blocked statement and the lease recovered.', flush=True)
        status, batch = read(reader, r, 'batch.list', id='batch')
        assert status == 200 and {row['mart_id'] for row in batch['data']['marts']} == {
            'fixture-mart', 'published-custom', 'daily_event_totals'}
        status, method = read(reader, r, 'batch.method', {'binding_id': 'fixture-binding', 'mart_id': 'fixture-mart'}, id='batch')
        assert status == 200 and method['data']['status'] == 'ok' and method['data']['sql'] == APPROVED_SQL
        print('PASS batch method: registered YAML digest and exact approved SQL served through read-only mount.', flush=True)
        args = {'binding_id': 'published-binding', 'mart_id': 'published-custom'}
        status, published_custom = read(reader, r, 'batch.build_sql', args, id='batch')
        assert status == 200 and published_custom['data']['status'] == 'ok', published_custom
        built_custom = published_custom['data']
        assert built_custom['full']['sql'].encode() == primary
        assert built_custom['full']['sql_sha256'] == sha256(primary).hexdigest()
        assert built_custom['cross_validation']['sql'].encode() == CROSS_SQL
        assert built_custom['full']['summary']['sources'] == ['orders']
        print('PASS F-36 HTTPS custom: exact approved bytes/hash and cross SQL for a verified disposable publication.', flush=True)
        publish_ref = custom['publish_ref']
        def replace_custom_body(body):
            assert '$custom$' not in body
            compose('exec', '-T', 'pg', 'psql', '-U', 'postgres', '-v', 'ON_ERROR_STOP=1', '-c',
                f"UPDATE b5_fixture.refresh_stage SET body = $custom${body}$custom$ WHERE ref = '{publish_ref}'")
        replace_custom_body('{}')
        try:
            status, tampered_custom = read(reader, r, 'batch.build_sql', args, id='batch')
            assert status == 200 and tampered_custom['data'] == {'status': 'missing', 'reason': 'invalid_execution_evidence'}
        finally:
            replace_custom_body(custom['publish_body'])
        print('PASS F-36 HTTPS custom: approved SQL remains hidden when publication evidence is corrupted.', flush=True)
        published_mart = {'binding_id': 'b5-binding', 'mart_id': 'daily_event_totals'}
        status, shape = read(reader, r, 'batch.structure', published_mart, id='batch')
        assert status == 200 and shape['data']['status'] == 'ok'
        assert [(column['name'], column['masked']) for column in shape['data']['columns']] == [
            ('event_day', False), ('event_count', False), ('amount_minor_sum', True)]
        status, result = read(reader, r, 'batch.preview', {**published_mart, 'sort_by': 'event_day'}, id='batch')
        assert status == 200 and result['data']['status'] == 'ok'
        direct_counts = compose('exec', '-T', 'pg', 'psql', '-U', 'postgres', '-At', '-c',
                                'SELECT event_count FROM b5_fixture.gold ORDER BY event_day').stdout.splitlines()
        assert [row['event_count'] for row in result['data']['rows']] == [int(value) for value in direct_counts]
        assert result['data']['masked_columns'] == ['amount_minor_sum']
        assert all(row['amount_minor_sum'] is None for row in result['data']['rows'])
        publication_oracle = compose('exec', '-T', 'pg', 'psql', '-U', 'postgres', '-At', '-c',
            "SELECT published_at::text, quality_passed, quality_ref FROM ctl.refresh_run "
            f"WHERE binding_id = 'b5-binding' AND candidate_ref = '{b5_head}'").stdout.strip().split('|')
        status, simple_mart = read(reader, r, 'batch.simple_preview',
                                   {**published_mart, 'offset': 0, 'search': '42'}, id='batch')
        assert status == 200 and simple_mart['data']['status'] == 'ok'
        pub = simple_mart['data']['publication']
        assert datetime.fromisoformat(pub['published_at']) == datetime.fromisoformat(publication_oracle[0])
        assert pub['quality_passed'] is (publication_oracle[1] == 't')
        assert pub['quality_ref'] == publication_oracle[2]
        assert [row['event_count'] for row in simple_mart['data']['rows']] == [42]
        print('PASS F-35 API: simple mart publication timestamp and quality match ctl directly.', flush=True)
        status, overview = read(reader, r, 'batch.overview', published_mart, id='batch')
        assert status == 200 and overview['data']['row_count'] == {'status': 'ok', 'value': len(direct_counts)}
        assert overview['data']['mart']['published_version'] == b5_head and overview['data']['grain'] == 'day'
        status, build_sql = read(reader, r, 'batch.build_sql', published_mart, id='batch')
        assert status == 200 and build_sql['data']['published_version'] == b5_head, build_sql
        assert build_sql['data']['full']['reason'] == 'full_sql_not_recorded'
        built = build_sql['data']['incremental']
        assert built['sql'] == b5_statement and built['sql_sha256'] == sha256(b5_statement.encode()).hexdigest()
        assert built['summary']['sources'] == ['silver.b5_data_path_runs', 'silver.events_common']
        assert [j['condition'] for j in built['summary']['joins']] == [
            'current.run_id = run.run_id', 'e.run_id = run.run_id', 'a.event_day = e.event_day']
        print('PASS F-36 HTTPS B5 receipt fixture: publication, exact SQL/hash, source relations, join keys and missing full SQL.', flush=True)
        # Change only the disposable receipt after the positive control, then
        # restore its exact body for the independent Chromium probe below.
        original_body = compose('exec', '-T', 'pg', 'psql', '-U', 'postgres', '-At', '-c',
            f"SELECT body FROM b5_fixture.refresh_stage WHERE ref = '{b5_head}'").stdout.removesuffix('\n')
        assert '$receipt$' not in original_body
        def replace_candidate(body):
            compose('exec', '-T', 'pg', 'psql', '-U', 'postgres', '-v', 'ON_ERROR_STOP=1', '-c',
                f"UPDATE b5_fixture.refresh_stage SET body = $receipt${body}$receipt$ WHERE ref = '{b5_head}'")
        damaged = json.loads(original_body)
        damaged['payload']['build_sql']['sql'] += '\n'
        replace_candidate(json.dumps(damaged))
        try:
            status, corrupt = read(reader, r, 'batch.build_sql', published_mart, id='batch')
            assert status == 200 and corrupt['data'] == {'status': 'missing', 'reason': 'invalid_execution_evidence'}
        finally:
            replace_candidate(original_body)
        print('PASS F-36 HTTPS B5 receipt fixture: query text withheld after candidate tampering.', flush=True)
        status, history = read(reader, r, 'batch.history', published_mart, id='batch')
        assert status == 200 and history['data']['runs'][0]['data_interval'] == {
            'status': 'ok', 'start': '2026-12-01T00:00:00+00:00', 'end': '2026-12-02T00:00:00+00:00'}
        status, quality = read(reader, r, 'batch.quality', published_mart, id='batch')
        verdict = quality['data']['runs'][0]
        assert status == 200 and verdict['status'] == 'ok' and verdict['passed'] is True
        assert verdict['individual_checks'] is None
        print('PASS published batch mart: structure, bound rows, mask, head and count match direct PostgreSQL.', flush=True)
        print('PASS published batch receipts: verified scheduler data interval and aggregated quality verdict; no invented individual results.', flush=True)
        if realtime:
            assert connect(reader, r, 'fixture_writer', 'realtime') == (403, {'error': 'read_only_required'})
            rt_status, rt_connection = connect(reader, r, 'fixture_reader', 'realtime')
            assert rt_status == 200 and rt_connection['id'] == 'realtime' and rt_connection['tls'] == 'disable'
            assert (rt_connection.get('queryAvailable') is True) == verify_rt_query
            if verify_rt_query:
                statement = 'SELECT * FROM "rt"."events_1m" WHERE revision = 18446744073709551615 LIMIT 20'
                query_status, response = reader(query_path, {'id': 'realtime', 'sql': statement}, r)
                data = response.get('data', {})
                assert query_status == 200 and data.get('status') == 'success', (query_status, response)
                assert data['columns'] == ['window_start', 'window_end', 'dimension', 'revision',
                                           'status', 'updated_at', 'job_version']
                direct_rows = clickhouse('SELECT window_start, window_end, dimension, revision, status, updated_at, '
                                         'job_version FROM rt.events_1m WHERE revision = 18446744073709551615').stdout.strip().split('\t')
                assert data['rows'] == [direct_rows]
                for statement in ('SELECT result FROM rt.events_1m', 'SELECT * FROM rt.window_revisions',
                                  'DELETE FROM rt.events_1m'):
                    query_status, response = reader(query_path, {'id': 'realtime', 'sql': statement}, r)
                    assert query_status == 200 and response['data']['status'] == 'rejected'
                    assert response['data']['rows'] == []
                print('PASS HTTPS realtime query: direct values, exact UInt64, denied write, backing table and masked column.', flush=True)
            status, body = read(reader, r, 'rt.list', id='realtime')
            assert status == 200 and body['data']['marts'] == [
                'rt.events_1m', 'rt.revenue_1m', 'rt.active_users_5m', 'rt.top_products_5m']
            status, body = read(reader, r, 'rt.latest', {'name': 'rt.events_1m'}, id='realtime')
            assert status == 200
            direct = clickhouse('SELECT status,window_start,window_end,updated_at FROM rt.events_1m ORDER BY status').stdout
            expected = {row[0]: tuple(map(int, row[1:])) for row in (line.split('\t') for line in direct.splitlines())}
            for label in ('provisional', 'final'):
                window = body['data'][label]
                assert tuple(window[key] for key in ('window_start', 'window_end', 'updated_at')) == expected[label]
            print('PASS HTTPS realtime catalog: four registered views and latest windows match direct ClickHouse.', flush=True)
        if browser := os.environ.get('DBX_VERIFY_BROWSER_PYTHON'):
            subprocess.run([browser, '-B', str(ROOT / 'db_explorer/verify_explorer_browser.py'), str(cert)],
                           input=json.dumps({'url': url, 'password': secret, 'masked_value': note, 'realtime': realtime,
                                             'query_enabled': verify_query,
                                             'rt_query_enabled': verify_rt_query,
                                             'expected_ddl': ddl_body['data'],
                                             'build_sql': b5_statement,
                                             'custom_build_sql': {'full': primary.decode(), 'cross': CROSS_SQL.decode()},
                                             'cookies': {cookie.name: cookie.value for cookie in reader_cookies}}),
                           text=True, check=True, timeout=45)
        for target, port in ((pins['db-source'], '5432'), (pins['mail'], '4465')):
            probe = '''import socket,sys
try:
    with socket.create_connection((sys.argv[1],int(sys.argv[2])), 1): pass
except OSError: raise SystemExit(1)
'''
            assert compose('exec', '-T', 'egress', 'python', '-c', probe, target, port).returncode == 0
            assert compose('exec', '-T', 'db-explorer', 'python', '-c', probe, target, port, checked=False).returncode == 1
        assert json.loads(compose('exec', '-T', 'db-explorer', 'python', '-c',
                                  'import json,os;print(json.dumps(os.listdir("/sys/class/net")))').stdout) == ['lo']
        for service in ('db-explorer', 'pg', 'sink', 'egress', *(['clickhouse-fixture'] if realtime else [])):
            container = compose('ps', '-q', service).stdout.strip()
            ports = subprocess.check_output(['docker', 'inspect', '-f', '{{json .HostConfig.PortBindings}}', container], text=True)
            assert not json.loads(ports)
        snapshot = compose('logs', '--no-color').stdout
        assert secret not in snapshot
        for route in ('users', 'events', 'connections'):
            status, value = admin('/api/admin/' + route)
            assert status == 200 and secret not in json.dumps(value) and 'fixture_reader' not in json.dumps(value)
        scanner = '''import os,sys\nneedle=sys.stdin.buffer.read()\nfor root,dirs,files in os.walk('/'):\n if root=='/': dirs[:]=[d for d in dirs if d not in ('dev','sys','proc')]\n for name in files:\n  p=os.path.join(root,name)\n  if not os.path.isfile(p) or os.path.islink(p): continue\n  try:\n   with open(p,'rb') as source:\n    window=b''\n    while data:=source.read(65536):\n     window+=data\n     if needle in window: raise SystemExit(3)\n     window=window[-len(needle):]\n  except PermissionError: pass\n'''
        compose('exec', '-T', 'db-explorer', 'python', '-c', scanner, payload=secret)
        compose('stop', 'egress')
        assert connect(reader, r, 'fixture_reader')[0] == 503
        if realtime:
            assert connect(reader, r, 'fixture_reader', 'realtime')[0] == 503
        assert admin('/healthz')[0] == 200
        profile_name = 'realtime' if realtime else 'basic'
        engines = 'TLS PostgreSQL and internal ClickHouse' if realtime else 'TLS PostgreSQL'
        print(f'PASS {profile_name}: Compose HTTPS, local TLS SMTP, {engines}; writer, unknown target and direct TCP denied; no DB port or credential match; relay stop fails closed.')
    finally:
        compose('down', '-v', timeout=35)
        assert not compose('ps', '-aq').stdout.strip()
        print('Cleaned up:', project, flush=True)


if __name__ == '__main__':
    if sys.argv[1:] == ['sink']:
        serve_sink()
    elif sys.argv[1:] in ([], ['basic'], ['realtime']):
        with TemporaryDirectory(prefix='dbx-deployed-') as folder:
            verify(Path(folder), realtime=sys.argv[1:] != ['basic'])
    else:
        raise SystemExit('unexpected arguments')
