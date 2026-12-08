"""Verify the I1-08 mart list and exact counts in an isolated HTTPS Chromium session."""
import argparse
import base64
from datetime import datetime, timezone
from hashlib import sha256
import json
import os
from pathlib import Path
import re
import subprocess
from tempfile import TemporaryDirectory
from urllib.parse import urlsplit
from uuid import uuid4

from playwright.sync_api import expect, sync_playwright

from verify_deployed import (
    ADMIN, READER, ROOT, https_fixture_client, login_fixture_user, retry, tls_fixture,
)


RETAIL_SCHEMA = 'gold_online_retail_ii'
RETAIL_COUNTS = {'daily_sales': 604, 'order_tier': 45336, 'orders_by_tier': 1}
WINDOW_SIZES = {'events_1m': 60000, 'revenue_1m': 60000,
                'active_users_5m': 300000, 'top_products_5m': 300000}
SINK_SCRIPT = Path(__file__).with_name('verify_deployed.py').resolve()
READER_ROLE = 'fixture_reader'


def retail_fixture():
    generation = 'airflow:' + sha256(b'i108 synthetic generation').hexdigest()
    ref = generation + ':publish:' + sha256(b'i108 synthetic publication').hexdigest()
    receipt = json.dumps({
        'version': 1, 'generation': generation, 'publication_ref': ref,
        'quality': {'passed': True},
        'input': {'generation': generation, 'binding': {'source_id': 'online_retail_ii'},
                  'binding_id': sha256(b'i108 synthetic binding').hexdigest()},
    })
    return f"""
        BEGIN;
        INSERT INTO {RETAIL_SCHEMA}.rows
        SELECT 'daily_sales', (date '2009-12-01' + n)::text,
               jsonb_build_array(100, 3, 1200.45, 14.20, 96)
        FROM generate_series(0, {RETAIL_COUNTS['daily_sales'] - 1}) AS n
        UNION ALL
        SELECT 'order_tier', 'order-' || to_char(n, 'FM000000'),
               jsonb_build_array('2010-01-01T02:00:00Z', 'standard', '2010-01-01T00:00:00Z',
                                 NULL, 'source', 'simulated_change', 'simulated_change')
        FROM generate_series(1, {RETAIL_COUNTS['order_tier']}) AS n
        UNION ALL
        SELECT 'orders_by_tier', 'standard',
               jsonb_build_array({RETAIL_COUNTS['order_tier']}, 'simulated_change');
        INSERT INTO retail_gold_ctl.publication VALUES (1, '{generation}', '{receipt}');
        UPDATE retail_gold_ctl.head SET version = 1, receipt = '{receipt}' WHERE singleton;
        COMMIT;
        GRANT USAGE ON SCHEMA {RETAIL_SCHEMA}, retail_gold_ctl TO {READER_ROLE};
        GRANT SELECT ON retail_gold_ctl.head, retail_gold_ctl.publication,
            {', '.join(f'{RETAIL_SCHEMA}.{name}' for name in RETAIL_COUNTS)} TO {READER_ROLE};
    """


def windows_fixture(password):
    revisions = []
    for rows, (name, size) in enumerate(WINDOW_SIZES.items(), start=2):
        for index in range(1, rows + 1):
            start, end = index * size, (index + 1) * size
            status = 'provisional' if index == rows else 'final'
            revisions.append((name, start, end, 'key', 2, '{}', status, end, 'i108-fixture'))
        # An earlier revision of the final window must disappear from the serving count.
        revisions.append((name, size, 2 * size, 'key', 1, '{}', 'provisional', size, 'i108-fixture'))
    return f"""
        INSERT INTO rt.window_revisions VALUES {', '.join(map(repr, revisions))};
        CREATE USER {READER_ROLE} IDENTIFIED WITH sha256_password BY '{password}' SETTINGS readonly=2;
        GRANT SELECT ON rt.* TO {READER_ROLE};
    """


def direct_retail(psql):
    views = psql('elp-mart-db', 'elp_mart', f"""
        SET ROLE {READER_ROLE};
        SELECT table_name FROM information_schema.views WHERE table_schema = '{RETAIL_SCHEMA}'
        ORDER BY table_name;
    """)
    assert set(views) == set(RETAIL_COUNTS), views
    selects = ' UNION ALL '.join(
        f"SELECT '{name}', count(*) FROM {RETAIL_SCHEMA}.{name}" for name in views
    )
    publication, *counts = psql('elp-mart-db', 'elp_mart', f"""
        BEGIN ISOLATION LEVEL REPEATABLE READ READ ONLY;
        SET LOCAL ROLE {READER_ROLE};
        SELECT h.version, p.generation, h.receipt->>'publication_ref'
        FROM retail_gold_ctl.head h JOIN retail_gold_ctl.publication p USING (version)
        WHERE h.singleton AND h.receipt = p.receipt;
        {selects};
        COMMIT;
    """)
    version, generation, ref = publication.split('|')
    counts = {name: int(count) for name, count in (line.split('|') for line in counts)}
    assert counts == RETAIL_COUNTS, counts
    return version, generation, ref, counts


def direct_windows(clickhouse):
    views = clickhouse("""
        SELECT concat(database, '.', name) FROM system.tables
        WHERE database = 'rt' AND engine = 'View' ORDER BY name
    """)
    assert set(views) == {f'rt.{name}' for name in WINDOW_SIZES}, views
    counts, samples = {}, {}
    for view in views:
        counts[view] = int(clickhouse(f'SELECT count(*) FROM {view}')[0])
        samples[view] = [line.split('\t') for line in clickhouse(f"""
            SELECT status, window_start, window_end, updated_at, job_version FROM {view}
            ORDER BY window_start DESC LIMIT 1 BY status
        """)]
    assert sorted(counts.values()) == [2, 3, 4, 5], counts
    assert all({row[0] for row in rows} == {'provisional', 'final'} for rows in samples.values())
    return counts, samples


def verify_browser(url, cert, capture, password, retail, windows, executable):
    origin = urlsplit(url)
    assert origin.scheme == 'https' and origin.hostname == '127.0.0.1' and origin.port
    public_key = subprocess.check_output(['openssl', 'x509', '-in', cert, '-pubkey', '-noout'])
    der = subprocess.check_output(['openssl', 'pkey', '-pubin', '-outform', 'DER'], input=public_key)
    pin = base64.b64encode(sha256(der).digest()).decode()
    with sync_playwright() as runtime:
        browser = runtime.chromium.launch(executable_path=executable,
                                          args=[f'--ignore-certificate-errors-spki-list={pin}'])
        try:
            page = browser.new_page(viewport={'width': 1360, 'height': 960})
            page.set_default_timeout(10000)
            errors = []
            page.on('pageerror', lambda error: errors.append(str(error)))
            assert page.goto(url).status == 200
            login = page.locator('#login-view')
            login.get_by_label('이메일 주소', exact=True).fill(READER)
            login.get_by_role('button', name='인증 번호 받기', exact=True).click()
            code = retry(lambda: capture.joinpath(READER).read_text())
            login.get_by_label('인증 번호', exact=True).fill(code)
            login.get_by_role('button', name='로그인', exact=True).click()
            expect(page.locator('#session-email')).to_have_text(READER)
            verify_marts(page, password, retail, windows)
            assert not errors, errors
        finally:
            browser.close()


def verify_marts(page, password, retail, windows):
    def connect(tab, target):
        prefix = f'#explorer-{tab}'
        page.locator(prefix + '-connection').select_option(target)
        page.locator(prefix + '-username').fill(READER_ROLE)
        password_input = page.locator(prefix + '-password')
        password_input.fill(password)
        panel = page.locator(prefix + '-panel')
        panel.get_by_role('button', name='연결', exact=True).click()
        expect(panel).to_contain_text('연결됨 · 읽기 전용')
        expect(password_input).to_have_value('')
        return panel.get_by_role('region', name='개체 탐색'), panel.get_by_role('region', name='개체 상세')

    def mart_list(tree, names):
        expect(tree.locator('.marts-object')).to_have_count(len(names))
        for name in names:
            expect(mart_button(tree, name)).to_be_visible()

    def mart_button(tree, name):
        return tree.get_by_role('button', name=re.compile(rf'^{re.escape(name)}(?:\s|$)'))

    def field(region, label):
        locator = region.get_by_text(label, exact=True).and_(region.locator('dt'))
        return locator.locator('xpath=following-sibling::*[1][self::dd]')

    def check_count(value, count, text):
        expect(value).to_be_visible()
        expect(value).to_have_text(text)
        assert int(value.inner_text().removesuffix('행').replace(',', '')) == count

    operating, _ = connect('operational', 'ops_i108')
    expect(operating.get_by_role('button', name='orders', exact=True)).to_be_visible()
    page.get_by_role('tab', name='데이터 마트 DB', exact=True).click()
    mode = page.get_by_role('switch', name='전문가 모드')
    if mode.get_attribute('aria-checked') == 'false':
        mode.click()
    version, generation, ref, retail_counts = retail
    tree, details = connect('mart', 'retail_i108')
    tree.get_by_text(f'배치 마트 ({len(retail_counts)})', exact=True).click()
    tree.get_by_text(f'online_retail_ii · 마트 ({len(retail_counts)})', exact=True).click()
    mart_list(tree, retail_counts)
    for name, count in retail_counts.items():
        mart_button(tree, name).click()
        expect(field(details, '마트 이름')).to_have_text(name)
        expect(field(details, '게시 버전')).to_have_text(version)
        expect(field(details, '게시 세대')).to_have_text(generation)
        check_count(field(details, '행 수'), count, str(count))
        print(f'PASS Chromium Retail {RETAIL_SCHEMA}.{name}: UI = SQL = {count:,}', flush=True)
    print(f'Retail publication version {version}, ref {ref}', flush=True)

    counts, samples = windows
    tree, details = connect('mart', 'windows_i108')
    tree.get_by_text(f'실시간 마트 ({len(counts)})', exact=True).click()
    mart_list(tree, counts)
    for name, count in counts.items():
        mart_button(tree, name).click()
        expect(details.get_by_role('heading', name=name, exact=True)).to_be_visible()
        check_count(field(details, '정확한 행 수'), count, f'{count:,}행')
        for status, start, end, updated, job_version in samples[name]:
            label = {'final': '확정', 'provisional': '잠정'}[status]
            title = details.get_by_role('heading', name=f'최신 {label} 창 (UTC)', exact=True)
            sample = title.locator('xpath=following-sibling::*[1][self::dl]')
            for key, epoch in (('창 시작', start), ('창 종료', end), ('갱신 시각', updated)):
                timestamp = datetime.fromtimestamp(int(epoch) / 1000, timezone.utc)
                value = timestamp.isoformat(timespec='milliseconds').replace('+00:00', 'Z')
                expect(field(sample, key)).to_have_text(value)
            expect(field(sample, '작업 버전')).to_have_text(job_version)
        print(f'PASS Chromium ClickHouse {name}: UI = SQL = {count:,}; latest final and provisional windows match',
              flush=True)


def verify(stage, schema, chromium):
    project = 'dbx-i108-' + uuid4().hex[:12]
    subnet = f'10.231.{int(project[-2:], 16)}'
    pins = {key: f'{subnet}.{index}' for key, index in
            [('db-ops_i108', 51), ('db-retail_i108', 52), ('db-windows_i108', 53), ('mail', 54)]}
    cert, key = tls_fixture(stage, 'elp-ops-db', 'elp-mart-db')
    cert.chmod(0o444)
    password = uuid4().hex
    connections = [
        dict(id='ops_i108', name='Operational fixture', engine='postgresql', tab='operational',
             host='elp-ops-db', port=5432, database='elp_ops', tls='verify-full'),
        dict(id='retail_i108', name='Retail fixture', engine='postgresql', tab='mart',
             host='elp-mart-db', port=5432, database='elp_mart', tls='verify-full'),
        dict(id='windows_i108', name='Windows fixture', engine='clickhouse', tab='mart',
             host='clickhouse', port=8123, database='rt', tls='disable'),
    ]
    install = stage / 'install.json'
    install.write_text(json.dumps({
        'admin_email': ADMIN,
        'mail': {'provider': 'smtp', 'from_email': 'sender@fixture.test', 'smtp_host': 'sink',
                 'smtp_security': 'tls', 'smtp_port': 4465},
        'connections': connections, 'retail_mart_connections': ['retail_i108'],
    }))
    pin_file = stage / 'pins.json'
    pin_file.write_text(json.dumps(pins))
    for path in (install, pin_file):
        path.chmod(0o444)
    fixture_mount = f'{stage}:/fixture:ro'

    def postgres(database):
        return {
            'image': 'postgres:18.7', 'pull_policy': 'never',
            'environment': {'POSTGRES_DB': database, 'POSTGRES_PASSWORD': uuid4().hex},
            'volumes': [fixture_mount],
            'command': ['sh', '-ec', 'install -o postgres -m 600 /fixture/key.pem /tmp/key.pem; '
                        'install -o postgres -m 644 /fixture/cert.pem /tmp/cert.pem; '
                        'exec docker-entrypoint.sh postgres -c ssl=on -c ssl_cert_file=/tmp/cert.pem '
                        '-c ssl_key_file=/tmp/key.pem'],
        }

    upstreams = stage / 'upstreams.json'
    upstreams.write_text(json.dumps({'services': {
        'elp-ops-db': postgres('elp_ops'),
        'elp-mart-db': postgres('elp_mart'),
        'clickhouse': {
            'image': 'clickhouse/clickhouse-server:25.3', 'pull_policy': 'never',
            'environment': {'CLICKHOUSE_DB': 'rt', 'CLICKHOUSE_USER': 'rt_local',
                            'CLICKHOUSE_PASSWORD': uuid4().hex, 'CLICKHOUSE_DEFAULT_ACCESS_MANAGEMENT': '1'},
        },
        'sink': {
            'image': 'python:3.13.13-slim', 'pull_policy': 'never',
            'networks': {'databases': {'ipv4_address': pins['mail']}},
            'volumes': [fixture_mount, f'{stage / "capture"}:/capture', f'{SINK_SCRIPT}:/fixture_sink.py:ro'],
            'command': ['python', '-B', '/fixture_sink.py', 'sink'],
        },
        'db-explorer': {'environment': {'PGSSLROOTCERT': '/tls/tls.crt', 'SSL_CERT_FILE': '/tls/tls.crt'}},
    }}))
    ingress = stage / 'ingress.json'
    ingress.write_text(json.dumps({'services': {'ingress': {
        'ports': [{'target': 8443, 'published': '0', 'host_ip': '127.0.0.1'}],
    }}}))
    env = {k: v for k, v in os.environ.items()
           if not k.startswith(('COMPOSE_', 'DB_EXPLORER_', 'I1_DBX_'))}
    env.update(DB_EXPLORER_CERT_FILE=str(cert), DB_EXPLORER_KEY_FILE=str(key),
               DB_EXPLORER_CONFIG_FILE=str(install), DB_EXPLORER_PINS_FILE=str(pin_file),
               DB_EXPLORER_MAIL_SECRET_DIR=str(stage / 'mail'), DB_EXPLORER_DATABASE_SUBNET=f'{subnet}.0/24',
               I1_DBX_OPS_IP=pins['db-ops_i108'], I1_DBX_MART_IP=pins['db-retail_i108'],
               I1_DBX_CLICKHOUSE_IP=pins['db-windows_i108'])
    prefix = ['docker', 'compose', '--env-file', '/dev/null', '-p', project,
              '-f', ROOT / 'db_explorer/compose.yaml', '-f', upstreams,
              '-f', ROOT / 'db_explorer/compose.i1-retail.override.yaml', '-f', ingress]

    def compose(*args, payload=None, timeout=35):
        result = subprocess.run([*prefix, *args], env=env, cwd=ROOT, input=payload,
                                capture_output=True, text=True, timeout=timeout)
        if result.returncode:
            if payload is None:
                print(result.stderr, flush=True)
            result.check_returncode()
        return result.stdout

    def psql(service, database, sql):
        return compose('exec', '-T', service, 'psql', '-XqAt', '-U', 'postgres', '-d', database,
                       '-v', 'ON_ERROR_STOP=1', payload=sql).splitlines()

    def clickhouse(sql):
        return compose('exec', '-T', 'clickhouse', 'sh', '-ec',
                       'exec clickhouse-client --user "$CLICKHOUSE_USER" --password "$CLICKHOUSE_PASSWORD" --multiquery',
                       payload=sql).splitlines()

    print('Owned fixture:', project, flush=True)
    try:
        compose('up', '-d', '--build', timeout=150)
        explorer = compose('ps', '-q', 'db-explorer').strip()
        mode = subprocess.check_output(['docker', 'inspect', '-f', '{{.HostConfig.NetworkMode}}', explorer],
                                       text=True).strip()
        assert mode == 'none', mode
        for service, db in [('elp-ops-db', 'elp_ops'), ('elp-mart-db', 'elp_mart')]:
            retry(lambda: compose('exec', '-T', service, 'pg_isready', '-h', '127.0.0.1'))
            psql(service, db, f"""
                REVOKE TEMP ON DATABASE {db} FROM PUBLIC;
                CREATE ROLE {READER_ROLE} LOGIN PASSWORD '{password}';
            """)
        psql('elp-ops-db', 'elp_ops', f"""
            CREATE SCHEMA retail;
            CREATE TABLE retail.orders (id integer PRIMARY KEY);
            INSERT INTO retail.orders VALUES (1);
            GRANT USAGE ON SCHEMA retail TO {READER_ROLE};
            GRANT SELECT ON retail.orders TO {READER_ROLE};
        """)
        psql('elp-mart-db', 'elp_mart', schema + '\n' + retail_fixture())
        retry(lambda: clickhouse('SELECT 1'))
        clickhouse((ROOT / 'realtime/clickhouse.sql').read_text() + windows_fixture(password))
        retail, windows = direct_retail(psql), direct_windows(clickhouse)

        url = 'https://' + compose('port', 'ingress', '8443').strip()
        admin, _ = https_fixture_client(url, cert)()
        assert retry(lambda: admin('/healthz')) == (200, {'status': 'ok'})
        csrf = login_fixture_user(stage, admin, ADMIN)
        assert admin('/api/admin/users', {'email': READER, 'action': 'add'}, csrf)[0] == 200
        verify_browser(url, cert, stage / 'capture', password, retail, windows, chromium)
        assert (retail, windows) == (direct_retail(psql), direct_windows(clickhouse))
        print('PASS I1-08: 3 Retail and 4 ClickHouse marts matched direct SQL before and after Chromium.',
              flush=True)
    finally:
        compose('down', '-v', '--rmi', 'local', timeout=50)
        assert not compose('ps', '-aq').strip()
        print('Cleaned up:', project, flush=True)


if __name__ == '__main__':
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--retail-schema', type=Path, required=True, help='Accepted I1-04 runtime/schema.sql')
    parser.add_argument('--chromium', help='Chromium path when using a system or preinstalled binary')
    args = parser.parse_args()
    schema = args.retail_schema.read_text()
    with TemporaryDirectory(prefix='dbx-i108-') as folder:
        verify(Path(folder), schema, args.chromium)
