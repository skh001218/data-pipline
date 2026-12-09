"""Exercise three real OTP sessions against the disposable HTTPS Compose fixture."""
import base64
from hashlib import sha256
import json
from pathlib import Path
import re
import subprocess
import sys
from time import monotonic, sleep
from urllib.parse import urlsplit

from playwright.sync_api import expect, sync_playwright

from verify_country_browser import expect_preview
from verify_deployed import https_fixture_client


EXPLORER = '/api/explorer/'
ENDPOINT_FIELDS = ('name', 'engine', 'tab', 'host', 'port', 'database', 'tls')


def api(page, path, *, status=200, body=None, csrf=None, error=None):
    result = page.evaluate("""async ({path, body, csrf}) => {
        const signal = AbortSignal.timeout(8000);
        const response = await fetch(path, body === null ? {signal} : {
            signal,
            method: 'POST',
            headers: {'Content-Type': 'application/json', 'X-CSRF-Token': csrf},
            body: JSON.stringify(body),
        });
        return {status: response.status, data: await response.json()};
    }""", {'path': path, 'body': body, 'csrf': csrf})
    diagnostic = (path, result['status'], result['data'].get('error'))
    assert result['status'] == status, diagnostic
    if error is not None:
        assert result['data'] == {'error': error}, diagnostic
    return result['data']


def login(page, fixture, email, role):
    response = page.goto(fixture['url'])
    assert response.status == 200 and response.url == fixture['url'] + '/'
    assert page.evaluate('window.isSecureContext')
    page.locator('#login-email').fill(email)
    with page.expect_response('**/api/auth/request') as sent:
        page.locator('#request-otp').click()
    assert sent.value.status == 202
    capture = Path(fixture['capture']) / email
    deadline = monotonic() + 10
    while monotonic() < deadline:
        if capture.is_file():
            code = capture.read_text()
            if re.fullmatch(r'[0-9]{6}', code):
                break
        sleep(0.05)
    else:
        raise AssertionError(f'Local SMTP fixture did not capture a valid OTP for {email}')
    page.locator('#login-otp').fill(code)
    with page.expect_response('**/api/auth/verify') as verified:
        page.locator('#verify-otp').click()
    assert verified.value.status == 200
    expect(page.locator('#session-email')).to_have_text(email)
    session = api(page, '/api/session')
    assert session['user']['email'] == email and session['user']['role'] == role
    assert session['userConnections'] is True
    cookies = page.context.cookies()
    assert any(cookie['name'] == '__Host-explorer-session' and cookie['secure']
               and cookie['httpOnly'] and cookie['sameSite'] == 'Strict' for cookie in cookies)
    return session['csrf']


def verify_admin(page, csrf, fixture):
    expect(page.get_by_role('heading', name='이용자 관리')).to_be_visible()
    expect(page.locator('#explorer-root')).to_be_hidden()
    expect(page.locator('#admin-source-panel')).to_be_hidden()
    expect(page.locator('#admin-connections-panel')).to_be_hidden()
    expect(page.locator('#admin-action option:enabled')).to_have_count(3)
    expect(page.locator('#admin-action option:enabled')).to_have_text(['작업 선택', '추가', '삭제'])
    for email in (fixture['viewer'], fixture['other_viewer']):
        page.locator('#admin-email').fill(email)
        page.locator('#admin-action').select_option('add')
        with page.expect_response(lambda response: response.url.endswith('/api/admin/users')
                                  and response.request.method == 'POST') as saved:
            page.get_by_role('button', name='적용', exact=True).click()
        assert saved.value.status == 200
        expect(page.locator('#admin-users')).to_contain_text(email)
    api(page, '/api/admin/connections', status=404, error='not_found')
    api(page, EXPLORER + 'connections', status=403, error='forbidden')
    for action, body in (('resolve', {}), ('register', {}), ('connect', {'id': 'source'}),
                         ('read', {'id': 'source', 'op': 'pg.tree', 'args': {}})):
        api(page, EXPLORER + action, status=403, body=body, csrf=csrf, error='forbidden')
    print('PASS admin UI/API: email add/delete controls, both viewer enrollments, no connection or source controls',
          flush=True)


def verify_revocation_and_logout(admin, viewer, other, fixture, certificate):
    email = fixture['other_viewer']
    capture = Path(fixture['capture'])
    # Remove the previous legitimate test delivery so a new one cannot be mistaken for it.
    (capture / email).unlink()
    admin.locator('#admin-email').fill(email)
    admin.locator('#admin-action').select_option('delete')
    with admin.expect_response(lambda response: response.url.endswith('/api/admin/users')
                               and response.request.method == 'POST') as deleted:
        admin.get_by_role('button', name='적용', exact=True).click()
    assert deleted.value.status == 200
    expect(admin.locator('#admin-users')).not_to_contain_text(email)
    assert api(other, '/api/session')['user'] is None
    api(other, EXPLORER + 'connections', status=403, error='forbidden')
    print('PASS administrator removed a viewer and immediately revoked the existing session', flush=True)

    for denied in (email, 'unregistered@fixture.test'):
        # Use fresh certificate-validated HTTPS clients to avoid a stale browser challenge or resend UI.
        request, _ = https_fixture_client(fixture['url'], certificate)()
        status, anonymous = request('/api/session')
        assert status == 200 and anonymous['user'] is None
        csrf = anonymous['csrf']
        assert request('/api/auth/request', {'email': denied}, csrf) == (202, {'status': 'accepted'})
        assert request('/api/auth/verify', {'email': denied, 'code': '123456'}, csrf) == (
            401, {'error': 'verification_failed'})
        assert request('/api/session')[1]['user'] is None
    assert {path.name for path in capture.iterdir()} == {fixture['admin'], fixture['viewer']}
    events = api(admin, '/api/admin/events')['events']
    for denied in (email, 'unregistered@fixture.test'):
        assert next(event for event in events if event['email'] == denied)['result'] == 'failed'
    print('PASS unregistered and deleted addresses received no OTP despite uniform 202 responses', flush=True)

    assert api(viewer, '/api/session')['user']['email'] == fixture['viewer']
    with viewer.expect_response('**/api/auth/logout') as signed_out:
        viewer.locator('#logout').click()
    assert signed_out.value.status == 200
    expect(viewer.locator('#login-form')).to_be_visible()
    expect(viewer.locator('#explorer-root')).to_be_hidden()
    assert api(viewer, '/api/session')['user'] is None
    api(viewer, EXPLORER + 'connections', status=403, error='forbidden')
    assert not any(cookie['name'] == '__Host-explorer-session' for cookie in viewer.context.cookies())
    print('PASS Chromium logout removed the session cookie and denied explorer access', flush=True)


def verify_source_routes_disabled(page, csrf):
    base = '/api/admin/sources'
    for suffix in ('', '/history/source', '/job/fixture'):
        api(page, base + suffix, status=404, error='not_found')
    for operation in ('probe', 'discover', 'inspect', 'validate', 'connect', 'change'):
        api(page, base + '/' + operation, status=404, body={}, csrf=csrf, error='not_found')


def register_installed(page, destination, name, username, password, *, status=200):
    panel = page.locator('#explorer-' + destination['tab'] + '-panel')
    panel.get_by_role('button', name='연결 추가', exact=True).click()
    wizard = panel.locator('.source-wizard--owned')
    expect(wizard.get_by_label('허용된 접속 대상')).to_contain_text(destination['name'])
    # Enter the exact install tuple through the form. Installation IDs never reach the connect payload.
    wizard.get_by_label('연결 이름').fill(name)
    wizard.get_by_label('호스트').fill(destination['host'])
    wizard.get_by_label('포트').fill(str(destination['port']))
    wizard.get_by_label('데이터베이스').fill(destination['database'])
    wizard.get_by_label('TLS', exact=True).select_option(destination['tls'])
    with page.expect_response('**/api/explorer/resolve') as resolved:
        wizard.get_by_role('button', name='접속 주소 확인', exact=True).click()
    resolution = resolved.value
    expected = {key: destination[key] for key in ENDPOINT_FIELDS}
    expected['name'] = name
    assert resolution.request.post_data_json == expected and resolution.status == 200
    value = resolution.json()
    assert value['address'] == destination['address']
    expect(wizard.locator('.source-wizard__pin')).to_have_text('확정할 IP 주소 ' + value['address'])
    expect(wizard.get_by_label('비밀번호')).to_have_count(0)
    wizard.get_by_role('button', name='이 주소로 계속').click()
    wizard.get_by_label('사용자 이름').fill(username)
    wizard.get_by_label('비밀번호').fill(password)
    with page.expect_response('**/api/explorer/register') as registered:
        wizard.get_by_role('button', name='연결 등록').click()
    response = registered.value
    assert response.status == status, (response.status, response.json().get('error'))
    if status == 403:
        assert response.json() == {'error': 'read_only_required'}
        expect(wizard.get_by_role('alert')).to_have_text('쓰기 권한이 있는 계정은 연결할 수 없습니다.')
        wizard.get_by_role('button', name='취소', exact=True).click()
    else:
        expect(wizard).to_have_count(0)
        expect(panel).to_contain_text(name + ' · 연결됨 · 읽기 전용')
    return response.json()


def connections(page):
    result = api(page, EXPLORER + 'connections')
    assert result['userConnections'] is True
    return result['connections']


def read(page, csrf, identifier, operation, args=None, *, status=200, error=None):
    result = api(page, EXPLORER + 'read', status=status, error=error,
                 body={'id': identifier, 'op': operation, 'args': args or {}}, csrf=csrf)
    return result.get('data')


def verify_country(page, csrf, panel, identifier, fixture):
    country = fixture['country']

    def open_detail(label, operation):
        with page.expect_response(lambda response: response.url.endswith(EXPLORER + 'read')
                                  and response.request.post_data_json.get('op') == operation) as received:
            detail.get_by_role('button', name=label, exact=True).click()
        response = received.value
        body = response.json()
        assert response.status == 200 and body.get('data', {}).get('status') == 'ok', (operation, response.status, body)

    # Wait for the actual catalog request to finish before the independent API read.
    # The real service deliberately serializes operations on one viewer's lease.
    expect(panel.locator('summary').filter(has_text='배치 마트 (1)')).to_be_visible()
    result = read(page, csrf, identifier, 'batch.list')
    [mart] = result['marts']
    assert mart['state'] == 'published' and mart['published_version'] == country['version']
    assert mart['mart_id'] == 'country_daily_sales'
    for label in ('배치 마트 (1)', 'online_retail_ii · 마트 (1)'):
        branch = panel.locator('summary').filter(has_text=label)
        expect(branch).to_be_visible()
        if not branch.evaluate('(node) => node.parentElement.open'):
            branch.click()
    tree = panel.get_by_role('region', name='개체 탐색')
    tree.get_by_role('button', name=re.compile(r'^country_daily_sales\b')).click()
    detail = panel.get_by_role('region', name='개체 상세')
    for term, value in (('게시 버전', country['version']), ('행 수', country['count'])):
        term = detail.locator('dt').filter(has_text=re.compile(f'^{term}$'))
        expect(term.locator('xpath=following-sibling::*[1][self::dd]')).to_have_text(str(value))
    print(f'PASS installed Country v{country["version"]} in Chromium: exact PostgreSQL count {country["count"]}',
          flush=True)
    open_detail('원천 계보', 'batch.lineage')
    for edge in ('retail.order_items → bronze.online_retail_ii_snapshot',
                 'bronze.online_retail_ii_snapshot → retail_gold_work.silver',
                 'retail_gold_work.silver → gold_retail_slack.country_daily_sales'):
        expect(detail).to_contain_text(edge)
    print('PASS installed Country lineage: all three publication edges rendered', flush=True)
    open_detail('생성 SQL', 'batch.build_sql')
    expect(detail.get_by_role('heading', name='전체 생성 SQL')).to_be_visible()
    assert detail.locator('pre code').first.text_content() == fixture['country_sql']
    expect(detail).to_contain_text(sha256(fixture['country_sql'].encode()).hexdigest())
    print('PASS installed Country SQL: exact SQL text and SHA-256 rendered', flush=True)

    open_detail('데이터', 'batch.preview')
    expect_preview(detail, country, country['first'][:20])
    expect(detail.get_by_text('1~20행 · 조회 한도 20행 · 상한 도달', exact=True)).to_be_visible()
    detail.get_by_label('정렬 열').select_option('net_amount')
    detail.get_by_label('정렬 방향').select_option('desc')
    submit = detail.get_by_role('button', name='미리보기 갱신', exact=True)
    submit.click()
    expect_preview(detail, country, country['descending'], descending=True)
    expect(detail.get_by_role('columnheader', name='net_amount ▼')).to_have_attribute('aria-sort', 'descending')
    detail.get_by_label('정렬 열').select_option('')
    detail.get_by_label('데이터 검색').fill("o'brien %_")
    submit.click()
    expect_preview(detail, country, country['filtered'])

    print('PASS owned Country expert Chromium: 20-row default, numeric sort and literal search', flush=True)

    selector = {key: mart[key] for key in ('binding_id', 'mart_id')}

    def preview(**args):
        result = read(page, csrf, identifier, 'batch.preview', {**selector, **args})
        assert result['status'] == 'ok' and result['columns'] == country['columns']
        assert result['masked_columns'] == ['cancel_amount'] and country['masked_value'] not in json.dumps(result)
        return result

    default = preview()
    assert default['limit'] == 20 and default['rows'] == country['first'][:20]
    capped = preview(limit=250)
    assert capped['limit'] == 200 and capped['rows'] == country['first']
    assert capped['has_more'] is True and capped['limit_reached'] is True
    filtered = preview(filters={'country': country['filter']})
    assert filtered['rows'] == country['filtered'] and filtered['has_more'] is False
    assert preview(search=country['masked_value'])['rows'] == []
    assert read(page, csrf, identifier, 'batch.preview', {**selector, 'binding_id': 'unbound'}) == {'status': 'missing'}
    for args, error in (({'sort_by': 'not_a_column'}, 'invalid_sort'),
                        ({'sort_by': 'cancel_amount'}, 'invalid_sort'),
                        ({'filters': {'not_a_column': 'Fixture A'}}, 'invalid_filter'),
                        ({'filters': {'cancel_amount': country['masked_value']}}, 'invalid_filter'),
                        ({'sql': 'SELECT 1'}, 'invalid_request')):
        read(page, csrf, identifier, 'batch.preview', {**selector, **args}, status=400, error=error)
    api(page, EXPLORER + 'query', status=404, body={'id': identifier, 'sql': 'SELECT 1'},
        csrf=csrf, error='not_found')
    print('PASS owned Country HTTPS: 200-row cap, bound exact filter, mask, invalid sort/filter and SQL refusal', flush=True)


def verify_country_simple(page, identifier, fixture):
    # Reconnect only Country so changing modes cannot start an unrelated operational catalog read.
    assert page.reload().status == 200
    expect(page.locator('#session-email')).to_have_text(fixture['viewer'])
    page.get_by_role('tab', name='데이터 마트 DB', exact=True).click()
    mode = page.get_by_role('switch', name='전문가 모드')
    expect(mode).to_have_attribute('aria-checked', 'true')
    mode.click()
    panel = page.locator('#explorer-mart-panel')
    panel.locator('#explorer-mart-connection').select_option(identifier)
    panel.get_by_role('button', name='연결', exact=True).click()
    panel.get_by_role('region', name='개체 탐색').get_by_role('button', name='country_daily_sales', exact=True).click()
    detail = panel.get_by_role('region', name='개체 상세')
    country = fixture['country']
    expect_preview(detail, country, country['first'][:20])
    detail.get_by_role('button', name='다음', exact=True).click()
    expect_preview(detail, country, country['first'][20:40])
    expect(detail.get_by_text('21~40행', exact=True)).to_be_visible()
    detail.get_by_label('데이터 검색').fill(country['masked_value'])
    detail.get_by_role('button', name='검색', exact=True).click()
    expect(detail.get_by_text('표시할 행이 없습니다.', exact=True)).to_be_visible()
    print('PASS owned Country simple Chromium: saved reconnect, first and second pages, masked search', flush=True)


def batch_response(page, operation, action, *, connection_id=None):
    with page.expect_response(lambda response: response.url.endswith(EXPLORER + 'read')
                              and response.request.method == 'POST'
                              and response.request.post_data_json.get('op') == operation) as received:
        value = action()
    response = received.value
    if connection_id is not None:
        assert response.request.post_data_json['id'] == connection_id, operation
    body = response.json()
    assert response.status == 200 and 'data' in body, (operation, response.status, body)
    return value, body['data']


def await_stage2_receipt(stage2):
    directory = Path(stage2['directory'])
    (directory / 'before').touch(exist_ok=False)
    release = directory / 'receipt.json'
    deadline = monotonic() + 40
    while not release.is_file():
        assert not (directory / 'failed').exists(), 'Stage2 fixture publication failed'
        assert monotonic() < deadline, 'Stage2 PostgreSQL writer did not return a verified receipt'
        sleep(0.1)
    return json.loads(release.read_text())


def verify_stage2(page, csrf, destination, fixture):
    stage2 = fixture['stage2']
    contracts = {
        stage2['mart']: ('stage2_daily', ['day', 'total']),
        stage2['category_mart']: ('stage2_category_daily', ['day', 'product_type', 'total']),
    }
    panel = page.locator('#explorer-mart-panel')
    tree = panel.get_by_role('region', name='개체 탐색')
    mart_buttons = {name: tree.get_by_role('button', name=re.compile(r'^' + re.escape(name) + r'\b'))
                    for name in contracts}
    refresh = tree.get_by_role('button', name='새로 고침', exact=True)

    def assert_empty(result):
        assert result.get('marts', []) == [], result
        expect(refresh).to_be_enabled()
        for control in mart_buttons.values():
            expect(control).to_have_count(0)
        if result.get('stage2_unpublished') is True:
            assert result['status'] == 'ok', result
            expect(tree.get_by_text('아직 게시본이 없는 Stage2 마트가 있습니다.', exact=True)).to_be_visible()
        else:
            assert stage2['allow_missing'] and result == {
                'status': 'unavailable', 'reason': 'schema_unavailable',
            }, result
            expect(tree.get_by_text('조회할 수 없음 · 카탈로그 스키마를 사용할 수 없습니다.', exact=True)).to_be_visible()

    registered, initial = batch_response(page, 'batch.list', lambda: register_installed(
        page, destination, 'Owned Stage2', 'fixture_reader', fixture['password']))
    identifier = registered['id']
    assert identifier in {row['id'] for row in connections(page)}
    assert_empty(initial)
    assert_empty(read(page, csrf, identifier, 'batch.list'))
    print('PASS owned Stage2 HTTPS and Chromium before publication: no published mart', flush=True)

    receipts = await_stage2_receipt(stage2)
    assert receipts.keys() == contracts.keys()

    _, listing = batch_response(page, 'batch.list', refresh.click)
    if not listing.get('marts') and stage2['allow_missing']:
        assert listing.get('stage2_unpublished') is not True, listing
        assert_empty(listing)
        print('PASS operating-image compatibility: committed Stage2 receipts exist in PostgreSQL and the image reports the catalog missing',
              flush=True)
        return
    assert listing['status'] == 'ok' and listing.get('stage2_unpublished') is False, listing
    marts = {mart['mart_id']: mart for mart in listing['marts']}
    assert len(listing['marts']) == len(contracts) and marts.keys() == contracts.keys(), listing
    assert len({mart['binding_id'] for mart in marts.values()}) == len(contracts)
    source_id = stage2['schema'].removeprefix('gold_')
    expect(tree.get_by_text('아직 게시본이 없는 Stage2 마트가 있습니다.', exact=True)).to_have_count(0)
    for label in ('배치 마트 (2)', source_id + ' · 마트 (2)'):
        branch = tree.locator('summary').filter(has_text=label)
        expect(branch).to_be_visible()
        if not branch.evaluate('(node) => node.parentElement.open'):
            branch.click()

    detail = panel.get_by_role('region', name='개체 상세')

    def open_detail(label, operation):
        return batch_response(page, operation, detail.get_by_role('button', name=label, exact=True).click)[1]

    for mart_id, (physical_table, columns) in contracts.items():
        receipt, mart = receipts[mart_id], marts[mart_id]
        _, source_relation, private_path = json.loads(receipt['source_stamp'])
        assert source_relation == 'game_demo.purchases'
        identity = json.dumps((stage2['schema'], physical_table, mart_id, receipt['version'],
                               receipt['ref'], receipt['checksum']), separators=(',', ':'))
        assert mart['binding_id'] == 'stage2:' + sha256(identity.encode()).hexdigest()
        assert mart['source_id'] == source_id and mart['source_table'] == source_relation
        assert mart['state'] == 'published' and mart['has_publication'] is True
        assert mart['published_version'] == receipt['version']

        expect(mart_buttons[mart_id]).to_be_visible()
        _, overview = batch_response(page, 'batch.overview', mart_buttons[mart_id].click)
        assert overview['status'] == 'ok' and overview['mart'] == mart
        assert overview['row_count'] == {'status': 'ok', 'value': receipt['count']}
        expect(detail.get_by_role('heading', name=mart_id, exact=True)).to_be_visible()
        for label, value in (('마트 이름', mart_id), ('게시 버전', receipt['version']), ('행 수', receipt['count'])):
            term = detail.locator('dt').filter(has_text=re.compile(f'^{label}$'))
            expect(term.locator('xpath=following-sibling::*[1][self::dd]')).to_have_text(str(value))

        preview = open_detail('데이터', 'batch.preview')
        assert preview['status'] == 'ok' and preview['columns'] == columns
        assert preview['rows'] == receipt['rows'] and preview['masked_columns'] == []
        assert preview['has_more'] is False
        table = detail.get_by_role('region', name='마트 데이터 미리보기')
        expect(table.get_by_role('columnheader')).to_have_text(columns)
        expect(table.locator('tbody td')).to_have_text([row[name] for row in receipt['rows'] for name in columns])

        lineage = open_detail('원천 계보', 'batch.lineage')
        assert lineage['status'] == 'ok'
        assert lineage['nodes'] == [{'kind': 'source_table', 'name': source_relation}, {'kind': 'mart', 'name': mart_id}]
        assert lineage['edges'] == [{'kind': 'lineage', 'from': source_relation, 'to': mart_id}]
        expect(detail.get_by_text(f'{source_relation} → {mart_id}', exact=True)).to_be_visible()
        assert {'bronze_lineage_missing', 'silver_lineage_missing'} <= set(lineage['missing'])
        public_data = json.dumps((mart, overview, preview, lineage))
        for private in (private_path, receipt['ref'], receipt['checksum'], 'source_stamp', 'idempotency_key',
                        'committed_version', 'registered_version', 'category_column', 'data_as_of',
                        'category_policy_sha256'):
            assert private not in public_data, (mart_id, private)
        expect(detail).not_to_contain_text(private_path)

        sql = open_detail('생성 SQL', 'batch.build_sql')
        assert sql == {'status': 'missing', 'reason': 'execution_receipt_missing'}
        expect(detail.get_by_text('기록 없음', exact=True)).to_be_visible()
        expect(detail.locator('pre code')).to_have_count(0)
        print(f'PASS owned Stage2 HTTPS and Chromium after refresh: {mart_id} v{receipt["version"]}, '
              f'{receipt["count"]} PostgreSQL rows, receipt-backed source lineage and missing SQL original', flush=True)

    api(page, EXPLORER + 'query', status=404, body={'id': identifier, 'sql': 'SELECT 1'}, csrf=csrf, error='not_found')


def verify_stage2_current(page, fixture):
    smoke = fixture['stage2_current']
    [destination] = api(page, EXPLORER + 'connections')['allowedDestinations']
    page.get_by_role('tab', name='데이터 마트 DB', exact=True).click()
    mode = page.get_by_role('switch', name='전문가 모드')
    expect(mode).to_have_attribute('aria-checked', 'false')
    panel = page.locator('#explorer-mart-panel')
    tree = panel.get_by_role('region', name='개체 탐색')
    mart = tree.get_by_role('button', name=re.compile(r'^' + re.escape(smoke['mart']) + r'\b'))
    refresh = tree.get_by_role('button', name='새로 고침', exact=True)

    saved, initial = batch_response(page, 'batch.list', lambda: register_installed(
        page, destination, 'Owned Stage2 current', 'fixture_reader', fixture['password']))
    assert initial['status'] == 'ok' and initial['marts'] == [] and initial['stage2_unpublished'] is True, initial
    [connection] = connections(page)
    assert connection['id'] == saved['id']
    expect(tree.get_by_text('아직 게시본이 없는 Stage2 마트가 있습니다.', exact=True)).to_be_visible()
    expect(mart).to_have_count(0)
    expect(refresh).to_be_visible()
    expect(refresh).to_be_enabled()

    unexpected = []

    def watch_request(request):
        path = urlsplit(request.url).path
        if request.is_navigation_request() or path in {EXPLORER + action for action in ('connect', 'register', 'resolve')}:
            unexpected.append(path)

    page.on('request', watch_request)
    rows = await_stage2_receipt(smoke)

    _, listing = batch_response(page, 'batch.list', refresh.click, connection_id=saved['id'])
    assert listing['status'] == 'ok' and listing['stage2_unpublished'] is False, listing
    [published] = listing['marts']
    assert published['mart_id'] == smoke['mart'] and published['published_version'] == 1
    assert published['source_id'] == smoke['source_id'] and published['source_table'] == 'game_demo.purchases'
    expect(mart).to_be_visible()
    expect(tree.get_by_text('아직 게시본이 없는 Stage2 마트가 있습니다.', exact=True)).to_have_count(0)
    expect(mode).to_have_attribute('aria-checked', 'false')
    expect(refresh).to_be_visible()
    expect(refresh).to_be_enabled()

    detail = panel.get_by_role('region', name='개체 상세')
    _, preview = batch_response(page, 'batch.simple_preview', mart.click,
                                connection_id=saved['id'])
    columns = ['day', 'category', 'total']
    assert preview['status'] == 'ok' and preview['columns'] == columns
    assert preview['rows'] == [dict(zip(columns, row, strict=True)) for row in rows]
    table = detail.get_by_role('region', name='마트 데이터 미리보기')
    expect(table.get_by_role('columnheader')).to_have_text(columns)
    expect(table.locator('tbody tr')).to_have_count(7)
    expect(table.locator('tbody td')).to_have_text([value for row in rows for value in row])
    expect(refresh).to_be_visible()
    expect(mode).to_have_attribute('aria-checked', 'false')

    _, overview = batch_response(page, 'batch.overview', mode.click, connection_id=saved['id'])
    assert overview['row_count'] == {'status': 'ok', 'value': 7}
    _, lineage = batch_response(page, 'batch.lineage',
                                detail.get_by_role('button', name='원천 계보', exact=True).click,
                                connection_id=saved['id'])
    assert lineage['status'] == 'ok'
    assert lineage['edges'] == [{'kind': 'lineage', 'from': 'game_demo.purchases', 'to': smoke['mart']}]
    expect(detail.get_by_text(f'game_demo.purchases → {smoke["mart"]}', exact=True)).to_be_visible()
    assert connections(page) == [connection]
    assert not unexpected, unexpected
    print('PASS Chromium OTP and simple-mode refresh: same saved connection, first mart v1 and seven verified rows',
          flush=True)


def verify_dynamic(page, csrf, fixture, installed):
    payload = {'name': 'Dynamic TLS fixture', 'engine': 'postgresql', 'tab': 'operational',
               'host': fixture['dynamic_host'], 'port': 5432, 'database': 'postgres', 'tls': 'verify-full'}
    original = [row['id'] for row in connections(page)]
    api(page, EXPLORER + 'resolve', status=403, body={**payload, 'host': installed['address']},
        csrf=csrf, error='destination_denied')
    for ca, status in ((None, 503), (fixture['dynamic_ca'], 200)):
        resolved = api(page, EXPLORER + 'resolve', body=payload, csrf=csrf)
        assert resolved['address'] == fixture['dynamic_ip'] != installed['address']
        registered = api(page, EXPLORER + 'register', csrf=csrf, status=status,
                         error='connection_failed' if ca is None else None,
                         body={'resolutionId': resolved['resolutionId'], 'username': 'fixture_reader',
                               'password': fixture['password'], 'caPem': ca})
        if ca is None:
            assert [row['id'] for row in connections(page)] == original
    identifier = registered['id']
    connected = api(page, EXPLORER + 'connect', body={'id': identifier}, csrf=csrf)
    assert connected['tls'] == 'verify-full' and connected['id'] == identifier
    result = read(page, csrf, identifier, 'pg.tree')
    public = next(schema for schema in result['schemas'] if schema['name'] == 'public')
    table = next(table for table in public['tables'] if table['name'] == 'dynamic_items')
    result = read(page, csrf, identifier, 'pg.preview', {'object_id': table['id']})
    assert result['rows'] == [{'id': 42}]
    print('PASS generic dynamic PostgreSQL TLS: pinned install IP refused, private CA required, saved reconnect and row 42',
          flush=True)


def verify(fixture, certificate):
    url = urlsplit(fixture['url'])
    assert url.scheme == 'https' and url.hostname == '127.0.0.1' and url.port
    key = subprocess.check_output(['openssl', 'x509', '-in', certificate, '-pubkey', '-noout'])
    der = subprocess.check_output(['openssl', 'pkey', '-pubin', '-outform', 'DER'], input=key)
    pin = base64.b64encode(sha256(der).digest()).decode()
    with sync_playwright() as playwright:
        browser = playwright.chromium.launch(args=[f'--ignore-certificate-errors-spki-list={pin}'])

        def isolated_page():
            page = browser.new_context().new_page()
            page.set_default_timeout(8_000)
            return page

        try:
            if 'stage2_current' in fixture:
                viewer = isolated_page()
                login(viewer, fixture, fixture['viewer'], 'user')
                verify_stage2_current(viewer, fixture)
                return
            admin, viewer, other = (isolated_page() for _ in range(3))
            admin_csrf = login(admin, fixture, fixture['admin'], 'admin')
            verify_admin(admin, admin_csrf, fixture)
            csrf = login(viewer, fixture, fixture['viewer'], 'user')
            other_csrf = login(other, fixture, fixture['other_viewer'], 'user')
            print('PASS real Chromium OTP through local TLS SMTP: admin and two isolated viewer sessions', flush=True)
            api(viewer, '/api/admin/users', status=403, error='forbidden')
            api(other, '/api/admin/users', status=403, body={'email': fixture['viewer'], 'action': 'delete'},
                csrf=other_csrf, error='forbidden')
            for page, token in ((admin, admin_csrf), (viewer, csrf), (other, other_csrf)):
                verify_source_routes_disabled(page, token)
            print('PASS direct legacy source API absent for admin and both viewers', flush=True)

            installed = api(viewer, EXPLORER + 'connections')
            assert installed['userConnections'] is True and installed['connections'] == []
            stage2 = fixture.get('stage2')
            assert len(installed['allowedDestinations']) == (3 if stage2 else 2)
            [source] = [row for row in installed['allowedDestinations'] if row['tab'] == 'operational']
            [country_destination] = [row for row in installed['allowedDestinations']
                                     if row['tab'] == 'mart' and row['database'] == 'postgres']
            tampered = {key: source[key] for key in ENDPOINT_FIELDS}
            api(viewer, EXPLORER + 'resolve', status=403, body={**tampered, 'database': 'not-installed'},
                csrf=csrf, error='destination_denied')
            api(viewer, EXPLORER + 'connect', status=404, body={'id': 'source'}, csrf=csrf, error='unknown_target')
            api(viewer, EXPLORER + 'connect', status=404, body={'id': 'country'}, csrf=csrf, error='unknown_target')
            register_installed(viewer, source, 'Rejected writer', 'fixture_writer', fixture['password'], status=403)
            assert connections(viewer) == []
            print('PASS PostgreSQL writer rejection: browser/API refusal and empty saved connection list', flush=True)

            source_result = register_installed(viewer, source, 'Owned source', 'fixture_reader', fixture['password'])
            source_id = source_result['id']
            source_panel = viewer.locator('#explorer-operational-panel')
            assert 'public_temp_inherited' in source_result['warnings']
            expect(source_panel).to_contain_text('PUBLIC에서 TEMP 권한을 상속합니다.')
            print('PASS inherited PUBLIC TEMP: browser warning with successful read-only admission', flush=True)

            listing = connections(viewer)
            assert listing == [{'id': source_id, 'name': 'Owned source', 'engine': 'postgresql',
                                'tab': 'operational', 'saved': True, 'catalog': 'postgres'}]
            assert connections(other) == []
            picker = other.locator('#explorer-operational-connection')
            expect(picker.locator('option')).to_have_count(1)
            api(other, EXPLORER + 'connect', status=404, body={'id': source_id},
                csrf=other_csrf, error='unknown_target')
            read(other, other_csrf, source_id, 'pg.tree', status=404, error='unknown_target')
            print('PASS wrong viewer isolation: owner ID absent in direct list and picker, direct connect/read return 404',
                  flush=True)

            assert viewer.reload().status == 200
            expect(viewer.locator('#session-email')).to_have_text(fixture['viewer'])
            expect(source_panel.locator('#explorer-operational-password')).to_be_hidden()
            source_panel.locator('#explorer-operational-connection').select_option(source_id)
            with (viewer.expect_response('**/api/explorer/connect') as reconnected,
                  viewer.expect_response(lambda response: response.url.endswith(EXPLORER + 'read')
                                         and response.request.post_data_json.get('op') == 'pg.tree') as tree):
                source_panel.get_by_role('button', name='연결', exact=True).click()
            assert reconnected.value.status == 200 and reconnected.value.request.post_data_json == {'id': source_id}
            expect(source_panel).to_contain_text('Owned source · 연결됨 · 읽기 전용')
            assert tree.value.status == 200
            schemas = tree.value.json()['data']['schemas']
            public = next(schema for schema in schemas if schema['name'] == 'public')
            items = next(item for item in public['tables'] if item['name'] == 'items')
            preview = read(viewer, csrf, source_id, 'pg.preview', {'object_id': items['id'], 'limit': 1})
            assert len(preview['rows']) == 1 and preview['rows'][0]['private_note'] is None
            assert fixture['masked_value'] not in json.dumps(preview)
            print('PASS exact installed source: manual tuple and confirmed IP, saved ID-only reconnect, masked catalog row',
                  flush=True)

            viewer.get_by_role('tab', name='데이터 마트 DB', exact=True).click()
            mode = viewer.get_by_role('switch', name='전문가 모드')
            if mode.get_attribute('aria-checked') == 'false':
                mode.click()
            country = register_installed(viewer, country_destination, 'Owned Country',
                                         'fixture_reader', fixture['password'])
            verify_country(viewer, csrf, viewer.locator('#explorer-mart-panel'), country['id'], fixture)
            if stage2:
                [destination] = [row for row in installed['allowedDestinations']
                                 if row['tab'] == 'mart' and row['database'] == stage2['database']]
                verify_stage2(viewer, csrf, destination, fixture)
            verify_dynamic(viewer, csrf, fixture, source)
            verify_country_simple(viewer, country['id'], fixture)
            verify_revocation_and_logout(admin, viewer, other, fixture, certificate)
        finally:
            browser.close()


if __name__ == '__main__':
    verify(json.load(sys.stdin), sys.argv[1])
