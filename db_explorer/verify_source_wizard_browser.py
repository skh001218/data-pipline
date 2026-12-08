"""Exercise the real administrator wizard on its owned loopback HTTPS deployment."""
import base64
from hashlib import sha256
import json
import re
import subprocess
import sys
from urllib.parse import urlsplit

from playwright.sync_api import expect, sync_playwright


def verify(fixture, cert):
    url = fixture['url']
    assert urlsplit(url).hostname == '127.0.0.1'
    pem = subprocess.check_output(['openssl', 'x509', '-in', cert, '-pubkey', '-noout'])
    der = subprocess.check_output(['openssl', 'pkey', '-pubin', '-outform', 'DER'], input=pem)
    pin = base64.b64encode(sha256(der).digest()).decode()
    with sync_playwright() as playwright:
        browser = playwright.chromium.launch(args=[f'--ignore-certificate-errors-spki-list={pin}'])
        errors = []

        def open_as(cookies):
            ctx = browser.new_context()
            ctx.add_cookies([{'name': k, 'value': v, 'url': url, 'httpOnly': True, 'secure': True}
                             for k, v in cookies.items()])
            page = ctx.new_page()
            page.set_default_timeout(6000)
            page.on('pageerror', lambda error: errors.append(str(error)))
            assert page.goto(url).status == 200
            return page

        reader = open_as(fixture['reader'])
        expect(reader.locator('#admin-source-panel')).to_be_hidden()
        assert reader.evaluate("async () => (await fetch('/api/admin/sources')).status") == 403

        def api(tab, route, payload=None):
            csrf = fixture['reader_csrf'] if tab is reader else fixture['admin_csrf']
            result = tab.evaluate('''async ([route, payload, csrf]) => {
                const response = await fetch(route, payload === null ? {} : {
                    method: 'POST', body: JSON.stringify(payload),
                    headers: {'Content-Type': 'application/json', 'X-CSRF-Token': csrf}
                });
                return [response.status, await response.text()];
            }''', [route, payload, csrf])
            assert fixture['password'] not in result[1]
            return result[0], json.loads(result[1])

        root = '/api/explorer/'
        login = {'id': 'source', 'username': 'fixture_reader', 'password': fixture['password']}
        tree = {'id': 'source', 'op': 'pg.tree', 'args': {}}

        def source_targets():
            status, result = api(reader, root + 'connections')
            assert status == 200
            assert 'batch' in [row['id'] for row in result['connections'] if row['tab'] == 'mart']
            return [row['id'] for row in result['connections'] if row['tab'] == 'operational']

        assert source_targets() == []
        operating_panel = reader.locator('#explorer-operational-panel')
        activation_notice = operating_panel.get_by_text('설치 관리자에게 소스 연결과 첫 적재가 완료됐는지', exact=False)
        reload_connections = operating_panel.get_by_role('button', name='연결 목록 다시 불러오기')
        expect(activation_notice).to_be_visible()
        expect(reload_connections).to_be_enabled()
        assert api(reader, root + 'connect', login)[0] == 404
        assert api(reader, root + 'connect', dict(login, host='pg', port=5432))[0] == 400
        page = open_as(fixture['admin'])
        status, cdc_probe = api(page, '/api/admin/sources/probe', {'connection': {
            'engine': 'postgres', 'host': 'pg', 'port': 5432, 'database': 'postgres', 'tls': 'require',
            'username': 'fixture_collector', 'password': fixture['password'],
        }})
        assert status == 422 and cdc_probe.get('error') == 'read_only_required'
        panel = page.locator('#admin-source-panel')
        panel.locator('summary').click()
        panel.get_by_role('button', name='연결 추가').click()
        for field, value in {'연결 이름': '격리 원천', '호스트': 'pg', '데이터베이스': 'postgres',
                             '사용자 이름': 'fixture_writer', '비밀번호': fixture['password']}.items():
            panel.get_by_label(field, exact=True).fill(value)
        panel.get_by_role('button', name='연결 확인 및 테이블 검색').click()
        expect(panel.get_by_text('쓰기 권한이 있는 계정은 연결할 수 없습니다.', exact=True)).to_be_visible()
        panel.get_by_label('사용자 이름', exact=True).fill('fixture_reader')
        panel.get_by_label('비밀번호', exact=True).fill(fixture['password'])
        with page.expect_response(lambda response: response.url.endswith('/api/admin/sources/probe')) as probed:
            panel.get_by_role('button', name='연결 확인 및 테이블 검색').click()
        assert probed.value.status == 200
        probe = probed.value.json()
        assert probe['walLevel'] == fixture['wal'] and probe['replication'] == fixture['reader_replication']
        assert probe['warnings'] == ['public_temp_inherited', 'public_large_object_inherited']
        expect(panel.get_by_text(re.compile('PUBLIC에서 TEMP 권한을 상속'))).to_be_visible()
        expect(panel.get_by_text(re.compile('PUBLIC에서 대형 객체 생성 함수'))).to_be_visible()
        expect(panel.get_by_text('접속 성공 · 쓰기 권한 없음', exact=True)).to_be_visible()
        expect(panel.get_by_text('CDC 지원 여부: 미지원', exact=True)).to_be_visible()
        panel.get_by_role('checkbox', name=re.compile(r'u4c.*orders')).check()
        with page.expect_response(lambda response: response.url.endswith('/api/admin/sources/inspect')) as inspected:
            panel.get_by_role('button', name='선택한 테이블 검사').click()
        assert inspected.value.status == 200, inspected.value.status
        panel.get_by_label('수집 모드', exact=True).select_option('snapshot')
        panel.get_by_label('키 열', exact=True).select_option('id')
        panel.get_by_role('button', name='관계 및 업무 정의로').click()
        panel.get_by_role('button', name='설정 검토').click()
        expect(panel.get_by_role('button', name='연결 등록')).to_be_disabled()
        panel.get_by_role('button', name='설정 검증').click()
        expect(panel.get_by_role('button', name='연결 등록')).to_be_enabled()
        with page.expect_response(lambda response: response.url.endswith('/api/admin/sources/connect')) as saved:
            panel.get_by_role('button', name='연결 등록').click()
        assert saved.value.status == 202
        job_id = saved.value.json()['jobId']
        expect(panel.get_by_text('작업 완료', exact=True)).to_be_visible(timeout=15000)
        report = panel.get_by_role('table', name='첫 적재 행 수 대조')
        expect(report.get_by_role('rowheader', name='u4c.orders')).to_be_visible()
        expect(report.get_by_role('cell', name=str(fixture['count']), exact=True)).to_have_count(3)
        status, job = api(page, '/api/admin/sources/job/' + job_id)
        assert status == 200
        assert job['counts'] == [{'schema': 'u4c', 'table': 'orders', 'source': fixture['count'],
                                  'bronze': fixture['count'], 'silver': fixture['count']}], job
        panel.get_by_role('button', name='목록으로').click()
        expect(panel.get_by_text('격리 원천', exact=True)).to_be_visible()
        status, sources = api(page, '/api/admin/sources')
        assert status == 200
        source, = sources['sources']
        verified_at = source['lastVerifiedCollectionAt']
        assert verified_at and source['collectionFailureCode'] is None
        assert source['ongoingCollectionLagSeconds'] is None
        iso_for_browser = page.evaluate('value => new Date(value).toISOString()', verified_at)
        expect(panel.locator('time')).to_have_attribute('datetime', iso_for_browser)
        expect(panel.get_by_text('지속 수집 지연: 확인 불가 (검증된 수집 기준점 없음)', exact=True)).to_be_visible()
        assert source_targets() == ['source']
        reload_connections.click()
        expect(activation_notice).to_be_hidden()
        expect(operating_panel.locator('option[value="source"]')).to_have_count(1)
        assert api(reader, root + 'connect', dict(login, username='fixture_collector'))[0] == 403
        assert api(reader, root + 'connect', login)[0] == 200
        status, catalog = api(reader, root + 'read', tree)
        assert status == 200
        schema, = catalog['data']['schemas']
        order, = schema['tables']
        assert (schema['name'], order['name']) == ('u4c', 'orders')
        for object_id, expected in ((order['id'], 200), (fixture['hidden_id'], 404)):
            assert api(reader, root + 'read', {'id': 'source', 'op': 'pg.preview',
                                               'args': {'object_id': object_id}})[0] == expected

        def save_change():
            panel.get_by_role('button', name='설정 검증').click()
            panel.get_by_role('button', name='새 버전 저장').click()
            expect(panel.get_by_text('작업 완료', exact=True)).to_be_visible(timeout=15000)
            panel.get_by_role('button', name='목록으로').click()

        def current_tables():
            status, catalog = api(reader, root + 'read', tree)
            assert status == 200
            schema, = catalog['data']['schemas']
            return {item['name']: item['id'] for item in schema['tables']}

        panel.get_by_role('button', name='테이블 추가', exact=True).click()
        panel.get_by_role('checkbox', name='u4c.refunds', exact=True).check()
        panel.get_by_role('button', name='선택한 테이블 검사').click()
        panel.get_by_role('button', name='관계 및 업무 정의로').click()
        panel.get_by_role('button', name='설정 검토').click()
        save_change()
        selected = current_tables()
        assert set(selected) == {'orders', 'refunds'}

        panel.get_by_role('button', name='테이블 제거', exact=True).click()
        panel.get_by_role('checkbox', name='u4c.refunds', exact=True).check()
        panel.get_by_role('button', name='제거 검토').click()
        save_change()
        expect(panel.get_by_text('u4c.refunds · 원천 중지', exact=True)).to_be_visible()
        assert current_tables() == {'orders': order['id']}
        assert api(reader, root + 'read', {'id': 'source', 'op': 'pg.preview',
                                           'args': {'object_id': selected['refunds']}})[0] == 404

        panel.get_by_role('button', name='수집 모드 변경', exact=True).click()
        panel.get_by_role('radio', name='u4c.orders', exact=True).check()
        panel.get_by_role('button', name='선택한 테이블 검사').click()
        panel.get_by_label('수집 모드', exact=True).select_option('incremental')
        panel.get_by_label('시간 열', exact=True).select_option('created_at')
        panel.get_by_role('button', name='변경 검토').click()
        save_change()
        status, sources = api(page, '/api/admin/sources')
        assert status == 200
        current, = sources['sources']
        updated, = current['tables']
        assert (updated['mode'], updated['keyColumn'], updated['timeColumn']) == ('incremental', 'id', 'created_at')
        assert current['lastVerifiedCollectionAt'] > verified_at
        assert current['ongoingCollectionLagSeconds'] is None
        expect(panel.get_by_text('현재 CDC와 증분 모드는 설정으로 저장됩니다. 지원되는 적재 작업은 첫 스냅샷입니다.',
                                 exact=True)).to_be_visible()

        panel.get_by_role('button', name='일시 중지', exact=True).click()
        save_change()
        # An already connected ordinary session loses access immediately.
        assert source_targets() == []
        assert api(reader, root + 'read', tree)[0] == 404
        panel.get_by_role('button', name='다시 시작', exact=True).click()
        save_change()
        assert source_targets() == ['source']
        assert api(reader, root + 'read', tree)[0] == 200
        status, resumed = api(page, '/api/admin/sources')
        assert status == 200
        assert resumed['sources'][0]['lastVerifiedCollectionAt'] == current['lastVerifiedCollectionAt']
        print('PASS U4c collection status: verified snapshot time persists across configuration updates; unknown lag is explicit.',
              flush=True)
        print('PASS U4c: PUBLIC TEMP warned; replication-role login denied in both Explorer paths.',
              flush=True)
        panel.get_by_role('button', name='버전 이력').click()
        actions = ('연결 등록', '테이블 추가', '테이블 제거', '수집 모드 변경', '일시 중지', '다시 시작')
        for version, action in enumerate(actions, 1):
            expect(panel.get_by_text(re.compile(f'버전 {version} · {action}.*{re.escape(fixture["admin_actor"])}'))).to_be_visible()
        status, history = api(page, '/api/admin/sources/history/' + source['id'])
        assert status == 200
        assert [row['actor'] for row in history['versions']] == [fixture['admin_actor']] * len(actions)
        assert all(row['createdAt'] for row in history['versions'])
        for tab in (page, reader):
            ui = tab.evaluate('() => JSON.stringify([document.body.innerText, localStorage, sessionStorage])')
            assert fixture['password'] not in ui
        assert not errors, errors
        print('PASS U4c Chromium: admin onboarding, first-load counts, table scope and all five attributed mutations.', flush=True)
        browser.close()


if __name__ == '__main__':
    verify(json.load(sys.stdin), sys.argv[1])
