"""Chromium proof for the disposable Compose explorer fixture only."""
import base64
import csv
from hashlib import sha256
import json
import os
from pathlib import Path
import re
import subprocess
import sys
from urllib.parse import urlsplit

from playwright.sync_api import expect, sync_playwright


def expect_fields(record, fields):
    for label, value in fields.items():
        term = record.locator('dt').and_(record.get_by_text(label, exact=True))
        expect(term).to_have_count(1)
        expect(term.locator('xpath=following-sibling::*[1][self::dd]')).to_have_text(value)


def verify(fixture, cert):
    url = fixture['url']
    origin = urlsplit(url)
    if origin.scheme != 'https' or origin.hostname != '127.0.0.1' or not origin.port:
        raise ValueError('fixture requires a dedicated loopback HTTPS address')
    key = subprocess.check_output(['openssl', 'x509', '-in', cert, '-pubkey', '-noout'])
    der = subprocess.check_output(['openssl', 'pkey', '-pubin', '-outform', 'DER'], input=key)
    pin = base64.b64encode(sha256(der).digest()).decode()
    with sync_playwright() as runtime:
        browser = runtime.chromium.launch(args=[f'--ignore-certificate-errors-spki-list={pin}'])
        context = browser.new_context(viewport={'width': 1360, 'height': 960}, permissions=['clipboard-read', 'clipboard-write'])
        context.add_cookies([{'name': name, 'value': value, 'url': url, 'secure': True,
                              'httpOnly': True, 'sameSite': 'Strict'} for name, value in fixture['cookies'].items()])
        page = context.new_page()
        page.set_default_timeout(5000)
        errors = []
        page.on('pageerror', lambda error: errors.append(str(error)))
        assert page.goto(url).status == 200
        expect(page.locator('#session-email')).to_contain_text('reader@fixture.test')

        def connect(tab, connection):
            prefix = f'#explorer-{tab}'
            page.locator(prefix + '-connection').select_option(connection)
            page.locator(prefix + '-username').fill('fixture_reader')
            password = page.locator(prefix + '-password')
            password.fill(fixture['password'])
            panel = page.locator(prefix + '-panel')
            panel.get_by_role('button', name='연결', exact=True).click()
            expect(password).to_have_value('')
            expect(panel).to_contain_text('연결됨 · 읽기 전용')
            return panel

        operating = connect('operational', 'source')
        mode = page.get_by_role('switch', name='전문가 모드')
        expect(mode).to_have_attribute('aria-checked', 'false')
        expect(operating.get_by_role('button', name='items_view', exact=True)).to_have_count(0)
        operating.get_by_label('테이블 찾기').fill('items')
        operating.get_by_role('button', name='items', exact=True).click()
        simple = operating.get_by_role('table', name='데이터 미리보기')
        expect(simple.locator('tbody tr')).to_have_count(20)
        expect(operating.get_by_role('tab', name='구조')).to_have_count(0)
        expect(page.get_by_role('region', name='쿼리 창')).to_have_count(0)
        operating.get_by_role('button', name='다음', exact=True).click()
        expect(simple.locator('tbody tr').first.get_by_role('cell').first).to_have_text('21')
        operating.get_by_role('button', name='이전', exact=True).click()
        expect(simple.locator('tbody tr').first.get_by_role('cell').first).to_have_text('1')
        sort = simple.get_by_role('button', name='id', exact=True)
        sort.click()
        expect(simple.get_by_role('columnheader', name='id')).to_have_attribute('aria-sort', 'ascending')
        sort.click()
        expect(simple.locator('tbody tr').first.get_by_role('cell').first).to_have_text('250')
        operating.get_by_label('데이터 검색').fill('250')
        operating.get_by_role('button', name='검색', exact=True).click()
        expect(simple.locator('tbody tr')).to_have_count(1)
        mode.click()
        expect(mode).to_have_attribute('aria-checked', 'true')
        expect(operating.get_by_role('tab', name='public.items', exact=True)).to_have_attribute('aria-selected', 'true')
        operating.get_by_role('tab', name='구조', exact=True).click()
        expect(operating.get_by_role('table', name='열 구조')).to_contain_text('private_note')
        page.reload()
        expect(mode).to_have_attribute('aria-checked', 'true')
        operating = connect('operational', 'source')
        print('PASS Chromium U3: default simple, table-only discovery, server search/sort/paging, selected table retained in expert mode, preference survives reload.', flush=True)
        expect(operating.locator('.operational-tree')).to_contain_text('postgres', timeout=10000)
        operating.get_by_label('개체 이름 검색').fill('items')
        operating.get_by_role('button', name='items', exact=True).click()
        structure = operating.get_by_role('table', name='열 구조')
        expect(structure).to_contain_text('private_note')
        operating.get_by_role('tab', name='데이터', exact=True).click()
        preview = operating.get_by_role('table', name='데이터 미리보기')
        expect(preview.locator('tbody tr')).to_have_count(20)
        expect(preview).to_contain_text('가림')
        if fixture['masked_value'] in preview.inner_text():
            raise AssertionError('masked value reached the browser')
        operating.get_by_role('tab', name='통계', exact=True).click()
        operating.get_by_role('button', name='정확한 행 수 조회').click()
        expect(operating.get_by_text('정확한 행 수: 250')).to_be_visible()
        if expected_ddl := fixture.get('expected_ddl'):
            operating.get_by_role('tab', name='DDL', exact=True).click()
            expect(operating.get_by_role('heading', name='최초 생성 원문')).to_be_visible()
            expect(operating.get_by_role('heading', name='DDL 변경 이력')).to_be_visible()
            if original := expected_ddl['original']:
                codes = operating.locator('pre code')
                expect(codes).to_have_count(1 + len(expected_ddl['changes']))
                assert codes.all_text_contents() == [original['text'], *(c['text'] for c in expected_ddl['changes'])]
                for change in expected_ddl['changes']:
                    expect(operating.get_by_role('heading', name='리비전 ' + change['revision'])).to_be_visible()
                print('PASS Chromium table DDL: exact original and ordered applied revisions.', flush=True)
            else:
                expect(operating.get_by_text('기록 없음', exact=True)).to_have_count(2)
        operating.get_by_role('tab', name='데이터', exact=True).click()
        expect(preview.locator('tbody tr')).to_have_count(20)
        output = os.environ.get('DBX_VERIFY_BROWSER_OUTPUT')
        if output:
            page.locator('#theme-preference').select_option('light')
            page.screenshot(path=str(Path(output) / 'dbx-operating-light.png'), full_page=True)
        page.get_by_role('tab', name='데이터 마트 DB', exact=True).click()
        marts = connect('mart', 'batch')
        query = page.get_by_role('region', name='쿼리 창')
        mode.click()
        expect(mode).to_have_attribute('aria-checked', 'false')
        expect(query).to_have_count(0)
        marts.get_by_label('마트 찾기').fill('daily_event')
        marts.get_by_role('button', name='daily_event_totals', exact=True).click()
        simple_mart = marts.get_by_role('region', name='개체 상세')
        expect(simple_mart).to_contain_text(re.compile(r'마지막 갱신 .*2026-12-02T01:00:00[^)]*\) · 점검 통과'))
        rows = simple_mart.get_by_role('region', name='마트 데이터 미리보기').locator('tbody tr')
        expect(rows).to_have_count(2)
        simple_mart.get_by_label('데이터 검색').fill('42')
        simple_mart.get_by_role('button', name='검색', exact=True).click()
        expect(rows).to_have_count(1)
        expect(rows).to_contain_text('42')
        expect(rows).not_to_contain_text('1400')
        expect(simple_mart.get_by_role('button', name='만든 방법', exact=True)).to_have_count(0)
        marts.get_by_label('마트 찾기').fill('')
        mode.click()
        expect(mode).to_have_attribute('aria-checked', 'true')
        print('PASS F-35 Chromium: simple batch mart displays the tested publication line and masked searchable data.', flush=True)
        if fixture.get('query_enabled'):
            expect(query).to_be_visible()
            statement = 'SELECT * FROM b5_fixture.gold ORDER BY event_day'
            editor = query.get_by_role('textbox', name='SQL')
            execute = query.get_by_role('button', name='실행', exact=True)
            query.get_by_role('button', name='"b5_fixture"."gold"', exact=True).press('Enter')
            expect(editor).to_have_value('SELECT * FROM "b5_fixture"."gold" LIMIT 20')
            editor.fill(statement)
            execute.click()
            expect(query.get_by_role('status').filter(has_text='실행 완료')).to_be_visible()
            rows = query.get_by_role('table').get_by_role('row')
            expect(rows).to_have_count(3)
            expect(query.get_by_role('cell', name='42', exact=True)).to_be_visible()
            expect(query).not_to_contain_text('amount_minor_sum')
            with page.expect_download() as downloaded:
                query.get_by_role('button', name='CSV 내려받기').click()
            with downloaded.value.path().open(encoding='utf-8', newline='') as handle:
                assert list(csv.reader(handle)) == [['event_day', 'event_count'], ['2026-12-01', '42'], ['2026-12-02', '56']]
            editor.fill('DELETE FROM b5_fixture.gold')
            execute.click()
            expect(query.get_by_role('status').filter(has_text='실행 거부')).to_be_visible()
            expect(query.get_by_role('table')).to_have_count(0)
            query.get_by_text('쿼리 기록', exact=True).click()
            expect(query.locator('li').filter(has_text=statement)).to_be_visible()
            expect(query.locator('li').filter(has_text='실행 거부')).to_be_visible()
            print('PASS Chromium batch query: allowed rows, masked CSV, write rejection, and browser-only history.', flush=True)
        else:
            expect(query).to_have_count(0)
        custom_sql = fixture.get('custom_build_sql')
        marts.locator('summary').filter(has_text=f'배치 마트 ({3 if custom_sql else 2})').click()
        marts.locator('summary').filter(has_text=f'fixture-source · 마트 ({2 if custom_sql else 1})').click()
        marts.get_by_role('button', name=re.compile(r'^fixture-mart\b')).click()
        marts.get_by_role('button', name='만든 방법', exact=True).click()
        expect(marts).to_contain_text('SELECT count(*) AS items FROM public.items;')
        details = marts.get_by_role('region', name='개체 상세')
        details.get_by_role('button', name='생성 SQL', exact=True).click()
        expect(details).to_contain_text('게시된 버전이 없습니다.')
        expect(details).not_to_contain_text('SELECT count(*) AS items FROM public.items;')
        records = details.locator('.marts-record')
        for tab in ('갱신 기록', '점검 결과'):
            details.get_by_role('button', name=tab, exact=True).click()
            expect(details.get_by_text('표시할 실행 기록이 없습니다.', exact=True)).to_be_visible()
            expect(records).to_have_count(0)
        if custom_sql:
            marts.get_by_role('button', name=re.compile(r'^published-custom\b')).click()
            details.get_by_role('button', name='생성 SQL', exact=True).click()
            expect(details.get_by_role('heading', name='전체 생성 SQL')).to_be_visible()
            assert details.locator('pre code').first.text_content() == custom_sql['full']
            expect(details).to_contain_text(sha256(custom_sql['full'].encode()).hexdigest())
            expect(details.get_by_role('heading', name='교차 검증 SQL')).to_be_visible()
            assert details.locator('pre code').nth(1).text_content() == custom_sql['cross']
            details.get_by_role('button', name='전체 생성 SQL 복사').click()
            expect(details.get_by_role('status').filter(has_text='복사했습니다.')).to_be_visible()
            # The clipboard API may normalize CRLF on some platforms; the DOM
            # remains the authoritative byte comparison for displayed SQL.
            assert page.evaluate('navigator.clipboard.readText()') == custom_sql['full']
            print('PASS F-36 Chromium custom: actual synthetic execution evidence, SQL/hash, cross SQL and clipboard.', flush=True)
        marts.locator('summary').filter(has_text='rees46 · 마트 (1)').click()
        marts.get_by_role('region', name='개체 탐색').get_by_role('button', name=re.compile(r'^daily_event_totals\b')).click()
        expect(details).to_contain_text('b2.app_events')
        details.get_by_role('button', name='생성 SQL', exact=True).click()
        expect(details.get_by_role('heading', name='증분 생성 SQL')).to_be_visible()
        expect(details).to_contain_text('기록 없음')
        expect(details).to_contain_text('silver.events_common')
        expect(details).to_contain_text('e.run_id = run.run_id')
        assert details.locator('pre code').first.text_content() == fixture['build_sql']
        details.get_by_role('button', name='증분 생성 SQL 복사').click()
        expect(details.get_by_role('status').filter(has_text='복사했습니다.')).to_be_visible()
        assert page.evaluate('navigator.clipboard.readText()') == fixture['build_sql']
        print('PASS F-36 Chromium B5 receipt fixture: exact SQL and clipboard bytes, join summary, absent full SQL.', flush=True)
        details.get_by_role('button', name='구조', exact=True).click()
        structure = details.get_by_role('region', name='배치 마트 열 구조').get_by_role('table')
        expect(structure.locator('tbody tr')).to_have_count(3)
        expect(structure.get_by_role('row').filter(has_text='amount_minor_sum')).to_contain_text('가림')
        details.get_by_role('button', name='데이터', exact=True).click()
        batch_rows = details.get_by_role('region', name='마트 데이터 미리보기', exact=True).locator('tbody tr')
        expect(batch_rows).to_have_count(2)
        expect(batch_rows.filter(has_text='2026-12-01')).to_contain_text('42')
        expect(batch_rows.filter(has_text='2026-12-02')).to_contain_text('56')
        for row in batch_rows.all():
            expect(row).to_contain_text('가림')
            expect(row).not_to_contain_text(re.compile('1400|1500'))
        if output:
            page.locator('#theme-preference').select_option('dark')
            page.screenshot(path=str(Path(output) / 'dbx-batch-data-dark.png'), full_page=True)
        with page.expect_response(lambda response: response.url == url + '/api/explorer/read'
                                  and response.request.post_data_json['op'] == 'batch.history') as history:
            details.get_by_role('button', name='갱신 기록', exact=True).click()
        assert history.value.ok
        expect(records).to_have_count(1)
        quality_fields = {
            '품질 검사': '통과',
            '품질 검사 영수증': '확인됨',
            '개별 점검 항목과 값': '기록 없음',
        }
        expect_fields(records, {
            '데이터 기간': '2026-12-01T00:00:00+00:00 ~ 2026-12-02T00:00:00+00:00',
            '게시 여부': '예',
            '게시 시각': '2026-12-02T01:00:00+00:00',
            '영향 날짜': '["2026-12-02"]',
            '대기 키': '기록 없음',
            '시작 시각': '기록 없음',
            '종료 시각': '기록 없음',
            '처리 행 수': '기록 없음',
            '지연': '기록 없음',
            **quality_fields,
        })

        # The stored fixture has a recorded interval. Exercise the API's missing-interval response in Chromium.
        missing_history = history.value.json()
        missing_history['data']['runs'][0]['data_interval'] = {
            'status': 'missing', 'reason': 'data_interval_not_recorded',
        }

        def replay_history(route):
            assert route.request.post_data_json['op'] == 'batch.history'
            route.fulfill(json=missing_history)

        page.route('**/api/explorer/read', replay_history, times=1)
        details.get_by_role('button', name='상세 다시 조회', exact=True).click()
        expect_fields(records, {
            '데이터 기간': '기록 없음',
            '게시 시각': '2026-12-02T01:00:00+00:00',
            **quality_fields,
        })
        details.get_by_role('button', name='점검 결과', exact=True).click()
        expect(records).to_have_count(1)
        expect_fields(records, quality_fields)
        print('PASS Chromium F-13/F-14: exact data interval, publication time, aggregate verdict and missing values.',
              flush=True)
        if fixture['realtime']:
            marts = connect('mart', 'realtime')
            if fixture.get('rt_query_enabled'):
                expect(query).to_be_visible()
                query.get_by_role('button', name='"rt"."events_1m"', exact=True).press('Enter')
                rt_editor = query.get_by_role('textbox', name='SQL')
                expect(rt_editor).to_have_value('SELECT * FROM "rt"."events_1m" LIMIT 20')
                rt_editor.fill('SELECT * FROM "rt"."events_1m" WHERE revision = 18446744073709551615 LIMIT 20')
                rt_run = query.get_by_role('button', name='실행', exact=True)
                rt_run.click()
                expect(query.get_by_role('status').filter(has_text='실행 완료')).to_be_visible()
                expect(query.get_by_role('cell', name='18446744073709551615', exact=True)).to_be_visible()
                expect(query.get_by_role('columnheader', name='result', exact=True)).to_have_count(0)
                with page.expect_download() as downloaded:
                    query.get_by_role('button', name='CSV 내려받기').click()
                with downloaded.value.path().open(encoding='utf-8', newline='') as handle:
                    csv_rows = list(csv.reader(handle))
                assert 'result' not in csv_rows[0] and csv_rows[1][csv_rows[0].index('revision')] == '18446744073709551615'
                rt_editor.fill('SELECT result FROM rt.events_1m')
                rt_run.click()
                expect(query.get_by_role('status').filter(has_text='실행 거부')).to_be_visible()
                expect(query.get_by_role('table')).to_have_count(0)
                print('PASS Chromium realtime query: quoted template, exact UInt64 CSV and masked-column rejection.', flush=True)
            else:
                expect(query).to_have_count(0)
            marts.locator('summary').filter(has_text='실시간 마트 (4)').click()
            marts.get_by_role('button', name=re.compile(r'^rt\.events_1m\b')).click()
            for label in ('집계 규칙', '잠정', '확정'):
                expect(marts.get_by_role('region', name='개체 상세')).to_contain_text(label)
        else:
            expect(marts).to_contain_text('실시간 묶음 미설치')
        if output:
            page.locator('#theme-preference').select_option('dark')
            page.screenshot(path=str(Path(output) / ('dbx-realtime-dark.png' if fixture['realtime'] else 'dbx-mart-dark.png')), full_page=True)
        page.get_by_role('tab', name='운영 DB', exact=True).click()
        expect(preview.locator('tbody tr')).to_have_count(20)
        page.set_viewport_size({'width': 375, 'height': 812})
        assert page.evaluate('document.documentElement.scrollWidth <= innerWidth')
        assert not errors, errors
    print('PASS real Chromium: operating catalog and mask, approved batch SQL, batch structure/data/mask/history/quality, realtime profile, tab state and mobile width.')


if __name__ == '__main__':
    verify(json.load(sys.stdin), sys.argv[1])
