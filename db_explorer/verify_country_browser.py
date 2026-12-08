"""Verify the fixture Country publication in the authenticated real Explorer UI."""
import base64
from hashlib import sha256
import json
import re
import subprocess
import sys
from urllib.parse import urlsplit

from playwright.sync_api import expect, sync_playwright


def expect_preview(detail, country, rows, *, descending=False):
    table = detail.get_by_role('region', name='마트 데이터 미리보기')
    columns = country['columns']
    labels = {'cancel_amount': 'cancel_amount (가림)'}
    if descending:
        labels['net_amount'] = 'net_amount ▼'
    expect(table.get_by_role('columnheader')).to_have_text([labels.get(name, name) for name in columns])
    expect(table.locator('tbody td')).to_have_text([
        '가림' if name == 'cancel_amount' else str(row[name]) for row in rows for name in columns
    ])
    expect(table).not_to_contain_text(country['masked_value'])


def verify(fixture, certificate):
    url = fixture['url']
    country = fixture['country']
    assert urlsplit(url).scheme == 'https' and urlsplit(url).hostname == '127.0.0.1'
    key = subprocess.check_output(['openssl', 'x509', '-in', certificate, '-pubkey', '-noout'])
    der = subprocess.check_output(['openssl', 'pkey', '-pubin', '-outform', 'DER'], input=key)
    pin = base64.b64encode(sha256(der).digest()).decode()
    with sync_playwright() as playwright:
        browser = playwright.chromium.launch(args=[f'--ignore-certificate-errors-spki-list={pin}'])
        for identifier in ('country', 'country-no-sql'):
            context = browser.new_context()
            try:
                context.add_cookies([{'name': name, 'value': value, 'url': url, 'secure': True,
                                      'httpOnly': True, 'sameSite': 'Strict'}
                                     for name, value in fixture['cookies'].items()])
                page = context.new_page()
                page.set_default_timeout(5000)
                assert page.goto(url).status == 200
                expect(page.locator('#session-email')).to_contain_text('reader@fixture.test')
                page.get_by_role('tab', name='데이터 마트 DB', exact=True).click()
                mode = page.get_by_role('switch', name='전문가 모드')
                if mode.get_attribute('aria-checked') == 'false':
                    mode.click()
                prefix = '#explorer-mart'
                page.locator(prefix + '-connection').select_option(identifier)
                page.locator(prefix + '-username').fill('fixture_reader')
                page.locator(prefix + '-password').fill(fixture['password'])
                panel = page.locator(prefix + '-panel')
                panel.get_by_role('button', name='연결', exact=True).click()
                expect(panel).to_contain_text('연결됨 · 읽기 전용')
                batch = panel.locator('summary').filter(has_text='배치 마트 (1)')
                expect(batch).to_be_visible()
                if not batch.evaluate('(node) => node.parentElement.open'):
                    batch.click()
                source = panel.locator('summary').filter(has_text='online_retail_ii · 마트 (1)')
                expect(source).to_be_visible()
                if not source.evaluate('(node) => node.parentElement.open'):
                    source.click()
                panel.get_by_role('region', name='개체 탐색').get_by_role('button', name=re.compile(r'^country_daily_sales\b')).click()
                detail = panel.get_by_role('region', name='개체 상세')
                term = detail.locator('dt').filter(has_text=re.compile(r'^행 수$'))
                expect(term.locator('xpath=following-sibling::*[1][self::dd]')).to_have_text(str(country['count']))
                detail.get_by_role('button', name='데이터', exact=True).click()
                expect_preview(detail, country, country['first'][:20])
                detail.get_by_role('button', name='원천 계보', exact=True).click()
                expect(detail).to_contain_text('retail.order_items → bronze.online_retail_ii_snapshot')
                expect(detail).to_contain_text('retail_gold_work.silver → gold_retail_slack.country_daily_sales')
                detail.get_by_role('button', name='생성 SQL', exact=True).click()
                if identifier == 'country':
                    expect(detail.get_by_role('heading', name='전체 생성 SQL')).to_be_visible()
                    assert detail.locator('pre code').first.text_content() == fixture['sql']
                    expect(detail).to_contain_text(sha256(fixture['sql'].encode()).hexdigest())
                else:
                    expect(detail).to_contain_text('기록 없음')
                    expect(detail.locator('pre code')).to_have_count(0)
            finally:
                context.close()
        browser.close()
    print('PASS legacy Country Chromium: list, SQL-oracle count and first page, lineage, exact SQL/hash and missing SQL',
          flush=True)


if __name__ == '__main__':
    verify(json.load(sys.stdin), sys.argv[1])
