"""Verify the standalone lineage pane in Chromium; no app or external service."""
from pathlib import Path

from playwright.sync_api import expect, sync_playwright


WEB = Path(__file__).resolve().parent / 'web'


def verify():
    with sync_playwright() as playwright:
        browser = playwright.chromium.launch()
        page = browser.new_page(viewport={'width': 375, 'height': 812})
        errors, requests = [], []
        page.on('pageerror', lambda error: errors.append(str(error)))
        page.on('request', lambda request: requests.append(request.url))
        page.route('**/*', lambda route: route.abort())
        page.set_content('<!doctype html><meta charset=utf-8><main></main>')
        page.add_script_tag(path=WEB / 'mart_lineage_pane.js')
        page.add_style_tag(path=WEB / 'mart_lineage_pane.css')
        page.evaluate('''() => {
            window.selections = [];
            DBExplorerMartLineagePane.mount(document.querySelector('main'), {
                lineage: {status: 'partial', missing: ['bronze_lineage_missing', 'silver_lineage_missing'],
                    nodes: [{kind: 'source_table', name: 'b2.app_events'},
                            {kind: 'mart', name: 'daily_event_totals'}],
                    edges: [{kind: 'mart_input', from: 'b2.app_events', to: 'daily_event_totals'}]},
                examples: {status: 'ok', examples: ['게시된 데이터 중 가장 최근 UTC 날짜의 이벤트는 몇 건인가요?']},
                onSourceSelect: source => selections.push(source),
            });
        }''')
        expect(page.get_by_role('heading', name='원천 계보')).to_be_visible()
        expect(page.get_by_text('마트 입력 · 도착 마트 daily_event_totals', exact=True)).to_be_visible()
        for gap in ('브론즈 계보 정보 없음', '실버 계보 정보 없음'):
            expect(page.get_by_text(gap, exact=True)).to_be_visible()
        source = page.get_by_role('button', name='b2.app_events')
        source.focus()
        source.press('Enter')
        assert page.evaluate('selections') == [{'kind': 'source_table', 'name': 'b2.app_events'}]
        expect(page.get_by_text('게시된 데이터 중 가장 최근 UTC 날짜의 이벤트는 몇 건인가요?')).to_be_visible()
        assert page.evaluate('document.documentElement.scrollWidth === innerWidth')
        page.evaluate('''() => DBExplorerMartLineagePane.mount(document.querySelector('main'), {
            lineage: {status: 'unavailable'}, examples: {status: 'missing'},
        })''')
        expect(page.get_by_text('원천 계보를 확인할 수 없습니다.')).to_be_visible()
        expect(page.get_by_text('등록된 질문 예시가 없습니다.')).to_be_visible()
        expect(source).to_have_count(0)
        assert not errors and not requests, (errors, requests)
        browser.close()
    print('PASS Chromium standalone lineage: directed input, keyboard selection, explicit gaps, pinned example, missing state and mobile; no requests.')


if __name__ == '__main__':
    verify()
