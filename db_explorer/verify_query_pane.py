"""Exercise standalone query UI in Chromium, without enabling any app endpoint."""
import csv
import io
from pathlib import Path

from playwright.sync_api import expect, sync_playwright


WEB = Path(__file__).resolve().parent / 'web'
URL = 'http://127.0.0.1:31791/'
SQL = '  SELECT id FROM fixture.items  '


def verify():
    with sync_playwright() as playwright:
        browser = playwright.chromium.launch()
        page = browser.new_page(accept_downloads=True, viewport={'width': 375, 'height': 812})
        errors, unexpected = [], []
        page.on('pageerror', lambda error: errors.append(str(error)))

        def route_fixture(route):
            # Virtual loopback origin provides fresh localStorage, without an open port.
            if route.request.url == URL:
                route.fulfill(body='<!doctype html><meta charset=utf-8>'
                                   '<meta name=viewport content="width=device-width">'
                                   '<main id="fixture"></main>', content_type='text/html')
            else:
                unexpected.append(route.request.url)
                route.abort()

        page.route('**/*', route_fixture)
        page.goto(URL)
        for name in ('query_history.js', 'query_pane.js'):
            page.add_script_tag(path=WEB / name)
        page.add_style_tag(path=WEB / 'query_pane.css')
        page.evaluate('''() => {
            window.invocations = [];
            window.lifetime = new AbortController();
            DBExplorerQueryPane.mount(document.querySelector('main'), {
                target: 'Fixture', userId: 'fixture-reader', storage: localStorage,
                relations: [{schema: 'fixture', name: 'items'}, {schema: 'fixture', name: 'ignored\\n'}],
                signal: lifetime.signal, run: async sql => {
                    invocations.push(sql);
                    if (invocations.length === 2) return {status: 'rejected', reason: 'syntax'};
                    if (invocations.length === 3) return {status: 'timeout', reason: 'timeout'};
                    return {status: 'success', columns: ['id', {name: 'hidden', masked: true}, 'note'],
                            rows: [[4, 'fixture-masked', '=4+4']], elapsedMs: 12};
                },
            });
        }''')
        pane = page.get_by_role('region', name='쿼리 창')
        editor = pane.get_by_role('textbox', name='SQL')
        submit = pane.get_by_role('button', name='실행', exact=True)
        sources = pane.get_by_role('group', name='쿼리용 표').get_by_role('button')
        expect(sources).to_have_count(1)
        sources.first.press('Enter')
        expect(editor).to_have_value('SELECT * FROM "fixture"."items" LIMIT 20')
        editor.fill('SELECT id FROM replace_me')
        editor.evaluate('(editor) => editor.setSelectionRange(15, editor.value.length)')
        drag_data = page.evaluate_handle('new DataTransfer()')
        sources.first.dispatch_event('dragstart', {'dataTransfer': drag_data})
        editor.dispatch_event('drop', {'dataTransfer': drag_data})
        expect(editor).to_have_value('SELECT id FROM "fixture"."items"')
        editor.evaluate('''editor => {
            const data = new DataTransfer();
            data.setData('application/x-db-explorer-relation', JSON.stringify(['unapproved', 'table']));
            editor.dispatchEvent(new DragEvent('drop', {dataTransfer: data, cancelable: true}));
        }''')
        expect(editor).to_have_value('SELECT id FROM "fixture"."items"')
        assert page.evaluate('invocations') == []
        editor.fill(SQL)
        submit.click()
        expect(pane.get_by_role('status').filter(has_text='실행 완료 · 12ms · 1행')).to_be_visible()
        expect(pane.get_by_role('cell', name='가림')).to_be_visible()
        assert 'fixture-masked' not in pane.inner_text()
        assert page.evaluate('invocations') == [SQL]
        with page.expect_download() as captured:
            pane.get_by_role('button', name='CSV 내려받기').click()
        with captured.value.path().open(encoding='utf-8', newline='') as result:
            assert list(csv.reader(io.StringIO(result.read()))) == [
                ['id', 'hidden', 'note'], ['4', '가림', "'=4+4"],
            ]
        for status in ('실행 거부', '시간 초과'):
            submit.click()
            expect(pane.get_by_role('status').filter(has_text=status)).to_be_visible()
            expect(pane.get_by_role('table')).to_have_count(0)
        pane.get_by_text('쿼리 기록', exact=True).click()
        for status in ('실행 완료', '실행 거부', '시간 초과'):
            expect(pane.locator('li').filter(has_text=status)).to_be_visible()
        stored = page.evaluate('JSON.stringify(localStorage)')
        assert 'fixture-masked' not in stored and '=4+4' not in stored
        assert SQL in stored
        assert page.evaluate('document.documentElement.scrollWidth === innerWidth')
        page.evaluate('lifetime.abort()')
        expect(pane).to_have_count(0)
        assert not errors and not unexpected, (errors, unexpected)
        browser.close()
    print('PASS Chromium standalone query pane: scoped drop and keyboard template, original SQL, three statuses, hidden data, CSV, local history, mobile and teardown. Injected runner only.')


if __name__ == '__main__':
    verify()
