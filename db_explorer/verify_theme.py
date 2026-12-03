"""Verify the initial screen in Chromium against the loopback HTTPS container."""
import argparse
from pathlib import Path
from urllib.parse import urlsplit

from playwright.sync_api import expect, sync_playwright


def verify(url, output):
    parts = urlsplit(url)
    if parts.scheme != 'https' or parts.hostname != '127.0.0.1' or not parts.port or parts.path != '/':
        raise ValueError('provide a loopback HTTPS root URL')
    with sync_playwright() as runtime:
        browser = runtime.chromium.launch()
        context = browser.new_context(ignore_https_errors=True, viewport={'width': 1280, 'height': 860}, color_scheme='light')
        page = context.new_page()
        errors, requests = [], []
        page.on('pageerror', lambda error: errors.append(str(error)))
        page.on('request', lambda request: requests.append(request.url))
        assert page.goto(url).status == 200
        theme = page.get_by_label('화면 테마')
        assert theme.is_visible()

        def body_color():
            return page.locator('body').evaluate('(body) => getComputedStyle(body).backgroundColor')

        for mode, expected in [('light', 'rgb(255, 255, 255)'), ('dark', 'rgb(0, 0, 0)')]:
            theme.select_option(mode)
            assert body_color() == expected, body_color()
            page.screenshot(path=str(output / f'dbx-v31-{mode}.png'))
        page.reload()
        expect(theme).to_have_value('dark')
        expect(page.locator('body')).to_have_css('background-color', 'rgb(0, 0, 0)')
        page.set_viewport_size({'width': 375, 'height': 812})
        assert page.evaluate('document.documentElement.scrollWidth <= innerWidth')
        assert not errors and all(request.startswith(url) for request in requests), (errors, requests)
        print('PASS: white and black backgrounds, persistence after reload, mobile fit, no script errors or external requests')


if __name__ == '__main__':
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--url', default='https://127.0.0.1:18443/')
    parser.add_argument('--output', required=True, type=Path)
    args = parser.parse_args()
    verify(args.url, args.output)
