"""Block suspension, crawl delay and daily budget, blank pages and the robots.txt review (SQLite)."""
import os
import tempfile
from datetime import date, datetime, timedelta, timezone

import politeness as pol
import universal_scraper as us

pol.DATABASE_URL = None
os.chdir(tempfile.mkdtemp())


def fresh():
    if os.path.exists('events.db'):
        os.remove('events.db')


def test_block_suspends_until_resumed():
    fresh()
    assert pol.suspension('v') is None
    assert pol.record_block('v', 'Cloudflare challenge at https://x/') == 'suspended'
    row = pol.suspension('v')
    assert row and row['review_after'] == (datetime.now(timezone.utc).date() + timedelta(days=7)).isoformat(), row
    try:
        pol.check_not_suspended('v')
        assert False, 'should be suspended'
    except pol.VenueSuspended:
        pass
    pol.set_state('v', 'active', [pol.origin()])
    assert pol.suspension('v') is None
    assert pol.record_block('v', 'Blank page at https://x/') == 'suspended'   # resumed: next block suspends again


def test_allow_temporary_and_permanent():
    fresh()
    pol.set_state('v', 'allowed', [pol.origin()], allow_until=(date.today() + timedelta(days=2)).isoformat())
    assert pol.record_block('v', 'challenge') == 'allowed' and pol.suspension('v') is None
    pol.set_state('v', 'allowed', [pol.origin()], allow_until=(date.today() - timedelta(days=1)).isoformat())
    assert pol.record_block('v', 'challenge') == 'suspended'                   # allowance expired
    pol.set_state('w', 'allowed', [pol.origin()])                               # no end date: permanent
    assert pol.record_block('w', 'challenge') == 'allowed'


def test_manual_suspension_applies_to_every_origin():
    fresh()
    pol.set_state('v', 'suspended', ['all'], review_after='2026-12-28')
    assert pol.suspension('v')['review_after'] == '2026-12-28'
    other = 'local' if pol.origin() == 'railway' else 'railway'
    pol.set_state('v', 'active', [other])
    assert pol.suspension('v') is not None


def test_crawl_delay_and_budget():
    fresh()
    pol.configure({'k': {'url': 'https://www.example.org/events', 'politeness': {'crawl_delay': 120, 'daily_page_budget': 2}},
                   'free': {'url': 'https://other.org/'}})
    waits = []
    real_sleep, pol.time.sleep = pol.time.sleep, waits.append
    try:
        pol.before_fetch('https://other.org/page')          # no policy: not counted, no wait
        pol.before_fetch('https://example.org/events/list/page/1')
        pol.before_fetch('https://www.example.org/events/list/page/2')
        assert len(waits) == 1 and 100 < waits[0] <= 120, waits
        try:
            pol.before_fetch('https://example.org/events/list/page/3')
            assert False, 'budget should stop the third request'
        except pol.PolitenessLimit:
            pass
    finally:
        pol.time.sleep = real_sleep
        pol.configure({})


def test_blank_page():
    assert us.is_blank_page('<html><head></head><body></body></html>')
    assert not us.is_blank_page('<html><body><p>No upcoming events</p></body></html>')
    assert not us.is_blank_page('<html><body>' + 'x' * 600 + '</body></html>')


def test_guarded_scrape_suspends_then_skips():
    fresh()
    key = next(iter(us.VENUES))
    real = us.scrape_venue

    def blocked(*a, **k):
        raise us.BlockedPageError('Cloudflare challenge at https://x/events')
    us.scrape_venue = blocked
    try:
        try:
            us.guarded_scrape(key, 'daily', 'haiku', True)
            assert False
        except us.BlockedPageError:
            pass
        try:
            us.guarded_scrape(key, 'daily', 'haiku', True)
            assert False
        except pol.VenueSuspended:
            pass
    finally:
        us.scrape_venue = real


def test_check_response():
    def kind(status, html=''):
        try:
            us.check_response(status, html, 'https://x/')
        except us.SiteError as e:
            return e.kind
        except us.BlockedPageError as e:
            return f'block {e.status}'
        return None
    assert kind(200, '<html><body><p>Shows</p></body></html>') is None
    assert kind(0, '<html><body>' + 'Concert listing ' * 200 + '</body></html>') is None
    assert kind(503) == 'server_error' and kind(500) == 'server_error' and kind(404) == 'not_found'
    assert kind(403) == 'block 403' and kind(429) == 'block 429'
    assert kind(200, '<html><body>This website is under heavy load (queue full)</body></html>') == 'error_page'
    assert kind(0, '<p>We are sorry, but something went wrong (500)</p>') == 'error_page'
    assert kind(200, '<p>Shows</p><div class="w-form-fail">Oops! Something went wrong while submitting the form.</div>') is None


def test_site_error_skips_without_suspending():
    fresh()
    key = next(iter(us.VENUES))
    real = us.scrape_venue

    def down(*a, **k):
        raise us.SiteError('server_error', 'https://x/events', 503)
    us.scrape_venue = down
    try:
        for _ in range(2):
            try:
                us.guarded_scrape(key, 'daily', 'haiku', True)
                assert False
            except us.SiteError:
                pass                                   # skipped this run, never VenueSuspended
        assert pol.suspension(key) is None
    finally:
        us.scrape_venue = real


def test_error_kind():
    assert us.error_kind(us.BlockedPageError('Cloudflare challenge at https://x/')) == 'block'
    assert us.error_kind(us.SiteError('server_error', 'https://x/', 503)) == 'site_error'
    assert us.error_kind(ValueError('x')) == 'other'
    assert str(us.SiteError('server_error', 'https://x/', 503)) == 'server error (HTTP 503) at https://x/'


def test_robots_review():
    text = '''User-agent: *
Content-Signal: search=yes,ai-train=no,use=reference
Allow: /

# Training crawlers
User-agent: ClaudeBot
Disallow: /
User-agent: AwarioSmartBot
User-agent: AwarioRssBot
Disallow: /
User-agent: *
Disallow: /wp-content/uploads/wpforms/
User-agent: *
Crawl-Delay: 120
'''

    class R:
        status_code, ok, headers = 200, True, {'content-type': 'text/plain'}
    R.text = text
    import requests
    real, requests.get = requests.get, lambda *a, **k: R()
    try:
        out = pol.robots_review('https://www.example.org/events/list/')
    finally:
        requests.get = real
    assert out['allowed'] and out['crawl_delay'] == 120, out
    assert out['content_signals'] == {'search': 'yes', 'ai-train': 'no', 'use': 'reference'}
    assert out['blocked_agents'] == ['AwarioRssBot', 'AwarioSmartBot', 'ClaudeBot'], out['blocked_agents']


if __name__ == '__main__':
    for name, fn in list(globals().items()):
        if name.startswith('test_'):
            fn()
            print('PASS', name)
