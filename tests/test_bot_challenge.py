import os
import sys

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from universal_scraper import is_bot_challenge

CHALLENGE = ('<html><head><title>Just a moment...</title></head><body>'
             '<script>window._cf_chl_opt = {cvId: "3"};</script>'
             '<script src="/cdn-cgi/challenge-platform/h/g/orchestrate/chl_page/v1"></script></body></html>')
NORMAL = ('<html><head><title>Calendar</title>'
          '<script src="/cdn-cgi/challenge-platform/scripts/jsd/main.js"></script></head>'
          '<body><h2>Fri Dec 4 · 8pm · Some Band</h2></body></html>')
VERCEL = ('<html><head><title>Vercel Security Checkpoint</title></head><body>'
          '<a href="https://vercel.link/security-checkpoint">Learn more</a></body></html>')


def test_challenge_page_detected():
    assert is_bot_challenge(CHALLENGE) == 'Cloudflare'


def test_vercel_checkpoint_detected():
    assert is_bot_challenge(VERCEL) == 'Vercel'


def test_normal_cloudflare_page_not_detected():
    # Many Cloudflare sites inject challenge-platform scripts on normal pages.
    assert not is_bot_challenge(NORMAL)


if __name__ == '__main__':
    for name, fn in list(globals().items()):
        if name.startswith('test_'):
            fn()
            print('PASS', name)
