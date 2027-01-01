"""Build and render Instagram carousel slides (1080x1350 PNG) from the templates in templates/social/.

From the social kit: one Jinja template per slide type, screenshotted with headless Chrome
(the same Chrome Selenium uses for scraping, so no Playwright).
"""
from __future__ import annotations

import os
import tempfile
from dataclasses import dataclass
from datetime import date
from pathlib import Path

from jinja2 import Environment, FileSystemLoader, select_autoescape

ROOT = Path(__file__).resolve().parent.parent
TEMPLATES = ROOT / 'templates'
FONTS = ROOT / 'static' / 'social' / 'fonts'
WIDTH, HEIGHT = 1080, 1350

CITIES = {
    'HOU': {'code': 'HOU', 'name': 'Houston', 'handle': 'houeventlist', 'domain': 'houeventlist.com',
            'tz': 'America/Chicago', 'prev': None, 'next': 'ATX'},
    'ATX': {'code': 'ATX', 'name': 'Austin', 'handle': 'atxeventlist', 'domain': 'atxeventlist.com',
            'tz': 'America/Chicago', 'prev': 'HOU', 'next': None},  # next: 'DFW' once it posts
    'DFW': {'code': 'DFW', 'name': 'Dallas-Fort Worth', 'handle': 'dfweventlist', 'domain': 'dfweventlist.com',
            'tz': 'America/Chicago', 'prev': 'ATX', 'next': None},
}

# Post type -> theme, cover template, labels.
POST_TYPES = {
    'tonight': {'theme': 'fri', 'cover': 'social/cover_tonight.html', 'top_label': 'TONIGHT IN {code}', 'badge': 'TONIGHT'},
    'weekend': {'theme': 'thu', 'cover': 'social/cover_days.html', 'top_label': 'THIS WEEKEND IN {code}', 'badge': None, 'heading': 'THIS WEEKEND IN'},
    'week':    {'theme': 'mon', 'cover': 'social/cover_days.html', 'top_label': 'THIS WEEK IN {code}', 'badge': None, 'heading': 'THIS WEEK IN'},
}
# A post is one cover slide listing every pick. post['event_slides'] adds a slide per event and a closing
# slide (event.html, closing.html), off by default since 2026-12-31.

TAGLINE = 'live music · comedy · parties'


def fmt_time(t: str | None) -> str:
    """'19:00' -> '7:00 PM'; missing or unreadable -> 'TBA'."""
    try:
        h, m = (int(x) for x in t.split(':')[:2])
    except (AttributeError, ValueError):
        return 'TBA'
    return f"{(h % 12) or 12}:{m:02d} {'PM' if h >= 12 else 'AM'}"


def md(d: date) -> str:
    return d.strftime('%m.%d')


def title_size(name: str) -> int:
    """Title font size so the longest word fits one line (Bungee Shade ~0.81 em/char, box ~750 px)."""
    longest = max((len(w) for w in name.split()), default=1)
    size = min(128, int(750 / (0.81 * longest)))
    if len(name) > 36:
        size = min(size, 72)
    elif len(name) > 24:
        size = min(size, 88)
    return max(size, 56)


def prepare_event(e: dict) -> dict:
    e = dict(e)
    e['display_name'] = e.get('display_name') or e['title']
    e['venue_short'] = e.get('venue_short') or e['venue']
    if isinstance(e['start_date'], str):
        e['start_date'] = date.fromisoformat(e['start_date'][:10])
    return e


@dataclass
class Slide:
    name: str
    template: str
    ctx: dict


def build_slides(post: dict, font_base: str) -> list[Slide]:
    """post: {type, city, start, end, events: [...]} (dates as ISO strings)."""
    kind = POST_TYPES[post['type']]
    city = CITIES[post['city']]
    events = [prepare_event(e) for e in post['events']]
    base = {'city': city, 'theme': kind['theme'], 'font_base': font_base}
    total = len(events) + 2
    slides: list[Slide] = []

    start, end = date.fromisoformat(post['start']), date.fromisoformat(post['end'])
    if post['type'] == 'tonight':
        cover_ctx = {**base, 'day_name': start.strftime('%a').upper(), 'date_digits': list(md(start)),
                     'tagline': TAGLINE, 'events': events, 'full': not post.get('event_slides')}
    else:
        by_day: dict[date, list] = {}
        for e in sorted(events, key=lambda x: (x['start_date'], x.get('start_time') or '99')):
            by_day.setdefault(e['start_date'], []).append(e)
        n_days = len(by_day)
        full = not post.get('event_slides')
        per_day = None if full else (3 if n_days <= 3 else 2)
        days = [{'label': f"{d.strftime('%a').upper()} {md(d)}", 'events': evs[:per_day]}
                for d, evs in sorted(by_day.items())]
        cover_ctx = {**base, 'heading': kind['heading'], 'hero_size': 96 if full else (230 if n_days <= 3 else 170),
                     'range_start': md(start), 'range_end': md(end), 'days': days, 'full': full,
                     'day_cols': min(n_days, 3) if n_days <= 3 else 2,
                     'ev_size': 26}
    slides.append(Slide('00_cover', kind['cover'], cover_ctx))
    if not post.get('event_slides'):
        return slides

    for i, e in enumerate(events, start=2):
        # Multi-day posts put the day in the label so the time stays on one line.
        when_label = 'STARTS' if post['type'] == 'tonight' else f"{e['start_date'].strftime('%a').upper()} {md(e['start_date'])}"
        slides.append(Slide(f'{i - 1:02d}_event', 'social/event.html', {
            **base, 'e': e, 'index': i, 'total': total,
            'top_label': kind['top_label'].format(code=city['code']), 'badge': kind['badge'],
            'title_size': title_size(e['display_name']), 'when': fmt_time(e.get('start_time')),
            'when_label': when_label,
        }))

    slides.append(Slide(f'{total - 1:02d}_closing', 'social/closing.html', base))
    return slides


def make_env() -> Environment:
    return Environment(loader=FileSystemLoader(TEMPLATES), autoescape=select_autoescape(['html']))


def render_html(post: dict, font_base: str) -> list[tuple[str, str]]:
    """[(slide name, html)] for a post."""
    env = make_env()
    return [(s.name, env.get_template(s.template).render(**s.ctx)) for s in build_slides(post, font_base)]


def render_pngs(post: dict) -> list[tuple[str, bytes]]:
    """[(slide name, png bytes)], screenshotted in headless Chrome at exactly 1080x1350.

    A cover-only post drops events that don't fit the cover; post['events'] is trimmed to match."""
    from selenium import webdriver
    from selenium.webdriver.chrome.options import Options

    opts = Options()
    for arg in ('--headless', '--no-sandbox', '--disable-dev-shm-usage', '--disable-gpu', '--hide-scrollbars',
                '--allow-file-access-from-files'):
        opts.add_argument(arg)
    if os.environ.get('CHROME_PATH'):
        opts.binary_location = os.environ['CHROME_PATH']
    driver = webdriver.Chrome(options=opts)
    out = []
    try:
        driver.execute_cdp_cmd('Emulation.setDeviceMetricsOverride',
                               {'width': WIDTH, 'height': HEIGHT, 'deviceScaleFactor': 1, 'mobile': False})
        driver.set_script_timeout(15)
        with tempfile.TemporaryDirectory() as tmp:
            for name, html in render_html(post, FONTS.as_uri()):
                path = Path(tmp) / f'{name}.html'
                path.write_text(html, encoding='utf-8')
                driver.get(path.as_uri())
                driver.execute_async_script('const done = arguments[0]; document.fonts.ready.then(() => done());')
                out.append((name, driver.get_screenshot_as_png()))
                if not post.get('event_slides'):
                    shown = {str(x) for x in driver.execute_script(
                        "return [...document.querySelectorAll('.ev[data-id]')].map(e => e.dataset.id)")}
                    post['events'] = [e for e in post['events'] if str(e['id']) in shown]
    finally:
        driver.quit()
    return out
