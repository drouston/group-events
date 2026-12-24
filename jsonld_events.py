"""Events from schema.org JSON-LD markup on a venue page (venue setting "jsonld_events").

Sites publish this for search engines; reading it needs no LLM. Venue settings:
  jsonld_url_field: our field for the Event's own "url" (default event_url; offers.url is ticket_url)
  jsonld_title_prefixes: {prefix: room or None}, stripped from titles; a room goes to location
"""
import html as html_lib
import json
import re
from datetime import date, datetime
from urllib.parse import urljoin, urlparse
from zoneinfo import ZoneInfo

from bs4 import BeautifulSoup

LOCAL_TZ = ZoneInfo('America/Chicago')
STATUSES = {'eventcancelled': 'canceled', 'eventcanceled': 'canceled', 'eventpostponed': 'postponed',
            'eventrescheduled': 'scheduled', 'eventscheduled': 'scheduled', 'eventmovedonline': 'scheduled'}
TYPE_HINTS = {'comedyevent': 'comedy', 'musicevent': 'music', 'theaterevent': 'performing_arts',
              'danceevent': 'performing_arts', 'sportsevent': 'sports', 'visualartsevent': 'arts'}
# Page show links missing from the markup above this share mean it's stale: read the page instead.
# Not zero: a page can keep links for days already past, which the markup drops.
MAX_MISSING_SHARE = 0.2


def _types(obj):
    t = obj.get('@type') or []
    return [str(x).lower() for x in (t if isinstance(t, list) else [t])]


def find_events(obj):
    """Every Event-typed object with a startDate, wherever it sits (@graph, arrays, other keys)."""
    if isinstance(obj, list):
        for x in obj:
            yield from find_events(x)
    elif isinstance(obj, dict):
        if obj.get('startDate') and any(t.endswith('event') for t in _types(obj)):
            yield obj
            return  # a festival's subEvents would double-count
        for v in obj.values():
            if isinstance(v, (dict, list)):
                yield from find_events(v)


def page_blocks(page_html):
    """Parsed JSON-LD blocks; a block that doesn't parse is skipped."""
    soup = BeautifulSoup(page_html, 'html.parser')
    blocks = []
    for tag in soup.find_all('script', type='application/ld+json'):
        try:
            blocks.append(json.loads(tag.string or tag.get_text() or '', strict=False))
        except ValueError:
            continue
    return blocks


def local_datetime(value):
    """(YYYY-MM-DD, HH:MM or None) in Central time; a value without a zone is taken as local."""
    if not value:
        return None, None
    s = str(value).strip()
    if re.fullmatch(r'\d{4}-\d{2}-\d{2}', s):
        return s, None
    try:
        dt = datetime.fromisoformat(s.replace('Z', '+00:00'))
    except ValueError:
        return None, None
    if dt.tzinfo:
        dt = dt.astimezone(LOCAL_TZ)
    return dt.strftime('%Y-%m-%d'), dt.strftime('%H:%M')


def _first(x):
    return x[0] if isinstance(x, list) and x else x


def _price(offers):
    offers = offers if isinstance(offers, list) else [offers] if offers else []
    prices = []
    for o in offers:
        if isinstance(o, dict):
            for k in ('price', 'lowPrice', 'highPrice'):
                try:
                    prices.append(float(str(o.get(k)).replace('$', '').replace(',', '')))
                except (TypeError, ValueError):
                    pass
    if not prices:
        return None
    fmt = lambda p: f'${p:.0f}' if p == int(p) else f'${p:.2f}'
    lo, hi = min(prices), max(prices)
    return 'Free' if hi == 0 else fmt(lo) if lo == hi else f'{fmt(lo)}-{fmt(hi)}'


def _text(value, limit=300):
    if not value:
        return None
    t = BeautifulSoup(html_lib.unescape(str(value)), 'html.parser').get_text(' ', strip=True)
    return re.sub(r'\s+', ' ', t)[:limit] or None


def to_event(obj, venue, page_url):
    """One of our event dicts from a schema.org Event, or None when it has no usable name or date."""
    name = html_lib.unescape(str(obj.get('name') or '')).strip()
    start_date, start_time = local_datetime(obj.get('startDate'))
    if not name or not start_date:
        return None
    location = None
    for prefix, room in (venue.get('jsonld_title_prefixes') or {}).items():
        if name.lower().startswith(prefix.lower()):
            name, location = name[len(prefix):].strip(), room or None
            break
    end_date, end_time = local_datetime(obj.get('endDate'))
    _, doors_time = local_datetime(obj.get('doorTime'))
    offers = obj.get('offers')
    offer = _first(offers) if isinstance(_first(offers), dict) else {}
    url = urljoin(page_url, obj['url']) if obj.get('url') else None
    ticket = urljoin(page_url, offer['url']) if offer.get('url') else None
    url_field = venue.get('jsonld_url_field', 'event_url')
    links = {'ticket_url': ticket, 'event_url': None}
    links[url_field] = url or links[url_field]
    status = str(obj.get('eventStatus') or '').rstrip('/').rsplit('/', 1)[-1].lower()
    availability = ' '.join(str(o.get('availability', '')) for o in (offers if isinstance(offers, list) else [offer])
                            if isinstance(o, dict))
    return {
        'name': name,
        'start_date': start_date,
        'start_time': start_time,
        'end_date': end_date if end_date and end_date != start_date else None,
        'end_time': end_time,
        'doors_time': doors_time,
        'multi_day': bool(end_date and end_date != start_date),
        'location': location,
        'price': _price(offers),
        'ticket_url': links['ticket_url'],
        'event_url': links['event_url'],
        'description': _text(obj.get('description')),
        'genre': None,
        'event_type': next((TYPE_HINTS[t] for t in _types(obj) if t in TYPE_HINTS), None),
        'event_status': STATUSES.get(status, 'scheduled'),
        'sold_out': 'soldout' in availability.lower(),
        'date_changed': status == 'eventrescheduled',
        'openers': None,
        'confidence': {},
    }


def read_events(page_html, venue, page_url, today=None):
    """Upcoming events from the page's JSON-LD, one per link and start."""
    today = (today or date.today()).isoformat()
    events, seen = [], set()
    for block in page_blocks(page_html):
        for obj in find_events(block):
            ev = to_event(obj, venue, page_url)
            if not ev or ev['start_date'] < today:
                continue
            key = (ev['ticket_url'] or ev['event_url'] or ev['name'], ev['start_date'], ev['start_time'])
            if key not in seen:
                seen.add(key)
                events.append(ev)
    return events


def missing_page_links(page_html, events, page_url):
    """(page links of the markup's own link shape that the markup lacks, page links of that shape).
    The shape is each markup link's host and path minus its last segment (e.g. /shows/)."""
    marked = {u for e in events for u in (e['ticket_url'], e['event_url']) if u}
    shapes = {(urlparse(u).netloc, urlparse(u).path.rsplit('/', 1)[0] + '/') for u in marked}
    soup = BeautifulSoup(page_html, 'html.parser')
    on_page = set()
    for a in soup.find_all('a', href=True):
        u = urljoin(page_url, a['href'].strip())
        p = urlparse(u)
        if (p.netloc, p.path.rsplit('/', 1)[0] + '/') in shapes and p.path.rsplit('/', 1)[-1]:
            on_page.add(u.split('#')[0])
    return sorted(on_page - marked), on_page


def usable(page_html, events, page_url):
    """(ok, note): False when the markup has no events or misses too many of the page's show links."""
    if not events:
        return False, 'no upcoming events in JSON-LD'
    missing, on_page = missing_page_links(page_html, events, page_url)
    note = f'{len(events)} events; page show links {len(on_page)}, missing from markup {len(missing)}'
    if missing:
        note += f' (e.g. {", ".join(missing[:3])})'
    return len(missing) <= MAX_MISSING_SHARE * len(on_page), note
