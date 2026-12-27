"""Write a calendar platform's machine-readable dates into the page text (venue setting "date_marks").

Month grids show bare day numbers, and the LLM guesses the month (Shady Acres, 2026-12-22/24).
Each pattern names a platform's event or day container and where its date sits; a container
with no event, an unparseable date, or a day number that disagrees with the date gets no mark.
"""
import re
from datetime import date, timedelta

from bs4 import NavigableString

PATTERNS = [
    # Formidable Forms calendar: day cells; .frm-inactive cells (neighbouring month) carry wrong years.
    {'platform': 'formidable', 'container': '.frmcal-day[data-date]:not(.frm-inactive)',
     'attr': 'data-date', 'day': '.frmcal_num', 'events': '.frmcal-content *'},
    # The Events Calendar month grid: day cells.
    {'platform': 'events_calendar', 'container': 'td.tribe-events-calendar-month__day',
     'date': 'time.tribe-events-calendar-month__day-date-daynum[datetime]', 'attr': 'datetime',
     'day': 'time.tribe-events-calendar-month__day-date-daynum', 'events': '.tribe-events-calendar-month__calendar-event'},
    # The Events Calendar list view: one event per row.
    {'platform': 'events_calendar', 'container': 'li.tribe-events-calendar-list__event-row',
     'date': 'time.tribe-events-calendar-list__event-date-tag-datetime[datetime]', 'attr': 'datetime'},
    # Squarespace event list: the first event-date is the start, a second one the end.
    {'platform': 'squarespace', 'container': 'article.eventlist-event',
     'date': 'time.event-date[datetime]', 'end': 'time.event-date[datetime] ~ time.event-date[datetime]',
     'attr': 'datetime'},
    # schema.org microdata (Tendenci and others).
    {'platform': 'microdata', 'container': '[itemscope][itemtype$="/Event"]',
     'date': '[itemprop="startDate"]', 'end': '[itemprop="endDate"]', 'attr': ('datetime', 'content')},
]
VALUE = re.compile(r'(\d{4}-\d{2}-\d{2})(?:[T ](\d{2}):(\d{2}))?')
PAST_DAYS, FUTURE_DAYS = 400, 730


def parse(value, today=None):
    """(YYYY-MM-DD, HH:MM or None) from an attribute value, or None when it isn't a plausible date.
    Midnight is read as no time (Tendenci writes T00:00:00 for untimed events)."""
    m = VALUE.match((value or '').strip())
    if not m:
        return None
    try:
        d = date.fromisoformat(m.group(1))
    except ValueError:
        return None
    today = today or date.today()
    if not today - timedelta(days=PAST_DAYS) <= d <= today + timedelta(days=FUTURE_DAYS):
        return None
    hm = f'{m.group(2)}:{m.group(3)}' if m.group(2) and (m.group(2), m.group(3)) != ('00', '00') else None
    return m.group(1), hm


def _value(el, attr):
    for a in (attr if isinstance(attr, tuple) else (attr,)):
        if el.get(a):
            return el[a]
    return None


def mark(soup, setting=True, today=None):
    """Insert a "[date: …]" line at the top of each dated container. Returns (marked, {reason: skipped})."""
    patterns = PATTERNS if setting is True else [p for p in PATTERNS if p['platform'] in setting]
    marked, skipped, done = 0, {}, set()

    def skip(reason):
        skipped[reason] = skipped.get(reason, 0) + 1

    for p in patterns:
        for box in soup.select(p['container']):
            if id(box) in done:
                continue
            done.add(id(box))
            src = box.select_one(p['date']) if p.get('date') else box
            parsed = parse(_value(src, p['attr']), today) if src else None
            if not parsed:
                skip('no date')
                continue
            if p.get('events') and not any(e.get_text(strip=True) for e in box.select(p['events'])):
                skip('empty')
                continue
            if p.get('day'):
                day = box.select_one(p['day'])
                if not day or day.get_text(strip=True).lstrip('0') != parsed[0][-2:].lstrip('0'):
                    skip('day mismatch')
                    continue
            if any(a.get('data-date-mark') == parsed[0] for a in box.parents if hasattr(a, 'get')):
                skip('repeat')
                continue
            end_el = box.select_one(p['end']) if p.get('end') else None
            end = parse(_value(end_el, p['attr']), today) if end_el else None
            label = ' '.join(x for x in parsed if x)
            if end and end[0] > parsed[0]:
                label += f" to {end[0]}"
            box['data-date-mark'] = parsed[0]
            box.insert(0, NavigableString(f"[date: {label}]"))
            marked += 1
    return marked, skipped
