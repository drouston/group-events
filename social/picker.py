"""Candidate events for a social post: the post type's date/time window plus the selection rules."""
from __future__ import annotations

import re
from datetime import date, timedelta

from cities import HOST_CITY_GROUPS
from social.render import CITIES

# Post type: built on that weekday (Mon=0), date window as offsets from build day,
# earliest start time ('' = any, untimed allowed), pick count, sold-out shows allowed.
RULES = {
    'week':    {'weekday': 0, 'days': (0, 3), 'after': '17:30', 'picks': (5, 7), 'sold_out': False},
    'weekend': {'weekday': 3, 'days': (1, 3), 'after': '',      'picks': (6, 9), 'sold_out': True},
    'tonight': {'weekday': 4, 'days': (0, 0), 'after': '17:00', 'picks': (5, 6), 'sold_out': False},
}
MAX_PER_VENUE = 2
CANCELED_TEXT = re.compile(r'\b(cancel+ed|postponed)\b', re.I)


def type_for(day: date) -> str | None:
    return next((t for t, r in RULES.items() if r['weekday'] == day.weekday()), None)


def window(post_type: str, day: date) -> tuple[date, date]:
    a, b = RULES[post_type]['days']
    return day + timedelta(days=a), day + timedelta(days=b)


def candidates(conn, is_pg: bool, city_code: str, post_type: str, day: date) -> list[dict]:
    """Approved, visible, scheduled, non-duplicate events in the window, in start order."""
    rule = RULES[post_type]
    start, end = window(post_type, day)
    cities = HOST_CITY_GROUPS[CITIES[city_code]['domain']]
    ph = '%s' if is_pg else '?'
    vis = 'true' if is_pg else '1'
    c = conn.cursor()
    c.execute(f'''SELECT id, name, venue, location, start_date, start_time, genre, sold_out, description, event_type
                  FROM events
                  WHERE status = 'approved' AND visible = {vis}
                    AND COALESCE(event_status, 'scheduled') = 'scheduled'
                    AND duplicate_of_id IS NULL
                    AND start_date BETWEEN {ph} AND {ph}
                    AND city IN ({', '.join([ph] * len(cities))})
                  ORDER BY start_date, start_time''',
              (start.isoformat(), end.isoformat(), *cities))
    out = []
    for (id_, name, venue, room, sdate, stime, genre, sold_out, desc, etype) in c.fetchall():
        if rule['after'] and (not stime or stime < rule['after']):
            continue
        if sold_out and not rule['sold_out']:
            continue
        if CANCELED_TEXT.search(f'{name} {desc or ""}'):
            continue
        out.append({'id': id_, 'title': name, 'venue': venue, 'room': room or None, 'start_date': sdate[:10],
                    'start_time': stime, 'genre': genre, 'sold_out': bool(sold_out),
                    'event_type': etype, 'description': (desc or '')[:300]})
    return out


def cap_venues(events: list[dict], limit: int = MAX_PER_VENUE) -> list[dict]:
    seen: dict[str, int] = {}
    out = []
    for e in events:
        seen[e['venue']] = seen.get(e['venue'], 0) + 1
        if seen[e['venue']] <= limit:
            out.append(e)
    return out


def fallback_pick(cands: list[dict], n: int) -> list[dict]:
    """Picks without the LLM: spread across days in start order, venue cap applied."""
    pool = cap_venues(cands)
    days = sorted({e['start_date'] for e in pool})
    by_day = {d: [e for e in pool if e['start_date'] == d] for d in days}
    picks = []
    while len(picks) < n and any(by_day.values()):
        for d in days:
            if by_day[d] and len(picks) < n:
                picks.append(by_day[d].pop(0))
    return sorted(picks, key=lambda e: (e['start_date'], e['start_time'] or '99'))
