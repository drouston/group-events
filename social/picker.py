"""Candidate events for a social post: the post type's date/time window plus the selection rules."""
from __future__ import annotations

import re
from datetime import date, timedelta

from cities import HOST_CITY_GROUPS
from social.render import CITIES

# Post type: built on that weekday (Mon=0), date window as offsets from build day,
# earliest start time ('' = any, untimed allowed), pick count, sold-out shows allowed.
# per_day: fill each day to this many (one per venue per day).
RULES = {
    'week':    {'weekday': 0, 'days': (0, 3), 'after': '17:30', 'picks': (5, 24), 'sold_out': False, 'per_day': 6},
    'weekend': {'weekday': 3, 'days': (0, 3), 'after': '',      'picks': (6, 20), 'sold_out': False, 'per_day': 5},
    'tonight': {'weekday': 4, 'days': (0, 0), 'after': '17:00', 'picks': (5, 6), 'sold_out': False},
}
MAX_PER_VENUE = 2
CANCELED_TEXT = re.compile(r'\b(cancel+ed|postponed)\b', re.I)
# Recurring nights and tribute/cover acts: used only when a day has nothing better.
FILLER_TEXT = re.compile(r'\b(tribute|salute to|cover band|songbook|the music of|open mic|jam|showcase|karaoke|'
                         r'trivia|bingo|weekly|every (mon|tues|wednes|thurs|fri|satur|sun)day)\b', re.I)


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
    c.execute(f'''SELECT id, name, venue, location, start_date, start_time, genre, sold_out, description, event_type,
                         recurring
                  FROM events
                  WHERE status = 'approved' AND visible = {vis}
                    AND COALESCE(event_status, 'scheduled') = 'scheduled'
                    AND duplicate_of_id IS NULL
                    AND start_date BETWEEN {ph} AND {ph}
                    AND city IN ({', '.join([ph] * len(cities))})
                  ORDER BY start_date, start_time''',
              (start.isoformat(), end.isoformat(), *cities))
    out = []
    for (id_, name, venue, room, sdate, stime, genre, sold_out, desc, etype, recurring) in c.fetchall():
        if rule['after'] and (not stime or stime < rule['after']):
            continue
        if sold_out and not rule['sold_out']:
            continue
        if CANCELED_TEXT.search(f'{name} {desc or ""}'):
            continue
        out.append({'id': id_, 'title': name, 'venue': venue, 'room': room or None, 'start_date': sdate[:10],
                    'start_time': stime, 'genre': genre, 'sold_out': bool(sold_out),
                    'event_type': etype, 'description': (desc or '')[:300],
                    'filler': recurring in ('yes', 'possible') or bool(FILLER_TEXT.search(name))})
    return out


def by_preference(events: list[dict]) -> list[dict]:
    """Non-filler events first, start order kept within each group."""
    return sorted(events, key=lambda e: bool(e.get('filler')))


def cap_venues(events: list[dict], limit: int = MAX_PER_VENUE, per_day: bool = False) -> list[dict]:
    """At most `limit` events per venue (per venue and day when per_day)."""
    seen: dict[tuple, int] = {}
    out = []
    for e in events:
        key = (e['venue'], e['start_date'] if per_day else None)
        seen[key] = seen.get(key, 0) + 1
        if seen[key] <= limit:
            out.append(e)
    return out


def venue_cap(post_type: str, events: list[dict]) -> list[dict]:
    """The post type's venue cap: one per venue per day for per-day posts, else MAX_PER_VENUE overall."""
    if RULES[post_type].get('per_day'):
        return cap_venues(events, 1, per_day=True)
    return cap_venues(events)


def fill_days(post_type: str, picks: list[dict], cands: list[dict]) -> list[dict]:
    """Each day gets up to per_day events: the LLM's picks first, then unpicked candidates in start order.
    An act already in the post (same title, another night of a run) isn't repeated."""
    n = RULES[post_type]['per_day']
    picked = {e['id'] for e in picks}
    out, titles = [], set()
    for e in venue_cap(post_type, picks + by_preference([c for c in cands if c['id'] not in picked])):
        key = e['title'].strip().lower()
        if key not in titles and sum(x['start_date'] == e['start_date'] for x in out) < n:
            out.append(e)
            titles.add(key)
    return out


def fallback_pick(cands: list[dict], n: int, post_type: str = 'weekend') -> list[dict]:
    """Picks without the LLM: spread across days in start order, venue cap applied."""
    pool = venue_cap(post_type, by_preference(cands))
    days = sorted({e['start_date'] for e in pool})
    by_day = {d: [e for e in pool if e['start_date'] == d] for d in days}
    picks = []
    while len(picks) < n and any(by_day.values()):
        for d in days:
            if by_day[d] and len(picks) < n:
                picks.append(by_day[d].pop(0))
    return sorted(picks, key=lambda e: (e['start_date'], e['start_time'] or '99'))
