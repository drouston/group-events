"""schema.org JSON-LD reader. Run: python tests/test_jsonld_events.py"""
import json
import os
import sys
from datetime import date

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
import jsonld_events as jl  # noqa: E402

URL = 'https://club.example/calendar'
VENUE = {'name': 'Club', 'jsonld_url_field': 'ticket_url',
         'jsonld_title_prefixes': {'Special Event: ': None, 'The Red Room: ': 'The Red Room'}}
TODAY = date(2026, 12, 24)


def page(events, links=(), wrap='Events'):
    block = {'@type': 'Place', wrap: events} if wrap else events
    anchors = ''.join(f'<a href="{u}">x</a>' for u in links)
    return (f'<html><script type="application/ld+json">{json.dumps(block)}</script>'
            f'<script type="application/ld+json">{{not json</script><body>{anchors}</body></html>')


def ev(name, start, url, **kw):
    return dict({'@type': 'Event', 'name': name, 'startDate': start, 'url': url}, **kw)


def test_fields_and_time_zone():
    html = page([ev('Special Event: Aries Spears', '2026-12-27T01:00:00Z', '/shows/1',
                    offers={'price': '25', 'availability': 'https://schema.org/SoldOut'}),
                 ev('The Red Room: Kat Bird', '2026-12-26T19:30:00', '/shows/2', **{'@type': 'ComedyEvent'}),
                 ev('Past Show', '2026-12-20T02:00:00Z', '/shows/0')])
    out = jl.read_events(html, VENUE, URL, today=TODAY)
    assert [e['name'] for e in out] == ['Aries Spears', 'Kat Bird'], out
    a, k = out
    assert (a['start_date'], a['start_time']) == ('2026-12-26', '19:00'), a          # UTC to Central
    assert a['ticket_url'] == 'https://club.example/shows/1' and a['event_url'] is None
    assert a['price'] == '$25' and a['sold_out'] and a['location'] is None
    assert (k['start_time'], k['location'], k['event_type']) == ('19:30', 'The Red Room', 'comedy'), k


def test_statuses_and_graph():
    html = page({'@graph': [ev('A', '2027-01-05T20:00:00-06:00', '/shows/1', eventStatus='https://schema.org/EventCancelled'),
                            ev('B', '2027-01-06T20:00:00-06:00', '/shows/2', eventStatus='EventPostponed'),
                            ev('C', '2027-01-07', '/shows/3', eventStatus='https://schema.org/EventRescheduled')]}, wrap=None)
    out = {e['name']: e for e in jl.read_events(html, VENUE, URL, today=TODAY)}
    assert out['A']['event_status'] == 'canceled' and out['B']['event_status'] == 'postponed'
    assert out['C']['event_status'] == 'scheduled' and out['C']['date_changed'] and out['C']['start_time'] is None


def test_usable_checks_page_links():
    shows = [ev(f'S{i}', '2027-01-05T02:00:00Z', f'/shows/{i}') for i in range(10)]
    events = jl.read_events(page(shows), VENUE, URL, today=TODAY)
    links = [f'/shows/{i}' for i in range(10)] + ['/events/99', '/shows/old']   # /events/ is another shape
    assert jl.usable(page(shows, links), events, URL)[0]                          # 1 of 11 missing: past day
    stale = links + ['/shows/new1', '/shows/new2']
    assert not jl.usable(page(shows, stale), events, URL)[0]                      # 3 of 13 missing
    assert not jl.usable(page([]), [], URL)[0]


if __name__ == '__main__':
    for t in (test_fields_and_time_zone, test_statuses_and_graph, test_usable_checks_page_links):
        try:
            t()
            print('PASS', t.__name__)
        except AssertionError as e:
            print('FAIL', t.__name__, '\n', e)
