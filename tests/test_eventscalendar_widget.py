"""eventscalendar.co widget parser. Run: python tests/test_eventscalendar_widget.py"""
import os
import sys
from datetime import date

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
import eventscalendar_widget as ew  # noqa: E402

VENUE = {'name': 'White Horse', 'eventscalendar_widget': {'weeks': 2, 'skip_titles': [r'^\$\d+ cover$']}}
TODAY = date(2026, 12, 28)


def card(title, day, times=None):
    spans = ''.join(f'<span>{t}</span>' for t in times) if times else ''
    time_line = f'<div class="cl-event-list__event__date">{spans}</div>' if times is not None else ''
    return (f'<div class="cl-event-list__event"><div class="cl-event-list__event__dot"></div>'
            f'<div class="cl-event-list__event__details"><div class="cl-event-list__event__title">{title}</div>'
            f'<div class="cl-event-list__event__date">{day}</div>{time_line}'
            f'<div class="cl-event-list__event__location"><a href="http://maps.google.com/?q="></a></div></div></div>')


def day_list(*cards):
    return f'<div class="responsive-container cl-event-list" breakpoint="max">{"".join(cards)}</div>'


MON = day_list(card('$5 Cover', 'Monday, December 28, 2026', ['7:30pm', '-', '1:00am']),
               card('Jordan Matthew Young', 'Monday, December 28, 2026', ['8:00pm', '-', '9:45pm']),
               card('Phil Hollie', 'Monday, December 28, 2026', ['10:30pm', '-', '12:15am']))


def test_parse_day_list():
    assert ew.parse_day_list(MON) == [('$5 Cover', '2026-12-28', '19:30', '01:00'),
                                      ('Jordan Matthew Young', '2026-12-28', '20:00', '21:45'),
                                      ('Phil Hollie', '2026-12-28', '22:30', '00:15')]
    untimed = day_list(card('Missy Beth &amp; The Morning Afters', 'Friday, January 1, 2027'),
                       card('Noon Show', 'Friday, January 1, 2027', ['12pm']))
    assert ew.parse_day_list(untimed) == [('Missy Beth & The Morning Afters', '2027-01-01', None, None),
                                          ('Noon Show', '2027-01-01', '12:00', None)]


def test_read_events_skips_notices_past_and_repeats():
    past = day_list(card('Old Show', 'Sunday, December 27, 2026', ['8:00pm', '-', '9:00pm']))
    events = ew.read_events([past, MON, MON], VENUE, today=TODAY)
    assert [(e['name'], e['start_date'], e['start_time'], e['end_time']) for e in events] == [
        ('Jordan Matthew Young', '2026-12-28', '20:00', '21:45'), ('Phil Hollie', '2026-12-28', '22:30', '00:15')]
    assert all(e['event_status'] == 'scheduled' and e['ticket_url'] is None and e['end_date'] is None for e in events)


def test_list_for_day():
    assert ew._list_for_day(MON, '28') == MON
    assert ew._list_for_day(MON, '29') is None
    assert ew._list_for_day('', '28') is None


if __name__ == '__main__':
    for name, fn in list(globals().items()):
        if name.startswith('test_'):
            fn()
            print('ok', name)
