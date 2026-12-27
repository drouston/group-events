"""Calendar platform date marks. Run: python tests/test_date_marks.py"""
import os
import sys
from datetime import date

from bs4 import BeautifulSoup

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
import date_marks  # noqa: E402

TODAY = date(2026, 12, 26)


def run(html, setting=True):
    soup = BeautifulSoup(html, 'html.parser')
    marked, skipped = date_marks.mark(soup, setting, today=TODAY)
    return soup.get_text('\n', strip=True).split('\n'), marked, skipped


def test_formidable_cells():
    html = '''
    <div class="frmcal-day frm-inactive" data-date="2027-11-29"><span class="frmcal_num">29</span>
      <div class="frmcal-content"><a>Spillover</a></div></div>
    <div class="frmcal-day" data-date="2026-12-03"><span class="frmcal_num">3</span><div class="frmcal-content"></div></div>
    <div class="frmcal-day" data-date="2026-12-04"><span class="frmcal_num">4</span>
      <div class="frmcal-content"><div>Voodoo Rodeo</div><div>Time: 8:30 PM</div></div></div>
    <div class="frmcal-day" data-date="2026-12-05"><span class="frmcal_num">6</span>
      <div class="frmcal-content"><div>Mismatch</div></div></div>'''
    lines, marked, skipped = run(html)
    assert marked == 1 and lines[lines.index('[date: 2026-12-04]') + 2] == 'Voodoo Rodeo'
    assert skipped == {'empty': 1, 'day mismatch': 1}  # inactive cell isn't selected at all


def test_events_calendar_month_and_list():
    month = '''<table><tr>
    <td class="tribe-events-calendar-month__day"><button><time class="tribe-events-calendar-month__day-date-daynum"
      datetime="2026-12-04">4</time></button>
      <article class="tribe-events-calendar-month__calendar-event"><time datetime="2026-12-04">9:00 PM</time>
      <a>Classic Numbers</a></article></td>
    <td class="tribe-events-calendar-month__day"><time class="tribe-events-calendar-month__day-date-daynum"
      datetime="2026-12-05">5</time><div class="tribe-events-calendar-month__events"></div></td></tr></table>'''
    lines, marked, skipped = run(month)
    assert marked == 1 and lines[0] == '[date: 2026-12-04]' and skipped == {'empty': 1}
    listing = '''<li class="tribe-events-calendar-list__event-row"><div><time
      class="tribe-events-calendar-list__event-date-tag-datetime" datetime="2027-01-08">8</time></div>
      <article><a>Show</a></article></li>'''
    assert run(listing)[0][0] == '[date: 2027-01-08]'


def test_squarespace_range_and_microdata_time():
    sq = '''<article class="eventlist-event"><h1>Karaoke</h1><ul><li>
      <time class="event-date" datetime="2026-06-14">Sun, Jun 14</time><time class="event-time-localized" datetime="2026-06-14">8 PM</time>
      <time class="event-date" datetime="2026-12-27">Sun, Dec 27</time></li></ul></article>'''
    assert run(sq)[0][0] == '[date: 2026-06-14 to 2026-12-27]'
    md = '''<div itemscope itemtype="http://schema.org/Event"><span itemprop="startDate" datetime="2026-12-28T21:00:00">Mon</span>
      <span itemprop="name">Late</span></div>
      <div itemscope itemtype="http://schema.org/Event"><span itemprop="startDate" datetime="2026-12-26T00:00:00">Sat</span>
      <span itemprop="name">Untimed</span></div>'''
    lines = run(md)[0]
    assert '[date: 2026-12-28 21:00]' in lines and '[date: 2026-12-26]' in lines


def test_bad_and_implausible_dates_and_platform_filter():
    html = '''<article class="eventlist-event"><time class="event-date" datetime="2031-01-01">x</time><a>Far</a></article>
      <article class="eventlist-event"><time class="event-date" datetime="soon">x</time><a>Bad</a></article>'''
    assert run(html)[1:] == (0, {'no date': 2})
    one = '<article class="eventlist-event"><time class="event-date" datetime="2026-12-30">x</time><a>A</a></article>'
    assert run(one, ['formidable'])[1] == 0 and run(one, ['squarespace'])[1] == 1


if __name__ == '__main__':
    for t in (test_formidable_cells, test_events_calendar_month_and_list,
              test_squarespace_range_and_microdata_time, test_bad_and_implausible_dates_and_platform_filter):
        try:
            t()
            print('PASS', t.__name__)
        except AssertionError as e:
            print('FAIL', t.__name__, '\n', e)
