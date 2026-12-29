"""Reader for the eventscalendar.co "Events Calendar" widget (a Wix app by inlight labs; not The Events
Calendar WordPress plugin). The widget renders in a shadow root inside an iframe and shows one day of a
week strip at a time, so the page text never holds the events: walk() clicks through days and weeks in
a live browser, and read_events() turns the collected day lists into event dicts. White Horse, 2026-12-28.
"""
import re
import time
from datetime import date, datetime

from bs4 import BeautifulSoup

IFRAME = 'iframe[src*="eventscalendar.co"], iframe[title="Events Calendar"]'
# Every call finds the widget's shadow root first; the widget re-renders, so nothing is cached.
ROOT_JS = ("const host = [...document.querySelectorAll('*')].find(e => e.shadowRoot);"
           "const r = host && host.shadowRoot; if (!r) return null;")
DAYS_JS = ROOT_JS + """
    return [...r.querySelectorAll('.cl-view-week__navigation__days__day')].map(b => [
        (b.querySelector('.cl-view-week__navigation__days__day__date') || {}).textContent || '',
        b.querySelectorAll('.cl-view-week__navigation__days__day__events__dot').length]);"""
CLICK_DAY_JS = ROOT_JS + "r.querySelectorAll('.cl-view-week__navigation__days__day')[arguments[0]].click(); return true;"
LIST_JS = ROOT_JS + "const l = r.querySelector('.cl-event-list'); return l ? l.outerHTML : '';"
NEXT_WEEK_JS = ROOT_JS + """
    const next = r.querySelectorAll('.cl-header__navigation > svg')[1]; if (!next) return false;
    next.dispatchEvent(new MouseEvent('click', {bubbles: true})); return true;"""


class WidgetError(Exception):
    """The widget didn't load or stopped responding to clicks."""


def _wait(fn, timeout, step=0.5):
    end = time.time() + timeout
    while time.time() < end:
        value = fn()
        if value:
            return value
        time.sleep(step)
    return None


def walk(driver, weeks, before_week=None, load_timeout=30):
    """Day-list HTML for every day with events over `weeks` weeks. A day's dots only say it has events
    (Jan 1, 2027: 3 dots, 7 listings), so they aren't a count. before_week runs before each
    next-week click (each one fetches that week's data)."""
    from selenium.webdriver.common.by import By
    frame = _wait(lambda: driver.find_elements(By.CSS_SELECTOR, IFRAME), load_timeout)
    if not frame:
        raise WidgetError('widget iframe not found')
    driver.switch_to.frame(frame[0])
    days = _wait(lambda: driver.execute_script(DAYS_JS), load_timeout)
    if not days:
        raise WidgetError('widget week strip did not render')
    lists = []
    for week in range(weeks):
        for i, (day_number, count) in enumerate(days):
            if not count:
                continue
            driver.execute_script(CLICK_DAY_JS, i)
            # The list re-renders after the click; wait until it shows this day.
            html = _wait(lambda: _list_for_day(driver.execute_script(LIST_JS), day_number), 10)
            if not html:
                raise WidgetError(f'day {day_number} list did not load (week {week + 1})')
            lists.append(html)
        if week == weeks - 1:
            break
        if before_week:
            before_week()
        first = days[0][0]
        if not driver.execute_script(NEXT_WEEK_JS):
            raise WidgetError('next-week arrow not found')
        days = _wait(lambda: (lambda d: d if d and d[0][0] != first else None)(driver.execute_script(DAYS_JS)), 15)
        if not days:
            raise WidgetError(f'week {week + 2} did not load')
    return lists


def _list_for_day(html, day_number):
    """The list HTML when its listings fall on that day of the month, else None."""
    first = re.search(r'cl-event-list__event__date">\s*\w+, \w+ (\d{1,2}), \d{4}', html or '')
    return html if first and first.group(1) == day_number.strip() else None


def _time(text):
    m = re.fullmatch(r'(\d{1,2})(?::(\d{2}))?\s*([ap])\.?m\.?', text.strip().lower())
    if not m:
        return None
    hour = int(m.group(1)) % 12 + (12 if m.group(3) == 'p' else 0)
    return f'{hour:02d}:{m.group(2) or "00"}'


def parse_day_list(html):
    """[(name, YYYY-MM-DD, start HH:MM or None, end HH:MM or None)] from one day's list."""
    out = []
    for card in BeautifulSoup(html, 'html.parser').select('.cl-event-list__event'):
        title = card.select_one('.cl-event-list__event__title')
        lines = card.select('.cl-event-list__event__date')
        if not title or not lines:
            continue
        try:
            day = datetime.strptime(lines[0].get_text(' ', strip=True), '%A, %B %d, %Y').date().isoformat()
        except ValueError:
            continue
        spans = [s.get_text(strip=True) for s in lines[1].find_all('span')] if len(lines) > 1 else []
        times = [t for t in (_time(s) for s in spans) if t]
        out.append((title.get_text(' ', strip=True), day, times[0] if times else None,
                    times[1] if len(times) > 1 else None))
    return out


def read_events(day_lists, venue, today=None):
    """Upcoming event dicts from walk()'s day lists. Titles matching the venue's widget
    'skip_titles' patterns (house notices such as a nightly cover charge) are left out."""
    today = (today or date.today()).isoformat()
    skip = [re.compile(p, re.I) for p in (venue.get('eventscalendar_widget') or {}).get('skip_titles', [])]
    events, seen = [], set()
    for html in day_lists:
        for name, day, start, end in parse_day_list(html):
            if day < today or any(p.search(name) for p in skip) or (name, day, start) in seen:
                continue
            seen.add((name, day, start))
            events.append({
                'name': name, 'start_date': day, 'start_time': start, 'end_date': None, 'end_time': end,
                'doors_time': None, 'multi_day': False, 'location': None, 'price': None,
                'ticket_url': None, 'event_url': None, 'description': None, 'genre': None,
                'event_type': None, 'event_status': 'scheduled', 'sold_out': False,
                'date_changed': False, 'openers': None, 'confidence': {},
            })
    return events
