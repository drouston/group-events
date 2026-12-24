"""Unified write path against an in-memory SQLite events table (no production access).
Run: python tests/test_unified_writes.py"""
import os
import sqlite3
import sys
from datetime import date, timedelta

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
os.environ.setdefault('SKIP_DELAY', '1')
os.environ['MATCH_ENGINE'] = 'unified'
import universal_scraper as us  # noqa: E402
import event_matching as em  # noqa: E402

KEY = 'bad_astronaut'
VENUE = us.VENUES[KEY]['name']
D1 = (date.today() + timedelta(days=30)).isoformat()
D2 = (date.today() + timedelta(days=37)).isoformat()


def db():
    conn = sqlite3.connect(':memory:')
    c = conn.cursor()
    c.execute('''CREATE TABLE events (id INTEGER PRIMARY KEY AUTOINCREMENT, name TEXT, start_date TEXT, end_date TEXT,
                 doors_time TEXT, start_time TEXT, end_time TEXT, multi_day BOOLEAN, venue TEXT, location TEXT,
                 city TEXT, state TEXT, price TEXT, ticket_url TEXT, event_url TEXT, venue_url TEXT, description TEXT,
                 genre TEXT, confidence TEXT, status TEXT, review_status TEXT, event_status TEXT, created_at TEXT,
                 event_type TEXT, visible BOOLEAN, sold_out BOOLEAN DEFAULT 0, date_changed BOOLEAN DEFAULT 0,
                 openers TEXT, duplicate_of_id INTEGER, flags TEXT, source TEXT, recurring TEXT,
                 cancel_flagged_at TEXT, date_change_count INTEGER DEFAULT 0, prev_start_date TEXT)''')
    c.execute('''CREATE TABLE event_changes (id INTEGER PRIMARY KEY AUTOINCREMENT, logged_at TEXT, run_id TEXT,
                 event_id INTEGER, venue TEXT, field TEXT, old_value TEXT, new_value TEXT)''')
    return conn, c


def add(c, name, d, t, review='approved', event='scheduled', link=None, flagged=None):
    c.execute('''INSERT INTO events (name, start_date, start_time, venue, review_status, event_status, status,
                 ticket_url, cancel_flagged_at) VALUES (?,?,?,?,?,?,?,?,?)''',
              (name, d, t, VENUE, review, event, us.legacy_status(review, event, None), link, flagged))
    return c.lastrowid


def rows(c):
    c.execute(f"SELECT {', '.join(us.MATCH_ROW_COLS)} FROM events")
    out = [dict(zip(us.MATCH_ROW_COLS, r)) for r in c.fetchall()]
    return {VENUE: out}


def listing(name, d, t, link=None):
    return {'name': name, 'start_date': d, 'start_time': t, 'venue': VENUE, 'venue_key': KEY,
            'ticket_url': link, 'event_type': 'music'}


def run(c, events):
    shadow = {}
    decisions, claimed, best, _ = em.decide_batch(events, rows(c), us.VENUES)
    shadow.update(decisions=decisions, claimed=claimed, best_against=best, rows_by_venue=rows(c))
    stats = dict.fromkeys(('inserted', 'updated', 'date_corrections', 'content_changes', 'link_changes',
                           'skipped', 'flagged', 'canceled'), 0)
    us.apply_unified(c, '?', events, shadow, False, stats)
    canceled = us.cancel_unified(c, '?', events, shadow)
    return decisions, stats, canceled


def get(c, rid):
    c.execute("SELECT name, start_date, start_time, review_status, event_status, cancel_flagged_at, duplicate_of_id "
              "FROM events WHERE id = ?", (rid,))
    return c.fetchone()


def test_update_reschedule_insert():
    conn, c = db()
    a = add(c, 'Jane Doe', D1, '20:00', link='https://t/1')
    b = add(c, 'Old Act', D1, '19:00', link='https://t/2')
    evs = [listing('Jane Doe Live', D1, '20:00', 'https://t/1'),     # title drift: update
           listing('Old Act', D2, '19:00', 'https://t/2'),           # source key, new date: reschedule
           listing('New Show', D2, '21:00', 'https://t/3')]          # new
    decisions, stats, _ = run(c, evs)
    assert [d['decision'] for d in decisions] == ['update', 'reschedule', 'insert'], decisions
    assert get(c, a)[0] == 'Jane Doe Live'
    assert get(c, b)[1] == D2 and get(c, b)[3] == 'approved', get(c, b)   # reschedule keeps status
    assert stats['inserted'] == 1 and stats['updated'] == 2 and stats['date_corrections'] == 1, stats


def test_review_links_and_cancellation_two_misses():
    conn, c = db()
    keep = add(c, 'Jane Doe', D1, '20:00', link='https://t/1')
    gone = add(c, 'Gone Act', D2, '20:00', link='https://t/9')
    filler = [add(c, f'Filler Band {chr(65+i)}', D2, f'1{i}:00', link=f'https://t/f{i}') for i in range(8)]
    # Jane Doe is no longer listed; a different act with its own key link took her slot: a new show.
    evs = [listing(f'Filler Band {chr(65+i)}', D2, f'1{i}:00', f'https://t/f{i}') for i in range(8)] + \
          [listing('John Roe', D1, '20:00', 'https://t/x')]
    decisions, stats, canceled = run(c, evs)
    assert decisions[-1]['decision'] == 'insert', decisions[-1]
    c.execute("SELECT duplicate_of_id, review_status FROM events WHERE name = 'John Roe'")
    assert c.fetchone() == (None, 'approved' if us.VENUES[KEY].get('auto_approve') else 'pending')
    assert get(c, keep)[5] is not None and get(c, keep)[4] == 'scheduled'   # replaced row: first miss
    assert get(c, gone)[5] is not None and get(c, gone)[4] == 'scheduled'   # first miss: flagged only
    decisions, stats, canceled = run(c, evs[:-1])
    assert canceled == 2 and get(c, gone)[4] == 'canceled', get(c, gone)    # second miss: canceled
    assert get(c, keep)[4] == 'canceled'


def test_canceled_row_reactivates():
    conn, c = db()
    rid = add(c, 'Jane Doe', D1, '20:00', event='canceled', link='https://t/1')
    filler = [add(c, f'Filler Band {chr(65+i)}', D2, f'1{i}:00') for i in range(4)]
    run(c, [listing('Jane Doe', D1, '20:00', 'https://t/1')] + [listing(f'Filler Band {chr(65+i)}', D2, f'1{i}:00') for i in range(4)])
    assert get(c, rid)[4] == 'scheduled' and get(c, rid)[3] == 'pending', get(c, rid)


def test_end_date_null_clears_absent_keeps():
    for extra, want in (({'end_date': None, 'multi_day': False}, (None, 0)),      # single-day read
                        ({'end_date': D1, 'multi_day': False}, (D1, 0)),          # same-day read
                        ({}, (D2, 1)),                                            # field not asked for
                        ({'end_date': D2, 'multi_day': True}, (D2, 1))):
        conn, c = db()
        rid = add(c, 'Jane Doe', D1, '20:00', link='https://t/1')
        c.execute("UPDATE events SET end_date = ?, multi_day = 1 WHERE id = ?", (D2, rid))
        decisions, _, _ = run(c, [dict(listing('Jane Doe', D1, '20:00', 'https://t/1'), **extra)])
        assert decisions[0]['decision'] == 'update', decisions[0]
        c.execute("SELECT end_date, multi_day FROM events WHERE id = ?", (rid,))
        assert c.fetchone() == want, (extra, want)


def test_cancellation_per_event_venue():
    """A scraper whose events carry their own venue names (Timely rooms) is checked per name;
    a room absent from the run is left alone."""
    conn, c = db()
    key = 'continental_club'
    assert us.VENUES[key]['name'] not in ('Room A', 'Room B')
    def put(name, venue, t):
        c.execute("INSERT INTO events (name, start_date, start_time, venue, review_status, event_status, status) "
                  "VALUES (?,?,?,?,'approved','scheduled','approved')", (name, D2, t, venue))
        return c.lastrowid
    a = [put(f'A Act {i}', 'Room A', f'1{i}:00') for i in range(5)]
    gone = put('A Gone', 'Room A', '23:00')
    b = [put(f'B Act {i}', 'Room B', f'1{i}:00') for i in range(5)]
    evs = [{'name': f'A Act {i}', 'start_date': D2, 'start_time': f'1{i}:00', 'venue': 'Room A',
            'venue_key': key, 'event_type': 'music'} for i in range(5)]   # Room B absent this run
    c.execute(f"SELECT {', '.join(us.MATCH_ROW_COLS)} FROM events")
    by_venue = {}
    for r in c.fetchall():
        row = dict(zip(us.MATCH_ROW_COLS, r))
        by_venue.setdefault(row['venue'], []).append(row)
    decisions, claimed, best, _ = em.decide_batch(evs, by_venue, us.VENUES)
    us.cancel_unified(c, '?', evs, dict(decisions=decisions, claimed=claimed, best_against=best,
                                        rows_by_venue=by_venue))
    assert get(c, gone)[5] is not None, get(c, gone)                        # missing in Room A: flagged
    assert all(get(c, r)[5] is None for r in a + b)                         # Room B untouched


def exhibit(name, d, end=None, series='https://cal/series/fragility/'):
    return {'name': name, 'start_date': d, 'end_date': end or d, 'venue': VENUE, 'venue_key': KEY,
            'event_url': series, 'event_type': 'exhibition'}


def test_exhibition_one_row_end_only_grows():
    conn, c = db()
    show = add(c, 'Fragility', D1, '20:00', link='https://t/show')      # a show with the same title
    d0 = (date.today() + timedelta(days=1)).isoformat()
    decisions, stats, _ = run(c, [exhibit('Fragility', d0, D1)])
    assert decisions[0]['decision'] == 'insert', decisions[0]            # never matched to the show
    c.execute("SELECT id, start_date, end_date, start_time FROM events WHERE event_type = 'exhibition'")
    rid, start, end, t = c.fetchone()
    assert (start, end, t) == (d0, D1, None)
    later = (date.today() + timedelta(days=2)).isoformat()
    decisions, _, _ = run(c, [exhibit('Fragility', later)])             # next day's listing, earlier end
    assert decisions[0]['decision'] == 'update' and decisions[0]['target_id'] == rid, decisions[0]
    c.execute("SELECT start_date, end_date FROM events WHERE id = ?", (rid,))
    assert c.fetchone() == (d0, D1)                                     # start fixed, end not shortened
    decisions, _, _ = run(c, [exhibit('Fragility', D2)])                # extends the run
    c.execute("SELECT start_date, end_date FROM events WHERE id = ?", (rid,))
    assert c.fetchone() == (d0, D2)
    c.execute("SELECT COUNT(*) FROM events")
    assert c.fetchone()[0] == 2 and get(c, show)[0] == 'Fragility'


def test_show_never_matches_exhibition_and_exhibition_never_canceled():
    conn, c = db()
    c.execute("INSERT INTO events (name, start_date, end_date, venue, review_status, event_status, status, event_type)"
              " VALUES ('Fragility', ?, ?, ?, 'approved', 'scheduled', 'approved', 'exhibition')", (D1, D2, VENUE))
    ex = c.lastrowid
    filler = [add(c, f'Filler Band {chr(65+i)}', D2, f'1{i}:00') for i in range(4)]
    evs = [listing('Fragility', D1, None)] + [listing(f'Filler Band {chr(65+i)}', D2, f'1{i}:00') for i in range(4)]
    decisions, _, _ = run(c, evs)
    assert decisions[0]['decision'] == 'insert', decisions[0]
    run(c, evs[1:])
    run(c, evs[1:])
    assert get(c, ex)[4] == 'scheduled' and get(c, ex)[5] is None, get(c, ex)


def test_exhibition_rejected_and_reopened():
    conn, c = db()
    c.execute("INSERT INTO events (name, start_date, end_date, venue, review_status, event_status, status, event_type, event_url)"
              " VALUES ('Old Show', ?, ?, ?, 'rejected', 'scheduled', 'rejected', 'exhibition', 'https://cal/series/old/')",
              (D1, D1, VENUE))
    decisions, _, _ = run(c, [exhibit('Old Show', D1, series='https://cal/series/old/')])
    assert decisions[0]['decision'] == 'skip_rejected', decisions[0]
    far = (date.today() + timedelta(days=200)).isoformat()
    decisions, _, _ = run(c, [exhibit('Old Show', far, series='https://cal/series/old/')])
    assert decisions[0]['decision'] == 'insert', decisions[0]            # a new run months later


def test_normalize_exhibitions():
    evs = us.normalize_exhibitions([
        {'name': 'A', 'event_type': 'exhibition', 'start_date': D1, 'end_date': D1, 'start_time': '11:00',
         'event_url': 'https://cal/event/a/x/', 'series_url': 'https://cal/series/a/'},
        {'name': 'B', 'event_type': 'music', 'start_date': D1, 'start_time': '20:00', 'series_url': 'https://cal/series/b/'}])
    assert evs[0]['event_url'] == 'https://cal/series/a/' and evs[0]['start_time'] is None and evs[0]['series_page']
    assert 'series_url' not in evs[1] and evs[1]['start_time'] == '20:00'
    long_run = dict(evs[0], end_date=(date.today() + timedelta(days=90)).isoformat())
    assert us.expand_multi_night_events([long_run]) == [long_run]       # never split or flagged


def test_overnight_show_stays_one_row():
    """A show running past midnight is one row; a real two-night run still expands."""
    v = next(iter(us.VENUES.values()))['name']
    ev = lambda st, et, end='2027-01-23': dict(name='S', venue=v, start_date='2027-01-22', end_date=end,
                                               start_time=st, end_time=et)
    for st, et in (('20:00', '02:00'), ('20:00', '00:00'), ('23:55', '01:55')):
        out = us.expand_multi_night_events([ev(st, et)])
        assert len(out) == 1 and out[0]['start_date'] == '2027-01-22' and not out[0]['end_date'], (st, et, out)
    assert len(us.expand_multi_night_events([ev('20:00', '23:00')])) == 2
    assert len(us.expand_multi_night_events([ev('20:00', None)])) == 2
    assert len(us.expand_multi_night_events([ev('20:00', '02:00', end='2027-01-24')])) == 3


def test_flagged_rows_skip_unchanged_page_check():
    """An unchanged page is read again while the venue has a row flagged as possibly canceled."""
    class Keep:
        def __init__(self, conn): self.conn = conn
        def cursor(self): return self.conn.cursor()
        def close(self): pass
    conn, c = db()
    real = us.get_db_connection
    us.get_db_connection = lambda: Keep(conn)
    try:
        rid = add(c, 'Friday Night', D1, '21:00', link='https://v/1')
        assert not us.has_flagged_rows(KEY)
        c.execute("UPDATE events SET cancel_flagged_at = '2026-12-21T08:00:00' WHERE id = ?", (rid,))
        assert us.has_flagged_rows(KEY)
        c.execute("UPDATE events SET event_status = 'canceled' WHERE id = ?", (rid,))
        assert not us.has_flagged_rows(KEY)
    finally:
        us.get_db_connection = real


def test_listed_status_writes():
    """A status the venue states (JSON-LD): canceled cancels the matched row and never inserts;
    postponed marks the row; scheduled restores it; a listing without a status changes nothing."""
    conn, c = db()
    gone = add(c, 'Jane Doe', D1, '20:00', link='https://t/1')
    moved = add(c, 'Old Act', D2, '19:00', link='https://t/2')
    st = lambda ev, s: dict(ev, event_status=s)
    _, stats, _ = run(c, [st(listing('Jane Doe', D1, '20:00', 'https://t/1'), 'canceled'),
                          st(listing('Old Act', D2, '19:00', 'https://t/2'), 'postponed'),
                          st(listing('Never Booked', D2, '22:00', 'https://t/3'), 'canceled'),
                          st(listing('On Hold', D2, '23:00', 'https://t/4'), 'postponed')])
    assert get(c, gone)[4] == 'canceled' and stats['canceled'] == 1, (get(c, gone), stats)
    assert get(c, moved)[4] == 'postponed' and get(c, moved)[3] == 'approved', get(c, moved)
    c.execute("SELECT event_status FROM events WHERE name = 'Never Booked'")
    assert c.fetchone() is None
    c.execute("SELECT event_status FROM events WHERE name = 'On Hold'")
    assert c.fetchone() == ('postponed',)
    run(c, [listing('Old Act', D2, '19:00', 'https://t/2')])                       # no status: unchanged
    assert get(c, moved)[4] == 'postponed', get(c, moved)
    run(c, [st(listing('Old Act', D2, '19:00', 'https://t/2'), 'scheduled')])
    assert get(c, moved)[4] == 'scheduled', get(c, moved)


if __name__ == '__main__':
    for t in (test_overnight_show_stays_one_row, test_flagged_rows_skip_unchanged_page_check, test_update_reschedule_insert, test_review_links_and_cancellation_two_misses, test_canceled_row_reactivates,
              test_cancellation_per_event_venue, test_end_date_null_clears_absent_keeps,
              test_exhibition_one_row_end_only_grows, test_show_never_matches_exhibition_and_exhibition_never_canceled,
              test_exhibition_rejected_and_reopened, test_normalize_exhibitions, test_listed_status_writes):
        try:
            t()
            print('PASS', t.__name__)
        except AssertionError as e:
            print('FAIL', t.__name__, '\n', e)
