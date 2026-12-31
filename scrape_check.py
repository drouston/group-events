"""Daily scrape check: data changes, venue issues and run status since the last report.

    python3 scrape_check.py                # markdown report for today (since midnight Central)
    python3 scrape_check.py --hours 72     # the last 72 hours instead
    python3 scrape_check.py --json         # the same findings as JSON
    python3 scrape_check.py --write        # also store today's venue health (needed for color changes)
    python3 scrape_check.py --save         # --write, plus store the report in scrape_reports for the dashboard

Read-only apart from --write (venue_health_log) and --save (also scrape_reports). Every non-dry scrape run
calls save_today() when it ends, so the dashboard's Reports page always has the day's latest.
"""
import argparse
import json
import statistics
from collections import Counter, defaultdict
from datetime import datetime, timedelta, timezone

import review_dashboard as rd
from universal_scraper import VENUES, LOCAL_GROUP

# A run job is missed when its newest run started longer ago than this.
RUN_JOBS = {
    # name: (match(mode, grp, source), hours allowed since the last run)
    'Railway daily': (lambda m, g, s: m == 'daily' and not g and s != 'manual', 36),
    'Railway afternoon': (lambda m, g, s: g == 'afternoon', 30),
    'Railway weekly': (lambda m, g, s: m == 'weekly' and not g and s != 'manual', 8 * 24),
    'Local (Mac)': (lambda m, g, s: g == LOCAL_GROUP, 30),
}
# A run still waiting or running after this long was cut short (delay is up to 12h).
STUCK_HOURS = 15
# Short read: below this share of the venue's 30-day median, when the median is at least MIN_MEDIAN.
SHORT_SHARE = 0.5
MIN_MEDIAN = 6
# Fetch problems on this many distinct days in a week get their own line.
REPEAT_PROBLEM_DAYS = 3
# A page under this many characters is likely empty, blocked or missing its events widget.
TINY_PAGE = 1000
# A page skipped as unchanged on every run for this many days (a stuck page hides behind the hash check).
UNCHANGED_DAYS = 5
# Rows whose date has moved this many times.
DATE_MOVES_FLAG = 2

LOCAL_VENUES = {v['name'] for v in VENUES.values() if v.get('schedule_group') == LOCAL_GROUP}


def q(c, sql, args=()):
    c.execute(sql, args)
    return c.fetchall()


def table_exists(c, name):
    return q(c, "SELECT to_regclass(%s)", (name,))[0][0] is not None


def check_runs(c, since):
    out = {'runs': [], 'stuck': [], 'missed': [], 'note': None}
    if not table_exists(c, 'scrape_runs'):
        out['note'] = 'no run records yet (scrape_runs starts with the next deployed run)'
        return out
    now = datetime.now(timezone.utc)
    rows = q(c, '''SELECT run_id, source, mode, grp, venue, queued_at, started_at, ended_at, status, venues_planned,
                          venues_scraped, venues_skipped, venues_errored, events_read, error
                   FROM scrape_runs ORDER BY queued_at''')
    for r in rows:
        (run_id, source, mode, grp, venue, queued, started, ended, status, planned,
         scraped, skipped, errored, events, error) = r
        if queued >= since or (ended and ended >= since):
            out['runs'].append(dict(
                run=run_id, source=source, mode=mode, group=grp, venue=venue, status=status,
                queued=queued.isoformat(timespec='minutes'),
                started=started.isoformat(timespec='minutes') if started else None,
                minutes=round((ended - started).total_seconds() / 60, 1) if started and ended else None,
                planned=planned, scraped=scraped, skipped_unchanged=skipped, errored=errored,
                events=events, error=error))
        if status in ('waiting', 'running') and now - queued > timedelta(hours=STUCK_HOURS):
            out['stuck'].append(dict(run=run_id, source=source, mode=mode, group=grp, status=status,
                                     queued=queued.isoformat(timespec='minutes')))
    for job, (match, hours) in RUN_JOBS.items():
        last = max((r[6] or r[5] for r in rows if match(r[2], r[3], r[1])), default=None)
        if last is None or now - last > timedelta(hours=hours):
            out['missed'].append(dict(job=job, last_run=last.isoformat(timespec='minutes') if last else None))
    return out


def check_venues(c, since_date, write):
    out = {'health_changes': [], 'blocked': [], 'site_errors': [], 'errors': [], 'repeat_problems': [], 'llm_unreadable': [], 'llm_cut_off': [], 'llm_notes': [],
           'short_reads': [], 'short_pages': [], 'tiny_pages': [], 'unchanged_pages': [], 'captures': [], 'capture_requests': [],
           'approve_on_ineligible': [], 'approve_off_eligible': [], 'unstable': [], 'not_run': []}
    stat_cols = [r[0] for r in q(c, "SELECT column_name FROM information_schema.columns WHERE table_name='scrape_stats'")]
    has_new = 'events_read' in stat_cols
    # Rows from before run tracking have skipped_unchanged backfilled as FALSE; treat them as unknown.
    extra = (", page_chars, CASE WHEN run_id IS NULL THEN NULL ELSE skipped_unchanged END, llm_unparsed"
             if has_new else ', NULL, NULL, 0')
    extra += ', llm_note' if 'llm_note' in stat_cols else ', NULL'
    rows = q(c, f'''SELECT scrape_date, venue, scrape_mode, total_scraped, error, COALESCE(splits, 0),
                           COALESCE(unstable_reads, 0), COALESCE(llm_truncations, 0){extra}
                    FROM scrape_stats WHERE scrape_mode NOT IN ('leak_monitor', 'inactive_check') AND scrape_date >= %s ORDER BY id''',
             ((datetime.fromisoformat(since_date) - timedelta(days=30)).date().isoformat(),))
    history = defaultdict(list)
    pages = defaultdict(list)
    unchanged_since = {}  # venue -> (first date of the current unchanged streak, chars)
    for date, venue, mode, total, error, splits, unstable, cut, chars, skipped, unparsed, note in rows:
        recent = date >= since_date
        local = ' (local venue)' if venue in LOCAL_VENUES else ''
        if recent:
            if error:
                blocked = 'BlockedPageError' in error or 'challenge' in error
                bucket = 'blocked' if blocked else 'site_errors' if error.startswith('SiteError') else 'errors'
                out[bucket].append(
                    dict(venue=venue + local, date=date, mode=mode, error=error[:200]))
            if unparsed:
                out['llm_unreadable'].append(dict(venue=venue, date=date, responses=unparsed))
            if note:
                out['llm_notes'].append(dict(venue=venue, date=date, note=note[:300]))
            if cut:
                out['llm_cut_off'].append(dict(venue=venue, date=date, responses=cut))
            if unstable:
                out['unstable'].append(dict(venue=venue, date=date, skipped_cancellation_checks=unstable))
        if error:
            continue
        if skipped:
            unchanged_since.setdefault(venue, (date, chars))
            unchanged_since[venue] = (unchanged_since[venue][0], chars)
        elif skipped is False:
            unchanged_since.pop(venue, None)
        if recent and chars:
            if chars < TINY_PAGE and not any(e['venue'] == venue for e in out['tiny_pages']):
                out['tiny_pages'].append(dict(venue=venue, date=date, chars=chars))
            pbase = pages[venue]
            if len(pbase) >= 3 and chars < statistics.median(pbase) * SHORT_SHARE:
                out['short_pages'].append(dict(venue=venue, date=date, chars=chars, usual=int(statistics.median(pbase))))
        if chars:
            pages[venue].append(chars)
        if skipped:
            continue
        if recent:
            base = [n for n in history[venue] if n > 0]
            if skipped is False and len(base) >= 3:
                med = statistics.median(base)
                if med >= MIN_MEDIAN and (total or 0) < med * SHORT_SHARE:
                    out['short_reads'].append(dict(venue=venue, date=date, events=total or 0, usual=med))
        history[venue].append(total or 0)
    cutoff = (datetime.fromisoformat(since_date) - timedelta(days=UNCHANGED_DAYS - 1)).date().isoformat()
    for venue, (first, chars) in sorted(unchanged_since.items(), key=lambda x: x[1][0]):
        if first <= cutoff:
            out['unchanged_pages'].append(dict(venue=venue, since=first, chars=chars))

    # End this read before venue_health_data opens its own connection: an ALTER TABLE queued
    # between the two waited on this one forever (2026-12-30, site blocked ~25 min).
    c.connection.commit()
    data = rd.venue_health_data()
    today = datetime.now(rd.CENTRAL).date().isoformat()
    configured = {v['name'] for v in VENUES.values() if not v.get('inactive')}
    for v in data['venues']:
        if v['venue'] in configured and (v.get('days_since') is None or v['days_since'] > 2):
            out['not_run'].append(dict(venue=v['venue'], last_run=v.get('last_scraped_label')))
    # Auto-approve config vs. eligibility. An explicit "auto_approve": False is a deliberate hold.
    by_name = {v['name']: v for v in VENUES.values() if not v.get('inactive')}
    for v in data['venues']:
        cfg = by_name.get(v['venue'])
        if not cfg:
            continue
        eligible = v.get('auto_approve_status') == 'eligible'
        if cfg.get('auto_approve') and not eligible:
            out['approve_on_ineligible'].append(dict(venue=v['venue'], blockers=v.get('auto_approve_blockers') or []))
        elif eligible and 'auto_approve' not in cfg:
            out['approve_off_eligible'].append(dict(venue=v['venue']))

    if table_exists(c, 'page_captures'):
        out['captures'] = [dict(venue=k, at=at, source=src, chars=n) for k, at, src, n in q(c, '''
            SELECT venue_key, captured_at AT TIME ZONE 'America/Chicago', run_source, LENGTH(text) FROM page_captures
            WHERE (captured_at AT TIME ZONE 'America/Chicago')::date >= %s ORDER BY id''', (since_date,))]
    if table_exists(c, 'page_capture_requests'):
        out['capture_requests'] = [r[0] for r in q(c, "SELECT venue_key FROM page_capture_requests ORDER BY requested_at")]
    if table_exists(c, 'venue_blocks'):
        today = datetime.now(rd.CENTRAL).date().isoformat()
        out['suspended'] = [dict(venue=VENUES.get(k, {}).get('name', k), key=k, origin=o, since=(s or '')[:10],
                                 reason=r, review_after=ra, due=bool(ra and ra <= today))
                            for k, o, s, r, ra in q(c, """SELECT venue_key, origin, since, reason, review_after
                                FROM venue_blocks WHERE state = 'suspended' ORDER BY review_after, venue_key""")]
    # Venues whose fetch failed (block or site error, either origin) on several days this week.
    # Rows from before error_kind existed are matched by their error text.
    week = (datetime.now(rd.CENTRAL).date() - timedelta(days=7)).isoformat()
    for venue, days, n, kinds in q(c, '''SELECT venue, COUNT(DISTINCT scrape_date), COUNT(*), STRING_AGG(DISTINCT kind, ', ')
                                    FROM (SELECT venue, scrape_date, COALESCE(error_kind, CASE
                                            WHEN error LIKE 'BlockedPageError%%' THEN 'block'
                                            WHEN error LIKE 'SiteError%%' THEN 'site_error' END) AS kind
                                          FROM scrape_stats WHERE error IS NOT NULL AND scrape_date >= %s
                                            AND scrape_mode != 'inactive_check') f
                                    WHERE kind IS NOT NULL GROUP BY venue
                                    HAVING COUNT(DISTINCT scrape_date) >= %s ORDER BY 2 DESC''',
                                 (week, REPEAT_PROBLEM_DAYS)):
        out['repeat_problems'].append(dict(venue=venue, days=days, count=n, kinds=kinds))
    # Inactive venues: the latest weekly page check (universal_scraper.check_inactive_venues).
    out['inactive'] = []
    latest, before = {}, {}
    for v, d, n, chars, err in q(c, '''SELECT venue, scrape_date, events_read, page_chars, error
            FROM scrape_stats WHERE scrape_mode = 'inactive_check' ORDER BY id'''):
        if v in latest:
            before[v] = latest[v]
        latest[v] = (d, n, chars, err)
    for cfg in VENUES.values():
        if cfg.get('inactive'):
            d, n, chars, err = latest.get(cfg['name'], (None, None, None, None))
            prev = before.get(cfg['name'])
            prev_dates = 0 if not prev or prev[3] else (prev[1] or 0)  # a failed or missing check counts as none
            out['inactive'].append(dict(venue=cfg['name'], reason=cfg['inactive'], checked=d, dates=n, chars=chars,
                                        error=(err or '').split(' at http')[0][:120] or None,
                                        maybe_back=bool(d and not err and (n or 0) > prev_dates)))
    if not table_exists(c, 'venue_health_log'):
        if write:
            c.execute('''CREATE TABLE venue_health_log (snap_date TEXT, venue TEXT, health TEXT, reasons TEXT,
                         PRIMARY KEY (snap_date, venue))''')
        else:
            out['health_note'] = 'no health history yet (run with --write daily)'
            return out
    prev = dict(q(c, '''SELECT venue, health FROM venue_health_log
                        WHERE snap_date = (SELECT MAX(snap_date) FROM venue_health_log WHERE snap_date < %s)''', (today,)))
    for v in data['venues']:
        before = prev.get(v['venue'])
        if before and before != v['health']:
            out['health_changes'].append(dict(venue=v['venue'], was=before, now=v['health'],
                                              reasons=v.get('health_reasons', [])))
        if write:
            c.execute('''INSERT INTO venue_health_log (snap_date, venue, health, reasons) VALUES (%s, %s, %s, %s)
                         ON CONFLICT (snap_date, venue) DO UPDATE SET health = EXCLUDED.health, reasons = EXCLUDED.reasons''',
                      (today, v['venue'], v['health'], json.dumps(v.get('health_reasons', []))))
    return out


def check_data(c, since_naive):
    """since_naive: UTC ISO text, compared against the text timestamps in events and event_changes
    (Railway writes them in UTC)."""
    out = {}
    today = datetime.now(rd.CENTRAL).date().isoformat()
    out['new_by_venue'] = dict(Counter(r[0] for r in q(c, '''SELECT venue FROM events
        WHERE created_at >= %s AND duplicate_of_id IS NULL''', (since_naive,))))
    out['auto_approved'] = dict(Counter(r[0] for r in q(c, '''SELECT venue FROM events
        WHERE created_at >= %s AND review_status = 'approved' AND approved_at IS NULL''', (since_naive,))))
    out['review_items'] = [dict(id=i, venue=v, name=n, date=d, linked_to=l) for i, v, n, d, l in q(c, '''
        SELECT id, venue, name, start_date, duplicate_of_id FROM events
        WHERE created_at >= %s AND duplicate_of_id IS NOT NULL AND review_status = 'pending' ORDER BY venue, start_date''',
        (since_naive,))]
    out['tentative_day_of'] = [dict(id=i, venue=v, name=n) for i, v, n in q(c, '''
        SELECT id, venue, name FROM events WHERE start_date = %s AND cancel_flagged_at IS NOT NULL
        AND review_status IN ('pending', 'approved')''', (today,))]
    out['tentative_total'] = q(c, '''SELECT COUNT(*) FROM events WHERE cancel_flagged_at IS NOT NULL
        AND start_date >= %s AND review_status IN ('pending', 'approved')''', (today,))[0][0]
    pending = q(c, '''SELECT COUNT(*), MIN(created_at), COUNT(*) FILTER (WHERE start_date < %s)
                      FROM events WHERE review_status = 'pending' ''', (today,))[0]
    out['backlog'] = dict(pending=pending[0], oldest=(pending[1] or '')[:10], past_dated=pending[2])
    out['waiting_on_you'] = dict(
        long_range=q(c, '''SELECT COUNT(*) FROM events WHERE review_status = 'pending' AND flags LIKE '%%long_range%%' ''')[0][0],
        possible_recurring=q(c, '''SELECT COUNT(*) FROM events WHERE recurring = 'possible'
                                   AND review_status IN ('pending', 'approved') AND start_date >= %s''', (today,))[0][0])
    out['leak_increases'] = [dict(venue=v, was=a, now=b) for v, a, b in q(c, '''
        WITH s AS (SELECT venue, leak_pairs, scrape_date,
                          DENSE_RANK() OVER (ORDER BY scrape_date DESC) AS rk FROM scrape_stats WHERE scrape_mode = 'leak_monitor')
        SELECT n.venue, COALESCE(o.leak_pairs, 0), n.leak_pairs FROM s n LEFT JOIN s o ON o.venue = n.venue AND o.rk = 2
        WHERE n.rk = 1 AND n.leak_pairs > COALESCE(o.leak_pairs, 0)''')]

    if not table_exists(c, 'event_changes'):
        out['changes_note'] = 'no change log yet (event_changes starts with the next deployed run)'
        return out
    changes = q(c, '''SELECT ch.event_id, ch.venue, ch.field, ch.old_value, ch.new_value, e.name, e.start_date,
                             COALESCE(e.date_change_count, 0)
                      FROM event_changes ch LEFT JOIN events e ON e.id = ch.event_id
                      WHERE ch.logged_at >= %s ORDER BY ch.id''', (since_naive,))
    out['tentative_new'], out['tentative_cleared'], out['canceled'], out['came_back'] = [], [], [], []
    out['date_moves'], updates = [], defaultdict(Counter)
    for eid, venue, field, old, new, name, date, moves in changes:
        item = dict(id=eid, venue=venue, name=name, date=date)
        if field == 'tentative':
            (out['tentative_new'] if new == 'flagged' else out['tentative_cleared']).append(item)
        elif field == 'event_status':
            (out['canceled'] if new == 'canceled' else out['came_back']).append(item)
        elif field == 'start_date':
            out['date_moves'].append(dict(item, old=old, new=new, moves=moves))
        else:
            updates[venue][field] += 1
    out['updates_by_venue'] = {v: dict(f) for v, f in sorted(updates.items())}
    out['unstable_dates'] = [dict(id=i, venue=v, name=n, date=d, moves=m, prev=p) for i, v, n, d, m, p in q(c, '''
        SELECT id, venue, name, start_date, date_change_count, prev_start_date FROM events
        WHERE date_change_count >= %s AND start_date >= %s AND review_status IN ('pending', 'approved')
        ORDER BY date_change_count DESC''', (DATE_MOVES_FLAG, today))]
    return out


def render(report):
    L = []
    runs, venues, data = report['runs'], report['venues'], report['data']
    window = f"last {report['hours']}h" if report['hours'] else 'today'
    L.append(f"# Scrape check, {report['generated']} ({window})")

    L.append('\n## Runs')
    if runs.get('note'):
        L.append(f"- {runs['note']}")
    for r in runs['runs']:
        name = r['group'] or r['venue'] or r['mode']
        L.append(f"- {r['source']} {r['mode']}/{name}: {r['status']}, started {r['started'] or '—'}, "
                 f"{r['minutes'] or '—'} min; {r['scraped'] or 0} scraped, {r['skipped_unchanged'] or 0} unchanged, "
                 f"{r['errored'] or 0} errors of {r['planned'] or 0}; {r['events'] or 0} events"
                 + (f"; error: {r['error']}" if r['error'] else ''))
    for r in runs['stuck']:
        L.append(f"- **Cut short:** {r['source']} {r['mode']}/{r['group'] or '-'} still '{r['status']}' since {r['queued']}")
    for m in runs['missed']:
        L.append(f"- **Missed:** {m['job']} (last run {m['last_run'] or 'never recorded'})")

    L.append('\n## Venue issues')
    for h in venues['health_changes']:
        L.append(f"- {h['venue']}: {h['was']} → **{h['now']}** ({', '.join(h['reasons']) or 'clear'})")
    if venues.get('health_note'):
        L.append(f"- {venues['health_note']}")
    for key, label in (('blocked', 'Blocked'), ('site_errors', 'Site error, skipped'), ('errors', 'Error')):
        grouped = defaultdict(list)
        for e in venues[key]:
            grouped[(e['venue'], e['error'].split(' at http')[0])].append(f"{e['date'][5:]} {e['mode']}")
        for (venue, err), runs in grouped.items():
            L.append(f"- **{label}:** {venue}: {err} ({', '.join(runs)})")
    for e in venues.get('repeat_problems', []):
        L.append(f"- **Fetch problems on {e['days']} of the last 7 days:** {e['venue']} ({e['count']}x: {e['kinds']}; "
                 f"`python3 politeness.py problems`)")
    for e in venues.get('inactive', []):
        if e['maybe_back']:
            L.append(f"- **Inactive venue may be back:** {e['venue']}: page lists {e['dates']} dates, more than last check "
                     f"({e['chars']} chars, checked {e['checked'][5:]}); check the site, then remove `inactive`")
    quiet = []
    for e in venues.get('inactive', []):
        if not e['checked']:
            quiet.append(f"{e['venue']} (not checked yet)")
        elif not e['maybe_back']:
            quiet.append(f"{e['venue']} ({e['error'] or str(e['dates']) + ' dates'}, {e['checked'][5:]})")
    if quiet:
        L.append(f"- Inactive, still quiet: {', '.join(quiet)}")
    for e in venues['llm_unreadable']:
        L.append(f"- **LLM output unreadable:** {e['venue']} {e['date']} ({e['responses']} response(s))")
    for e in venues.get('llm_notes', []):
        L.append(f"- **LLM note:** {e['venue']} {e['date']}: {e['note']}")
    for e in venues['llm_cut_off']:
        L.append(f"- **LLM output cut off:** {e['venue']} {e['date']} ({e['responses']})")
    for e in venues['short_reads']:
        L.append(f"- **Short read:** {e['venue']} {e['date']}: {e['events']} events, usually {e['usual']:g}")
    for e in venues['tiny_pages']:
        L.append(f"- **Tiny page:** {e['venue']} {e['date']}: {e['chars']} chars")
    if venues['unchanged_pages']:
        L.append(f"- **Page unchanged {UNCHANGED_DAYS}+ days:** " + ', '.join(
            f"{e['venue']} (since {e['since'][5:]}, {e['chars']} chars)" for e in venues['unchanged_pages']))
    for e in venues['short_pages']:
        L.append(f"- **Short page:** {e['venue']} {e['date']}: {e['chars']} chars, usually {e['usual']}")
    for e in venues['unstable']:
        L.append(f"- **Cancellation check skipped (too many missing):** {e['venue']} {e['date']}")
    for e in venues['captures']:
        L.append(f"- 📸 **Page captured:** {e['venue']} {e['at']:%m-%d %H:%M} ({e['source'] or 'manual'}, {e['chars']} chars); "
                 f"`python3 page_capture.py fetch {e['venue']}`")
    for e in venues.get('suspended', []):
        L.append(f"- ⏸ **Suspended{' — due for review' if e['due'] else ''}:** {e['venue']} ({e['origin']}) since "
                 f"{e['since']}, {(e['reason'] or '').split(' at http')[0]}; review after {e['review_after']} "
                 f"(`python3 politeness.py resume|allow {e['key']}`)")
    if venues['capture_requests']:
        L.append("- 📸 **Capture requested, waiting for a run:** " + ', '.join(venues['capture_requests']))
    for e in venues['approve_on_ineligible']:
        L.append(f"- **Auto-approve on, not eligible:** {e['venue']} ({', '.join(e['blockers'])})")
    if venues['approve_off_eligible']:
        L.append("- **Eligible, auto-approve off:** " + ', '.join(e['venue'] for e in venues['approve_off_eligible']))
    if venues['not_run']:
        L.append("- **No recent successful run:** " + ', '.join(f"{v['venue']} ({v['last_run']})" for v in venues['not_run']))

    L.append('\n## Data review')
    new = data['new_by_venue']
    L.append(f"- New events: {sum(new.values())}" + (f" ({', '.join(f'{v} {n}' for v, n in sorted(new.items(), key=lambda x: -x[1]))})" if new else ''))
    if data['auto_approved']:
        L.append(f"- Auto-approved: {sum(data['auto_approved'].values())} ({', '.join(f'{v} {n}' for v, n in data['auto_approved'].items())})")
    b = data['backlog']
    L.append(f"- Review queue: {b['pending']} pending, oldest {b['oldest']}, {b['past_dated']} already past")
    w = data['waiting_on_you']
    if w['long_range'] or w['possible_recurring']:
        L.append(f"- Waiting on you: {w['long_range']} long-range, {w['possible_recurring']} possible recurring")
    if data['review_items']:
        L.append(f"- **Duplicates / review copies ({len(data['review_items'])}):**")
        L += [f"  - #{r['id']} {r['venue']} {r['date']} '{r['name']}' → #{r['linked_to']}" for r in data['review_items']]
    for x in data['leak_increases']:
        L.append(f"- Leak pairs up: {x['venue']} {x['was']} → {x['now']}")
    if data.get('changes_note'):
        L.append(f"- {data['changes_note']}")
    else:
        for key, label in (('tentative_new', 'Flagged tentative'), ('canceled', 'Canceled'),
                           ('came_back', 'Canceled, then back')):
            if data[key]:
                L.append(f"- **{label} ({len(data[key])}):**")
                L += [f"  - #{r['id']} {r['venue']} {r['date']} '{r['name']}'" for r in data[key]]
        if data['tentative_cleared']:
            L.append(f"- Tentative cleared: {len(data['tentative_cleared'])}")
        if data['updates_by_venue']:
            L.append("- Updated in place: " + '; '.join(
                f"{v} ({', '.join(f'{f} {n}' for f, n in fs.items())})" for v, fs in data['updates_by_venue'].items()))
        if data['date_moves']:
            L.append(f"- **Date updated in place ({len(data['date_moves'])}):**")
            L += [f"  - #{r['id']} {r['venue']} '{r['name']}' {r['old']} → {r['new']}"
                  + (f" (moved {r['moves']}x)" if r['moves'] >= DATE_MOVES_FLAG else '') for r in data['date_moves']]
        if data['unstable_dates']:
            L.append(f"- **Dates moved {DATE_MOVES_FLAG}+ times (upcoming, {len(data['unstable_dates'])}):** " + ', '.join(
                f"#{r['id']} {r['venue']} {r['moves']}x" for r in data['unstable_dates'][:15]))
    tentative = f"{data['tentative_total']} tentative upcoming"
    if data['tentative_day_of']:
        L.append(f"- **Tentative on the day of the show:** " + ', '.join(
            f"#{r['id']} {r['venue']} '{r['name']}'" for r in data['tentative_day_of']) + f" ({tentative})")
    else:
        L.append(f"- {tentative.capitalize()}")
    return '\n'.join(L)


def build(c, hours=None, write=False):
    """hours=None: today since midnight Central (the daily cron starts then); else the last N hours."""
    if hours:
        since = datetime.now(timezone.utc) - timedelta(hours=hours)
    else:
        since = datetime.now(rd.CENTRAL).replace(hour=0, minute=0, second=0, microsecond=0)
    since_naive = since.astimezone(timezone.utc).replace(tzinfo=None).isoformat()
    since_date = since.astimezone(rd.CENTRAL).date().isoformat()
    return dict(generated=datetime.now(rd.CENTRAL).strftime('%Y-%m-%d %H:%M %Z'), hours=hours,
                runs=check_runs(c, since), venues=check_venues(c, since_date, write),
                data=check_data(c, since_naive))


def summary(report):
    """One line for the Reports list."""
    v, d, r = report['venues'], report['data'], report['runs']
    parts = [f"{len(r['runs'])} runs"]
    if r['missed'] or r['stuck']:
        parts.append(f"{len(r['missed']) + len(r['stuck'])} run problems")
    blocked = {e['venue'] for e in v['blocked']}
    if blocked:
        parts.append(f"{len(blocked)} blocked")
    suspended = {e['key'] for e in v.get('suspended', [])}
    if suspended:
        due = sum(e['due'] for e in v['suspended'])
        parts.append(f"{len(suspended)} suspended" + (f" ({due} due for review)" if due else ''))
    site = {e['venue'] for e in v.get('site_errors', [])}
    if site:
        parts.append(f"{len(site)} site errors")
    errors = {e['venue'] for e in v['errors']}
    if errors:
        parts.append(f"{len(errors)} errors")
    if v['health_changes']:
        parts.append(f"{len(v['health_changes'])} health changes")
    parts.append(f"{sum(d['new_by_venue'].values())} new")
    parts.append(f"{len(d['review_items'])} review copies")
    parts.append(f"{len(d.get('tentative_new', []))} tentative")
    parts.append(f"{len(d.get('canceled', []))} canceled")
    return ', '.join(parts)


def save(c, report):
    c.execute('''CREATE TABLE IF NOT EXISTS scrape_reports (report_date TEXT PRIMARY KEY, generated_at TIMESTAMPTZ,
                 hours INTEGER, summary TEXT, markdown TEXT, data TEXT)''')
    c.execute('''INSERT INTO scrape_reports (report_date, generated_at, hours, summary, markdown, data)
                 VALUES (%s, NOW(), %s, %s, %s, %s)
                 ON CONFLICT (report_date) DO UPDATE SET generated_at = NOW(), hours = EXCLUDED.hours,
                 summary = EXCLUDED.summary, markdown = EXCLUDED.markdown, data = EXCLUDED.data''',
              (datetime.now(rd.CENTRAL).date().isoformat(), report['hours'], summary(report), render(report),
               json.dumps(report, default=str)))


def save_today(hours=None):
    """Rebuild and store today's report, plus today's health snapshot. Called at the end of each scrape run."""
    conn = rd.get_db_connection()
    try:
        c = conn.cursor()
        save(c, build(c, hours, write=True))
        conn.commit()
    finally:
        conn.close()


def main():
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument('--hours', type=int, default=None, help='last N hours instead of today')
    ap.add_argument('--json', action='store_true')
    ap.add_argument('--write', action='store_true', help="store today's venue health in venue_health_log")
    ap.add_argument('--save', action='store_true', help='--write, and store the report for the dashboard')
    args = ap.parse_args()

    conn = rd.get_db_connection()
    c = conn.cursor()
    report = build(c, args.hours, write=args.write or args.save)
    if args.save:
        save(c, report)
    if args.write or args.save:
        conn.commit()
    conn.close()
    print(json.dumps(report, indent=2, default=str) if args.json else render(report))


if __name__ == '__main__':
    main()
