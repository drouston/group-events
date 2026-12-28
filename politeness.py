"""Politeness: venue block tracking, per-domain request spacing and daily page caps,
and a robots.txt review for onboarding.

Blocks (venue_blocks, one row per venue and origin):
  - A challenge or blank page suspends the venue for the origin it was seen from
    ('railway' or 'local'); suspended venues are skipped until someone reviews them.
  - 'allowed' keeps scraping through blocks until allow_until (NULL = permanently); blocks
    are still recorded. 'active' is the normal state: the next block suspends again.
  - origin 'all' applies everywhere (a manual suspension).

Fetch problems are scrape_stats rows with an error_kind: 'block' (challenge, blank page, HTTP
403/429) or 'site_error' (server error, not found, error page, unreachable). A site error skips
the venue for that run only; it never suspends.

Domain policy (a venue's "politeness" setting, applied to every fetch to its domains):
  {"crawl_delay": seconds between requests, "daily_page_budget": requests per UTC day}

CLI:
  python3 politeness.py list
  python3 politeness.py suspend <venue> [--origin all|railway|local] [--review-after DATE] [--note TEXT]
  python3 politeness.py resume <venue> [--origin ...]        back to normal; the next block suspends
  python3 politeness.py allow <venue> [--until DATE] [--origin ...]   scrape through blocks
  python3 politeness.py requests [--days N]                  per-domain request counts
  python3 politeness.py problems [--days N]                  blocks and site errors (scrape_stats)
  python3 politeness.py robots <url>                         onboarding review of robots.txt
"""
import argparse
import os
import sqlite3
import sys
import time
from datetime import datetime, timedelta, timezone
from urllib.parse import urlparse

DATABASE_URL = os.environ.get('DATABASE_URL')
REVIEW_AFTER_DAYS = 7
ORIGINS = ('railway', 'local')


class PolitenessLimit(Exception):
    """A domain's daily page budget is used up; the venue is not scraped further this run."""


class VenueSuspended(Exception):
    """The venue is suspended after a block and waits for review."""


def origin():
    """Where this process runs: Railway or a local machine (blocks are often per network)."""
    return 'railway' if (os.environ.get('RAILWAY_ENVIRONMENT_NAME') or os.environ.get('RAILWAY_PROJECT_ID')) else 'local'


def _connect():
    if DATABASE_URL:
        import psycopg2
        return psycopg2.connect(DATABASE_URL.replace('postgres://', 'postgresql://', 1), connect_timeout=10), '%s'
    return sqlite3.connect('events.db'), '?'


def _now():
    return datetime.now(timezone.utc).replace(microsecond=0).isoformat()


def _today():
    return datetime.now(timezone.utc).date().isoformat()


def ensure_tables(c):
    c.execute('''CREATE TABLE IF NOT EXISTS venue_blocks (
                 venue_key TEXT NOT NULL, origin TEXT NOT NULL, state TEXT NOT NULL,
                 since TEXT, last_blocked TEXT, reason TEXT, url TEXT, run_id TEXT,
                 review_after TEXT, allow_until TEXT, note TEXT, updated_at TEXT,
                 PRIMARY KEY (venue_key, origin))''')
    c.execute('''CREATE TABLE IF NOT EXISTS domain_requests (
                 domain TEXT NOT NULL, day TEXT NOT NULL, requests INTEGER NOT NULL DEFAULT 0,
                 last_at TEXT, PRIMARY KEY (domain, day))''')


# ---------- blocks ----------

def _rows(c, ph, venue_key):
    c.execute(f'''SELECT origin, state, since, last_blocked, reason, review_after, allow_until, note
                  FROM venue_blocks WHERE venue_key = {ph}''', (venue_key,))
    return {r[0]: dict(zip(('origin', 'state', 'since', 'last_blocked', 'reason', 'review_after',
                            'allow_until', 'note'), r)) for r in c.fetchall()}


def _allowed(row):
    return bool(row and row['state'] == 'allowed' and (not row['allow_until'] or _today() <= row['allow_until']))


def suspension(venue_key):
    """The row suspending this venue here (this origin or 'all'), or None."""
    conn, ph = _connect()
    try:
        c = conn.cursor()
        ensure_tables(c)
        conn.commit()
        rows = _rows(c, ph, venue_key)
    finally:
        conn.close()
    for o in ('all', origin()):
        if rows.get(o, {}).get('state') == 'suspended':
            return rows[o]
    return None


def check_not_suspended(venue_key):
    row = suspension(venue_key)
    if row:
        raise VenueSuspended(f"suspended since {(row['since'] or '')[:10]} ({row['reason'] or 'blocked'}); "
                             f"review after {row['review_after'] or '—'}. "
                             f"`python3 politeness.py resume {venue_key}` or `allow {venue_key}`")


def _upsert(c, ph, venue_key, org, **f):
    f['updated_at'] = _now()
    cols = ['venue_key', 'origin'] + list(f)
    c.execute(f'''INSERT INTO venue_blocks ({', '.join(cols)}) VALUES ({', '.join([ph] * len(cols))})
                  ON CONFLICT (venue_key, origin) DO UPDATE SET {', '.join(f'{k} = excluded.{k}' for k in f)}''',
              [venue_key, org] + list(f.values()))


def record_block(venue_key, reason, url=None, run_id=None):
    """Record a block seen from this origin. Returns 'allowed' (keep scraping) or 'suspended'."""
    org = origin()
    conn, ph = _connect()
    try:
        c = conn.cursor()
        ensure_tables(c)
        rows = _rows(c, ph, venue_key)
        if _allowed(rows.get(org)) or _allowed(rows.get('all')):
            _upsert(c, ph, venue_key, org, state=rows.get(org, {}).get('state') or 'active',
                    last_blocked=_now(), reason=reason[:300], url=url, run_id=run_id)
            result = 'allowed'
        else:
            review = (datetime.now(timezone.utc).date() + timedelta(days=REVIEW_AFTER_DAYS)).isoformat()
            _upsert(c, ph, venue_key, org, state='suspended', since=_now(), last_blocked=_now(),
                    reason=reason[:300], url=url, run_id=run_id, review_after=review, allow_until=None)
            result = 'suspended'
        conn.commit()
    finally:
        conn.close()
    return result


def set_state(venue_key, state, origins, review_after=None, allow_until=None, note=None):
    conn, ph = _connect()
    try:
        c = conn.cursor()
        ensure_tables(c)
        for org in origins:
            f = dict(state=state, allow_until=allow_until, note=note)
            if state == 'suspended':
                f.update(since=_now(), reason='manual', review_after=review_after or
                         (datetime.now(timezone.utc).date() + timedelta(days=REVIEW_AFTER_DAYS)).isoformat())
            _upsert(c, ph, venue_key, org, **{k: v for k, v in f.items() if v is not None or k == 'allow_until'})
        conn.commit()
    finally:
        conn.close()


def list_blocks():
    conn, ph = _connect()
    try:
        c = conn.cursor()
        ensure_tables(c)
        c.execute('''SELECT venue_key, origin, state, since, last_blocked, reason, review_after, allow_until, note
                     FROM venue_blocks ORDER BY state DESC, venue_key, origin''')
        return [dict(zip(('venue_key', 'origin', 'state', 'since', 'last_blocked', 'reason', 'review_after',
                          'allow_until', 'note'), r)) for r in c.fetchall()]
    finally:
        conn.close()


def problem_summary(days=7):
    """Failed fetches per venue and run source over the last N days (scrape_stats), most recent first."""
    since = (datetime.now(timezone.utc).date() - timedelta(days=days)).isoformat()
    conn, ph = _connect()
    try:
        c = conn.cursor()
        c.execute(f'''SELECT venue, run_source, kind, scrape_date, error FROM (
                        SELECT id, venue, run_source, scrape_date, error, COALESCE(error_kind, CASE
                          WHEN error LIKE 'BlockedPageError%%' THEN 'block' WHEN error LIKE 'SiteError%%' THEN 'site_error'
                          END) AS kind FROM scrape_stats WHERE error IS NOT NULL AND scrape_date >= {ph}
                            AND scrape_mode != 'inactive_check') f
                      WHERE kind IN ('block', 'site_error') ORDER BY id''', (since,))
        out = {}
        for venue, source, kind, day, error in c.fetchall():
            r = out.setdefault((venue, source), {'venue': venue, 'source': source, 'count': 0, 'kinds': [], 'days': set()})
            r['count'] += 1
            r['days'].add(day)
            if kind not in r['kinds']:
                r['kinds'].append(kind)
            r['last'], r['detail'] = day, error
        return sorted(out.values(), key=lambda r: r['last'], reverse=True)
    finally:
        conn.close()


# ---------- domain spacing and budgets ----------

POLICIES = {}  # domain -> {'crawl_delay', 'daily_page_budget', 'venue'}


def domain_of(url):
    host = (urlparse(url).hostname or '').lower()
    return host[4:] if host.startswith('www.') else host


def configure(venues):
    """Map each domain a venue fetches from to that venue's politeness setting."""
    POLICIES.clear()
    for key, v in venues.items():
        policy = v.get('politeness')
        if not policy:
            continue
        for url in [v.get('url'), v.get('ajax_url'), v.get('ical_url')] + list(v.get('urls') or []):
            if url:
                POLICIES[domain_of(url)] = dict(policy, venue=key)


def before_fetch(url):
    """Wait out the domain's crawl delay and count the request against its daily budget."""
    policy = POLICIES.get(domain_of(url))
    if not policy:
        return
    domain, day = domain_of(url), _today()
    conn, ph = _connect()
    try:
        c = conn.cursor()
        ensure_tables(c)
        c.execute(f'SELECT requests, last_at FROM domain_requests WHERE domain = {ph} AND day = {ph}', (domain, day))
        row = c.fetchone()
        c.execute(f'SELECT MAX(last_at) FROM domain_requests WHERE domain = {ph}', (domain,))
        last_at = c.fetchone()[0]
        budget = policy.get('daily_page_budget')
        if budget and row and row[0] >= budget:
            raise PolitenessLimit(f"{domain}: daily budget of {budget} requests used")
        delay = policy.get('crawl_delay') or 0
        if delay and last_at:
            wait = delay - (datetime.now(timezone.utc) - datetime.fromisoformat(last_at)).total_seconds()
            if wait > 0:
                print(f"  [polite] waiting {wait:.0f}s for {domain} (crawl delay {delay}s)")
                time.sleep(wait)
        c.execute(f'''INSERT INTO domain_requests (domain, day, requests, last_at) VALUES ({ph}, {ph}, 1, {ph})
                      ON CONFLICT (domain, day) DO UPDATE SET requests = domain_requests.requests + 1,
                      last_at = excluded.last_at''', (domain, day, _now()))
        conn.commit()
    finally:
        conn.close()


# ---------- onboarding review ----------

SIGNAL_KEYS = ('search', 'ai-input', 'ai-train', 'use')


def robots_review(url):
    """What a site's robots.txt asks of a scraper like ours (generic agent '*')."""
    import requests
    from urllib import robotparser
    p = urlparse(url)
    robots_url = f"{p.scheme}://{p.netloc}/robots.txt"
    out = {'robots_url': robots_url}
    try:
        r = requests.get(robots_url, timeout=15, headers={'User-Agent': 'Mozilla/5.0'})
    except requests.RequestException as e:
        out['error'] = str(e)
        return out
    out['status'] = r.status_code
    text = r.text if r.ok and 'text/plain' in r.headers.get('content-type', 'text/plain') else ''
    if r.status_code in (401, 403) or 'cf-mitigated' in r.headers:
        out['note'] = 'robots.txt itself is behind a bot check'
    if not text:
        out.setdefault('note', 'no robots.txt (no stated restrictions)')
        return out
    groups = _groups(text)
    star = [rule for agents, rules in groups if '*' in agents for rule in rules]
    rp = robotparser.RobotFileParser()  # it reads only the first '*' group, so give it them all merged
    rp.parse(['User-agent: *'] + [f'{k}: {v}' for k, v in star])
    out['allowed'] = rp.can_fetch('*', url)
    out['crawl_delay'] = rp.crawl_delay('*')
    rate = rp.request_rate('*')
    out['request_rate'] = f"{rate.requests}/{rate.seconds}s" if rate else None
    signals = {}
    for line in text.splitlines():
        if line.strip().lower().startswith('content-signal:'):
            for part in line.split(':', 1)[1].split(','):
                if '=' in part:
                    k, v = part.split('=', 1)
                    signals[k.strip()] = v.strip()
    out['content_signals'] = signals
    out['blocked_agents'] = sorted({a for agents, rules in groups if ('disallow', '/') in rules
                                    for a in agents} - {'*'})
    out['sitemaps'] = [v for k, v in (r for _, rules in groups for r in rules) if k == 'sitemap']
    return out


def _groups(text):
    """robots.txt as [(agents, [(field, value)])]; consecutive User-agent lines share one group."""
    groups, agents, rules = [], [], None
    for line in text.splitlines():
        field, _, value = line.split('#', 1)[0].partition(':')
        field, value = field.strip().lower(), value.strip()
        if not field:
            continue
        if field == 'user-agent':
            if rules is not None:
                groups.append((agents, rules))
                agents, rules = [], None
            agents.append(value)
        else:
            rules = [] if rules is None else rules
            rules.append((field, value))
    if agents or rules:
        groups.append((agents, rules or []))
    return groups


def _print_review(out):
    print(f"robots.txt: {out['robots_url']} [{out.get('status', '—')}]")
    for k in ('error', 'note'):
        if out.get(k):
            print(f"  {k}: {out[k]}")
    if 'allowed' not in out:
        return
    print(f"  generic agent may fetch this URL: {'yes' if out['allowed'] else 'NO'}")
    print(f"  crawl delay: {out['crawl_delay'] or 'none'}   request rate: {out['request_rate'] or 'none'}")
    sig = out['content_signals']
    print("  content signals: " + (', '.join(f"{k}={sig.get(k, 'unset')}" for k in SIGNAL_KEYS)
                                   + ''.join(f", {k}={v}" for k, v in sig.items() if k not in SIGNAL_KEYS)
                                   if sig else 'none'))
    if out['blocked_agents']:
        print(f"  named agents fully disallowed ({len(out['blocked_agents'])}): {', '.join(out['blocked_agents'][:12])}"
              + (' …' if len(out['blocked_agents']) > 12 else ''))
    if out['crawl_delay']:
        print(f'  suggested setting: "politeness": {{"crawl_delay": {int(out["crawl_delay"])}}} '
              f'and schedule_group "polite" if pages x delay runs long')


def main():
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    sub = ap.add_subparsers(dest='cmd', required=True)
    sub.add_parser('list')
    for name in ('suspend', 'resume', 'allow'):
        s = sub.add_parser(name)
        s.add_argument('venue')
        s.add_argument('--origin', choices=('all',) + ORIGINS, default=None)
        s.add_argument('--note')
        if name == 'suspend':
            s.add_argument('--review-after')
        if name == 'allow':
            s.add_argument('--until', help='YYYY-MM-DD; omit to allow permanently')
    s = sub.add_parser('requests')
    s.add_argument('--days', type=int, default=7)
    s = sub.add_parser('problems')
    s.add_argument('--days', type=int, default=7)
    s = sub.add_parser('robots')
    s.add_argument('url')
    a = ap.parse_args()

    if a.cmd == 'list':
        rows = list_blocks()
        if not rows:
            print('No venue blocks recorded.')
        for r in rows:
            extra = (f"review after {r['review_after']}" if r['state'] == 'suspended' else
                     f"until {r['allow_until'] or 'permanently'}" if r['state'] == 'allowed' else '')
            print(f"{r['venue_key']:24} {r['origin']:8} {r['state']:10} since {(r['since'] or '—')[:10]}  "
                  f"last block {(r['last_blocked'] or '—')[:16]}  {extra}  {r['reason'] or ''}  {r['note'] or ''}")
    elif a.cmd in ('suspend', 'resume', 'allow'):
        if a.cmd == 'suspend':
            origins = [a.origin or 'all']
        else:  # resume/allow every row the venue has unless an origin is named
            origins = [a.origin] if a.origin else ([r['origin'] for r in list_blocks() if r['venue_key'] == a.venue]
                                                   or [origin()])
        state = {'suspend': 'suspended', 'resume': 'active', 'allow': 'allowed'}[a.cmd]
        set_state(a.venue, state, origins, review_after=getattr(a, 'review_after', None),
                  allow_until=getattr(a, 'until', None), note=a.note)
        print(f"{a.venue}: {state} ({', '.join(origins)})")
    elif a.cmd == 'requests':
        conn, ph = _connect()
        c = conn.cursor()
        ensure_tables(c)
        since = (datetime.now(timezone.utc).date() - timedelta(days=a.days)).isoformat()
        c.execute(f'SELECT domain, day, requests, last_at FROM domain_requests WHERE day >= {ph} ORDER BY domain, day', (since,))
        for r in c.fetchall():
            print(f"{r[0]:32} {r[1]}  {r[2]:4}  last {r[3]}")
        conn.close()
    elif a.cmd == 'problems':
        for r in problem_summary(a.days):
            print(f"{r['venue']:32} {r['source'] or '':22} {r['count']:3}x  {', '.join(r['kinds']):18} "
                  f"last {r['last']}  {(r['detail'] or '')[:120]}")
    elif a.cmd == 'robots':
        _print_review(robots_review(a.url))


if __name__ == '__main__':
    sys.exit(main())
