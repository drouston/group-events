"""Event type classifier eval (see the plan in conversation 2026-12-14). Read-only against the DB.

    python3 classify_lab.py export    # labeled-set CSV for review -> debug_exports/classify_lab/labels.csv
    python3 classify_lab.py run [N]   # Haiku ranks types for every labeled row, N runs (default 3)
    python3 classify_lab.py recent    # one run over events created in the last 30 days (review-load estimate)
    python3 classify_lab.py report    # results vs labels and the stored type -> report.md

Groups: A = private/closed candidates (word match), B = types other than music/comedy/performing
arts plus mixed-use venues, C = control (approved, visible music/comedy/performing arts, weighted
toward generic titles). proposed_label comes from simple rules, not a model, so it can't leak
into the eval; your_label overrides it.
"""
import csv
import json
import os
import statistics
import random
import re
import sys
from collections import defaultdict
from datetime import datetime

from universal_scraper import get_db_connection, VENUES, VISIBLE_TYPES

OUT_DIR = os.path.join('debug_exports', 'classify_lab')
TYPES = ('music', 'comedy', 'open_mic', 'happy_hour', 'performing_arts', 'arts', 'sports', 'civic',
         'private_event', 'closure', 'festival', 'market', 'family', 'other')
SHOW_TYPES = ('music', 'comedy', 'performing_arts')
SINCE = '2026-06-01'
SEED = 20261214

A_WORDS = r'(private|closed|closing|close early|buyout|buy-out|rented|reserved|members only|invite only|holiday hours|no show|dark tonight|opens to (the )?public)'
GENERIC = r'(free show|showcase|night|brunch|live music|happy hour|tbd|tba|special|party|series|weekly|^\w+day\b)'
MIXED_VENUES = ('Discovery Green', 'Hotel Lucine', 'Notsuoh', 'Miller Outdoor Theatre', 'Kojak Cafe',
                'Super Happy Fun Land', 'Cactus Music', 'AvantGarden', 'Main Street Crossing')
B_PER_TYPE = 25
B_MIXED = 60
C_GENERIC = 75
C_OTHER = 75

RULES = [  # (pattern, label), first match wins
    (r'closing reception', 'arts'),
    (r'\bclosed\b(?! tear)|\bclosing\b|holiday hours|dark tonight|opens to (the )?public', 'closure'),
    (r'private|buyout|buy-out|rented|invite only|members only(?! band)|reserved for', 'private_event'),
    (r'open mic|open-mic|songwriter (night|circle)|jam session', 'open_mic'),
    (r'happy hour', 'happy_hour'),
    (r'\bmarket\b|flea|bazaar|pop-?up shop|makers', 'market'),
    (r'festival|\bfest\b', 'festival'),
    (r'\bkids?\b|family|ice rink|skating|storytime|story time|santa', 'family'),
]

COLUMNS = ['id', 'table', 'group', 'venue', 'source', 'auto_approve', 'start_date', 'start_time', 'name',
           'description', 'price', 'current_type', 'visible', 'hidden_by_hand', 'review_status',
           'proposed_label', 'your_label', 'notes']


def propose(name, current):
    low = (name or '').lower()
    for pat, label in RULES:
        if re.search(pat, low):
            return label, f'rule: {label}'
    return (current if current in TYPES else 'other'), 'current type'


def fetch(c, where, args=()):
    rows = []
    wanted = ('id', 'venue', 'source', 'start_date', 'start_time', 'name', 'description', 'price', 'event_type',
              'visible', 'review_status')
    for table in ('events', 'past_events'):
        c.execute("SELECT column_name FROM information_schema.columns WHERE table_name = %s", (table,))
        have = {r[0] for r in c.fetchall()}
        cols = ', '.join(col if col in have else f'NULL AS {col}' for col in wanted)
        if 'review_status' not in have:  # past_events keeps only the legacy status
            cols = cols.replace('NULL AS review_status', 'status AS review_status')
            where = where.replace('review_status', 'status')
        c.execute(f'''SELECT {cols} FROM {table}
                      WHERE start_date >= %s AND ({where})''', (SINCE, *args))
        rows += [(table, *r) for r in c.fetchall()]
    return rows


def export():
    conn = get_db_connection()
    c = conn.cursor()
    approve = {v['name']: bool(v.get('auto_approve')) for v in VENUES.values()}
    rnd = random.Random(SEED)
    picked, seen = [], set()

    def take(rows, group, n=None):
        rows = [r for r in rows if (r[0], r[1]) not in seen]
        if n is not None and len(rows) > n:
            rows = rnd.sample(rows, n)
        for r in rows:
            seen.add((r[0], r[1]))
            picked.append((group, r))

    take(fetch(c, 'name ~* %s', (A_WORDS,)), 'A')
    for t in TYPES:
        if t not in SHOW_TYPES:
            take(fetch(c, "event_type = %s AND review_status != 'rejected'", (t,)), 'B', B_PER_TYPE)
    take(fetch(c, "venue = ANY(%s) AND review_status != 'rejected'", (list(MIXED_VENUES),)), 'B', B_MIXED)
    shows = "event_type = ANY(%s) AND review_status = 'approved' AND visible"
    take(fetch(c, shows + ' AND name ~* %s', (list(SHOW_TYPES), GENERIC)), 'C', C_GENERIC)
    take(fetch(c, shows, (list(SHOW_TYPES),)), 'C', C_OTHER)
    conn.close()

    os.makedirs(OUT_DIR, exist_ok=True)
    path = os.path.join(OUT_DIR, 'labels.csv')
    with open(path, 'w', newline='') as f:
        w = csv.writer(f)
        w.writerow(COLUMNS)
        for group, (table, id_, venue, source, date, time, name, desc, price, etype, visible, status) in \
                sorted(picked, key=lambda p: (p[0], p[1][2] or '', p[1][4] or '')):
            label, why = propose(name, etype)
            default_visible = etype in VISIBLE_TYPES
            w.writerow([id_, table, group, venue, source or '', approve.get(venue, ''), date, time or '', name,
                        re.sub(r'\s+', ' ', desc or '')[:200], price or '', etype, visible,
                        visible is not None and bool(visible) != default_visible, status, label, '', why])
    counts = {g: sum(1 for p in picked if p[0] == g) for g in 'ABC'}
    print(f"{path}: {len(picked)} rows ({', '.join(f'{g} {n}' for g, n in counts.items())})")


# ---------------------------------------------------------------- run

MODEL = 'claude-haiku-5-5'
BATCH = 40
HIDDEN_NOTICE = ('private_event', 'closure')
THRESHOLDS = (0.6, 0.7, 0.8)
TYPE_GUIDE = """music - concerts, live bands, DJs, singer-songwriters
comedy - stand-up, improv, sketch, comedy showcases
performing_arts - theater, opera, ballet, symphony, dance performances, variety revues
open_mic - open mics, jam sessions, songwriter rounds anyone can join
happy_hour - drink specials, happy hours
arts - gallery openings, exhibitions, receptions, museum programs
sports - games, matches, watch parties for sports
civic - government meetings, hearings, city business
private_event - a private party, buyout or invite-only event the public can't attend
closure - a notice that the venue is closed or not open to the public (holiday, maintenance) or opens late
festival - a festival: many acts or vendors over a day or more
market - markets, flea markets, makers' fairs, pop-up shops
family - kids' and family programming, ice rinks, holiday family activities
other - anything else (classes, trivia, brunch, tours, fundraisers, food specials)"""
SYSTEM = f"""You classify event listings scraped from Houston and Austin venue calendars.
For each listing, rank the event types it could be, most likely first, with a probability for each
(the probabilities for one listing sum to at most 1). Give up to 3 types.

Types:
{TYPE_GUIDE}

A band or act name that merely contains a word like "closed" or "private" is still music.
Use the venue name as context: a listing at a music club is usually a show unless it reads as a notice."""
TOOL = {
    'name': 'classify_events',
    'description': 'Return a ranked list of event types with probabilities for every listing.',
    'input_schema': {
        'type': 'object',
        'properties': {'results': {'type': 'array', 'items': {
            'type': 'object',
            'properties': {
                'i': {'type': 'integer'},
                'ranking': {'type': 'array', 'maxItems': 3, 'items': {
                    'type': 'object',
                    'properties': {'type': {'type': 'string', 'enum': list(TYPES)},
                                   'p': {'type': 'number', 'minimum': 0, 'maximum': 1}},
                    'required': ['type', 'p']}},
            },
            'required': ['i', 'ranking']}}},
        'required': ['results'],
    },
}


def load_labels():
    path = os.path.join(OUT_DIR, 'labels.csv')
    with open(path, newline='', encoding='utf-8-sig') as f:
        rows = list(csv.DictReader(f))
    for r in rows:
        r['label'] = (r.get('your_label') or '').strip() or r['proposed_label'].strip()
    return rows


def classify(items):
    """items: [{'i', 'name', 'venue', 'time', 'description'}] -> {i: [(type, p), ...]}"""
    import anthropic
    client = anthropic.Anthropic()
    msg = client.messages.create(
        model=MODEL, max_tokens=16000, system=SYSTEM,
        tools=[TOOL], tool_choice={'type': 'tool', 'name': 'classify_events'},
        messages=[{'role': 'user', 'content': json.dumps(items, ensure_ascii=False)}])
    if msg.stop_reason == 'max_tokens':
        raise RuntimeError('output cut off')
    block = next(b for b in msg.content if b.type == 'tool_use')
    out = {}
    for res in block.input.get('results', []):
        ranking = [(x['type'], float(x['p'])) for x in res.get('ranking', []) if x.get('type') in TYPES]
        if isinstance(res.get('i'), int) and ranking:
            out[res['i']] = ranking
    return out, msg.usage


def classify_all(records, label):
    """records: dicts with key, name, venue, time, description. Returns {key: ranking}."""
    results, tokens = {}, [0, 0]
    for start in range(0, len(records), BATCH):
        chunk = records[start:start + BATCH]
        items = [{'i': n, 'name': r['name'], 'venue': r['venue'], 'time': r['time'] or None,
                  'description': (r['description'] or '')[:200] or None} for n, r in enumerate(chunk)]
        for attempt in (1, 2):
            try:
                out, usage = classify(items)
                break
            except Exception as e:
                if attempt == 2:
                    raise
                print(f"  batch {start // BATCH + 1}: {type(e).__name__}: {e}; retrying")
        tokens[0] += usage.input_tokens
        tokens[1] += usage.output_tokens
        missing = [n for n in range(len(chunk)) if n not in out]
        for n, r in enumerate(chunk):
            results[r['key']] = out.get(n)
        print(f"  {label} batch {start // BATCH + 1}: {len(chunk) - len(missing)}/{len(chunk)} classified")
    print(f"  {label}: {tokens[0]} input, {tokens[1]} output tokens")
    return results


def run(n_runs):
    rows = load_labels()
    records = [{'key': f"{r['table']}:{r['id']}", 'name': r['name'], 'venue': r['venue'], 'time': r['start_time'],
                'description': r['description']} for r in rows]
    random.Random(SEED).shuffle(records)  # mix groups and venues within batches
    stamp = datetime.now().strftime('%Y%m%d_%H%M')
    for k in range(1, n_runs + 1):
        res = classify_all(records, f'run {k}')
        with open(os.path.join(OUT_DIR, f'run_{stamp}_{k}.json'), 'w') as f:
            json.dump(res, f)


def recent():
    conn = get_db_connection()
    c = conn.cursor()
    c.execute("""SELECT id, venue, start_time, name, description, event_type, visible, review_status FROM events
                 WHERE created_at::timestamp >= NOW() - INTERVAL '30 days'""")
    rows = c.fetchall()
    conn.close()
    records = [{'key': f'events:{r[0]}', 'name': r[3], 'venue': r[1], 'time': r[2], 'description': r[4]} for r in rows]
    meta = {f'events:{r[0]}': {'venue': r[1], 'type': r[5], 'visible': r[6], 'status': r[7]} for r in rows}
    res = classify_all(records, 'recent')
    with open(os.path.join(OUT_DIR, 'recent.json'), 'w') as f:
        json.dump({'results': res, 'meta': meta}, f, default=str)


# ---------------------------------------------------------------- report

def pct(a, b):
    return f"{a}/{b} ({a / b * 100:.0f}%)" if b else f"{a}/0"


def top(ranking):
    return ranking[0] if ranking else (None, 0.0)


def report():
    rows = load_labels()
    runs = sorted(p for p in os.listdir(OUT_DIR) if p.startswith('run_') and p.endswith('.json'))
    if not runs:
        sys.exit('No runs yet: python3 classify_lab.py run')
    latest = runs[-1].rsplit('_', 1)[0]
    runs = [p for p in runs if p.startswith(latest)]
    res = [json.load(open(os.path.join(OUT_DIR, p))) for p in runs]
    approve = {v['name']: bool(v.get('auto_approve')) for v in VENUES.values()}
    L = [f"# Classifier eval ({MODEL}, {len(res)} runs of {len(rows)} labeled rows, {latest[4:]})", '']
    L.append('Label = your edit of proposed_label. Baseline = the stored event_type (extraction output, '
             'plus any hand edits, which aren\'t logged, so the baseline is somewhat flattered).')

    def pred(r, k=0):
        return top(res[k].get(f"{r['table']}:{r['id']}"))

    def majority(r):
        tops = [pred(r, k)[0] for k in range(len(res))]
        return max(set(tops), key=tops.count)

    is_vis = lambda t: t in VISIBLE_TYPES
    # Goal 1
    notice = [r for r in rows if r['label'] in HIDDEN_NOTICE]
    shows = [r for r in rows if is_vis(r['label'])]
    L += ['', '## 1. Private and closed notices', f'{len(notice)} labeled notices; {len(shows)} labeled visible-type rows.', '',
          '| | Baseline (stored type) | Classifier (majority of runs) |', '|---|---|---|']
    base_hit = sum(r['current_type'] in HIDDEN_NOTICE for r in notice)
    cand_hit = sum(majority(r) in HIDDEN_NOTICE for r in notice)
    base_leak = [r for r in notice if is_vis(r['current_type'])]
    cand_leak = [r for r in notice if is_vis(majority(r))]
    base_fh = [r for r in shows if not is_vis(r['current_type'])]
    cand_fh = [r for r in shows if not is_vis(majority(r))]
    L.append(f"| Notice caught (private or closure) | {pct(base_hit, len(notice))} | {pct(cand_hit, len(notice))} |")
    L.append(f"| Notice left visible (leak) | {len(base_leak)} | {len(cand_leak)} |")
    L.append(f"| Show hidden by mistake | {len(base_fh)} | {len(cand_fh)} |")
    for title, lst in (('Classifier leaks', cand_leak), ('Classifier false hides', cand_fh)):
        if lst:
            L.append(f"\n{title}: " + '; '.join(f"#{r['id']} {r['venue'][:20]} '{r['name'][:50]}' → {majority(r)}" for r in lst[:15]))

    # Goal 2
    other = [r for r in rows if r['label'] not in SHOW_TYPES]
    L += ['', '## 2. Types other than music, comedy, performing arts', f'{len(other)} rows.', '',
          '| Label | Rows | Baseline right | Classifier top-1 | Top-2 |', '|---|---|---|---|---|']
    for t in TYPES:
        rs = [r for r in other if r['label'] == t]
        if not rs:
            continue
        t2 = sum(t in [x[0] for x in (res[0].get(f"{r['table']}:{r['id']}") or [])[:2]] for r in rs)
        L.append(f"| {t} | {len(rs)} | {pct(sum(r['current_type'] == t for r in rs), len(rs))} | "
                 f"{pct(sum(majority(r) == t for r in rs), len(rs))} | {pct(t2, len(rs))} |")
    tot_b = sum(r['current_type'] == r['label'] for r in other)
    tot_c = sum(majority(r) == r['label'] for r in other)
    L.append(f"| **all** | {len(other)} | {pct(tot_b, len(other))} | {pct(tot_c, len(other))} | |")
    conf = defaultdict(int)
    for r in other:
        if majority(r) != r['label']:
            conf[(r['label'], majority(r))] += 1
    if conf:
        L.append('\nMost common misses (label → classifier): ' + ', '.join(
            f"{a} → {b} ({n})" for (a, b), n in sorted(conf.items(), key=lambda x: -x[1])[:10]))

    # Consistency and calibration
    keys = [f"{r['table']}:{r['id']}" for r in rows]
    same = sum(len({top(x.get(k))[0] for x in res}) == 1 for k in keys)
    L += ['', '## Consistency and calibration', f"Same top type in all {len(res)} runs: {pct(same, len(keys))}."]
    right = [pred(r)[1] for r in rows if pred(r)[0] == r['label']]
    wrong = [pred(r)[1] for r in rows if pred(r)[0] != r['label']]
    if right and wrong:
        L.append(f"Mean top probability: right {statistics.mean(right):.2f}, wrong {statistics.mean(wrong):.2f} "
                 f"(the gate needs wrong answers to score lower).")
    L += ['', '| Top probability | Rows | Accuracy |', '|---|---|---|']
    for lo, hi in ((0, 0.6), (0.6, 0.7), (0.7, 0.8), (0.8, 0.9), (0.9, 1.01)):
        rs = [r for r in rows if lo <= pred(r)[1] < hi]
        L.append(f"| {lo:.1f}–{min(hi, 1):.1f} | {len(rs)} | {pct(sum(pred(r)[0] == r['label'] for r in rs), len(rs))} |")

    # Goal 3
    L += ['', '## 3. Review load']
    rp = os.path.join(OUT_DIR, 'recent.json')
    if os.path.exists(rp):
        rec = json.load(open(rp))
        R, M = rec['results'], rec['meta']
        keys = [k for k in R if R[k]]
        days = 30
        L += [f"{len(keys)} events created in the last 30 days, one run.", '',
              '| Threshold | Held at auto-approve venues (new work) | Low-confidence at other venues (already reviewed) |',
              '|---|---|---|']
        for t in THRESHOLDS:
            aa = sum(1 for k in keys if top(R[k])[1] < t and approve.get(M[k]['venue']))
            na = sum(1 for k in keys if top(R[k])[1] < t and not approve.get(M[k]['venue']))
            L.append(f"| < {t} | {aa} ({aa / days:.1f}/day) | {na} ({na / days:.1f}/day) |")
        hide = [k for k in keys if top(R[k])[0] in HIDDEN_NOTICE and M[k]['visible']]
        show = [k for k in keys if is_vis(top(R[k])[0]) and not M[k]['visible'] and M[k]['type'] in HIDDEN_NOTICE]
        L.append(f"\nNotices the classifier would hide that are visible now: {len(hide)} "
                 f"(each one a hand fix or a calendar leak today).")
        if hide:
            L.append('  ' + '; '.join(f"{k} {M[k]['venue'][:20]} ({M[k]['status']})" for k in hide[:15]))
        L.append(f"Rows now hidden as private/closed that the classifier would show: {len(show)}.")
        per = defaultdict(lambda: [0, 0])
        for k in keys:
            per[M[k]['venue']][1] += 1
            if top(R[k])[1] < 0.7:
                per[M[k]['venue']][0] += 1
        worst = sorted(((v, a, b) for v, (a, b) in per.items() if a), key=lambda x: -x[1] / x[2])[:12]
        L.append('\nLow confidence (< 0.7) by venue: ' + ', '.join(
            f"{v}{' (auto)' if approve.get(v) else ''} {a}/{b}" for v, a, b in worst))
    else:
        L.append('Not run yet: python3 classify_lab.py recent')

    path = os.path.join(OUT_DIR, 'report.md')
    with open(path, 'w') as f:
        f.write('\n'.join(L) + '\n')
    print('\n'.join(L))


if __name__ == '__main__':
    cmd = sys.argv[1] if len(sys.argv) > 1 else ''
    if cmd == 'export':
        export()
    elif cmd == 'run':
        run(int(sys.argv[2]) if len(sys.argv) > 2 else 3)
    elif cmd == 'recent':
        recent()
    elif cmd == 'report':
        report()
    else:
        sys.exit(__doc__)
