"""One LLM call that picks a post's events and writes its slide text and caption."""
from __future__ import annotations

import json

from social.picker import RULES, fallback_pick, fill_days, venue_cap
from social.render import CITIES

SEARCH_PHRASE = {
    'tonight': 'Things to do in {name} tonight',
    'weekend': 'Things to do in {name} this weekend',
    'week': 'Things to do in {name} this week',
}

PROMPT = """You pick events for an Instagram carousel for {handle} ({name}) and write its text.
Post: {post_type}, {start} to {end}. {how_many}
What to pick:
- Favor named artists and headliners (bands, musicians, touring comedians), one-off performances, parties and festivals. A missing start_time is fine.
- Avoid recurring nights (weekly showcases, open mics, jams; "filler": true marks likely ones) and tribute or cover bands; use them only when a day has nothing else.
- Skip sold-out shows, and shows whose name wouldn't tell a reader what it is.{featured}
For each pick write:
- display_name: the act or show name only, short (drop "Comedian", tour names, "with special guests", venue names). Keep the act's own name; never replace it with a description.
- venue_short: the venue's everyday short name (e.g. "House of Blues Houston" -> "House of Blues").
- blurb: 8 words or fewer, from the listing only. Never invent facts, prices or praise you can't see in the listing.
Then write caption, under 300 characters, in this shape:
{phrase}: <hook naming 1-2 headliners>
Full list + tickets: {domain}
#{tag}events #{tag}music #thingstodoin{tag}
Return JSON only: {{"picks": [{{"id": 1, "display_name": "", "venue_short": "", "blurb": ""}}], "caption": ""}}
Events:
{events}"""


def default_caption(city: dict, post_type: str, picks: list[dict]) -> str:
    tag = city['name'].lower().replace(' ', '')
    heads = ' + '.join(p.get('display_name') or p['title'] for p in picks[:2])
    return (f"{SEARCH_PHRASE[post_type].format(name=city['name'])}: {heads} and more\n"
            f"Full list + tickets: {city['domain']}\n#{tag}events #{tag}music #thingstodoin{tag}")


def write_post(city_code: str, post_type: str, start: str, end: str, cands: list[dict], llm='haiku',
               featured: list[int] | None = None) -> dict:
    """{'events': [...picked, with display_name/venue_short/blurb], 'caption': str, 'llm_ok': bool}.

    featured: event ids that must be picked (dropped if not among the candidates)."""
    city = CITIES[city_code]
    rule = RULES[post_type]
    lo, hi = rule['picks']
    if rule.get('per_day'):
        how_many = (f"Pick at most {rule['per_day']} events for each day, filling every day that has enough: "
                    "a mix of venues and genres, at most 1 per venue per day. List picks best first, not in date order.")
    else:
        how_many = (f"Pick {lo} to {hi} events from the list: a mix of venues and genres, at most 2 per venue, "
                    f"well-known acts first{', spread across the days' if start != end else ''}.")
    by_id = {e['id']: e for e in cands}
    featured = [i for i in (featured or []) if i in by_id]
    listing = [{k: e[k] for k in ('id', 'title', 'venue', 'start_date', 'start_time', 'event_type', 'genre', 'sold_out',
                                  'filler', 'description')} for e in cands]
    prompt = PROMPT.format(
        handle=city['handle'], name=city['name'], post_type=post_type, start=start, end=end, how_many=how_many,
        phrase=SEARCH_PHRASE[post_type].format(name=city['name']), domain=city['domain'],
        tag=city['name'].lower().replace(' ', ''), events=json.dumps(listing, ensure_ascii=False),
        featured=f'\n- Always include these ids: {featured}.' if featured else '')
    try:
        from universal_scraper import get_llm_response
        out = get_llm_response('You write short, accurate social media copy. Reply with JSON only.', prompt, llm=llm)
        picks = []
        for p in out.get('picks', []):
            e = by_id.get(p.get('id'))
            if e and e not in picks:
                picks.append({**e, **{k: (p.get(k) or '').strip() for k in ('display_name', 'venue_short', 'blurb')}})
        llm_picks = picks
        picks = venue_cap(post_type, picks)[:hi]
        caption = (out.get('caption') or '').strip()
        llm_ok = len(picks) >= lo and bool(caption)
    except Exception as ex:  # noqa: BLE001 -- any LLM failure falls back to plain picks
        print(f'  [social] LLM step failed ({type(ex).__name__}: {ex}); using fallback picks')
        picks, caption, llm_ok, llm_picks = [], '', False, []
    if len(picks) < lo:
        chosen = {p['id'] for p in picks}
        extra = fallback_pick([c for c in cands if c['id'] not in chosen], hi, post_type)
        picks = venue_cap(post_type, picks + extra)[:hi]
    have = {p['id']: p for p in picks}
    missing = [i for i in featured if i not in have]
    if missing:
        print(f'  [social] adding featured picks the LLM left out: {missing}')
    # Featured first, so the per-day cap never cuts them.
    picks = [have.get(i) or by_id[i] for i in featured] + [p for p in picks if p['id'] not in featured]
    if rule.get('per_day'):
        picks = fill_days(post_type, picks, cands)
    rank = {i: n for n, i in enumerate(featured + [e['id'] for e in llm_picks if e['id'] not in featured])}
    ranked = sorted(picks, key=lambda e: rank.get(e['id'], len(rank)))
    picks.sort(key=lambda e: (e['start_date'], e['start_time'] or '99'))
    kept = {e['id'] for e in picks}
    cut = [e['display_name'] for e in llm_picks if e['id'] not in kept and e['display_name']]
    if any(name.lower() in caption.lower() for name in cut):
        print(f'  [social] caption names a pick that was cut ({cut}); using the default caption')
        caption = ''
    return {'events': picks, 'caption': caption or default_caption(city, post_type, ranked), 'llm_ok': llm_ok}
