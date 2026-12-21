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
For each pick write:
- display_name: the act or show name only, short (drop "Comedian", tour names, "with special guests", venue names).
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


def write_post(city_code: str, post_type: str, start: str, end: str, cands: list[dict], llm='haiku') -> dict:
    """{'events': [...picked, with display_name/venue_short/blurb], 'caption': str, 'llm_ok': bool}."""
    city = CITIES[city_code]
    rule = RULES[post_type]
    lo, hi = rule['picks']
    if rule.get('per_day'):
        how_many = (f"Pick up to {rule['per_day']} events for each day, filling every day that has enough: "
                    "a mix of venues and genres, at most 1 per venue per day, well-known acts first.")
    else:
        how_many = (f"Pick {lo} to {hi} events from the list: a mix of venues and genres, at most 2 per venue, "
                    f"well-known acts first{', spread across the days' if start != end else ''}.")
    by_id = {e['id']: e for e in cands}
    listing = [{k: e[k] for k in ('id', 'title', 'venue', 'start_date', 'start_time', 'genre', 'sold_out', 'description')}
               for e in cands]
    prompt = PROMPT.format(
        handle=city['handle'], name=city['name'], post_type=post_type, start=start, end=end, how_many=how_many,
        phrase=SEARCH_PHRASE[post_type].format(name=city['name']), domain=city['domain'],
        tag=city['name'].lower().replace(' ', ''), events=json.dumps(listing, ensure_ascii=False))
    try:
        from universal_scraper import get_llm_response
        out = get_llm_response('You write short, accurate social media copy. Reply with JSON only.', prompt, llm=llm)
        picks = []
        for p in out.get('picks', []):
            e = by_id.get(p.get('id'))
            if e and e not in picks:
                picks.append({**e, **{k: (p.get(k) or '').strip() for k in ('display_name', 'venue_short', 'blurb')}})
        picks = venue_cap(post_type, picks)[:hi]
        caption = (out.get('caption') or '').strip()
        llm_ok = len(picks) >= lo and bool(caption)
    except Exception as ex:  # noqa: BLE001 -- any LLM failure falls back to plain picks
        print(f'  [social] LLM step failed ({type(ex).__name__}: {ex}); using fallback picks')
        picks, caption, llm_ok = [], '', False
    if len(picks) < lo:
        chosen = {p['id'] for p in picks}
        extra = fallback_pick([c for c in cands if c['id'] not in chosen], hi, post_type)
        picks = venue_cap(post_type, picks + extra)[:hi]
    if rule.get('per_day'):
        picks = fill_days(post_type, picks, cands)
    picks.sort(key=lambda e: (e['start_date'], e['start_time'] or '99'))
    return {'events': picks, 'caption': caption or default_caption(city, post_type, picks), 'llm_ok': llm_ok}
