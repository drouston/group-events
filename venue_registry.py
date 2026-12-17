"""Venues we don't scrape, and resolving an aggregator listing's venue to a known one.

An aggregator event at a venue we scrape is skipped (one source per venue); at a reference
venue it's saved under that venue's name; anywhere else it's saved under the name as read
and flagged new_venue for review."""
import re
from difflib import SequenceMatcher

# Venues listed by aggregator calendars but not scraped. Add aliases/addresses as listings turn
# up under other spellings. Optional: url (the venue's own site, used as venue_url).
REFERENCE_VENUES = {
    # "buffalo_bayou_cistern": {"name": "Buffalo Bayou Park Cistern", "address": "105 Sabine St", "aliases": []},
}

NAME_RATIO = 0.85


def norm_name(s):
    s = (s or '').lower().replace('&', ' and ')
    s = re.sub(r"[’'`.]", '', s)
    s = re.sub(r'[^a-z0-9]+', ' ', s).strip()
    return re.sub(r'^the ', '', s)


def norm_address(s):
    """Street number plus the first word of the street name ('105 Sabine St' -> '105 sabine')."""
    m = re.search(r'\b(\d+)\s+(?:[nsew]\.?\s+|north\s+|south\s+|east\s+|west\s+)?([a-z0-9]+)', (s or '').lower())
    return f"{m.group(1)} {m.group(2)}" if m else None


def _names(cfg):
    return [cfg['name'], *cfg.get('aliases', []), *cfg.get('sub_venues', [])]


def _name_match(name, candidates):
    n = norm_name(name)
    if not n:
        return False
    for cand in candidates:
        c = norm_name(cand)
        if not c:
            continue
        if n == c or SequenceMatcher(None, n, c).ratio() >= NAME_RATIO:
            return True
        # Containment only for distinctive names ("Smart Financial Centre at Sugar Land").
        short, long_ = sorted((n, c), key=len)
        if len(short) >= 10 and len(short.split()) >= 2 and re.search(rf'\b{re.escape(short)}\b', long_):
            return True
    return False


def resolve(name, address, scraped_venues, reference_venues=REFERENCE_VENUES):
    """('scraped', key, cfg) | ('reference', key, cfg) | ('unknown', None, None).
    scraped_venues: {key: config} of directly scraped venues (aggregators excluded)."""
    addr = norm_address(address)
    for kind, pool in (('scraped', scraped_venues), ('reference', reference_venues)):
        for key, cfg in pool.items():
            if addr and any(norm_address(a) == addr for a in [cfg.get('address'), *cfg.get('addresses', [])] if a):
                return kind, key, cfg
    for kind, pool in (('scraped', scraped_venues), ('reference', reference_venues)):
        for key, cfg in pool.items():
            if _name_match(name, _names(cfg)):
                return kind, key, cfg
    return 'unknown', None, None
