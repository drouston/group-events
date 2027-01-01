import os
import json
import re
import time
import sqlite3
import subprocess
from collections import Counter, defaultdict
from dateutil.utils import today
from difflib import SequenceMatcher
from status_model import migrate_status_columns, legacy_status
import event_matching as em
from urllib.parse import parse_qsl, urlencode, urljoin, urlparse, urlsplit, urlunsplit
import requests
from datetime import datetime, timedelta

from selenium import webdriver
from selenium.webdriver.chrome.options import Options
from selenium.webdriver.chrome.service import Service as ChromeService
from selenium.common.exceptions import TimeoutException, WebDriverException
import page_trim
import jsonld_events
import date_marks
import eventscalendar_widget
import politeness
import venue_registry
from bs4 import BeautifulSoup
from openai import OpenAI
import anthropic

DATABASE_URL = os.environ.get('DATABASE_URL')

# Claude Haiku 5.5 is the extraction default (no output-cap splits); gpt-4o-mini until the key is set.
DEFAULT_LLM = 'haiku' if os.environ.get('ANTHROPIC_API_KEY') else 'gpt4o-mini'


def get_db_connection():
    if DATABASE_URL:
        import psycopg2
        db_url = DATABASE_URL.replace('postgres://', 'postgresql://', 1)
        return psycopg2.connect(db_url, connect_timeout=10)  # fail fast when the network drops
    return sqlite3.connect('events.db')


def init_db():
    conn = get_db_connection()
    c = conn.cursor()
    if DATABASE_URL:
        c.execute('''CREATE TABLE IF NOT EXISTS events
                     (id SERIAL PRIMARY KEY, name TEXT, date TEXT,
                      doors_time TEXT, start_time TEXT, venue TEXT,
                      city TEXT, state TEXT, price TEXT, ticket_url TEXT,
                      description TEXT, genre TEXT, confidence TEXT,
                      notes TEXT, status TEXT DEFAULT 'pending',
                      created_at TEXT, approved_at TEXT)''')
        c.execute('''CREATE TABLE IF NOT EXISTS past_events
                     (id SERIAL PRIMARY KEY, name TEXT, date TEXT,
                      doors_time TEXT, start_time TEXT, venue TEXT,
                      city TEXT, state TEXT, price TEXT, ticket_url TEXT,
                      description TEXT, genre TEXT, confidence TEXT,
                      notes TEXT, status TEXT, created_at TEXT,
                      approved_at TEXT, archived_at TEXT)''')
        c.execute('''CREATE TABLE IF NOT EXISTS venue_cache
                     (venue_key TEXT PRIMARY KEY, content_hash TEXT,
                      last_scraped TEXT)''')
    else:
        c.execute('''CREATE TABLE IF NOT EXISTS events
                     (id INTEGER PRIMARY KEY AUTOINCREMENT, name TEXT, date TEXT,
                      doors_time TEXT, start_time TEXT, venue TEXT,
                      city TEXT, state TEXT, price TEXT, ticket_url TEXT,
                      description TEXT, genre TEXT, confidence TEXT,
                      notes TEXT, status TEXT DEFAULT 'pending',
                      created_at TEXT, approved_at TEXT)''')
        c.execute('''CREATE TABLE IF NOT EXISTS past_events
                     (id INTEGER PRIMARY KEY AUTOINCREMENT, name TEXT, date TEXT,
                      doors_time TEXT, start_time TEXT, venue TEXT,
                      city TEXT, state TEXT, price TEXT, ticket_url TEXT,
                      description TEXT, genre TEXT, confidence TEXT,
                      notes TEXT, status TEXT, created_at TEXT,
                      approved_at TEXT, archived_at TEXT)''')
        c.execute('''CREATE TABLE IF NOT EXISTS venue_cache
                     (venue_key TEXT PRIMARY KEY, content_hash TEXT,
                      last_scraped TEXT)''')
    conn.commit()
    conn.close()


# Venue configurations
VENUES = {
    "bad_astronaut": {
        "name": "Bad Astronaut Brewing Co.",
        "auto_approve": True,  # eligible on venue health 2026-12-15
        "url": "https://www.prekindle.com/events/bad-astronaut-brewing-co",
        "venue_url": "https://badastronautbeer.com/",
        "city": "Houston",
        "state": "TX",
        "wait_time": 3,
        # Confirmed 2026-08-14 via the dupe_use_start_date verification procedure (see
        # CLAUDE.md): Prekindle ticket_url is unique per occurrence here too (same signature
        # as Heights Theater) — the one shared-URL case found was a date-drift pair with the
        # same event name on both dates, not a reused generic link.
        # Unified matching: link trust per field (key | evidence | ignore | drop).
        "link_trust": {"ticket_url": "key"},
        "dupe_use_start_date": False
    },
    "white_oak": {
        "auto_approve": True,  # eligible on venue health 2026-11-17
        "name": "White Oak Music Hall",
        "url": "https://whiteoakmusichall.com",
        "city": "Houston",
        "state": "TX",
        "wait_time": 5,
        "scroll_count": 10,
        "venue_instruction": "Extract all events. For each event, populate the 'location' field with the specific area: 'Downstairs', 'Upstairs', or 'Lawn'. If no area is specified, use null."
    },
    "heights_theater": {
        "name": "Heights Theater",
        "url": "https://www.prekindle.com/events/theheights",
        "venue_url": "https://theheightstheater.com/",
        "city": "Houston",
        "state": "TX",
        "auto_approve": True,  # eligible on venue health 2026-12-04
        "wait_time": 3,
        # Confirmed 2026-07-30: ticket_url is a numeric Prekindle event ID, unique per
        # occurrence (not a reused profile/template link) — safe to match on ticket_url alone
        # and treat a date difference as a correction rather than a new event. This is what
        # let 51 duplicate rows accumulate here undetected before the cleanup that day.
        # Unified matching: link trust per field (key | evidence | ignore | drop).
        "link_trust": {"ticket_url": "key", "event_url": "drop"},
        "dupe_use_start_date": False,
        # Added 2026-10-22: event_url is always just venue_url verbatim — Heights Theater has
        # no real per-event pages of its own, everything routes through Prekindle. Left
        # non-null, that generic shared value made detect_url_date_conflicts() flag nearly
        # every event here as a date-drift duplicate of whichever row had the lowest id —
        # same class of bug already fixed at HOB/Punch Line/Toyota Center, missed here.
        # Hence event_url: drop above.
    },
    "last_concert": {
        "inactive": "not hosting events; /calendar/ 404s (2026-12-28)",
        "name": "Last Concert Cafe",
        "url": "https://lastconcert.com/calendar/",
        "city": "Houston",
        "state": "TX",
        "wait_time": 3
    },
    "dan_electros": {
        "name": "Dan Electro's Guitar Bar",
        "url": "https://danelectros.com/events/",
        "city": "Houston",
        "state": "TX",
        "wait_time": 5
    },
    "713_music_hall": {
        "schedule_group": "local",  # Vercel blocks Railway, the Mac gets through (2026-12-28)
        # Live Nation site: JSON-LD has every show with its time and Ticketmaster link (2026-12-24).
        "jsonld_events": True,
        "jsonld_url_field": "ticket_url",
        "auto_approve": True,  # eligible on venue health 2026-11-17
        "name": "713 Music Hall",
        # Early and late shows of one act on one night (Josh Johnson, 2027-03-13).
        "multi_show": True,
        "url": "https://www.713musichall.com/shows",
        "city": "Houston",
        "state": "TX",
        "wait_time": 5
    },
    "continental_club": {
        "name": "Continental Club Houston",
        "auto_approve": True,  # eligible on venue health 2026-12-28
        "city": "Houston",
        "state": "TX",
        "timely_calendar_id": "54706359",
        # For events Timely returns with no venue tag: room named in the title (checked in
        # order), else the default. Names match Timely's own tags.
        "timely_title_rooms": {"big top": "Shoeshine Charley's Big Top Lounge",
                               "continental club": "The Continental Club"},
        "timely_default_room": "The Continental Club",
        "url": "https://www.continentalclub.com/houston",
    },
    "woodland_pavilion": {
        "auto_approve": True,  # eligible on venue health 2026-11-17
        "name": "Cynthia Woods Mitchell Pavilion",
        "aliases": ["Woodlands Pavilion", "The Woodlands Pavilion"],
        "url": "https://www.woodlandscenter.org/events",
        "city": "The Woodlands",
        "state": "TX",
        "wait_time": 6
    },
    "house_of_blues": {
        "schedule_group": "local",  # Vercel blocks Railway, the Mac gets through (2026-12-28)
        "name": "House of Blues Houston",
        "auto_approve": True,  # eligible on venue health 2026-12-10
        "url": "https://houston.houseofblues.com/shows",
        "city": "Houston",
        "state": "TX",
        "wait_time": 5,
        # Added 2026-07-30: page only ever rendered 36 of ~100+ current events regardless of
        # scroll_count (1 through 20 all produced byte-identical output) — the rendered DOM
        # stops at a Chakra UI spinner (<div class="chakra-spinner">Loading...</div>), a React
        # infinite-scroll trigger. scrollTo(0, document.body.scrollHeight) overshoots that
        # element instead of scrolling it into view, so the IntersectionObserver watching it
        # never fires and the next batch never loads — same class of bug pagination_sentinel
        # was built for (see Secret Group). scroll_count still controls how many times the
        # sentinel gets scrolled into view as it moves down the page with each new batch.
        "scroll_count": 12,
        "pagination_sentinel": ".chakra-spinner",
        "venue_instruction": "Extract all events. For each event, populate the 'location' field with the specific room: 'Music Hall', 'The Bronze Peacock', or 'Foundation Room'. If no room is specified, use 'Music Hall'.",
        # Confirmed 2026-09-24: this site has no per-event detail pages, so since the 08-14
        # ticket/event URL prompt split, event_url always comes back as the generic /shows
        # listing — same class as Punch Line's event_url. That one non-unique value (shared
        # across 88 rows / 74 dates) let save_to_database's cross-field URL-match query match
        # the wrong row via LIMIT 1 and abandon the real ticket_url match, and let
        # detect_url_date_conflicts() cross-link unrelated shows sharing it on different dates
        # — together responsible for ~85% of this venue's possible_duplicate backlog. Nulling
        # it forces dedup onto ticket_url (Ticketmaster, confirmed unique per event — no shared
        # ticket_url across >1 start_date found).
        # Unified matching: link trust per field (key | evidence | ignore | drop).
        "link_trust": {"event_url": "drop"},
    },
    "smart_financial": {
        "name": "Smart Financial Centre",
        "url": "https://us.atgtickets.com/venues/smart-financial-centre/whats-on/us/concert/",
        "venue_url": "https://smartfinancialcentre.com/events",
        "city": "Sugar Land",
        "state": "TX",
        "wait_time": 6,
        "scroll_count": 3,
        # Added 2026-07-31 after Billy Strings (a real, still-listed show) got wrongly
        # confirmed canceled: the concert-only URL is genre-filtered server-side via the URL
        # path itself (no combined "all genres" view exists -- the bare /us/ path is just a
        # category-selector landing page), and within that one genre the listing itself is
        # paginated ("currentPage":1,"totalPages":2 in the page's own embedded data) with a
        # real MUI pagination link we never followed. Both gaps let real upcoming shows fall
        # outside what we ever saw, so check_canceled_events treated them as gone.
        "paginated": True,
        "next_page_selector": 'a[aria-label="Go to next page"]',
        "urls": [
            "https://us.atgtickets.com/venues/smart-financial-centre/whats-on/us/concert/",
            "https://us.atgtickets.com/venues/smart-financial-centre/whats-on/us/comedy/",
            "https://us.atgtickets.com/venues/smart-financial-centre/whats-on/us/dance/",
            "https://us.atgtickets.com/venues/smart-financial-centre/whats-on/us/events/",
            "https://us.atgtickets.com/venues/smart-financial-centre/whats-on/us/family/",
            "https://us.atgtickets.com/venues/smart-financial-centre/whats-on/us/talk/",
        ],
        # A single late-night show (e.g. Jill Scott, 7:30pm CDT) gets displayed by ATG as a
        # date range ("Sun, Aug 30 - Mon, Aug 31") because it technically runs past midnight --
        # confirmed via the page's own JSON-LD, which shows one performance, not two. Without
        # this flag, expand_multi_night_events() treats that range as a genuine multi-night
        # residency and splits it into two duplicate calendar rows.
        "allows_multi_day": True,
    },
    "bayou_music_center": {
        "schedule_group": "local",  # Vercel blocks Railway, the Mac gets through (2026-12-28)
        # Live Nation site: JSON-LD has every show with its time and Ticketmaster link (2026-12-24).
        "jsonld_events": True,
        "jsonld_url_field": "ticket_url",
        "name": "Bayou Music Center",
        "auto_approve": True,  # eligible on venue health 2026-12-15
        "url": "https://www.bayoumusiccenter.com/shows",
        "city": "Houston",
        "state": "TX",
        "wait_time": 8,
        "scroll_count": 5
    },
    "improv_tx": {
        "auto_approve": True,  # eligible on venue health 2026-11-17
        "name": "Improv Houston",
        "url": "https://improvtx.com/calendar/houston/-/",
        "venue_url": "https://improvtx.com/houston/calendar/",
        "city": "Houston",
        "state": "TX",
        "wait_time": 5,
        "scroll_count": 1,
        "paginated": True,
        "next_page_selector": "#moreshowsbtn",
        # Added 2026-07-31: /houston/event/<slug>/<digits>/ links carry a trailing numeric
        # segment that looks like a per-event ID but isn't one — confirmed by diffing two
        # "different" IDs' HTML (only the ID echoed back differed) and by a bogus ID still
        # resolving. Stripped so the same show's link is stable across re-scrapes; doesn't
        # touch /houston/comic/<name>/ profile pages (no trailing digits to match).
        "strip_end_url": r'\d+/$',
    },
    "riot_comedy": {
        "name": "The Riot Comedy Club",
        "url": "https://www.theriothtx.com/calendar",
        "city": "Houston",
        "state": "TX",
        "wait_time": 6,
        "scroll_count": 5,
        # Confirmed 2026-09-23: nightly Showcase + Open Mic (or Late Showcase) at different
        # times with near-identical titles — same false-positive class as Secret Group (ce1dcdf).
        "dupe_check_start_time": True,
        "multi_show": True,
        # One link per show night, never reused across dates (2026-12-31); ticket_url is the same link.
        "link_trust": {"event_url": "key"},
    },
    "axelrad": {
        "auto_approve": True,  # eligible on venue health 2026-11-17
        "name": "Axelrad Beer Garden",
        "url": "https://www.axelradhouston.com/music",
        "city": "Houston",
        "state": "TX",
        "wait_time": 5,
        "scroll_count": 3,
        "venue_instruction": "Extract all upcoming concerts from the 'Upcoming Events' section. Each event follows this exact pattern: first a date like '5.9.26', then a time like '8pm doors' or '6pm doors 7pm music', then the artist name, then the stage/location. Use the doors time as doors_time in HH:MM 24hr format. If a music start time is also listed, use that as start_time. The location is 'The Attic' or 'Main Stage'."    },
    "warehouse_live": {
        "name": "Warehouse Live Midtown",
        "url": "https://warehouselivemidtown.com/calendar/",
        "city": "Houston",
        "state": "TX",
        "wait_time": 5,
        "scroll_count": 3,
        "seetickets": True,
        "schedule_group": "local",  # Cloudflare blocks Railway; scraped from a Mac (see LOCAL_GROUP)
    },
    "toyota_center": {
        "name": "Toyota Center",
        "url": "https://www.toyotacenter.com/events",
        "city": "Houston",
        "state": "TX",
        "wait_time": 5,
        "scroll_count": 3,
        "load_more_id": "loadMoreEvents"
        # unreliable_urls removed 2026-08-16: the site's per-event URL slugs (e.g.
        # /events/detail/grupo-duelo) are unique despite the generic anchor text, and the
        # inline-links fix now surfaces them correctly instead of relying on positional
        # anchor-text pairing.
    },
    "nrg_park": {
        "auto_approve": True,  # eligible on venue health 2026-11-17
        # Renamed 2026-10-01: NRG's naming-rights deal lapsed and the complex reverted to its
        # earlier Reliant branding — confirmed live, not a rumor: nrgpark.com's own event pages
        # already redirect to reliantpark.com, and the old site is being kept up only as a
        # redirect shim. "NRG Park" kept in aliases since in-flight sources (the city ICS
        # calendar, old cached links) will keep using the old name for a while.
        "name": "Reliant Park",
        "url": "https://www.reliantpark.com/events-tickets/",
        "city": "Houston",
        "state": "TX",
        "wait_time": 5,
        "scroll_count": 3,
        "allows_multi_day": True,
        "aliases": ["NRG Park"],
        # Distinct buildings within the complex, not alternate names for the complex itself —
        # the city ICS calendar's per-event venue (derived from the ICS LOCATION field, see
        # scrape_google_ics) reports the specific building, not "Reliant Park"/"NRG Park", so
        # without this the ICS skip-filter's alias check never recognizes them as already
        # covered by this venue and inserts them as untracked separate "venues" (confirmed:
        # this is exactly how 6 Texans-game/Karol-G rows ended up live-duplicated under "NRG
        # Stadium"/"NRG Center" before this fix). Both eras listed since the ICS feed's own
        # LOCATION text hasn't caught up to the Reliant rename yet.
        "sub_venues": ["Reliant Center", "Reliant Stadium", "Reliant Arena",
                       "NRG Stadium", "NRG Center", "NRG Arena", "NRG Astrodome"],
    },
    "houcalendar": {
        "name": "Houston Cultural Events Calendar",
        # Page scrape since 2026-12-16: the Google copy of its iCal feed froze on 2026-11-24 and the
        # site's own feed is behind a Cloudflare challenge. 12 per page; 18 pages ran to July (2026-12-16).
        "url": "https://www.houcalendar.com/events/list/?hide_subsequent_recurrences=1",
        "city": "Houston",
        "state": "TX",
        "aggregator": True,
        "auto_approve": False,  # held: multi-venue listings, new venues need review
        "prompt_tier": "aggregator",
        "keep_header_tags": True,
        "wait_time": 6,
        "paginated": True,
        "next_page_selector": "a.tribe-events-c-nav__next",
        "max_pages": 15,
    },
    "houston_city_calendar": {
        "name": "City of Houston",
        "ical_url": "https://outlook.office365.com/owa/calendar/378a27e8d0ee477ebd4c9db5ce3a600f@houstontx.gov/9d0692828d624e8bb74ce935644940f417387657915531835411/calendar.ics",
        "city": "Houston",
        "state": "TX",
        "scraper": "google_ics",
        "duplicate_threshold": 0.7,
    },
    "big_easy": {
        "name": "The Big Easy Social and Pleasure Club",
        "url": "https://www.thebigeasyblues.com/the-big-easy-music-calendar/",
        "city": "Houston",
        "state": "TX",
        "venue_instruction": "Extract all live music events. This is a blues and roots music venue.",
    },
    "punchline_htx": {
        "schedule_group": "local",  # Vercel blocks Railway, the Mac gets through (2026-12-28)
        "name": "Punch Line Houston",
        "auto_approve": True,  # eligible on venue health 2026-12-15
        "url": "https://www.punchlinehtx.com/shows",
        "city": "Houston",
        "state": "TX",
        "event_type": "comedy",
        "venue_instruction": "Extract all comedy shows. This is a comedy club.",
        "scroll_count": 8,
        # Same Live Nation infinite scroll as House of Blues: without it the Mac reads 36 of ~120 shows (2026-12-29).
        "pagination_sentinel": ".chakra-spinner",
        # Added 2026-08-19: event_url is always the same generic /shows listing page (never
        # per-event) — same class of bug as Miller Outdoor Theatre's ticket_url, and it made
        # detect_url_date_conflicts() flag nearly every event here as a date-drift duplicate
        # of whichever row had the lowest id. ticket_url is the reliable per-event field
        # (event_url: drop, in link_trust below).
        # Confirmed 2026-08-19 via the dupe_use_start_date verification procedure (CLAUDE.md):
        # ticket_url is unique per occurrence, no case of a reused link across different shows.
        # Unified matching: link trust per field (key | evidence | ignore | drop).
        "link_trust": {"ticket_url": "key", "event_url": "drop"},
        "dupe_use_start_date": False,
        # Confirmed 2026-09-23: same headliner often runs an early + late set (or two different
        # headliners) on one night — same false-positive class as Secret Group (ce1dcdf).
        "dupe_check_start_time": True,
        "multi_show": True,
    },
    "shady_acres": {
        "name": "Shady Acres Saloon",
        # auto_approve off 2026-12-24: the month grid's bare day numbers gave 31 phantom rows.
        # Formidable cells carry data-date; marked text dated every show right in 3/3 runs (2026-12-26).
        "date_marks": True,
        "url": "https://shadyacressaloon.com/events/",
        "city": "Houston",
        "state": "TX",
        "wait_time": 5,
        "paginated": True,
        "next_page_selector": "a.frmcal-next",
        "max_pages": 3,
    },
    "mucky_duck": {
        "name": "McGonigel's Mucky Duck",
        "auto_approve": True,  # eligible on venue health 2026-12-15
        "url": "https://www.mcgonigels.com/",
        "city": "Houston",
        "state": "TX",
        "wait_time": 6,
        "scroll_count": 5,
        # Confirmed 2026-09-23: runs a distinct Early Show (~18:00) and Late Show (~20:30) most
        # nights with different artists — the exact false-positive class dupe_check_start_time
        # (ce1dcdf) was built for; already the canonical example in CLAUDE.md's ML notes.
        "dupe_check_start_time": True,
        "multi_show": True,
        # Each /shows/ page is one show; date moves reuse it (verified 2026-12-26).
        "link_trust": {"event_url": "key"},
    },
    "secret_group": {
        "name": "The Secret Group",
        "url": "https://www.thesecretgrouphtx.com/",
        "city": "Houston",
        "state": "TX",
        "wait_time": 5,
        "scroll_count": 12,
        "pagination_sentinel": ".paginationControls",
        # Confirmed 2026-08-17 via the dupe_use_start_date verification procedure (CLAUDE.md):
        # ticket_url is unique per occurrence, every shared-URL case found was the date-drift
        # signature (same name, wrong date), never a reused link across different shows.
        # Unified matching: link trust per field (key | evidence | ignore | drop).
        "link_trust": {"ticket_url": "key"},
        # The full prompt left ticket_url blank on 54/125 events (prompt_lab 2026-12-05); scoring fills it on all.
        "prompt_tier": "scoring",
        "dupe_use_start_date": False,
        # This venue runs multiple distinct showtimes nightly (Comedy Showcase 7/9/11pm, Joe
        # List 7PM/9PM) with near-identical titles — safe to treat a differing start_time as
        # proof of separate events here, unlike most venues.
        "dupe_check_start_time": True,
        "multi_show": True,
    },
    "hotel_lucine": {
        # Cloudflare challenges Railway and the Mac (2026-12-28): candidate for a manual pass in Chrome.
        "auto_approve": True,  # eligible on venue health 2026-11-17
        "name": "Hotel Lucine",
        "url": "https://www.hotellucine.com/events-calendar/list",
        "city": "Galveston",
        "state": "TX",
        "wait_time": 5,
        "scroll_count": 3,
    },
    "echoes_htx": {
        "name": "Echoes",
        "aliases": ["Echoes HTX"],
        "url": "https://www.echoeshtx.com/",
        "city": "Houston",
        "state": "TX",
        "wait_time": 5,
        # The events widget (Wix) loaded late or not at all on Railway: 645 chars, no events (2026-12-08..12).
        "wait_for": "a[href*='/event-details/']",
        "scroll_count": 3,
        "schedule_group": "afternoon",
        "auto_approve": True,
    },
    "club_at_rudz": {
        "name": "The Club at Rudz",
        "aliases": ["Club at Rudz"],
        # Comedy upstairs at Rudyard's (replaced The Riot there); its own site only links to this Eventbrite page.
        "url": "https://www.eventbrite.com/o/121606546526",
        "venue_url": "https://www.theclubatrudz.com/",
        "city": "Houston",
        "state": "TX",
        "wait_time": 6,
        "scroll_count": 6,  # infinite scroll: 12 events per load (28 upcoming on 2026-12-31)
        "trim_hidden_text": True,  # also opens a desktop-size window; at 800x600 Eventbrite never loads past 12
        "event_type": "comedy",
        "dupe_check_start_time": True,  # early and late shows, like The Riot
        "multi_show": True,
    },
    "mood_room": {
        "name": "The Mood Room",
        "url": "https://www.themoodroomhouston.com/events",  # Squarespace; posts events close to the date
        "venue_url": "https://www.themoodroomhouston.com/",
        "city": "Houston",
        "state": "TX",
        "wait_time": 5,
        "schedule_group": "afternoon",
        "auto_approve": True,
    },
    "scout_bar": {
        "auto_approve": True,  # eligible on venue health 2026-11-17
        "name": "Scout Bar",
        "schedule_group": "local",  # Cloudflare blocks Railway; scraped from a Mac (see LOCAL_GROUP)
        "url": "https://scoutbar.com/calendar/",
        "city": "Houston",
        "state": "TX",
        "wait_time": 5,
        "scroll_count": 3,
        "seetickets": True,
    },
    "armadillo_palace": {
        "auto_approve": True,  # eligible on venue health 2026-11-17
        "name": "Goode Company Armadillo Palace",
        "aliases": ["Armadillo Palace"],
        "url": "https://thearmadillopalace.com/live-music/",
        "city": "Houston",
        "state": "TX",
        "wait_time": 5,
        "scroll_count": 3,
    },
    "moth": {
        "auto_approve": True,  # eligible on venue health 2026-11-17
        "name": "MOTH Presents",
        "aliases": ["Moth", "Moth HTX"],
        "url": "https://www.mothpresents.com/tickets",
        "city": "Houston",
        "state": "TX",
        "wait_time": 5,
        "scroll_count": 3,
    },
    "numbers": {
        "auto_approve": True,  # eligible on venue health 2026-11-17
        "name": "Numbers",
        "aliases": ["Numbers Nightclub"],
        "url": "https://numbersnightclub.com/events/month/",
        "city": "Houston",
        "state": "TX",
        "wait_time": 5,
        "paginated": True,
        "next_page_selector": "a.tribe-events-c-nav__next",
        "max_pages": 3,
    },
    "miller_outdoor": {
        "name": "Miller Outdoor Theatre",
        "url": "https://www.milleroutdoortheatre.com/performance-list/",
        "city": "Houston",
        "state": "TX",
        "wait_time": 5,
        "scroll_count": 3,
        # Added 2026-08-16: ticket_url is always the same generic ticketing-portal page
        # (never per-event) — event_url is the real per-show link. Left non-null, the shared
        # value made detect_url_date_conflicts() flag nearly every event on this venue as a
        # date-drift duplicate of whichever row had the lowest id.
        # Unified matching: link trust per field (key | evidence | ignore | drop).
        "link_trust": {"ticket_url": "drop"},
    },
    "docs_jazz": {
        "name": "Doc's Jazz Club",
        "aliases": ["Doc's"],
        "url": "https://tickets.docshouston.com/",
        "city": "Houston",
        "state": "TX",
        "wait_time": 5,
        "scroll_count": 3,
        # Updated 2026-08-07: the LLM's domain-based ticket/event rule (both links live on
        # tickets.docshouston.com, same domain as this venue's own url) now reliably puts the
        # good numeric /shows/<id>/<date> link in event_url and leaves ticket_url null, so no
        # longer nulling event_url here.
        # /r/<slug> links are series pages shared across dates (the site's own JSON-LD uses them).
        "link_ignore_patterns": [r"/r/"],
        # Many nights run a 7:00 and a 9:30 show (confirmed 2026-11-02 via JSON-LD).
        "dupe_check_start_time": True,
        "multi_show": True,
    },
    "arena_theatre": {
        "name": "Arena Theatre",
        "url": "https://arenahouston.com/",
        "city": "Houston",
        "state": "TX",
        "wait_time": 5,
        "scroll_count": 3,
        "prompt_tier": "minimal",  # dates only in link codes; see CLAUDE.md Arena resolution
    },
    "dosey_doe": {
        "name": "Dosey Doe - The Big Barn",
        "aliases": ["Dosey Doe"],
        "url": "https://www.doseydoetickets.com",
        # /shows/N is one page per show (2026-12-08: a replaced show got a new number).
        "link_trust": {"event_url": "key"},
        "city": "The Woodlands",
        "state": "TX",
        "wait_time": 5,
        "scroll_count": 3,
    },
    "den_comedy": {
        "name": "The Den Comedy Club",
        "auto_approve": True,  # eligible on venue health 2026-12-15
        # Inside Wolfsmiths; tickets are Shopify store items, one per show (Squarespace /tickets
        # 404s since the store moved, 2026-11).
        "url": "https://thedencomedyclub.com/collections/tickets",
        "venue_url": "https://www.thedencomedyclub.com/",
        "city": "Houston",
        "state": "TX",
        "wait_time": 5,
    },
    "wolfsmiths": {
        "name": "Wolfsmiths",
        "aliases": ["Wolfsmiths Heights", "Wolfsmith's"],
        # The events page is only an embedded Google Calendar; read its public feed.
        "ical_url": "https://calendar.google.com/calendar/ical/c_0f6ed4ac980ff4bde6bcc3573fd74f6505223120d7012348bc442a6b037ae444%40group.calendar.google.com/public/basic.ics",
        "ics_single_venue": True,
        # Weekly repeats would otherwise run a full year out.
        "days_out": 60,
        "url": "https://wolfsmithsheights.com/pages/events",
        "venue_url": "https://wolfsmithsheights.com/",
        "city": "Houston",
        "state": "TX",
    },
    "under_the_volcano": {
        "name": "Under the Volcano",
        "auto_approve": True,  # eligible on venue health 2026-12-10
        "url": "https://www.underthevolcanohouston.com/live-music/",
        "venue_url": "https://www.underthevolcanohouston.com/",
        "city": "Houston",
        "state": "TX",
        "wait_time": 5,
        # Links are band pages (YouTube, Discogs), not per-show links.
        "link_trust": {"ticket_url": "drop", "event_url": "drop"},
    },
    "avant_garden": {
        "name": "AvantGarden",
        "aliases": ["Avant Garden"],
        # List view; the month view truncates names.
        "url": "https://www.avantgardenhouston.com/events/search/",
        "venue_url": "https://www.avantgardenhouston.com/",
        "city": "Houston",
        "state": "TX",
        "wait_time": 5,
        "paginated": True,
        "next_page_selector": 'a[aria-label="Next"]',
        "max_pages": 8,
    },
    "green_oaks_tavern": {
        "name": "Green Oaks Tavern",
        "auto_approve": True,  # eligible on venue health 2026-12-15
        # The calendar page is only an embedded Google Calendar; read its public feed.
        "ical_url": "https://calendar.google.com/calendar/ical/greenoakstavern%40gmail.com/public/basic.ics",
        "ics_single_venue": True,
        "days_out": 60,
        "url": "https://greenoakstavern.com/calendar/",
        "venue_url": "https://greenoakstavern.com/",
        "city": "Humble",
        "state": "TX",
    },
    "super_happy_fun_land": {
        "name": "Super Happy Fun Land",
        "auto_approve": True,  # eligible on venue health 2026-12-15
        # The site's calendar is only an embedded Google Calendar; read its public feed.
        "ical_url": "https://calendar.google.com/calendar/ical/a1ob6eg4vrp1tgvqbbbsq225q4%40group.calendar.google.com/public/basic.ics",
        "ics_single_venue": True,
        "days_out": 60,
        "url": "https://superhappyfunland.com/",
        "city": "Houston",
        "state": "TX",
    },
    "emmits_place": {
        "name": "Emmit's Place",
        "auto_approve": True,  # eligible on venue health 2026-12-15
        "url": "https://emmitsplace.com/event-calendar-for-emmits-place/",
        "venue_url": "https://emmitsplace.com/",
        "city": "Houston",
        "state": "TX",
        "wait_time": 5,
    },
    "main_street_crossing": {
        # JSON-LD has every show with its time (2026-12-24); its links are artist pages shared across
        # nights, so they stay evidence, not keys.
        "jsonld_events": True,
        "name": "Main Street Crossing",
        "url": "https://mainstreetcrossing.com/buy-tickets/",
        "venue_url": "https://mainstreetcrossing.com/",
        # The page also sells a few shows at other venues (named in the title); reject those in review.
        # Show names link to the artist's own site; Buy Tickets (ticket_url) is the venue's page.
        "link_trust": {"event_url": "drop"},
        "city": "Tomball",
        "state": "TX",
        "wait_time": 5,
    },
    "old_quarter": {
        "name": "Old Quarter Acoustic Cafe",
        "auto_approve": True,  # eligible on venue health 2026-12-10
        "url": "https://www.prekindle.com/events/oldquarteracousticcafe",
        "venue_url": "http://www.oldquarteracousticcafe.com",
        "city": "Galveston",
        "state": "TX",
        "wait_time": 5,
    },
    "the_end": {
        # JSON-LD has every show with its time, show page and FlikTix link (2026-12-24).
        "jsonld_events": True,
        "name": "The End",
        "auto_approve": True,  # eligible on venue health 2026-12-15
        "aliases": ["The End HTX"],
        "url": "https://theendhtx.com/shows/",
        "venue_url": "https://theendhtx.com/",
        "city": "Houston",
        "state": "TX",
        "wait_time": 5,
    },
    "bohemeos": {
        "name": "Bohemeo's",
        "auto_approve": True,  # eligible on venue health 2026-12-15
        "aliases": ["Bohemeos"],
        # The list page's text loses event titles (the LLM invented names); its iCal feed has them.
        "ical_url": "https://bohemeos.com/?post_type=tribe_events&ical=1&eventDisplay=list",
        "ics_single_venue": True,
        "url": "https://bohemeos.com/?post_type=tribe_events",
        "venue_url": "https://bohemeos.com/",
        "city": "Houston",
        "state": "TX",
    },
    "discovery_green": {
        "name": "Discovery Green",
        # Music category only; the full calendar is mostly family, fitness and markets.
        "url": "https://www.discoverygreen.com/events/?f=month",
        "venue_url": "https://www.discoverygreen.com/",
        "city": "Houston",
        "state": "TX",
        "wait_time": 5,
    },
    "notsuoh": {
        "name": "Notsuoh",
        "auto_approve": False,  # held 2026-12-10: event types misread (non-shows came in as music)
        "url": "https://www.notsuoh.com/events",
        "venue_url": "https://www.notsuoh.com/",
        "city": "Houston",
        "state": "TX",
        "wait_time": 5,
    },
    "cactus_music": {
        "name": "Cactus Music",
        "url": "https://www.cactusmusictx.com/events",
        "venue_url": "https://www.cactusmusictx.com/",
        "city": "Houston",
        "state": "TX",
        "wait_time": 5,
    },
    "kojak_cafe": {
        "schedule_group": "local",  # Cloudflare blocks Railway, the Mac gets through (2026-12-28)
        "name": "Kojak Cafe",
        "url": "https://www.kojakcafe.com/events",
        "venue_url": "https://www.kojakcafe.com/",
        "city": "Houston",
        "state": "TX",
        "wait_time": 5,
    },
    "ductwork": {
        "name": "Ductwork Houston",
        "aliases": ["Ductwork"],
        "url": "https://ductworkhouston.com/events",
        # Upcoming list loads 20 at a time; its trigger is the last section's (the first is "This week").
        "pagination_sentinel": "main section:last-of-type div.h-24.absolute",
        "scroll_count": 4,
        "venue_url": "https://ductworkhouston.com/events",
        "city": "Houston",
        "state": "TX",
        "wait_time": 5,
    },
    "bfe_rock_club": {
        "name": "BFE Rock Club",
        "url": "https://bferockclub.com/shows",
        "venue_url": "https://bferockclub.com/",
        "city": "Houston",
        "state": "TX",
        "wait_time": 5,
        "politeness": {"crawl_delay": 10},
    },
    "texas_rodeo_saloon": {
        "name": "Texas Rodeo Saloon",
        # Ticket Tailor box office: every show the site lists, with times and per-show links.
        "url": "https://www.tickettailor.com/events/texasrodeosaloon1",
        "venue_url": "https://texasrodeosaloon.com/",
        "schedule_group": "local",  # Cloudflare blocks Railway; scraped from a Mac (see LOCAL_GROUP)
        "city": "Katy",
        "state": "TX",
        "wait_time": 5,
    },
    "jackies_kemah": {
        "name": "Jackie's Bar & Grill",
        "url": "https://jackiesbarandgrill.com/kemah-jackie-s-bar-and-grill-events",
        "venue_url": "https://jackiesbarandgrill.com/",
        "city": "Kemah",
        "state": "TX",
        "wait_time": 5,
    },
    "nine_pm": {
        "name": "9PM Music Venue",
        "auto_approve": True,  # eligible on venue health 2026-12-10
        "aliases": ["9PM Presents"],
        "url": "https://www.9pmpresents.com",
        "city": "Houston",
        "state": "TX",
        "wait_time": 5,
    },
    # --- Austin venues (onboarding in progress) ---
    "antones_austin": {
        "name": "Antone's Nightclub",
        # The homepage lists every show, 20 a page; /calendar/ loads one month at a time by AJAX.
        "url": "https://antonesnightclub.com/",
        "venue_url": "https://antonesnightclub.com/calendar/",
        "city": "Austin",
        "state": "TX",
        "wait_time": 5,
        "paginated": True,
        "next_page_selector": "a.next.page-numbers",
        "max_pages": 5,
        "politeness": {"crawl_delay": 3, "daily_page_budget": 15},
    },
    "emos_austin": {
        "schedule_group": "local",  # Vercel blocks Railway, the Mac gets through (2026-12-28)
        "name": "Emo's Austin",
        "url": "https://emosaustin.com/shows/",
        "city": "Austin",
        "state": "TX",
        "wait_time": 5,
    },
    "stubbs_austin": {
        "schedule_group": "local",  # Vercel blocks Railway, the Mac gets through (2026-12-28)
        # Live Nation site: JSON-LD has every show with its time and Ticketmaster link (2026-12-24).
        "jsonld_events": True,
        "jsonld_url_field": "ticket_url",
        "name": "Stubb's Bar-B-Q",
        "auto_approve": True,  # eligible on venue health 2026-12-15
        "url": "https://stubbsaustin.com/concert-calendar/",
        "city": "Austin",
        "state": "TX",
        "wait_time": 5,
    },
    "acl_live": {
        "name": "ACL Live at The Moody Theater",
        "url": "https://acllive.com/events/",
        "city": "Austin",
        "state": "TX",
        "wait_time": 5,
    },
    "moody_center": {
        "name": "Moody Center",
        "url": "https://www.moodycenteratx.com/events",
        "city": "Austin",
        "state": "TX",
        "wait_time": 5,
    },
    "mohawk_austin": {
        "name": "The Mohawk",
        "url": "https://mohawkaustin.com/",
        "city": "Austin",
        "state": "TX",
        "wait_time": 5,
    },
    "continental_club_austin": {
        "name": "Continental Club Austin",
        "url": "https://continentalclub.com/austin",
        "city": "Austin",
        "state": "TX",
        "timely_calendar_id": "54714987",
        # Timely tags this room with Houston's name; matching and cancellation go by venue name.
        "timely_venue_names": {"The Continental Club": "Continental Club Austin"},
        # Residencies run to 2028.
        "days_out": 60,
    },
    "cactus_cafe": {
        "name": "Cactus Cafe",
        "url": "https://universityunions.utexas.edu/cactus-cafe",
        "city": "Austin",
        "state": "TX",
        "wait_time": 5,
    },
    "hotel_vegas": {
        # Cloudflare challenges Railway and the Mac (2026-12-28): candidate for a manual pass in Chrome.
        "name": "Hotel Vegas",
        "url": "https://texashotelvegas.com/calendar/",
        "city": "Austin",
        "state": "TX",
        "wait_time": 5,
    },
    "come_and_take_it_live": {
        "name": "Come and Take It Live",
        "url": "https://www.comeandtakeitproductions.com/calendar",
        "city": "Austin",
        "state": "TX",
        "wait_time": 5,
    },
    "scoot_inn_austin": {
        "schedule_group": "local",  # Vercel blocks Railway, the Mac gets through (2026-12-28)
        # Live Nation site: JSON-LD has every show with its time and Ticketmaster link (2026-12-24).
        "jsonld_events": True,
        "jsonld_url_field": "ticket_url",
        "name": "Historic Scoot Inn",
        "url": "https://scootinnaustin.com/shows/",
        "city": "Austin",
        "state": "TX",
        "wait_time": 5,
    },
    "vulcan_gas_company": {
        "name": "Vulcan Gas Company",
        "url": "https://vulcanatx.com/",
        "city": "Austin",
        "state": "TX",
        "wait_time": 5,
    },
    "white_horse_austin": {
        "name": "White Horse",
        "url": "https://thewhitehorseaustin.com/calendar-1",
        "city": "Austin",
        "state": "TX",
        "wait_time": 8,
        # eventscalendar.co widget, one day of a week strip at a time; the nightly "$5 Cover" listing is a house notice.
        "eventscalendar_widget": {"weeks": 8, "skip_titles": [r"^\$\d+ cover$"]},
    },
    "broken_spoke": {
        "name": "Broken Spoke",
        "url": "https://www.brokenspokeaustintx.net/events-calendar",
        "city": "Austin",
        "state": "TX",
        "wait_time": 5,
        # The calendar has no show links; the only one is a promo block's band site, copied onto that band's rows.
        "link_trust": {"ticket_url": "drop", "event_url": "drop"},
    },
    "saxon_pub": {
        "name": "Saxon Pub",
        "url": "https://thesaxonpub.com/events/month/",
        "venue_url": "https://thesaxonpub.com/events/",
        "city": "Austin",
        "state": "TX",
        "wait_time": 5,
        # The month view's JSON-LD matched its grid exactly (2026-12-27); the LLM read added
        # untimed copies of timed shows. The page read (same month URLs) is the fallback.
        "jsonld_events": True,
        "jsonld_month_pages": True,
        "month_url": "https://thesaxonpub.com/events/month/{year}-{month:02d}/",
        "months": 3,
        # Some runs got the month grid without its events (~4K chars a page vs ~37K, 2026-12-09/11).
        "wait_for": "a.tribe-events-calendar-month__calendar-event-title-link",
    },
    "cboys": {
        "name": "C-Boy's Heart & Soul",
        "url": "https://www.cboys.com/calendar",
        "city": "Austin",
        "state": "TX",
        "timely_calendar_id": "54714969",
    },
    "cheer_up_charlies": {
        "name": "Cheer Up Charlie's",
        # /events/ isn't kept up; shows are in the homepage's TuneHatch widget, which the LLM
        # misaligns (titles shifted a date, 2 of 3 runs, 2026-12-28). TuneHatch API reader parked until a second venue uses it.
        "inactive": "Open, but /events/ isn't kept up and the homepage's TuneHatch widget isn't readable yet",
        "url": "https://cheerupcharlies.com/events/",
        "city": "Austin",
        "state": "TX",
        "wait_time": 5,
        "politeness": {"crawl_delay": 10},
    },
    "cap_city_comedy": {
        "auto_approve": True,  # JSON-LD read, 2026-12-24
        "name": "Cap City Comedy Club",
        "url": "https://www.capcitycomedy.com/calendar",
        # Seat Engine's JSON-LD lists every upcoming show with its /shows/ link (2026-12-24);
        # month pages below are the fallback when it's stale.
        "jsonld_events": True,
        "jsonld_url_field": "ticket_url",
        "jsonld_title_prefixes": {"Special Event: ": None, "Cap City Presents: ": None,
                                  "The Red Room at Cap City: ": "The Red Room", "The Red Room: ": "The Red Room"},
        "link_trust": {"ticket_url": "key", "event_url": "ignore"},
        # The page text never names its month and its one month link is the next month's, so
        # the default page was dated a month late (2026-11/12). Fetch explicit months, labeled.
        "month_url": "https://www.capcitycomedy.com/calendar?month={month}&year={year}",
        "months": 2,
        "city": "Austin",
        "state": "TX",
        "wait_time": 5,
        # Confirmed 2026-09-23: multiple distinct headliners/sets on the same night at
        # different times — same false-positive class as Secret Group (ce1dcdf).
        "dupe_check_start_time": True,
        "multi_show": True,
    },
    "velveeta_room": {
        "name": "The Velveeta Room",
        # Full show list, loaded on scroll (124 shows at 15 scrolls, 2026-12-28); the homepage shows ~6.
        "url": "https://www.thevelveetaroom.com/velv",
        "venue_url": "https://thevelveetaroom.com/",
        "city": "Austin",
        "state": "TX",
        "wait_time": 8,
        "scroll_count": 20,
    },
    "fallout_theater": {
        "name": "Fallout Theater",
        "auto_approve": True,  # eligible on venue health 2026-12-15
        "url": "https://falloutcomedy.com/comedy-shows/",
        "city": "Austin",
        "state": "TX",
        "wait_time": 5,
    },
    "esthers_follies": {
        "name": "Esther's Follies",
        # VBO box office plugin (the /events page embeds it): the NYE special plus the revue as one long run (single nights need a session).
        "url": "https://plugin.vbotickets.com/plugin/loadplugin?siteid=DC104661-12C5-4CD9-AEEA-2C1872FAB646&page=ListEvents&o=7876&PluginType=Embed",
        "venue_url": "https://esthersfollies.com/",
        "strip_link_params": ["s"],
        "city": "Austin",
        "state": "TX",
        "wait_time": 5,
    },
    "ballroom_29th_street": {
        "name": "29th Street Ballroom",
        "auto_approve": True,  # eligible on venue health 2026-12-15
        "aliases": ["Spider House Ballroom"],
        "url": "https://www.29thstreetballroom.com/upcoming",
        "city": "Austin",
        "state": "TX",
        "wait_time": 5,
    },
    "hole_in_the_wall": {
        "name": "Hole in the Wall",
        # The shows page embeds this Prekindle widget; the widget itself loads directly.
        "url": "https://www.prekindle.com/organizer-grid-widget-main/id/531433528849134007/",
        "venue_url": "https://www.theholeinthewallaustin.com/shows",
        "city": "Austin",
        "state": "TX",
        "wait_time": 5,
    },
    # --- DFW venues (onboarding in progress, 2026-12-29) ---
    "granada_theater": {
        "name": "Granada Theater",
        # Prekindle widget, as Hole in the Wall; its JSON-LD has no times.
        "url": "https://www.prekindle.com/organizer-grid-widget-main/id/22562449555234986/",
        "venue_url": "https://www.granadatheater.com/calendar",
        "city": "Dallas",
        "state": "TX",
        "wait_time": 5,
    },
    "dans_silverleaf": {
        "name": "Dan's Silverleaf",
        "url": "https://www.prekindle.com/organizer-grid-widget-main/id/22815447475816867/",
        "venue_url": "https://danssilverleaf.com/",
        "city": "Denton",
        "state": "TX",
        "wait_time": 5,
    },
    "trees_dallas": {
        "name": "Trees",
        "url": "https://treesdallas.com/shows/",
        "city": "Dallas",
        "state": "TX",
        "wait_time": 5,
        "paginated": True,  # 10 shows a page, 3 pages (2026-12-29)
        "next_page_selector": ".nav-previous a",
    },
    "deep_ellum_art_co": {
        "name": "Deep Ellum Art Co.",
        "url": "https://www.deepellumart.co/shows",
        "city": "Dallas",
        "state": "TX",
        "wait_time": 5,
        # A hidden list of 2025 shows feeds the page's calendar; read as text, it made Haiku
        # date the visible upcoming list (no years) a year early (2026-12-29).
        "trim_hidden_text": True,
    },
    "sons_of_hermann": {
        "name": "Sons of Hermann Hall",
        "url": "https://www.sonsofhermannhall.com/",
        "city": "Dallas",
        "state": "TX",
        "wait_time": 10,  # a 6s load hung past the driver timeout (2026-12-29)
    },
    "free_man": {
        "name": "The Free Man",
        "url": "https://freemandallas.com/-live-music",
        "city": "Dallas",
        "state": "TX",
        "wait_time": 5,
    },
    "club_dada": {
        "name": "Club Dada",
        # SeeTickets list view; parse_seetickets_html reads only the calendar view.
        "url": "https://dadadallas.com/calendar/",
        "city": "Dallas",
        "state": "TX",
        "wait_time": 5,
    },
    "tulips_ftw": {
        "name": "Tulips FTW",
        "url": "https://tulipsftw.com/calendar/",
        "city": "Fort Worth",
        "state": "TX",
        "wait_time": 5,
    },
    "toyota_music_factory": {
        "name": "Toyota Music Factory",
        "url": "https://www.toyotamusicfactory.com/events",
        "city": "Irving",
        "state": "TX",
        "wait_time": 5,
        "load_more_id": "load-more-btn",
    },
    "billy_bobs": {
        "name": "Billy Bob's Texas",
        "url": "https://www.billybobstexas.com/events",
        "city": "Fort Worth",
        "state": "TX",
        "wait_time": 5,
        "load_more_id": "loadMoreEvents",
    },
    "bomb_factory": {
        "name": "The Bomb Factory",
        "url": "https://www.thebombfactory.com/events",
        "city": "Dallas",
        "state": "TX",
        "wait_time": 5,
    },
    "legacy_hall": {
        "name": "Legacy Hall",
        "url": "https://legacyfoodhall.com/events/?category=live-music",
        "city": "Plano",
        "state": "TX",
        "wait_time": 5,
    },
    "texas_live": {
        "name": "Texas Live!",
        "url": "https://www.texas-live.com/Events-and-Entertainment/Events",
        "city": "Arlington",
        "state": "TX",
        "wait_time": 5,
    },
    "lee_harveys": {
        "inactive": "held: Wix month grid misdated 9 of 9 shows (2026-12-29)",
        "name": "Lee Harvey's",
        # Wix month grid with bare day numbers: the 2026-12-29 dry run misdated 9 of 9 shows.
        # Hold until date_marks reads Wix's embedded event data (startDate per event).
        "url": "https://www.leeharveysdallas.com/",
        "city": "Dallas",
        "state": "TX",
        "wait_time": 6,
    },
    "addison_improv": {
        "name": "Improv Addison",
        "url": "https://improvtx.com/calendar/addison/-/",
        "venue_url": "https://improvtx.com/addison/calendar/",
        "city": "Addison",
        "state": "TX",
        "wait_time": 5,
        "scroll_count": 1,
        "paginated": True,
        "next_page_selector": "#moreshowsbtn",
        "strip_end_url": r'\d+/$',  # same non-unique trailing ID as improv_tx
    },
    "arlington_improv": {
        "name": "Improv Arlington",
        "url": "https://improvtx.com/calendar/arlington/-/",
        "venue_url": "https://improvtx.com/arlington/calendar/",
        "city": "Arlington",
        "state": "TX",
        "wait_time": 5,
        "scroll_count": 1,
        "paginated": True,
        "next_page_selector": "#moreshowsbtn",
        "strip_end_url": r'\d+/$',
    },
    "dallas_comedy_club": {
        "name": "Dallas Comedy Club",
        # Punchup listing on Vercel; trying Railway first (2026-12-29).
        "url": "https://dallascomedyclub.punchup.live/",
        "venue_url": "https://dallas-comedyclub.com/",
        "city": "Dallas",
        "state": "TX",
        "wait_time": 6,
        # "View More" adds ~12 shows a click; 8 clicks (~5 weeks) stays under the 100k text cap.
        "load_more_id": {"selector": "button.text-primary-blue.w-full", "wait": 3, "max": 8},
    },
    "longhorn_ballroom": {
        "name": "Longhorn Ballroom",
        # Showpoke embed on Vercel; trying Railway first (2026-12-29).
        "url": "https://www.showpoke.com/c/longhorn-ballroom-and-amphitheatre/embed",
        "venue_url": "https://www.longhornballroom.com/tickets",
        "city": "Dallas",
        "state": "TX",
        "wait_time": 6,
    },
    "casa_manana": {
        "name": "Casa Mañana",
        "url": "https://casamanana.org/events_category/tickets/",
        "city": "Fort Worth",
        "state": "TX",
        "wait_time": 5,
    },
    "bass_hall": {
        "name": "Bass Performance Hall",
        "url": "https://www.basshall.com/tickets-events/calendar/",
        "city": "Fort Worth",
        "state": "TX",
        "wait_time": 5,
    },
    "house_of_blues_dallas": {
        "schedule_group": "local",  # Vercel, as House of Blues Houston
        "name": "House of Blues Dallas",
        "url": "https://dallas.houseofblues.com/shows",
        "city": "Dallas",
        "state": "TX",
        "wait_time": 5,
        "scroll_count": 12,
        "pagination_sentinel": ".chakra-spinner",  # same infinite-scroll trigger as Houston
        "link_trust": {"event_url": "drop"},  # no per-show pages, as Houston
    },
    # Path 2: existing readers (2026-12-29)
    "hyenas_comedy": {
        "jsonld_events": True,
        "name": "Hyena's Comedy Night Club",
        # Shared calendar for Fort Worth, Dallas and Albuquerque (100 shows, ~6 weeks).
        "url": "https://calendar.hyenascomedynightclub.com/",
        "jsonld_locality": "Fort Worth",
        "jsonld_rooms": {"Red Room": "Red Room"},
        "jsonld_ignore_end": True,
        "venue_url": "https://www.hyenascomedynightclub.com/",
        "city": "Fort Worth",
        "state": "TX",
        "wait_time": 5,
        "event_type": "comedy",
    },
    "tannahills": {
        "jsonld_events": True,
        "jsonld_url_field": "ticket_url",
        "name": "Tannahill's Tavern & Music Hall",
        "url": "https://www.tannahills.com/events-calendar",
        "city": "Fort Worth",
        "state": "TX",
        "wait_time": 5,
    },
    "white_elephant": {
        "jsonld_events": True,  # page text is ~550 characters; the markup has the week's shows
        "name": "White Elephant Saloon",
        "event_type": "music",  # names-only typing read its singers as comedians
        "url": "https://www.whiteelephantsaloon.com/live-music",
        "city": "Fort Worth",
        "state": "TX",
        "wait_time": 5,
    },
    "stomping_ground": {
        "name": "Stomping Ground Comedy Theater",
        "ical_url": "https://stompinggroundcomedy.org/calendar/?ical=1",
        "ics_single_venue": True,
        "url": "https://stompinggroundcomedy.org/calendar/",
        "city": "Dallas",
        "state": "TX",
        "event_type": "comedy",
        "politeness": {"crawl_delay": 3},  # robots.txt Crawl-delay: 3
    },
    "ariat_arena": {
        "name": "Ariat Arena",
        "ical_url": "https://ariatarena.com/events/?ical=1",
        "ics_single_venue": True,
        "url": "https://ariatarena.com/events/",
        "city": "Fort Worth",
        "state": "TX",
    },
    "panther_island": {
        "name": "Panther Island Pavilion",
        "ical_url": "https://pantherislandpavilion.com/events/?ical=1",
        "ics_single_venue": True,
        "url": "https://pantherislandpavilion.com/events/",
        "city": "Fort Worth",
        "state": "TX",
    },
    "rhinestone_saloon": {
        "name": "Rhinestone Saloon",
        # Calendar page embeds this Google Calendar; TuneHatch holds only some shows.
        "ical_url": "https://calendar.google.com/calendar/ical/rhinestonecalendar%40gmail.com/public/basic.ics",
        "ics_single_venue": True,
        "days_out": 60,
        "url": "https://rhinestonesaloon.com/pages/calendar",
        "city": "Fort Worth",
        "state": "TX",
    },
    "attpac": {
        "inactive": "held out of DFW onboarding (2026-12-29): rooms only on production pages",
        "name": "AT&T Performing Arts Center",
        "url": "https://attpac.org/events/events-calendar",
        "city": "Dallas",
        "state": "TX",
        "wait_time": 6,
        # 20 performances a click; 4 clicks reach ~100 (about two months).
        "load_more_id": {"selector": "button.js-load-more", "wait": 6, "max": 4},
    },
    "eisemann_center": {
        "name": "Eisemann Center",
        "url": "https://www.eisemanncenter.com/events-tickets/eisemann-center-presents/",
        "city": "Richardson",
        "state": "TX",
        "wait_time": 5,
    },
    "dallas_symphony": {
        "name": "Meyerson Symphony Center",
        "aliases": ["Morton H. Meyerson Symphony Center", "Dallas Symphony Orchestra"],
        "url": "https://www.dallassymphony.org/concerts-and-events/calendar/",
        "month_url": "https://www.dallassymphony.org/concerts-and-events/calendar/?month={month_name}+{year}",
        "months": 4,  # the page shows one month
        "city": "Dallas",
        "state": "TX",
        "wait_time": 6,
        "politeness": {"crawl_delay": 10},  # robots.txt Crawl-delay: 10
    },
    "broadway_dallas": {
        "name": "Music Hall at Fair Park",
        "aliases": ["Broadway Dallas"],
        "url": "https://broadwaydallas.org/shows-events/",
        "month_url": "https://broadwaydallas.org/shows-events/?month={month:02d}&calendaryear={year}#shows",
        "months": 4,  # the page shows one month
        "city": "Dallas",
        "state": "TX",
        "wait_time": 5,
    },
    "dallas_opera": {
        "name": "Winspear Opera House",
        "aliases": ["The Dallas Opera"],
        "url": "https://dallasopera.org/2627-season/",
        "city": "Dallas",
        "state": "TX",
        "wait_time": 5,
    },
    "irving_arts_center": {
        "name": "Irving Arts Center",
        "url": "https://www.irvingartscenter.com/",
        "city": "Irving",
        "state": "TX",
        "wait_time": 5,
    },
}
politeness.configure(VENUES)

def get_content_hash(content):
    """Generate SHA256 hash of scraped content"""
    import hashlib
    return hashlib.sha256(content.encode('utf-8')).hexdigest()

def get_stored_hash(venue_key):
    """Get the stored hash for a venue from venue_cache"""
    conn = get_db_connection()
    c = conn.cursor()
    ph = '%s' if DATABASE_URL else '?'
    c.execute(f'SELECT content_hash FROM venue_cache WHERE venue_key = {ph}', (venue_key,))
    row = c.fetchone()
    conn.close()
    return row[0] if row else None

CAPTURES_KEPT = 3


def capture_page_if_requested(venue_key, page_text, html):
    """One-shot page capture: a row in page_capture_requests (see page_capture.py) saves this
    fetch's text and gzipped HTML to page_captures, then the request is cleared."""
    if not DATABASE_URL:
        return
    import gzip
    import psycopg2
    try:
        conn = get_db_connection()
        c = conn.cursor()
        c.execute("CREATE TABLE IF NOT EXISTS page_capture_requests (venue_key TEXT PRIMARY KEY, requested_at TIMESTAMPTZ DEFAULT NOW())")
        c.execute('''CREATE TABLE IF NOT EXISTS page_captures (id SERIAL PRIMARY KEY, venue_key TEXT,
                     captured_at TIMESTAMPTZ DEFAULT NOW(), run_id TEXT, run_source TEXT, text TEXT, html_gz BYTEA)''')
        c.execute("DELETE FROM page_capture_requests WHERE venue_key = %s", (venue_key,))
        if c.rowcount:
            c.execute("INSERT INTO page_captures (venue_key, run_id, run_source, text, html_gz) VALUES (%s, %s, %s, %s, %s)",
                      (venue_key, RUN['id'], RUN['source'], page_text,
                       psycopg2.Binary(gzip.compress((html or '').encode())) if html else None))
            c.execute('''DELETE FROM page_captures WHERE venue_key = %s AND id NOT IN
                         (SELECT id FROM page_captures WHERE venue_key = %s ORDER BY id DESC LIMIT %s)''',
                      (venue_key, venue_key, CAPTURES_KEPT))
            print(f"  📸 Page captured ({len(page_text)} chars text, {len(html or '')} chars HTML)")
        conn.commit()
        conn.close()
    except Exception as e:
        print(f"  ⚠ Page capture failed: {type(e).__name__}: {e}")


def update_stored_hash(venue_key, content_hash):
    """Update or insert the hash for a venue in venue_cache"""
    conn = get_db_connection()
    c = conn.cursor()
    now = datetime.now().isoformat()
    if DATABASE_URL:
        c.execute('''INSERT INTO venue_cache (venue_key, content_hash, last_scraped)
                     VALUES (%s, %s, %s)
                     ON CONFLICT (venue_key) DO UPDATE
                     SET content_hash = EXCLUDED.content_hash,
                         last_scraped = EXCLUDED.last_scraped''',
                  (venue_key, content_hash, now))
    else:
        c.execute('''INSERT OR REPLACE INTO venue_cache
                     (venue_key, content_hash, last_scraped)
                     VALUES (?, ?, ?)''',
                  (venue_key, content_hash, now))
    conn.commit()
    conn.close()

def strip_opener_clause(name):
    """Strip a trailing opener/support-act clause ('with X', 'featuring X', 'presents X')
    before computing name similarity. Two unrelated shows that each happen to list an
    opener this way (e.g. "Cowboy Mouth with special guest Lvvrs" vs "Deer Tick with
    special guest Presley Haile") can otherwise look deceptively similar on raw string
    comparison and trigger a false-positive duplicate match against the wrong event."""
    return re.sub(r'\s+(with|featuring|feat\.?|presents)\s+.*$', '', name, flags=re.IGNORECASE).strip()

def strip_venue_reference(name, venue_name):
    """Strip a self-reference to the venue's own name from an event title — a leading
    '<Venue> Presents X' or a 'X Headlines/at [The] <Venue>' mention anywhere else in
    the string (not anchored to the end, since a modifier like an opener credit can
    follow it, e.g. "...Single Release Party at Dan Electro's with support from X").

    This is a deterministic backstop for the LLM's TITLE CLEANUP instruction, which has
    proven unreliable specifically for this rule — confirmed on Riot Comedy Club (~70%
    of its titles keep the venue reference intact) and a couple of branded Dan Electro's
    show types. Most venues never embed their own name in a title at all, so this is a
    no-op for them — see VENUES.md's Open Items for the supporting data.
    """
    words = venue_name.split()
    variants = {venue_name}
    if venue_name.lower().startswith('the '):
        variants.add(venue_name[4:])
    if len(words) >= 2:
        variants.add(' '.join(words[:2]))

    def flex(v):
        # Apostrophes are optional so "Dan Electro's" also matches "Dan Electros"
        return re.escape(v).replace("'", "'?")

    variants_pattern = '|'.join(flex(v) for v in sorted(variants, key=len, reverse=True))

    name = re.sub(
        rf"\s*[-–—]?\s*(headlines?|at|hosted by)\s+(the\s+)?(?:{variants_pattern})\b(\s+in\s+\w+)?",
        '', name, flags=re.IGNORECASE
    )
    name = re.sub(
        rf"^(the\s+)?(?:{variants_pattern})\s+presents?\s+",
        '', name, flags=re.IGNORECASE
    )
    return name.strip()

def check_canceled_events(venue_key, scraped_events):
    """Compare scraped events against DB future events, flag missing as canceled.

    A shared ticket_url/event_url counts as still-found regardless of name drift —
    checked first since it's a stronger identity signal than fuzzy name matching.
    Falls back to fuzzy name matching (to tolerate minor title drift) when a DB
    event has no URL, or its URL isn't present in today's scrape.

    Three layers of protection against a bad scrape masquerading as real
    cancellations (a broken pagination, an incomplete page render, or a flaky API
    response all look identical to "the venue canceled everything" from the
    outside — count alone can't tell them apart, so this doesn't try to guess the
    cause and instead limits the damage any single run can do):

    1. An empty scrape is skipped entirely rather than treated as "0 events found,
       cancel everything" — a real venue essentially never drops to zero upcoming
       shows between runs.
    2. Missing events are only ever *tentatively* flagged (cancel_flagged_at set,
       status untouched) on their first missing observation. Only a SECOND
       consecutive miss confirms the cancellation. A one-off scrape glitch that
       misses an event only sets/leaves a flag; it takes the same event going
       missing on two different runs in a row to actually cancel it.
    3. Even tentative flagging is capped per run: if the number of newly-missing
       events is large relative to the venue's active schedule, the whole run is
       treated as unreliable and skipped (logged, not applied) — this catches a
       deterministic partial failure (e.g. pagination that reliably stops after
       page 1) that would otherwise "confirm" the same wrong cancellations twice.

    Events that reappear (a flagged-but-not-yet-canceled event found again, or an
    already-canceled event found again via a strong URL match) are reactivated —
    self-healing rather than requiring a manual undo.
    """
    venue_name = VENUES[venue_key]['name']

    if not scraped_events:
        # Almost always a fetch failure (network hiccup, API error, empty page
        # load) rather than a venue genuinely having zero upcoming shows.
        print(f"  ↷ Skipping cancellation check for {venue_name} — scrape returned 0 events")
        LAST_CANCEL_CHECK[venue_key] = {'skipped': 'empty'}
        return 0

    conn = get_db_connection()
    c = conn.cursor()
    ph = '%s' if DATABASE_URL else '?'
    today = datetime.now().strftime('%Y-%m-%d')
    now_iso = datetime.now().isoformat()
    c.execute(f'''SELECT id, name, start_date, ticket_url, event_url, status, cancel_flagged_at
                 FROM events
                 WHERE venue = {ph} AND start_date >= {ph}
                 AND status IN ('approved', 'pending', 'canceled')''',
              (venue_name, today))
    db_events = c.fetchall()

    # Build scraped lookups for efficient comparison
    scraped_by_date = {}
    scraped_ticket_urls = set()
    scraped_event_urls = set()
    for e in scraped_events:
        date = e.get('start_date')
        if date and e.get('name'):
            scraped_by_date.setdefault(date, []).append(e['name'].strip().lower())
        if e.get('ticket_url'):
            scraped_ticket_urls.add(e['ticket_url'])
        if e.get('event_url'):
            scraped_event_urls.add(e['event_url'])

    FUZZY_THRESHOLD = 0.85

    def fuzzy_match(db_name, scraped_names):
        db_lower = db_name.strip().lower()
        for s in scraped_names:
            if db_lower == s:
                return True
            # Handle suffix additions like "(Sold Out)", "(New Date)"
            if db_lower in s or s in db_lower:
                return True
            if SequenceMatcher(None, strip_opener_clause(db_lower), strip_opener_clause(s)).ratio() >= FUZZY_THRESHOLD:
                return True
        return False

    def url_match(db_ticket_url, db_event_url):
        # Cross-field: the LLM doesn't reliably pick the same field for the same link
        # between scrapes.
        if db_ticket_url and (db_ticket_url in scraped_ticket_urls or db_ticket_url in scraped_event_urls):
            return True
        if db_event_url and (db_event_url in scraped_ticket_urls or db_event_url in scraped_event_urls):
            return True
        return False

    active = [row for row in db_events if row[5] != 'canceled']
    already_canceled = [row for row in db_events if row[5] == 'canceled']

    reappeared = []   # active rows found again -> clear any tentative flag
    missing = []      # active rows not found -> candidates for flag/confirm
    for db_id, db_name, db_date, db_ticket_url, db_event_url, status, flagged_at in active:
        found = url_match(db_ticket_url, db_event_url) or fuzzy_match(db_name, scraped_by_date.get(db_date, []))
        if found:
            if flagged_at:
                reappeared.append((db_id, db_name))
        else:
            missing.append((db_id, db_name, db_date, flagged_at))

    # Layer 3: cap how much of the active schedule can be newly flagged/confirmed
    # in one run. Applies only to the destructive side (flagging, confirming) —
    # clearing flags and reactivating are always safe to apply regardless.
    CAP_RATIO = 0.3
    MIN_CAP = 3
    cap = max(MIN_CAP, int(len(active) * CAP_RATIO))
    over_cap = len(missing) > cap

    for db_id, db_name in reappeared:
        c.execute(f"UPDATE events SET cancel_flagged_at = NULL WHERE id = {ph}", (db_id,))
        print(f"  ↺ No longer missing, clearing flag: {db_name}")

    # Reactivate already-canceled events found again. Same match rule (URL or
    # fuzzy name) as everything above — the fuzzy match that would have kept an
    # event from being canceled in the first place is equally trustworthy for
    # reversing it, so there's no reason to hold reactivation to a stricter bar.
    reactivated_count = 0
    for db_id, db_name, db_date, db_ticket_url, db_event_url, status, flagged_at in already_canceled:
        if url_match(db_ticket_url, db_event_url) or fuzzy_match(db_name, scraped_by_date.get(db_date, [])):
            c.execute(f"UPDATE events SET status = 'pending', cancel_flagged_at = NULL WHERE id = {ph}", (db_id,))
            reactivated_count += 1
            print(f"  ↺ Reappeared, reactivated as pending: {db_name} on {db_date}")

    LAST_CANCEL_CHECK[venue_key] = {'missing': [m[0] for m in missing], 'over_cap': over_cap}
    canceled_count = 0
    if over_cap:
        print(f"  ⚠ {len(missing)} events missing at once for {venue_name} "
              f"(cap {cap} of {len(active)} active) — treating as an unreliable "
              f"scrape and skipping cancellation for this run:")
        for _, db_name, db_date, _ in missing:
            print(f"      - {db_name} on {db_date}")
    else:
        for db_id, db_name, db_date, flagged_at in missing:
            if flagged_at:
                c.execute(f"UPDATE events SET status = 'canceled', cancel_flagged_at = NULL WHERE id = {ph}", (db_id,))
                canceled_count += 1
                print(f"  ⚠ Confirmed canceled (missing 2 scrapes in a row): {db_name} on {db_date}")
            else:
                c.execute(f"UPDATE events SET cancel_flagged_at = {ph} WHERE id = {ph}", (now_iso, db_id))
                print(f"  ⚑ Flagged as cancellation candidate (will confirm next scrape): {db_name} on {db_date}")

    conn.commit()
    conn.close()
    print(f"  {canceled_count} events confirmed canceled, {reactivated_count} reactivated for {venue_name}")
    return canceled_count

class BlockedPageError(Exception):
    """The site served a bot check instead of its page; logged to scrape_stats.error."""
    status = None


class SiteError(Exception):
    """The site failed to serve its page (server error, error page, unreachable). The venue is
    skipped this run (no LLM, no cancellation check) and logged in scrape_stats; never suspended."""
    def __init__(self, kind, url, status=None, detail=None):
        self.kind, self.url, self.status = kind, url, status
        super().__init__(f"{detail or kind.replace('_', ' ')}{f' (HTTP {status})' if status else ''} at {url}")


# Text of short error pages served with a 200 (or no readable status).
SITE_ERROR_TEXT = ('something went wrong', 'heavy load', 'service unavailable', 'bad gateway',
                   'internal server error', 'gateway timeout', 'temporarily unavailable')
SITE_ERROR_MAX_CHARS = 2000


def check_response(status, html, url):
    """Raise BlockedPageError or SiteError for a failed page load; status 0 means unknown."""
    if status in (403, 429):
        e = BlockedPageError(f"HTTP {status} at {url}")
        e.status = status
        raise e
    if status >= 500:
        raise SiteError('server_error', url, status)
    if status in (404, 410):
        raise SiteError('not_found', url, status)
    soup = BeautifulSoup(html or '', 'html.parser')
    for el in soup.select('.w-form-fail, .w-form-done'):  # Webflow's hidden form messages ("Oops! Something went wrong…")
        el.decompose()
    text = soup.get_text(' ', strip=True)
    if len(text) < SITE_ERROR_MAX_CHARS:
        hit = next((p for p in SITE_ERROR_TEXT if p in text.lower()), None)
        if hit:
            raise SiteError('error_page', url, status or None, f"Error page ('{hit}')")


def fetch_url(url, **kwargs):
    """requests.get for venue fetches: a failed request or HTTP error raises SiteError/BlockedPageError."""
    politeness.before_fetch(url)
    try:
        r = requests.get(url, **kwargs)
    except requests.RequestException as e:
        raise SiteError('connection', url, detail=f"{type(e).__name__}") from e
    if r.status_code >= 400:
        check_response(r.status_code, '', url)
        raise SiteError('http_error', url, r.status_code)
    return r


def is_bot_challenge(html):
    """The bot check this page is ('Cloudflare' or 'Vercel'), or None. Cloudflare's interstitial
    sets _cf_chl_opt, which normal Cloudflare pages don't; Vercel's has a fixed title and link."""
    if '_cf_chl_opt' in html:
        return 'Cloudflare'
    if 'Vercel Security Checkpoint' in html or 'vercel.link/security-checkpoint' in html:
        return 'Vercel'
    return None


def is_blank_page(html):
    """An empty document: a hung load that a bot check never let through."""
    return len(html) < BLANK_PAGE_CHARS and not BeautifulSoup(html, 'html.parser').get_text(strip=True)


BLANK_PAGE_CHARS = 500
MAC_UA = 'Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/{}.0.0.0 Safari/537.36'
_chrome_major_cache = []


def _chrome_major():
    """Installed Chrome's major version, for the identity string. None if it can't be read."""
    if not _chrome_major_cache:
        found = None
        for cmd in (['google-chrome', '--version'],
                    ['/Applications/Google Chrome.app/Contents/MacOS/Google Chrome', '--version']):
            try:
                m = re.search(r'(\d+)\.', subprocess.run(cmd, capture_output=True, text=True, timeout=15).stdout)
            except (OSError, subprocess.SubprocessError):
                continue
            if m:
                found = m.group(1)
                break
        _chrome_major_cache.append(found)
    return _chrome_major_cache[0]


def _present_as_mac(driver, major):
    """Make the platform header and navigator.platform agree with the Mac identity string.
    On Linux, Chrome reports Linux in both regardless of --user-agent."""
    # Chrome's own brand list: a seeded "Not A Brand" entry in a seeded order.
    seed = int(major)
    chars = [' ', '(', ':', '-', '.', '/', ')', ';', '=', '?', '_']
    grease = {'brand': f'Not{chars[seed % 11]}A{chars[(seed + 1) % 11]}Brand',
              'version': ['8', '99', '24'][seed % 3]}
    order = [(0, 1, 2), (0, 2, 1), (1, 0, 2), (1, 2, 0), (2, 0, 1), (2, 1, 0)][seed % 6]
    brands = [None] * 3
    for slot, brand in zip(order, (grease, {'brand': 'Chromium', 'version': major},
                                   {'brand': 'Google Chrome', 'version': major})):
        brands[slot] = brand
    driver.execute_cdp_cmd('Emulation.setUserAgentOverride', {
        'userAgent': MAC_UA.format(major),
        'platform': 'MacIntel',
        'userAgentMetadata': {'brands': brands, 'platform': 'macOS', 'platformVersion': '15.5.0',
                              'architecture': 'x86', 'bitness': '64', 'model': '', 'mobile': False},
    })


def _open_driver(trim_hidden_text=False, load_timeout=None):
    """Headless Chrome presented as desktop Mac Chrome. Returns (driver, service) for _shutdown_driver."""
    chrome_options = Options()
    chrome_options.add_argument('--headless')
    chrome_options.add_argument('--no-sandbox')
    chrome_options.add_argument('--disable-dev-shm-usage')
    chrome_options.add_argument('--disable-gpu')
    major = _chrome_major()
    chrome_options.add_argument('--user-agent=' + (MAC_UA.format(major) if major else
                                'Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) AppleWebKit/537.36'))
    if trim_hidden_text:
        chrome_options.add_argument(f'--window-size={page_trim.WINDOW_SIZE}')

    _log_process_counts()
    # Own process group, so every Chrome process this page started can be killed afterwards.
    service = ChromeService(popen_kw={'start_new_session': True})
    driver = webdriver.Chrome(options=chrome_options, service=service)
    driver.set_page_load_timeout(load_timeout or PAGE_LOAD_TIMEOUT)
    if major:
        _present_as_mac(driver, major)
    return driver, service


def scrape_page(url, wait_time=3, debug=False, scroll_count=1, load_more_id=None, pagination_sentinel=None,
                trim_duplicate_text=False, trim_hidden_text=False, wait_for=None, keep_header_tags=False,
                load_timeout=None, click_next=None, max_pages=1, mark_dates=None):
    """Scrape a page using Selenium. The trim flags are page_trim's steps (see trim_options).
    click_next: a next-page link selector clicked in this same browser session (pages that only
    load with the session's cookies); returns ([page texts], last html) instead of (text, html)."""
    print(f"Fetching {url}...")
    politeness.before_fetch(url)
    driver, service = _open_driver(trim_hidden_text, load_timeout)

    try:
        try:
            driver.get(url)
        except TimeoutException:
            # Keep whatever loaded; a hung page otherwise blocks for Chrome's 300s default.
            print(f"  Page load passed {load_timeout or PAGE_LOAD_TIMEOUT}s, using what loaded so far")
            driver.execute_script("window.stop();")
        except WebDriverException as e:
            err = re.search(r'net::(ERR_\w+)', str(e))
            if err:
                raise SiteError('connection', url, detail=err.group(1)) from e
            raise
        time.sleep(wait_time)
        if wait_for:  # a late-loading widget: wait for its first element to appear
            from selenium.webdriver.support.ui import WebDriverWait
            from selenium.webdriver.common.by import By
            try:
                WebDriverWait(driver, 20).until(lambda d: d.find_elements(By.CSS_SELECTOR, wait_for))
            except TimeoutException:
                print(f"  ⚠ {wait_for} not found after 20s")
        
        for i in range(scroll_count):
            if pagination_sentinel:
                # Some infinite-scroll widgets watch a specific sentinel element via
                # IntersectionObserver — jumping to document.body.scrollHeight overshoots
                # it (trailing footer content pushes it above the viewport before the
                # observer ever sees it enter view), so scroll the sentinel itself into view.
                driver.execute_script(
                    "var e=document.querySelector(arguments[0]); if(e) e.scrollIntoView({block:'center'});",
                    pagination_sentinel
                )
            else:
                driver.execute_script("window.scrollTo(0, document.body.scrollHeight);")
            time.sleep(2)
            print(f"  Scroll {i+1}/{scroll_count}")
        
        if load_more_id :
            from selenium.webdriver.common.by import By
            from selenium.webdriver.support.ui import WebDriverWait
            from selenium.webdriver.support import expected_conditions as EC
            # An element ID, a CSS selector, or
            # {"selector", "wait": seconds after each click, "max": clicks}.
            more = load_more_id if isinstance(load_more_id, dict) else {'selector': load_more_id}
            target = more['selector']
            by = By.ID if re.fullmatch(r'[\w-]+', target) else By.CSS_SELECTOR
            clicks = 0
            while clicks < more.get('max', 10**6):
                try:
                    btn = WebDriverWait(driver, 3).until(
                        EC.element_to_be_clickable((by, target))
                    )
                    driver.execute_script("arguments[0].click();", btn)
                    clicks += 1
                    time.sleep(more.get('wait', 2))
                except:
                    break
            print(f"  Load more: {clicks} clicks")

        def read_page(page_url):
            if trim_hidden_text:
                marked, width = driver.execute_script(page_trim.MARK_HIDDEN_JS)
                print(f"  [trim] {marked} hidden elements at width {width}")
            html = driver.page_source
            challenge = is_bot_challenge(html)
            if challenge:
                raise BlockedPageError(f"{challenge} challenge at {page_url}")
            if is_blank_page(html):
                raise BlockedPageError(f"Blank page at {page_url}")
            status = driver.execute_script(
                "var n = performance.getEntriesByType('navigation')[0]; return n ? (n.responseStatus || 0) : 0")
            check_response(status or 0, html, page_url)

            if debug:
                filename = page_url.split('//')[-1].replace('/', '_') + '.html'
                with open(filename, 'w', encoding='utf-8') as f:
                    f.write(html)
                print(f"Saved debug HTML to {filename}")

            page_text = html_to_text(html, page_url, drop_hidden=trim_hidden_text, dedupe=trim_duplicate_text,
                                     keep_header_tags=keep_header_tags, mark_dates=mark_dates)

            print(f"Extracted {len(page_text)} characters")
            VENUE_RUN['page_chars'] = VENUE_RUN.get('page_chars', 0) + len(page_text)
            print(f"HTML length: {len(html)} characters")  # Show raw HTML size
            return page_text, html

        page_text, html = read_page(url)
        if not click_next:
            return page_text, html  # Return both

        texts, visited = [page_text], {url}
        while len(texts) < max_pages:
            from selenium.webdriver.common.by import By
            links = driver.find_elements(By.CSS_SELECTOR, click_next)
            if not links:
                break
            next_url = urljoin(driver.current_url, links[0].get_attribute('href') or '')
            if next_url in visited:
                break
            visited.add(next_url)
            politeness.before_fetch(next_url)
            before = driver.execute_script("return document.body.innerText")
            driver.execute_script("arguments[0].click();", links[0])
            # The next page has loaded once the page text changes; a click that changes nothing
            # fails the run rather than saving a partial read (missing shows would be canceled).
            deadline = time.time() + 20
            while driver.execute_script("return document.body.innerText") == before:
                if time.time() > deadline:
                    raise RuntimeError(f"Page {len(texts) + 1} did not load after clicking {click_next}")
                time.sleep(0.5)
            time.sleep(wait_time)
            print(f"  Page {len(texts) + 1} (same session): {next_url}")
            page_text, html = read_page(next_url)
            texts.append(page_text)
        return texts, html

    finally:
        _shutdown_driver(driver, service)


def trim_options(venue):
    """Per-venue page trimming for LLM venues: repeated text on by default, hidden elements off
    (dropping them lost dates at Punch Line and Doc's in the 2026-11-16 comparison)."""
    opts = {'trim_duplicate_text': venue.get('trim_duplicate_text', True),
            'trim_hidden_text': venue.get('trim_hidden_text', False)}
    if venue.get('keep_header_tags'):
        opts['keep_header_tags'] = True
    if venue.get('date_marks'):
        opts['mark_dates'] = venue['date_marks']
    return opts


def html_to_text(html, url, drop_hidden=False, dedupe=False, keep_header_tags=False, mark_dates=None):
    """Page HTML to the plain text the LLM reads; the two flags are page_trim's steps.
    keep_header_tags: for pages whose event cards hold title and date in a <header> (The Events Calendar).
    mark_dates: the venue's date_marks setting (date_marks.py)."""
    soup = BeautifulSoup(html, 'html.parser')
    if keep_header_tags:
        for tag in soup.find_all('header'):
            tag.name = 'div'
    # Strip site chrome (nav menus, header, footer) before extracting text — this
    # is boilerplate that repeats verbatim across every page of a paginated venue
    # (see Numbers onboarding, 2026-07-23), diluting the real event content with
    # noise and, in one confirmed case, causing the LLM to under-extract events
    # from later pages once combined. Doesn't affect the raw `html` return value
    # used by custom parsers (parse_white_oak_html, parse_seetickets_html, etc.)
    # or pagination's next-page-link detection — those re-parse the untouched HTML.
    for tag in soup(['script', 'style', 'header', 'nav', 'footer']):
        tag.decompose()
    if drop_hidden:
        page_trim.drop_hidden(soup)
    if mark_dates:
        marked, skipped = date_marks.mark(soup, mark_dates)
        print(f"  [dates] {marked} marked" + (f", skipped {skipped}" if skipped else ""))
        VENUE_RUN['date_marks'] = VENUE_RUN.get('date_marks', 0) + marked

    # Inline each link's URL into its own anchor text (not a separate list at the
    # end) so the LLM sees it next to the right event instead of having to count
    # positions across two lists.
    for a in soup.find_all('a', href=True):
        href = a['href'].strip()
        if not href or href.startswith('#') or href.startswith('mailto:'):
            continue
        href = urljoin(url, href)
        label = a.get_text(strip=True)
        a.string = f"{label} [{href}]" if label else f"[{href}]"

    page_text = soup.get_text(separator='\n', strip=True)
    if dedupe:
        page_text = page_trim.remove_repeats(page_text)
    return page_text


PAGE_LOAD_TIMEOUT = 60


def _shutdown_driver(driver, service):
    """Quit Chrome, kill anything left in its process group, and reap dead children.
    In the cron container Python is PID 1, so orphaned Chrome processes are never reaped
    otherwise and pile up until new sessions can't start."""
    import signal
    pid = service.process.pid if getattr(service, 'process', None) else None
    try:
        driver.quit()
    except Exception as e:
        print(f"  driver.quit() failed: {type(e).__name__}")
    if pid:
        try:
            os.killpg(pid, signal.SIGKILL)
        except (ProcessLookupError, PermissionError):
            pass
    _reap_children()


def _reap_children():
    while True:
        try:
            child, _ = os.waitpid(-1, os.WNOHANG)
        except ChildProcessError:
            return
        if child == 0:
            return


def _log_process_counts():
    """Linux only: total and zombie process counts, to watch for leaks across a run."""
    if not os.path.isdir('/proc/self'):
        return
    total = zombies = 0
    for p in os.listdir('/proc'):
        if not p.isdigit():
            continue
        try:
            with open(f'/proc/{p}/stat') as f:
                state = f.read().rsplit(')', 1)[1].split()[0]
        except OSError:
            continue
        total += 1
        zombies += state == 'Z'
    print(f"  [procs] {total} processes, {zombies} zombies")

def classify_event_types(events, llm=DEFAULT_LLM):
    """Batch classify event_type for events that don't have one set. Updates dicts in place."""
    unclassified = [e for e in events if not e.get('event_type')]
    if not unclassified:
        return
    items = [{'i': i, 'name': e['name']} for i, e in enumerate(unclassified)]
    system_prompt = """Classify each event into exactly one of these types:
music - concerts, live music, bands, DJs, music festivals
comedy - stand-up comedy, improv, comedy nights
open_mic - open mic nights
happy_hour - happy hour specials
performing_arts - theater, opera, ballet, orchestra, symphony, dance performances
arts - gallery openings, museum events, visual arts shows
film - movie screenings, film festivals (a concert playing a film's score live is music)
exhibition - an art exhibition, museum exhibit or installation open over days or weeks
sports - games, matches, sporting events
civic - government meetings, council sessions, committee meetings, public hearings, city business
private_event - private parties, closed or invite-only events
closure - a notice that the venue is closed (holiday, maintenance) or opens late
A band or act name that merely contains a word like "closed" (often with "w/" openers) is still music.
other - anything that doesn't fit above
Return JSON: {"results": [{"i": 0, "type": "music"}, ...]}"""
    try:
        result = get_llm_response(system_prompt, json.dumps(items), llm)
        for item in result.get('results', []):
            idx = item.get('i')
            if isinstance(idx, int) and 0 <= idx < len(unclassified):
                unclassified[idx]['event_type'] = item.get('type', 'other')
    except Exception as e:
        print(f"  ⚠ Event type classification failed: {e}")
    for event in events:
        if not event.get('event_type'):
            event['event_type'] = 'other'


# Types the LLM invents that are a music genre (Dallas Symphony's 'classical', 2026-12-30).
GENRE_TYPES = {'classical': 'Classical'}


def assign_event_types(events, venue, llm=DEFAULT_LLM):
    """Type every event, for any scrape path: the venue's 'event_type' fixes one type for all;
    otherwise untyped events go to the names-only classifier unless 'classify_types' is False,
    and anything still untyped is music."""
    if venue.get('event_type'):
        for event in events:
            event['event_type'] = venue['event_type']
    elif venue.get('classify_types', True):
        classify_event_types(events, llm)
    for event in events:
        if event.get('event_type') in GENRE_TYPES:
            event['genre'] = event.get('genre') or GENRE_TYPES[event['event_type']]
            event['event_type'] = 'music'
        event['event_type'] = event.get('event_type') or 'music'
        event['visible'] = event['event_type'] in VISIBLE_TYPES


def timely_price(item):
    """Timely's cost_display is a display-mode code ('0', '3'), not a price; use the real cost fields."""
    if item.get('cost'):
        return str(item['cost'])
    if item.get('tickets_min_price'):
        return f"{item.get('tickets_currency_symbol') or '$'}{item['tickets_min_price']}"
    return None


def timely_room(item, venue_config):
    """Timely's venue tag; when it's blank (staff bulk edits drop it), the room named in the
    title, else the config's default room."""
    tag = (((item.get('taxonomies') or {}).get('taxonomy_venue') or [{}])[0].get('title') or '').strip()
    if tag:
        return venue_config.get('timely_venue_names', {}).get(tag, tag)
    title = (item.get('title') or '').lower()
    for phrase, room in venue_config.get('timely_title_rooms', {}).items():
        if phrase in title:
            return room
    return venue_config.get('timely_default_room') or venue_config['name']


def scrape_timely_api(venue_config, mode='daily'):
    """Fetch events from Timely API for venues using Timely calendar"""
    import time as time_module
    
    calendar_id = venue_config['timely_calendar_id']
    city = venue_config.get('city', '')
    state = venue_config.get('state', '')
    
    start_date_utc = int(time_module.time())
    days_out = venue_config.get('days_out')
    last_date = (datetime.now() + timedelta(days=days_out)).strftime('%Y-%m-%d') if days_out else None
    events = []
    page = 1
    untagged = 0

    while True:
        url = (f"https://events.timely.fun/api/calendars/{calendar_id}/events"
               f"?timezone=America/Chicago&view=posterboard"
               f"&start_date_utc={start_date_utc}&per_page=100&page={page}")
        
        try:
            print(f"  Fetching: {url}")
            response = fetch_url(url, timeout=10, headers={
                'Accept': 'application/json',
                'User-Agent': 'Mozilla/5.0',
                'Referer': 'https://events.timely.fun/uggqcowo/posterboard',
                'X-Api-Key': 'c6e5e0363b5925b28552de8805464c66f25ba0ce'
            })
            data = response.json()
            items = data.get('data', {}).get('items', [])
            
            for item in items:
                if last_date and (item.get('start_datetime') or '')[:10] > last_date:
                    continue
                venue_name = timely_room(item, venue_config)
                if not ((item.get('taxonomies') or {}).get('taxonomy_venue') or [{}])[0].get('title'):
                    untagged += 1
                start_dt = item.get('start_datetime', '')

                title_lower = item.get('title', '').lower()
                is_private = any(phrase in title_lower for phrase in ['private party', 'closed for private', 'private event'])
                event_type = 'private_event' if is_private else None

                # Timely's cost_external_url is sometimes a Square ad-hoc checkout-session
                # link (checkout.square.site/merchant/.../checkout/<id>), which is ephemeral
                # and can 404 within days — unlike the permanent *.square.site/product/... page.
                # Since events sit in the DB for weeks before their date, don't trust the
                # ephemeral shape at all; fall back to the stable Timely event_url instead.
                cost_external_url = item.get('cost_external_url')
                ticket_url = cost_external_url if cost_external_url and 'checkout.square.site/merchant' not in cost_external_url else None

                event = {
                    'name': item.get('title', ''),
                    'start_date': start_dt[:10] if start_dt else None,
                    'end_date': None,
                    'multi_day': False,
                    'start_time': start_dt[11:16] if start_dt else None,
                    'end_time': None,
                    'doors_time': None,
                    'venue': venue_name,
                    'venue_url': venue_config.get('venue_url') or venue_config.get('url', ''),
                    'location': None,
                    'city': city,
                    'state': state,
                    'price': timely_price(item),
                    'ticket_url': ticket_url,
                    'event_url': item.get('url'),
                    'description': item.get('description_short', ''),
                    'genre': None,
                    'event_type': event_type,
                    'visible': False,
                    'sold_out': False,
                    'date_changed': False,
                    'openers': None,
                    'confidence': {}
                }

                events.append(event)

            if not data.get('data', {}).get('has_next'):
                break
            page += 1
            
        except SiteError:
            raise
        except ValueError as e:  # not JSON: an error page; a partial read would look like cancellations
            raise SiteError('error_page', url, detail=f"Timely API page {page} not JSON") from e
    
    print(f"  ✓ Fetched {len(events)} events from Timely API ({untagged} with no venue tag)")
    return events

def fetch_venue_page(venue, debug=False, url=None):
    """(page text, html) of a single-page venue (or one of its URLs), with its page-read settings."""
    return scrape_page(url or venue['url'], wait_time=venue.get('wait_time', 3), debug=debug,
                       scroll_count=venue.get('scroll_count', 1), load_more_id=venue.get('load_more_id'),
                       pagination_sentinel=venue.get('pagination_sentinel'), wait_for=venue.get('wait_for'),
                       **trim_options(venue))


def scrape_jsonld_venue(venue_key, venue_config):
    """(events from the page's schema.org JSON-LD, the fetched page). Events are None when the read
    looks bad; the page is None for paged venues, whose page read fetches other URLs."""
    url = venue_config['url']
    # Month-view calendars (Saxon Pub) carry markup for the shown month only; read each month page.
    urls = list(month_pages(venue_config)) if venue_config.get('jsonld_month_pages') else [url]
    events, seen = [], set()
    for page_url in urls:
        page = fetch_venue_page(venue_config, url=page_url)
        for event in jsonld_events.read_events(page[1], venue_config, page_url):
            key = (event['ticket_url'] or event['event_url'] or event['name'], event['start_date'], event['start_time'])
            if key not in seen:  # month grids repeat the neighboring months' edge days
                seen.add(key)
                events.append(event)
    if len(urls) > 1 or venue_config.get('paginated') or venue_config.get('month_url') or venue_config.get('urls'):
        page = None
    for event in events:
        event.update(venue=venue_config['name'], venue_url=venue_config.get('venue_url') or url,
                     city=venue_config.get('city', ''), state=venue_config.get('state', ''), venue_key=venue_key)
        for field, trust in venue_config.get('link_trust', {}).items():
            if trust == 'drop':
                event[field] = None
    problem = jsonld_problem(venue_key, venue_config, events)
    if problem:
        print(f"  ⚠ JSON-LD read not used: {problem}")
        return None, page
    statuses = Counter(e['event_status'] for e in events if e['event_status'] != 'scheduled')
    print(f"  ✓ Read {len(events)} events from JSON-LD" + (f" ({dict(statuses)})" if statuses else ''))
    return events, page


def scrape_eventscalendar_venue(venue_key, venue_config):
    """Events from an eventscalendar.co widget, read by clicking through its week strip
    (eventscalendar_widget.py). Each next-week click counts as a fetch for the venue's politeness."""
    url = venue_config['url']
    settings = venue_config.get('eventscalendar_widget') or {}
    print(f"Fetching {url} (eventscalendar widget, {settings.get('weeks', 8)} weeks)...")
    politeness.before_fetch(url)
    driver, service = _open_driver()
    try:
        try:
            driver.get(url)
        except TimeoutException:
            driver.execute_script("window.stop();")
        except WebDriverException as e:
            err = re.search(r'net::(ERR_\w+)', str(e))
            if err:
                raise SiteError('connection', url, detail=err.group(1)) from e
            raise
        time.sleep(venue_config.get('wait_time', 3))
        challenge = is_bot_challenge(driver.page_source)
        if challenge:
            raise BlockedPageError(f"{challenge} challenge at {url}")
        try:
            lists = eventscalendar_widget.walk(driver, settings.get('weeks', 8),
                                                     before_week=lambda: politeness.before_fetch(url))
        except eventscalendar_widget.WidgetError as e:
            raise SiteError('widget', url, detail=f'eventscalendar widget: {e}') from e
    finally:
        _shutdown_driver(driver, service)
    listings = sum(len(eventscalendar_widget.parse_day_list(h)) for h in lists)
    events = eventscalendar_widget.read_events(lists, venue_config)
    for event in events:
        event.update(venue=venue_config['name'], venue_url=venue_config.get('venue_url') or url,
                     city=venue_config.get('city', ''), state=venue_config.get('state', ''), venue_key=venue_key)
    problem = jsonld_problem(venue_key, venue_config, events)
    if problem:  # no other read to fall back on: skip the venue rather than cancel its rows
        raise SiteError('widget', url, detail=f'eventscalendar widget read not used: {problem}')
    print(f"  ✓ Read {len(events)} events from {len(lists)} widget days ({listings} listings)")
    return events


# A JSON-LD read under this share of the venue's 30-day median read is short (scrape_check's rule).
JSONLD_SHORT_SHARE = 0.5
JSONLD_MIN_MEDIAN = 6


def jsonld_problem(venue_key, venue_config, events):
    """Why a JSON-LD read shouldn't be used: empty, short against recent reads, or missing more of
    the venue's active rows than the cancellation cap allows. None when it's fine or can't be checked."""
    if not events:
        return 'no upcoming events in the markup'
    if not DATABASE_URL:
        return None
    conn = get_db_connection()
    try:
        c = conn.cursor()
        c.execute("""SELECT total_scraped FROM scrape_stats WHERE venue = %s AND total_scraped > 0
                     AND scrape_date >= %s AND error IS NULL AND skipped_unchanged IS NOT TRUE""",
                  (venue_config['name'], (datetime.now() - timedelta(days=30)).date().isoformat()))
        base = [r[0] for r in c.fetchall()]
        if len(base) >= 3:
            med = sorted(base)[len(base) // 2]
            if med >= JSONLD_MIN_MEDIAN and len(events) < med * JSONLD_SHORT_SHARE:
                return f'short read: {len(events)} events, usually {med}'
        since = (datetime.now().date() - timedelta(days=em.HISTORY_DAYS + 1)).isoformat()
        rows_by_venue = _load_match_rows(c, {venue_config['name']}, since, {venue_key})
        decisions, claimed, best_against, _ = em.decide_batch(events, rows_by_venue, VENUES)
        today = datetime.now().date().isoformat()
        active = [r for r in rows_by_venue.get(venue_config['name'], []) if r['start_date'] >= today
                  and r['review_status'] in ('pending', 'approved') and r['event_status'] != 'canceled']
        postponed = {d['target_id'] for d in decisions if d.get('reason') == 'possible_postponement'}
        missing = em.missing_rows(active, claimed, best_against, postponed)
        cap = max(3, int(len(active) * 0.3))
        if len(missing) > cap:
            return f'{len(missing)} of {len(active)} active rows missing (cancellation cap {cap})'
        return None
    except Exception as e:
        print(f"  ⚠ JSON-LD check failed, using the markup: {e}")
        return None
    finally:
        conn.close()


def parse_seetickets_html(html, venue_config):
    """Parse SeeTickets calendar widget HTML"""
    from bs4 import BeautifulSoup
    import re
    from datetime import datetime
    
    soup = BeautifulSoup(html, 'html.parser')
    city = venue_config.get('city', '')
    state = venue_config.get('state', '')
    venue_name = venue_config['name']
    today = datetime.now()
    # A listing up to a week past stays this year: the page keeps last night's show after
    # midnight UTC, and rolling it to next year made 20 fake 2027 Warehouse Live rows (2026-12-09).
    # save_to_database drops it as past.
    year_cutoff = (today - timedelta(days=7)).date()
    events = []
    seen = set()  # deduplicate since HTML has repeated elements
    
    containers = soup.find_all('div', class_='seetickets-calendar-event-container')
    
    with open('/tmp/warehouse.html', 'w') as f:
        f.write(html)
    print(f"  Debug: {len(containers)} containers found in {len(html)} chars of HTML")

    for container in containers:
        # Get ticket URL and date from aria-label
        buy_btn = container.find('a', class_='button-gettickets')
        if not buy_btn:
            continue
        ticket_url = buy_btn.get('href')
        aria_label = buy_btn.get('aria-label', '')

        sold_out = 'button-soldout' in buy_btn.get('class', [])
        
        # Extract date from "Buy Tickets for X on Month Day"
        date_match = re.search(r'on (\w+ \d+)$', aria_label)
        if not date_match:
            continue
        date_str = date_match.group(1)  # e.g. "May 31" or "Jun 04"

        for year in [today.year, today.year + 1]:
            try:
                event_date = datetime.strptime(f"{date_str} {year}", "%b %d %Y")
                if event_date.date() >= year_cutoff:
                    break
            except ValueError:
                try:
                    event_date = datetime.strptime(f"{date_str} {year}", "%B %d %Y")
                    if event_date.date() >= year_cutoff:
                        break
                except ValueError:
                    continue
        
        # Deduplicate by ticket URL
        if ticket_url in seen:
            continue
        seen.add(ticket_url)
        
        # Name
        title_el = container.find('p', class_='bold')
        name = title_el.get_text(strip=True) if title_el else None
        if not name:
            continue
        
        # Openers
        openers_el = container.find('p', class_='supporting-talent')
        openers = openers_el.get_text(strip=True).lstrip('with ') if openers_el else None
        
        # Times
        times_div = container.find('div', class_='seetickets-calendar-event-date')
        start_time = None
        doors_time = None
        if times_div:
            time_els = times_div.find_all('p')
            for p in time_els:
                text = p.get_text(strip=True)
                if 'Show:' in text:
                    t = text.replace('Show:', '').strip()
                    try:
                        start_time = datetime.strptime(t, '%I:%M%p').strftime('%H:%M')
                    except:
                        pass
                elif 'Doors:' in text:
                    t = text.replace('Doors:', '').strip()
                    try:
                        doors_time = datetime.strptime(t, '%I:%M%p').strftime('%H:%M')
                    except:
                        pass
        
        events.append({
            'name': name,
            'start_date': event_date.strftime('%Y-%m-%d'),
            'end_date': None,
            'multi_day': False,
            'start_time': start_time,
            'end_time': None,
            'doors_time': doors_time,
            'venue': venue_name,
            'venue_url': venue_config.get('venue_url') or venue_config.get('url', ''),
            'location': None,
            'city': city,
            'state': state,
            'price': None,
            'ticket_url': ticket_url,
            'event_url': None,
            'description': None,
            'genre': None,
            'event_type': 'music',
            'visible': True,
            'sold_out': sold_out,
            'date_changed': False,
            'openers': openers,
            'confidence': {}
        })
    
    print(f"  ✓ Parsed {len(events)} events from SeeTickets HTML")
    return events

def ajax_scrape(venue_config, mode='daily'):
    """Scrape venues that use AJAX pagination returning HTML fragments"""
    import requests
    
    ajax_url = venue_config['ajax_url']
    params = venue_config.get('ajax_params', {})
    increment = venue_config.get('ajax_increment', 12)
    offset = 0
    all_html = ""
    headers={
        'User-Agent': 'Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/120.0.0.0 Safari/537.36',
        'X-Requested-With': 'XMLHttpRequest',
        'Accept': 'text/html, */*; q=0.01',
        'Referer': 'https://www.toyotacenter.com/events',
    }
    
    try:
        while True:
            url = ajax_url.format(offset=offset)
            r = fetch_url(url, params=params, headers=headers, timeout=15)
            print(f"  Debug: offset={offset}, response length={len(r.text)}, status={r.status_code}")
            if not r.text.strip():
                break
            all_html += r.text
            offset += increment
    except SiteError:
        raise
    except Exception as e:
        raise SiteError('error_page', url, detail=f"AJAX read failed: {type(e).__name__}") from e
    
    print(f"  ✓ Fetched {offset} events worth of HTML via AJAX")
    events_data = extract_events_with_llm_raw(
        all_html,
        venue_name=venue_config['name'],
        venue_url=venue_config.get('venue_url') or venue_config.get('url', ''),
        is_html=True,
        venue_instruction=venue_config.get('venue_instruction')
    )
    events = events_data.get('events', [])
    for event in events:
        event['venue_url'] = venue_config.get('venue_url') or venue_config.get('url', '')
        event['venue'] = venue_config['name']
        event['city'] = venue_config['city']
        event['state'] = venue_config['state']
        if event.get('name'):
            event['name'] = strip_venue_reference(event['name'], venue_config['name'])
    return events

def scrape_google_ics(venue_config, mode='daily'):
    """Fetch events from a public Google Calendar ICS feed"""
    from icalendar import Calendar
    import recurring_ical_events
    from datetime import datetime, date
    import pytz

    ical_url = venue_config['ical_url']
    city = venue_config.get('city', '')
    state = venue_config.get('state', '')
    venue_name = venue_config['name']
    tz = pytz.timezone('America/Chicago')
    today = datetime.now(tz).date()
    days_out = venue_config.get('days_out', 365)
    end_date = today + timedelta(days=days_out)

    try:
        response = fetch_url(ical_url, timeout=15, headers={'User-Agent': 'Mozilla/5.0'})
        cal = Calendar.from_ical(response.content)
        all_events = recurring_ical_events.of(cal).between(today, end_date)
    except SiteError:
        raise
    except Exception as e:  # not a calendar: an error page
        raise SiteError('error_page', ical_url, detail=f"iCal feed unreadable: {type(e).__name__}") from e

    events = []

    for component in all_events:
        summary = str(component.get('SUMMARY', ''))
        summary_lower = summary.lower()

        # Skip unwanted events
        if any(phrase in summary_lower for phrase in [
            'food truck', 'food:'
        ]):
            continue

        # Get start datetime
        dtstart = component.get('DTSTART').dt

        if isinstance(dtstart, date) and not isinstance(dtstart, datetime):
            event_date = dtstart
            start_time = None
        else:
            if dtstart.tzinfo is None:
                dtstart = pytz.utc.localize(dtstart)
            dtstart = dtstart.astimezone(tz)
            event_date = dtstart.date()
            start_time = dtstart.strftime('%H:%M')
            if start_time == '00:00':
                start_time = None

        # Pre-filter private events; all others classified in batch after loop
        is_private = any(p in summary_lower for p in ['private party', 'closed for private', 'private event'])
        event_type = 'private_event' if is_private else None

        # Clean up summary prefix
        name = summary
        for prefix in ['MUSIC: ', 'Music: ', 'MUSIC:', 'Music:']:
            if name.startswith(prefix):
                name = name[len(prefix):]
                break
        # Ariat Arena titles carry their dates: "2026.12.31 Flatland Cavalry", "2027.01.15-02.06 FWSSR".
        name = re.sub(r'^\d{4}\.\d{2}\.\d{2}(-\d{2}(\.\d{2})?)?\s+', '', name)

        description = str(component.get('DESCRIPTION', '')) or None

        location = str(component.get('LOCATION', '')).strip()
        single_venue = venue_config.get('ics_single_venue')
        # A single-venue feed's LOCATION is just its own address, not a different venue.
        venue = venue_name if single_venue or not location else location.split(',')[0].strip()

        # Skip events from venues we already scrape directly — ICS data is lower quality
        # and would create duplicates. Compare against all non-ICS venue names and known aliases
        # (fuzzy matching alone misses nicknames like "Woodlands Pavilion" for "Cynthia Woods
        # Mitchell Pavilion" that don't share enough characters to clear the ratio threshold).
        # sub_venues covers the opposite case from aliases: distinct buildings within a complex
        # (e.g. Reliant Stadium within Reliant Park) that the ICS feed's LOCATION field reports
        # by their own specific name — low string similarity to the complex's own name, so they
        # need to be listed explicitly rather than caught by the fuzzy ratio check.
        #
        # Checked against the full LOCATION text too, not just its first comma-separated
        # segment (venue_lower) — some calendar entries put the venue name in a different
        # position (e.g. a street address first, venue name second), which venue_lower alone
        # would miss entirely even though the venue name is right there in the location string.
        venue_lower = venue.lower()
        location_lower = location.lower()
        scraped_names = []
        for v in VENUES.values():
            if is_aggregator(v) or v is venue_config:
                continue
            scraped_names.append(v['name'].lower())
            scraped_names.extend(a.lower() for a in v.get('aliases', []))
            scraped_names.extend(s.lower() for s in v.get('sub_venues', []))
        # A single-venue feed's venue string is our own name, so only LOCATION can name another
        # venue (the name check read "Ariat Arena" as "Reliant Arena", 2026-12-29).
        if any(
            (not single_venue and (venue_lower in sn or sn in venue_lower or
                                   SequenceMatcher(None, venue_lower, sn).ratio() >= 0.8)) or
            (location_lower and sn in location_lower)
            for sn in scraped_names
        ):
            print(f"  ↷ Skipping (already scraped venue): {venue} — {name.strip()}")
            continue

        event = {
            'name': name.strip(),
            'start_date': event_date.strftime('%Y-%m-%d'),
            'end_date': None,
            'multi_day': False,
            'start_time': start_time,
            'end_time': None,
            'doors_time': None,
            'venue': venue,
            'location': None,
            'city': city,
            'state': state,
            'price': None,
            'event_url': str(component.get('URL', '')) or None,
            'ticket_url': None,
            # The calendar's last link fallback; a multi-venue feed has no one venue page.
            'venue_url': (venue_config.get('venue_url') or venue_config.get('url')) if single_venue else None,
            'description': description,
            'genre': None,
            'event_type': event_type,
            'visible': False,
            'sold_out': False,
            'date_changed': False,
            'openers': None,
            'confidence': {}
        }
        events.append(event)

    assign_event_types(events, venue_config)  # auto_approve below needs the types now
    for event in events:
        # Never publicly visible either way, so there's no public-facing decision for a
        # human to make — auto-approve to keep formulaic civic/generic listings (e.g. City
        # Hall committee meetings) off the review queue instead of piling up unreviewed.
        event['auto_approve'] = not event['visible']
    print(f"  ✓ Fetched {len(events)} events from Google Calendar ICS")
    return events

# Stop reason and token counts of the latest LLM call; 'length'/'max_tokens' means the
# response hit the output cap and was cut off.
LAST_LLM_CALL = {}


def _note_llm(finish, input_tokens, output_tokens):
    LAST_LLM_CALL.update(finish=finish, input_tokens=input_tokens or 0, output_tokens=output_tokens or 0)


CLAUDE_MODELS = {'haiku': 'claude-haiku-5-5', 'claude': 'claude-sonnet-5-5'}


def parse_llm_json(text):
    """(object, note): the JSON object in a reply, and any prose the model wrote around it.
    Raises JSONDecodeError when there is no complete object (prose only, or cut off)."""
    text = text.replace('```json', '').replace('```', '').strip()
    start = re.search(r'\{\s*"events"', text) or re.search(r'\{', text)
    if not start:
        raise json.JSONDecodeError('no JSON object in reply', text, 0)
    obj, end = json.JSONDecoder().raw_decode(text, start.start())
    note = ' '.join(p.strip() for p in (text[:start.start()], text[end:]) if p.strip())
    return obj, note


def get_llm_response(system_prompt, user_prompt, llm=DEFAULT_LLM):
    """Route LLM request to the appropriate provider"""
    if llm == 'gpt4o':
        client = OpenAI(api_key=os.environ.get('OPENAI_API_KEY'))
        response = client.chat.completions.create(
            model="gpt-4o",
            temperature=0,
            max_tokens=16000,
            response_format={"type": "json_object"},
            messages=[
                {"role": "system", "content": system_prompt},
                {"role": "user", "content": user_prompt}
            ]
        )
        _note_llm(response.choices[0].finish_reason, response.usage.prompt_tokens, response.usage.completion_tokens)
        return json.loads(response.choices[0].message.content)

    elif llm == 'gpt4o-mini':
        client = OpenAI(api_key=os.environ.get('OPENAI_API_KEY'))
        response = client.chat.completions.create(
            model="gpt-4o-mini",
            temperature=0,
            max_tokens=16000,
            response_format={"type": "json_object"},
            messages=[
                {"role": "system", "content": system_prompt},
                {"role": "user", "content": user_prompt}
            ]
        )
        _note_llm(response.choices[0].finish_reason, response.usage.prompt_tokens, response.usage.completion_tokens)
        return json.loads(response.choices[0].message.content)

    elif llm in CLAUDE_MODELS:
        # Streamed: the SDK refuses non-streamed calls this large (HTTP timeout guard).
        # The SDK doesn't retry a stream that drops mid-response, so retry once here.
        import httpx
        client = anthropic.Anthropic(api_key=os.environ.get('ANTHROPIC_API_KEY'))
        for attempt in (1, 2):
            try:
                with client.messages.stream(
                    model=CLAUDE_MODELS[llm],
                    max_tokens=64000,
                    thinking={"type": "disabled"},
                    system=system_prompt,
                    messages=[{"role": "user", "content": user_prompt}]
                ) as stream:
                    response = stream.get_final_message()
                break
            except (httpx.TransportError, anthropic.APIConnectionError) as e:
                if attempt == 2:
                    raise
                print(f"  [llm] stream dropped ({type(e).__name__}), retrying in 15s")
                time.sleep(15)
        _note_llm(response.stop_reason, response.usage.input_tokens, response.usage.output_tokens)
        if response.stop_reason == 'refusal':
            raise ValueError(f"{CLAUDE_MODELS[llm]} declined the request")
        text = ''.join(b.text for b in response.content if b.type == 'text').strip()
        try:
            result, note = parse_llm_json(text)
        except json.JSONDecodeError:
            # Prose only: keep it as the note when no JSON started (a cut-off reply is just JSON).
            LAST_LLM_CALL['note'] = text if '{' not in text else ''
            raise
        LAST_LLM_CALL['note'] = note
        return result

    elif llm == 'groq':
        from groq import Groq
        client = Groq(api_key=os.environ.get('GROQ_API_KEY'))
        response = client.chat.completions.create(
            model="llama-3.1-70b-versatile",
            temperature=0,
            response_format={"type": "json_object"},
            messages=[
                {"role": "system", "content": system_prompt},
                {"role": "user", "content": user_prompt}
            ]
        )
        _note_llm(response.choices[0].finish_reason, response.usage.prompt_tokens, response.usage.completion_tokens)
        return json.loads(response.choices[0].message.content)

    else:
        raise ValueError(f"Unknown LLM provider: {llm}")

def extract_events_with_llm(page_text, venue_name, city, state, llm=DEFAULT_LLM):
    """Extract events using LLM"""
    if "White Oak" in venue_name:
        char_limit = 100000
    else:
        char_limit = 100000
    
    system_prompt = f"""You are an expert at extracting structured event data from venue websites. Today's date is {datetime.now().strftime('%Y-%m-%d')}.
Extract ALL events from the provided text into a JSON array. For each event:
- name: Full event name/title
- start_date: YYYY-MM-DD format (use 2026 for dates without year)
- end_date: YYYY-MM-DD format (use 2026 for dates without year, for date ranges or multiple dates for a single event, else null)
- doors_time: HH:MM format (24-hour) or null (look for times like "6:30pm", "7:00pm", "Doors: 7pm", etc.)
- start_time: HH:MM format (24-hour) (24-hour, Central Time - DO NOT CONVERT TIMEZONES) or null 
  IMPORTANT: If you see "8:00 PM" or "8pm", output "20:00" NOT "02:00"
  If you see "7:30 PM", output "19:30" NOT "01:30"
  DO NOT apply any timezone conversion. Keep times exactly as shown on the website.
  Multi-night events: If you see a date range instead of a single date (e.g. "Apr 17-18 Fri-Sat", "April 17 - 18" or "Apr 17/18") assume that each date in the range has a unique event with the same details posted for name, venue, time, etc.
- date_count: Number of consecutive days this event runs. 1 for single-night events, 2 for two nights, etc. For example 'March 29-31' = 3, 'Jun4-6' = 2, 'May 15' = 1.
- venue: "{venue_name}"
- city: "{city}"
- state: "{state}"
- price: Extract if mentioned, otherwise null
- ticket_url: Full URL if present
- description: Brief description if available
- genre: Music genre/category if discernible
- location: Specific room, stage, or area within the venue if mentioned (e.g. 'Main Stage', 'Upstairs', 'Lawn'), otherwise null
- event_type: Classify as one of: 'music', 'comedy', 'open_mic', 'happy_hour', 'performing_arts', 'arts', 'sports', 'civic', 'private_event', or 'other'. Use 'music' as default if unclear.
- confidence: Object with field-level confidence scores (0-1)
IMPORTANT: Look carefully for event times. They may appear as:
- "6:30pm" or "7:00pm"
- "Doors: 7pm, Show: 8pm"
- Times listed separately from event names
- Pay special attention to any numbers followed by "pm" or "am"
Return ONLY valid JSON with an "events" array."""

    user_prompt = f"Extract events from this page:\n\n{page_text[:char_limit]}"
    return get_llm_response(system_prompt, user_prompt, llm=llm)

# Characters to shift the LLM content split by, cycling back/none/forward by day of year.
SPLIT_SHIFT_CHARS = 1500
# Splits per venue name in this run, recorded in scrape_stats.
SPLIT_COUNTS = {}
# Cancellation checks skipped for missing too many rows (a partial read), per venue config name.
UNSTABLE_READS = {}
# LLM extraction calls, tokens and cut-off responses per venue name in this run.
LLM_STATS = {}
# This run, for scrape_runs and scrape_stats. source: the Railway service, SCRAPE_SOURCE, or 'manual'.
RUN = {'id': None, 'source': os.environ.get('RAILWAY_SERVICE_NAME') or os.environ.get('SCRAPE_SOURCE') or 'manual'}
# The venue being scraped: page characters fetched and whether an unchanged page skipped the LLM.
VENUE_RUN = {}

# Extraction prompt tiers, set per venue with "prompt_tier" (default full). Output is sensitive to
# the exact prompt text, down to whitespace (Arena, 2026-11-18): re-test with prompt_lab.py after edits.
FULL_FIELDS = """- name: Event name which may include music headliners, opening acts, etc. 
- start_date: YYYY-MM-DD format
- end_date: YYYY-MM-DD format 
- doors_time: HH:MM format (24-hour) or null
- start_time: HH:MM format (24-hour) or null
- end_time: HH:MM format (24-hour) or null
- price: Extract if mentioned, otherwise null
- ticket_url: if external ticketing url link is present, otherwise null
- event_url: if present, otherwise null
- description: Brief description
- event_type: Classify as one of: 'music', 'comedy', 'open_mic', 'happy_hour', 'performing_arts', 'arts', 'sports', 'civic', 'private_event', 'closure' (a notice that the venue is closed, e.g. for a holiday), or 'other'. Use 'music' as default if unclear.
- genre: Music genre/category if discernible
- location: Specific room, stage, or area within the venue if mentioned (e.g. 'Main Stage', 'Upstairs', 'Lawn'), otherwise null
- sold_out: true if event is sold out, false otherwise
- openers: Comma-separated list of opening acts if mentioned, otherwise null
"""
PROMPT_FIELDS = {
    'minimal': """- name
- start_date
- event_url
""",
    # The fields event_matching scores on.
    'scoring': """- name
- start_date
- start_time: HH:MM format (24-hour) or null
- doors_time: HH:MM format (24-hour) or null
- ticket_url
- event_url
- location: room or stage within the venue, or null
""",
}
# Multi-venue calendars ("aggregator": True): the full fields plus each event's own venue.
AGGREGATOR_FIELDS = """- venue_name: Name of the venue where this event takes place, as listed
- venue_address: Street address of that venue if listed, otherwise null
- series_url: Link to the event's series page if listed, otherwise null
"""
EXHIBITION_TYPE = ("'closure' (a notice that the venue is closed, e.g. for a holiday), 'exhibition' (an art "
                   "exhibition, museum exhibit or installation open to visit during venue hours over days or weeks; "
                   "not a one-time opening, talk, tour or class), or 'other'.")
# Aggregator prompt: the full fields with 'exhibition' added to event_type.
AGGREGATOR_EVENT_FIELDS = FULL_FIELDS.replace(
    "'closure' (a notice that the venue is closed, e.g. for a holiday), or 'other'.", EXHIBITION_TYPE)
assert AGGREGATOR_EVENT_FIELDS != FULL_FIELDS

def _record_llm(venue_name, n_events):
    call = dict(LAST_LLM_CALL)
    if not call:
        return
    st = LLM_STATS.setdefault(venue_name, {'calls': 0, 'input_tokens': 0, 'output_tokens': 0, 'truncated': 0, 'unparsed': 0,
                                           'notes': []})
    st['calls'] += 1
    st['unparsed'] += n_events is None
    st['input_tokens'] += call['input_tokens']
    st['output_tokens'] += call['output_tokens']
    cut = call['finish'] in ('length', 'max_tokens')
    st['truncated'] += cut
    print(f"  [llm] finish={call['finish']} in={call['input_tokens']} out={call['output_tokens']} "
          f"events={'unparsed' if n_events is None else n_events}{' CUT OFF' if cut else ''}")
    if call.get('note'):
        st['notes'].append(call['note'])
        print(f"  [llm] note: {call['note'][:500]}")


def extract_events_with_llm_raw(content, venue_name, venue_url, is_html=False, venue_instruction=None, llm=DEFAULT_LLM, _depth=0, prompt_tier='full'):
    """Extract events using LLM from text or HTML.

    venue/city/state are deliberately NOT part of the extraction schema — we already
    know them from config with certainty, so asking the LLM to echo them back only
    wastes output tokens and risks it drifting on the exact string (dangerous, since
    save_to_database does exact-string venue matching everywhere). They're set in code
    after extraction instead, the same way venue_url already is.

    Splits and retries on JSON truncation (a high event count can exceed the model's
    output token cap) rather than failing the whole venue outright. _depth guards
    against infinite recursion if a chunk keeps failing for an unrelated reason.
    """
    venue_note = f"\n\nVENUE NOTE: {venue_instruction}" if venue_instruction else ""
    intro = (f'You are an expert at extracting structured event data from venue websites. The name of this venue is '
             f'"{venue_name}", and it\'s website is "{venue_url}". Today\'s date is {datetime.now().strftime("%Y-%m-%d")}.')
    fields = FULL_FIELDS
    if prompt_tier == 'aggregator':
        intro = (f'You are an expert at extracting structured event data from multi-venue event calendars. '
                 f'This page is from "{venue_name}" ({venue_url}), a calendar that lists events at many different '
                 f'venues, so each event has its own venue. Today\'s date is {datetime.now().strftime("%Y-%m-%d")}. '
                 f"Don't apply any timezone conversion.")
        fields = AGGREGATOR_EVENT_FIELDS + AGGREGATOR_FIELDS
    if prompt_tier == 'full':
        # Trimmed 2026-11-03: the longer prompt (title-cleanup rules, date_changed, per-field
        # confidence) turned one misread date into a cascade at Arena Theatre.
        intro += " Don't apply any timezone conversion."
    system_prompt = f"""{intro}

Fields to extract:
{PROMPT_FIELDS.get(prompt_tier) or fields}{venue_note}
{"If parsing HTML, look in div classes, data attributes, and any structured elements containing event information." if is_html else ""}
Return ONLY valid JSON with an "events" array containing ALL events found."""
    if prompt_tier in PROMPT_FIELDS:
        # No blank placeholder lines: exact layout as tested (Arena flips on one blank line).
        html_hint = "\nIf parsing HTML, look in div classes, data attributes, and any structured elements containing event information." if is_html else ""
        system_prompt = f"""{intro}

Fields to extract:
{PROMPT_FIELDS[prompt_tier]}{venue_note}{html_hint}
Return ONLY valid JSON with an "events" array containing ALL events found."""
    user_prompt = f"Extract all events:\n\n{content}"
    LAST_LLM_CALL.clear()
    try:
        result = get_llm_response(system_prompt, user_prompt, llm=llm)
        _record_llm(venue_name, len(result.get('events', [])))
        return result
    except json.JSONDecodeError:
        _record_llm(venue_name, None)
        if _depth >= 3 or len(content) < 4000:
            raise
        print(f"  ⚠ LLM response truncated ({len(content)} chars sent) — splitting content and retrying")
        SPLIT_COUNTS[venue_name] = SPLIT_COUNTS.get(venue_name, 0) + 1
        # Shift the cut by day of year so an event straddling it is read whole on another run.
        offset = (datetime.now().timetuple().tm_yday % 3 - 1) * SPLIT_SHIFT_CHARS
        target = min(max(len(content) // 2 + offset, 1), len(content) - 1)
        split_at = content.rfind('\n', 0, target)
        if split_at <= 0:
            split_at = target
        result_a = extract_events_with_llm_raw(content[:split_at], venue_name, venue_url, is_html, venue_instruction, llm, _depth + 1, prompt_tier)
        result_b = extract_events_with_llm_raw(content[split_at:], venue_name, venue_url, is_html, venue_instruction, llm, _depth + 1, prompt_tier)
        # The event on each side of the cut may be a partial read, so drop both; the shifted
        # cut on a later run captures them whole.
        events_a = result_a.get('events', [])[:-1]
        events_b = result_b.get('events', [])[1:]
        return {'events': events_a + events_b}

def extract_pages(texts, venue, llm=DEFAULT_LLM):
    """LLM extraction over one or more page texts, one call each; events combined in page order."""
    events = []
    for text in texts:
        result = extract_events_with_llm_raw(
            text[:100000],
            venue_name=venue['name'],
            venue_url=venue.get('venue_url') or venue.get('url', ''),
            is_html=False,
            venue_instruction=venue.get('venue_instruction', ''),
            llm=llm,
            prompt_tier=venue.get('prompt_tier', 'full'))
        events.extend(result.get('events', []))
    return {'events': events}


def parse_white_oak_html(html):
    """Parse White Oak events directly from HTML"""
    from bs4 import BeautifulSoup
    import re
    
    soup = BeautifulSoup(html, 'html.parser')
    events = []
    
    # Find all event sections
    event_sections = soup.find_all('div', class_='tw-section')
    
    for section in event_sections:
        try:
            # Extract event name
            name_elem = section.find('div', class_='tw-name')
            if not name_elem or not name_elem.find('a'):
                continue
            name = name_elem.find('a').text.strip()
            
            # Extract date
            date_elem = section.find('span', class_='tw-event-date')
            month_elem = section.find('span', class_='tw-event-month')
            
            if not date_elem or not month_elem:
                continue
                
            day = date_elem.text.strip()
            month = month_elem.text.strip()
            
            # Convert month name to number
            month_map = {
                'January': '01', 'February': '02', 'March': '03', 'April': '04',
                'May': '05', 'June': '06', 'July': '07', 'August': '08',
                'September': '09', 'October': '10', 'November': '11', 'December': '12'
            }
            month_num = month_map.get(month, '01')
            
            # Extract location (Upstairs/Downstairs/Lawn)
            venue_elem = section.find('span', class_='tw-venue-name')
            venue_detail = venue_elem.text.strip() if venue_elem else None
            # Strip venue name prefix if present
            if venue_detail and ' - ' in venue_detail:
                location = venue_detail.split(' - ', 1)[1].strip()
            elif venue_detail and venue_detail.startswith('White Oak Music Hall '):
                location = venue_detail.replace('White Oak Music Hall ', '').strip()
            else:
                location = None
            
            # Extract ticket URL and year if available
            ticket_link = section.find('a', class_='tw-buy-tix-btn')
            # Also check image link for year
            image_link = section.find('a', attrs={'aria-label': True})
            ticket_url = ticket_link['href'] if ticket_link else None

            # Try to extract year from any link href
            year = str(datetime.now().year)
            for link in section.find_all('a', href=True):
                year_match = re.search(r'[-/](20\d{2})(?:[-/]|$)', link['href'])
                if year_match:
                    year = year_match.group(1)
                    break

            date = f"{year}-{month_num}-{day.zfill(2)}"
            
            # The show time sits in a link label or title ("... | 09 November 6:30 PM"). Since
            # about 2026-11-04 it's no longer on the ticket button, so check every link in the event.
            time_match = None
            for link in ([ticket_link] if ticket_link else []) + section.find_all('a'):
                for attr in ('aria-label', 'title'):
                    time_match = re.search(r'(\d{1,2}):(\d{2})\s*(AM|PM)', link.get(attr) or '')
                    if time_match:
                        break
                if time_match:
                    break
            
            start_time = None
            if time_match:
                hour = int(time_match.group(1))
                minute = time_match.group(2)
                ampm = time_match.group(3)
                
                if ampm == 'PM' and hour != 12:
                    hour += 12
                elif ampm == 'AM' and hour == 12:
                    hour = 0
                    
                start_time = f"{hour:02d}:{minute}"
            
            events.append({
                'name': name,
                'start_date': date,
                'end_date': None,
                'multi_day': False,
                'start_time': start_time,
                'end_time': None,
                'doors_time': None,
                'venue': 'White Oak Music Hall',
                'location': location,
                'city': 'Houston',
                'state': 'TX',
                'price': None,
                'ticket_url': ticket_url,
                'description': None,
                'genre': None,
                'confidence': {
                    'name': 1.0,
                    'start_date': 1.0,
                    'time': 0.8 if start_time else 0.0,
                    'price': 0.0,
                    'genre': 0.0
                }
            })
            
        except Exception as e:
            print(f"Error parsing event: {e}")
            continue

    return {'events': events}

def parse_mucky_duck_html(html):
    """Parse McGonigel's Mucky Duck events directly from HTML (Tessera plugin cards).

    Card dates omit the year entirely, so it's inferred by walking cards in document
    order (which is chronological) and bumping the year whenever data-month rolls
    backward — more reliable than asking an LLM to reason about the Dec->Jan wrap.
    """
    from bs4 import BeautifulSoup
    import re

    soup = BeautifulSoup(html, 'html.parser')
    events = []

    cards = soup.find_all('div', class_='tessera-show-card')

    current_year = datetime.now().year
    last_month = 0

    # Tags that describe show format/logistics rather than genre — keep these out
    # of the genre field so they don't pollute the dashboard's genre filter dropdown.
    non_genre_tag_pattern = re.compile(r'\d|\$|\b(am|pm|ticket|dinner|sing)\b', re.IGNORECASE)

    for card in cards:
        try:
            if 'd-none' in (card.parent.get('class') or []):  # retired listing, hidden on the page
                continue
            title_elem = card.find('h4', class_='card-title')
            if not title_elem:
                continue
            name = title_elem.get_text(strip=True)

            date_span = card.find('span', class_='date')
            month_num = card.get('data-month')
            if not date_span or not month_num:
                continue
            month_num = int(month_num)
            day_match = re.search(r'(\d{1,2})\s*$', date_span.get_text(strip=True))
            if not day_match:
                continue
            day = int(day_match.group(1))

            if month_num < last_month:
                current_year += 1
            last_month = month_num
            start_date = f"{current_year}-{month_num:02d}-{day:02d}"

            # First am/pm time mentioned is the door/showtime, matching how these
            # dinner-then-show listings are meant to be read (e.g. "6pm Dinner-8pm Sing").
            start_time = None
            times_elem = card.find('div', class_='tessera-showTimes')
            if times_elem:
                time_text = times_elem.get_text(strip=True)
                time_match = re.search(r'(\d{1,2})(?::(\d{2}))?\s*(am|pm)', time_text, re.IGNORECASE)
                if time_match:
                    hour = int(time_match.group(1))
                    minute = time_match.group(2) or '00'
                    ampm = time_match.group(3).lower()
                else:
                    # No am/pm suffix (e.g. "Showtime 8:30") — every show here is an
                    # evening slot, so a bare hour defaults to PM.
                    bare_match = re.search(r'(\d{1,2}):(\d{2})', time_text)
                    hour = int(bare_match.group(1)) if bare_match else None
                    minute = bare_match.group(2) if bare_match else None
                    ampm = 'pm'
                if hour is not None:
                    if ampm == 'pm' and hour != 12:
                        hour += 12
                    elif ampm == 'am' and hour == 12:
                        hour = 0
                    start_time = f"{hour:02d}:{minute}"

            link = card.find('a', href=True)
            event_url = link['href'] if link else None

            genre = None
            tags = card.get('data-tags', '').strip()
            if tags and not non_genre_tag_pattern.search(tags):
                genre = tags

            events.append({
                'name': name,
                'start_date': start_date,
                'end_date': None,
                'multi_day': False,
                'start_time': start_time,
                'end_time': None,
                'doors_time': None,
                'venue': "McGonigel's Mucky Duck",
                'location': None,
                'city': 'Houston',
                'state': 'TX',
                'price': None,
                'ticket_url': None,
                'event_url': event_url,
                'description': None,
                'genre': genre,
                'confidence': {
                    'name': 1.0,
                    'start_date': 1.0,
                    'time': 0.8 if start_time else 0.0,
                    'price': 0.0,
                    'genre': 0.8 if genre else 0.0
                }
            })

        except Exception as e:
            print(f"Error parsing event: {e}")
            continue

    return {'events': events}

def get_toyota_carousel_tickets(html):
    """Map event name -> real ticket_url from Toyota Center's "on sale now" carousel.

    The carousel is a separate widget from the main events grid, with its own clean
    name+ticket-link pairing per item — unlike the main grid, which has no ticket link at
    all for most concerts. The LLM extracting the whole flattened page text has to notice a
    name mentioned once in the main grid is the same event as a (correctly-linked) mention
    later in the carousel, across dozens of other events — confirmed unreliable in practice
    (e.g. MANÁ came back with Don Omar's real link, John Summit and Leanne Morgan both came
    back with Teddy Swims'). Parsing the carousel directly sidesteps that merge entirely.
    """
    from bs4 import BeautifulSoup

    soup = BeautifulSoup(html, 'html.parser')
    tickets = {}
    for item in soup.select('.owl-item .m-venueframework-eventslist__item'):
        title_el = item.select_one('.m-eventItem__title')
        ticket_el = item.select_one('a.tickets[href]')
        if title_el and ticket_el:
            tickets[title_el.get_text(strip=True).lower()] = ticket_el['href']
    return tickets

def pre_filter_dates(venue_name, page_text):
    """Extract and log new dates found on page vs DB - informational only"""
    import re
    conn = get_db_connection()
    c = conn.cursor()
    ph = '%s' if DATABASE_URL else '?'
    today = datetime.now().strftime('%Y-%m-%d')
    month_map = {
        'jan': '01', 'feb': '02', 'mar': '03', 'apr': '04',
        'may': '05', 'jun': '06', 'jul': '07', 'aug': '08',
        'sep': '09', 'oct': '10', 'nov': '11', 'dec': '12',
        'january': '01', 'february': '02', 'march': '03', 'april': '04',
        'june': '06', 'july': '07', 'august': '08', 'september': '09',
        'october': '10', 'november': '11', 'december': '12'
    }
    found_dates = set()
    for match in re.finditer(r'(jan|feb|mar|apr|may|jun|jul|aug|sep|oct|nov|dec\w*)\s+(\d{1,2})',
                             page_text.lower()):
        month_str = match.group(1)[:3]
        day = match.group(2).zfill(2)
        month_num = month_map.get(month_str)
        if month_num:
            event_date = f"2026-{month_num}-{day}"
            if event_date < today:
                event_date = f"2027-{month_num}-{day}"
            found_dates.add(event_date)
    if not found_dates:
        conn.close()
        return
    c.execute(f'''SELECT DISTINCT start_date FROM events
                 WHERE venue = {ph} AND start_date >= {ph}
                 AND status NOT IN ('rejected', 'canceled')''',
              (venue_name, today))
    db_dates = set(row[0] for row in c.fetchall())
    conn.close()
    new_dates = found_dates - db_dates
    if new_dates:
        print(f"  ℹ {len(new_dates)} potentially new date(s) detected")

def is_aggregator(cfg):
    """Sources listing events at many venues: city ICS feeds and aggregator page scrapes."""
    return em.is_multi_venue_feed(cfg) or bool((cfg or {}).get('aggregator'))


def route_aggregator_events(events, venue_key):
    """Give each aggregator listing its own venue: skipped at a venue we scrape, saved under a
    reference venue's name, or under the name as read and flagged new_venue."""
    scraped = {k: v for k, v in VENUES.items() if not is_aggregator(v)}
    kept, skipped = [], 0
    for ev in events:
        raw_name = (ev.pop('venue_name', None) or '').strip()
        address = (ev.pop('venue_address', None) or '').strip() or None
        kind, key, cfg = venue_registry.resolve(raw_name, address, scraped)
        if kind == 'scraped':
            skipped += 1
            print(f"  ↷ Skipping (scraped venue {key}): {raw_name} — {ev.get('name')}")
            continue
        if kind == 'reference' and cfg.get('skip'):
            continue
        if kind == 'reference':
            ev['venue'] = cfg['name']
            ev['venue_url'] = cfg.get('url', '')
            ev['location'] = ev.get('location') or venue_registry.room(raw_name, cfg)
            if cfg.get('city'):
                ev['city'] = cfg['city']
        else:
            ev['venue'] = raw_name or VENUES[venue_key]['name']
            ev['venue_url'] = ''
            ev['flags'] = ev.get('flags', []) + ['new_venue']
            if address:
                ev['venue_address'] = address
        kept.append(ev)
    print(f"  ✓ Aggregator: {len(kept)} kept, {skipped} at scraped venues skipped, "
          f"{sum('new_venue' in e.get('flags', []) for e in kept)} at unregistered venues")
    return kept


def _legacy_cancel(venue_key, events, dry_run):
    """Legacy cancellation, unless unified matching owns the venue (it cancels at save time)."""
    if dry_run or (MATCH_ENGINE == 'unified' and not is_city_calendar(venue_key)):
        return 0
    return check_canceled_events(venue_key, events)


def month_pages(venue):
    """{url: 'December 2026'} for this month and the next venue['months'] - 1."""
    now = datetime.now()
    pages = {}
    for i in range(venue.get('months', 2)):
        first = datetime(now.year + (now.month - 1 + i) // 12, (now.month - 1 + i) % 12 + 1, 1)
        pages[venue['month_url'].format(month=first.month, year=first.year,
                                        month_name=first.strftime('%B'))] = first.strftime('%B %Y')
    return pages


def scrape_venue(venue_key, mode='daily', llm=DEFAULT_LLM, dry_run=False):
    """Scrape a single venue with hash checking and mode support"""
    venue = VENUES[venue_key]

    print(f"\n{'='*60}")
    print(f"Scraping: {venue['name']} [{mode} mode]")
    print(f"{'='*60}")

    # These four branches bypass the LLM/hash-check path below entirely, and each
    # re-fetches live data on every single run regardless of mode (no hash-skip to
    # gate them). check_canceled_events is cheap (a DB comparison, no LLM call), so
    # unlike the hash-checked path below there's no reason to gate it on weekly mode
    # here — run it every time so a canceled/replaced show doesn't sit undetected
    # until someone notices.

    # Timely API venues — bypass Selenium + LLM entirely
    if venue.get('timely_calendar_id'):
        events = scrape_timely_api(venue, mode)
        return events, _legacy_cancel(venue_key, events, dry_run)

    # schema.org JSON-LD on the page; a bad read falls through to the page read below, which
    # reuses this fetch when it's the same single page
    prefetched = None
    if venue.get('jsonld_events'):
        events, prefetched = scrape_jsonld_venue(venue_key, venue)
        if events is not None:
            return events, _legacy_cancel(venue_key, events, dry_run)
        print("  ↪ Sending the page text to the LLM instead")

    # eventscalendar.co widget (Wix app), read by clicking through its weeks, no LLM
    if venue.get('eventscalendar_widget'):
        events = scrape_eventscalendar_venue(venue_key, venue)
        return events, _legacy_cancel(venue_key, events, dry_run)

    # SeeTickets venues — scrape with Selenium but parse with custom HTML parser, no LLM
    if venue.get('seetickets'):
        _, html = scrape_page(venue['url'], wait_time=venue.get('wait_time', 3),
                            scroll_count=venue.get('scroll_count', 1),load_more_id=venue.get('load_more_id'))
        events = parse_seetickets_html(html, venue)
        return events, _legacy_cancel(venue_key, events, dry_run)

    # AJAX venues — fetch all paginated HTML fragments and parse with LLM in one go
    if venue.get('ajax_url'):
        events = ajax_scrape(venue, mode)
        return events, _legacy_cancel(venue_key, events, dry_run)

    # Google Calendar ICS feed — bypass Selenium + LLM entirely
    if venue.get('ical_url'):
        events = scrape_google_ics(venue, mode)
        return events, _legacy_cancel(venue_key, events, dry_run)

    debug = venue_key in ['white_oak']
    scroll_count = venue.get('scroll_count', 1)

    # Handle paginated venues
    paged = venue.get('paginated') or venue.get('month_url')
    if paged:
        combined_text = ''
        max_pages = venue.get('max_pages', 10)  # Safety limit, applies per start URL
        next_page_selector = venue.get('next_page_selector', '#moreshowsbtn')
        # 'urls' (plural) covers sites that partition listings server-side into separate
        # sections with no combined view — e.g. Smart Financial Centre's ATG listing pages
        # are filtered by genre in the URL path itself (concert/comedy/dance/etc.), each
        # with its own pagination, and there's no "all genres" URL to fetch instead. Falls
        # back to the single 'url' for venues (like Improv) that just paginate one listing.
        start_urls = venue.get('urls') or [venue['url']]
        month_labels = {}
        if venue.get('month_url'):
            month_labels = month_pages(venue)
            start_urls = list(month_labels)
        total_pages_fetched = 0
        page_texts = []

        for start_url in start_urls:
            if venue.get('same_session'):
                # Next pages only load inside the session that opened the first one (See Tickets).
                texts, html = scrape_page(
                    start_url,
                    wait_time=venue.get('wait_time', 3),
                    debug=debug,
                    scroll_count=scroll_count,
                    wait_for=venue.get('wait_for'),
                    click_next=next_page_selector,
                    max_pages=max_pages,
                    **trim_options(venue)
                )
                page_texts.extend(texts)
                combined_text += '\n' + '\n'.join(texts)
                total_pages_fetched += len(texts)
                continue
            current_url = start_url
            page_num = 1
            while current_url and page_num <= max_pages:
                print(f"  Fetching page {page_num}: {current_url}")
                page_text, html = scrape_page(
                    current_url,
                    wait_time=venue.get('wait_time', 3),
                    debug=debug,
                    scroll_count=scroll_count,
                    load_more_id=venue.get('load_more_id'),
                    wait_for=venue.get('wait_for'),
                    **trim_options(venue)
                )
                if month_labels:
                    page_text = f"Calendar month: {month_labels[start_url]}\n{page_text}"
                combined_text += '\n' + page_text
                page_texts.append(page_text)
                total_pages_fetched += 1

                if month_labels:
                    break  # one page per month URL
                # Look for next page link
                soup = BeautifulSoup(html, 'html.parser')
                next_link = soup.select_one(next_page_selector)
                if next_link and next_link.get('href'):
                    current_url = urljoin(current_url, next_link['href'])
                    page_num += 1
                else:
                    break

        page_text = combined_text
        html = ''  # Not needed after pagination
        print(f"  ✓ Fetched {total_pages_fetched} pages across {len(start_urls)} start URL(s), {len(page_text)} total characters")

    elif prefetched:
        page_text, html = prefetched  # the JSON-LD read's fetch of this same page
    else:
        page_text, html = fetch_venue_page(venue, debug=debug)

    capture_page_if_requested(venue_key, page_text, html)

    # Hash check — skip LLM if content unchanged (not for onboard mode)
    content_hash = get_content_hash(page_text)
    stored_hash = get_stored_hash(venue_key)
    if mode != 'onboard' and content_hash == stored_hash:
        if not has_flagged_rows(venue_key):
            print(f"  ↷ No changes detected, skipping LLM")
            VENUE_RUN['skipped_unchanged'] = True
            return [], 0
        print(f"  ↻ Page unchanged, but events are flagged as possibly canceled: reading it again")
    print(f"  ✓ Content changed, processing with LLM")

    print(f"  ✓ Content changed, processing with LLM")

    # Log new dates detected (informational)
    pre_filter_dates(venue['name'], page_text)

    #Print html preview in dry run mode for debugging
    if dry_run:
        print(f"\n--- PAGE TEXT PREVIEW ---")
        print(page_text[:15000])
        print(f"--- END PREVIEW ---\n")

    # Use custom parsers for venues with reliable per-event HTML structure
    if venue_key == 'white_oak':
        events_data = parse_white_oak_html(html)
    elif venue_key == 'mucky_duck':
        events_data = parse_mucky_duck_html(html)
    else:
        # Paginated: one call per page. Given all pages at once, the model stopped after the
        # first (Improv 21 of 55 listings, Smart Financial 25 of 43, 2026-11-22).
        events_data = extract_pages(page_texts if paged else [page_text], venue, llm)

    events = events_data.get('events', [])
    print(f"  ✓ Found {len(events)} events")
    if venue.get('aggregator'):
        events = route_aggregator_events(events, venue_key)

    # Toyota Center's ticket_url can't be trusted from the LLM extraction at all (see
    # get_toyota_carousel_tickets) — rebuilt here directly from the carousel instead, once
    # per scrape rather than once per event.
    toyota_tickets = get_toyota_carousel_tickets(html) if venue_key == 'toyota_center' else None

    _site = urlparse(venue.get('url', ''))
    generic_links = {u.rstrip('/') for u in (venue.get('url'), venue.get('venue_url'),
                                             f"{_site.scheme}://{_site.netloc}" if _site.netloc else None) if u}
    strip_params = set(venue.get('strip_link_params', ()))
    for event in events:
        if strip_params:  # per-session tokens would make the same show's link differ every run
            for f in ('ticket_url', 'event_url'):
                if event.get(f):
                    parts = urlsplit(event[f])
                    event[f] = urlunsplit(parts._replace(query=urlencode(
                        [(k, v) for k, v in parse_qsl(parts.query, keep_blank_values=True) if k not in strip_params])))
        extracted = {f: event.get(f) for f in ('ticket_url', 'event_url')}
        if venue.get('aggregator'):  # venue and venue_url set by route_aggregator_events
            event['city'] = event.get('city') or venue['city']
            event['state'] = event.get('state') or venue['state']
        else:
            event['venue_url'] = venue.get('venue_url') or venue.get('url', '')
            event['venue'] = venue['name']
            event['city'] = venue['city']
            event['state'] = venue['state']
        if event.get('name'):
            event['name'] = strip_venue_reference(event['name'], event['venue'])
        # link_trust 'drop': this field never holds a per-show link here, so it isn't saved;
        # the calendar falls back to the other link or the venue page.
        for field, trust in venue.get('link_trust', {}).items():
            if trust == 'drop':
                event[field] = None
        # Toyota Center: NBA games have their own reliable, correctly-paired ticket link
        # directly in the main grid (tix.axs.com, confirmed unique per game) — only concerts
        # without one of those have to be cross-checked against the carousel, so this only
        # touches events whose extracted ticket_url already has the specific confirmed-
        # unreliable shape (a shop.axs.com short link, which is what a concert gets when the
        # LLM borrows the wrong carousel entry). Replaced with the carousel's verified value
        # if this event is in it, otherwise nulled — the LLM's own guess for those turned out
        # to be another event's real link, not just missing, so leaving it in place would be
        # worse than nulling it. Matched by containment, not equality — the carousel's own
        # tagline (e.g. "Vivir Sin Aire Tour") only exists in the carousel's markup, not the
        # main grid, so the LLM's final name ("MANÁ Vivir Sin Aire Tour") won't equal the
        # bare carousel title ("MANÁ") even though it's unambiguously the same event.
        if toyota_tickets is not None and event.get('ticket_url') and 'shop.axs.com' in event['ticket_url']:
            event_name_lower = event.get('name', '').strip().lower()
            event['ticket_url'] = next(
                (href for title, href in toyota_tickets.items() if title in event_name_lower),
                None
            )
        # Controls for save_to_database's URL-identity matching. Defaults preserve today's
        # behavior everywhere except event_url's date requirement (see dupe_use_start_date
        # below) — only flip a venue's dupe_use_start_date to False after confirming its
        # ticket_url/event_url is genuinely unique per occurrence (e.g. Heights Theater's
        # numeric Prekindle event ID). Getting this wrong the unsafe direction silently merges
        # distinct shows that share a reused link (a comic's profile page, a recurring weekly
        # show's template page — confirmed real cases at Improv Houston and Dan Electro's
        # respectively).
        event['dupe_use_ticket_url'] = venue.get('dupe_use_ticket_url', True)
        event['dupe_use_event_url'] = venue.get('dupe_use_event_url', True)
        # True (date required alongside the URL) is the safe default for BOTH fields. event_url
        # used to default to False here under the assumption an event_url is always per-occurrence
        # — Dan Electro's recurring weekly shows (Karaoke Mondays, etc.) reuse one templated
        # event_url across different real dates, disproving that assumption, so the safe default
        # is now uniform across both fields.
        event['dupe_use_start_date'] = venue.get('dupe_use_start_date', True)
        # Safe default False: only for venues confirmed to run multiple distinct shows with
        # similar titles on the same night (e.g. The Secret Group's 7pm/9pm/11pm showcases) —
        # for those, a differing start_time is treated as proof of separate events even when
        # names are near-identical. Wrong for most venues, where one show per night is the
        # norm and a real duplicate could coincidentally have a slightly different time typo.
        event['dupe_check_start_time'] = venue.get('dupe_check_start_time', False)
        # General per-venue URL cleanup: a regex pattern matched against the END of
        # ticket_url/event_url and stripped out. Added for Improv Houston, whose event-page
        # links embed a trailing numeric segment that looks like a per-event ID but isn't —
        # diffing the HTML of the same show under two different numbers turned up only the
        # ID itself changing (title tag, one meta ref), confirmed via a bogus ID still
        # resolving to the same page. That noise made every re-scrape look like a new URL,
        # corrupting both save_to_database's URL-match and check_canceled_events' url_match.
        # Regex (vs. a fixed char count or "strip back to the last /") because it only fires
        # on the shape it's meant for — e.g. Improv's r'\d+/$' leaves comic profile pages
        # (/houston/comic/<name>/, no trailing digits) untouched — and generalizes to
        # whatever the next venue's noise turns out to be (a tracking query string, an
        # affiliate suffix) by supplying a different pattern, no new code.
        event['strip_end_url'] = venue.get('strip_end_url')
        if event['strip_end_url']:
            if event.get('ticket_url'):
                event['ticket_url'] = re.sub(event['strip_end_url'], '', event['ticket_url'])
            if event.get('event_url'):
                event['event_url'] = re.sub(event['strip_end_url'], '', event['event_url'])
        # A link to the scraped page or the venue's own site carries nothing about this event;
        # the calendar falls back to venue_url anyway.
        for field in ('ticket_url', 'event_url'):
            if event.get(field) and event[field].rstrip('/') in generic_links:
                event[field] = None
        # Links as extracted, for unified matching: data corrections applied, legacy nulling not.
        # Toyota's carousel check is a correction, so its result stands even when it nulls.
        for field, value in extracted.items():
            if event.get(field) is None and value and not (venue_key == 'toyota_center' and field == 'ticket_url'):
                extracted[field] = re.sub(event['strip_end_url'], '', value) if event['strip_end_url'] else value
            else:
                extracted[field] = event.get(field)
        event['extracted_links'] = extracted

    # A ticket_url/event_url shared by 2+ differently-named events in this same scrape is a
    # strong signal of a generic/shared page (a seasonal campaign link, a venue-wide landing
    # page) rather than a genuine per-event identifier — null it for just those events, not
    # venue-wide, so a venue whose links are normally fine doesn't lose good data over one
    # promotional page. Keyed on name so a legitimately recurring show (same name, same link,
    # many real dates — see the `recurring` column) isn't caught by this. Confirmed real case:
    # Doc's Jazz Club's "christmas-at-docs-2026" campaign page landing in ticket_url for 19
    # different shows — the same root cause already fixed venue-wide for Miller Outdoor/Punch
    # Line/Heights Theater, but those venues' shared link was on EVERY event, not just a
    # seasonal subset, so a venue-wide link_trust drop would be too broad here.
    for field in ('ticket_url', 'event_url'):
        names_by_url = defaultdict(set)
        for event in events:
            if event.get(field):
                names_by_url[event[field]].add(event.get('name', ''))
        for event in events:
            if event.get(field) and len(names_by_url[event[field]]) > 1:
                event[field] = None

    # A hash change means the page's content moved for one of three reasons: a new
    # event, a changed event, or a canceled event — so whenever we've actually
    # processed changed content (any mode, not just weekly), check for all three.
    # The hash-check above already skipped this entirely if nothing changed.
    # A dry run must not flag or cancel anything.
    canceled_count = _legacy_cancel(venue_key, events, dry_run)

    # Update stored hash
    if not dry_run:
        update_stored_hash(venue_key, content_hash)

    return events, canceled_count

# Venues the Railway daily runs skip: only `--group local`, run from a home Mac, reaches them.
# The Railway weekly still tries them, to show whether they're still blocked.
LOCAL_GROUP = 'local'
# Venues with long crawl delays: only `--group polite` (its own overnight cron, no random delay) runs them.
POLITE_GROUP = 'polite'


def guarded_scrape(venue_key, mode, llm, dry_run):
    """scrape_venue, skipped while the venue is suspended; a block suspends it and a site error
    skips it for this run. Both are re-raised so scrape_stats logs them (error_kind)."""
    politeness.check_not_suspended(venue_key)
    try:
        events, canceled_count = scrape_venue(venue_key, mode=mode, llm=llm, dry_run=dry_run)
        assign_event_types(events or [], VENUES[venue_key], llm)
        return events, canceled_count
    except BlockedPageError as e:
        state = politeness.record_block(venue_key, str(e), url=str(e).rsplit(' at ', 1)[-1], run_id=RUN.get('id'))
        print(f"  ⏸ {VENUES[venue_key]['name']}: {state} after block ({politeness.origin()})")
        raise
    except SiteError as e:
        print(f"  ↷ {VENUES[venue_key]['name']}: site error, skipped this run ({e})")
        raise


def scrape_all_venues(mode='daily', llm=DEFAULT_LLM, auto_approve=False, group=None, dry_run=False):
    """Scrape all venues, save, and log stats per venue.

    group filters down to venues tagged with a matching schedule_group (e.g.
    "afternoon") — lets one Railway cron cover many venues on a shared schedule
    without a separate cron service per venue. Adding/moving a venue between
    schedules is then just a config edit, not new infra.
    """
    venue_keys = [k for k, v in VENUES.items() if v.get('schedule_group') != POLITE_GROUP
                  and (mode == 'weekly' or v.get('schedule_group') != LOCAL_GROUP) and not v.get('inactive')]
    if group:
        venue_keys = [k for k, v in VENUES.items() if v.get('schedule_group') == group and not v.get('inactive')]
        if not venue_keys:
            groups = sorted({v['schedule_group'] for v in VENUES.values() if v.get('schedule_group')})
            print(f"✗ No venues tagged with schedule_group '{group}'")
            print(f"  Available groups: {', '.join(groups) if groups else '(none configured)'}")
            return []

    all_events = []
    RUN['planned'] = len(venue_keys)
    for venue_key in venue_keys:
        VENUE_RUN.clear()
        VENUE_RUN['started'] = time.time()
        try:
            events, canceled_count = guarded_scrape(venue_key, mode, llm, dry_run)
            for e in events or []:
                e.setdefault('venue_key', venue_key)
            all_events.extend(events)
            VENUE_RUN['events_read'] = len(events or [])
            if events is not None and not dry_run:
                stats = save_to_database(events, mode=mode, auto_approve=auto_approve)
                log_scrape_stats(VENUES[venue_key]['name'], mode, stats, canceled_count + (stats or {}).get('canceled', 0))
        except politeness.VenueSuspended as e:
            print(f"\n⏸ Skipping {VENUES[venue_key]['name']}: {e}")
        except Exception as e:
            print(f"✗ Error scraping {VENUES[venue_key]['name']}: {e}")
            if not dry_run:
                try:
                    log_scrape_stats(VENUES[venue_key]['name'], mode, {}, 0, error=f"{type(e).__name__}: {e}",
                                     error_kind=error_kind(e))
                except Exception as log_err:
                    print(f"  ⚠ Could not record the failure: {log_err}")
    return all_events

# Longest date range expanded into nightly rows; longer ones are kept whole and flagged.
MAX_EXPANDED_NIGHTS = 7

# Bracketed title tags the LLM no longer strips: (Sold Out), [Rescheduled], (New Date), ...
SOLD_OUT_TAG = re.compile(r'\s*[\(\[]\s*sold\s*-?\s*out\s*[\)\]]\s*', re.I)
DATE_CHANGED_TAG = re.compile(r'\s*[\(\[]\s*(new\s+date|date\s+changed|rescheduled|postponed)\s*[\)\]]\s*', re.I)


COMEDY_GENRE = re.compile(r'comed|stand[- ]?up', re.I)


def normalize_comedy_genre(events):
    """Comedy is a type, not a genre: clear it, and retype other/civic rows as comedy.
    Music, open mic and performing arts keep their type; 'musical comedy' stays a genre."""
    for event in events:
        genre = event.get('genre') or ''
        if not COMEDY_GENRE.search(genre) or 'music' in genre.lower():
            continue
        if event.get('event_type') in (None, 'other', 'civic'):
            event['event_type'] = 'comedy'
        event['genre'] = None
    return events


def clean_title_tags(events):
    """Strip sold-out and date-change tags from titles and set the matching flags."""
    for event in events:
        name = event.get('name') or ''
        if SOLD_OUT_TAG.search(name):
            event['sold_out'] = True
            name = SOLD_OUT_TAG.sub(' ', name)
        if DATE_CHANGED_TAG.search(name):
            event['date_changed'] = True
            name = DATE_CHANGED_TAG.sub(' ', name)
        event['name'] = re.sub(r'\s{2,}', ' ', name).strip(' -–|')
    return events


def normalize_exhibitions(events):
    """An exhibition is one row for its run: its series page is its link, it has no show times,
    and end_date is at least the listed day. Other listings drop series_url."""
    for ev in events:
        series = ev.pop('series_url', None)
        if not em.is_exhibition(ev):
            continue
        if series:
            ev['event_url'] = series
            ev['series_page'] = True
        for f in ('doors_time', 'start_time', 'end_time'):
            ev[f] = None
        start = ev.get('start_date')
        if start and str(ev.get('end_date') or '')[:10] < start:
            ev['end_date'] = start
    return events


SERIES_MAX_PAGES = 4
SERIES_LOAD_TIMEOUT = 25
SERIES_REFRESH_DAYS = 3


def series_last_dates(urls, max_pages=SERIES_MAX_PAGES):
    """{series url: last listed date} from The Events Calendar series pages, following next
    links. One browser per page: the site challenges a second load in the same session.
    A url that fails is left out."""
    out = {}
    for series_url in urls:
        url, last = series_url, None
        try:
            for _ in range(max_pages):
                _, html = scrape_page(url, wait_time=4, load_timeout=SERIES_LOAD_TIMEOUT)
                soup = BeautifulSoup(html, 'html.parser')
                dates = [t['datetime'] for t in soup.select('time[datetime]')
                         if re.fullmatch(r'\d{4}-\d{2}-\d{2}', t['datetime'])]
                if not dates or (last and max(dates) <= last):
                    break
                last = max(dates)
                nxt = soup.select_one('a.tribe-events-c-nav__next[href]')
                if not nxt:
                    break
                url = urljoin(url, nxt['href'])
        except Exception as e:
            print(f"  ⚠ Series page failed ({series_url}): {e}")
        if last:
            out[series_url] = last
    return out


def fill_exhibition_end_dates(c, ph, events):
    """Run end from the series page, fetched for a new exhibition or once a listing comes within
    SERIES_REFRESH_DAYS of the stored end. end_date only ever grows."""
    need = {}
    for ev in events:
        if not (em.is_exhibition(ev) and ev.get('series_page') and ev.get('event_url')
                and (VENUES.get(ev.get('venue_key')) or {}).get('series_end_dates')):
            continue
        c.execute(f"SELECT MAX(end_date) FROM events WHERE event_url = {ph} AND event_type = 'exhibition'",
                  (ev['event_url'],))
        stored = c.fetchone()[0]
        stored = str(stored)[:10] if stored else None
        if stored:
            refresh_from = (datetime.strptime(stored, '%Y-%m-%d').date()
                            - timedelta(days=SERIES_REFRESH_DAYS)).isoformat()
            if (ev.get('start_date') or '') < refresh_from:
                continue
        need.setdefault(ev['event_url'], []).append(ev)
    if not need:
        return
    lasts = series_last_dates(list(need))
    for url, evs in need.items():
        for ev in evs:
            if lasts.get(url, '') > str(ev.get('end_date') or ''):
                ev['end_date'] = lasts[url]
    print(f"  ✓ Exhibition run ends: {len(lasts)} of {len(need)} series pages read")


def is_overnight_show(event):
    """A next-day end date with an end time before the start time is one show past midnight
    (8 PM - 2 AM), not two nights (Dan Electro's, Texas Rodeo Saloon, Jackie's NYE)."""
    start, end = event.get('start_date'), event.get('end_date')
    start_t, end_t = em._minutes(event.get('start_time')), em._minutes(event.get('end_time'))
    if not (start and end) or start_t is None or end_t is None or end_t >= start_t:
        return False
    try:
        nights = (datetime.strptime(str(end)[:10], '%Y-%m-%d') - datetime.strptime(start, '%Y-%m-%d')).days
    except ValueError:
        return False
    return nights == 1


def expand_multi_night_events(events):
    """Expand a date-range event into one row per night, unless the venue is
    configured to allow genuine multi-day continuous events (allows_multi_day).

    The LLM's own multi_day flag has proven unreliable exactly where it matters
    most: venues where a date range means separate nightly bookings (a comedian's
    multi-night comedy-club run), not one continuous event like a festival or expo.
    So this doesn't trust that flag — it goes by venue config instead.
    """
    venue_allows_multi_day = {v['name']: v.get('allows_multi_day', False) for v in VENUES.values()}
    expanded = []
    for event in events:
        if is_overnight_show(event):
            event['end_date'] = None
        start = event.get('start_date')
        end = event.get('end_date')
        if start and end and str(end)[:10] != start and not venue_allows_multi_day.get(event.get('venue'), False) \
                and not em.is_exhibition(event):
            try:
                start_d = datetime.strptime(start, '%Y-%m-%d').date()
                end_d = datetime.strptime(str(end)[:10], '%Y-%m-%d').date()
            except ValueError:
                expanded.append(event)
                continue
            # A run longer than a week is more likely a misread range than nightly shows
            # (Cactus Cafe 2026-08-01, Arena 2026-11-03): keep one row and flag it for review.
            if (end_d - start_d).days + 1 > MAX_EXPANDED_NIGHTS:
                event['multi_day'] = False
                event.setdefault('flags', []).append('long_range')
                expanded.append(event)
                continue
            day = start_d
            while day <= end_d:
                night_event = dict(event)
                night_event['start_date'] = day.strftime('%Y-%m-%d')
                night_event['end_date'] = None
                night_event['multi_day'] = False
                expanded.append(night_event)
                day += timedelta(days=1)
        else:
            # multi_day comes from venue config, not the LLM: a range kept unexpanded is one continuous event.
            event['multi_day'] = bool(start and end and str(end)[:10] != start)
            expanded.append(event)
    return expanded

# ---------- unified matching, shadow mode (see event_matching.py) ----------

# Legacy cancellation result per venue_key, captured so shadow mode can compare against it.
LAST_CANCEL_CHECK = {}

MATCH_ROW_COLS = ('id', 'name', 'start_date', 'end_date', 'start_time', 'doors_time', 'location', 'ticket_url',
                  'event_url', 'review_status', 'event_status', 'recurring', 'duplicate_of_id', 'venue', 'source',
                  'cancel_flagged_at', 'event_type')


def _load_match_rows(c, venues, since, keys=()):
    """Candidate rows by venue name. Rows a venue's own scraper wrote (source = its key) are
    also filed under its current name, so a display-name rename doesn't orphan them."""
    if not venues:
        return {}
    ph = '%s'
    keys = [k for k in keys if k]
    key_clause = f" OR source IN ({', '.join([ph] * len(keys))})" if keys else ''
    c.execute(f'''SELECT {', '.join(MATCH_ROW_COLS)} FROM events
                  WHERE (venue IN ({', '.join([ph] * len(venues))}){key_clause})
                  AND (start_date >= {ph} OR (event_type = 'exhibition' AND end_date >= {ph}))''',
              list(venues) + keys + [since, since])
    rows_by_venue = {}
    for r in c.fetchall():
        row = dict(zip(MATCH_ROW_COLS, r))
        venue = row['venue']
        if venue not in venues and row['source'] in VENUES:
            venue = VENUES[row['source']]['name']
        rows_by_venue.setdefault(venue, []).append(row)
    return rows_by_venue


def shadow_decide(c, events):
    """Run the unified scorer over a save batch against the pre-batch DB state. Never raises."""
    try:
        since = (datetime.now().date() - timedelta(days=em.HISTORY_DAYS + 1)).isoformat()
        rows_by_venue = _load_match_rows(c, {e.get('venue') for e in events if e.get('venue')}, since,
                                         {e.get('venue_key') for e in events})
        decisions, claimed, best_against, anomalies = em.decide_batch(events, rows_by_venue, VENUES)
        for venue, found in anomalies.items():
            print(f"  ⚠ Shadow matching anomalies at {venue}: {', '.join(found)}")
        return {'decisions': decisions, 'claimed': claimed, 'best_against': best_against,
                'rows_by_venue': rows_by_venue, 'anomalies': anomalies}
    except Exception as e:
        print(f"  ⚠ Shadow matching failed (legacy path unaffected): {e}")
        return None


def _ensure_match_log(c):
    c.execute('''CREATE TABLE IF NOT EXISTS match_log
                 (id SERIAL PRIMARY KEY, logged_at TEXT, mode TEXT, kind TEXT, venue TEXT, venue_key TEXT,
                  event_name TEXT, start_date TEXT, start_time TEXT,
                  shadow_decision TEXT, shadow_target TEXT, shadow_score INTEGER, parts TEXT,
                  runner_up_id TEXT, runner_up_score INTEGER, reason TEXT,
                  legacy_outcome TEXT, legacy_target INTEGER, legacy_new_id INTEGER,
                  agree BOOLEAN, detail TEXT)''')


def shadow_log(c, events, shadow, legacy_outcomes, mode):
    """Log shadow vs legacy decisions for one batch, plus a cancellation comparison per
    directly scraped venue. Never raises."""
    if not shadow or not events:
        return
    try:
        _ensure_match_log(c)
        now = datetime.now().isoformat()
        postponement_targets = set()
        for d, ev, lo in zip(shadow['decisions'], events, legacy_outcomes):
            agree = em.agrees(d, lo) if lo else None
            lo = lo or {'outcome': 'unified' if unified_owns(ev) else 'unknown'}
            if d['decision'] == 'review' and d.get('reason') == 'possible_postponement':
                postponement_targets.add(d['target_id'])
            c.execute('''INSERT INTO match_log (logged_at, mode, kind, venue, venue_key, event_name, start_date,
                         start_time, shadow_decision, shadow_target, shadow_score, parts, runner_up_id,
                         runner_up_score, reason, legacy_outcome, legacy_target, legacy_new_id, agree, detail)
                         VALUES (%s,%s,'save',%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s)''',
                      (now, mode, ev.get('venue'), ev.get('venue_key'), ev.get('name'), ev.get('start_date'),
                       ev.get('start_time'), d['decision'],
                       None if d['target_id'] is None else str(d['target_id']), d['score'],
                       json.dumps(d['parts']) if d['parts'] else None,
                       None if d['runner_up_id'] is None else str(d['runner_up_id']), d['runner_up_score'],
                       d.get('reason'), lo.get('outcome'), lo.get('target_id'), lo.get('new_id'),
                       agree,
                       json.dumps({k: v for k, v in (('recurring', d.get('recurring')),
                                                     ('anomalies', shadow['anomalies'].get(ev.get('venue'))))
                                   if v}) or None))

        today = datetime.now().date().isoformat()
        for venue_key in {e.get('venue_key') for e in events if e.get('venue_key')}:
            legacy = LAST_CANCEL_CHECK.get(venue_key)
            if legacy is None or legacy.get('skipped') or is_aggregator(VENUES.get(venue_key)):
                continue
            venue = VENUES.get(venue_key, {}).get('name')
            legacy_missing = set(legacy.get('missing', []))
            active = [r for r in shadow['rows_by_venue'].get(venue, [])
                      if r['start_date'] >= today and r['review_status'] in ('pending', 'approved')
                      and (r['event_status'] != 'canceled' or r['id'] in legacy_missing)]
            shadow_missing = set(em.missing_rows(active, shadow['claimed'], shadow['best_against'],
                                                 postponement_targets))
            c.execute('''INSERT INTO match_log (logged_at, mode, kind, venue, venue_key, agree, detail)
                         VALUES (%s,%s,'cancel',%s,%s,%s,%s)''',
                      (now, mode, venue, venue_key, shadow_missing == legacy_missing,
                       json.dumps({'shadow_missing': sorted(shadow_missing),
                                   'legacy_missing': sorted(legacy_missing),
                                   'legacy_over_cap': legacy.get('over_cap', False)})))
    except Exception as e:
        print(f"  ⚠ Shadow logging failed (legacy path unaffected): {e}")
        c.connection.rollback()


def match_report(days=7):
    """Agreement between the unified scorer (shadow) and the legacy path. Read-only."""
    conn = get_db_connection()
    c = conn.cursor()
    since = (datetime.now() - timedelta(days=days)).isoformat()
    c.execute('''SELECT shadow_decision, legacy_outcome, agree, COUNT(*) FROM match_log
                 WHERE kind = 'save' AND logged_at >= %s AND shadow_decision != 'excluded'
                 GROUP BY 1,2,3 ORDER BY 4 DESC''', (since,))
    rows = c.fetchall()
    total = sum(r[3] for r in rows)
    agreed = sum(r[3] for r in rows if r[2])
    print(f"\n=== Match report, last {days} days: {agreed}/{total} decisions agree ===")
    for sd, lo, ag, n in rows:
        print(f"  {'✓' if ag else '✗'} shadow={sd:16} legacy={lo:18} {n}")
    c.execute('''SELECT venue, event_name, start_date, start_time, shadow_decision, shadow_target, shadow_score,
                        parts, reason, legacy_outcome, legacy_target
                 FROM match_log WHERE kind = 'save' AND logged_at >= %s AND NOT agree
                 ORDER BY venue, start_date''', (since,))
    print("\n--- Disagreements ---")
    for r in c.fetchall():
        print(f"  [{r[0]}] {r[2]} {r[3] or ''} {r[1]}")
        print(f"      shadow {r[4]} → {r[5]} score={r[6]} {r[8] or ''} {r[7] or ''}")
        print(f"      legacy {r[9]} → {r[10]}")
    c.execute('''SELECT venue, agree, detail FROM match_log
                 WHERE kind = 'cancel' AND logged_at >= %s ORDER BY logged_at''', (since,))
    cancel_rows = c.fetchall()
    print(f"\n--- Cancellation: {sum(1 for r in cancel_rows if r[1])}/{len(cancel_rows)} venue runs agree ---")
    for venue, ag, detail in cancel_rows:
        if not ag:
            d = json.loads(detail)
            print(f"  [{venue}] shadow missing {d['shadow_missing']} vs legacy missing {d['legacy_missing']}")
    conn.close()


def check_arena_dates():
    """Read-only: compare each active future Arena row's date with the date the venue's own
    link carries (/event/MMDDYY-). Verification only; nothing is corrected."""
    conn = get_db_connection()
    c = conn.cursor()
    today = datetime.now().date().isoformat()
    c.execute("""SELECT id, name, start_date, status, created_at, ticket_url, event_url FROM events
                 WHERE venue = %s AND start_date >= %s AND status IN ('pending', 'approved', 'possible_duplicate')
                 ORDER BY start_date""", (VENUES['arena_theatre']['name'], today))
    rows = c.fetchall()
    conn.close()
    wrong, no_link = [], 0
    for rid, name, sd, status, created, tu, eu in rows:
        m = re.search(r'/event/(\d{2})(\d{2})(\d{2})-', eu or tu or '')
        if not m:
            no_link += 1
            continue
        link_date = f"20{m.group(3)}-{m.group(1)}-{m.group(2)}"
        if link_date != sd:
            wrong.append((rid, status, sd, link_date, (created or '')[:10], name))
    print(f"\n=== Arena date check: {len(wrong)} of {len(rows)} active rows disagree with their link "
          f"({no_link} have no link) ===")
    for rid, status, sd, link_date, created, name in wrong:
        print(f"  #{rid} [{status}] stored {sd}, link says {link_date}, created {created}: {name}")
    return wrong


def leak_report(write=False):
    """Same-venue, same-date active pairs scoring 55+ with no duplicate link between them;
    each is a duplicate the save path let through. City calendar venues are skipped.
    write=True records each directly scraped venue's count in scrape_stats for venue health."""
    conn = get_db_connection()
    c = conn.cursor()
    today = datetime.now().date().isoformat()
    c.execute(f'''SELECT {', '.join(MATCH_ROW_COLS)} FROM events
                  WHERE start_date >= %s AND review_status IN ('pending', 'approved')
                  AND event_status != 'canceled' ''', (today,))
    rows = [dict(zip(MATCH_ROW_COLS, r)) for r in c.fetchall()]
    conn.close()
    key_by_name = {v['name']: k for k, v in VENUES.items()}
    groups = {}
    for r in rows:
        groups.setdefault((r['venue'], r['start_date']), []).append(r)
    per_venue = {}
    leaks = []
    for (venue, _), group in groups.items():
        if len(group) < 2 or venue not in key_by_name or em.is_multi_venue_feed(VENUES[key_by_name[venue]]):
            continue
        profile = em.venue_profile(VENUES.get(key_by_name.get(venue)))
        ctx = {'profile': profile, 'batch_ignored': set(), 'pool': group}
        for i in range(len(group)):
            for j in range(i + 1, len(group)):
                a, b = group[i], group[j]
                if a['duplicate_of_id'] == b['id'] or b['duplicate_of_id'] == a['id'] \
                        or em.is_exhibition(a) != em.is_exhibition(b):
                    continue
                total, parts = em.score(a, b, ctx)
                if total >= em.REVIEW_AT:
                    per_venue[venue] = per_venue.get(venue, 0) + 1
                    leaks.append((total, venue, a, b, parts))
    print(f"\n=== Leak report: {len(leaks)} unlinked active pairs scoring {em.REVIEW_AT}+ ===")
    for venue, n in sorted(per_venue.items(), key=lambda x: -x[1]):
        print(f"  {n:4}  {venue}")
    for total, venue, a, b, parts in sorted(leaks, key=lambda x: -x[0])[:40]:
        print(f"  {total:4} [{venue}] {a['start_date']} #{a['id']} '{a['name']}' ~ #{b['id']} '{b['name']}' {parts}")
    if write:
        conn = get_db_connection()
        c = conn.cursor()
        c.execute("ALTER TABLE scrape_stats ADD COLUMN IF NOT EXISTS leak_pairs INTEGER")
        for key, v in VENUES.items():
            if em.is_multi_venue_feed(v):
                continue
            c.execute('''INSERT INTO scrape_stats (scrape_date, venue, scrape_mode, total_scraped, new_events, leak_pairs)
                         VALUES (%s, %s, 'leak_monitor', 0, 0, %s)''', (today, v['name'], per_venue.get(v['name'], 0)))
        conn.commit()
        conn.close()
    return per_venue


# ---------- unified matching, live writes (MATCH_ENGINE=unified) ----------

# unified (default): scorer decisions are written. shadow: logged only, legacy writes.
# legacy: scorer off. Multi-venue city calendar feeds always use the legacy path.
MATCH_ENGINE = os.environ.get('MATCH_ENGINE', 'unified').strip().lower()

VISIBLE_TYPES = ('music', 'comedy', 'performing_arts', 'arts', 'sports', 'film')
UPDATE_TEXT_FIELDS = ('name', 'start_date', 'end_date', 'doors_time', 'start_time', 'end_time', 'price',
                      'ticket_url', 'event_url', 'description', 'genre', 'location', 'openers')
LINK_FIELD_NAMES = ('ticket_url', 'event_url')


def is_city_calendar(venue_key):
    """Multi-venue aggregator feeds: excluded from unified matching (CLAUDE.md to-do)."""
    cfg = VENUES.get(venue_key) or {}
    return bool(cfg.get('ical_url')) and not cfg.get('ics_single_venue')


def unified_owns(event):
    return MATCH_ENGINE == 'unified' and event.get('venue_key') and not is_city_calendar(event.get('venue_key'))


def _row_values(c, ph, row_id, fields):
    c.execute(f"SELECT {', '.join(fields)} FROM events WHERE id = {ph}", (row_id,))
    r = c.fetchone()
    return dict(zip(fields, r)) if r else None


def _apply_update(c, ph, event, row_id, stats):
    """Copy the listing's non-empty details onto an existing row; a null end_date also clears
    the row's. A canceled row comes back as scheduled and pending review; a tentative one is cleared."""
    fields = UPDATE_TEXT_FIELDS + ('multi_day', 'sold_out', 'date_changed', 'event_status', 'cancel_flagged_at')
    # start_date is in UPDATE_TEXT_FIELDS; its old value goes to prev_start_date.
    row = _row_values(c, ph, row_id, fields)
    if row is None:
        return
    changes = {}
    for f in UPDATE_TEXT_FIELDS:
        v = event.get(f)
        if v not in (None, '') and str(v) != str(row[f] or ''):
            changes[f] = v
    # A null is a single-day read; an absent field (scoring/minimal prompt tiers) says nothing.
    if 'end_date' in event:
        if not event['end_date'] and row['end_date']:
            changes['end_date'] = None
        if 'multi_day' in event and bool(event['multi_day']) != bool(row['multi_day']):
            changes['multi_day'] = bool(event['multi_day'])
    if 'sold_out' in event and bool(event['sold_out']) != bool(row['sold_out']):
        changes['sold_out'] = bool(event['sold_out'])
    if event.get('date_changed') and not row['date_changed']:
        changes['date_changed'] = True
    if row['event_status'] == 'canceled':
        changes.update(event_status='scheduled', review_status='pending')
    # Only structured sources (JSON-LD) state a status; an LLM listing leaves a postponed row alone.
    listed = event.get('event_status')
    if listed == 'postponed' and row['event_status'] != 'postponed':
        changes['event_status'] = 'postponed'
    elif listed == 'scheduled' and row['event_status'] == 'postponed':
        changes['event_status'] = 'scheduled'
    if row['cancel_flagged_at']:
        changes['cancel_flagged_at'] = None
    if not changes:
        return
    sets = [f'{k} = {ph}' for k in changes]
    if 'start_date' in changes:
        # Counts date moves per row; a row whose date keeps moving is an unstable read.
        sets += ['date_change_count = COALESCE(date_change_count, 0) + 1', f'prev_start_date = {ph}']
    c.execute(f"UPDATE events SET {', '.join(sets)} WHERE id = {ph}",
              list(changes.values()) + ([row['start_date']] if 'start_date' in changes else []) + [row_id])
    for f, v in changes.items():
        if f not in ('description', 'cancel_flagged_at', 'review_status'):
            log_change(c, ph, row_id, event.get('venue'), f, row.get(f), v)
    if row['cancel_flagged_at']:
        log_change(c, ph, row_id, event.get('venue'), 'tentative', 'flagged', 'cleared')
    stats['updated'] += 1
    if 'name' in changes:
        stats['content_changes'] += 1
    if 'start_date' in changes:
        stats['date_corrections'] += 1
    if any(f in changes for f in LINK_FIELD_NAMES):
        stats['link_changes'] += 1
    label = f"{event.get('name')}"
    print(f"  ↻ Updated #{row_id} ({', '.join(k for k in changes if k not in ('cancel_flagged_at',))}): {label}")


def _apply_exhibition_update(c, ph, event, row_id, stats):
    """A listing of a known exhibition run: end_date only grows; nothing else changes."""
    row = _row_values(c, ph, row_id, ('start_date', 'end_date'))
    if row is None:
        return
    old = str(row['end_date'] or row['start_date'] or '')[:10]
    new = max(str(event.get('end_date') or ''), str(event.get('start_date') or ''))[:10]
    if new <= old:
        return
    c.execute(f"UPDATE events SET end_date = {ph} WHERE id = {ph}", (new, row_id))
    log_change(c, ph, row_id, event.get('venue'), 'end_date', row['end_date'], new)
    stats['updated'] += 1
    print(f"  ↻ Exhibition #{row_id} runs through {new}: {event.get('name')}")


def log_change(c, ph, event_id, venue, field, old, new):
    """One row per field a scrape changed, for the scrape check."""
    c.execute(f"INSERT INTO event_changes (logged_at, run_id, event_id, venue, field, old_value, new_value) "
              f"VALUES ({ph}, {ph}, {ph}, {ph}, {ph}, {ph}, {ph})",
              (datetime.utcnow().isoformat(), RUN['id'], event_id, venue, field,
               None if old is None else str(old)[:500], None if new is None else str(new)[:500]))


def _apply_insert(c, ph, event, auto_approve, duplicate_of_id, recurring, stats):
    event_type = event.get('event_type', 'music')
    cfg = VENUES.get(event.get('venue_key')) or {}
    approve = (auto_approve or cfg.get('auto_approve', False)) and duplicate_of_id is None \
        and 'long_range' not in event.get('flags', []) \
        and not (event.get('end_date') and str(event['end_date'])[:10] != event.get('start_date'))
    review_status = 'approved' if approve else 'pending'
    event_status = 'postponed' if event.get('event_status') == 'postponed' else 'scheduled'
    status = legacy_status(review_status, event_status, duplicate_of_id)
    c.execute(f'''INSERT INTO events
                  (name, start_date, end_date, doors_time, start_time, end_time, multi_day, venue, location,
                   city, state, price, ticket_url, event_url, venue_url, description, genre, confidence,
                   status, review_status, event_status, created_at, event_type, visible, sold_out,
                   date_changed, openers, duplicate_of_id, flags, source, recurring)
                  VALUES ({', '.join([ph] * 31)})''',
              (event['name'], event.get('start_date'), event.get('end_date'), event.get('doors_time'),
               event.get('start_time'), event.get('end_time'), event.get('multi_day', False), event['venue'],
               event.get('location'), event.get('city', ''), event.get('state', ''), event.get('price'),
               event.get('ticket_url'), event.get('event_url'), event.get('venue_url', ''),
               event.get('description'), event.get('genre'), json.dumps(event.get('confidence', {})),
               status, review_status, event_status, datetime.now().isoformat(), event_type,
               event_type in VISIBLE_TYPES, event.get('sold_out', False), event.get('date_changed', False),
               event.get('openers'), duplicate_of_id, json.dumps(event.get('flags', [])),
               event.get('venue_key'), recurring))
    if duplicate_of_id is not None:
        stats['flagged'] += 1
        print(f"  ⚠ Review (linked to #{duplicate_of_id}): {event['name']}")
    else:
        stats['inserted'] += 1


def _apply_listed_cancel(c, ph, event, row_id, stats):
    row = _row_values(c, ph, row_id, ('event_status', 'review_status', 'name', 'start_date'))
    if row is None or row['event_status'] == 'canceled' or row['review_status'] == 'rejected':
        return
    c.execute(f"UPDATE events SET event_status = 'canceled', cancel_flagged_at = NULL WHERE id = {ph}", (row_id,))
    log_change(c, ph, row_id, event.get('venue'), 'event_status', row['event_status'], 'canceled')
    stats['canceled'] += 1
    print(f"  ✗ Canceled by the venue: #{row_id} {row['name']} on {row['start_date']}")


def apply_unified(c, ph, events, shadow, auto_approve, stats):
    """Write the scorer's decision for every event unified matching owns."""
    for d, ev in zip(shadow['decisions'], events):
        if not unified_owns(ev):
            continue
        try:
            decision, target = d['decision'], d['target_id']
            target = int(target) if isinstance(target, int) or (isinstance(target, str) and target.isdigit()) else None
            if ev.get('event_status') == 'canceled':
                # The venue says canceled: cancel the matched row now; never insert or review one.
                if decision in ('update', 'reschedule') and target is not None:
                    _apply_listed_cancel(c, ph, ev, target, stats)
                stats['skipped'] += 1
            elif decision == 'update' and target is not None and em.is_exhibition(ev):
                _apply_exhibition_update(c, ph, ev, target, stats)
                stats['skipped'] += 1
            elif decision in ('update', 'reschedule') and target is not None:
                _apply_update(c, ph, ev, target, stats)
                stats['skipped'] += 1
            elif decision == 'review':
                _apply_insert(c, ph, ev, auto_approve, target, None, stats)
            elif decision == 'insert':
                _apply_insert(c, ph, ev, auto_approve, None, d.get('recurring'), stats)
            else:  # batch_duplicate, skip_rejected, excluded, or an update aimed at a same-batch listing
                stats['skipped'] += 1
        except Exception as e:
            print(f"  ✗ Unified write failed for {ev.get('name')}: {e}")


def has_flagged_rows(venue_key):
    """Whether the venue has active future rows flagged as possibly canceled. Their second miss
    needs a read, so the unchanged-page skip doesn't apply."""
    venue = VENUES[venue_key]
    if MATCH_ENGINE != 'unified' or is_aggregator(venue) or is_city_calendar(venue_key):
        return False
    names = [venue['name']] + list(venue.get('sub_venues') or [])
    ph = '%s' if DATABASE_URL else '?'
    conn = get_db_connection()
    try:
        c = conn.cursor()
        c.execute(f'''SELECT 1 FROM events WHERE venue IN ({', '.join([ph] * len(names))})
                      AND cancel_flagged_at IS NOT NULL AND start_date >= {ph}
                      AND review_status IN ('pending', 'approved') AND event_status != 'canceled' ''',
                  names + [datetime.now().date().isoformat()])
        return c.fetchone() is not None
    finally:
        conn.close()


def cancel_unified(c, ph, events, shadow):
    """Cancellation from the scorer: an active future row no listing matched or scored 55+
    against is missing. Same safety layers as check_canceled_events: an empty scrape is
    skipped, a run missing more than max(3, 30%) of active rows is skipped, and a row is
    only canceled on its second consecutive miss."""
    canceled = 0
    today = datetime.now().date().isoformat()
    now = datetime.now().isoformat()
    postponement_targets = {d['target_id'] for d in shadow['decisions'] if d.get('reason') == 'possible_postponement'}
    # Each venue name the batch produced, plus the config name (rename fallback rows), is checked
    # on its own; a venue that came back empty isn't checked (venue health covers it).
    # Aggregators list only part of each venue's calendar, so a listing they drop isn't a cancellation.
    groups = {(e['venue_key'], e['venue']) for e in events if unified_owns(e) and e.get('venue')
              and not is_aggregator(VENUES.get(e['venue_key']))}
    groups |= {(k, VENUES[k]['name']) for k, _ in groups}
    for venue_key, venue in sorted(groups):
        rows = shadow['rows_by_venue'].get(venue, [])
        active = [r for r in rows if r['start_date'] >= today and r['review_status'] in ('pending', 'approved')
                  and r['event_status'] != 'canceled']
        missing = set(em.missing_rows(active, shadow['claimed'], shadow['best_against'], postponement_targets))
        for r in active:
            if r['id'] not in missing and r.get('cancel_flagged_at'):
                c.execute(f"UPDATE events SET cancel_flagged_at = NULL WHERE id = {ph}", (r['id'],))
                log_change(c, ph, r['id'], venue, 'tentative', 'flagged', 'cleared')
                print(f"  ↺ No longer missing, clearing flag: {r['name']}")
        cap = max(3, int(len(active) * 0.3))
        if len(missing) > cap:
            print(f"  ⚠ {len(missing)} events missing at once for {venue} (cap {cap} of {len(active)}) — "
                  f"treating as an unreliable scrape and skipping cancellation")
            config_name = VENUES[venue_key]['name']
            UNSTABLE_READS[config_name] = UNSTABLE_READS.get(config_name, 0) + 1
            continue
        for r in active:
            if r['id'] not in missing:
                continue
            if r.get('cancel_flagged_at'):
                c.execute(f"UPDATE events SET event_status = 'canceled', cancel_flagged_at = NULL WHERE id = {ph}", (r['id'],))
                log_change(c, ph, r['id'], venue, 'event_status', r['event_status'], 'canceled')
                canceled += 1
                print(f"  ⚠ Confirmed canceled (missing 2 scrapes in a row): {r['name']} on {r['start_date']}")
            else:
                c.execute(f"UPDATE events SET cancel_flagged_at = {ph} WHERE id = {ph}", (now, r['id']))
                log_change(c, ph, r['id'], venue, 'tentative', None, 'flagged')
                print(f"  ⚑ Flagged as cancellation candidate: {r['name']} on {r['start_date']}")
    return canceled


def save_to_database(events, mode='daily', auto_approve=False):
    """Save events to database with exact and partial duplicate detection"""
    from difflib import SequenceMatcher
    dup_threshold_map = {v['name']: v.get('duplicate_threshold', 0.5) for v in VENUES.values()}
    auto_approve_map = {v['name']: v.get('auto_approve', False) for v in VENUES.values()}
    today = datetime.now().strftime('%Y-%m-%d')

    events = expand_multi_night_events(normalize_exhibitions(normalize_comedy_genre(clean_title_tags(events))))

    #Current behavior is to filter out past events before saving to DB, but consider revisiting before next year events become common on websites. LLM likely to be used to address.
    before = len(events)
    events = [e for e in events if (e.get('start_date') or '') >= today]
    filtered = before - len(events)
    if filtered:
        print(f"  ↷ Filtered {filtered} past events")

    if not DATABASE_URL:
        print("No DATABASE_URL found - saving to JSON instead")
        with open('gpt_events.json', 'w') as f:
            json.dump({'events': events}, f, indent=2)
        return

    conn = get_db_connection()
    c = conn.cursor()
    ph = '%s' if DATABASE_URL else '?'

    # Idempotent — cheap no-op after the first run. Must happen here (not only in
    # review_dashboard.py's init_db) since this INSERT runs every daily scrape, not just
    # when the web service happens to restart.
    c.execute("ALTER TABLE events ADD COLUMN IF NOT EXISTS flags TEXT")
    # Which scraper produced the row; for tracking aggregator-sourced venues, never read by matching.
    c.execute("ALTER TABLE events ADD COLUMN IF NOT EXISTS source TEXT")
    c.execute("ALTER TABLE events ADD COLUMN IF NOT EXISTS date_change_count INTEGER DEFAULT 0")
    c.execute("ALTER TABLE events ADD COLUMN IF NOT EXISTS prev_start_date TEXT")
    c.execute('''CREATE TABLE IF NOT EXISTS event_changes (id SERIAL PRIMARY KEY, logged_at TEXT, run_id TEXT,
                 event_id INTEGER, venue TEXT, field TEXT, old_value TEXT, new_value TEXT)''')

    try:
        fill_exhibition_end_dates(c, ph, events)
    except Exception as e:
        print(f"  ⚠ Exhibition run ends not read: {e}")
    legacy_outcomes = [None] * len(events)
    shadow = shadow_decide(c, events)
    unified_active = MATCH_ENGINE == 'unified' and shadow is not None
    if MATCH_ENGINE == 'unified' and shadow is None:
        print("  ⚠ Unified matching unavailable for this batch; falling back to the legacy path")

    inserted = 0
    skipped = 0
    flagged = 0
    updated = 0
    date_corrections = 0
    # Title drift on an already-saved event (same identity via URL match, different name) —
    # the first of what's meant to be a family of content-change signals (description,
    # openers, etc. later) for venue_health to flag unstable extraction the same way
    # date_corrections already does for dates.
    content_changes = 0
    # Saved events whose ticket or event link changed or was filled in, shown on venue health.
    link_changes = 0

    for i, event in enumerate(events):
        if unified_active and unified_owns(event):
            continue
        try:
            # Computed early — needed both for the URL-match date-correction gate below and
            # the new-insert status decision further down.
            # A long_range row needs a human unless it's a never-public row auto-approved per event.
            venue_auto_approve = event.get('auto_approve', False) or (
                (auto_approve or auto_approve_map.get(event['venue'], False))
                and 'long_range' not in event.get('flags', []))

            # Exact duplicate check: name + start_date + venue + start_time
            c.execute(f'''SELECT id, ticket_url, event_url FROM events
                            WHERE name = {ph} AND start_date = {ph}
                            AND venue = {ph}
                            AND (start_time = {ph} OR (start_time IS NULL AND {ph} IS NULL))
                            AND status != 'canceled'
                            LIMIT 1''',
                        (event['name'], event.get('start_date'), event['venue'],
                        event.get('start_time'), event.get('start_time')))
            exact_match = c.fetchone()
            if exact_match:
                # Backfill ticket_url/event_url if this exact-match row is still missing one
                # a later scrape now has (e.g. Toyota Center's AXS ticket_url, which only
                # exists in the on-sale-now carousel and so is genuinely null on first scrape).
                # Without this, a show whose name/date/time never change would hit this skip
                # every single day and the real link would never get written, even once it
                # becomes available — unlike start_time drift, which the near-match/URL-match
                # paths below already self-heal.
                ex_id, ex_ticket_url, ex_event_url = exact_match
                backfill = {}
                if event.get('ticket_url') and not ex_ticket_url:
                    backfill['ticket_url'] = event['ticket_url']
                if event.get('event_url') and not ex_event_url:
                    backfill['event_url'] = event['event_url']
                if backfill:
                    set_clause = ', '.join(f'{k} = {ph}' for k in backfill)
                    c.execute(f'UPDATE events SET {set_clause} WHERE id = {ph}',
                              list(backfill.values()) + [ex_id])
                    print(f"  ↻ Backfilled ({', '.join(backfill)}): {event['name']}")
                    link_changes += 1
                legacy_outcomes[i] = {'outcome': 'exact_skip', 'target_id': ex_id}
                skipped += 1
                continue

            # URL match: same ticket_url OR same event_url means same event regardless of
            # title/time drift. Checked as a combined OR so a venue that reports both fields
            # only needs ONE of them to still match (e.g. a ticket vendor swaps the ticket_url
            # mid-run but the venue's own event_url page is stable, or vice versa) — requiring
            # both would silently miss a real match and fall through to a duplicate insert.
            #
            # Whether each field requires start_date to also match is controlled per-venue via
            # dupe_use_ticket_url / dupe_use_event_url / dupe_use_start_date on the event dict
            # (stamped in scrape_venue, default True/True/True). True is the safe default for
            # both URL fields: some venues reuse one link across genuinely different dates (a
            # comic's profile page at Improv Houston, a recurring weekly show's template page at
            # Dan Electro's) and a bare match there would silently merge distinct shows. Only
            # flip dupe_use_start_date to False for a venue once its URL is confirmed unique per
            # occurrence (e.g. Heights Theater's numeric Prekindle event ID) — that's what lets a
            # URL match with a *different* start_date be treated as a correction below instead of
            # falling through to a duplicate insert.
            dupe_use_ticket_url = event.get('dupe_use_ticket_url', True)
            dupe_use_event_url = event.get('dupe_use_event_url', True)
            dupe_use_start_date = event.get('dupe_use_start_date', True)

            # Checked cross-field (a new ticket_url can match a stored event_url and vice
            # versa) since the LLM doesn't reliably pick the same field name for the same
            # link between scrapes (confirmed at HOB and Arena Theatre).
            url_paths = []
            url_params = []
            def add_url_check(new_value, scope_by_date):
                if scope_by_date:
                    url_paths.append(f'(ticket_url = {ph} AND start_date = {ph})')
                    url_params.extend([new_value, event.get('start_date')])
                    url_paths.append(f'(event_url = {ph} AND start_date = {ph})')
                    url_params.extend([new_value, event.get('start_date')])
                else:
                    url_paths.append(f'ticket_url = {ph}')
                    url_params.append(new_value)
                    url_paths.append(f'event_url = {ph}')
                    url_params.append(new_value)
            if dupe_use_ticket_url and event.get('ticket_url'):
                add_url_check(event['ticket_url'], dupe_use_start_date)
            if dupe_use_event_url and event.get('event_url'):
                add_url_check(event['event_url'], dupe_use_start_date)

            if url_paths:
                # No LIMIT 1 here — once two+ rows already share a matching URL (the exact
                # scenario this block exists to prevent happening again), an arbitrary single
                # candidate can easily be the wrong one (e.g. an earlier, truncated extraction
                # of the same show) and fail the name-similarity floor below, discarding a
                # perfectly good match and inserting yet another duplicate. Confirmed causing
                # compounding growth at Toyota Center: once 2-3 rows existed for one event,
                # each new scrape became more likely to draw the wrong one and add a 4th, 5th...
                # Fetching all candidates and picking the best-matching name fixes that without
                # weakening the floor itself.
                c.execute(f'''SELECT id, name, start_date, start_time, doors_time, end_time, sold_out, date_changed, openers, price, ticket_url, event_url, status
                                FROM events
                                WHERE venue = {ph}
                                AND status NOT IN ('rejected', 'canceled')
                                AND ({' OR '.join(url_paths)})''',
                            [event['venue']] + url_params)
                url_candidates = c.fetchall()
            else:
                url_candidates = []
            url_match = None
            if url_candidates:
                # A URL match alone isn't sufficient proof of identity when a venue reuses one
                # link across genuinely different shows (a generic storefront link, a comedian's
                # profile page reused across their own multiple nights, etc.) — require the names
                # to be at least plausibly related so two unrelated same-venue/same-date events
                # that happen to share a link don't get silently merged. Legitimate title drift
                # (an opener added, punctuation changes) stays well above this floor.
                NAME_SIMILARITY_FLOOR = 0.4
                best = max(url_candidates,
                           key=lambda cand: SequenceMatcher(None, event['name'].lower(), cand[1].lower()).ratio())
                if SequenceMatcher(None, event['name'].lower(), best[1].lower()).ratio() >= NAME_SIMILARITY_FLOOR:
                    url_match = best
            if url_match:
                (ex_id, ex_name, ex_start_date, ex_start, ex_doors, ex_end, ex_sold_out,
                 ex_date_changed, ex_openers, ex_price, ex_ticket_url, ex_event_url, ex_status) = url_match
                changes = {}
                if event['name'] != ex_name:
                    changes['name'] = event['name']
                if event.get('start_time') is not None and event.get('start_time') != ex_start:
                    changes['start_time'] = event['start_time']
                if event.get('doors_time') is not None and event.get('doors_time') != ex_doors:
                    changes['doors_time'] = event['doors_time']
                if event.get('end_time') is not None and event.get('end_time') != ex_end:
                    changes['end_time'] = event['end_time']
                if event.get('sold_out', False) != ex_sold_out:
                    changes['sold_out'] = event.get('sold_out', False)
                if 'date_changed' in event and event['date_changed'] != ex_date_changed:
                    changes['date_changed'] = event['date_changed']
                if event.get('openers') and event.get('openers') != ex_openers:
                    changes['openers'] = event['openers']
                if event.get('price') and event.get('price') != ex_price:
                    changes['price'] = event['price']
                # Refresh whichever URL field drifted — this is the case the OR-matched query
                # is built for: one field (say event_url) matched and proved identity, while the
                # other (ticket_url) changed, e.g. a ticket vendor rotated the link. Keep the
                # stored value current so future scrapes still match on that field too.
                if event.get('ticket_url') and event.get('ticket_url') != ex_ticket_url:
                    changes['ticket_url'] = event['ticket_url']
                if event.get('event_url') and event.get('event_url') != ex_event_url:
                    changes['event_url'] = event['event_url']
                # Only reachable when the matched field's own start_date requirement was
                # dropped (dupe_use_start_date False) — otherwise the query itself already
                # required start_date equality, so this can't differ. Treat this like any other
                # drifted field on a confirmed-same event — update in place — but an already-
                # public (approved) row getting its date silently changed needs a human's eyes
                # first unless the venue is trusted enough to auto-approve; same trust boundary
                # new inserts already use.
                date_corrected = False
                if event.get('start_date') and event.get('start_date') != ex_start_date:
                    changes['start_date'] = event['start_date']
                    date_corrected = True
                    if ex_status == 'approved' and not venue_auto_approve:
                        changes['status'] = 'pending'
                if changes:
                    set_clause = ', '.join(f'{k} = {ph}' for k in changes)
                    c.execute(f'UPDATE events SET {set_clause} WHERE id = {ph}',
                              list(changes.values()) + [ex_id])
                    label = f"{ex_name} → {event['name']}" if 'name' in changes else ex_name
                    if 'name' in changes:
                        content_changes += 1
                    if 'ticket_url' in changes or 'event_url' in changes:
                        link_changes += 1
                    if date_corrected:
                        date_corrections += 1
                        review_note = ' — sent back to pending for review' if changes.get('status') == 'pending' else ''
                        print(f"  ⚠ Date corrected ({ex_start_date} → {event['start_date']}){review_note}: {label}")
                    else:
                        print(f"  ↻ Updated ({', '.join(changes)}): {label}")
                    updated += 1
                legacy_outcomes[i] = {'outcome': 'url_update', 'target_id': ex_id, 'date_corrected': date_corrected}
                skipped += 1
                continue

            # Near-match check: same name + start_date + venue, different start_time (ICS time update)
            # Single result means it's the same event with an updated time — update in place
            c.execute(f'''SELECT id, start_time FROM events
                            WHERE name = {ph} AND start_date = {ph} AND venue = {ph}
                            AND status != 'canceled' ''',
                        (event['name'], event.get('start_date'), event['venue']))
            near = c.fetchall()
            if len(near) == 1:
                existing_id, existing_time = near[0]
                new_time = event.get('start_time')
                if existing_time != new_time:
                    c.execute(f'''UPDATE events SET start_time = {ph}, end_time = {ph}
                                  WHERE id = {ph}''',
                              (new_time, event.get('end_time'), existing_id))
                    print(f"  ↻ Time updated: {event['name']} ({existing_time} → {new_time})")
                legacy_outcomes[i] = {'outcome': 'near_update', 'target_id': existing_id}
                skipped += 1
                continue

            # Partial duplicate check: same venue + start_date, similar name
            # Only check against pending/approved — excluding possible_duplicate prevents cascade chains
            c.execute(f'''SELECT id, name, start_time FROM events
                            WHERE venue = {ph} AND start_date = {ph}
                            AND status IN ('pending', 'approved') ''',
                        (event['venue'], event.get('start_date')))
            existing = c.fetchall()
            status = 'approved' if venue_auto_approve else 'pending'
            duplicate_of_id = None
            event_type = event.get('event_type', 'music')
            visible = event_type in VISIBLE_TYPES
            dup_threshold = dup_threshold_map.get(event['venue'], 0.5)
            # Skip fuzzy-duplicate flagging entirely for events auto-approved for being a
            # non-visible type (e.g. ICS-fed civic meetings) — flagging exists to help a
            # human tell two similarly-named events apart, but nothing here is ever shown
            # to a human either way, so a flag would just re-add it to a review surface
            # (possible_duplicate) that auto-approve was specifically meant to avoid.
            if not event.get('auto_approve'):
                for ex_id, ex_name, ex_time in existing:
                    if event.get('dupe_check_start_time'):
                        new_time = event.get('start_time')
                        if new_time and ex_time and new_time != ex_time:
                            continue
                    similarity = SequenceMatcher(
                        None, strip_opener_clause(event['name'].lower()), strip_opener_clause(ex_name.lower())
                    ).ratio()
                    if similarity >= dup_threshold:
                        status = 'possible_duplicate'
                        duplicate_of_id = ex_id
                        print(f"  ⚠ Possible duplicate ({int(similarity*100)}% match): "
                            f"{event['name']} ~ {ex_name}")
                        flagged += 1
                        break
                if status == 'approved' and event.get('end_date') and event['end_date'] != event.get('start_date'):
                    status = 'pending'

            # Insert event
            c.execute(f'''INSERT INTO events
                            (name, start_date, end_date, doors_time, start_time, end_time,
                            multi_day, venue, location, city, state,
                            price, ticket_url, event_url, venue_url, description, genre, confidence, status, created_at,
                            event_type, visible, sold_out, date_changed, openers, duplicate_of_id, flags, source)
                            VALUES ({ph},{ph},{ph},{ph},{ph},{ph},{ph},{ph},{ph},{ph},{ph},{ph},{ph},{ph},{ph},{ph},{ph},{ph},{ph},{ph},{ph},{ph},{ph},{ph},{ph},{ph},{ph},{ph})
                            RETURNING id''',
                        (event['name'],
                        event.get('start_date'),
                        event.get('end_date'),
                        event.get('doors_time'),
                        event.get('start_time'),
                        event.get('end_time'),
                        event.get('multi_day', False),
                        event['venue'], event.get('location'),
                        event.get('city', ''), event.get('state', ''),
                        event.get('price'), event.get('ticket_url'),
                        event.get('event_url'),
                        event.get('venue_url', ''),
                        event.get('description'), event.get('genre'),
                        json.dumps(event.get('confidence', {})),
                        status, datetime.now().isoformat(),
                        event_type, visible,
                        event.get('sold_out', False),
                        event.get('date_changed', False),
                        event.get('openers'), duplicate_of_id,
                        # Extraction-circumstance flags (e.g. 'split_boundary') — a general,
                        # extensible list rather than a one-off boolean column per signal, so
                        # a future flag (see CLAUDE.md's dupe-hierarchy to-do) is just a new
                        # code, not a new migration.
                        json.dumps(event.get('flags', [])), event.get('venue_key')))
            inserted += 1
            new_id = c.fetchone()[0]
            legacy_outcomes[i] = ({'outcome': 'possible_duplicate', 'target_id': duplicate_of_id, 'new_id': new_id}
                                  if status == 'possible_duplicate' else {'outcome': 'insert', 'new_id': new_id})
        except Exception as e:
            print(f"Error inserting {event['name']}: {e}")
            legacy_outcomes[i] = {'outcome': 'error'}

    canceled = 0
    if unified_active:
        u = dict.fromkeys(('inserted', 'updated', 'date_corrections', 'content_changes', 'link_changes',
                           'skipped', 'flagged', 'canceled'), 0)
        apply_unified(c, ph, events, shadow, auto_approve, u)
        canceled = u['canceled'] + cancel_unified(c, ph, events, shadow)
        inserted += u['inserted']; updated += u['updated']; date_corrections += u['date_corrections']
        content_changes += u['content_changes']; link_changes += u['link_changes']
        skipped += u['skipped']; flagged += u['flagged']
    conn.commit()
    shadow_log(c, events, shadow, legacy_outcomes, mode)
    conn.commit()
    conn.close()
    print(f"  ✓ Inserted {inserted}, updated {updated} ({date_corrections} date corrections, {content_changes} content changes), skipped {skipped} duplicates, flagged {flagged} possible duplicates")
    return {
        'inserted': inserted,
        'updated': updated,
        'date_corrections': date_corrections,
        'content_changes': content_changes,
        'link_changes': link_changes,
        'canceled': canceled,
        'skipped': skipped,
        'flagged': flagged
    }

INACTIVE_CHECK = 'inactive_check'
DATE_MENTION = re.compile(r'\b(?:jan|feb|mar|apr|may|jun|jul|aug|sep|oct|nov|dec)[a-z]*\.?\s+\d{1,2}\b', re.I)


def check_inactive_venues(dry_run=False):
    """Load each inactive venue's page (no LLM, no suspension) and log it, so scrape_check can show one coming back.
    events_read holds the page's distinct date mentions (e.g. "Jan 9")."""
    for key, v in VENUES.items():
        if not v.get('inactive'):
            continue
        VENUE_RUN.clear()
        VENUE_RUN['started'] = time.time()
        err = None
        try:
            text, _ = scrape_page(v['url'], wait_time=v.get('wait_time', 3))
            VENUE_RUN['page_chars'] = len(text)
            VENUE_RUN['events_read'] = len({m.lower() for m in DATE_MENTION.findall(text)})
            print(f"  {v['name']} (inactive): {len(text)} chars, {VENUE_RUN['events_read']} date mentions")
        except Exception as e:
            err = e
            print(f"  {v['name']} (inactive): {e}")
        if not dry_run:
            try:
                log_scrape_stats(v['name'], INACTIVE_CHECK, {}, error=f"{type(err).__name__}: {err}" if err else None,
                                 error_kind=error_kind(err) if err else None)
            except Exception as log_err:
                print(f"  ⚠ Could not record the check: {log_err}")


def error_kind(e):
    """scrape_stats.error_kind for a failed venue: a block, a site error, or anything else."""
    return 'block' if isinstance(e, BlockedPageError) else 'site_error' if isinstance(e, SiteError) else 'other'


def log_scrape_stats(venue_name, mode, stats, canceled_count=0, error=None, error_kind=None):
    if not DATABASE_URL:
        return
    conn = get_db_connection()
    c = conn.cursor()
    ph = '%s'
    today = datetime.now().strftime('%Y-%m-%d')

    # Idempotent migration for the two update-tracking columns — cheap no-op after the
    # first run. Lets venue_health surface an updates/date-corrections trend per venue, the
    # signal that would have caught the Heights Theater date-drift bug before 51 duplicate
    # rows piled up undetected.
    c.execute('''ALTER TABLE scrape_stats ADD COLUMN IF NOT EXISTS updated_events INTEGER DEFAULT 0''')
    c.execute('''ALTER TABLE scrape_stats ADD COLUMN IF NOT EXISTS date_corrections INTEGER DEFAULT 0''')
    c.execute('''ALTER TABLE scrape_stats ADD COLUMN IF NOT EXISTS content_changes INTEGER DEFAULT 0''')
    c.execute('''ALTER TABLE scrape_stats ADD COLUMN IF NOT EXISTS link_changes INTEGER DEFAULT 0''')
    c.execute('''ALTER TABLE scrape_stats ADD COLUMN IF NOT EXISTS splits INTEGER DEFAULT 0''')
    c.execute('''ALTER TABLE scrape_stats ADD COLUMN IF NOT EXISTS error TEXT''')
    c.execute('''ALTER TABLE scrape_stats ADD COLUMN IF NOT EXISTS unstable_reads INTEGER DEFAULT 0''')
    for col in ('llm_calls', 'llm_input_tokens', 'llm_output_tokens', 'llm_truncations', 'llm_unparsed'):
        c.execute(f'''ALTER TABLE scrape_stats ADD COLUMN IF NOT EXISTS {col} INTEGER DEFAULT 0''')
    for col, kind in (('run_id', 'TEXT'), ('run_source', 'TEXT'), ('duration_s', 'REAL'), ('events_read', 'INTEGER'),
                      ('page_chars', 'INTEGER'), ('skipped_unchanged', 'BOOLEAN DEFAULT FALSE'),
                      ('date_marks', 'INTEGER'), ('error_kind', 'TEXT'), ('llm_note', 'TEXT')):
        c.execute(f"ALTER TABLE scrape_stats ADD COLUMN IF NOT EXISTS {col} {kind}")
    llm = LLM_STATS.pop(venue_name, {})
    started = VENUE_RUN.get('started')
    _run_count(error=bool(error), skipped=VENUE_RUN.get('skipped_unchanged', False),
               events=VENUE_RUN.get('events_read', 0))

    # Get current totals
    c.execute(f'''SELECT
        COUNT(*) FILTER (WHERE status = 'approved') as approved,
        COUNT(*) FILTER (WHERE status = 'pending') as pending,
        COUNT(*) FILTER (WHERE status = 'rejected') as rejected
        FROM events WHERE venue = {ph}''', (venue_name,))
    row = c.fetchone()

    c.execute(f'''INSERT INTO scrape_stats
        (scrape_date, venue, total_scraped, total_approved, total_rejected,
         new_events, canceled_events, total_pending, scrape_mode, updated_events, date_corrections,
         content_changes, splits, error, link_changes, unstable_reads,
         llm_calls, llm_input_tokens, llm_output_tokens, llm_truncations, llm_unparsed,
         run_id, run_source, duration_s, events_read, page_chars, skipped_unchanged, date_marks, error_kind, llm_note)
        VALUES ({', '.join([ph] * 30)})''',
        (today, venue_name,
         stats.get('inserted', 0) + stats.get('skipped', 0),
         row[0], row[2],
         stats.get('inserted', 0),
         canceled_count,
         row[1],
         mode,
         stats.get('updated', 0),
         stats.get('date_corrections', 0),
         stats.get('content_changes', 0),
         SPLIT_COUNTS.pop(venue_name, 0),
         error[:1000] if error else None,
         stats.get('link_changes', 0),
         UNSTABLE_READS.pop(venue_name, 0),
         llm.get('calls', 0), llm.get('input_tokens', 0), llm.get('output_tokens', 0),
         llm.get('truncated', 0), llm.get('unparsed', 0),
         RUN['id'], RUN['source'], round(time.time() - started, 1) if started else None,
         VENUE_RUN.get('events_read'), VENUE_RUN.get('page_chars'), VENUE_RUN.get('skipped_unchanged', False),
         VENUE_RUN.get('date_marks'), error_kind if error else None,
         ' | '.join(llm.get('notes', []))[:2000] or None))
    conn.commit()
    conn.close()


def _run_count(error=False, skipped=False, events=0):
    """Tally one venue into this run's totals."""
    if not RUN['id']:
        return
    key = 'errored' if error else 'skipped' if skipped else 'scraped'
    RUN[key] = RUN.get(key, 0) + 1
    RUN['events'] = RUN.get('events', 0) + (events or 0)


def start_run(mode, group, venue=None):
    """Record a run in scrape_runs before its random delay. A row left 'waiting' or 'running'
    was cut short (a deploy restart or a crash)."""
    import uuid
    if not DATABASE_URL:
        return
    RUN['id'] = uuid.uuid4().hex[:12]
    conn = get_db_connection()
    c = conn.cursor()
    c.execute('''CREATE TABLE IF NOT EXISTS scrape_runs (
        run_id TEXT PRIMARY KEY, source TEXT, mode TEXT, grp TEXT, venue TEXT,
        queued_at TIMESTAMPTZ, started_at TIMESTAMPTZ, ended_at TIMESTAMPTZ, status TEXT,
        venues_planned INTEGER, venues_scraped INTEGER, venues_skipped INTEGER,
        venues_errored INTEGER, events_read INTEGER, error TEXT)''')
    # Runs of one scheduled source never overlap, so an earlier unfinished row was cut short.
    if RUN['source'] != 'manual':
        c.execute("UPDATE scrape_runs SET status = 'failed', error = 'cut short (no end recorded)' "
                  "WHERE source = %s AND grp IS NOT DISTINCT FROM %s AND status IN ('waiting', 'running')",
                  (RUN['source'], group))
    c.execute("INSERT INTO scrape_runs (run_id, source, mode, grp, venue, queued_at, status) "
              "VALUES (%s, %s, %s, %s, %s, NOW(), 'waiting')", (RUN['id'], RUN['source'], mode, group, venue))
    conn.commit()
    conn.close()


def mark_running():
    if not RUN['id']:
        return
    conn = get_db_connection()
    c = conn.cursor()
    c.execute("UPDATE scrape_runs SET started_at = NOW(), status = 'running' WHERE run_id = %s", (RUN['id'],))
    conn.commit()
    conn.close()


def end_run(error=None):
    if not RUN['id']:
        return
    conn = get_db_connection()
    c = conn.cursor()
    c.execute('''UPDATE scrape_runs SET ended_at = NOW(), status = %s, venues_planned = %s, venues_scraped = %s,
                 venues_skipped = %s, venues_errored = %s, events_read = %s, error = %s WHERE run_id = %s''',
              ('failed' if error else 'ok', RUN.get('planned'), RUN.get('scraped', 0), RUN.get('skipped', 0),
               RUN.get('errored', 0), RUN.get('events', 0), error[:1000] if error else None, RUN['id']))
    conn.commit()
    conn.close()

def detect_existing_duplicates(dry_run=False):
    """Scan the events table for possible duplicates and update their stads"""
    from difflib import SequenceMatcher
    from collections import defaultdict

    # Mirrors the same per-venue dupe_check_start_time toggle save_to_database's partial-match
    # check uses (see ce1dcdf) — without it, this sweep re-flags multi-showtime venues (comedy
    # clubs running distinct early/late sets) that were already carved out at insert time.
    dupe_check_start_time_map = {v['name']: v.get('dupe_check_start_time', False) for v in VENUES.values()}

    conn = get_db_connection()
    c = conn.cursor()
    ph = '%s' if DATABASE_URL else '?'

    # Only scan active events — skip already-flagged, rejected, canceled
    c.execute('''SELECT id, name, start_date, venue, start_time FROM events
                 WHERE status IN ('pending', 'approved')
                 ORDER BY id ASC''')
    rows = c.fetchall()

    groups = defaultdict(list)
    for event_id, name, start_date, venue, start_time in rows:
        groups[(venue, start_date)].append((event_id, name, start_time))

    flagged = 0
    for (venue, start_date), group in groups.items():
        if len(group) < 2:
            continue
        check_start_time = dupe_check_start_time_map.get(venue, False)
        for i in range(len(group)):
            for j in range(i + 1, len(group)):
                id_a, name_a, time_a = group[i]
                id_b, name_b, time_b = group[j]
                if check_start_time and time_a and time_b and time_a != time_b:
                    continue
                similarity = SequenceMatcher(None, name_a.lower(), name_b.lower()).ratio()
                if similarity >= 0.5:
                    # Keep the older event (lower id); flag the newer one
                    orig_id, orig_name = (id_a, name_a) if id_a < id_b else (id_b, name_b)
                    dup_id, dup_name = (id_b, name_b) if id_a < id_b else (id_a, name_a)
                    print(f"  ⚠ ({int(similarity*100)}%) #{dup_id} '{dup_name}' ~ #{orig_id} '{orig_name}' [{venue} {start_date}]")
                    if not dry_run:
                        c.execute(f'''UPDATE events SET status = 'possible_duplicate', duplicate_of_id = {ph}
                                      WHERE id = {ph}''', (orig_id, dup_id))
                    flagged += 1

    if not dry_run:
        conn.commit()
    conn.close()

    print(f"\n{'='*60}")
    print(f"{'[DRY RUN] ' if dry_run else ''}Flagged {flagged} possible duplicates")
    print(f"{'='*60}")

def _looks_recurring(dates):
    """True if a list of ISO date strings forms a regular weekly (or other spaced) pattern — the
    shape a legitimate recurring class/show produces (weekly Sunday Yoga), as opposed to the essentially arbitrary small offsets a genuine date-drift
    bug produces (the Heights Theater case this function was originally built for). Same-weekday
    alone requires 3+ dates — on just 2 dates it's too weak a signal, since a bug that misreads
    the wrong row of a weekly calendar grid would also land on the same weekday a clean number
    of weeks off.
    """
    try:
        d = sorted({datetime.strptime(x, '%Y-%m-%d') for x in dates})
    except (ValueError, TypeError):
        return False
    if len(d) < 2:
        return False
    gaps = {(d[i + 1] - d[i]).days for i in range(len(d) - 1)}
    if len(d) == 2:
        # A single gap is trivially "constant" — only trust a weekly one. Back-to-back days
        # are a multi-night run, never recurrence (2026-11-10).
        return gaps == {7}
    if len(gaps) == 1 and min(gaps) > 1:
        return True
    if len(d) >= 3 and len({x.weekday() for x in d}) == 1:
        return True
    return False

def detect_url_date_conflicts(dry_run=False):
    """Scan for active events sharing a ticket_url or event_url with another active event at
    the same venue but a DIFFERENT start_date — the shape of bug that let 51 duplicate rows
    accumulate undetected at Heights Theater (each re-scrape extracting a slightly different,
    wrong date for the same show, and neither the exact-match nor URL-match check in
    save_to_database catches a same-link-different-date pair by design).

    save_to_database's own update-in-place logic (dupe_use_start_date) now self-heals this for
    any venue explicitly confirmed to have a unique-per-event URL. This is the backstop for
    every other venue — where that confirmation hasn't been done, so a genuine date drift still
    falls through as a fresh insert instead of an update — and for detect_existing_duplicates'
    blind spot too (same-date fuzzy-name matching won't catch two rows that disagree on date at
    all). Flags the newer row as possible_duplicate rather than resolving anything automatically
    — the correct date isn't decidable from the DB alone (see the Willow Avalon/Heights cleanup:
    the drift direction wasn't consistent, so "oldest wins" would sometimes be wrong).

    A shared URL can also mean a legitimate recurring class/show (Hotel Lucine's Sunset Pilates,
    Dan Electro's weekly Karaoke) rather than a drift bug — the `recurring` column disambiguates:
    'no' keeps this function's flagging behavior unchanged (safety valve for a drift bug that
    coincidentally looks regular); 'yes' (human-confirmed) is propagated to any new same-URL rows
    and skips flagging entirely, which is how a freshly-scraped instance of an already-confirmed
    series gets recognized immediately, without needing 2+ of its own dates to prove a pattern —
    no separate registry table needed since this function already re-scans the whole table weekly;
    otherwise, a group whose dates form a regular pattern (_looks_recurring) gets stamped
    'possible' instead of flagged, surfaced for a human to confirm via the review dashboard.
    """
    from collections import defaultdict

    conn = get_db_connection()
    c = conn.cursor()
    ph = '%s' if DATABASE_URL else '?'

    if DATABASE_URL:
        c.execute("ALTER TABLE events ADD COLUMN IF NOT EXISTS recurring TEXT")

    c.execute('''SELECT id, name, venue, start_date, ticket_url, event_url, recurring
                 FROM events
                 WHERE status IN ('pending', 'approved')
                 AND (ticket_url IS NOT NULL OR event_url IS NOT NULL)
                 ORDER BY id ASC''')
    rows = c.fetchall()

    # A link field a venue's config marks link_trust 'drop' (a generic listing page, never
    # per-event — e.g. Punch Line's /shows, House of Blues' /shows) is never valid duplicate
    # evidence, even on legacy rows scraped before that flag was set (which never got
    # retroactively nulled). Without this, every event sharing that one non-unique value gets
    # cross-linked to whichever row has the lowest id, regardless of date or name — confirmed
    # responsible for the bulk of Punch Line's and House of Blues' possible_duplicate backlog.
    dropped = {v['name']: {f for f, t in v.get('link_trust', {}).items() if t == 'drop'} for v in VENUES.values()}

    groups = defaultdict(list)
    for event_id, name, venue, start_date, ticket_url, event_url, recurring in rows:
        drop = dropped.get(venue, set())
        if ticket_url and 'ticket_url' not in drop:
            groups[('ticket_url', venue, ticket_url)].append((event_id, name, start_date, recurring))
        if event_url and 'event_url' not in drop:
            groups[('event_url', venue, event_url)].append((event_id, name, start_date, recurring))

    flagged = 0
    recurring_stamped = 0
    seen_ids = set()
    for (field, venue, url), group in groups.items():
        dates_in_group = {r[2] for r in group}
        if len(dates_in_group) < 2:
            continue

        recurring_values = {r[3] for r in group}
        null_ids = [r[0] for r in group if r[3] is None]

        if 'no' in recurring_values:
            pass  # safety valve — fall through to normal flagging below, unchanged
        elif 'yes' in recurring_values or _looks_recurring(dates_in_group):
            new_value = 'yes' if 'yes' in recurring_values else 'possible'
            if null_ids:
                print(f"  ↻ {field} looks recurring ({new_value}): stamping {len(null_ids)} row(s) "
                      f"for '{group[0][1]}' [{venue}] instead of flagging as duplicates")
                if not dry_run:
                    id_placeholders = ','.join(ph for _ in null_ids)
                    c.execute(f'''UPDATE events SET recurring = {ph} WHERE id IN ({id_placeholders})''',
                              [new_value] + null_ids)
                recurring_stamped += len(null_ids)
            continue

        group.sort(key=lambda r: r[0])
        canonical_id, canonical_name, canonical_date = group[0][0], group[0][1], group[0][2]
        for event_id, name, start_date, _recurring in group[1:]:
            if start_date == canonical_date or event_id in seen_ids:
                continue
            print(f"  ⚠ {field} shared across dates: #{event_id} '{name}' ({start_date}) "
                  f"~ #{canonical_id} '{canonical_name}' ({canonical_date}) [{venue}]")
            if not dry_run:
                c.execute(f'''UPDATE events SET status = 'possible_duplicate', duplicate_of_id = {ph}
                              WHERE id = {ph}''', (canonical_id, event_id))
            seen_ids.add(event_id)
            flagged += 1

    if not dry_run:
        conn.commit()
    conn.close()

    print(f"\n{'='*60}")
    print(f"{'[DRY RUN] ' if dry_run else ''}Flagged {flagged} URL/date conflicts, "
          f"stamped {recurring_stamped} recurring row(s)")
    print(f"{'='*60}")
    return flagged

def archive_past_events(buffer_days=1):
    """Move past events (of any review status, including never-reviewed pending
    ones) to the past_events table. pending is included deliberately — an event
    whose start_date has already passed and was never reviewed still needs to
    leave the active dashboard, and archiving preserves its status as 'pending'
    rather than silently deciding it for the reviewer."""
    if not DATABASE_URL:
        print("No DATABASE_URL — skipping archive (local dev)")
        return
    conn = get_db_connection()
    c = conn.cursor()
    cutoff = (datetime.now() - timedelta(days=buffer_days)).strftime('%Y-%m-%d')
    print(f"\n{'='*60}")
    print(f"Archiving events before {cutoff}...")
    c.execute('''SELECT id, name, start_date, end_date, doors_time, start_time, end_time,
                 multi_day, venue, location, city, state,
                 price, ticket_url, description, genre, confidence, notes, status,
                 created_at, approved_at, event_type, visible, sold_out, date_changed,
                 openers, event_url, review_status, event_status
                 FROM events
                 WHERE status IN ('approved', 'possible_duplicate', 'rejected', 'canceled', 'pending') AND start_date < %s''', (cutoff,))
    rows = c.fetchall()
    archived_at = datetime.now().isoformat()
    archived = 0
    for row in rows:
        try:
            c.execute('''INSERT INTO past_events
                         (name, start_date, end_date, doors_time, start_time, end_time,
                          multi_day, venue, location, city, state,
                          price, ticket_url, description, genre, confidence, notes, status,
                          created_at, approved_at, archived_at, event_type, visible, sold_out,
                          date_changed, openers, event_url, review_status, event_status)
                         VALUES (%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s)''',
                      (row[1], row[2], row[3], row[4], row[5], row[6], row[7],
                       row[8], row[9], row[10], row[11], row[12],
                       row[13], row[14], row[15], row[16], row[17], row[18], row[19],
                       row[20], archived_at, row[21], row[22], row[23], row[24],
                       row[25], row[26], row[27], row[28]))
            c.execute('DELETE FROM events WHERE id = %s', (row[0],))
            archived += 1
        except Exception as e:
            print(f"  ✗ Error archiving {row[1]}: {e}")
    conn.commit()
    conn.close()
    print(f"✓ Archived {archived} past events")
    print(f"{'='*60}")

if __name__ == "__main__":
    import argparse
    parser = argparse.ArgumentParser(description='Houston Music Events Scraper')
    parser.add_argument('--mode', choices=['daily', 'weekly', 'onboard', 'auto'], default='daily',
                        help='Scrape mode: daily, weekly, onboard (new venue full scrape), or auto (weekly on Mondays UTC)')
    parser.add_argument('--auto-approve', action='store_true',
                        help='Auto-approve events (use with onboard for trusted venues)')
    parser.add_argument('--venue', type=str, default=None,
                        help='Scrape a single venue by key (e.g. white_oak)')
    parser.add_argument('--group', type=str, default=None,
                        help="Scrape only venues tagged with this schedule_group (e.g. afternoon). Ignored if --venue is set.")
    parser.add_argument('--llm', choices=['gpt4o', 'gpt4o-mini', 'haiku', 'claude', 'groq'], default=DEFAULT_LLM,
                        help='LLM provider to use for extraction')
    parser.add_argument('--dry-run', action='store_true',
                        help='Extract and print events without writing to DB')
    parser.add_argument('--detect-duplicates', action='store_true',
                        help='Scan existing events table for duplicates and flag them')
    parser.add_argument('--match-report', type=int, nargs='?', const=7, default=None, metavar='DAYS',
                        help='Compare unified-matching shadow decisions with the legacy path (read-only)')
    parser.add_argument('--check-arena-dates', action='store_true',
                        help="Compare active Arena rows' dates with the dates in their links (read-only)")
    parser.add_argument('--check-inactive', action='store_true',
                        help='Load inactive venues\' pages (no LLM) and log what they show, then exit')
    parser.add_argument('--leak-report', action='store_true',
                        help='List active same-day pairs the scorer says are unlinked duplicates (read-only)')
    args = parser.parse_args()
    if args.mode == 'auto':
        args.mode = 'weekly' if datetime.utcnow().weekday() == 0 else 'daily'
    if not os.environ.get('ANTHROPIC_API_KEY'):
        print("⚠️  ANTHROPIC_API_KEY not set: extraction defaults to gpt4o-mini, not haiku")

    if args.match_report is not None:
        match_report(args.match_report)
        exit(0)
    if args.leak_report:
        leak_report()
        exit(0)
    if args.check_arena_dates:
        check_arena_dates()
        exit(0)

    if DATABASE_URL and not args.dry_run:
        _conn = get_db_connection()
        migrate_status_columns(_conn.cursor(), True)
        _conn.commit()
        _conn.close()

    init_db()

    if args.check_inactive:
        check_inactive_venues(dry_run=args.dry_run)
        exit(0)

    if args.detect_duplicates:
        print(f"=== Duplicate Detection {'[DRY RUN] ' if args.dry_run else ''}===\n")
        detect_existing_duplicates(dry_run=args.dry_run)
        exit(0)

    # Random delay so cron-triggered scrapes don't hit venue sites at a predictable
    # fixed time every day (rate-limit avoidance). The afternoon schedule_group gets a
    # shorter window since it's already anchored to a narrower part of the day than the
    # main daily/weekly 6am runs. Skipped for dry-run and onboard — both are interactive,
    # need-it-now runs (checking extraction output, bringing a new venue online) where a
    # multi-hour wait defeats the point. SKIP_DELAY bypasses it for any other manual run.
    if not args.dry_run:
        start_run(args.mode, args.group, args.venue)
    if (not os.environ.get('SKIP_DELAY') and not args.dry_run and args.mode != 'onboard'
            and args.group != POLITE_GROUP):  # polite runs are long already; they start on time
        import random
        delay_max = 3 * 60 * 60 if args.group == 'afternoon' else 12 * 60 * 60
        delay = random.randint(0, delay_max)
        print(f"Sleeping {delay // 3600}h {(delay % 3600) // 60}m before scraping...")
        time.sleep(delay)

    print(f"=== Houston Music Events Scraper [{args.mode} mode] ===\n")

    if not args.dry_run:
        mark_running()
    try:
        # Weekly maintenance sweep: archive past events, and flag duplicates that only
        # per-venue scrape logic can't catch — same-date fuzzy-name collisions
        # (detect_existing_duplicates) and same-link-different-date collisions
        # (detect_url_date_conflicts), the latter added after the Heights Theater date-drift
        # cleanup on 2026-07-30.
        # Once per week: the Railway weekly run, not a group's weekly run or a dry run.
        if args.mode == 'weekly' and not args.group and not args.dry_run:
            archive_past_events(buffer_days=1)
            try:
                leak_report(write=True)
            except Exception as e:
                print(f"  ⚠ Leak monitor failed: {e}")
            if MATCH_ENGINE != 'unified':
                print(f"\n=== Weekly duplicate sweep ===")
                detect_existing_duplicates(dry_run=False)
                detect_url_date_conflicts(dry_run=False)

        # Inactive venues get a page check on the Mac's weekly run (fewer blocks than Railway).
        if args.mode == 'weekly' and args.group == LOCAL_GROUP and not args.dry_run:
            print("\n=== Inactive venue check ===")
            check_inactive_venues()

        if args.venue:
            if args.venue not in VENUES:
                print(f"✗ Unknown venue key: {args.venue}")
                print(f"  Available: {', '.join(VENUES.keys())}")
            else:
                if VENUES[args.venue].get('inactive'):  # scheduled runs skip it; an explicit run still scrapes
                    print(f"⚠ {VENUES[args.venue]['name']} is inactive: {VENUES[args.venue]['inactive']}")
                RUN['planned'] = 1
                VENUE_RUN['started'] = time.time()
                try:
                    events, canceled_count = guarded_scrape(args.venue, args.mode, args.llm, args.dry_run)
                except politeness.VenueSuspended as e:
                    print(f"⏸ {VENUES[args.venue]['name']}: {e}")
                    events, canceled_count = None, 0
                VENUE_RUN['events_read'] = len(events or [])
                if events is None:
                    pass
                elif args.dry_run:
                    print(f"\n{'='*60}")
                    print(f"DRY RUN — {len(events)} events extracted, not saved")
                    for e in events:
                        ticket = e.get('ticket_url') or e.get('event_url') or '—'
                        print(f"  {e.get('start_date')} | {e.get('end_date')} |{e.get('start_time')} | {e.get('venue')} | {e.get('name')} | {ticket}")
                    print(f"{'='*60}")
                else:
                    for e in events:
                        e.setdefault('venue_key', args.venue)
                    stats = save_to_database(events, mode=args.mode, auto_approve=args.auto_approve)
                    log_scrape_stats(VENUES[args.venue]['name'], args.mode, stats, canceled_count + (stats or {}).get('canceled', 0))
        else:
            all_events = scrape_all_venues(mode=args.mode, llm=args.llm, auto_approve=args.auto_approve, group=args.group,
                                           dry_run=args.dry_run)
            if args.dry_run:
                print(f"\n{'='*60}")
                print(f"DRY RUN — {len(all_events)} events extracted, not saved")
                for e in all_events:
                    print(f"  {e.get('start_date')} | {e.get('start_time')} | {e.get('venue')} | {e.get('location')} | {e.get('name')}")
                print(f"{'='*60}")
    except BaseException as e:
        end_run(error=f"{type(e).__name__}: {e}")
        raise
    end_run()
    if not args.dry_run and DATABASE_URL:
        try:
            import scrape_check
            scrape_check.save_today()
            print("✓ Scrape report saved")
        except Exception as e:
            print(f"  ⚠ Scrape report failed: {type(e).__name__}: {e}")
    print(f"✓ Scrape complete")
