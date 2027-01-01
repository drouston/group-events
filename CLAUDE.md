# Group Events — Houston Music & Events App

**Replies:** keep replies under 10 lines unless asked for detail.

## Project Overview
A Houston-focused events aggregator that scrapes venue websites, uses LLM extraction, and presents events on a public calendar with an internal review dashboard.

**Live URLs:** houeventlist.com (Houston, live) — atxeventlist.com (Austin, in progress) — dfweventlist.com (Dallas-Fort Worth, code in place; domain not connected yet)
**Deployed on:** Railway
**Repo:** Big-Junk:group-events

---

## File Structure
```
group-events/
├── universal_scraper.py      # Main scraper — Selenium + LLM extraction
├── review_dashboard.py       # Flask app — review dashboard + public calendar + API
├── templates/
│   ├── review.html           # Review dashboard UI
│   └── calendar.html         # Public calendar UI
├── Dockerfile                # Web service (Flask)
├── Dockerfile.cron           # Scraper service
├── requirements.txt
└── CLAUDE.md
```

**Local paths:**
- Big-Junk: `/Users/drewcollier/Documents/Work/Xcode/Web Data Dev/AI/group-events/`
- iMac: `/Users/drew/Documents/Python/GRClaude1/`

---

## Tech Stack
- **Backend:** Python 3.11, Flask
- **Scraping:** Selenium + ChromeDriver (headless Chrome)
- **LLM:** Claude Haiku 5.5 (default since 2026-11-25), GPT-4o-mini, GPT-4o, Claude Sonnet 5.5, Groq/Llama 3.1 70B
- **DB:** PostgreSQL on Railway (psycopg2), SQLite fallback locally
- **Frontend:** Vanilla JS, Jinja2 templates
- **Deployment:** Railway (web service + daily cron + weekly cron)

---

## Database Schema

### events
```sql
id, name, date, doors_time, start_time, venue, location, city, state,
price, ticket_url, description, genre, confidence, notes, status,
created_at, approved_at, event_type, visible
```

**status values:** `pending`, `approved`, `rejected`, `canceled`, `possible_duplicate` (legacy; kept in sync by a trigger)
**review_status:** `pending`, `approved`, `rejected` · **event_status:** `scheduled`, `tentative`, `postponed`, `canceled` (see `status_model.py`). A possible duplicate is `review_status='pending'` with `duplicate_of_id` set.
**event_type values:** `music`, `comedy`, `performing_arts`, `arts`, `sports`, `film` (visible by default; `film` added 2026-12-31, not in the extraction prompt yet, so set by the classifier, JSON-LD `ScreeningEvent` or review), `open_mic`, `happy_hour`, `civic`, `private_event`, `closure` (a venue-closed notice, added 2026-12-14), `exhibition` (added 2026-12-19, see Exhibitions below; hidden until the calendar's On View section exists), `other`
**visible:** boolean, default true for music/comedy, false for others

### past_events
Same schema as events plus `archived_at` timestamp.

### venue_cache
```sql
venue_key, content_hash, last_scraped
```
Used for hash-based change detection to skip LLM when page unchanged.

---

## Scraper Architecture

### Scrape Modes
```bash
python3 universal_scraper.py --mode daily       # Hash check, new events only
python3 universal_scraper.py --mode weekly      # Full scrape + canceled event detection
python3 universal_scraper.py --mode onboard     # New venue, skip hash, filter past events
```

### Additional Flags
```bash
--venue <key>        # Scrape single venue (e.g. --venue white_oak)
--llm <provider>     # haiku (default), gpt4o-mini, gpt4o, claude, groq
--dry-run            # Extract and print without saving to DB
--auto-approve       # Auto-approve events on insert (use with onboard)
```

### LLM Providers
- `haiku` — **default**: Claude Haiku 5.5 (`claude-haiku-5-5`), 128K output cap, so no splits. Falls back to `gpt4o-mini` with a warning when `ANTHROPIC_API_KEY` is unset (`DEFAULT_LLM`)
- `gpt4o-mini` — previous default; 16K output cap
- `gpt4o` — OpenAI fallback
- `claude` — Claude Sonnet 5.5 (`claude-sonnet-5-5`), higher cost, untested on our prompts
- `groq` — Llama 3.1 70B via Groq, free tier available

Claude calls are streamed (`max_tokens` 64000; the SDK refuses large non-streamed calls), thinking disabled (it adds billed output tokens), no `temperature` (current Claude models reject it), and retried once after 15s if the connection drops (the SDK doesn't retry a stream that drops mid-response). Each extraction call logs `[llm] finish=… in=… out=… events=…`, and per-venue totals go to `scrape_stats` (`llm_calls`, `llm_input_tokens`, `llm_output_tokens`, `llm_truncations`). A truncation is `finish=length` (OpenAI) or `max_tokens` (Claude).

**LLM notes (2026-12-30):** Haiku sometimes writes prose around the JSON (or instead of it) when a page doesn't fit the task: an empty iframe page, a loading widget, dates it isn't sure of. `parse_llm_json` reads the JSON out of the reply and keeps the surrounding text as a note: logged as `[llm] note:`, stored in `scrape_stats.llm_note`, listed by the scrape check. A prose-only reply still fails the venue for that run, with its text kept as the note. Notes are review hints, never applied to events. **Considered, not done:** a `page_note` field in the prompt's JSON so every run can report what it noticed, or a JSON schema (`output_config.format`) that rules out prose entirely; both are prompt changes needing `prompt_lab.py` re-tests on every tier. Decide after a few weeks of notes show whether they're useful.

### Switch to Claude Haiku 5.5 (2026-11-25)
**Why:** splits and short reads were output-side problems. gpt-4o-mini stops at 16,384 output tokens; a cut-off response is unparseable, so the page is split and re-read (Secret Group: 3 calls, 36K output tokens, 44% wasted), and the split drops boundary events. Separately, it sometimes returns valid but short JSON (Secret Group stopping after today, Toyota returning 1 event, Improv/Smart Financial stopping after page 1). Short reads twice in a row cancel real shows (Riot's Dec 15-21 week, 16 shows, 2026-11-22).

**prompt_lab results** (`prompt_lab.py <venue> --llm haiku`, same cached text for both models, 3-5 runs each, dates checked against approved rows):
| Venue | Haiku 5.5 (full prompt) | gpt-4o-mini |
|---|---|---|
| Secret Group | 117 events, 1 call, ~25K out, 73s; reads all 27 times written in titles | 115, 3 calls (split), no title times |
| Riot | 78 events, 1 call, ~21K out, 56s | 2 splits, ~645s in production |
| Toyota | 30/30 approved found, dates right | 1 event |
| Improv (pages joined) | 74/74 | 24-33/74 |
| Smart Financial (pages joined) | 36/36 | 22/36 |
| House of Blues, 713, Heights | all found, dates right | same |
| Bad Astronaut | 2027 shows dated 2027, 3/3 | dated 2026 in 1 of 3 |
| Dosey Doe | 53/54 (misses Toby Keith's Easy Money Band, 2027-05-06, every run) | 53-54/54 |
| Arena (minimal tier) | 20/20 link dates, 5/5 | 22/23 runs |
Haiku was 3-5x faster and identical run to run. It uses ~1.3-1.5x more output tokens per event (different tokenizer, and it fills `start_time`), but costs less per token ($0.10/$0.50 per M vs $0.15/$0.60) and never re-calls. Both models read Keith Sweat (Smart Financial) as 2026-12-20 where the DB row says 12-31: a page or DB question, not extraction.

**Scoring prompt on Haiku** (all venues above, 3 runs each): same accuracy as full, including Arena 20/20 (gpt-4o-mini misread Arena on this tier), with 10-50% fewer output tokens and faster runs (Heights 6.3K vs 12.4K tokens, Dosey Doe 7.1K vs 13.9K, Riot 14.4K vs 21.2K). **Gap:** the scoring tier has no `end_date`, so Toyota's two-day events (Houston Hoopfest Dec 12-13, PBR Dec 19-20) came back as one day and the second night would look missing; Improv listed each night separately and was unaffected. Add `end_date` (and re-test) before any venue uses the scoring tier. Full stays the default: descriptions, genres and event types still need improving.

**Open:** year chronology, short reads and missing times were measured on prompt_lab only; confirm them from production `[llm]` logs and `scrape_stats` over the first weeks. Per-page extraction for paginated venues stays in place, though Haiku reads joined pages fine. Pages are still cut at 100k characters (Riot ~114k), a gpt-4o-mini-era limit that Haiku's 1M input doesn't need.

### Prompt Tiers
Per-venue `prompt_tier` in VENUES (`FULL_FIELDS` / `PROMPT_FIELDS` in `universal_scraper.py`):
- `full` (default) — all fields, 1,246-character template
- `scoring` — only what `event_matching` scores on (name, dates, times, links, location), 439 characters
- `minimal` — name, start_date, event_url, 284 characters

Use `scoring`/`minimal` when a venue shows extraction problems (scoring tier lacks `end_date`, see the Haiku notes below); they don't ask for `event_type`, so the shared typing step fills it. Best practice:

**Event types, every scrape path** (2026-12-28): `assign_event_types` runs once per venue in `guarded_scrape`, after any path (LLM, JSON-LD, Timely, ICS, custom parsers). A venue's `event_type` fixes one type for all its events; otherwise events with no type go to `classify_event_types` (a names-only LLM call, type only, no genre) unless the venue sets `classify_types: False`; anything left is `music`. Before this, custom parsers (White Oak, SeeTickets, Mucky Duck) got no classification and saved as music, and the `event_type` setting was never read.

Model output is sensitive to exact prompt text, down to whitespace (Arena, 2026-11-18), so test any tier wording change with `prompt_lab.py` (cached page text, repeated runs; Arena scored against its link dates).

### Key Functions
- `scrape_page()` — Selenium page fetch with scroll + pagination support
- `get_content_hash()` / `get_stored_hash()` / `update_stored_hash()` — hash caching
- `pre_filter_dates()` — informational date logging (not used for filtering)
- `extract_events_with_llm_raw()` — main LLM extraction function
- `parse_white_oak_html()` — custom BeautifulSoup parser for White Oak
- `save_to_database()` — insert with exact + partial duplicate detection
- `check_canceled_events()` — weekly mode canceled event flagging

### Duplicate Detection
> **Live since 2026-11-09:** the unified scorer in `event_matching.py` ([design](https://claude.ai/artifact/Gev7r6tWdojSbV2fSzYDj2)) decides and writes every save and cancellation (`apply_unified`, `cancel_unified` in `universal_scraper.py`). Multi-venue city calendar feeds still use the legacy path below, which is otherwise retired, along with the weekly `detect_existing_duplicates`/`detect_url_date_conflicts` write sweeps. Switch with the `MATCH_ENGINE` env var: `unified` (default), `shadow` (log only, legacy writes — the rollback), `legacy`. Since 2026-11-22 a runner-up (a row that scored but lost to another) no longer counts as seen for cancellation; tied rows still do, until the tie is reviewed. A listing and row whose key links both exist but differ score -20 (an evidence-link mismatch stays -1). Links are compared without tracking parameters (`utm_*`, `fbclid`, `gclid`, `aff`, `afflky`; `match_link`), stored links keep them (2026-12-05, after Toyota's Hoopfest lost its `utm_` tags and was re-inserted). A venue with rows flagged as possibly canceled skips the unchanged-page (hash) check, so the second miss comes from a fresh read through normal matching (`has_flagged_rows`, 2026-12-21). Decisions are still logged to `match_log`; tests in `tests/test_golden_matches.py` and `tests/test_unified_writes.py`. Open scoring questions: the Scoring Review Items doc.

- **Exact match** (name + date + venue + start_time) → auto-skip
- **URL match** (`ticket_url` and/or `event_url` identifies the same event) → update in place (title/time/openers/price/URL drift all get refreshed on the existing row). Whether each URL field requires `start_date` to also match is controlled per-venue by three toggles stamped onto each event dict in `scrape_venue` — `dupe_use_ticket_url`, `dupe_use_event_url`, `dupe_use_start_date` (all default `True`, i.e. today's safe default: a URL match alone isn't enough, the date must agree too). A venue only gets `dupe_use_start_date: False` after confirming its URL is genuinely unique per occurrence (not a reused comic-profile or generic template page — see Improv Houston and Dan Electro's below) — only then does a URL match with a *different* date get treated as a correction (updates `start_date` in place) rather than falling through to a duplicate insert. If the corrected row was already `approved` and the venue isn't `auto_approve`, the correction also reverts it to `pending` so a human reviews the new date before it's public again.
- **Partial match** (same venue + date, fuzzy name similarity ≥ per-venue `duplicate_threshold`, default 0.5) → insert as `possible_duplicate`
- **Weekly automated sweep** (`--mode weekly` only) — `detect_existing_duplicates()` (same-date fuzzy-name pairs) and `detect_url_date_conflicts()` (same ticket_url/event_url, different start_date — the backstop for venues that don't have `dupe_use_start_date: False`) both run automatically, flagging matches as `possible_duplicate` for review. Added 2026-07-30 after a Heights Theater date-drift bug (LLM occasionally mis-extracted the wrong date for an already-known show on re-scrape) let 51 duplicate rows accumulate over ~6 weeks undetected — neither existing check compares URLs across *different* dates, so nothing ever flagged them until a manual review caught it.
- **`recurring` column** (`events.recurring`: `'possible'` / `'yes'` / `'no'` / NULL) — added 2026-09-24 because a shared URL across different dates isn't always a drift bug: a legitimately recurring class/show (Hotel Lucine's daily Sunset Pilates, a multi-night comedy residency) reuses one templated booking URL across many real, distinct dates on purpose. Before flagging a `detect_url_date_conflicts()` group, it's checked against `recurring`: `'no'` leaves flagging behavior unchanged (safety valve for a drift bug that coincidentally looks regular); `'yes'` (human-confirmed via the review dashboard) is propagated to any new same-URL rows and skips flagging entirely — no separate registry needed, since the sweep already re-scans the whole table weekly; otherwise, a group whose dates form a regular pattern (`_looks_recurring()` — same weekday 3+ times, or a constant day-to-day gap) gets stamped `'possible'` instead of flagged, surfaced in the dashboard for a human to confirm or reject.
- Scraping stats (`scrape_stats` table, surfaced on `/venue_health`) track `updated_events` and `date_corrections` per venue per run — a venue with a recurring `date_corrections` count is a sign its extraction is unstable, not that its shows keep genuinely moving. Feeds into that venue's health flag (yellow at ≥3/30d, red at ≥10/30d).

#### Exhibitions (2026-12-19)
An exhibition (art show, museum exhibit, installation open during venue hours) is one row for its whole run. The aggregator prompt asks for `event_type: 'exhibition'` and `series_url`; `classify_event_types` also knows the type. `normalize_exhibitions` makes the series page its `event_url`, clears times, and sets `end_date` to at least the listed day; `expand_multi_night_events` never splits one. Otherwise `end_date` grows as daily listings show the run. **Off for now:** `fill_exhibition_end_dates` reads the run's last date from The Events Calendar series page (venue setting `series_end_dates`, set nowhere yet) for a new exhibition, or when a listing comes within 3 days of the stored end. It needs a fresh browser per page (houcalendar challenges a second load in one session), and on 2026-12-19, after ~30 loads that day, series pages stopped loading (blank after 60s). Fragility (through 2027-01-06) and Crossroads (2027-01-02) read fine before that; a series' page 2 repeated page 1.
Matching (approved 2026-12-19): `_decide_venue` matches exhibitions only against exhibition rows and everything else only against non-exhibition rows. An exhibition matches by shared link or exact title with its date inside the run ± 30 days (`EXHIBITION_GAP_DAYS`); a match updates only `end_date`, and only to a later date (`_apply_exhibition_update`); `start_date` never moves. Exhibitions are never counted missing (no cancellation) and the leak monitor skips exhibition/show pairs. Candidate rows include exhibitions whose `end_date` is still within the history window. Tests in `tests/test_unified_writes.py`.

#### Verifying `dupe_use_start_date: False` for a venue
Don't set this flag on platform analogy alone (e.g. "it's Prekindle, like Heights, so it's probably fine") — verify directly:
1. Query the venue's active (`pending`/`approved`) rows for any `ticket_url`/`event_url` shared across more than one distinct `start_date`.
2. Compare `name`s across the different dates for each shared-URL group found:
   - **Same or near-identical name** (only formatting/opener drift) → check the dates themselves before concluding this is drift: if they're evenly spaced (same weekday every time, or a constant day-to-day gap — the same check `_looks_recurring()` uses), this is a **legitimately recurring series** (a weekly class, a multi-night residency), not a date-drift bug — those two cases produce the identical same-name/shared-URL signature. The correct fix is `recurring='yes'` on the group (see the `recurring` column above), **never** `dupe_use_start_date: False` — that would make `save_to_database` silently overwrite the single row's date in place on every future scrape instead of inserting each real occurrence, destroying legitimate distinct dates rather than just mis-flagging them (confirmed risk: Hotel Lucine's daily Sunset Pilates class matches this exact signature). Only once dates are irregular/arbitrary-looking is this the genuine date-drift signature the flag is for — safe to set `False`.
   - **Genuinely different names** sharing one URL → the link is a reused generic page (a comic's profile page, a recurring-weekly template, a category/series page), not a per-occurrence identifier. **Do not** set the flag — matches would silently merge unrelated shows (confirmed at Improv Houston and Dan Electro's).
3. Zero shared-URL rows found is inconclusive, not a green light. Default to leaving the venue on the safe default (`True`) unless there's separate, direct confirmation (e.g. diffing the HTML of two differently-numbered URLs for the same show, or the ticketing platform documenting its ID scheme as per-occurrence).

---

## Venues
```python
bad_astronaut       # Bad Astronaut Brewing Co.
white_oak           # White Oak Music Hall (custom BS4 parser, locations: Downstairs/Upstairs/Lawn)
heights_theater     # Heights Theater
last_concert        # Last Concert Cafe (inactive: not hosting events; `"inactive"` keeps the config, scheduled runs skip it; the Mac's Monday run checks its page, see below)
dan_electros        # Dan Electro's Guitar Bar
713_music_hall      # 713 Music Hall (Live Nation JSON-LD)
continental_club    # Continental Club Houston + Big Top Charlies (shared Timely page)
woodland_pavilion   # Cynthia Woods Mitchell Pavilion
house_of_blues      # House of Blues Houston (consolidated, location field used for rooms)
smart_financial     # Smart Financial Centre
improv_tx           # Improv Houston (paginated, filters Houston-only from TX page)
riot_comedy         # The Riot Comedy Club
bayou_music_center  # Bayou Music Center (Live Nation JSON-LD)
secret_group        # The Secret Group (comedy/music, EaDo)
hotel_lucine        # Hotel Lucine (Galveston; Cloudflare blocks Railway and the Mac)
echoes_htx          # Echoes (Montrose, site posts same-day ephemeral events — location on-site TBD, under active observation)
mood_room           # The Mood Room (EaDo, Ironworks Marketplace; Squarespace, posts close to the date; afternoon group, auto-approve like Echoes)
club_at_rudz        # The Club at Rudz (comedy upstairs at Rudyard's, replaced The Riot there; Eventbrite organizer page, needs the desktop window to load all shows)
scout_bar           # Scout Bar
armadillo_palace    # Goode Company Armadillo Palace
moth                # MOTH Presents
numbers             # Numbers (Montrose nightclub)
miller_outdoor      # Miller Outdoor Theatre (own site — previously only a byproduct of the city ICS feed)
docs_jazz           # Doc's Jazz Club
arena_theatre       # Arena Theatre (no visible listing text; the LLM reads dates from URL slugs, which it misreads — see to-do)
dosey_doe           # Dosey Doe - The Big Barn (The Woodlands)
den_comedy          # The Den Comedy Club (inside Wolfsmiths; Squarespace ticket store)
wolfsmiths          # Wolfsmiths (Google Calendar feed, ics_single_venue, 60 days out)
under_the_volcano   # Under the Volcano (links are band pages, ignored for matching)
avant_garden        # AvantGarden (Tendenci list view, 8 pages)
green_oaks_tavern   # Green Oaks Tavern, Humble (Google Calendar feed)
super_happy_fun_land # Super Happy Fun Land (Google Calendar feed, no times)
nine_pm             # 9PM Music Venue (9PM Presents)
emmits_place        # Emmit's Place
main_street_crossing # Main Street Crossing, Tomball (JSON-LD; also lists a few off-site shows; reject in review)
old_quarter         # Old Quarter Acoustic Cafe, Galveston (Prekindle)
the_end             # The End (East End; JSON-LD; FlikTix links; No Sleep Fest's Ticket Tailor shows there aren't listed)
bohemeos            # Bohemeo's (Events Calendar iCal feed; the list page's text loses titles)
discovery_green     # Discovery Green (month list; mostly non-show events, hidden by type)
notsuoh             # Notsuoh (Squarespace; weekly series span months and are missed)
cactus_music        # Cactus Music (record store in-stores; no event links)
kojak_cafe          # Kojak Cafe (Squarespace; Cloudflare lets the browser through)
ductwork            # Ductwork Houston (EDM club; pagination_sentinel on the last section's lazy-load trigger)
bfe_rock_club       # BFE Rock Club (Bandzoogle; 10s crawl delay)
texas_rodeo_saloon  # Texas Rodeo Saloon, Katy (Ticket Tailor box office; local group, Cloudflare blocks Railway)
jackies_kemah       # Jackie's Bar & Grill, Kemah (own events page; holiday promos come in hidden)

# Austin
emos_austin           # Emo's Austin (no shows listed since 2026-11-28; local: Vercel blocks Railway)
stubbs_austin         # Stubb's Bar-B-Q (Live Nation JSON-LD)
acl_live              # ACL Live at The Moody Theater
moody_center          # Moody Center
mohawk_austin         # The Mohawk (url is the site root, not /events/ — see VENUES.md)
cactus_cafe           # Cactus Cafe (UT Austin) — pending events need manual cleanup, see VENUES.md Open Items
come_and_take_it_live # Come and Take It Live
scoot_inn_austin      # Historic Scoot Inn (Live Nation JSON-LD)
vulcan_gas_company    # Vulcan Gas Company (mixed per-show ticketing platforms)
broken_spoke          # Broken Spoke (no ticketing, free/cover shows)
cap_city_comedy       # Cap City Comedy Club (Seat Engine JSON-LD, no LLM)
velveeta_room         # The Velveeta Room (Seat Engine, partial capture)
fallout_theater       # Fallout Theater
ballroom_29th_street  # 29th Street Ballroom (formerly Spider House Ballroom)
esthers_follies       # Esther's Follies (VBO box office plugin; saves specials only, the revue's run starts in 2019)
cheer_up_charlies     # Cheer Up Charlie's (inactive: open, but shows are only in a TuneHatch widget; reader parked)
antones_austin        # Antone's Nightclub (homepage list, paginated; /calendar/ is an AJAX month grid)
continental_club_austin # Continental Club Austin + Continental Gallery (Timely API)
cboys                 # C-Boy's Heart & Soul (Timely API)
hole_in_the_wall      # Hole in the Wall (Prekindle widget URL)
saxon_pub             # Saxon Pub (JSON-LD from Events Calendar month pages)
white_horse_austin    # White Horse (eventscalendar.co widget, clicked through by week)

# DFW (onboarded 2026-12-29/30; Path 1 page reads, Path 2 existing readers; see VENUES.md)
granada_theater dans_silverleaf trees_dallas deep_ellum_art_co sons_of_hermann free_man club_dada
tulips_ftw toyota_music_factory billy_bobs bomb_factory legacy_hall texas_live addison_improv
arlington_improv dallas_comedy_club longhorn_ballroom casa_manana bass_hall eisemann_center
dallas_symphony broadway_dallas dallas_opera irving_arts_center
house_of_blues_dallas  # local group (Vercel), as Houston
hyenas_comedy tannahills white_elephant   # JSON-LD
stomping_ground ariat_arena panther_island rhinestone_saloon   # iCal feeds
attpac lee_harveys    # inactive: held (rooms only on production pages; Wix month grid misdated)
```
See [VENUES.md](VENUES.md) for platform/config detail and capture-quality notes per venue.

---

## Railway Deployment
- **Web service:** `python review_dashboard.py` — Flask app
- **Daily cron:** `tini -- python universal_scraper.py --mode daily` — runs Tue-Sun at 6am UTC
- **Afternoon cron:** `tini -- python universal_scraper.py --mode daily --group afternoon` — daily at 17:00 UTC
- **Weekly cron:** `tini -- python universal_scraper.py --mode weekly` — runs every Monday at 6am UTC
- Cron start commands begin with `tini --` (2026-11-12): without an init process Python is PID 1, orphaned Chrome processes are never reaped, and from about the 50th Chrome launch every session fails ("failed to start a thread", "session not created"). A Railway start command replaces the Dockerfile ENTRYPOINT, so tini must stay in the start command. `scrape_page` also kills each Chrome's process group and logs `[procs] N processes, M zombies` per fetch.

- **Local (Mac) run:** venues tagged `"schedule_group": "local"` (Warehouse Live, Scout Bar, Texas Rodeo Saloon, Kojak; Cloudflare blocks Railway's IP. 713, House of Blues, Bayou, Punch Line, Stubb's, Scoot Inn, Emo's since 2026-12-28; Vercel blocks Railway) are skipped by the Railway daily runs and scraped by a launchd job (`~/Library/LaunchAgents/com.houeventlist.local-scrape.plist`, 9am) running `~/bin/group-events-local.sh` from a clone at `~/group-events-local` (pulls `origin/main` first; weekly mode on Mondays). The Railway weekly still tries them, to show whether they're still blocked.
- **Inactive venues (2026-12-28):** a venue with `"inactive": "<reason>"` is skipped by scheduled runs. The Mac's Monday run (`--mode weekly --group local`) loads each inactive venue's page without the LLM (`check_inactive_venues`; also `--check-inactive`) and logs a `scrape_stats` row (`scrape_mode='inactive_check'`, `events_read` = distinct date mentions like "Jan 9"); blocks there never suspend. The scrape check lists them, and flags "may be back" when a page that loaded mentions more dates than the previous check (a failed check counts as none). Those rows are left out of normal health and problem counts.
- **Run tracking (2026-12-07):** each non-dry run writes a `scrape_runs` row (`waiting` before the random delay, then `running`, then `ok`/`failed`; a row left `waiting`/`running` was cut short). `scrape_stats` rows carry `run_id`, `run_source`, `duration_s`, `events_read`, `page_chars`, `skipped_unchanged`, `llm_unparsed`. Unified writes log each changed field to `event_changes` (including tentative flags, cancellations), and `events.date_change_count`/`prev_start_date` count date moves per row.
- **Politeness and blocks (2026-12-21, `politeness.py`):** a challenge or blank page (a hung load, 39 bytes) suspends the venue for the origin that saw it (`railway`/`local`) with a review date 7 days out; suspended venues are skipped and listed in the scrape check. `politeness.py list | suspend | resume | allow [--until DATE]`: `resume` returns to normal (the next block suspends again), `allow` keeps scraping through blocks until a date or permanently (blocks still recorded). A venue's `"politeness": {"crawl_delay": s, "daily_page_budget": n}` applies to every fetch to its domains (Selenium and requests), tracked in `domain_requests`, shared by every process using the DB; no venue sets it yet. `"schedule_group": "polite"` venues are left out of the main daily/weekly runs; `--group polite --mode auto` (weekly on Mondays UTC) starts without the random delay, meant for an overnight cron (not created yet). Onboarding reviews robots.txt with `politeness.py robots <url>` (ONBOARDING.md).
- **Site errors (2026-12-28):** a page load with HTTP 5xx or 404/410, a short error page ("something went wrong", "heavy load", …), an unreachable host, or a Timely/AJAX/iCal fetch that fails or isn't readable raises `SiteError`: the venue is skipped that run (no LLM call, no cancellation check) and never suspended. HTTP 403/429 without challenge markup counts as a block. Both are logged in `scrape_stats` with `error_kind` (`block`, `site_error`, `other`; `politeness.py problems [--days N]`); the scrape check lists site errors and venues with fetch problems on 3+ of the last 7 days. Cap City's 12-27/28 outage (503 "queue full") was sent to the LLM before this.
- **Scrape check:** `python3 scrape_check.py [--hours N] [--json] [--write]` reports runs (missed, cut short), venue issues (health color changes, blocked, errors, unreadable/cut-off LLM output, short reads and pages) and data changes (review copies, tentative, cancellations, updates and date moves in place, backlog). `--write` stores the day's health in `venue_health_log`, which color changes are measured against.
- **Social posts (2026-12-18):** `python social_cron.py` (Mon `week`, Thu `weekend`, Fri `tonight`; `--dry-run --out DIR` renders without writing) picks events (`social/picker.py`), has Haiku choose the set and write names, blurbs and caption (`social/writer.py`, falls back to plain picks), renders 1080×1350 slides in headless Chrome (`social/render.py`, `templates/social/`), stores them in `social_posts`/`social_slides` and emails a review link through Resend (`social/notify.py`). The review page (`/social/<id>?t=<signed token>`, `social/web.py`) edits, re-renders, approves, rejects or cancels. Approval is a POST on that page, never an email link, since mail scanners open links. `REVIEW_REQUIRED` in `social/store.py` turns review off per city and post type (the post is approved at build and the email becomes a heads-up). Instagram publishing isn't built: download the approved slides from the review page. Env: `RESEND_API_KEY`, `SOCIAL_SECRET`, `SOCIAL_REVIEW_TO`, optional `SOCIAL_FROM`, `SOCIAL_BASE_URL`.

**Environment variables needed:**
- `DATABASE_URL` — Railway PostgreSQL public connection string
- `OPENAI_API_KEY`
- `ANTHROPIC_API_KEY` — required for the default `haiku` extraction (set on all crons and the web service 2026-11-25)
- `GROQ_API_KEY` (optional, for --llm groq)

---

## Flask Routes
```
GET  /                    # Review dashboard (pending events)
GET  /calendar            # Public calendar (approved + visible events)
POST /approve             # Single event approve
POST /batch_approve       # Batch approve
POST /reject              # Single event reject
POST /batch_reject        # Batch reject
POST /update              # Update event fields
POST /api/filter_events   # Dashboard filter endpoint
GET  /api/venues          # Venue list for filters
GET  /api/genres          # Genre list for filters
GET  /stats               # DB stats
GET  /debug               # Debug info
```

---

## Known Issues / To-Do

### LLM extraction weaknesses (observed 2026-11, no fix yet)
Two patterns to keep in mind when reviewing extraction output or designing normalization:
- **The first or day-of event is the least reliable.** The top listing on a page (often today's show, which venues restyle on the day) is where reads go wrong: Bad Astronaut's "do not resurrect" came back as the venue's own name on the morning of its 2026-11-07 show after three clean runs (its Prekindle slug is also blank: `/event/58642--houston`); Arena's 2026-10-29 run dated 14 shows to the run day; Secret Group's split second half defaulted every event to today (2026-11-02 dry run).
- **One misread propagates.** Output is generated event by event, so an early error becomes a pattern the model continues: Arena 2026-11-03 (one misread link date, then the next four shows in June), Arena 2026-11-06 (dates shifted a month to a year, as far as 2028), Heights (each show given the next show's date, because the date block sits after the show). Removing the first misread fixes everything after it; a shorter prompt (2026-11-03 trim) reduced the cascade from five wrong dates to one.

### In Progress
- [ ] **Manual Cloudflare pass** (added 2026-12-28): for venues Cloudflare challenges from Railway and the Mac (Hotel Lucine, Hotel Vegas, Levitt Pavilion Arlington), clear the check by hand in Chrome, then scrape with that cleared session. Not designed yet.
- [ ] **Revisit the Cultural Events Calendar on 2026-12-28** (suspended 2026-12-21, `politeness.py list`). Railway's weekly got a blank page on 12-21 after the scraper ignored robots.txt's `Crawl-Delay: 120` (16 pages ~20s apart, plus ~30 test loads on 12-19). Plan: one test page from Railway; if it loads, set `politeness` (`crawl_delay` 120, `daily_page_budget` ~16), `schedule_group: polite`, create the overnight polite cron (`--group polite --mode auto`, 1-2am Central), then `politeness.py resume houcalendar`. Its robots.txt: `search=yes, ai-train=no, use=reference` (keep calendar descriptions short, link back). If still blocked, ask the operator to allowlist us; the Theater District feed (`api.withapps.io`, 360 performances) covers the big theaters meanwhile.
- [ ] **PRIORITY: year chronology in extraction** (added 2026-11-10). Venues that list next-year shows without a year get them dated to the current year on some runs, so the save step drops them as past. Bad Astronaut's three 2027 shows (Prekindle, no year shown) came back on alternate runs (Nov 3, 7, 9 yes; Nov 5, 6, 8, 10 no). Under unified matching this makes approved future shows look missing: two misses in a row would cancel them (the legacy check ran before the past-date filter and matched by link, so it never saw this). Fix the year inference itself; until then, check future shows that venues list without a year and clear false tentative cancellation flags by hand.
  - **Findings 2026-11-11/12:** the live prompt (`extract_events_with_llm_raw`) has no year rule, only today's date; gpt-4o-mini dated Bad Astronaut's 2027 shows to 2026 in 5/5 runs (the "use 2026" prompt in `extract_events_with_llm` is dead code). Adding a year rule to the prompt fixed only 1/5.
  - **Candidate fix (shelved, not approved):** `git stash list` → "year-from-weekday fix". The LLM returns the page's `weekday`; `fix_year_from_weekday` (in `save_to_database`, before the past filter) moves a past date forward a year only when that weekday fits next year and not this one. Bad Astronaut 5/5 correct; no change on Heights, Doc's, Dan Electro's or Scout Bar (2 runs each); unit tests in the stash. Open points: `--dry-run` skips `save_to_database` so it wouldn't show the fix; a few more output tokens per event on pages near the split limit.
  - **Haiku 5.5 (2026-11-25):** Bad Astronaut's 2027 shows dated correctly in 3/3 prompt_lab runs and the first scraper dry run, with no prompt change. Watch production before closing; the shelved fix stays available.
- [x] **Overnight shows expanded into two nights** (added 2026-11-10, fixed 2026-12-22: `is_overnight_show` in `expand_multi_night_events` keeps a one-night range with `end_time` before `start_time` as one row; Texas Rodeo Saloon and Jackie's NYE were the 2026-12-22 cases).
- [ ] **HIGH: LLM prompt/response — short reads and missing times** (added 2026-11-18). Address together with the year-chronology item above; all are prompt/response issues, not page or scoring problems.
  - **Short reads:** Secret Group returns only today's 4-6 events on 7 of the last 20 daily runs (11/3-11/15), with 0 splits and valid JSON. Full runs (100-138 events) always split. Reproduced 2026-11-17 on a capture whose text held all 134 events (`debug_exports/secret_group_20261117_2138/`); 3 repeats on 2026-11-18 returned 133. A page-vs-output date-count check was considered and rejected (other root issues can trigger it); fix the prompt/response instead.
  - **Times not read:** 0 of 133 Secret Group events get a `start_time`, even titles that carry one ("Comedy Showcase 8pm", "Joe List … THU. 8PM SHOW"), though some DB rows do have times. Filling times by regex was rejected; fix in prompt/response. Without times, `multi_show`'s -40 can't separate early/late shows, and untimed different shows on one night score 59-69 (16 Secret Group leak pairs, e.g. MONDAY NIGHT COMEDY! / NIGHT COURT: Monday Open Mic Comedy).
  - **Haiku 5.5 (2026-11-25):** both look like gpt-4o-mini limits. Haiku read all 117 Secret Group events in one call in 8/8 runs (full and scoring prompts) and set the title time on 27/27 titled events. Confirm from production `[llm]` logs (a short read shows as `finish=end_turn` with a low event count).
- [x] Event title cleanup — strip `(SOLD OUT)`, `(NEW DATE)`, venue references, Riot suffixes (prompt TITLE CLEANUP + `strip_venue_reference`)
- [x] Add `sold_out`, `date_changed`, `openers` fields to DB and LLM prompt
- [x] Archive logic — move approved past events to `past_events` table (weekly job, `archive_past_events`)
- [x] Location filter in review dashboard (column filter)
- [x] Multi-night event expansion for Improv (e.g. "Apr 17-18" → two events) — `expand_multi_night_events`
- [ ] **Consolidate all duplicate/conflict detection into a single unified path.** **Status 2026-11-02:** built as `event_matching.py`, running in shadow mode. Go-live means switching `save_to_database` and `check_canceled_events` to the scorer's decisions, retiring `detect_existing_duplicates`/`detect_url_date_conflicts` as write jobs (the leak report replaces them), and moving the remaining per-venue flags into `link_trust`. Original rationale follows. Added 2026-10-04 after a run of unrelated-looking bugs all turned out to be variations on the same root problem: duplicate detection today isn't one system, it's five-plus independent mechanisms that each cover their own scenario and don't share assumptions — `save_to_database`'s exact-match/URL-match/near-match/partial-match chain, `detect_existing_duplicates()`, `detect_url_date_conflicts()`, the ICS skip-filter in `scrape_google_ics`, and `check_canceled_events`'s own separate fuzzy match. A fix to one (e.g. respecting `dupe_check_start_time` or `unreliable_urls`) doesn't automatically apply to the others, so the same class of bug keeps resurfacing in whichever path wasn't patched yet. Each has also grown its own per-venue escape hatches (`aliases`, `sub_venues`, `unreliable_urls`, `dupe_use_start_date`, `dupe_check_start_time`, `duplicate_threshold`...) layered on independently, with no single place that lists which venues need what or why. This isn't "review and patch the gaps" — it's **design one duplicate-detection path that every save/sweep/conflict-check scenario runs through**, so a venue's identity rules (which URL fields are trustworthy, whether start_time distinguishes real occurrences, whether its own name/sub-venues/aliases should be recognized by other sources) are defined once and apply everywhere automatically, instead of needing to be independently re-taught to each mechanism as gaps get found. Concrete bugs found this session, all traceable to the same scattering: Punch Line/HOB's generic `event_url` polluting the URL-match and `detect_url_date_conflicts()` (fixed in one path, would've resurfaced in the other); the NRG→Reliant Park rename exposing the ICS skip-filter's venue-name dependency; Toyota Center's `ticket_url` carousel misattribution (a cross-DOM-section merge, a failure mode none of the five mechanisms were designed to catch); exact-match's skip-without-update silently going stale (patched for `ticket_url`/`event_url`, but the same shape could exist unaudited elsewhere). VENUES.md's 2026-08-14 plan to "consolidate the scattered matching logic... into one shared function scoring URL + name + date together" (search `ticket_url`/`event_url` field misclassification entry) scoped exactly this and was never executed — this to-do is that work, now with substantially more evidence for why it can't stay deferred.
  - **Added 2026-10-19**: the unified design needs to be a tiered hierarchy, not one flat scoring function — matching confidence is fundamentally different depending on whether a reliable URL is present at all (URL-keyed identity is a different, stronger kind of evidence than name+date fuzzy matching, and the two shouldn't be blended into a single score). It also needs to take extraction-uncertainty flags as an input, not just field values — e.g. an event marked `extraction_split_boundary: true` (see the event-flags mechanism below) carries a known-elevated risk of being a corrupted half-read, independent of how well its fields happen to match anything, and the hierarchy should weight/handle that case differently rather than scoring it the same as an ordinary extraction.
- [ ] Review the city-calendar-sourced venues (`houcalendar`, `houston_city_calendar`) for cleanup — large unreviewed pending backlogs (e.g. Houston Museum of Natural Science, Sabine Street Studios, City Hall each in the 70-100 pending range). Focus first on parks with performing-arts stages (Miller Outdoor Theatre, Memorial Park, etc.) since those are the most likely to have real music/performing-arts events worth surfacing on the public calendar, versus generic city/civic listings.
- [ ] Broader review of city-calendar (ICS) dedup robustness — **2026-11-02 decision:** a venue has exactly one source; aggregators only cover venues nobody scrapes directly, so this reduces to making the ICS venue-name resolution reliable., not just backlog volume (the item above). Found 2026-10-01: the ICS skip-filter (`scrape_google_ics`, matches a directly-scraped venue's `name`/`aliases`/`sub_venues` against the event's derived venue string) only catches naming variants we've already thought to list — "NRG Stadium"/"NRG Center" slipped through against "NRG Park" (now `sub_venues`, see Reliant Park rename) and produced 6 live, publicly-duplicated events (5 Texans games + Karol G) before being caught by chance. Added a same-pass improvement (check the full ICS `LOCATION` string, not just its first comma-segment, against known names) but deferred the bigger question of whether this needs a venue-name-independent check (e.g. cross-matching name+date against directly-scraped venues' own events, regardless of what venue string the ICS feed reports) until a fuller audit of how much the public calendar currently relies on city-calendar sources.
- [x] Echoes HTX — resolved 2026-07-28: events live in an "Events" section on the homepage; url fixed.

- [ ] **City calendar feeds and unified matching** (added 2026-11-09). `houston_city_calendar` and `houcalendar` (multi-venue ICS feeds) are excluded from unified matching and stay on the legacy `save_to_database` path at go-live. Bring them in once venue resolution for aggregator rows (`aliases`/`sub_venues`, the ICS skip filter) moves into one shared function. Single-venue ICS feeds (`ics_single_venue`, e.g. The Den) are already matched normally.
- [ ] **Go-live: feed venue health from the unified matching path** (added 2026-11-09). Venue health's per-run counts (`updated_events`, `date_corrections`, `content_changes`, `link_changes`) come only from the legacy `save_to_database` path; shadow mode writes nothing to `scrape_stats`. When unified matching takes over writes, it must produce the same counts or venue health goes quiet. Also at go-live: per-row change counters for name, date (plus previous date, to spot oscillation) and start time, updated only by the new path.
- [x] **Unified matching go-live** — live 2026-11-09 (`MATCH_ENGINE=unified`).
- [ ] **No-op ties** (scoring, needs approval): a listing that ties two rows but has nothing new to write to its top row still opens a review item. Candidate: update the top row in place with no review. Example: Morat at Smart Financial (#11549/#11704, both approved, sibling cap 74/74). Rejected rows already don't count toward ties or the sibling cap (since 2026-11-06). Tracked in the Scoring Review Items doc.
- [ ] Status migration contract step: after go-live, move reads to `review_status`/`event_status` and drop the legacy `status` column and its sync trigger.
- [ ] Remaining `possible_duplicate` backlog (12 rows after the 2026-11-24 triage: Austin, City Hall and Dosey Doe private events) — triage with the scorer once it's live rather than by hand.
- [ ] **Image extraction for flyer-only venues** (added 2026-12-05). Some venues post their lineup only as a monthly calendar image, so the page text has no events. Candidate: fetch the current month's flyer and have Haiku read it (vision). Open points: picking the right image (Mo's rotates several in a carousel; Katie's filename carries the month), and flyers give no start times. Waiting on it:
  - Mo's Place (Katy) — `https://mosplacekaty.com/monthly-calendar/`, December flyer has ~31 nights (country acts Wed-Sat, karaoke).
  - Katie's Bar (Bacliff) — `https://katiesbar.live`, homepage "December-2026-Katies-Bar-Line-Up" image.
- [ ] **Event card identification** (added 2026-12-07, revisit ~12-21). Per-venue `card_selector` marking each event's block in the HTML before the LLM. First use: Discovery Green's month list tags cards `eventcard` (one show) or `series_programcard` ("Signature" program cards, untimed, `/signature-experiences/` links); drop a series card when the same day has an event card whose link slug contains the series slug (Screen on the Green, Flea by Night), keep it otherwise (Carols on the Green, Ice Rink). Later uses: event-aware content splits, keeping one of two overlapping listings. No iCal there; `/wp/v2/event` lacks series cards and repeat dates. Pending review: #20141/#20246 (Screen on the Green series card, Dec 19).
- [ ] **Series ID** (added 2026-12-07): group per-night rows of one run (residency, Ice Rink season) so calendar and review can show them as one entry; rows stay one per night. Possibly keyed on the series link.
- [ ] **`family` event type** (added 2026-12-07): Discovery Green's family programming (Ice Rink, skating events) is hidden as `other` today.
- [ ] **Kojak open mic** (2026-12-07): the LLM returned it as one Dec 8-31 range; hand-split into Tuesday rows #20154, #20271-#20273 (`recurring='yes'`). Check what the next read does with them.
- [ ] Doc's Jazz Club runs 7:00 and 9:30 shows on many nights; extraction only captures one per night.
- [ ] **Review scraping for optimization** (added 2026-11-02). A full Houston onboard dry run (34 venues, 1,326 events) took ~67 min, about twice the estimate. Slowest: Riot Comedy 645s (page is 114k chars, over the 100k input cap, so later events are cut off before extraction; split twice), House of Blues 367s and Toyota Center 352s, Secret Group 500s, Dosey Doe ~480s (one LLM split each), Smart Financial 169s (multiple category pages). Candidates: HTML trimming before the LLM for heavy pages, dropping low-value output fields (description, per-field confidence) to stay under the output cap, and per-venue run timing in `scrape_stats`. Also found: Last Concert's `/calendar/` URL now 404s (0 events).
  - **Pages with two overlapping event listings** (added 2026-11-10): per-venue section setting that keeps only the complete listing (or drops the repeat) before the LLM. Unified matching already skips in-scrape copies, but can't fix a skipped section (Dan Electro's: cards end Nov 28, a calendar below holds later dates; runs read 33 vs 41-45 events, so later shows get false tentative flags), fields mixed across sections (Toyota Center carousel links), or doubled page size (Riot desktop + mobile layouts, 114k chars). Toyota may still need its own parser.
- [ ] **Arena Theatre dates** (2026-11-05): the slug-date correction was removed to keep unified matching on a clean slate. The LLM reads dates from bare `/event/MMDDYY-` links and misreads some (2026-11-03: one link at temperature 0 consistently, a cascade under the old long prompt). Unified matching routes a misread date to review as a possible postponement; the legacy path inserts it as a new pending row. Revisit after scoring, prompt and normalization are refined; the venue's events API (`/wp-json/wp/v2/mec-events`, titles carry MM/DD/YY) needs Arena's okay first.
  - **Resolution (2026-11-18, prompt tiers):** the `minimal` prompt tier (name, start_date, event_url) read all 20 link dates correctly in 22 of 23 runs; the full prompt, or any extra field or line (start_time, event_type, genre, the timezone line), misread `013027` as 2027-02-03 in most runs, and twice cascaded (one day-first read, then the next four links shifted to June). **The read is sensitive to the exact prompt text:** one extra blank line before the JSON line took the minimal prompt from 20/20 to 0/10. Keep the tier prompts byte-for-byte as tested and re-run `prompt_lab.py` after any wording or whitespace change. Minimal prompt: 284 characters as a template (322 rendered for Arena). Scoring tier 439, full 1,246. Arena set to `prompt_tier: "minimal"` 2026-11-19. The page has no visible dates or names apart from the "NEXT EVENT" banner; names come from the link slugs (each card's `aria-label` holds the full title, but `html_to_text` drops attributes).
- [ ] **Austin focus: ACL Live location handling** (2026-11-05, deferred). `acl_live` books shows at more than one venue (The Moody Theater, 3TEN); the `location` field sometimes names which. Left as one venue for now; revisit how location should split venues when Austin becomes the focus. Evidence 2026-11-09: rows never get a room, so an 8pm 3TEN show and an 8pm Moody Theater show the same night (Daisy Grenade / Los Dos de Tamaulipas on Nov 19, Bryan Andrews / Chelsea Handler on Nov 20, likely Nov 27-28 too) look like one slot, and each keeps the other alive in shadow cancellation. Treating the rooms as rooms, or splitting ACL into two venues, clears it. Related case: 2026-11-09 Art Garfunkel replaced by Seal in the same slot scored 75 (update in place, correct); whether a headliner change on an approved row should go back to review is an open question.
- [ ] **`residency` flag for long nightly runs** (added 2026-11-10). Recurrence now means weekly/monthly-style repeats only; back-to-back days never count as recurring, at any length (`looks_recurring`). Broadway tour stops and Vegas-style residencies (many consecutive nights) need their own flag instead, likely tied to replacing the long-range guard below. Side effect to watch: a daily class like Hotel Lucine's Sunset Pilates is no longer detected as recurring.
- [x] **Scoring for daily or nightly series with no listed time**: resolved 2026-12-01 by removing the one-day window. Matching is same date only, so each night keeps its own row (Improv lost 8 nights to the window); a read that is a day off goes to postponement review. At `allows_multi_day` venues (Reliant, Smart Financial) an untimed pair can also match inside an `end_date` range.
  - A next night whose previous night is missing from the page (still upcoming, unclaimed) goes to review as a possible postponement instead of inserting.
  - A range match at 75+ moves the row's `start_date` without review. gpt-4o-mini sometimes read Reliant's second date as the start.
- [ ] **Monitor Haiku start/end dates** (added 2026-12-01). At Reliant it gives a single-day event the next listing's end date when both start the same day (ThriftCon 3/3 runs, HEB Feast 1/3) and read one start as the end date in 1 of 3 runs. A null `end_date` now clears the row's (`_apply_update`); an absent field doesn't.
- [ ] **After-midnight shows on the calendar** (design agreed 2026-11, not built): store the true date; the calendar shows a start before a configurable day split (default 3:00) with the previous day. Untimed shows are assumed to start before midnight on the listed date.
- [ ] **Recurring detection review** (added 2026-11-10). Real series go unflagged because recurrence is only checked at insert, only against rows the scorer loads (future + last 8 days, not `past_events`), only within same-link or exact-title groups, and the two-date rule accepts only a 7-day gap. Missed at Hotel Lucine: Sunday Yoga (biweekly Sundays, 7 more in past_events), Yappy Hour (first Thursday monthly), Drag Brunch (monthly Sundays). Candidates (scorer change, approval required): use past_events history; accept two dates on the same weekday at any multiple of 7 days; re-check existing rows in the weekly run. Impact today is small: scoring is unaffected for weekly/monthly series (occurrences are weeks apart); the flag only changes postponement routing when a future date vanishes as a new one appears. The Confirm Recurring group filter goes by shared link only, so series-page links (Doc's `/r/`) group unrelated shows.
- [ ] **Replace the 7-night long-range guard with something smarter** (added 2026-11-05). `expand_multi_night_events` keeps any range over `MAX_EXPANDED_NIGHTS` (7) as one row flagged `long_range` and holds it for review. That stops misread ranges (Arena 481 rows on 2026-11-03, Cactus Cafe 27 rows on 2026-08-01), but a legitimate long run (a Broadway tour stop, a Vegas-style residency with hundreds of nightly shows) would land as one review item instead of its real nights. Needs a way to tell a misread range from a real run, e.g. corroborating per-night listings on the page, a per-venue allowance, or the recurring-series machinery.
- [x] Weekly leak monitor: per-venue counts written to `scrape_stats` (`scrape_mode='leak_monitor'`, `leak_pairs`) each weekly run and shown as "Leaks" on venue health (2026-11-05).

### Architecture / Scale
- [ ] Venues table — migrate VENUES dict from scraper to DB
- [ ] Split the single sequential scrape run (decided 2026-11-12): per-venue subprocesses or separate cron groups; reuse one Chrome per worker only if needed
- [ ] Redis + RQ job queue for parallel scraping
- [ ] Scheduler service to replace cron
- [ ] LLM worker separation from scraper workers
- [ ] Target: 100 venues architecture, then scale to 1000+

### Future Features
- [ ] Recurring events engine (open mic, weekly shows)
- [ ] Day-of scrape for time/venue changes
- [ ] `tour_name` field
- [ ] Artist/headliner + openers fields with set times
- [ ] Event detail view
- [ ] Venue discovery automation (Google Places API, Songkick, etc.)
- [ ] User-submitted venue suggestions
- [x] `possible_duplicate` status filter in dashboard ("duplicates" special filter)

### ML Classification (exploratory, not scheduled)
Classical ML (not LLM) is a fit for the specific sub-tasks in the pipeline that are genuinely fixed-label classification problems — not for event extraction itself. Extraction (name/date/ticket_url identification, matching links to the right event) should stay LLM- or parser-based: every venue's page layout differs and changes over time, and a trained classifier only generalizes to layouts resembling its training data, unlike an LLM which needs zero venue-specific training. That tradeoff gets worse, not better, at the 100→1000 venue target.
- [ ] Duplicate-detection classifier — `match_log` (feature parts + legacy outcome + reviewer action) is now the label source.  replace the fixed fuzzy-name-ratio threshold (`SequenceMatcher`, hand-tuned per venue via `duplicate_threshold`) with a learned model over engineered features (name similarity, date/time delta, venue match, shared ticket_url/event_url). Label source: dashboard approve/reject actions on `possible_duplicate` rows — though this is a noisy signal (a reject doesn't always mean "confirmed duplicate"), and there isn't enough resolved volume yet to train on. Motivated by concrete false positives seen in practice (e.g. "Bob Schneider" vs "Bob Schneider – Early Show", "Texas Elite Auto Showcase" vs "Texas Trucking Show").
- [ ] Canceled-event detection — `check_canceled_events` also uses a fixed fuzzy-match threshold (0.85); same category of candidate as duplicate detection, same caveat about needing more labeled history first.

### Ground-Truth Date Verification (exploratory, not scheduled)
Idea from the 2026-07-30 Heights Theater date-drift cleanup: some ticket platforms (confirmed on Prekindle) expose an authoritative `startDate` via JSON-LD directly on the event page — that's how the correct dates were verified by hand during that cleanup. A venue could fetch that per-event page to confirm/correct the scraped date rather than trusting the flattened listing text alone. Deferred pending an eval of the LLM/compute cost impact (N extra HTTP fetches per scrape, one per event with a `ticket_url`) before committing to it — the weekly `detect_url_date_conflicts()` sweep added the same day is the current mitigation and doesn't have that cost.

---

## Important Notes

### DB Quirks
- Railway PostgreSQL uses `%s` placeholders, SQLite uses `?`
- `DATABASE_URL` uses `postgres://` prefix — must replace with `postgresql://` for psycopg2
- Railway console does not support `LIMIT` in queries
- Always use public connection string locally, not `postgres.railway.internal`

### White Oak Parser
- Uses custom BeautifulSoup parser (`parse_white_oak_html`) instead of LLM — too many events for token limits
- Extracts location from `tw-venue-name` span (Downstairs/Upstairs/Lawn)
- Extracts year from ticket URL href (handles 2027 shows correctly)

### JSON-LD venues (2026-12-24)
- `"jsonld_events": True` reads schema.org Event markup from the page (`jsonld_events.py`, `scrape_jsonld_venue`) instead of the LLM. Settings: `jsonld_url_field` (our field for the Event's `url`), `jsonld_title_prefixes` (stripped; a room value goes to `location`).
- Falls back to the venue's normal page read (LLM) when the markup has no upcoming events, is a short read (under half the 30-day median, median 6+, as in scrape_check), or would leave more active rows missing than the cancellation cap (`jsonld_problem`).
- `eventStatus` is passed through: canceled cancels the matched row at once and is never inserted; postponed sets `event_status='postponed'`; a later scheduled listing restores it. LLM listings carry no status and never change it (`_apply_update`, `_apply_listed_cancel`).
- Venues (2026-12-24): Cap City, 713 Music Hall, Bayou Music Center, Stubb's, Scoot Inn (Live Nation sites; `jsonld_url_field: ticket_url`), Main Street Crossing (artist-page links, evidence only), The End. Survey of the rest: Prekindle pages (Heights, Old Quarter, Bad Astronaut, Hole in the Wall) have JSON-LD but dates only, no times, so they stay on the page read; House of Blues, Punch Line, Riot and Numbers markup is partial.
- `jsonld_month_pages` (2026-12-28): read the JSON-LD of each `month_url` page (`months`) instead of the single `url`, for month-view calendars whose markup covers only the month shown; events repeated on neighboring months' grids are de-duplicated. Saxon Pub (The Events Calendar month view): the markup matched the grid exactly. Cap City keeps the single page (its markup holds every show).
- `jsonld_locality` keeps only events whose Place is in that town (Hyena's shared Fort Worth/Dallas/Albuquerque calendar); `jsonld_rooms` maps a Place-name substring to `location`; `jsonld_ignore_end` drops a site's wrong `endDate` (Hyena's ends each show a day late, 2026-12-29).
- Cap City first (255 shows through Nov 2027, per-show `/shows/` links, `ticket_url: key`). Its old rows were deleted and re-onboarded 2026-12-24 (backup `debug_exports/backups/cap_city_events_20261224.json`): the Dec 2 read had dated December shows a month late.

### eventscalendar.co widget (2026-12-28)
- `"eventscalendar_widget": {"weeks": N, "skip_titles": [regex]}` reads the eventscalendar.co "Events Calendar" Wix app (not The Events Calendar WordPress plugin) in a live browser (`eventscalendar_widget.py`, `scrape_eventscalendar_venue`), no LLM. The widget sits in a shadow root inside an iframe and shows one day of a week strip at a time: `walk` clicks each day that has events, then the next-week arrow; `read_events` parses title, full date and time span.
- Each next-week click fetches that week's data, so it goes through `politeness.before_fetch` for the venue's URL (crawl delay, daily budget). A widget that fails to load or respond raises `SiteError` (venue skipped, no cancellations); a short read (`jsonld_problem`'s rules) does too, since there's no page read to fall back on.
- Venues: White Horse (186 events over 8 weeks in ~32s). Its class names (`cl-view-week…`, `cl-event-list…`) are the widget's own; a change there shows as a site error or short read.

### Date marks (2026-12-26)
- `"date_marks": True` writes a calendar platform's machine-readable dates into the page text before the LLM reads it (`date_marks.py`, called from `html_to_text`): `[date: 2026-12-04]`, with a time when the markup has one and `to <end>` for runs. A list of platform names limits it (`["formidable"]`).
- Patterns: Formidable calendar day cells (`data-date`, skipping `.frm-inactive` cells, whose years are wrong), The Events Calendar month cells and list rows, Squarespace event lists, schema.org microdata (Tendenci). No date-like scanning, so datepicker settings and image paths are never read.
- Checks: the container must hold an event, a grid cell's visible day must equal its date, the date must fall within ~1 year back and 2 ahead; Tendenci's `T00:00:00` counts as no time. A failed check leaves that container as plain text. Each fetch logs `[dates] N marked, skipped {...}`; `scrape_stats.date_marks` stores the count.
- Why: month grids show bare day numbers. Shady Acres' grid keeps past shows, and the LLM moved them forward into late Dec and January (31 phantom rows, deleted 2026-12-24, backup `debug_exports/backups/shady_acres_phantoms_20261224.json`). Marked text dated every show right in 3/3 runs; unmarked reproduced the phantoms 3/3. Numbers came out the same either way (its text already has full dates).
- Venues: Shady Acres. Candidates already checked: Numbers, Cheer Up Charlie's, Saxon Pub (Events Calendar), Notsuoh (Squarespace), AvantGarden (Tendenci); those pages mostly print full dates already. Custom builds (Riot's `data-show-date`) aren't covered yet.

### Continental Club / Big Top
- Both venues share one Timely calendar URL
- Bypasses the LLM entirely — `timely_calendar_id` in VENUES config routes this venue straight to `scrape_timely_api`, which hits Timely's API directly
- Timely's own API response tags each event with a `taxonomy_venue` field, which `scrape_timely_api` reads directly to set `venue` per event — the split is Timely's own structured data, not LLM inference
- When the tag is blank (`timely_room`): the room named in the title (`timely_title_rooms`: "big top", then "continental club"), else `timely_default_room` (The Continental Club). Added 2026-11-25: a venue-side bulk edit on 2026-11-18 (13 events in one minute) dropped the tag, the old fallback saved them as copies under the config name "Continental Club Houston", and the copies left 8 approved Big Top rows unclaimed, so they were canceled. The run log prints how many events came back untagged. The API route was chosen 2026-05-10 over Selenium + LLM (exact dates, times, links and prices); the LLM path had split rooms by the same title wording

### Improv Houston
- Uses `improv_tx` key, scrapes the all-TX-venues page
- Paginated via `#moreshowsbtn` link detection; each page is extracted in its own LLM call (`extract_pages`, all `paginated` venues). Given all pages joined, gpt-4o-mini stopped after page 1
- Filters Houston-only events via `venue_instruction`
- Multi-night events (e.g. "Apr 17-18") not fully expanded — known limitation

### HOB Consolidation
- Three HOB rooms consolidated into one venue key (`house_of_blues`)
- Room stored in `location` field (Main Stage, Bronze Peacock, Foundation Room)

### Security
- Never commit API keys or DATABASE_URL to git
- Store in `~/.zshrc` for local dev, Railway env vars for production
- GitHub push protection will block commits containing secrets
