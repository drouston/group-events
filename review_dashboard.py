from flask import Flask, render_template, request, jsonify, url_for
from werkzeug.middleware.proxy_fix import ProxyFix
import json
import sqlite3
import os
from datetime import datetime, timedelta
from zoneinfo import ZoneInfo
from difflib import SequenceMatcher
from status_model import migrate_status_columns

CENTRAL = ZoneInfo('America/Chicago')

app = Flask(__name__)
# Railway's edge terminates TLS and forwards to the app over plain HTTP, setting
# X-Forwarded-Proto to indicate the original scheme -- without this, request.scheme /
# url_root / every url_for(..., _external=True) call reports http instead of https
# (still works via the 301 redirect, but it's an unnecessary hop and some stricter
# link-preview crawlers don't follow redirects for og:image). One hop of trust: Railway's
# own edge is the only proxy in front of this app.
app.wsgi_app = ProxyFix(app.wsgi_app, x_proto=1, x_host=1)

from social.web import bp as social_bp  # social post review pages (social_cron.py builds them)
app.register_blueprint(social_bp)

# Database configuration - use PostgreSQL if DATABASE_URL exists (production), else SQLite (local)
DATABASE_URL = os.environ.get('DATABASE_URL')

# Which domain shows which cities' events on the public calendar. Grouped by metro
# area for now (not per-city) - e.g. Houston/Woodlands/Sugar Land/Galveston are all
# "Houston" until a finer neighborhood-level breakdown is built. Unmatched hosts
# (local dev, the *.up.railway.app default domain) show everything unfiltered.
from cities import HOST_CITY_GROUPS

def get_allowed_cities():
    """Cities to show for the current request's domain, or None for no filter."""
    host = request.host.split(':')[0].lower()
    for domain, cities in HOST_CITY_GROUPS.items():
        if host == domain or host == f'www.{domain}':
            return cities
    return None

# Per-domain branding for the OG share-preview card (og_image.py): the abbreviation
# rendered on the card and the full city name used in its copy. This is one shared
# deployment serving multiple domains from the same running process, so branding has
# to be resolved per-request from the Host header (like get_allowed_cities() above) --
# a module-level constant/env var can't distinguish two domains hitting the same
# process at the same time. To add a future city: one entry here, one in
# HOST_CITY_GROUPS above.
HOST_CITY_BRANDING = {
    'houeventlist.com': {'abbr': 'HOU', 'name': 'Houston'},
    'atxeventlist.com': {'abbr': 'ATX', 'name': 'Austin'},
    'dfweventlist.com': {'abbr': 'DFW', 'name': 'Dallas-Fort Worth'},
}
DEFAULT_CITY_BRANDING = {'abbr': 'HOU', 'name': 'Houston'}

def get_city_branding():
    """Card abbreviation + display city name for the current request's domain."""
    host = request.host.split(':')[0].lower()
    for domain, branding in HOST_CITY_BRANDING.items():
        if host == domain or host == f'www.{domain}':
            return branding
    return DEFAULT_CITY_BRANDING

def get_db_connection():
    """Get database connection - PostgreSQL in production, SQLite locally"""
    if DATABASE_URL:
        # PostgreSQL connection
        import psycopg2
        # Railway provides postgres:// but psycopg2 needs postgresql://
        db_url = DATABASE_URL.replace('postgres://', 'postgresql://', 1)
        return psycopg2.connect(db_url)
    else:
        # SQLite connection (local development)
        return sqlite3.connect('events.db')

def get_event_by_id(event_id):
    """Fetch a single event by id as a dict, or None if not found."""
    conn = get_db_connection()
    c = conn.cursor()
    if DATABASE_URL:
        c.execute('SELECT * FROM events WHERE id = %s', (event_id,))
    else:
        c.execute('SELECT * FROM events WHERE id = ?', (event_id,))
    row = c.fetchone()
    event = dict(zip([col[0] for col in c.description], row)) if row else None
    conn.close()
    if event:
        event['scrape_url'] = scrape_url(event.get('source'))
    return event


def scrape_url(source):
    """The page a single-venue scraper reads (config url): an event's link when it has no
    event or ticket link. None for multi-venue feeds and unknown sources."""
    try:
        from universal_scraper import VENUES
    except Exception:
        return None
    cfg = VENUES.get(source or '')
    if not cfg or (cfg.get('ical_url') and not cfg.get('ics_single_venue')):
        return None
    return cfg.get('url')

from og_image import event_card_bp, init as init_og_image
init_og_image(get_db_connection, get_event_by_id, get_city_branding)
app.register_blueprint(event_card_bp)

def init_db():
    """Initialize database tables"""
    conn = get_db_connection()
    c = conn.cursor()
    
    if DATABASE_URL:
        c.execute('''CREATE TABLE IF NOT EXISTS events
                     (id SERIAL PRIMARY KEY,
                      name TEXT,
                      start_date TEXT,
                      end_date TEXT,
                      doors_time TEXT,
                      start_time TEXT,
                      end_time TEXT,
                      multi_day BOOLEAN DEFAULT FALSE,
                      venue TEXT,
                      location TEXT,
                      city TEXT,
                      state TEXT,
                      price TEXT,
                      ticket_url TEXT,
                      event_url TEXT,
                      description TEXT,
                      genre TEXT,
                      confidence TEXT,
                      notes TEXT,
                      status TEXT DEFAULT 'pending',
                      created_at TEXT,
                      approved_at TEXT,
                      event_type TEXT DEFAULT 'music',
                      visible BOOLEAN DEFAULT TRUE,
                      sold_out BOOLEAN DEFAULT FALSE,
                      date_changed BOOLEAN DEFAULT FALSE,
                      openers TEXT,
                      duplicate_of_id INTEGER,
                      cancel_flagged_at TEXT,
                      image_url TEXT,
                      recurring TEXT)''')

        # Idempotent — CREATE TABLE IF NOT EXISTS above is a no-op against the already-existing
        # production table, so this is the only thing that actually adds new columns to it. Run
        # here (not just in universal_scraper.py) since this web service is deployed separately
        # from the cron scraper and can't assume the scraper's own migration ran first.
        c.execute('''ALTER TABLE events ADD COLUMN IF NOT EXISTS recurring TEXT''')
        c.execute('''ALTER TABLE events ADD COLUMN IF NOT EXISTS flags TEXT''')

        c.execute('''CREATE TABLE IF NOT EXISTS past_events
                     (id SERIAL PRIMARY KEY,
                      name TEXT,
                      start_date TEXT,
                      end_date TEXT,
                      doors_time TEXT,
                      start_time TEXT,
                      end_time TEXT,
                      multi_day BOOLEAN DEFAULT FALSE,
                      venue TEXT,
                      location TEXT,
                      city TEXT,
                      state TEXT,
                      price TEXT,
                      ticket_url TEXT,
                      event_url TEXT,
                      description TEXT,
                      genre TEXT,
                      confidence TEXT,
                      notes TEXT,
                      status TEXT,
                      created_at TEXT,
                      approved_at TEXT,
                      archived_at TEXT,
                      event_type TEXT DEFAULT 'music',
                      visible BOOLEAN DEFAULT TRUE,
                      sold_out BOOLEAN DEFAULT FALSE,
                      date_changed BOOLEAN DEFAULT FALSE,
                      openers TEXT,
                      duplicate_of_id INTEGER,
                      image_url TEXT)''')

        c.execute('''CREATE TABLE IF NOT EXISTS scrape_stats
                     (id SERIAL PRIMARY KEY,
                      scrape_date TEXT,
                      venue TEXT,
                      total_scraped INTEGER,
                      total_approved INTEGER,
                      total_rejected INTEGER)''')

        # Same reasoning as the events.recurring migration above — universal_scraper.py adds
        # these lazily on its own next run, but this web service queries them directly (see
        # _venue_health_inner) and can't assume that run already happened. Bundling a column
        # that doesn't exist yet into a SELECT with ones that do fails the whole query, not
        # just that column, so this has to be proactive rather than left to a try/except.
        for col in ('new_events', 'canceled_events', 'total_pending', 'scrape_mode',
                    'updated_events', 'date_corrections', 'content_changes', 'splits', 'error', 'leak_pairs',
                    'link_changes', 'unstable_reads'):
            default = "''" if col == 'scrape_mode' else ('NULL' if col in ('error', 'leak_pairs') else '0')
            coltype = 'TEXT' if col in ('scrape_mode', 'error') else 'INTEGER'
            c.execute(f'''ALTER TABLE scrape_stats ADD COLUMN IF NOT EXISTS {col} {coltype} DEFAULT {default}''')

    else:
        c.execute('''CREATE TABLE IF NOT EXISTS events
                     (id INTEGER PRIMARY KEY AUTOINCREMENT,
                      name TEXT,
                      start_date TEXT,
                      end_date TEXT,
                      doors_time TEXT,
                      start_time TEXT,
                      end_time TEXT,
                      multi_day BOOLEAN DEFAULT FALSE,
                      venue TEXT,
                      location TEXT,
                      city TEXT,
                      state TEXT,
                      price TEXT,
                      ticket_url TEXT,
                      event_url TEXT,
                      description TEXT,
                      genre TEXT,
                      confidence TEXT,
                      notes TEXT,
                      status TEXT DEFAULT 'pending',
                      created_at TEXT,
                      approved_at TEXT,
                      event_type TEXT DEFAULT 'music',
                      visible BOOLEAN DEFAULT TRUE,
                      sold_out BOOLEAN DEFAULT FALSE,
                      date_changed BOOLEAN DEFAULT FALSE,
                      openers TEXT,
                      duplicate_of_id INTEGER,
                      cancel_flagged_at TEXT,
                      image_url TEXT,
                      recurring TEXT)''')

        # SQLite's ADD COLUMN has no IF NOT EXISTS — check first (dev-only path, but kept
        # consistent with the Postgres branch above for the same reason: CREATE TABLE IF NOT
        # EXISTS is a no-op against an already-existing local dev DB).
        c.execute("PRAGMA table_info(events)")
        existing_event_cols = {row[1] for row in c.fetchall()}
        if 'recurring' not in existing_event_cols:
            c.execute('''ALTER TABLE events ADD COLUMN recurring TEXT''')
        if 'flags' not in existing_event_cols:
            c.execute('''ALTER TABLE events ADD COLUMN flags TEXT''')

        c.execute('''CREATE TABLE IF NOT EXISTS past_events
                     (id INTEGER PRIMARY KEY AUTOINCREMENT,
                      name TEXT,
                      start_date TEXT,
                      end_date TEXT,
                      doors_time TEXT,
                      start_time TEXT,
                      end_time TEXT,
                      multi_day BOOLEAN DEFAULT FALSE,
                      venue TEXT,
                      location TEXT,
                      city TEXT,
                      state TEXT,
                      price TEXT,
                      ticket_url TEXT,
                      event_url TEXT,
                      description TEXT,
                      genre TEXT,
                      confidence TEXT,
                      notes TEXT,
                      status TEXT,
                      created_at TEXT,
                      approved_at TEXT,
                      archived_at TEXT,
                      event_type TEXT DEFAULT 'music',
                      visible BOOLEAN DEFAULT TRUE,
                      sold_out BOOLEAN DEFAULT FALSE,
                      date_changed BOOLEAN DEFAULT FALSE,
                      openers TEXT,
                      duplicate_of_id INTEGER,
                      image_url TEXT)''')

        c.execute('''CREATE TABLE IF NOT EXISTS scrape_stats
                     (id INTEGER PRIMARY KEY AUTOINCREMENT,
                      scrape_date TEXT,
                      venue TEXT,
                      total_scraped INTEGER,
                      total_approved INTEGER,
                      total_rejected INTEGER)''')

        # SQLite's ADD COLUMN has no IF NOT EXISTS — same pattern as the events.recurring
        # check above.
        c.execute("PRAGMA table_info(scrape_stats)")
        existing_cols = {row[1] for row in c.fetchall()}
        for col, coltype, default in (
            ('new_events', 'INTEGER', '0'), ('canceled_events', 'INTEGER', '0'),
            ('total_pending', 'INTEGER', '0'), ('scrape_mode', 'TEXT', "''"),
            ('updated_events', 'INTEGER', '0'), ('date_corrections', 'INTEGER', '0'),
            ('content_changes', 'INTEGER', '0'), ('splits', 'INTEGER', '0'), ('error', 'TEXT', 'NULL'), ('leak_pairs', 'INTEGER', 'NULL'), ('link_changes', 'INTEGER', '0'),
            ('unstable_reads', 'INTEGER', '0'),
        ):
            if col not in existing_cols:
                c.execute(f'''ALTER TABLE scrape_stats ADD COLUMN {col} {coltype} DEFAULT {default}''')

    migrate_status_columns(c, bool(DATABASE_URL))

    conn.commit()
    conn.close()

# Load events from scraper output
def load_pending_events():
    """Load pending events from database"""
    conn = get_db_connection()
    c = conn.cursor()
    ph = '%s' if DATABASE_URL else '?'
    
    c.execute(f'''SELECT id, name, start_date, end_date, doors_time, start_time, end_time,
             multi_day, venue, location, city, state,
             price, ticket_url, event_url, venue_url, description, genre, confidence, notes, event_type, visible,
             sold_out, date_changed, openers
             FROM events WHERE status = 'pending' ORDER BY start_date ASC''')

    events = []
    for row in c.fetchall():
        events.append({
            'id': row[0],
            'name': row[1],
            'start_date': row[2],
            'end_date': row[3],
            'doors_time': str(row[4]) if row[4] is not None else None,
            'start_time': str(row[5]) if row[5] is not None else None,
            'end_time': str(row[6]) if row[6] is not None else None,
            'multi_day': row[7],
            'venue': row[8],
            'location': row[9],
            'city': row[10],
            'state': row[11],
            'price': row[12],
            'ticket_url': row[13],
            'event_url': row[14],
            'venue_url': row[15],
            'description': row[16],
            'genre': row[17],
            'confidence': json.loads(row[18]) if row[18] else {},
            'notes': row[19] or '',
            'event_type': row[20] or 'music',
            'visible': row[21] if row[21] is not None else True,
            'sold_out': row[22] if row[22] is not None else False,
            'date_changed': row[23] if row[23] is not None else False,
            'openers': row[24]
        })
    
    conn.close()
    return events

# Save event to database
def save_event(event_data):
    conn = get_db_connection()
    c = conn.cursor()
    
    # Check for duplicates first
    if DATABASE_URL:
        c.execute('''SELECT id FROM events 
                     WHERE name = %s AND start_date = %s AND venue = %s AND status = 'approved' 
                     LIMIT 1''', 
                  (event_data['name'], event_data['start_date'], event_data['venue']))
    else:
        c.execute('''SELECT id FROM events 
                     WHERE name = ? AND start_date = ? AND venue = ? AND status = 'approved' 
                     LIMIT 1''', 
                  (event_data['name'], event_data['start_date'], event_data['venue']))
    
    if c.fetchone():
        print(f"Duplicate prevented: {event_data['name']} on {event_data['start_date']}")
        conn.close()
        return  # Already exists, don't insert
    
    # Insert if not duplicate
    if DATABASE_URL:
        c.execute('''INSERT INTO events 
                    (name, start_date, end_date, doors_time, start_time, end_time,
                    multi_day, venue, location, city, state, 
                    price, ticket_url, event_url, description, genre, confidence, notes,
                    status, created_at, event_type, visible, sold_out, date_changed, openers)
                    VALUES (%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s)''',
                (event_data['name'], event_data.get('start_date'),
                event_data.get('end_date'), event_data.get('doors_time'),
                event_data.get('start_time'), event_data.get('end_time'),
                event_data.get('multi_day', False),
                event_data['venue'], event_data.get('location'),
                event_data.get('city', ''), event_data.get('state', ''),
                event_data.get('price'), event_data.get('ticket_url'),
                event_data.get('event_url'), event_data.get('description'),
                event_data.get('genre'), json.dumps(event_data.get('confidence', {})),
                event_data.get('notes', ''), 'pending',
                datetime.now().isoformat(),
                event_data.get('event_type', 'music'),
                event_data.get('visible', True),
                event_data.get('sold_out', False),
                event_data.get('date_changed', False),
                event_data.get('openers')))
    else:
        c.execute('''INSERT INTO events 
                    (name, start_date, end_date, doors_time, start_time, end_time,
                    multi_day, venue, location, city, state, 
                    price, ticket_url, event_url, description, genre, confidence, notes,
                    status, created_at, event_type, visible, sold_out, date_changed, openers)
                    VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)''',
                (event_data['name'], event_data.get('start_date'),
                event_data.get('end_date'), event_data.get('doors_time'),
                event_data.get('start_time'), event_data.get('end_time'),
                event_data.get('multi_day', False),
                event_data['venue'], event_data.get('location'),
                event_data.get('city', ''), event_data.get('state', ''),
                event_data.get('price'), event_data.get('ticket_url'),
                event_data.get('event_url'), event_data.get('description'),
                event_data.get('genre'), json.dumps(event_data.get('confidence', {})),
                event_data.get('notes', ''), 'pending',
                datetime.now().isoformat(),
                event_data.get('event_type', 'music'),
                event_data.get('visible', True),
                event_data.get('sold_out', False),
                event_data.get('date_changed', False),
                event_data.get('openers')))
    conn.commit()
    conn.close()

@app.route('/published')
def published_events():
    """View and edit already published events"""
    conn = get_db_connection()
    c = conn.cursor()
    if DATABASE_URL:
        c.execute('''SELECT id, name, start_date, end_date, doors_time, start_time, end_time,
                     multi_day, venue, location, city, state,
                     price, ticket_url, event_url, venue_url, description, genre, notes
                     FROM events 
                     WHERE status = 'approved'
                     ORDER BY start_date ASC''')
    else:
        c.execute('''SELECT id, name, start_date, end_date, doors_time, start_time, end_time,
                     multi_day, venue, location, city, state,
                     price, ticket_url, event_url, venue_url, description, genre, notes
                     FROM events 
                     WHERE status = 'approved'
                     ORDER BY start_date ASC''')
    rows = c.fetchall()
    events = []
    for row in rows:
        events.append({
            'id': row[0],
            'name': row[1],
            'start_date': row[2],
            'end_date': row[3],
            'doors_time': str(row[4]) if row[4] is not None else None,
            'start_time': str(row[5]) if row[5] is not None else None,
            'end_time': str(row[6]) if row[6] is not None else None,
            'multi_day': row[7],
            'venue': row[8],
            'location': row[9],
            'city': row[10],
            'state': row[11],
            'price': row[12],
            'ticket_url': row[13],
            'event_url': row[14],
            'venue_url': row[15],
            'description': row[16],
            'genre': row[17],
            'notes': row[18]
        })
    conn.close()
    return render_template('published.html', events=events)

@app.route('/update_published', methods=['POST'])
def update_published():
    """Update an already published event"""
    event_data = request.json
    event_id = event_data.get('id')
    conn = get_db_connection()
    c = conn.cursor()
    if DATABASE_URL:
        c.execute('''UPDATE events 
                     SET name = %s, start_date = %s, end_date = %s, doors_time = %s,
                         start_time = %s, end_time = %s, multi_day = %s,
                         venue = %s, location = %s, price = %s, genre = %s, notes = %s
                     WHERE id = %s''',
                  (event_data['name'], event_data.get('start_date'), event_data.get('end_date'),
                   event_data.get('doors_time'), event_data.get('start_time'),
                   event_data.get('end_time'), event_data.get('multi_day', False),
                   event_data['venue'], event_data.get('location'),
                   event_data.get('price'), event_data.get('genre'),
                   event_data.get('notes'), event_id))
    else:
        c.execute('''UPDATE events 
                     SET name = ?, start_date = ?, end_date = ?, doors_time = ?,
                         start_time = ?, end_time = ?, multi_day = ?,
                         venue = ?, location = ?, price = ?, genre = ?, notes = ?
                     WHERE id = ?''',
                  (event_data['name'], event_data.get('start_date'), event_data.get('end_date'),
                   event_data.get('doors_time'), event_data.get('start_time'),
                   event_data.get('end_time'), event_data.get('multi_day', False),
                   event_data['venue'], event_data.get('location'),
                   event_data.get('price'), event_data.get('genre'),
                   event_data.get('notes'), event_id))
    conn.commit()
    conn.close()
    return jsonify({'status': 'success'})

@app.route('/delete_published', methods=['POST'])
def delete_published():
    """Delete a published event"""
    event_id = request.json.get('id')
    
    conn = get_db_connection()
    c = conn.cursor()
    
    ph = '%s' if DATABASE_URL else '?'
    # Rows marked as its possible duplicates would otherwise point at nothing.
    c.execute(f'UPDATE events SET duplicate_of_id = NULL WHERE duplicate_of_id = {ph}', (event_id,))
    c.execute(f'DELETE FROM events WHERE id = {ph}', (event_id,))

    conn.commit()
    conn.close()
    
    return jsonify({'status': 'success'})

@app.route('/dashboard-uinizti3')
def index():
    events = load_pending_events()
    
    return render_template('review.html', events=events)

@app.route('/debug')
def debug():
    import os
    db_url = os.environ.get('DATABASE_URL', 'NOT SET')
    masked = db_url[:30] + '...' if len(db_url) > 30 else db_url
    try:
        conn = get_db_connection()
        c = conn.cursor()
        c.execute("SELECT COUNT(*) FROM events WHERE status = 'approved'")
        count = c.fetchone()[0]
        conn.close()
        return jsonify({'DATABASE_URL': masked, 'approved_events': count})
    except Exception as e:
        return jsonify({'DATABASE_URL': masked, 'error': str(e)})

@app.route('/stats')
def stats():
    conn = get_db_connection()
    c = conn.cursor()
    ph = '%s' if DATABASE_URL else '?'

    # Total events by status
    c.execute("SELECT status, COUNT(*) FROM events GROUP BY status")
    status_counts = dict(c.fetchall())

    # Events by venue
    c.execute("""SELECT venue, COUNT(*) FROM events
                 WHERE status = 'approved' GROUP BY venue""")
    venue_counts = dict(c.fetchall())

    # Upcoming events (next 30 days)
    today = datetime.now().date().isoformat()
    future = (datetime.now().date() + timedelta(days=30)).isoformat()
    c.execute(f"""SELECT COUNT(*) FROM events
                 WHERE status = 'approved'
                 AND start_date >= {ph} AND start_date <= {ph}""", (today, future))
    upcoming_count = c.fetchone()[0]

    # Events by genre
    c.execute("""SELECT genre, COUNT(*) FROM events
                 WHERE status = 'approved' AND genre IS NOT NULL
                 GROUP BY genre""")
    genre_counts = dict(c.fetchall())
    
    conn.close()
    
    return jsonify({
        'status': status_counts,
        'venues': venue_counts,
        'upcoming': upcoming_count,
        'genres': genre_counts
    })

@app.route('/')
def calendar():
    conn = get_db_connection()
    c = conn.cursor()
    today_date = datetime.now(CENTRAL).date()
    today = today_date.isoformat()
    ph = '%s' if DATABASE_URL else '?'
    vis = 'true' if DATABASE_URL else '1'
    allowed_cities = get_allowed_cities()

    query = f'''SELECT id, name, start_date, end_date, doors_time, start_time, end_time,
                         multi_day, venue, location, city,
                         price, genre, description, event_type, sold_out, event_url, ticket_url, venue_url, event_status, source,
                         openers
                         FROM events
                         WHERE status = 'approved'
                         AND visible = {vis}
                         AND start_date >= {ph}'''
    params = [today]
    if allowed_cities:
        query += f" AND city IN ({', '.join([ph] * len(allowed_cities))})"
        params.extend(allowed_cities)
    # By time within each day; untimed events last.
    query += " ORDER BY start_date ASC, CASE WHEN COALESCE(start_time, '') = '' THEN 1 ELSE 0 END, start_time, name"

    c.execute(query, params)
    events = []
    for row in c.fetchall():
        events.append({
            'id': row[0],
            'name': row[1],
            'start_date': row[2],
            'end_date': row[3],
            'doors_time': row[4],
            'start_time': row[5],
            'end_time': row[6],
            'multi_day': row[7],
            'venue': row[8],
            'location': row[9],
            'city': row[10],
            'price': row[11],
            'genre': row[12],
            'description': row[13],
            'event_type': row[14] or 'other',
            'sold_out': row[15] if row[15] is not None else False,
            'event_url': row[16],
            'ticket_url': row[17],
            'venue_url': row[18],
            'scrape_url': scrape_url(row[20]),
            'event_status': row[19],
            'openers': row[21],
        })
    conn.close()

    venues = sorted(set(e['venue'] for e in events if e['venue']))
    genres = sorted(set(e['genre'] for e in events if e['genre']))

    # --- Type counts for summary cards ---
    type_counts = {}
    for e in events:
        et = e['event_type']
        type_counts[et] = type_counts.get(et, 0) + 1

    # Fixed card order; festival may be 0 until classification catches up
    card_types = [
        ('music', 'Music'),
        ('comedy', 'Comedy'),
        ('sports', 'Sports'),
        ('performing_arts', 'Performing Arts'),
        ('festival', 'Festivals'),
    ]
    type_summary = [
        {'type': key, 'label': label, 'count': type_counts.get(key, 0)}
        for key, label in card_types
    ]

    # --- This week / Next week card ---
    # Mon=0 ... Sun=6.
    weekday = today_date.weekday()
    days_since_monday = weekday
    this_monday = today_date - timedelta(days=days_since_monday)
    this_wednesday = this_monday + timedelta(days=2)

    if today_date <= this_wednesday:
        # Mon–Wed: show the remaining Mon–Wed window of this week
        week_label = 'This Week'
        week_start = this_monday.isoformat()
        week_end = this_wednesday.isoformat()
    else:
        # Thu–Sun: show the full upcoming Mon–Sun (7 days)
        week_label = 'Next Week'
        next_monday = this_monday + timedelta(days=7)
        next_sunday = next_monday + timedelta(days=6)
        week_start = next_monday.isoformat()
        week_end = next_sunday.isoformat()

    this_week = [
        e for e in events
        if week_start <= e['start_date'] <= week_end
    ]

    # --- This weekend: Thu-Sun, all non-private event types ---
    days_since_thursday = (weekday - 3) % 7
    this_thursday = today_date - timedelta(days=days_since_thursday)
    this_sunday = this_thursday + timedelta(days=3)

    if today_date > this_sunday:
        this_thursday += timedelta(days=7)
        this_sunday += timedelta(days=7)

    weekend_start = this_thursday.isoformat()
    weekend_end = this_sunday.isoformat()
    weekend_types = {'music', 'comedy', 'performing_arts', 'festival', 'sports'}
    this_weekend = [
        e for e in events
        if e['event_type'] in weekend_types and weekend_start <= e['start_date'] <= weekend_end
    ]

    # Highlight cards show at most this many; the totals let the card say what was left out.
    HIGHLIGHT_CAP = 25
    this_week_total, this_weekend_total = len(this_week), len(this_weekend)
    this_week, this_weekend = this_week[:HIGHLIGHT_CAP], this_weekend[:HIGHLIGHT_CAP]

    city_name = get_city_branding()['name']

    return render_template(
        'calendar.html',
        events=events,
        venues=venues,
        genres=genres,
        type_summary=type_summary,
        week_label=week_label,
        this_week=this_week,
        this_weekend=this_weekend,
        this_week_total=this_week_total,
        this_weekend_total=this_weekend_total,
        city_name=city_name,
        og_image_url=url_for('event_card.homepage_card_image', _external=True),
        og_url=url_for('calendar', _external=True),
    )

@app.route('/api/events')
def api_events():
    conn = get_db_connection()
    c = conn.cursor()
    
    venue = request.args.get('venue')
    genre = request.args.get('genre')
    start_date = request.args.get('start_date')
    end_date = request.args.get('end_date')
    
    query = "SELECT * FROM events WHERE status = 'approved'"
    params = []
    
    if venue:
        query += " AND venue = ?"
        params.append(venue)
    if genre:
        query += " AND genre = ?"
        params.append(genre)
    if start_date:
        query += " AND start_date >= ?"
        params.append(start_date)
    if end_date:
        query += " AND start_date <= ?"
        params.append(end_date)
    
    query += " ORDER BY start_date ASC"
    
    c.execute(query, params)
    events = c.fetchall()
    conn.close()
    
    return jsonify({'events': [dict(zip([col[0] for col in c.description], row)) for row in events]})

def do_approve_event(event_data):
    conn = get_db_connection()
    c = conn.cursor()
    now = datetime.now().isoformat()
    if DATABASE_URL:
        c.execute('''UPDATE events SET review_status = 'approved', status = 'approved', approved_at = %s,
                     event_status = CASE WHEN event_status = 'canceled' THEN 'scheduled' ELSE event_status END
                     WHERE id = %s''',
                  (now, event_data['id']))
    else:
        c.execute('''UPDATE events SET review_status = 'approved', status = 'approved', approved_at = ?,
                     event_status = CASE WHEN event_status = 'canceled' THEN 'scheduled' ELSE event_status END
                     WHERE id = ?''',
                  (now, event_data['id']))
    conn.commit()
    conn.close()

# Fields a review row can carry onto an existing event when the reviewer chooses Update.
UPDATE_FIELDS = ('name', 'start_date', 'end_date', 'doors_time', 'start_time', 'end_time', 'price',
                 'ticket_url', 'event_url', 'description', 'genre', 'location', 'openers',
                 'sold_out', 'event_type', 'visible')


def do_update_from_review(source_id, target_id):
    """Reviewer chose Update: copy the review row's non-empty details onto the linked event,
    then reject the review row and link it to that event. The target keeps its review status;
    a canceled target comes back as scheduled."""
    conn = get_db_connection()
    c = conn.cursor()
    ph = '%s' if DATABASE_URL else '?'
    cols = ', '.join(UPDATE_FIELDS)
    c.execute(f'SELECT {cols} FROM events WHERE id = {ph}', (source_id,))
    src = c.fetchone()
    c.execute(f'SELECT id, event_status FROM events WHERE id = {ph}', (target_id,))
    tgt = c.fetchone()
    if not src or not tgt or int(source_id) == int(target_id):
        conn.close()
        raise ValueError('Both a review row and a different existing event are required')
    changes = {f: v for f, v in zip(UPDATE_FIELDS, src) if v not in (None, '')}
    if tgt[1] == 'canceled':
        changes['event_status'] = 'scheduled'
    if changes:
        c.execute(f"UPDATE events SET {', '.join(f'{k} = {ph}' for k in changes)} WHERE id = {ph}",
                  list(changes.values()) + [target_id])
    c.execute(f"UPDATE events SET review_status = 'rejected', status = 'rejected', duplicate_of_id = {ph} WHERE id = {ph}",
              (target_id, source_id))
    conn.commit()
    conn.close()
    return sorted(changes)


@app.route('/update_from_review', methods=['POST'])
def update_from_review():
    data = request.json
    try:
        updated = do_update_from_review(data['id'], data['target_id'])
        return jsonify({'status': 'success', 'updated_fields': updated})
    except Exception as e:
        return jsonify({'status': 'error', 'message': str(e)}), 400


@app.route('/approve', methods=['POST'])
def approve_event():
    event_data = request.json
    do_approve_event(event_data)
    return jsonify({'status': 'success'})

@app.route('/batch_approve', methods=['POST'])
def batch_approve():
    events_data = request.json.get('events', [])
    for event_data in events_data:
        do_approve_event(event_data)
    return jsonify({'status': 'success', 'count': len(events_data)})

def do_reject_event(event_data):
    conn = get_db_connection()
    c = conn.cursor()
    if DATABASE_URL:
        c.execute("UPDATE events SET review_status = 'rejected', status = 'rejected' WHERE id = %s",
                  (event_data['id'],))
    else:
        c.execute("UPDATE events SET review_status = 'rejected', status = 'rejected' WHERE id = ?",
                  (event_data['id'],))
    conn.commit()
    conn.close()

def do_set_recurring(event_id, value):
    conn = get_db_connection()
    c = conn.cursor()
    if DATABASE_URL:
        c.execute('UPDATE events SET recurring = %s WHERE id = %s', (value, event_id))
    else:
        c.execute('UPDATE events SET recurring = ? WHERE id = ?', (value, event_id))
    conn.commit()
    conn.close()

def do_clear_tentative(event_id):
    """Clear a first-miss flag. The next miss starts the two-miss count over."""
    conn = get_db_connection()
    c = conn.cursor()
    ph = '%s' if DATABASE_URL else '?'
    c.execute(f"""UPDATE events SET cancel_flagged_at = NULL, event_status = 'scheduled'
                  WHERE id = {ph} AND event_status = 'tentative'""", (event_id,))
    cleared = c.rowcount
    conn.commit()
    conn.close()
    return cleared

@app.route('/clear_tentative', methods=['POST'])
def clear_tentative():
    if not do_clear_tentative(request.json['id']):
        return jsonify({'status': 'error', 'message': 'Event is no longer tentative; refresh the list'}), 409
    return jsonify({'status': 'success'})

@app.route('/batch_set_recurring', methods=['POST'])
def batch_set_recurring():
    payload = request.json
    value = payload.get('value')
    if value not in ('yes', 'no'):
        return jsonify({'status': 'error', 'message': "value must be 'yes' or 'no'"}), 400
    events_data = payload.get('events', [])
    for event_data in events_data:
        do_set_recurring(event_data['id'], value)
    return jsonify({'status': 'success', 'count': len(events_data)})

def do_update_event(event_data):
    conn = get_db_connection()
    c = conn.cursor()

    # Form selects send "true"/"false" strings; coerce to real booleans
    def to_bool(val, default=False):
        if isinstance(val, bool): return val
        if isinstance(val, str): return val.lower() not in ('false', '0', '')
        return default

    # Empty strings from cleared inputs should be stored as NULL
    def str_or_none(key):
        v = event_data.get(key)
        return v if v else None

    visible = to_bool(event_data.get('visible'), default=True)
    multi_day = to_bool(event_data.get('multi_day'), default=False)

    args = (
        event_data['name'], str_or_none('start_date'), str_or_none('end_date'),
        str_or_none('doors_time'), str_or_none('start_time'), str_or_none('end_time'),
        multi_day, event_data['venue'], str_or_none('location'),
        str_or_none('price'), str_or_none('genre'),
        event_data.get('notes', ''), event_data.get('event_type', 'music'),
        visible, str_or_none('event_url'), str_or_none('ticket_url'), str_or_none('venue_url'),
        event_data['id']
    )

    if DATABASE_URL:
        c.execute('''UPDATE events SET name=%s, start_date=%s, end_date=%s, doors_time=%s,
                     start_time=%s, end_time=%s, multi_day=%s,
                     venue=%s, location=%s, price=%s, genre=%s, notes=%s,
                     event_type=%s, visible=%s,
                     event_url=%s, ticket_url=%s, venue_url=%s
                     WHERE id=%s''', args)
    else:
        c.execute('''UPDATE events SET name=?, start_date=?, end_date=?, doors_time=?,
                     start_time=?, end_time=?, multi_day=?,
                     venue=?, location=?, price=?, genre=?, notes=?,
                     event_type=?, visible=?,
                     event_url=?, ticket_url=?, venue_url=?
                     WHERE id=?''', args)
    conn.commit()
    conn.close()

@app.route('/batch_reject', methods=['POST'])
def batch_reject():
    events_data = request.json.get('events', [])
    for event_data in events_data:
        do_reject_event(event_data)
    return jsonify({'status': 'success', 'count': len(events_data)})

@app.route('/reject', methods=['POST'])
def reject_event():
    event_data = request.json
    do_reject_event(event_data)
    return jsonify({'status': 'success'})

@app.route('/update', methods=['POST'])
def update_event():
    event_data = request.json
    try:
        do_update_event(event_data)
        return jsonify({'status': 'success'})
    except Exception as e:
        import traceback
        return jsonify({'status': 'error', 'message': str(e), 'trace': traceback.format_exc()}), 500

@app.route('/api/filter_events', methods=['POST'])
def filter_events():
    """Filter and sort events based on criteria"""
    filters = request.json
    
    conn = get_db_connection()
    c = conn.cursor()
    ph = '%s' if DATABASE_URL else '?'
    
    query = '''SELECT id, name, start_date, end_date, doors_time, start_time, end_time,
               multi_day, venue, location, city, state,
               price, ticket_url, venue_url, description, genre, confidence, notes, status, created_at,
               event_type, visible, sold_out, date_changed, openers, event_url, duplicate_of_id, recurring, flags,
               review_status, event_status
               FROM events WHERE 1=1'''
    params = []
    
    if filters.get('status') and filters['status'] != 'all':
        if filters['status'] == 'pending':
            query += f' AND status IN ({ph}, {ph})'
            params.extend(['pending', 'possible_duplicate'])
        elif filters['status'] in ('tentative', 'postponed'):
            query += f' AND event_status = {ph}'
            params.append(filters['status'])
        else:
            query += f' AND status = {ph}'
            params.append(filters['status'])
    
    if filters.get('venue') and filters['venue'] != 'all':
        query += f' AND venue = {ph}'
        params.append(filters['venue'])

    if filters.get('city') and filters['city'] != 'all':
        query += f' AND city = {ph}'
        params.append(filters['city'])
    
    if filters.get('genre') and filters['genre'] != 'all':
        query += f' AND genre = {ph}'
        params.append(filters['genre'])

    if filters.get('event_type') and filters['event_type'] != 'all':
        query += f' AND event_type = {ph}'
        params.append(filters['event_type'])

    if filters.get('date_from'):
        query += f' AND start_date >= {ph}'
        params.append(filters['date_from'])
    
    if filters.get('date_to'):
        query += f' AND start_date <= {ph}'
        params.append(filters['date_to'])
    
    if filters.get('search'):
        query += f' AND LOWER(name) LIKE {ph}'
        params.append(f"%{filters['search'].lower()}%")
    
    if filters.get('missing_data'):
        query += ' AND (price IS NULL OR genre IS NULL OR start_time IS NULL)'
    
    if filters.get('has_end_date'):
        query += ' AND end_date IS NOT NULL AND end_date != start_date'

    sort_by = filters.get('sort_by', 'start_date')
    sort_order = filters.get('sort_order', 'asc')
    
    sort_mapping = {
        'start_date': 'start_date',
        'venue': 'venue',
        'created': 'created_at',
        'name': 'name'
    }
    
    sort_col = sort_mapping.get(sort_by, 'start_date')
    query += f' ORDER BY {sort_col} {sort_order.upper()}'
    
    c.execute(query, params)
    rows = c.fetchall()
    
    events = []
    for row in rows:
        event = {
            'id': row[0],
            'name': row[1],
            'start_date': row[2],
            'end_date': row[3],
            'doors_time': str(row[4]) if row[4] is not None else None,
            'start_time': str(row[5]) if row[5] is not None else None,
            'end_time': str(row[6]) if row[6] is not None else None,
            'multi_day': row[7],
            'venue': row[8],
            'location': row[9],
            'city': row[10],
            'state': row[11],
            'price': row[12],
            'ticket_url': row[13],
            'venue_url': row[14],
            'description': row[15],
            'genre': row[16],
            'confidence': json.loads(row[17]) if row[17] else {},
            'notes': row[18],
            'status': row[19],
            'created_at': row[20],
            'event_type': row[21] or 'music',
            'visible': row[22] if row[22] is not None else True,
            'sold_out': row[23] if row[23] is not None else False,
            'date_changed': row[24] if row[24] is not None else False,
            'openers': row[25],
            'event_url': row[26],
            'duplicate_of_id': row[27],
            'recurring': row[28],
            'flags': json.loads(row[29]) if row[29] else [],
            'review_status': row[30],
            'event_status': row[31]
        }
        events.append(event)
    
    orig_ids = [e['duplicate_of_id'] for e in events if e.get('duplicate_of_id')]
    if orig_ids:
        ph_list = ','.join([ph] * len(orig_ids))
        c.execute(f'SELECT id, name, start_date, venue FROM events WHERE id IN ({ph_list})', orig_ids)
        orig_map = {row[0]: {'name': row[1], 'start_date': row[2], 'venue': row[3]} for row in c.fetchall()}
        for event in events:
            if event.get('duplicate_of_id') and event['duplicate_of_id'] in orig_map:
                event['duplicate_of'] = orig_map[event['duplicate_of_id']]
    
    conn.close()
    
    if filters.get('has_duplicates'):
        events = [e for e in events if e['status'] == 'possible_duplicate']

    if filters.get('recurring_possible'):
        events = [e for e in events if e['recurring'] == 'possible']
    
    return jsonify({'events': events, 'count': len(events)})

@app.route('/api/venues')
def get_venues():
    """Get list of all unique venues"""
    conn = get_db_connection()
    c = conn.cursor()
    c.execute('SELECT DISTINCT venue FROM events ORDER BY venue')
    venues = [row[0] for row in c.fetchall()]
    conn.close()
    return jsonify({'venues': venues})

@app.route('/api/genres')
def get_genres():
    """Get list of all unique genres"""
    conn = get_db_connection()
    c = conn.cursor()
    c.execute('SELECT DISTINCT genre FROM events WHERE genre IS NOT NULL ORDER BY genre')
    genres = [row[0] for row in c.fetchall()]
    conn.close()
    return jsonify({'genres': genres})

@app.route('/api/cities')
def get_cities():
    """Get list of all unique cities"""
    conn = get_db_connection()
    c = conn.cursor()
    c.execute('SELECT DISTINCT city FROM events WHERE city IS NOT NULL AND city != \'\' ORDER BY city')
    cities = [row[0] for row in c.fetchall()]
    conn.close()
    return jsonify({'cities': cities})

try:
    from universal_scraper import VENUES as _SCRAPER_VENUES
    VENUE_KEY_TO_NAME = {k: v['name'] for k, v in _SCRAPER_VENUES.items()}
except Exception:
    VENUE_KEY_TO_NAME = {}

def _merge_scraper_venues(c_rows, pairs):
    """One health row per single-venue scraper: venues it wrote under other names (Continental's
    two rooms, renames) are summed into its config name, where its scrape_stats are logged.
    City calendar feeds keep one row per venue."""
    alias = {}
    for venue, source in pairs:
        cfg = _SCRAPER_VENUES.get(source) if VENUE_KEY_TO_NAME else None
        if not cfg or venue == cfg['name'] or (cfg.get('ical_url') and not cfg.get('ics_single_venue')):
            continue
        alias[venue] = cfg['name']
    merged = {}
    for row in c_rows:
        name = alias.get(row[0], row[0])
        if name in merged:
            merged[name] = [name] + [(a or 0) + (b or 0) for a, b in zip(merged[name][1:], row[1:])]
        else:
            merged[name] = [name] + list(row[1:])
    return sorted(merged.values(), key=lambda r: -(r[1] or 0))


def _report_html(markdown):
    """The report's small markdown subset (#, ##, -, nested -, **bold**) as HTML."""
    import html as _html
    import re as _re
    out, depth = [], 0
    for line in markdown.split('\n'):
        text = _re.sub(r'\*\*(.+?)\*\*', r'<strong>\1</strong>', _html.escape(line.strip()))
        level = 0 if not line.lstrip().startswith('- ') else (2 if line.startswith('  ') else 1)
        while depth > level:
            out.append('</ul>')
            depth -= 1
        while depth < level:
            out.append('<ul>')
            depth += 1
        if level:
            out.append(f'<li>{text[2:]}</li>')
        elif line.startswith('## '):
            out.append(f'<h2>{text[3:]}</h2>')
        elif line.startswith('# '):
            out.append(f'<h1>{text[2:]}</h1>')
        elif text:
            out.append(f'<p>{text}</p>')
    out += ['</ul>'] * depth
    return '\n'.join(out)


@app.route('/reports')
@app.route('/reports/<report_date>')
def reports(report_date=None):
    """Daily scrape reports, saved by scrape_check.save_today() at the end of each scrape run."""
    conn = get_db_connection()
    c = conn.cursor()
    try:
        if report_date:
            c.execute("SELECT report_date, markdown FROM scrape_reports WHERE report_date = %s", (report_date,))
            row = c.fetchone()
            if not row:
                return 'No report for that date', 404
            return render_template('reports.html', report={'report_date': row[0], 'html': _report_html(row[1])})
        c.execute("SELECT report_date, generated_at, summary FROM scrape_reports ORDER BY report_date DESC LIMIT 90")
        rows = [{'report_date': d, 'summary': s,
                 'generated': g.astimezone(CENTRAL).strftime('%H:%M') if g else ''} for d, g, s in c.fetchall()]
    except Exception:
        conn.rollback()
        rows = []
    finally:
        conn.close()
    return render_template('reports.html', reports=rows)


@app.route('/venue_health')
def venue_health():
    import traceback
    try:
        return _venue_health_inner()
    except Exception:
        return '<pre>' + traceback.format_exc() + '</pre>', 500

def _venue_health_inner():
    return render_template('venue_health.html', **venue_health_data())


def venue_health_data():
    """Per-venue health rows plus the page's weekly tables and totals (also read by scrape_check.py)."""
    conn = get_db_connection()
    c = conn.cursor()
    today = datetime.now(CENTRAL).date().isoformat()

    if DATABASE_URL:
        c.execute('''
            SELECT venue,
                COUNT(*) FILTER (WHERE status = 'approved' AND start_date::date >= CURRENT_DATE) AS upcoming,
                COUNT(*) FILTER (WHERE status IN ('pending','possible_duplicate')) AS pending,
                COUNT(*) FILTER (WHERE status = 'canceled'
                    AND created_at IS NOT NULL AND created_at != ''
                    AND created_at::timestamp >= NOW() - INTERVAL '30 days') AS canceled_30d,
                COUNT(*) FILTER (WHERE created_at IS NOT NULL AND created_at != ''
                    AND created_at::timestamp >= NOW() - INTERVAL '7 days'
                    AND status NOT IN ('rejected')) AS new_7d,
                COUNT(*) FILTER (WHERE status = 'canceled') AS total_canceled,
                COUNT(*) FILTER (WHERE status = 'approved') AS approved_total,
                COUNT(*) FILTER (WHERE status = 'rejected') AS rejected_total,
                COUNT(*) FILTER (WHERE status = 'possible_duplicate') AS possible_duplicate_total,
                COUNT(*) FILTER (WHERE status IN ('approved', 'rejected') AND created_at IS NOT NULL AND created_at != ''
                    AND created_at::timestamp >= NOW() - INTERVAL '30 days') AS reviewed_30d,
                COUNT(*) FILTER (WHERE status = 'rejected' AND created_at IS NOT NULL AND created_at != ''
                    AND created_at::timestamp >= NOW() - INTERVAL '30 days') AS rejected_30d,
                COUNT(*) FILTER (WHERE status IN ('approved', 'pending', 'possible_duplicate')
                    AND start_date::date >= CURRENT_DATE) AS active_upcoming
            FROM events
            WHERE venue IS NOT NULL
            GROUP BY venue
            ORDER BY upcoming DESC
        ''')
        venue_rows = c.fetchall()

        try:
            c.execute('''
                SELECT DATE_TRUNC('week', created_at::timestamp)::date AS week, COUNT(*) AS cnt
                FROM events
                WHERE created_at IS NOT NULL AND created_at != ''
                AND created_at::timestamp >= NOW() - INTERVAL '8 weeks'
                GROUP BY week ORDER BY week
            ''')
            weekly_new_rows = [(str(r[0]), r[1]) for r in c.fetchall()]
        except Exception:
            weekly_new_rows = []

        try:
            c.execute('''
                SELECT DATE_TRUNC('week', created_at::timestamp)::date AS week, COUNT(*) AS cnt
                FROM events
                WHERE status = 'canceled' AND created_at IS NOT NULL AND created_at != ''
                AND created_at::timestamp >= NOW() - INTERVAL '8 weeks'
                GROUP BY week ORDER BY week
            ''')
            weekly_cancel_rows = [(str(r[0]), r[1]) for r in c.fetchall()]
        except Exception:
            weekly_cancel_rows = []

        try:
            c.execute('SELECT venue_key, last_scraped FROM venue_cache')
            cache_rows = c.fetchall()
        except Exception:
            cache_rows = []

        try:
            c.execute('''
                SELECT venue, COALESCE(SUM(updated_events),0), COALESCE(SUM(date_corrections),0),
                    COALESCE(SUM(total_scraped),0), COALESCE(SUM(content_changes),0), COALESCE(SUM(link_changes),0),
                    COALESCE(SUM(canceled_events),0)
                FROM scrape_stats
                WHERE scrape_date >= (CURRENT_DATE - INTERVAL '30 days')::text
                GROUP BY venue
            ''')
            update_rows = c.fetchall()
        except Exception:
            update_rows = []
    else:
        c.execute('''
            SELECT venue,
                SUM(CASE WHEN status='approved' AND start_date >= ? THEN 1 ELSE 0 END) AS upcoming,
                SUM(CASE WHEN status IN ('pending','possible_duplicate') THEN 1 ELSE 0 END) AS pending,
                SUM(CASE WHEN status='canceled' AND created_at >= date('now','-30 days') THEN 1 ELSE 0 END) AS canceled_30d,
                SUM(CASE WHEN created_at >= date('now','-7 days') AND status != 'rejected' THEN 1 ELSE 0 END) AS new_7d,
                SUM(CASE WHEN status='canceled' THEN 1 ELSE 0 END) AS total_canceled,
                SUM(CASE WHEN status='approved' THEN 1 ELSE 0 END) AS approved_total,
                SUM(CASE WHEN status='rejected' THEN 1 ELSE 0 END) AS rejected_total,
                SUM(CASE WHEN status='possible_duplicate' THEN 1 ELSE 0 END) AS possible_duplicate_total,
                SUM(CASE WHEN status IN ('approved','rejected') AND created_at >= date('now','-30 days') THEN 1 ELSE 0 END) AS reviewed_30d,
                SUM(CASE WHEN status='rejected' AND created_at >= date('now','-30 days') THEN 1 ELSE 0 END) AS rejected_30d,
                SUM(CASE WHEN status IN ('approved','pending','possible_duplicate') AND start_date >= ? THEN 1 ELSE 0 END) AS active_upcoming
            FROM events WHERE venue IS NOT NULL
            GROUP BY venue ORDER BY upcoming DESC
        ''', (today, today))
        venue_rows = c.fetchall()

        try:
            c.execute('''
                SELECT strftime('%Y-%W', created_at) AS week, COUNT(*) AS cnt
                FROM events WHERE created_at IS NOT NULL AND created_at >= date('now','-56 days')
                GROUP BY week ORDER BY week
            ''')
            weekly_new_rows = c.fetchall()
        except Exception:
            weekly_new_rows = []

        try:
            c.execute('''
                SELECT strftime('%Y-%W', created_at) AS week, COUNT(*) AS cnt
                FROM events WHERE status='canceled' AND created_at IS NOT NULL
                AND created_at >= date('now','-56 days')
                GROUP BY week ORDER BY week
            ''')
            weekly_cancel_rows = c.fetchall()
        except Exception:
            weekly_cancel_rows = []

        try:
            c.execute('SELECT venue_key, last_scraped FROM venue_cache')
            cache_rows = c.fetchall()
        except Exception:
            cache_rows = []

        try:
            c.execute('''
                SELECT venue, COALESCE(SUM(updated_events),0), COALESCE(SUM(date_corrections),0),
                    COALESCE(SUM(total_scraped),0), COALESCE(SUM(content_changes),0), COALESCE(SUM(link_changes),0),
                    COALESCE(SUM(canceled_events),0)
                FROM scrape_stats
                WHERE scrape_date >= date('now','-30 days')
                GROUP BY venue
            ''')
            update_rows = c.fetchall()
        except Exception:
            update_rows = []

    venue_sources = []
    try:
        c.execute("SELECT DISTINCT venue, source FROM events WHERE source IS NOT NULL AND venue IS NOT NULL")
        venue_sources = c.fetchall()
    except Exception:
        if DATABASE_URL:
            conn.rollback()

    # Latest weekly leak-monitor count: unlinked same-day duplicates the scorer finds.
    venue_to_leaks = {}
    try:
        c.execute("SELECT venue, leak_pairs FROM scrape_stats WHERE scrape_mode = 'leak_monitor' ORDER BY id")
        venue_to_leaks = {venue: n for venue, n in c.fetchall()}
    except Exception:
        if DATABASE_URL:
            conn.rollback()

    # Last successful run per venue. venue_cache only covers the LLM path, so parser, API and
    # feed venues also need their scrape_stats rows to not read as stale.
    venue_to_last_run = {}
    try:
        c.execute("SELECT venue, MAX(scrape_date) FROM scrape_stats WHERE error IS NULL "
                  "AND scrape_mode NOT IN ('leak_monitor', 'inactive_check') GROUP BY venue")
        venue_to_last_run = dict(c.fetchall())
    except Exception:
        if DATABASE_URL:
            conn.rollback()

    # Failed runs, LLM content splits and unstable reads from the last 7 days.
    venue_to_errors = {}
    try:
        week_ago = (datetime.now(CENTRAL).date() - timedelta(days=7)).isoformat()
        c.execute(f"SELECT venue, error, COALESCE(splits, 0), COALESCE(unstable_reads, 0) FROM scrape_stats WHERE scrape_date >= {'%s' if DATABASE_URL else '?'} AND scrape_mode != 'inactive_check' ORDER BY id",
                  (week_ago,))
        for venue, err, splits, unstable in c.fetchall():
            e = venue_to_errors.setdefault(venue, {'errors_7d': 0, 'last_error': None, 'splits_7d': 0, 'unstable_7d': 0})
            e['splits_7d'] += splits
            e['unstable_7d'] += unstable
            if err:
                e['errors_7d'] += 1
                e['last_error'] = err
    except Exception:
        if DATABASE_URL:
            conn.rollback()

    conn.close()

    key_to_scraped = {r[0]: r[1] for r in cache_rows}
    venue_to_updates = {r[0]: tuple(r[1:7]) for r in update_rows}
    name_to_key = {v: k for k, v in VENUE_KEY_TO_NAME.items()}
    now_dt = datetime.now(CENTRAL)

    # Auto-approve eligibility thresholds. No minimum sample: small venues (Echoes) qualify on
    # whatever volume they have, and a rate with nothing to measure doesn't block.
    REJECTION_RATE_MAX = 3
    DUPLICATE_RATE_MAX = 3
    DATE_CORRECTION_RATE_MAX = 10
    CONTENT_CHANGE_RATE_MAX = 10
    CANCEL_RATE_MAX = 10
    STALE_DAYS_MAX = 7

    venues = []
    cols = ['venue','upcoming','pending','canceled_30d','new_7d','total_canceled',
            'approved_total','rejected_total','possible_duplicate_total','reviewed_30d','rejected_30d',
            'active_upcoming']
    for row in _merge_scraper_venues(c_rows=venue_rows, pairs=venue_sources):
        d = dict(zip(cols, row))
        key = name_to_key.get(d['venue'])
        last_scraped_raw = max(filter(None, (key_to_scraped.get(key) if key else None,
                                             venue_to_last_run.get(VENUE_KEY_TO_NAME.get(key)) if key else None)),
                               default=None)
        updated_30d, date_corrections_30d, total_scraped_30d, content_changes_30d, link_changes_30d, cancels_30d = \
            venue_to_updates.get(d['venue'], (0, 0, 0, 0, 0, 0))
        d['updated_30d'] = updated_30d
        d['date_corrections_30d'] = date_corrections_30d
        d['total_scraped_30d'] = total_scraped_30d
        d['content_changes_30d'] = content_changes_30d
        d['link_changes_30d'] = link_changes_30d
        d.update(venue_to_errors.get(d['venue'], {'errors_7d': 0, 'last_error': None, 'splits_7d': 0, 'unstable_7d': 0}))
        d['leak_pairs'] = venue_to_leaks.get(d['venue'])

        days_since = None
        last_scraped_label = 'Never'
        if last_scraped_raw:
            try:
                ls = datetime.fromisoformat(last_scraped_raw)
                if ls.tzinfo is None:
                    ls = ls.replace(tzinfo=CENTRAL)
                days_since = (now_dt - ls).days
                last_scraped_label = f'{days_since}d ago' if days_since > 0 else 'Today'
            except Exception:
                pass

        # Recurring date corrections are the trend that would have caught the Heights
        # Theater date-drift bug early (51 duplicate rows accumulated over ~6 weeks before
        # anyone noticed) — a venue whose already-saved events keep needing their date
        # fixed is a sign its extraction is unstable, not that shows keep genuinely moving.
        no_upcoming = d['upcoming'] == 0 and (days_since is None or days_since > 3)
        red = [label for label, hit in (
            (f"{d['canceled_30d']} canceled in 30d", d['canceled_30d'] >= 5),
            (f"{date_corrections_30d} date fixes in 30d", date_corrections_30d >= 10),
            (f"{d['errors_7d']} errors in 7d", d['errors_7d'] >= 2),
            ('no upcoming events, no recent run', no_upcoming)) if hit]
        yellow = [label for label, hit in (
            (f"{d['canceled_30d']} canceled in 30d", 2 <= d['canceled_30d'] < 5),
            (f"{d['pending']} pending", d['pending'] >= 10),
            (f"{date_corrections_30d} date fixes in 30d", 3 <= date_corrections_30d < 10),
            (f"{d['errors_7d']} error in 7d", d['errors_7d'] == 1),
            (f"last run {days_since}d ago", days_since is not None and days_since > 2)) if hit]
        health = 'red' if red else 'yellow' if yellow else 'green'

        d['health'] = health
        d['health_reasons'] = red + yellow
        d['last_scraped_label'] = last_scraped_label
        d['days_since'] = days_since

        # Auto-approve candidacy — see CLAUDE.md for the thresholds' rationale. Each rate is
        # reviewed-outcome-based (rejection) or volume-based (duplicate/date/content), and
        # None (not a numeric rate) means "not enough history to trust a percentage yet,"
        # distinct from a rate that's measured and simply too high.
        # Rejections over events first seen in the last 30 days; cancellations (from scrape runs) over
        # the venue's active upcoming events plus those cancellations.
        total_volume = d['approved_total'] + d['rejected_total'] + d['pending']  # pending already includes possible_duplicate
        cancel_base = d['active_upcoming'] + cancels_30d
        rejection_rate = round(d['rejected_30d'] / d['reviewed_30d'] * 100, 1) if d['reviewed_30d'] else None
        dupe_rate = round(d['possible_duplicate_total'] / total_volume * 100, 1) if total_volume else None
        date_correction_rate = round(date_corrections_30d / total_scraped_30d * 100, 1) if total_scraped_30d else None
        content_change_rate = round(content_changes_30d / total_scraped_30d * 100, 1) if total_scraped_30d else None
        cancel_rate = round(cancels_30d / cancel_base * 100, 1) if cancel_base else None
        is_stale = days_since is None or days_since > STALE_DAYS_MAX

        d['rejection_rate'] = rejection_rate
        d['dupe_rate'] = dupe_rate
        d['date_correction_rate'] = date_correction_rate
        d['content_change_rate'] = content_change_rate
        d['cancel_rate'] = cancel_rate
        d['cancels_30d'] = cancels_30d

        blockers = [label for label, failed in (
            (f'rejected {rejection_rate}%', rejection_rate is not None and rejection_rate >= REJECTION_RATE_MAX),
            (f'duplicates {dupe_rate}%', dupe_rate is not None and dupe_rate >= DUPLICATE_RATE_MAX),
            (f'date fixes {date_correction_rate}%', date_correction_rate is not None and date_correction_rate >= DATE_CORRECTION_RATE_MAX),
            (f'content changes {content_change_rate}%', content_change_rate is not None and content_change_rate >= CONTENT_CHANGE_RATE_MAX),
            (f'cancellations {cancel_rate}%', cancel_rate is not None and cancel_rate >= CANCEL_RATE_MAX),
            (f"{d['unstable_7d']} unstable read(s) in 7d", d['unstable_7d'] > 0),
            (f"{d['leak_pairs']} leak pair(s)", bool(d['leak_pairs'])),
            ('stale', is_stale),
        ) if failed]
        auto_approve_status = 'not_eligible' if blockers else 'eligible'
        d['auto_approve_blockers'] = blockers
        d['auto_approve_status'] = auto_approve_status
        d['currently_auto_approve'] = bool(_SCRAPER_VENUES.get(key, {}).get('auto_approve')) if key else False

        venues.append(d)

    totals = {
        'upcoming': sum(v['upcoming'] for v in venues),
        'pending': sum(v['pending'] for v in venues),
        'new_7d': sum(v['new_7d'] for v in venues),
        'canceled_30d': sum(v['canceled_30d'] for v in venues),
        'auto_approve_eligible': sum(1 for v in venues if v['auto_approve_status'] == 'eligible'),
    }

    return dict(venues=venues, weekly_new=weekly_new_rows, weekly_canceled=weekly_cancel_rows, totals=totals)

@app.route('/health')
def health():
    conn = get_db_connection()
    c = conn.cursor()
    ph = '%s' if DATABASE_URL else '?'

    from datetime import date, timedelta
    today = date.today()
    days_since_monday = today.weekday()
    this_monday = today - timedelta(days=days_since_monday)
    week_starts = [(this_monday - timedelta(weeks=i)).isoformat() for i in range(11, -1, -1)]
    twelve_weeks_ago = (this_monday - timedelta(weeks=11)).isoformat()

    # Scrape stats per venue per week — new_events/canceled_events are true per-run
    # deltas (unlike total_scraped, which includes already-seen duplicates re-detected,
    # and total_approved/total_rejected, which are cumulative snapshots, not deltas)
    c.execute(f'''
        SELECT venue, scrape_date, new_events, canceled_events
        FROM scrape_stats
        WHERE scrape_date >= {ph}
        ORDER BY venue, scrape_date
    ''', (twelve_weeks_ago,))
    raw_stats = c.fetchall()

    # Last scrape date per venue
    c.execute('''
        SELECT venue, MAX(scrape_date) as last_scrape
        FROM scrape_stats
        GROUP BY venue
    ''')
    last_scrape_map = {row[0]: row[1] for row in c.fetchall()}

    # Current event counts per venue
    c.execute(f'''
        SELECT venue,
               COUNT(*) FILTER (WHERE status = 'approved') as approved,
               COUNT(*) FILTER (WHERE status = 'pending') as pending,
               COUNT(*) FILTER (WHERE status = 'possible_duplicate') as duplicates,
               COUNT(*) FILTER (WHERE status = 'canceled') as canceled,
               COUNT(*) FILTER (WHERE start_time IS NULL AND status = 'approved') as missing_time,
               COUNT(*) FILTER (WHERE ticket_url IS NULL AND event_url IS NULL AND status = 'approved') as missing_url
        FROM events
        WHERE start_date >= {ph}
        GROUP BY venue
        ORDER BY venue
    ''', (today.isoformat(),))
    event_counts = {row[0]: {
        'approved': row[1],
        'pending': row[2],
        'duplicates': row[3],
        'canceled': row[4],
        'missing_time': row[5],
        'missing_url': row[6]
    } for row in c.fetchall()}

    conn.close()

    # Organize stats by venue
    from collections import defaultdict
    stats_by_venue = defaultdict(lambda: {w: {'new_events': 0, 'canceled': 0} for w in week_starts})
    for row in raw_stats:
        venue, scrape_date, new_events, canceled_events = row
        # Find which week this belongs to
        scrape_d = date.fromisoformat(str(scrape_date)[:10])
        days_offset = (scrape_d - this_monday).days
        week_idx = 11 + (days_offset // 7)
        if 0 <= week_idx <= 11:
            week_key = week_starts[week_idx]
            stats_by_venue[venue][week_key]['new_events'] += new_events or 0
            stats_by_venue[venue][week_key]['canceled'] += canceled_events or 0

    # Severity ranking for combining multiple health signals
    _health_rank = {'good': 0, 'warning': 1, 'error': 2}

    def _worse_health(a, b):
        return a if _health_rank[a] >= _health_rank[b] else b

    # Build venue health data
    venues_health = []
    for venue_name in sorted(event_counts.keys()):
        counts = event_counts[venue_name]
        last_scrape = last_scrape_map.get(venue_name)

        # Health flags
        stale = False
        if last_scrape:
            last_scrape_d = date.fromisoformat(str(last_scrape)[:10])
            stale = (today - last_scrape_d).days > 7

        approved = counts['approved'] or 0
        missing_time_pct = round(counts['missing_time'] / approved * 100) if approved > 0 else 0
        missing_url_pct = round(counts['missing_url'] / approved * 100) if approved > 0 else 0

        health = 'good'
        if stale or counts['duplicates'] > 3:
            health = 'warning'
        if stale and counts['approved'] == 0:
            health = 'error'

        weekly = [stats_by_venue[venue_name][w]['new_events'] for w in week_starts]
        weekly_canceled = [stats_by_venue[venue_name][w]['canceled'] for w in week_starts]

        # New-event trend detection — surfaces candidates for the manual venue health
        # review (see VENUES.md), not a confirmed diagnosis: a decline can mean the
        # scraper broke just as easily as it can mean the venue genuinely has fewer
        # upcoming shows. Two independent signals, each with its own yellow/red tier;
        # the more severe of the two wins.
        recent_1wk = weekly[-1]
        recent_3wk = sum(weekly[-3:])
        recent_6wk = sum(weekly[-6:])
        baseline_6wk = sum(weekly[-12:-6])
        total_12wk = sum(weekly)

        trend_label = None
        trend_severity = 'good'

        # Zero-new-events streak — only meaningful if this venue has produced a new
        # event at some point in the trailing 12 weeks (otherwise it's a known
        # low/no-yield venue behaving exactly as expected, e.g. Echoes HTX)
        if total_12wk > 0:
            if recent_3wk == 0:
                trend_label = '0 new events in 3wk'
                trend_severity = 'error'
            elif recent_1wk == 0:
                trend_label = '0 new events this wk'
                trend_severity = 'warning'

        # Rate-of-decline — only meaningful above a minimum baseline volume, otherwise
        # small numbers produce meaningless "50% decline" noise (e.g. 2 -> 1)
        if baseline_6wk >= 6:
            decline_pct = round((1 - recent_6wk / baseline_6wk) * 100)
            if recent_6wk <= baseline_6wk * 0.25:
                if _health_rank['error'] > _health_rank[trend_severity]:
                    trend_label = f'-{decline_pct}% new events (6wk)'
                    trend_severity = 'error'
            elif recent_6wk <= baseline_6wk * 0.5:
                if _health_rank['warning'] > _health_rank[trend_severity]:
                    trend_label = f'-{decline_pct}% new events (6wk)'
                    trend_severity = 'warning'

        health = _worse_health(health, trend_severity)

        venues_health.append({
            'name': venue_name,
            'approved': approved,
            'pending': counts['pending'],
            'duplicates': counts['duplicates'],
            'canceled': counts['canceled'],
            'missing_time_pct': missing_time_pct,
            'missing_url_pct': missing_url_pct,
            'last_scrape': str(last_scrape)[:10] if last_scrape else 'Never',
            'stale': stale,
            'health': health,
            'weekly': weekly,
            'weekly_canceled': weekly_canceled,
            'trend_label': trend_label,
            'trend_severity': trend_severity,
        })

    return render_template('health.html',
                           venues=venues_health,
                           week_labels=[w[5:] for w in week_starts])  # MM-DD format


if __name__ == '__main__':
    init_db()
    from social import store as social_store
    _conn = social_store.connect()
    social_store.init(_conn)
    _conn.close()
    port = int(os.environ.get('PORT', 5000))
    app.run(host='0.0.0.0', port=port, debug=False)  # debug=False for production