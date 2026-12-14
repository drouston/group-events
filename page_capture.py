"""One-shot captures of what a scrape run actually fetched (text + HTML), e.g. on Railway.

    python3 page_capture.py request <venue_key>   # the next run that fetches it saves the page
    python3 page_capture.py list
    python3 page_capture.py fetch <venue_key>     # latest capture -> debug_exports/capture_<key>_<time>/
"""
import gzip
import os
import sys

from universal_scraper import get_db_connection, VENUES


def main(argv):
    if len(argv) < 2 or argv[1] not in ('request', 'list', 'fetch'):
        sys.exit(__doc__)
    conn = get_db_connection()
    c = conn.cursor()
    c.execute("CREATE TABLE IF NOT EXISTS page_capture_requests (venue_key TEXT PRIMARY KEY, requested_at TIMESTAMPTZ DEFAULT NOW())")
    c.execute('''CREATE TABLE IF NOT EXISTS page_captures (id SERIAL PRIMARY KEY, venue_key TEXT,
                 captured_at TIMESTAMPTZ DEFAULT NOW(), run_id TEXT, run_source TEXT, text TEXT, html_gz BYTEA)''')
    if argv[1] == 'request':
        key = argv[2]
        if key not in VENUES:
            sys.exit(f"Unknown venue key: {key}")
        c.execute("INSERT INTO page_capture_requests (venue_key) VALUES (%s) ON CONFLICT DO NOTHING", (key,))
        print(f"Requested a capture of {key} on its next fetch")
    elif argv[1] == 'list':
        c.execute("SELECT venue_key, requested_at FROM page_capture_requests ORDER BY requested_at")
        for key, at in c.fetchall():
            print(f"pending   {key:24} requested {at:%Y-%m-%d %H:%M}")
        c.execute("SELECT venue_key, captured_at, run_source, LENGTH(text), LENGTH(html_gz) FROM page_captures ORDER BY id")
        for key, at, src, n, gz in c.fetchall():
            print(f"captured  {key:24} {at:%Y-%m-%d %H:%M} {src or '':26} {n} chars text, {gz or 0} bytes gz HTML")
    else:
        key = argv[2]
        c.execute("SELECT captured_at, run_source, text, html_gz FROM page_captures WHERE venue_key = %s ORDER BY id DESC LIMIT 1", (key,))
        row = c.fetchone()
        if not row:
            sys.exit(f"No capture for {key}")
        at, src, text, html_gz = row
        out = os.path.join('debug_exports', f"capture_{key}_{at:%Y%m%d_%H%M}")
        os.makedirs(out, exist_ok=True)
        with open(os.path.join(out, 'page.txt'), 'w') as f:
            f.write(text or '')
        if html_gz:
            with open(os.path.join(out, 'page.html'), 'wb') as f:
                f.write(gzip.decompress(bytes(html_gz)))
        print(f"{out}/ ({src}, {at:%Y-%m-%d %H:%M})")
    conn.commit()
    conn.close()


if __name__ == '__main__':
    main(sys.argv)
