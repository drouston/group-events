"""social_posts / social_slides tables (Postgres in production, SQLite locally)."""
from __future__ import annotations

import json
import os
import sqlite3
from datetime import datetime, timezone

DATABASE_URL = os.environ.get('DATABASE_URL')
IS_PG = bool(DATABASE_URL)
PH = '%s' if IS_PG else '?'

# Review before posting, per city and post type. False: the post is approved when built
# and the email is a heads-up with a cancel link.
REVIEW_REQUIRED = {
    ('HOU', 'weekend'): True, ('HOU', 'tonight'): True, ('HOU', 'week'): True,
    ('ATX', 'weekend'): True, ('ATX', 'tonight'): True, ('ATX', 'week'): True,
    ('DFW', 'weekend'): True, ('DFW', 'tonight'): True, ('DFW', 'week'): True,
}
ENABLED_CITIES = ['HOU', 'ATX']  # add 'DFW' once it has approved events

# pending_review -> approved -> published; rejected, skipped (too few events), canceled (after approval).
STATUSES = ('pending_review', 'approved', 'published', 'rejected', 'skipped', 'canceled')


def connect():
    if IS_PG:
        import psycopg2
        return psycopg2.connect(DATABASE_URL.replace('postgres://', 'postgresql://', 1), connect_timeout=10)
    return sqlite3.connect('events.db')


def init(conn) -> None:
    c = conn.cursor()
    pk = 'SERIAL PRIMARY KEY' if IS_PG else 'INTEGER PRIMARY KEY AUTOINCREMENT'
    blob = 'BYTEA' if IS_PG else 'BLOB'
    c.execute(f'''CREATE TABLE IF NOT EXISTS social_posts (
        id {pk}, city TEXT NOT NULL, post_type TEXT NOT NULL,
        start_date TEXT NOT NULL, end_date TEXT NOT NULL,
        status TEXT NOT NULL, review_required BOOLEAN NOT NULL,
        post_json TEXT NOT NULL, caption TEXT, llm_ok BOOLEAN,
        created_at TEXT, updated_at TEXT, approved_at TEXT, published_at TEXT,
        external_id TEXT, error TEXT,
        UNIQUE (city, post_type, start_date))''')
    c.execute(f'''CREATE TABLE IF NOT EXISTS social_slides (
        post_id INTEGER NOT NULL, n INTEGER NOT NULL, name TEXT NOT NULL, png {blob} NOT NULL,
        PRIMARY KEY (post_id, n))''')
    conn.commit()


def now() -> str:
    return datetime.now(timezone.utc).isoformat(timespec='seconds')


def find(conn, city: str, post_type: str, start_date: str):
    c = conn.cursor()
    c.execute(f'SELECT id, status FROM social_posts WHERE city={PH} AND post_type={PH} AND start_date={PH}',
              (city, post_type, start_date))
    return c.fetchone()


def create(conn, post: dict, status: str, review_required: bool, caption: str, llm_ok: bool) -> int:
    c = conn.cursor()
    sql = f'''INSERT INTO social_posts (city, post_type, start_date, end_date, status, review_required,
              post_json, caption, llm_ok, created_at, updated_at, approved_at)
              VALUES ({', '.join([PH] * 12)})'''
    args = (post['city'], post['type'], post['start'], post['end'], status, review_required,
            json.dumps(post), caption, llm_ok, now(), now(), now() if status == 'approved' else None)
    if IS_PG:
        c.execute(sql + ' RETURNING id', args)
        post_id = c.fetchone()[0]
    else:
        c.execute(sql, args)
        post_id = c.lastrowid
    conn.commit()
    return post_id


def save_slides(conn, post_id: int, slides: list[tuple[str, bytes]]) -> None:
    c = conn.cursor()
    c.execute(f'DELETE FROM social_slides WHERE post_id={PH}', (post_id,))
    for n, (name, png) in enumerate(slides):
        c.execute(f'INSERT INTO social_slides (post_id, n, name, png) VALUES ({PH}, {PH}, {PH}, {PH})',
                  (post_id, n, name, png))
    conn.commit()


def get(conn, post_id: int) -> dict | None:
    c = conn.cursor()
    c.execute(f'''SELECT id, city, post_type, start_date, end_date, status, review_required, post_json, caption,
                  llm_ok, created_at, approved_at, published_at, error, updated_at FROM social_posts WHERE id={PH}''', (post_id,))
    row = c.fetchone()
    if not row:
        return None
    keys = ('id', 'city', 'post_type', 'start_date', 'end_date', 'status', 'review_required', 'post_json',
            'caption', 'llm_ok', 'created_at', 'approved_at', 'published_at', 'error', 'updated_at')
    post = dict(zip(keys, row))
    post['post'] = json.loads(post.pop('post_json'))
    c.execute(f'SELECT n, name FROM social_slides WHERE post_id={PH} ORDER BY n', (post_id,))
    post['slides'] = [{'n': n, 'name': name} for n, name in c.fetchall()]
    return post


def recent(conn, limit: int = 30) -> list[dict]:
    c = conn.cursor()
    c.execute(f'''SELECT id, city, post_type, start_date, end_date, status, created_at
                  FROM social_posts ORDER BY id DESC LIMIT {int(limit)}''')
    keys = ('id', 'city', 'post_type', 'start_date', 'end_date', 'status', 'created_at')
    return [dict(zip(keys, r)) for r in c.fetchall()]


def slide_png(conn, post_id: int, n: int) -> bytes | None:
    c = conn.cursor()
    c.execute(f'SELECT png FROM social_slides WHERE post_id={PH} AND n={PH}', (post_id, n))
    row = c.fetchone()
    return bytes(row[0]) if row else None


def update(conn, post_id: int, **fields) -> None:
    if 'post' in fields:
        fields['post_json'] = json.dumps(fields.pop('post'))
    if fields.get('status') == 'approved':
        fields.setdefault('approved_at', now())
    fields['updated_at'] = now()
    cols = ', '.join(f'{k}={PH}' for k in fields)
    conn.cursor().execute(f'UPDATE social_posts SET {cols} WHERE id={PH}', (*fields.values(), post_id))
    conn.commit()
