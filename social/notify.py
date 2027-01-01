"""Signed review links and the review email (sent through Resend)."""
from __future__ import annotations

import html
import os
import time

import requests
from itsdangerous import BadSignature, URLSafeTimedSerializer

TOKEN_MAX_AGE = 14 * 24 * 3600
BASE_URL = os.environ.get('SOCIAL_BASE_URL', 'https://houeventlist.com').rstrip('/')
TYPE_LABEL = {'tonight': 'Tonight', 'weekend': 'This weekend', 'week': 'This week'}


def _serializer() -> URLSafeTimedSerializer:
    secret = os.environ.get('SOCIAL_SECRET')
    if not secret:
        raise RuntimeError('SOCIAL_SECRET is not set')
    return URLSafeTimedSerializer(secret, salt='social-review')


def make_token(post_id: int) -> str:
    return _serializer().dumps({'p': post_id})


def check_token(token: str, post_id: int) -> bool:
    try:
        return _serializer().loads(token or '', max_age=TOKEN_MAX_AGE).get('p') == post_id
    except BadSignature:
        return False


def review_url(post_id: int) -> str:
    return f'{BASE_URL}/social/{post_id}?t={make_token(post_id)}'


def send_review_email(post: dict, post_id: int) -> None:
    """post: the stored post dict (city, type, start, end, events) plus 'caption', 'status'."""
    url = review_url(post_id)
    label = f"{post['city']} · {TYPE_LABEL[post['type']]} · {post['start']}"
    auto = post['status'] == 'approved'
    subject = f"{'Posting' if auto else 'Review'}: {label} ({len(post['events'])} events)"
    picks = ''.join(f"<li>{html.escape(e.get('display_name') or e['title'])} — {html.escape(e.get('venue_short') or e['venue'])}"
                    f" · {e['start_date']} {e.get('start_time') or 'TBA'}</li>" for e in post['events'])
    action = ('Auto-approved. Open it to cancel or edit before it goes out.' if auto
              else 'Waiting for your approval.')
    body = f"""<p>{action}</p>
<p><a href="{url}" style="display:inline-block;padding:12px 20px;background:#1c0b45;color:#fff;text-decoration:none;font-weight:bold">Review post</a></p>
<p><img src="{BASE_URL}/social/{post_id}/0.png?v={int(time.time())}" width="360" alt="Cover slide"></p>
<ol>{picks}</ol>
<pre style="white-space:pre-wrap;font-family:inherit">{html.escape(post['caption'])}</pre>"""

    key, to = os.environ.get('RESEND_API_KEY'), os.environ.get('SOCIAL_REVIEW_TO')
    if not key or not to:
        print(f'  [social] RESEND_API_KEY / SOCIAL_REVIEW_TO not set; review link: {url}')
        return
    r = requests.post('https://api.resend.com/emails', timeout=20,
                      headers={'Authorization': f'Bearer {key}'},
                      json={'from': os.environ.get('SOCIAL_FROM', 'houeventlist <posts@houeventlist.com>'),
                            'to': [a.strip() for a in to.split(',')], 'subject': subject, 'html': body})
    if r.status_code >= 300:
        raise RuntimeError(f'Resend {r.status_code}: {r.text[:300]}')
    print(f'  [social] review email sent ({subject})')
