"""Review pages for social posts. Every page and action needs the post's signed token (`t`)."""
from __future__ import annotations

import io
import zipfile

from flask import Blueprint, Response, abort, redirect, render_template, request, url_for

from social import notify, render, store

bp = Blueprint('social', __name__)


def _load(post_id: int):
    if not notify.check_token(request.values.get('t', ''), post_id):
        abort(403)
    conn = store.connect()
    post = store.get(conn, post_id)
    if not post:
        conn.close()
        abort(404)
    return conn, post


@bp.route('/social/<int:post_id>/<int:n>.png')
def slide(post_id, n):
    # Public: Instagram fetches slides from these URLs when publishing.
    conn = store.connect()
    png = store.slide_png(conn, post_id, n)
    conn.close()
    if png is None:
        abort(404)
    return Response(png, mimetype='image/png', headers={'Cache-Control': 'no-cache'})


@bp.route('/social/<int:post_id>')
def review(post_id):
    conn, post = _load(post_id)
    conn.close()
    return render_template('social_review.html', p=post, t=request.args['t'], msg=request.args.get('msg'),
                           type_label=notify.TYPE_LABEL[post['post_type']])


@bp.route('/social/<int:post_id>/action', methods=['POST'])
def action(post_id):
    conn, post = _load(post_id)
    t, act, msg = request.form['t'], request.form.get('action'), ''
    try:
        if act == 'approve' and post['status'] in ('pending_review', 'rejected', 'canceled'):
            store.update(conn, post_id, status='approved')
            msg = 'Approved.'
        elif act == 'reject' and post['status'] == 'pending_review':
            store.update(conn, post_id, status='rejected')
            msg = 'Rejected.'
        elif act == 'cancel' and post['status'] == 'approved':
            store.update(conn, post_id, status='canceled')
            msg = 'Canceled. It will not be posted.'
        elif act == 'save' and post['status'] in ('pending_review', 'approved'):
            msg = _save_edits(conn, post_id, post)
        else:
            msg = f"Can't {act} a post that is {post['status']}."
    finally:
        conn.close()
    return redirect(url_for('social.review', post_id=post_id, t=t, msg=msg))


def _save_edits(conn, post_id: int, post: dict) -> str:
    """Caption and per-event text edits; removed events drop out. Re-renders the slides."""
    data = post['post']
    kept = []
    for e in data['events']:
        key = str(e['id'])
        if request.form.get(f'remove_{key}'):
            continue
        for field in ('display_name', 'venue_short', 'blurb'):
            if f'{field}_{key}' in request.form:
                e[field] = request.form[f'{field}_{key}'].strip()
        kept.append(e)
    if not kept:
        return 'A post needs at least one event; nothing saved.'
    data['events'] = kept
    caption = request.form.get('caption', post['caption']).strip()
    try:
        slides = render.render_pngs(data)
    except Exception as ex:  # noqa: BLE001 -- e.g. no Chrome on this service; keep the old slides
        print(f'[social] re-render failed for #{post_id}: {type(ex).__name__}: {ex}')
        if [e['id'] for e in kept] != [e['id'] for e in post['post']['events']]:
            return "Couldn't re-render the slides here, so nothing was saved (removing an event needs new slides)."
        store.update(conn, post_id, post=data, caption=caption)
        return "Caption and text saved, but the slides couldn't be re-rendered here; they still show the old text."
    store.update(conn, post_id, post=data, caption=caption)
    store.save_slides(conn, post_id, slides)
    return f'Saved and re-rendered ({len(kept)} events).'


@bp.route('/social/<int:post_id>/download.zip')
def download(post_id):
    conn, post = _load(post_id)
    buf = io.BytesIO()
    with zipfile.ZipFile(buf, 'w') as z:
        for s in post['slides']:
            z.writestr(f"{s['name']}.png", store.slide_png(conn, post_id, s['n']))
        z.writestr('caption.txt', post['caption'] or '')
    conn.close()
    name = f"{post['city'].lower()}-{post['post_type']}-{post['start_date']}.zip"
    return Response(buf.getvalue(), mimetype='application/zip',
                    headers={'Content-Disposition': f'attachment; filename={name}'})
