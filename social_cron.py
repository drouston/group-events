"""Build the day's social posts: pick events, write text, render slides, queue for review.

    python social_cron.py                         # today's post type (Mon week, Thu weekend, Fri tonight), all cities
    python social_cron.py --type weekend --city HOU --date 2026-12-17 --dry-run --out out/
    python social_cron.py --type tonight --force  # rebuild a post that's still pending review
    python social_cron.py --feature 13937,19675   # these events must be picked
    python social_cron.py --event-slides          # add a slide per event (and a closing slide) after the cover

Runs on Railway as a cron (Mon/Thu/Fri mornings). Instagram publishing is not built yet:
an approved post is downloaded from its review page and posted by hand.
"""
from __future__ import annotations

import argparse
from datetime import date, datetime
from pathlib import Path
from zoneinfo import ZoneInfo

from social import notify, picker, render, store, writer


def build(conn, city: str, post_type: str, day: date, dry_run: bool, out: Path | None, force: bool, email: bool,
          featured: list[int] | None = None, event_slides: bool = False) -> None:
    start, end = (d.isoformat() for d in picker.window(post_type, day))
    tag = f'{city} {post_type} {start}'
    existing = None if dry_run else store.find(conn, city, post_type, start)
    if existing and not (force and existing[1] in ('pending_review', 'skipped')):
        print(f'[social] {tag}: already built (#{existing[0]}, {existing[1]}), skipping')
        return

    cands = picker.candidates(conn, store.IS_PG, city, post_type, day)
    lo = picker.RULES[post_type]['picks'][0]
    print(f'[social] {tag}: {len(cands)} candidates')
    post = {'city': city, 'type': post_type, 'start': start, 'end': end, 'events': []}
    if event_slides:
        post['event_slides'] = True
    if len(picker.venue_cap(post_type, cands)) < lo:
        print(f'[social] {tag}: fewer than {lo} usable events, skipping post')
        if not dry_run and not existing:
            store.create(conn, post, 'skipped', True, '', False)
        return

    w = writer.write_post(city, post_type, start, end, cands, featured=featured)
    post['events'] = w['events']
    slides = render.render_pngs(post)
    review = store.REVIEW_REQUIRED.get((city, post_type), True)
    status = 'pending_review' if review else 'approved'
    print(f"[social] {tag}: {len(post['events'])} picks, {len(slides)} slides, llm_ok={w['llm_ok']}, {status}")

    if dry_run:
        folder = (out or Path('social_out')) / f'{city.lower()}-{post_type}-{start}'
        folder.mkdir(parents=True, exist_ok=True)
        for name, png in slides:
            (folder / f'{name}.png').write_bytes(png)
        (folder / 'caption.txt').write_text(w['caption'])
        print(f'[social] {tag}: dry run, wrote {folder}/')
        return

    if existing:
        post_id = existing[0]
        store.update(conn, post_id, post=post, caption=w['caption'], llm_ok=w['llm_ok'], status=status, error=None)
    else:
        post_id = store.create(conn, post, status, review, w['caption'], w['llm_ok'])
    store.save_slides(conn, post_id, slides)
    if email:
        notify.send_review_email({**post, 'caption': w['caption'], 'status': status}, post_id)


def main() -> None:
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument('--city', choices=sorted(render.CITIES), help='default: all enabled cities')
    ap.add_argument('--type', choices=sorted(picker.RULES), help="default: today's post type")
    ap.add_argument('--date', help='build day, YYYY-MM-DD (default: today, Central)')
    ap.add_argument('--dry-run', action='store_true', help='render to --out, no DB writes or email')
    ap.add_argument('--out', type=Path)
    ap.add_argument('--force', action='store_true', help='rebuild a post still pending review or skipped')
    ap.add_argument('--no-email', action='store_true')
    ap.add_argument('--feature', help='comma-separated event ids that must be picked (other cities ignore them)')
    ap.add_argument('--event-slides', action='store_true', help='add a slide per event after the cover')
    args = ap.parse_args()

    day = date.fromisoformat(args.date) if args.date else datetime.now(ZoneInfo('America/Chicago')).date()
    post_type = args.type or picker.type_for(day)
    if not post_type:
        print(f'[social] no post type for {day:%A}; pass --type')
        return
    conn = store.connect()
    if not args.dry_run:
        store.init(conn)
    failed = []
    for city in [args.city] if args.city else store.ENABLED_CITIES:
        try:
            build(conn, city, post_type, day, args.dry_run, args.out, args.force, not args.no_email,
                  featured=[int(x) for x in args.feature.split(',')] if args.feature else None,
                  event_slides=args.event_slides)
        except Exception as ex:  # noqa: BLE001 -- one city's failure shouldn't stop the others
            conn.rollback()
            print(f'[social] {city} {post_type} failed: {type(ex).__name__}: {ex}')
            failed.append(city)
    conn.close()
    if failed:
        raise SystemExit(f'[social] failed: {", ".join(failed)}')


if __name__ == '__main__':
    main()
