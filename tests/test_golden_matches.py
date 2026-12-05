"""Golden set for event_matching. Run on every weight or threshold change:
    python -m pytest tests/  (or: python tests/test_golden_matches.py)
Seeded with the proposal's worked examples; add resolved review cases one at a time."""
import os
import sys

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
import event_matching as em

SINGLE = {}                                   # default profile: one show a night
MULTI = {'multi_show': True}                 # venue with early/late shows
KEYED = {'link_trust': {'ticket_url': 'key'}}

V = 'Test Venue'


def row(id, name, date, time=None, **kw):
    return dict(id=id, name=name, start_date=date, start_time=time, venue=V,
                review_status=kw.pop('review_status', 'approved'), event_status='scheduled', **kw)


def listing(name, date, time=None, **kw):
    return dict(name=name, start_date=date, start_time=time, venue=V, venue_key='v', **kw)


def decide(ev, rows, cfg=SINGLE, today=None):
    from datetime import date
    decisions, _, _, _ = em.decide_batch([ev], {V: rows}, {'v': cfg}, today=today or date(2026, 11, 1))
    return decisions[0]


CASES = [
    # (label, listing, rows, venue config, expected decision, expected target id)
    ('URL randomized, nothing else changed',
     listing('Jane Doe', '2026-12-01', '20:00', ticket_url='https://t/new'),
     [row(1, 'Jane Doe', '2026-12-01', '20:00', ticket_url='https://t/old')], SINGLE, 'update', 1),
    ('TBA becomes an artist name',
     listing('Jane Doe', '2026-12-01', '20:00'),
     [row(1, 'TBA', '2026-12-01', '20:00')], SINGLE, 'update', 1),
    ('Title drift with tour name',
     listing('Jane Doe: Fall Tour', '2026-12-01', '20:00'),
     [row(1, 'Jane Doe Live', '2026-12-01', '20:00')], SINGLE, 'update', 1),
    ('Doors listed vs show listed',
     listing('Jane Doe', '2026-12-01', None, doors_time='19:00'),
     [row(1, 'Jane Doe', '2026-12-01', '20:00')], SINGLE, 'update', 1),
    ('No time, only show that night',
     listing('Jane Doe', '2026-12-01'),
     [row(1, 'Jane Doe', '2026-12-01', '20:00')], SINGLE, 'update', 1),
    ('No time, early and late shows exist',
     listing('Jane Doe', '2026-12-01'),
     [row(1, 'Jane Doe', '2026-12-01', '19:00'), row(2, 'Jane Doe', '2026-12-01', '21:30')], MULTI, 'review', None),
    ('Early show vs late show, same comedian',
     listing('Jane Doe', '2026-12-01', '21:30'),
     [row(1, 'Jane Doe', '2026-12-01', '19:00')], MULTI, 'insert', None),
    ('Same slot, different act (takeover)',
     listing('John Roe', '2026-12-01', '20:00'),
     [row(1, 'Jane Doe', '2026-12-01', '20:00')], SINGLE, 'review', 1),
    ('Same title, same time, different room',
     listing('Jane Doe', '2026-12-01', '20:00', location='Upstairs'),
     [row(1, 'Jane Doe', '2026-12-01', '20:00', location='Downstairs')], SINGLE, 'review', 1),
    # No day-apart matching (2026-11-30): a date read a day off goes to review as a postponement.
    ('12:30am show whose date flips a day goes to review',
     listing('Jane Doe', '2026-12-02', '00:30'),
     [row(1, 'Jane Doe', '2026-12-01', '00:30')], SINGLE, 'review', 1),
    ('Untimed show read a day late goes to review',
     listing('Jane Doe', '2026-12-02', ticket_url='https://t/1'),
     [row(1, 'Jane Doe', '2026-12-01', ticket_url='https://t/1')], SINGLE, 'review', 1),
    ('Untimed show read a day late onto another show\'s night goes to review against its own row',
     listing('Jane Doe', '2026-12-02', ticket_url='https://t/1'),
     [row(1, 'Jane Doe', '2026-12-01', ticket_url='https://t/1'),
      row(2, 'John Roe', '2026-12-02', ticket_url='https://t/2')], SINGLE, 'review', 1),
    ('Second day of a multi-day row matches it (NRG Monster Jam)',
     listing('Monster Jam', '2027-02-07', ticket_url='https://t/mj'),
     [row(1, 'Monster Jam', '2027-02-06', end_date='2027-02-07', ticket_url='https://t/mj')],
     {'allows_multi_day': True}, 'update', 1),
    # Decisions made in the 2026-11-02 design review
    ('Time change at a single-show venue updates in place',
     listing('Jane Doe', '2026-12-01', '21:00'),
     [row(1, 'Jane Doe', '2026-12-01', '19:00')], SINGLE, 'update', 1),
    ('Source key with a new date reschedules',
     listing('Jane Doe', '2026-12-09', '20:00', ticket_url='https://t/123'),
     [row(1, 'Jane Doe', '2026-12-01', '20:00', ticket_url='https://t/123')], KEYED, 'reschedule', 1),
    ('A link to the venue\'s own site is never evidence',
     listing('John Roe', '2026-12-01', '20:00', event_url='https://venue.test/shows'),
     [row(1, 'Jane Doe', '2026-12-01', '20:00', event_url='https://venue.test/shows')],
     {'url': 'https://venue.test/shows'}, 'review', 1),
    ('Old unreliable_urls flag no longer affects matching',
     listing('Jane Doe', '2026-12-01', '20:00', event_url='https://t/e1'),
     [row(1, 'Jane Doe', '2026-12-01', '20:00', event_url='https://t/e1')],
     {'unreliable_urls': 'event_url'}, 'update', 1),
    ('Shared opener phrase does not match different headliners',
     listing('Deer Tick with special guest Presley Haile', '2026-12-01', '20:00'),
     [row(1, 'Cowboy Mouth with special guest Lvvrs', '2026-12-01', '20:00')], SINGLE, 'review', 1),
    ('Postponement: old date gone from the scrape, new date appears',
     listing('Jane Doe', '2026-12-15', '20:00'),
     [row(1, 'Jane Doe', '2026-12-01', '20:00')], SINGLE, 'review', 1),
    ('Recurring series row is never a postponement target',
     listing('Sunday Showcase', '2026-12-08', '20:00'),
     [row(1, 'Sunday Showcase', '2026-12-01', '20:00', recurring='yes')], SINGLE, 'insert', None),
    ('Canceled row matched again is updated (reactivated)',
     listing('Jane Doe', '2026-12-01', '20:00'),
     [dict(row(1, 'Jane Doe', '2026-12-01', '20:00'), event_status='canceled')], SINGLE, 'update', 1),
    # Key-link mismatch scores -20 (2026-11-18, Secret Group leak pairs)
    ('Different untimed shows with different key links stay separate',
     listing('NIGHT COURT: Monday Open Mic Comedy', '2026-12-07', ticket_url='https://t/2'),
     [row(1, 'MONDAY NIGHT COMEDY!', '2026-12-07', ticket_url='https://t/1'),
      row(2, 'Karaoke', '2026-12-07', ticket_url='https://t/3')], dict(KEYED, multi_show=True), 'insert', None),
    ('Relisted timed show with a new key link still updates',
     listing('Jane Doe', '2026-12-01', '20:00', ticket_url='https://t/new'),
     [row(1, 'Jane Doe', '2026-12-01', '20:00', ticket_url='https://t/old')], KEYED, 'update', 1),
    ('Relisted untimed show with a new key link goes to review, never a new row',
     listing('Jane Doe', '2026-12-01', ticket_url='https://t/new'),
     [row(1, 'Jane Doe', '2026-12-01', ticket_url='https://t/old'),
      row(2, 'John Roe', '2026-12-01', ticket_url='https://t/3')], KEYED, 'review', 1),
    ('Link differing only by tracking parameters still matches (Toyota Hoopfest)',
     listing("Texas Children's Hoopfest - Texas vs. Miami, Florida State vs. Texas A&M, UH vs. LSU", '2026-12-12',
             event_url='https://t/houston-hoopfest'),
     [row(1, 'Houston Hoopfest', '2026-12-12', ticket_url='https://t/houston-hoopfest?utm_campaign=unknown&utm_source=tc',
          event_url='https://t/houston-hoopfest?utm_campaign=unknown&utm_source=tc'),
      row(2, 'Houston Hoopfest', '2026-12-13', ticket_url='https://t/houston-hoopfest?utm_campaign=unknown&utm_source=tc',
          event_url='https://t/houston-hoopfest?utm_campaign=unknown&utm_source=tc')], SINGLE, 'update', 1),
]


def test_golden_cases():
    failures = []
    for label, ev, rows, cfg, want, want_target in CASES:
        d = decide(ev, rows, cfg)
        ok = d['decision'] == want and (want_target is None or d['target_id'] == want_target)
        if not ok:
            failures.append(f"{label}: got {d['decision']} → {d['target_id']} "
                            f"(score {d['score']}, {d['parts']}), want {want} → {want_target}")
    assert not failures, '\n'.join(failures)


def test_batch_duplicate_within_one_scrape():
    from datetime import date
    evs = [listing('Jane Doe', '2026-12-01', '20:00'), listing('Jane Doe', '2026-12-01', '20:00')]
    decisions, _, _, _ = em.decide_batch(evs, {V: []}, {'v': SINGLE}, today=date(2026, 11, 1))
    assert [d['decision'] for d in decisions] == ['insert', 'batch_duplicate'], decisions


def test_two_shows_cannot_land_on_one_row():
    from datetime import date
    evs = [listing('Jane Doe', '2026-12-01', '19:00'), listing('Jane Doe', '2026-12-01', '21:30')]
    decisions, _, _, _ = em.decide_batch(evs, {V: [row(1, 'Jane Doe', '2026-12-01', '19:00')]}, {'v': MULTI},
                                      today=date(2026, 11, 1))
    assert decisions[0]['decision'] == 'update' and decisions[1]['decision'] == 'insert', decisions


def test_best_score_wins_regardless_of_page_order():
    from datetime import date
    # The weaker match comes first on the page; the row still goes to the stronger one.
    evs = [listing('Jane Doe Trio', '2026-12-01', '21:00'), listing('Jane Doe', '2026-12-01', '20:00')]
    decisions, _, _, _ = em.decide_batch(evs, {V: [row(1, 'Jane Doe', '2026-12-01', '20:00')]}, {'v': SINGLE},
                                         today=date(2026, 11, 1))
    assert decisions[1]['decision'] == 'update' and decisions[1]['target_id'] == 1, decisions
    assert decisions[0]['decision'] != 'update', decisions


def test_city_calendar_feeds_are_excluded():
    from datetime import date
    decisions, _, _, _ = em.decide_batch([listing('Jane Doe', '2026-12-01')], {V: []},
                                         {'v': {'ical_url': 'https://example.test/feed.ics'}}, today=date(2026, 11, 1))
    assert decisions[0]['decision'] == 'excluded', decisions


def test_recurring_series_inherited_at_insert():
    from datetime import date
    rows = [row(1, 'Sunday Showcase', '2026-12-06', '20:00', recurring='yes')]
    decisions, _, _, _ = em.decide_batch([listing('Sunday Showcase', '2026-12-13', '20:00')], {V: rows},
                                         {'v': SINGLE}, today=date(2026, 11, 1))
    assert decisions[0]['decision'] == 'insert' and decisions[0]['recurring'] == 'yes', decisions


def test_runner_up_is_not_seen():
    """Only claimed rows count as seen (2026-11-19): an unclaimed stored copy or a stale show
    sharing the slot gets a miss, however well it scored."""
    from datetime import date
    rows = [row(1, 'Jane Doe', '2026-12-01', '20:00', ticket_url='https://t/123'),
            row(2, 'Jane Doe', '2026-12-01', '20:00')]          # an older stored copy
    decisions, claimed, best, _ = em.decide_batch(
        [listing('Jane Doe', '2026-12-01', '20:00', ticket_url='https://t/123')], {V: rows}, {'v': KEYED},
        today=date(2026, 11, 1))
    assert decisions[0]['target_id'] == 1
    assert em.missing_rows(rows, claimed, best, set()) == [2], (claimed, best)
    rows = [row(1, 'Jazz Night', '2026-12-01', '20:30'), row(2, 'Nathan Quick', '2026-12-01', '20:30')]
    decisions, claimed, best, _ = em.decide_batch(
        [listing('Jazz Night', '2026-12-01', '20:30')], {V: rows}, {'v': MULTI}, today=date(2026, 11, 1))
    assert best[2] >= em.REVIEW_AT and em.missing_rows(rows, claimed, best, set()) == [2], (claimed, best)
    # Rows tied with the top match stay seen until the tie is reviewed.
    rows = [row(1, 'Private Event', '2026-12-01'), row(2, 'Private Event', '2026-12-01')]
    decisions, claimed, best, _ = em.decide_batch(
        [listing('Private Event', '2026-12-01')], {V: rows}, {'v': SINGLE}, today=date(2026, 11, 1))
    assert em.missing_rows(rows, claimed, best, set()) == [], (decisions, claimed, best)


def test_rejected_only_show_stays_rejected():
    from datetime import date
    rows = [row(1, 'Private Party', '2026-12-01', '20:00', review_status='rejected')]
    decisions, _, _, _ = em.decide_batch([listing('Private Party', '2026-12-01', '20:00')], {V: rows},
                                         {'v': SINGLE}, today=date(2026, 11, 1))
    assert decisions[0]['decision'] == 'skip_rejected' and decisions[0]['target_id'] == 1, decisions


def test_live_copy_wins_over_rejected_copy():
    from datetime import date
    rows = [row(1, 'Jane Doe', '2026-12-01', '20:00', review_status='rejected'),
            row(2, 'Jane Doe', '2026-12-01', '20:00')]
    decisions, _, _, _ = em.decide_batch([listing('Jane Doe', '2026-12-01', '20:00')], {V: rows},
                                         {'v': SINGLE}, today=date(2026, 11, 1))
    assert decisions[0]['decision'] == 'update' and decisions[0]['target_id'] == 2, decisions


def test_tie_updates_the_open_review_item():
    from datetime import date
    rows = [row(1, 'Jane Doe', '2026-12-01', '20:00'),
            row(2, 'Jane Doe', '2026-12-01', '20:00', review_status='pending', duplicate_of_id=1)]
    decisions, _, _, _ = em.decide_batch([listing('Jane Doe', '2026-12-01', '20:00')], {V: rows},
                                         {'v': SINGLE}, today=date(2026, 11, 1))
    assert decisions[0]['decision'] == 'update' and decisions[0]['target_id'] == 2 \
        and decisions[0]['reason'] == 'open_review_item', decisions


def test_second_copy_is_skipped_not_passed_down():
    from datetime import date
    # Riot, 2026-11-08: Tara listed twice; the showcase in the same slot must not catch copy 2.
    rows = [row(1, 'Comedian Tara Cannistraci Houston', '2026-12-08', '20:00'),
            row(2, 'Sunday Night Standup Comedy Showcase', '2026-12-08', '20:00', review_status='pending')]
    evs = [listing('Comedian Tara Cannistraci Houston', '2026-12-08', '20:00'),
           listing('Comedian Tara Cannistraci Houston', '2026-12-08', '20:00')]
    decisions, _, _, _ = em.decide_batch(evs, {V: rows}, {'v': MULTI}, today=date(2026, 11, 1))
    assert sorted(d['decision'] for d in decisions) == ['batch_duplicate', 'update'], decisions
    assert all(d['target_id'] == 1 for d in decisions), decisions


def test_early_show_is_not_mistaken_for_a_copy():
    from datetime import date
    # Punch Line: only the late show is stored and its listing matches by source key.
    keyed = {'link_trust': {'ticket_url': 'key'}, 'multi_show': True}
    rows = [row(1, 'Christopher Titus', '2026-12-13', '21:15', ticket_url='https://t/late')]
    evs = [listing('Christopher Titus', '2026-12-13', '19:00', ticket_url='https://t/early'),
           listing('Christopher Titus', '2026-12-13', '21:15', ticket_url='https://t/late')]
    decisions, _, _, _ = em.decide_batch(evs, {V: rows}, {'v': keyed}, today=date(2026, 11, 1))
    assert decisions[0]['decision'] == 'insert' and decisions[1]['decision'] == 'update', decisions


def test_past_row_is_never_a_postponement_target():
    from datetime import date
    # Moody Center, 2026-11-07: "Texas WBB vs. FDU" (already played) matched a new game by title.
    rows = [row(1, 'Texas WBB vs. FDU', '2026-11-04')]
    decisions, _, _, _ = em.decide_batch([listing('Texas WBB vs. Louisville', '2026-12-02')], {V: rows},
                                         {'v': SINGLE}, today=date(2026, 11, 8))
    assert decisions[0]['decision'] == 'insert', decisions


def test_different_links_tip_an_exact_75_into_review():
    from datetime import date
    # A different show in the same slot and room, both with their own ticket link.
    rows = [row(1, 'Jane Doe', '2026-12-01', '20:00', location='Upstairs', ticket_url='https://t/jane')]
    ev = listing('John Roe', '2026-12-01', '20:00', location='Upstairs', ticket_url='https://t/john')
    d = decide(ev, rows)
    assert d['decision'] == 'review' and d['score'] == 74, d



def test_untimed_run_keeps_every_night():
    from datetime import date
    # Improv, 2026-11-26: Carlos Mencia Jan 28-31, no times, one comic-page link.
    u = 'https://improvtx.com/houston/comic/carlos+mencia/'
    evs = [listing('Carlos Mencia', f'2027-01-{d}', ticket_url=u) for d in (28, 29, 30, 31)]
    decisions, _, _, _ = em.decide_batch(evs, {V: []}, {'v': SINGLE}, today=date(2026, 11, 26))
    assert [d['decision'] for d in decisions] == ['insert'] * 4, decisions
    # Later runs: each night updates its own row (D'Elia Jan 8-10).
    u = "https://improvtx.com/houston/comic/chris+d%27elia/"
    rows = [row(i, "Chris D'Elia", f'2027-01-{d:02d}', ticket_url=u) for i, d in ((1, 8), (2, 9), (3, 10))]
    evs = [listing("Chris D'Elia", f'2027-01-{d:02d}', ticket_url=u) for d in (8, 9, 10)]
    decisions, _, _, _ = em.decide_batch(evs, {V: rows}, {'v': SINGLE}, today=date(2026, 11, 27))
    assert [(d['decision'], d['target_id']) for d in decisions] == [('update', 1), ('update', 2), ('update', 3)], decisions


def test_second_night_is_a_new_event_not_a_merge():
    from datetime import date
    # 2026-11-02 design review; with night 1 listed, night 2 is a second booking.
    rows = [row(1, 'Jane Doe', '2026-12-01', '20:00', ticket_url='https://t/run')]
    evs = [listing('Jane Doe', d, '20:00', ticket_url='https://t/run') for d in ('2026-12-01', '2026-12-02')]
    decisions, _, _, _ = em.decide_batch(evs, {V: rows}, {'v': SINGLE}, today=date(2026, 11, 1))
    assert [d['decision'] for d in decisions] == ['update', 'insert'], decisions
    # Riot, 2026-11 replay: scraped Saturday, Friday's 11pm row is already past.
    rows = [row(1, 'Saturday Night Standup Comedy Late Show!', '2026-11-13', '23:00')]
    decisions, _, _, _ = em.decide_batch([listing('Saturday Night Standup Comedy Late Show!', '2026-11-14', '23:00')],
                                         {V: rows}, {'v': SINGLE}, today=date(2026, 11, 14))
    assert decisions[0]['decision'] == 'insert', decisions


def test_two_night_run_both_kept():
    from datetime import date
    # 713 Music Hall: Blue October Dec 18 and 19, untimed.
    rows = [row(1, 'Blue October: The Foiled 20th Anniversary Tour', '2026-12-18')]
    evs = [listing('Blue October: The Foiled 20th Anniversary Tour', d) for d in ('2026-12-18', '2026-12-19')]
    decisions, _, _, _ = em.decide_batch(evs, {V: rows}, {'v': SINGLE}, today=date(2026, 11, 27))
    assert [d['decision'] for d in decisions] == ['update', 'insert'], decisions


def test_both_days_of_a_multi_day_row_stay_on_it():
    from datetime import date
    rows = [row(1, 'Scales Expo', '2026-12-12', end_date='2026-12-13', ticket_url='https://t/se')]
    evs = [listing('Scales Expo', d, ticket_url='https://t/se') for d in ('2026-12-12', '2026-12-13')]
    decisions, claimed, best, _ = em.decide_batch(evs, {V: rows}, {'v': {'allows_multi_day': True}}, today=date(2026, 11, 27))
    assert decisions[0]['decision'] == 'update' and decisions[1]['decision'] == 'batch_duplicate', decisions
    assert all(d['target_id'] == 1 for d in decisions) and em.missing_rows(rows, claimed, best, set()) == []


def test_stale_range_row_does_not_catch_other_nights():
    from datetime import date
    # Improv: July's range row (Jan 8-10) sits next to per-night rows; nights match their own date only.
    u = "https://improvtx.com/houston/comic/chris+d%27elia/"
    rows = [row(1, "Chris D'Elia", '2027-01-08', end_date='2027-01-10', ticket_url=u),
            row(2, "Chris D'Elia", '2027-01-09', ticket_url=u)]
    evs = [listing("Chris D'Elia", f'2027-01-{d:02d}', ticket_url=u) for d in (8, 9, 10)]
    decisions, _, _, _ = em.decide_batch(evs, {V: rows}, {'v': SINGLE}, today=date(2026, 11, 27))
    assert [(d['decision'], d['target_id']) for d in decisions] == [('update', 1), ('update', 2), ('insert', None)], decisions


def test_timed_nights_never_share_a_range():
    from datetime import date
    # Smart Financial: ATG shows a one-night show as a two-day range.
    rows = [row(1, 'Jane Doe', '2027-01-08', '19:30', end_date='2027-01-09', ticket_url='https://t/x')]
    evs = [listing('Jane Doe', '2027-01-08', '19:30', end_date='2027-01-09', ticket_url='https://t/x'),
           listing('Jane Doe', '2027-01-09', '19:30', end_date='2027-01-10', ticket_url='https://t/x')]
    decisions, _, _, _ = em.decide_batch(evs, {V: rows}, {'v': {'allows_multi_day': True}}, today=date(2026, 11, 30))
    assert [d['decision'] for d in decisions] == ['update', 'insert'], decisions


def test_day_off_read_keeps_the_original_seen():
    from datetime import date
    rows = [row(1, 'Jane Doe', '2026-12-01', '00:30')]
    decisions, claimed, best, _ = em.decide_batch([listing('Jane Doe', '2026-12-02', '00:30')], {V: rows},
                                                  {'v': SINGLE}, today=date(2026, 11, 1))
    targets = {d['target_id'] for d in decisions if d.get('reason') == 'possible_postponement'}
    assert targets == {1} and em.missing_rows(rows, claimed, best, targets) == [], decisions


def test_back_to_back_days_are_not_recurring():
    assert not em.looks_recurring(['2026-12-04', '2026-12-05'])
    assert not em.looks_recurring(['2026-03-04', '2026-03-05', '2026-03-06'])
    assert not em.looks_recurring([f'2026-12-{d:02d}' for d in range(1, 15)])
    assert em.looks_recurring(['2026-11-12', '2026-11-19'])
    assert em.looks_recurring(['2026-11-03', '2026-11-17', '2026-12-01'])

if __name__ == '__main__':
    for t in (test_golden_cases, test_batch_duplicate_within_one_scrape, test_two_shows_cannot_land_on_one_row,
              test_best_score_wins_regardless_of_page_order, test_city_calendar_feeds_are_excluded,
              test_recurring_series_inherited_at_insert, test_runner_up_is_not_seen,
              test_rejected_only_show_stays_rejected, test_live_copy_wins_over_rejected_copy,
              test_tie_updates_the_open_review_item, test_second_copy_is_skipped_not_passed_down,
              test_early_show_is_not_mistaken_for_a_copy, test_past_row_is_never_a_postponement_target,
              test_different_links_tip_an_exact_75_into_review, test_untimed_run_keeps_every_night,
              test_second_night_is_a_new_event_not_a_merge,
              test_two_night_run_both_kept, test_both_days_of_a_multi_day_row_stay_on_it,
              test_stale_range_row_does_not_catch_other_nights, test_timed_nights_never_share_a_range,
              test_day_off_read_keeps_the_original_seen, test_back_to_back_days_are_not_recurring):
        try:
            t()
            print('PASS', t.__name__)
        except AssertionError as e:
            print('FAIL', t.__name__, '\n', e)
