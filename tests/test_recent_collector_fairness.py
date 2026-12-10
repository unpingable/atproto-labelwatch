"""Acquisition shares through the production Collector and SQLite store."""

import sqlite3
from contextlib import closing
from datetime import timedelta

from test_recent_collector_bootstrap import A, B, NOW, Clock, Labeler, Transport, enroll, run, store

C = 'did:plc:cccc'
D = 'did:plc:dddd'


def ready(store, *dids):
    enroll(store, *dids)
    with closing(sqlite3.connect(store.state)) as db, db:
        db.executemany(
            "UPDATE q_recent_sources SET boot_phase='established',provider_cursor='0',hot=1 WHERE did=?",
            [(did,) for did in dids],
        )


def due_retry(store, did, minutes):
    due = (NOW - timedelta(minutes=minutes)).isoformat()
    since = (NOW - timedelta(minutes=minutes, seconds=30)).isoformat()
    with closing(sqlite3.connect(store.state)) as db, db:
        db.execute(
            'UPDATE q_recent_sources SET failures=1,hot=0,next_due=?,unavailable_since=? WHERE did=?',
            (due, since, did),
        )


def old_page(store, did):
    store.accept_page([], source=did, request_cursor='0', next_cursor='100',
                      observed_at=NOW.isoformat(), skipped={'late': 100}, history=True)


def test_oldest_due_retry_is_served_with_continuous_healthy_work(store):
    ready(store, A, B, C)
    due_retry(store, B, 3)
    due_retry(store, C, 5)
    clock = Clock()
    transport = Transport(clock, [Labeler(did, 5000, recent=5000) for did in (A, B, C)])
    reports = run(store, transport, clock, ticks=9, pages=1)
    queried = [did for did, _, _ in transport.calls]
    assert queried[0] == C
    assert queried[8] == B
    assert all(report['attempted'] == 1 for report in reports)
    first = reports[0]['results'][0]
    assert first['schedule'] == {'class': 'retry', 'retry_lateness_seconds': 300.0}
    assert first['result']['recovery_latency_seconds'] > 330
    assert first['result']['observation_lag'] == {'24h_or_more': 100}
    assert first['result']['inserted'] == 100
    assert reports[0]['acquisition']['due_retries']['sources'] == 1
    assert reports[0]['acquisition']['due_retries']['oldest_lateness_seconds'] >= 180


def test_tiny_rounds_still_serve_retry_and_catchup_with_probe_pressure(store):
    ready(store, A, B, C)
    enroll(store, D)
    due_retry(store, B, 4)
    old_page(store, C)
    clock = Clock()
    delayer = Labeler(C, 100000)
    transport = Transport(clock, [Labeler(A, 5000, recent=5000), Labeler(B, 5000, recent=5000),
                                  delayer, Labeler(D, 1 << 42)])
    reports = run(store, transport, clock, ticks=8, pages=1)
    classes = [report['results'][0]['schedule']['class'] for report in reports]
    assert classes[:2] == ['retry', 'catchup']
    assert classes.count('bootstrap') == 6
    assert all(report['attempted'] == 1 for report in reports)
    assert store.collector_cursor(C) == '200'


def test_catchup_rotates_and_general_slots_prefer_current_sources(store):
    ready(store, A, B, C)
    old_page(store, B)
    old_page(store, C)
    clock = Clock()
    transport = Transport(clock, [Labeler(A, 20000, recent=20000),
                                  Labeler(B, 100000), Labeler(C, 100000)])
    reports = run(store, transport, clock, ticks=16, pages=1)
    claims = [row for report in reports for row in report['results']]
    assert [row['source'] for row in claims if row['schedule']['class'] == 'catchup'] == [B, C]
    assert sum(row['schedule']['class'] == 'current' for row in claims) == 14
    assert all(row['result']['inserted'] == 100 for row in claims if row['source'] == A)


def test_a_single_catchup_source_can_borrow_idle_throughput(store):
    ready(store, C)
    old_page(store, C)
    clock = Clock()
    transport = Transport(clock, [Labeler(C, 100000)])
    report = run(store, transport, clock, pages=6)[0]
    assert report['attempted'] == 6
    assert all(row['schedule']['class'] == 'catchup' for row in report['results'])
    assert report['acquisition']['useful_pages'] == 0
    assert store.collector_cursor(C) == '700'


def test_unknown_or_future_authored_rows_do_not_mark_catchup(store):
    ready(store, A, B, C)
    store.accept_page([], source=A, request_cursor='0', next_cursor='100',
                      observed_at=NOW.isoformat(), skipped={'future': 100}, history=True)
    store.accept_page([], source=B, request_cursor='0', next_cursor='100',
                      observed_at=NOW.isoformat(), skipped={'late': 99, 'undated': 1}, history=True)
    old_page(store, C)
    # Two claims consume the retry (borrowed) and catch-up turns without
    # needing to fetch fixture pages. Reopening the store preserves the turn.
    from recent_storage import RecentStore

    reopened = RecentStore(store.root)
    preferred = reopened.collector_claim_fair_source(observed_at=NOW.isoformat())
    historical = store.collector_claim_fair_source(observed_at=NOW.isoformat())
    assert preferred['schedule']['class'] == 'current'
    assert historical['schedule']['class'] == 'catchup' and historical['did'] == C


def test_capped_bootstrap_does_not_stop_wait_for_spaced_catchup(store):
    ready(store, C)
    old_page(store, C)
    enroll(store, D)
    clock = Clock()
    transport = Transport(clock, [Labeler(C, 100000), Labeler(D, 1 << 42)])
    report = run(store, transport, clock, pages=4, seconds=5, bootstrap_probes=1)[0]
    assert [row['schedule']['class'] for row in report['results']] == [
        'bootstrap', 'catchup', 'catchup', 'catchup',
    ]
    assert store.collector_cursor(C) == '400'
