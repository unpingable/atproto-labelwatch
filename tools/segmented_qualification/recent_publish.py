#!/usr/bin/env python3
"""Publish the aggregate estate overview (labelwatch.recent-overview.v1).

  PYTHONPATH=src:. python tools/segmented_qualification/recent_publish.py --store PATH --pubdir DIR
  PYTHONPATH=src:. python tools/segmented_qualification/recent_publish.py --pubdir DIR --hold
  ... --hold-marker /etc/labelwatch-operator-safe-hold --activation-marker /etc/labelwatch-recent-qualified-activation

Reads one admitted RecentStore without the writer lease: one read-only WAL
transaction snapshots the state (so collection is never stalled), and a shared
reader lease (which fences retirement and maintenance) is held while counting
retained event payloads. Every scan runs under a progress-handler deadline. Publication is an atomic replace of <pubdir>/overview.json
and refuses, with a non-zero exit and no replacement, when the directory or file
would not be readable by another service account. When the store is missing or
unreadable, the held artifact replaces the last overview (exit still non-zero),
so a stale reading is never left standing.
"""
from __future__ import annotations

import argparse
import json
import os
import sqlite3
import sys
import time
from datetime import datetime, timedelta, timezone
from pathlib import Path

_HERE = str(Path(__file__).resolve().parent)
if _HERE not in sys.path:
    sys.path.insert(0, _HERE)
from recent_storage import RecentStore, clock, iso, micros, day_number, day_name  # noqa: E402
from storage import connect, lock, db, custody  # noqa: E402
from labelwatch import recent_overview  # noqa: E402


def _sources(store, now):
    """Source roster from the collector's bootstrap disclosure.

    Returns (public counts, operator-only refused sources with reasons,
    operator-only per-source disclosure lists).
    established is not completeness; refused/unstarted/probing coverage is unknown.
    """
    summary = store.collector_bootstrap_summary()
    counts = {key: int(summary[key]) for key in ('unstarted', 'probing', 'established', 'refused',
                                                  'pre_epoch_skipped', 'undated_skipped', 'late_skipped',
                                                  'cursor_order_unverified', 'undated_only', 'provider_rejects',
                                                  'unavailable')}
    counts['enrolled'] = counts['unstarted'] + counts['probing'] + counts['established'] + counts['refused']
    # seeded (init roster) vs discovered: read defensively; unknown until the collector exposes discovered.
    seeded, discovered = summary.get('seeded'), summary.get('discovered')
    if type(discovered) is int and 0 <= discovered <= counts['enrolled']:
        counts['discovered'] = discovered
        counts['seeded'] = seeded if type(seeded) is int and seeded >= 0 else counts['enrolled'] - discovered
    else:
        counts['discovered'] = counts['seeded'] = None
    counts['pending_attempts'] = int(summary['pending_attempts']) if type(summary.get('pending_attempts')) is int else None
    # Read defensively: newer collector disclosures render when present, unknown otherwise.
    counts['future_skipped'] = int(summary['future_skipped']) if type(summary.get('future_skipped')) is int else None
    counts['coverage'] = summary.get('coverage') or 'unknown'
    discovery = store.collector_discovery_status() or {'status': 'unknown'}
    attempted = discovery.get('attempted_at')
    age = (now - clock(attempted)).total_seconds() if attempted else None
    completed = discovery.get('last_complete_at')
    complete_age = (now - clock(completed)).total_seconds() if completed else None
    discovery['current'] = (discovery.get('status') == 'accepted' and age is not None and 0 <= age <= 600
                            and complete_age is not None and 0 <= complete_age <= 600)
    # A sticky roster does not establish that new sources were discovered.
    if not discovery['current']:
        counts['coverage'] = 'unknown'
    refused = [{'did': row['did'], 'reason': row['reason']} for row in summary['refused_sources']]
    # Operator detail only (DIDs and evidence); never part of the public overview.
    operator = {key: summary[key] for key in ('cursor_order_unverified_sources', 'undated_only_sources',
                                              'provider_rejects_sources', 'unavailable_sources',
                                              'pending_attempts_sources') if key in summary}
    keep = ('did', 'bootstrap', 'bootstrap_established_at', 'established_at', 'rearm_at', 'positioned',
            'accepted_rows', 'cursor_order_unverified', 'provider_rejects', 'undated_only', 'late_skipped',
            'future_skipped', 'endpoint_resolved_at')
    operator['source_status'] = [{key: row[key] for key in keep if key in row}
                                 for row in store.collector_source_status(2048)]
    established = summary.get('established_at')
    if isinstance(established, dict):  # operator-only: first/last source establishment times
        operator['established_at'] = {'earliest': established.get('earliest'), 'latest': established.get('latest')}
    operator['discovery'] = discovery
    return counts, refused, operator


def _count_since(c, cut, upper):
    """Exact count of observations at or after cut: whole owner days by index, boundary day by clock."""
    first = day_number(cut.date().isoformat())
    whole = c.execute('SELECT COUNT(*) FROM q_recent_seen WHERE owner_day>? AND event_id<=?', (first, upper)).fetchone()[0]
    edge = c.execute('SELECT COUNT(*) FROM q_recent_seen WHERE owner_day=? AND observed_us>=? AND event_id<=?',
                     (first, micros(cut), upper)).fetchone()[0]
    return whole + edge


def snapshot_state(store, now, *, deadline, labelers=True):
    """Read every state-owned figure in one read-only WAL transaction (no writer lease)."""
    c = connect(store.state, readonly=True)
    try:
        c.execute('PRAGMA query_only=ON')
        c.set_progress_handler(lambda: int(time.monotonic() > deadline), 1000)
        c.execute('BEGIN')
        store.require(c)
        if c.execute('SELECT 1 FROM q_recent_transition').fetchone():
            raise RuntimeError('recent maintenance recovery pending')
        meta = {key: db.get_meta(c, 'q:recent_' + key) for key in ('start', 'end', 'clock', 'generation', 'gap_overflow')}
        acquisition = store.acquisition(c)
        upper = c.execute('SELECT COALESCE(MAX(event_id),0) FROM q_recent_seen').fetchone()[0]
        # Latest accepted collector page, not the store clock (which init sets
        # to the epoch start): null until a page has actually been accepted.
        observed_through = c.execute('SELECT MAX(last_observed) FROM q_recent_sources').fetchone()[0]
        cuts = {'events_24h': now - timedelta(hours=24), 'events_7d': now - timedelta(days=7),
                'events_window': now - timedelta(days=recent_overview.WINDOW_DAYS)}
        counts = {key: _count_since(c, cut, upper) for key, cut in cuts.items()}
        for key, cut in (('labelers_active_7d', cuts['events_7d']), ('labelers_active_window', cuts['events_window'])):
            counts[key] = c.execute('SELECT COUNT(*) FROM labelers WHERE last_seen>=?', (iso(cut),)).fetchone()[0]
        window_start = iso(cuts['events_window'])
        gaps = [dict(start=row[0], end=row[1], reason=row[2]) for row in
                c.execute('SELECT start,end,reason FROM q_recent_gaps WHERE end>? ORDER BY start,end,reason', (window_start,))]
        plan = None
        if labelers:
            seven = cuts['events_7d']
            first = day_number(seven.date().isoformat())
            last = day_number(now.date().isoformat())
            segments = dict(c.execute('SELECT identity,status FROM q_segments').fetchall())
            receipts = {owner: receipt for owner, _, receipt in custody.committed(c)}
            plan = []
            for day in range(first, last + 1):
                owner = day_name(day)
                if day == first:
                    low, n = c.execute('SELECT MIN(event_id),COUNT(*) FROM q_recent_seen WHERE owner_day=? AND observed_us>=? AND event_id<=?',
                                       (day, micros(seven), upper)).fetchone()
                else:
                    low, n = c.execute('SELECT MIN(event_id),COUNT(*) FROM q_recent_seen WHERE owner_day=? AND event_id<=?',
                                       (day, upper)).fetchone()
                if not n:
                    continue
                # Not yet flushed at the snapshot; a flush may move them into the
                # segment before it is read, so they are counted exactly once.
                pending = dict(c.execute('SELECT e.id,e.labeler_did FROM label_events e JOIN q_pending p ON p.id=e.id '
                                         'WHERE p.segment=? AND e.id>=? AND e.id<=?', (owner, low, upper)).fetchall())
                plan.append({'owner': owner, 'low': low, 'expected': n, 'status': segments.get(owner),
                             'receipt': receipts.get(owner), 'pending': pending})
        c.rollback()
    finally:
        c.close()
    return {'acquisition': acquisition, 'meta': meta, 'upper': upper, 'counts': counts, 'gaps': gaps,
            'gap_overflow': meta['gap_overflow'] == '1', 'observed_through': observed_through,
            'sources': None, 'refused_sources': [], 'operator_sources': {}, 'plan': plan}


def _labeler_counts(store, plan, upper, deadline):
    """Per-labeler counts from retained payloads, cross-checked against the observation index."""
    import duckdb
    totals = {}
    duck = duckdb.connect()
    try:
        duck.execute("SET memory_limit='128MB'"); duck.execute('SET threads=1'); duck.execute("SET max_temp_directory_size='0B'")
        for item in plan:
            if time.monotonic() > deadline:
                raise TimeoutError('overview deadline exceeded')
            owner, low = item['owner'], item['low']
            pending = item['pending']
            found = {}
            for did in pending.values():
                found[did] = found.get(did, 0) + 1
            source = store.root / (owner + '.sqlite')
            if source.exists():
                seg = connect(source, readonly=True)
                try:
                    seg.set_progress_handler(lambda: int(time.monotonic() > deadline), 1000)
                    rows = seg.execute('SELECT labeler_did,COUNT(*) FROM label_events WHERE id>=? AND id<=? GROUP BY labeler_did',
                                       (low, upper)).fetchall()
                    ids = list(pending)
                    for offset in range(0, len(ids), 500):
                        part = ids[offset:offset + 500]
                        for (did,) in seg.execute('SELECT labeler_did FROM label_events WHERE id IN (' + ','.join('?' * len(part)) + ')', part):
                            found[did] -= 1  # flushed after the snapshot; already counted as pending
                finally:
                    seg.close()
            elif item['receipt'] is not None:
                path = Path(item['receipt']['archive_root']) / (owner + '.parquet')
                rows = duck.execute('SELECT labeler_did,COUNT(*) FROM read_parquet(?) WHERE id>=? AND id<=? GROUP BY labeler_did',
                                    [str(path), low, upper]).fetchall()
            else:
                raise RuntimeError('overview payload owner unavailable: ' + owner)
            for did, n in rows:
                found[did] = found.get(did, 0) + n
            if sum(found.values()) != item['expected']:
                raise RuntimeError('overview payload coverage mismatch: ' + owner)
            for did, n in found.items():
                totals[did] = totals.get(did, 0) + n
    finally:
        duck.close()
    return totals


STATUS_NAME = 'STATUS.json'
STATUS_SCHEMA = 'labelwatch.recent-status.v1'


def status_snapshot(store, now):
    """Cheap operator status: metadata, gaps and roster only (no observation scans, no leases)."""
    store = store if isinstance(store, RecentStore) else RecentStore(store)
    now = clock(now.isoformat() if isinstance(now, datetime) else now)
    window_start = iso(now - timedelta(days=recent_overview.WINDOW_DAYS))
    c = connect(store.state, readonly=True)
    try:
        c.execute('BEGIN')
        store.require(c)
        meta = {key: db.get_meta(c, 'q:recent_' + key) for key in ('start', 'generation', 'gap_overflow')}
        acquisition = store.acquisition(c)
        predecessor = store.predecessor(c)
        pending = c.execute('SELECT 1 FROM q_recent_transition').fetchone() is not None
        observed_through = c.execute('SELECT MAX(last_observed) FROM q_recent_sources').fetchone()[0]
        gaps = [dict(start=row[0], end=row[1], reason=row[2]) for row in
                c.execute('SELECT start,end,reason FROM q_recent_gaps WHERE end>? ORDER BY start,end,reason', (window_start,))]
        c.rollback()
    finally:
        c.close()
    counts, refused, operator = _sources(store, now)
    stats = {'acquisition': acquisition, 'gaps': gaps, 'gap_overflow': meta['gap_overflow'] == '1',
             'observed_through': observed_through, 'sources': counts}
    generation = meta['generation']
    return {'schema': STATUS_SCHEMA, 'generated_at': iso(now), 'window_days': recent_overview.WINDOW_DAYS,
            'acquisition': {k: acquisition[k] for k in ('generation_id', 'started_at', 'basis')},
            'coverage': recent_overview.coverage(stats, now), 'predecessor': predecessor,
            'discovery': operator.pop('discovery'),
            'refused_sources': refused, 'operator_sources': operator,
            'last_maintenance': {'generation': int(generation), 'recovery_pending': pending,
                                 'at': iso(clock(meta['start']) + timedelta(days=recent_overview.WINDOW_DAYS)) if generation != '0' else None}}


def write_status(store, round_result=None, now=None):
    """Atomically replace <store>/STATUS.json (0644) for the product's /health."""
    store = store if isinstance(store, RecentStore) else RecentStore(store)
    now = now or datetime.now(timezone.utc)
    status = status_snapshot(store, now)
    if round_result is not None:
        round_ = (round_result.get('collection') or {}).get('round') or round_result.get('round') or {}
        status['round'] = {k: round_.get(k) for k in ('status', 'reason', 'store_hold') if k in round_}
        if round_result.get('survey'):
            status['survey'] = round_result['survey']
    data = json.dumps(status, sort_keys=True, ensure_ascii=False).encode() + b'\n'
    target = store.root / STATUS_NAME
    tmp = store.root / ('.status.tmp-%d' % os.getpid())
    fd = os.open(tmp, os.O_WRONLY | os.O_CREAT | os.O_TRUNC, 0o644)
    try:
        os.fchmod(fd, 0o644)
        os.write(fd, data)
        os.fsync(fd)
    finally:
        os.close(fd)
    os.replace(tmp, target)
    return target


def write_status_quietly(store, round_result=None):
    """Called after every collection round; a status failure never fails the round."""
    try:
        return write_status(store, round_result)
    except Exception as exc:
        print(json.dumps({'status_written': False, 'reason': (str(exc) or type(exc).__name__)[:160]}), flush=True)
        return None


def read_store(store, now, *, timeout=10.0, budget=120.0, labelers=True):
    """Aggregate store statistics for the overview and the landing page.

    labelers=False skips payload reads (top labelers) for a cheap landing summary.
    """
    store = store if isinstance(store, RecentStore) else RecentStore(store)
    now = clock(now.isoformat() if isinstance(now, datetime) else now)
    deadline = time.monotonic() + budget
    with lock(store.root, 'reader.lock', shared=True, timeout=timeout):
        stats = snapshot_state(store, now, deadline=deadline, labelers=labelers)
        stats['sources'], stats['refused_sources'], stats['operator_sources'] = _sources(store, now)
        top = []
        if labelers:
            totals = _labeler_counts(store, stats['plan'], stats['upper'], deadline)
            if len(totals) != stats['counts']['labelers_active_7d']:
                raise RuntimeError('overview labeler activity mismatch')
            top = [{'labeler_did': did, 'count': n} for did, n in totals.items()]
    stats['top_labelers_7d'] = top
    generation = stats['meta']['generation']
    stats['last_maintenance'] = {
        'generation': int(generation),
        'at': iso(clock(stats['meta']['start']) + timedelta(days=recent_overview.WINDOW_DAYS)) if generation != '0' else None,
    }
    return stats


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument('--store', type=Path)
    parser.add_argument('--pubdir', type=Path, required=True)
    parser.add_argument('--hold', action='store_true', help='publish an explicit held artifact; the store is not read')
    parser.add_argument('--hold-marker', type=Path, action='append', default=[],
                        help='publish the held artifact if this path exists (repeatable)')
    parser.add_argument('--activation-marker', type=Path, default=None,
                        help='publish the held artifact unless this path exists')
    parser.add_argument('--now', default=None, help='UTC acceptance clock; defaults to current UTC')
    parser.add_argument('--budget-seconds', type=float, default=120.0)
    args = parser.parse_args(argv)
    now = clock(args.now) if args.now else datetime.now(timezone.utc)
    unavailable = None
    try:
        hold = args.hold or any(marker.exists() for marker in args.hold_marker) or (
            args.activation_marker is not None and not args.activation_marker.exists())
        if hold:
            envelope = recent_overview.held(now)
        else:
            if args.store is None:
                parser.error('--store is required unless --hold')
            try:
                stats = read_store(args.store, now, budget=args.budget_seconds)
            except (FileNotFoundError, PermissionError, sqlite3.DatabaseError) as exc:
                # The store is missing or unreadable: the last overview no longer
                # describes anything this service holds. Replace it with the
                # explicit held artifact and still exit non-zero.
                unavailable = exc
                hold = True
                envelope = recent_overview.held(now)
            else:
                envelope = recent_overview.overview(stats, now)
        target = recent_overview.publish(args.pubdir, envelope)
        if args.store is not None and not hold:
            write_status_quietly(args.store)
    except (recent_overview.OverviewRefused, RuntimeError, TimeoutError, OSError, ValueError, sqlite3.Error) as exc:
        print(json.dumps({'published': False, 'error': type(exc).__name__, 'reason': str(exc)[:240]}, sort_keys=True))
        return 2
    if unavailable is not None:
        print(json.dumps({'published': True, 'path': str(target), 'hold': True, 'generated_at': envelope['generated_at'],
                          'error': type(unavailable).__name__, 'reason': 'store_unavailable: ' + str(unavailable)[:200]},
                         sort_keys=True))
        return 2
    print(json.dumps({'published': True, 'path': str(target), 'hold': envelope['hold'],
                      'generated_at': envelope['generated_at']}, sort_keys=True))
    return 0


if __name__ == '__main__':
    raise SystemExit(main())
