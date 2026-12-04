"""Bounded, independent historical evidence from the ordinary recent collector."""

from collections import Counter, defaultdict
from contextlib import closing
from datetime import timedelta, timezone
import os
from pathlib import Path
import sqlite3
import time
from urllib.parse import urlencode

from .recent_observations import _esc, page_html
from .rfc3339 import parse_utc

SURVEY_FILE = 'longitudinal.sqlite'
RETENTION_DAYS = 180
MAX_READ_DAYS = 31
READ_GAPS = 128
# 64 MiB database. SQLite DELETE-mode rollback has a separate transient budget
# of approximately one database, plus its journal headers.
MAX_PAGES = 16384
PAGE_SIZE = 4096
SQL_WRITE_SECONDS = 0.5
SQL_BUSY_SECONDS = 0.05
ENABLED_VALUE = '1'
SCHEMA = (
    '''CREATE TABLE IF NOT EXISTS meta(
       one INTEGER PRIMARY KEY CHECK(one=1), epoch TEXT NOT NULL,
       last_recorded_round TEXT NOT NULL, gap_overflow INTEGER NOT NULL)''',
    '''CREATE TABLE IF NOT EXISTS poll(
       day TEXT NOT NULL, source TEXT NOT NULL, first_success TEXT, last_success TEXT,
       accepted_pages INTEGER NOT NULL, failed_attempts INTEGER NOT NULL,
       inserted INTEGER NOT NULL, sampled_at TEXT, phase TEXT NOT NULL,
       unavailable INTEGER NOT NULL, failure_kind TEXT, provider_key TEXT,
       provider_changes INTEGER NOT NULL,
       PRIMARY KEY(source,day)) WITHOUT ROWID''',
    '''CREATE INDEX IF NOT EXISTS poll_expiry ON poll(day)''',
    '''CREATE TABLE IF NOT EXISTS late(
       day TEXT NOT NULL, source TEXT NOT NULL, authored_day TEXT NOT NULL,
       rows INTEGER NOT NULL, PRIMARY KEY(source,day,authored_day)) WITHOUT ROWID''',
    '''CREATE INDEX IF NOT EXISTS late_expiry ON late(day)''',
    '''CREATE TABLE IF NOT EXISTS gap(
       start TEXT NOT NULL, end TEXT NOT NULL, reason TEXT NOT NULL,
       PRIMARY KEY(reason,start,end)) WITHOUT ROWID''',
)


def enabled():
    return os.environ.get('LABELWATCH_LONGITUDINAL_SURVEY') == ENABLED_VALUE


def _iso(stamp):
    if stamp.utcoffset() is None:
        raise ValueError('survey requires a timezone-aware clock')
    return stamp.astimezone(timezone.utc).isoformat(timespec='microseconds').replace('+00:00', 'Z')


class Survey:
    def __init__(self, path):
        self.path = Path(path)

    def _connect(self, readonly=False):
        if self.path.is_symlink():
            raise RuntimeError('survey path must be a local file')
        c = sqlite3.connect(self.path.resolve().as_uri() + ('?mode=ro' if readonly else '?mode=rwc'),
                            uri=True, timeout=SQL_BUSY_SECONDS)
        c.row_factory = sqlite3.Row
        return c

    def available(self):
        try:
            with closing(self._connect(readonly=True)) as c:
                return c.execute('SELECT 1 FROM meta WHERE one=1').fetchone() is not None
        except (OSError, RuntimeError, sqlite3.Error):
            return False

    def record(self, completed_at, pages, refusals, state):
        """Commit one collection round. Duplicate delivery at the same clock is inert."""
        if len(pages) + len(refusals) > 128 or len(state['gaps']) > 128:
            raise ValueError('survey input ceiling exceeded')
        stamp = _iso(completed_at)
        floor = _iso(completed_at - timedelta(days=RETENTION_DAYS-1))[:10]
        polls, late = defaultdict(Counter), Counter()
        successes = defaultdict(list)
        for page in pages:
            encountered_at = _iso(parse_utc(page['encountered_at']))
            key = (encountered_at[:10], page['source'])
            polls[key]['accepted_pages'] += 1
            polls[key]['inserted'] += page['inserted']
            successes[key].append(encountered_at)
            for authored_day, count in page['late_by_day'].items():
                late[(*key, authored_day)] += count
        for source in refusals:
            polls[(stamp[:10], source)]['failed_attempts'] += 1
        # Source state is sampled at the end of the round. A page can land on
        # the preceding UTC day, but the later state witness belongs to today.
        for source in state['sources']:
            polls.setdefault((stamp[:10], source), Counter())

        with closing(self._connect()) as c:
            deadline = time.monotonic() + SQL_WRITE_SECONDS
            c.set_progress_handler(lambda: int(time.monotonic() > deadline), 1000)
            c.execute('PRAGMA temp_store=MEMORY')
            c.execute(f'PRAGMA page_size={PAGE_SIZE}')
            if c.execute('PRAGMA page_size').fetchone()[0] != PAGE_SIZE:
                raise RuntimeError('survey page size mismatch')
            if c.execute('PRAGMA journal_mode=DELETE').fetchone()[0] != 'delete':
                raise RuntimeError('survey requires bounded rollback journal mode')
            if c.execute(f'PRAGMA max_page_count={MAX_PAGES}').fetchone()[0] != MAX_PAGES:
                raise RuntimeError('survey storage exceeds page budget')
            with c:
                c.execute('BEGIN IMMEDIATE')
                for statement in SCHEMA:
                    c.execute(statement)
                prev = c.execute('SELECT epoch,last_recorded_round,gap_overflow FROM meta').fetchone()
                if prev is not None:
                    if prev['epoch'] != state['epoch']:
                        raise RuntimeError('survey acquisition epoch changed')
                    if prev['last_recorded_round'] == stamp:
                        return False
                    if prev['last_recorded_round'] > stamp:
                        raise RuntimeError('survey round clock regression')
                c.execute('DELETE FROM poll WHERE day<?', (floor,))
                c.execute('DELETE FROM late WHERE day<?', (floor,))
                c.execute('DELETE FROM gap WHERE end<?', (floor,))
                for key, counts in sorted(polls.items()):
                    day, source = key
                    sampled_at = stamp if day == stamp[:10] and source in state['sources'] else None
                    witness = state['sources'][source] if sampled_at else {}
                    moments = successes[key]
                    provider = witness.get('provider_key')
                    prior = c.execute('SELECT provider_key FROM poll WHERE source=? AND provider_key IS NOT NULL ORDER BY day DESC LIMIT 1',
                                      (source,)).fetchone()
                    changed = int(bool(provider and prior and prior[0] and provider != prior[0]))
                    c.execute('''INSERT INTO poll VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?)
                        ON CONFLICT(source,day) DO UPDATE SET
                        first_success=COALESCE(poll.first_success,excluded.first_success),
                        last_success=COALESCE(excluded.last_success,poll.last_success),
                        accepted_pages=poll.accepted_pages+excluded.accepted_pages,
                        failed_attempts=poll.failed_attempts+excluded.failed_attempts,
                        inserted=poll.inserted+excluded.inserted,
                        sampled_at=COALESCE(excluded.sampled_at,poll.sampled_at),
                        phase=CASE WHEN excluded.sampled_at IS NOT NULL THEN excluded.phase ELSE poll.phase END,
                        unavailable=CASE WHEN excluded.sampled_at IS NOT NULL THEN excluded.unavailable ELSE poll.unavailable END,
                        failure_kind=CASE WHEN excluded.sampled_at IS NOT NULL THEN excluded.failure_kind ELSE poll.failure_kind END,
                        provider_key=COALESCE(excluded.provider_key,poll.provider_key),
                        provider_changes=poll.provider_changes+excluded.provider_changes''',
                        (day, source, min(moments, default=None), max(moments, default=None),
                         counts['accepted_pages'], counts['failed_attempts'], counts['inserted'], sampled_at,
                         witness.get('phase', 'unknown'), int(bool(witness.get('unavailable'))),
                         witness.get('failure_kind'), provider, changed))
                c.executemany('''INSERT INTO late VALUES (?,?,?,?)
                    ON CONFLICT(source,day,authored_day) DO UPDATE SET rows=late.rows+excluded.rows''',
                    ((*key, count) for key, count in late.items()))
                for start, end, reason in state['gaps']:
                    if end < floor:
                        continue
                    if c.execute('SELECT 1 FROM gap WHERE reason=? AND start=? AND end=?',
                                 (reason, start, end)).fetchone() is not None:
                        continue
                    overlapping = list(c.execute(
                        'SELECT start,end FROM gap WHERE reason=? AND start<=? AND end>=?', (reason, end, start)))
                    c.executemany('DELETE FROM gap WHERE reason=? AND start=? AND end=?',
                                  ((reason, row[0], row[1]) for row in overlapping))
                    c.execute('INSERT INTO gap VALUES (?,?,?)',
                              (min([start] + [row[0] for row in overlapping]),
                               max([end] + [row[1] for row in overlapping]), reason))
                c.execute('INSERT OR REPLACE INTO meta VALUES (1,?,?,?)',
                          (state['epoch'], stamp, int(bool(state['gap_overflow'] or (prev and prev['gap_overflow'])))))
        return True

    def read(self, source, *, now, days=MAX_READ_DAYS, before=None):
        """Bounded source view with UTC encounter days, raw authored-date extrema and dated gaps."""
        if not 1 <= days <= MAX_READ_DAYS:
            raise ValueError('invalid survey window')
        today = now.astimezone(timezone.utc).date()
        retention_start = today - timedelta(days=RETENTION_DAYS-1)
        end = before or today + timedelta(days=1)
        if not retention_start < end <= today + timedelta(days=1):
            raise ValueError('survey date outside retention')
        floor = max(end - timedelta(days=days), retention_start)
        with closing(self._connect(readonly=True)) as c:
            deadline = time.monotonic()+0.25
            c.set_progress_handler(lambda: int(time.monotonic()>deadline), 1000)
            c.execute('BEGIN')
            meta = c.execute('SELECT * FROM meta').fetchone()
            if meta is None:
                raise RuntimeError('survey has no recorded round')
            polls = [dict(row) for row in c.execute('''SELECT day,first_success,last_success,accepted_pages,
                failed_attempts,inserted,sampled_at,phase,unavailable,failure_kind,provider_changes
                FROM poll WHERE source=? AND day>=? AND day<? ORDER BY day DESC''', (source, str(floor), str(end)))]
            encounters = [dict(row) for row in c.execute('''SELECT day AS encounter_day,
                MIN(authored_day) AS authored_min_day, MAX(authored_day) AS authored_max_day,
                SUM(rows) AS late_rows FROM late
                WHERE source=? AND day>=? AND day<? GROUP BY day ORDER BY day DESC''',
                (source, str(floor), str(end)))]
            gaps = [dict(row) for row in c.execute('''SELECT start,end,reason FROM gap
                WHERE start<? AND end>=? ORDER BY start,end,reason LIMIT ?''', (str(end), str(floor), READ_GAPS+1))]
        return {'source': source, 'epoch': meta['epoch'], 'start_day': str(floor),
                'end_day_exclusive': str(end), 'earliest_retained_day': str(retention_start),
                'last_recorded_round': meta['last_recorded_round'],
                'retention_days': RETENTION_DAYS, 'polls': polls, 'encounters': encounters,
                'coverage_basis': 'recorded_collector_gaps', 'coverage_gaps': gaps[:READ_GAPS],
                'poll_day_basis': {'successful_pages': 'encounter_day',
                                   'failed_attempts_and_source_state': 'round_end_day'},
                'gap_evidence_incomplete': bool(meta['gap_overflow']) or len(gaps)>READ_GAPS}


def survey_html(view):
    title = f"Observation history for {view['source']}"
    body = (
        f'<h1>{_esc(title)}</h1>'
        f'<p>UTC encounter days {_esc(view["start_day"])} to {_esc(view["end_day_exclusive"])} (exclusive). '
        f'Latest recorded survey round {_esc(view["last_recorded_round"])}. '
        f'Survey recording {_esc(view["recording_status"])}.</p>'
        '<h2>Polling evidence</h2><p>Accepted pages use their UTC encounter day. Failed attempts and source state '
        'use the UTC day of the round-end report. An accepted page can be empty. Coverage between polls is unknown.</p>'
    )
    if view['polls']:
        body += '<div class="table-wrap"><table><thead><tr><th>UTC day</th><th>First accepted poll</th><th>Last accepted poll</th><th>Accepted pages</th><th>Reported failures</th><th>Rolling observations inserted</th><th>State sampled at (UTC)</th><th>Last sampled phase</th><th>Observed provider host changes</th></tr></thead><tbody>'
        fields = ('day', 'first_success', 'last_success', 'accepted_pages', 'failed_attempts', 'inserted', 'sampled_at', 'phase', 'provider_changes')
        for row in view['polls']:
            values = [row[key] if row[key] is not None else 'Unknown' for key in fields]
            if row['unavailable']:
                values[7] += ' · unavailable'
            body += '<tr>' + ''.join(f'<td>{_esc(str(value))}</td>' for value in values) + '</tr>'
        body += '</tbody></table></div>'
    else:
        body += '<p>No polls were recorded by this survey for the requested days. Activity is unknown.</p>'
    body += ('<h2>Delayed encounters</h2><p>Authored dates come from the provider. These counts describe rows '
             'returned on the encounter day. They contribute solely to this survey. '
             'Coverage on the authored dates remains unknown.</p>')
    if view['encounters']:
        body += '<div class="table-wrap"><table><thead><tr><th>Encounter day</th><th>Earliest authored day</th><th>Latest authored day</th><th>Delayed rows returned</th></tr></thead><tbody>'
        for row in view['encounters']:
            fields = ('encounter_day', 'authored_min_day', 'authored_max_day', 'late_rows')
            body += '<tr>' + ''.join(f'<td>{_esc(str(row[key]))}</td>' for key in fields) + '</tr>'
        body += '</tbody></table></div>'
    else:
        body += '<p>No delayed encounters were recorded by this survey for the requested days.</p>'
    body += '<h2>Known observation gaps</h2><p>These intervals describe the collector across its sources.</p>'
    if view['coverage_gaps']:
        body += '<ul>' + ''.join(f'<li>{_esc(g["start"])} to {_esc(g["end"])} ({_esc(g["reason"])})</li>'
                                 for g in view['coverage_gaps']) + '</ul>'
    else:
        body += '<p>No recorded gap evidence for these days. Coverage remains unknown.</p>'
    if view['gap_evidence_incomplete']:
        body += '<p>The bounded gap record is incomplete.</p>'
    if view['start_day'] > view['earliest_retained_day']:
        link = '/survey?' + urlencode({'did': view['source'], 'before': view['start_day']})
        body += f'<p><a href="{_esc(link)}">Earlier encounter days</a></p>'
    body += '<p><a href="/labelers">Back to the labeler directory</a></p>'
    return page_html(title + ' · Labelwatch', body)
