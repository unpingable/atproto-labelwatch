"""Durable projection of acquisition receipts. All calendar buckets use UTC."""

from contextlib import closing
from datetime import date, datetime, timedelta, timezone
import html
import os
from pathlib import Path
import sqlite3
import time
from urllib.parse import urlencode
from uuid import UUID, uuid4

from .recent_observations import page_html

DAILY_DAYS = 180
COVERAGE_BRACKET = timedelta(minutes=5)
UNWITNESSED_INTERRUPTION = timedelta(days=1)
BATCH_SIZE = 128
INITIAL_BUDGET = 64 * 1024 * 1024

SCHEMA = """
CREATE TABLE IF NOT EXISTS delivered(epoch TEXT PRIMARY KEY, seq INTEGER NOT NULL);
CREATE TABLE IF NOT EXISTS subjects(
    source TEXT PRIMARY KEY, first_success TEXT, last_success TEXT,
    last_at TEXT NOT NULL, last_epoch TEXT NOT NULL, provider TEXT,
    last_covered INTEGER NOT NULL, failed_since TEXT
);
CREATE TABLE IF NOT EXISTS provenance(source TEXT, epoch TEXT, PRIMARY KEY(source, epoch));
CREATE TABLE IF NOT EXISTS monthly(
    period TEXT, source TEXT, accepted_pages INTEGER DEFAULT 0, failed_attempts INTEGER DEFAULT 0,
    inserted INTEGER DEFAULT 0, late_rows INTEGER DEFAULT 0, authored_min_day TEXT,
    authored_max_day TEXT, coverage_seconds REAL DEFAULT 0, first_observations INTEGER DEFAULT 0,
    returns INTEGER DEFAULT 0, reappearances INTEGER DEFAULT 0, provider_changes INTEGER DEFAULT 0,
    endpoint_resets INTEGER DEFAULT 0,
    PRIMARY KEY(period, source)
);
CREATE INDEX IF NOT EXISTS monthly_source ON monthly(source, period);
CREATE TABLE IF NOT EXISTS daily(
    period TEXT, source TEXT, accepted_pages INTEGER DEFAULT 0, failed_attempts INTEGER DEFAULT 0,
    inserted INTEGER DEFAULT 0, late_rows INTEGER DEFAULT 0, authored_min_day TEXT,
    authored_max_day TEXT, PRIMARY KEY(period, source)
);
CREATE INDEX IF NOT EXISTS daily_source ON daily(source, period);
CREATE TABLE IF NOT EXISTS interruptions(
    source TEXT, start TEXT, end TEXT, reason TEXT, PRIMARY KEY(source, start, end, reason)
);
CREATE TABLE IF NOT EXISTS brackets(
    epoch TEXT, source TEXT, start TEXT, end TEXT, PRIMARY KEY(epoch, source, start)
);
CREATE INDEX IF NOT EXISTS brackets_by_end ON brackets(epoch, end);
CREATE TABLE IF NOT EXISTS changes(
    source TEXT, at TEXT, epoch TEXT, seq INTEGER, reason TEXT, PRIMARY KEY(source, at, epoch, seq)
);
CREATE TABLE IF NOT EXISTS gaps(
    epoch TEXT, start TEXT, end TEXT, reason TEXT, PRIMARY KEY(epoch, start, end, reason)
);
CREATE TABLE IF NOT EXISTS progress(one INTEGER PRIMARY KEY CHECK(one=1), at TEXT NOT NULL);
CREATE TABLE IF NOT EXISTS identity(id TEXT PRIMARY KEY);
"""


class SurveyIdentityError(RuntimeError):
    """The configured durable survey is missing or has a different identity."""


def enabled():
    return os.environ.get('LABELWATCH_LONGITUDINAL_SURVEY') == '1'


def database_path(store_root, value):
    path = Path(value)
    rolling_root = Path(os.environ.get('LABELWATCH_RECENT_ADMITTED_ROOT') or store_root).resolve()
    if not path.is_absolute() or path.resolve().is_relative_to(rolling_root):
        raise ValueError('LABELWATCH_SURVEY_DB must be absolute and outside the admitted rolling root')
    return path


def configured(store_root):
    path = database_path(store_root, os.environ.get('LABELWATCH_SURVEY_DB', ''))
    identity = os.environ.get('LABELWATCH_SURVEY_ID', '')
    if str(UUID(identity)) != identity:
        raise ValueError('LABELWATCH_SURVEY_ID must be the durable survey UUID')
    return Survey(path, identity=identity)


def _stamp(value):
    if isinstance(value, str):
        value = datetime.fromisoformat(value.replace('Z', '+00:00'))
    if value.tzinfo is None:
        raise ValueError('survey time requires UTC offset')
    return value.astimezone(timezone.utc)


def _iso(value):
    return _stamp(value).isoformat(timespec='microseconds').replace('+00:00', 'Z')


def _next_month(value):
    result = value.replace(year=value.year + (value.month == 12), month=value.month % 12 + 1, day=1)
    return result.replace(hour=0, minute=0, second=0, microsecond=0) if isinstance(result, datetime) else result


def _month_subtract(value, months):
    year, month = divmod(value.year * 12 + value.month - 1 - months, 12)
    return value.replace(year=year, month=month+1, day=1)


class Survey:
    def __init__(self, path, identity=None):
        self.path = Path(path)
        self.identity = identity

    @classmethod
    def initialize(cls, path):
        survey = cls(path)
        identity = str(uuid4())
        os.close(os.open(survey.path, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600))
        with closing(survey._connect()) as c, c:
            c.executescript(SCHEMA)
            c.execute('INSERT INTO identity VALUES (?)', (identity,))
        fd = os.open(survey.path.parent, os.O_RDONLY | os.O_DIRECTORY)
        try:
            os.fsync(fd)
        finally:
            os.close(fd)
        return identity

    def _connect(self, readonly=False):
        if self.path.is_symlink() or (self.path.exists() and not self.path.is_file()):
            raise ValueError('survey requires a regular local database file')
        if self.identity is not None and not self.path.is_file():
            raise SurveyIdentityError('configured survey database is missing')
        mode = 'ro' if readonly else ('rw' if self.identity is not None else 'rwc')
        c = sqlite3.connect(self.path.resolve().as_uri() + '?mode=' + mode,
                            uri=True, timeout=0.05)
        c.row_factory = sqlite3.Row
        deadline = time.monotonic() + (1 if readonly else 2)
        c.set_progress_handler(lambda: int(time.monotonic() > deadline), 1000)
        if self.identity is not None:
            try:
                table = c.execute("SELECT 1 FROM sqlite_master WHERE name='identity'").fetchone()
                if table is None or not c.execute('SELECT 1 FROM identity WHERE id=?', (self.identity,)).fetchone():
                    raise SurveyIdentityError('configured survey database identity differs')
            except Exception:
                c.close()
                raise
        if not readonly:
            try:
                if c.execute('PRAGMA journal_mode').fetchone()[0] != 'delete':
                    raise ValueError('survey requires SQLite DELETE journal mode')
                c.execute('PRAGMA synchronous=FULL')
            except Exception:
                c.close()
                raise
        return c

    def available(self):
        try:
            with closing(self._connect(True)) as c:
                return c.execute('SELECT 1 FROM progress').fetchone() is not None
        except (OSError, ValueError, RuntimeError, sqlite3.Error):
            return False

    @staticmethod
    def _coverage(c, source, start, end, sign=1):
        while start < end:
            stop = min(end, _next_month(start))
            c.execute("""INSERT INTO monthly(period,source,coverage_seconds) VALUES (?,?,?)
                ON CONFLICT(period,source) DO UPDATE SET
                coverage_seconds=coverage_seconds+excluded.coverage_seconds""",
                      (start.strftime('%Y-%m'), source, sign*(stop-start).total_seconds()))
            start = stop

    def _credit_bracket(self, c, epoch, source, start, end):
        if start >= end:
            return
        previous = c.execute('SELECT start FROM brackets WHERE epoch=? AND source=? AND end=?',
                             (epoch, source, start)).fetchone()
        if previous:
            c.execute('UPDATE brackets SET end=? WHERE epoch=? AND source=? AND start=?',
                      (end, epoch, source, previous['start']))
        else:
            c.execute('INSERT INTO brackets VALUES (?,?,?,?)', (epoch, source, start, end))
        self._coverage(c, source, _stamp(start), _stamp(end))

    def _credit_without_gaps(self, c, epoch, source, start, end):
        gaps = c.execute("""SELECT start,end FROM gaps WHERE epoch=? AND start<? AND end>?
            ORDER BY start""", (epoch, end, start)).fetchall()
        for gap in gaps:
            self._credit_bracket(c, epoch, source, start, min(gap['start'], end))
            start = max(start, gap['end'])
        self._credit_bracket(c, epoch, source, start, end)

    def _exclude_gap(self, c, epoch, start, end, source=None):
        condition = '' if source is None else ' AND source=?'
        args = (epoch, end, start) if source is None else (epoch, end, start, source)
        brackets = c.execute("""SELECT source,start,end FROM brackets
            WHERE epoch=? AND start<? AND end>?""" + condition, args).fetchall()
        for row in brackets:
            source, lo, hi = row
            c.execute('DELETE FROM brackets WHERE epoch=? AND source=? AND start=?', (epoch, source, lo))
            if lo < start:
                c.execute('INSERT INTO brackets VALUES (?,?,?,?)', (epoch, source, lo, start))
            if end < hi:
                c.execute('INSERT INTO brackets VALUES (?,?,?,?)', (epoch, source, end, hi))
            self._coverage(c, source, _stamp(max(lo, start)), _stamp(min(hi, end)), sign=-1)

    @staticmethod
    def _counts(c, table, period, source, values):
        c.execute(f"""INSERT INTO {table}
            (period,source,accepted_pages,failed_attempts,inserted,late_rows,authored_min_day,authored_max_day)
            VALUES(?,?,?,?,?,?,?,?)
            ON CONFLICT(period,source) DO UPDATE SET
            accepted_pages=accepted_pages+excluded.accepted_pages,
            failed_attempts=failed_attempts+excluded.failed_attempts, inserted=inserted+excluded.inserted,
            late_rows=late_rows+excluded.late_rows,
            authored_min_day=coalesce(min(authored_min_day,excluded.authored_min_day),
                                     authored_min_day,excluded.authored_min_day),
            authored_max_day=coalesce(max(authored_max_day,excluded.authored_max_day),
                                     authored_max_day,excluded.authored_max_day)""", (period, source, *values))

    def _event(self, c, event, floor):
        epoch, stamp = event['epoch'], _iso(event['at'])
        kind = event['kind']
        if kind == 'gap':
            start, end, reason = _iso(event['start']), _iso(event['end']), event['reason']
            overlaps = c.execute("""SELECT start,end FROM gaps WHERE epoch=? AND reason=?
                AND start<=? AND end>=?""", (epoch, reason, end, start)).fetchall()
            c.executemany('DELETE FROM gaps WHERE epoch=? AND reason=? AND start=? AND end=?',
                          ((epoch, reason, row['start'], row['end']) for row in overlaps))
            c.execute('INSERT INTO gaps VALUES (?,?,?,?)',
                      (epoch, min([start] + [row['start'] for row in overlaps]),
                       max([end] + [row['end'] for row in overlaps]), reason))
            self._exclude_gap(c, epoch, start, end)
            return
        source = event['source']
        c.execute('INSERT OR IGNORE INTO provenance VALUES (?,?)', (source, epoch))
        previous = c.execute('SELECT * FROM subjects WHERE source=?', (source,)).fetchone()
        success, failure = kind in ('page', 'probe'), kind == 'failure'
        late = event.get('late', {})
        values = (int(success), int(failure), event.get('inserted', 0), sum(late.values()),
                  min(late, default=None), max(late, default=None))
        self._counts(c, 'monthly', stamp[:7], source, values)
        if stamp[:10] >= floor:
            self._counts(c, 'daily', stamp[:10], source, values)
        if previous is not None and stamp < previous['last_at']:
            self._out_of_order(c, source, stamp, success, previous)
            return
        provider = event.get('provider') or (previous['provider'] if previous else None)
        changed = bool(previous and previous['provider'] and provider != previous['provider'])
        reset = kind == 'endpoint_reset'
        if changed or reset:
            c.execute('INSERT INTO changes VALUES (?,?,?,?,?)',
                      (source, stamp, epoch, event['seq'], 'host_changed' if changed else 'endpoint_reset'))
        first = previous['first_success'] if previous else None
        last = previous['last_success'] if previous else None
        failed = previous['failed_since'] if previous else None
        covered = bool(kind == 'page' and event.get('established'))
        returned = bool(success and last and failed)
        reappeared = bool(success and last and _stamp(stamp)-_stamp(last) >= timedelta(days=30))
        if covered and previous and previous['last_covered'] and previous['last_epoch'] == epoch and not changed:
            start, end = _stamp(previous['last_at']), _stamp(stamp)
            if end-start <= COVERAGE_BRACKET:
                self._credit_without_gaps(c, epoch, source, previous['last_at'], stamp)
        if success and last:
            interruption = 'failed_acquisition' if failed else (
                'no_success_evidence' if _stamp(stamp)-_stamp(last) >= UNWITNESSED_INTERRUPTION else None)
            if interruption:
                c.execute('INSERT OR IGNORE INTO interruptions VALUES (?,?,?,?)',
                          (source, failed or last, stamp, interruption))
        c.execute('INSERT OR REPLACE INTO subjects VALUES (?,?,?,?,?,?,?,?)',
                  (source, first or (stamp if success else None), stamp if success else last,
                   stamp, epoch, provider, int(covered), None if success else (failed or (stamp if failure else None))))
        c.execute("""UPDATE monthly SET first_observations=first_observations+?,
            returns=returns+?, reappearances=reappearances+?, provider_changes=provider_changes+?,
            endpoint_resets=endpoint_resets+?
            WHERE period=? AND source=?""", (int(success and first is None), int(returned),
                  int(reappeared), int(changed), int(reset), stamp[:7], source))


    def _out_of_order(self, c, source, stamp, success, previous):
        """Preserve dated counts while leaving reversed clocks out of transitions."""
        first, last = previous['first_success'], previous['last_success']
        if success and (first is None or stamp < first):
            if first is not None:
                c.execute('UPDATE monthly SET first_observations=0 WHERE period=? AND source=?',
                          (first[:7], source))
            c.execute('UPDATE monthly SET first_observations=1 WHERE period=? AND source=?',
                      (stamp[:7], source))
            first = stamp
        if success:
            last = max(last or stamp, stamp)
        c.execute('UPDATE subjects SET first_success=?,last_success=?,last_covered=0 WHERE source=?',
                  (first, last, source))
        self._exclude_gap(c, previous['last_epoch'], stamp, previous['last_at'], source=source)
        c.execute('INSERT OR IGNORE INTO interruptions VALUES (?,?,?,?)',
                  (source, stamp, previous['last_at'], 'clock_order_unknown'))

    def deliver(self, events, *, now):
        """Commit each ordered receipt once, including on lost acknowledgements."""
        if len(events) > BATCH_SIZE:
            raise ValueError('survey delivery batch exceeds limit')
        floor = (_stamp(now).date()-timedelta(days=DAILY_DAYS-1)).isoformat()
        with closing(self._connect()) as c:
            legacy = c.execute("SELECT 1 FROM sqlite_master WHERE type='table' AND name='poll'").fetchone()
            if legacy:
                raise ValueError('previous survey prototype database requires explicit migration')
            c.executescript(SCHEMA)
            with c:
                c.execute('BEGIN IMMEDIATE')
                for event in events:
                    epoch, seq = event['epoch'], event['seq']
                    previous = c.execute('SELECT seq FROM delivered WHERE epoch=?', (epoch,)).fetchone()
                    if previous and seq <= previous['seq']:
                        continue
                    if seq != (previous['seq'] if previous else 0) + 1:
                        raise ValueError('survey receipt sequence incomplete; reconcile the durable database')
                    self._event(c, event, floor)
                    c.execute('INSERT OR REPLACE INTO delivered VALUES (?,?)', (epoch, seq))
                    c.execute("""INSERT INTO progress VALUES(1,?) ON CONFLICT(one)
                        DO UPDATE SET at=max(at,excluded.at)""", (_iso(event['at']),))
                c.execute('DELETE FROM daily WHERE period<?', (floor,))

    def frontier(self, epoch):
        if not self.path.exists() and self.identity is None:
            return 0
        with closing(self._connect(True)) as c:
            if not c.execute("SELECT 1 FROM sqlite_master WHERE name='delivered'").fetchone():
                return 0
            row = c.execute('SELECT seq FROM delivered WHERE epoch=?', (epoch,)).fetchone()
            return row['seq'] if row else 0

    def monthly(self, source, *, now, before=None):
        today = _stamp(now).date()
        end = before or _next_month(today)
        if not date(2000, 1, 1) <= end <= _next_month(today) or end.day != 1:
            raise ValueError('invalid survey month boundary')
        start = _month_subtract(end, 36)
        selection = ((start.isoformat()[:7], end.isoformat()[:7]) if source is None
                     else (start.isoformat()[:7], end.isoformat()[:7], source))
        with closing(self._connect(True)) as c:
            c.execute('BEGIN')
            progress = c.execute('SELECT at FROM progress').fetchone()
            if progress is None:
                raise RuntimeError('survey has no committed evidence')
            if source is None:
                query = """SELECT period AS month, sum(accepted_pages>0) AS observed_labelers,
                    sum(failed_attempts>0) AS labelers_with_failures,
                    sum(late_rows>0) AS labelers_with_historical_rows,
                    sum(accepted_pages) AS accepted_pages, sum(failed_attempts) AS failed_attempts,
                    sum(inserted) AS inserted, sum(late_rows) AS late_rows,
                    sum(coverage_seconds) AS coverage_seconds, sum(first_observations) AS first_observations,
                    sum(returns) AS returns, sum(reappearances) AS reappearances,
                    sum(provider_changes) AS provider_changes, sum(endpoint_resets) AS endpoint_resets
                    FROM monthly WHERE period>=? AND period<? GROUP BY period ORDER BY period DESC"""
            else:
                query = """SELECT period AS month, accepted_pages,failed_attempts,inserted,late_rows,
                    authored_min_day,authored_max_day,coverage_seconds,first_observations,returns,reappearances,
                    provider_changes,endpoint_resets FROM monthly WHERE period>=? AND period<? AND source=?
                    ORDER BY period DESC"""
            view = {'source': source, 'last_recorded_round': progress['at'],
                    'start_month': start.isoformat(), 'before_month': start.isoformat(),
                    'older_history': c.execute('SELECT 1 FROM monthly WHERE period<?' +
                        (' AND source=?' if source else '') + ' LIMIT 1',
                        (start.isoformat()[:7], source) if source else (start.isoformat()[:7],)).fetchone() is not None,
                    'months': [dict(row) for row in c.execute(query, selection)]}
            if source is None:
                joined = c.execute('SELECT count(*) FROM subjects WHERE first_success<?',
                                   (start.isoformat(),)).fetchone()[0]
                entries = {row['month']: row for row in view['months']}
                months = []
                earliest = c.execute('SELECT min(period) FROM monthly').fetchone()[0]
                cursor = start
                while cursor < end and earliest is not None:
                    month = cursor.isoformat()[:7]
                    if month >= earliest:
                        months.append(entries.get(month) or dict(
                            month=month, observed_labelers=0, labelers_with_failures=0,
                            labelers_with_historical_rows=0,
                            accepted_pages=0, failed_attempts=0, inserted=0, late_rows=0, coverage_seconds=0,
                            first_observations=0, returns=0, reappearances=0, provider_changes=0, endpoint_resets=0))
                    cursor = _next_month(cursor)
                for row in months:
                    row['previously_observed_without_success'] = (
                        joined - (row['observed_labelers'] - row['first_observations']))
                    joined += row['first_observations']
                view['months'] = list(reversed(months))
            view['coverage_gaps'], view['coverage_gaps_more'] = self._intervals(
                c, 'gaps', start, end, None)
            if source is not None:
                row = c.execute('SELECT first_success,last_success,failed_since FROM subjects WHERE source=?',
                                (source,)).fetchone()
                view.update(dict(row) if row else {'first_success': None, 'last_success': None, 'failed_since': None})
                view['epochs'] = [r[0] for r in c.execute(
                    'SELECT epoch FROM provenance WHERE source=? ORDER BY epoch', (source,))]
                changes = c.execute('''SELECT at,epoch,reason FROM changes
                    WHERE source=? AND at>=? AND at<? ORDER BY at DESC LIMIT 129''',
                    (source, start.isoformat(), end.isoformat())).fetchall()
                view['infrastructure_changes'] = [dict(row) for row in changes[:128]]
                view['infrastructure_changes_more'] = len(changes) > 128
                view['interruptions'], view['interruptions_more'] = self._intervals(
                    c, 'interruptions', start, end, source)
        return view

    @staticmethod
    def _intervals(c, table, start, end, source):
        predicate = ' AND source=?' if source is not None else ''
        args = (_iso(datetime.combine(start, datetime.min.time(), timezone.utc)),
                _iso(datetime.combine(end, datetime.min.time(), timezone.utc)))
        if source is not None:
            args += (source,)
        columns = 'start,end,reason,epoch' if table == 'gaps' else 'start,end,reason'
        rows = c.execute(f'SELECT {columns} FROM {table} WHERE end>? AND start<?{predicate}'
                         ' ORDER BY start DESC LIMIT 129', args).fetchall()
        return [dict(r) for r in rows[:128]], len(rows) > 128

    def read(self, source, *, now, before=None, months_before=None):
        today = _stamp(now).date()
        end = before or today+timedelta(days=1)
        floor = today-timedelta(days=DAILY_DAYS-1)
        if not floor < end <= today+timedelta(days=1):
            raise ValueError('invalid survey daily boundary')
        start = max(floor, end-timedelta(days=31))
        view = self.monthly(source, now=now, before=months_before)
        with closing(self._connect(True)) as c:
            view['polls'] = [dict(row) for row in c.execute("""SELECT period AS encounter_day,
                accepted_pages,failed_attempts,inserted,late_rows,authored_min_day,authored_max_day
                FROM daily WHERE source=? AND period>=? AND period<? ORDER BY period DESC""",
                (source, start.isoformat(), end.isoformat()))]
        view['daily_before'] = start.isoformat() if start > floor else None
        return view


def survey_html(view):
    esc = html.escape
    source = view['source']
    title = 'Labeler ecosystem history' if source is None else 'Observation history for ' + source
    body = f'<h1>{esc(title)}</h1><p><a href="/survey">Ecosystem history</a> · <a href="/labelers">Labeler directory</a></p>'
    statuses = {'unavailable': 'Survey recording unavailable.', 'stale': 'Survey evidence is stale.'}
    body += '<p>' + statuses.get(view.get('recording_status'), '') + ' Latest evidence ' + esc(view['last_recorded_round']) + '.</p>'
    body += ('<p>Successful acquisitions include bootstrap probes. Coverage sums time bracketed by nearby established successes. Ecosystem coverage sums '
             'across labelers. Unobserved periods have unknown activity. Known collector gaps are listed separately.</p>')
    body += '<h2>Monthly evidence</h2><div class="table-wrap"><table><thead><tr>'
    fields = {'month': 'Month', 'accepted_pages': 'Successful acquisitions', 'failed_attempts': 'Failed acquisitions',
              'coverage_seconds': 'Coverage seconds', 'inserted': 'Observations accepted',
              'late_rows': 'Historical rows encountered', 'first_observations': 'First observed',
              'returns': 'Returns after failure', 'reappearances': 'Seen after 30 days without a success',
              'provider_changes': 'Observed host changes', 'endpoint_resets': 'Endpoint resets'}
    if source is None:
        fields = {'month': 'Month', 'observed_labelers': 'Labelers observed',
                  'labelers_with_failures': 'Labelers with failures',
                  'labelers_with_historical_rows': 'Labelers returning historical rows',
                  'previously_observed_without_success': 'Previously seen without a success', **fields}
    else:
        fields.update(authored_min_day='Earliest delayed authored date',
                      authored_max_day='Latest delayed authored date')
    body += ''.join(f'<th>{label}</th>' for label in fields) + '</tr></thead><tbody>'
    for row in view['months']:
        body += '<tr>' + ''.join(f'<td>{esc(str(row[key])) if row[key] is not None else "—"}</td>'
                                 for key in fields) + '</tr>'
    body += '</tbody></table></div>'
    query = {'month_before': view['before_month']}
    if source is not None:
        query['did'] = source
    if view['older_history'] and view['before_month'] >= '2000-01-01':
        body += f'<p><a href="/survey?{esc(urlencode(query))}">Earlier months</a></p>'
    if source is not None:
        first, last = view['first_success'], view['last_success']
        body += f'<p>First observed {esc(first or "unknown")}. Last observed {esc(last or "unknown")}.</p>'
        if view['failed_since']:
            body += f'<p>Acquisition failure open since {esc(view["failed_since"])}.</p>'
        body += '<h2>Daily encounters</h2><ul>'
        for row in view['polls']:
            delayed = f', {row["late_rows"]} historical rows authored {row["authored_min_day"]} to {row["authored_max_day"]}' if row['late_rows'] else ''
            body += (f'<li>{esc(row["encounter_day"])} · {row["accepted_pages"]} successful acquisitions, '
                     f'{row["failed_attempts"]} failures{esc(delayed)}</li>')
        body += '</ul><p>Coverage on the authored dates remains unknown.</p>'
        if view['infrastructure_changes']:
            body += '<h2>Observed infrastructure changes</h2><ul>'
            body += ''.join(f'<li>{esc(row["at"])} · {esc(row["reason"].replace("_", " "))}</li>'
                            for row in view['infrastructure_changes'])
            body += '</ul>'
            if view['infrastructure_changes_more']:
                body += '<p>Showing the 128 most recent changes in this range.</p>'
        if view['daily_before']:
            url = urlencode({'did': source, 'before': view['daily_before']})
            body += f'<p><a href="/survey?{esc(url)}">Earlier daily encounters</a></p>'
    for field, title in (('interruptions', 'Source interruptions'), ('coverage_gaps', 'Known collector gaps')):
        if view.get(field):
            body += f'<h2>{title}</h2><ul>'
            for row in view[field]:
                body += f'<li>{esc(row["start"])} to {esc(row["end"])} · {esc(row["reason"].replace("_", " "))}</li>'
            body += '</ul>'
            if view.get(field + '_more'):
                body += '<p>Showing the 128 most recent intervals in this range.</p>'
    return page_html('Labelwatch survey', body)
