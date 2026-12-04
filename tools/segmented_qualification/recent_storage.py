"""Opt-in recent-observation candidate; new isolated stores only.

Thirty full UTC days, with one partial boundary owner. Source authored time is
never used as the observation clock. No lifetime deduplication or continuity
claim survives retirement. This is not an enrollment/migration tool.
"""
from __future__ import annotations
import datetime as dt
from bisect import bisect_right
from collections import Counter
from contextlib import closing
import json
import re
import hashlib
import sqlite3
import uuid
from pathlib import Path
from urllib.parse import urlsplit
import storage
from labelwatch.rfc3339 import parse_utc
from labelwatch.longitudinal import enabled as survey_enabled
from storage import Store, owned, connect, lock, db, custody, ingest, sha, syncdir

# Bounded head establishment (BOOTSTRAP.md). A cursorless new-epoch source
# probes numeric provider cursors; it never traverses history page by page.
# total_probes is the store cap (72); the collector's proven bound is 68
# (1 + ceil(53/4) gallop + 53 bisection steps). history_pages caps consecutive
# full all-skipped pages after establishment; reject_attempts caps consecutive
# deterministic provider rejections; endpoint_seconds re-resolves endpoints.
BOOTSTRAP_POLICY={'total_probes':72,'cursor_max':2**53,'history_pages':16,'reject_attempts':6,'endpoint_seconds':86400,
                  'rearm_seconds':86400,'rearms':3}
BOOTSTRAP_PHASES=('unstarted','probing','established','refused')
# Every column create() declares on q_recent_sources; require() refuses a store missing any of them.
SOURCE_SCHEMA_COLUMNS={'pre_epoch_skipped', 'provider_rejects', 'boot_started', 'last_failure_reason', 'last_page', 'boot_at', 'endpoint', 'endpoint_resolved_at', 'rearm_at', 'boot_probes', 'boot_reason', 'did', 'failures', 'boot_phase', 'provider_cursor', 'undated_skipped', 'last_failure_at', 'attempt_token', 'cursor_order_evidence', 'cursor_order_unverified', 'boot_hi', 'last_request', 'boot_confirm', 'boot_cursor', 'unavailable_since', 'future_skipped', 'hot', 'next_due', 'rearms', 'last_observed', 'boot_lo', 'origin', 'attempt_start', 'accepted_rows', 'history_streak', 'late_skipped'}
# Columns v8 collector code relies on; a store missing any is refused, never queried raw.
SOURCE_COLUMNS={'boot_phase','boot_probes','boot_confirm','pre_epoch_skipped','undated_skipped','late_skipped',
                'future_skipped','accepted_rows','history_streak','cursor_order_unverified','cursor_order_evidence',
                'provider_rejects','endpoint_resolved_at','rearm_at','rearms','origin','last_request',
                'unavailable_since','last_failure_at','last_failure_reason'}
# Seconds before a failed writer-preference checkpoint gate is tried again.
WAL_GATE_BACKOFF=30
# Per-source request spacing (seconds), enforced by every claim, probes included.
SOURCE_MIN_INTERVAL=1
SCHEDULER_POLICY={'warm_seconds':1,'quiet_seconds':30,'failure_base_seconds':30,'failure_max_seconds':900,'failure_counter_max':6,'hot_streak_max':4}
FAIR_CYCLE = 8
# Classify only a committed, still-current continuation. A historical page
# contains exclusively dated rows skipped at the epoch or 48-hour floors.
CATCHUP_SOURCE = """
CASE WHEN hot=1 AND boot_phase='established' AND provider_cursor IS NOT NULL
          AND json_valid(last_page)
     THEN json_extract(last_page,'$.next')=provider_cursor
          AND json_extract(last_page,'$.request') IS NOT provider_cursor
          AND json_type(last_page,'$.hashes')='array'
          AND json_array_length(last_page,'$.hashes')=0
          AND json_type(last_page,'$.skipped')='array'
          AND COALESCE(json_extract(last_page,'$.skipped[0]'),0)
              + COALESCE(json_extract(last_page,'$.skipped[2]'),0)>0
          AND COALESCE(json_extract(last_page,'$.skipped[1]'),0)=0
          AND COALESCE(json_extract(last_page,'$.skipped[3]'),0)=0
     ELSE 0 END
"""
RETRY_SOURCE = "(failures>0 AND (boot_phase='established' OR provider_cursor IS NOT NULL))"
LAG_BOUNDARIES_SECONDS = (0, 60, 600, 3600, 21600, 86400)
LAG_BANDS = ('negative', '0_to_60s', '1_to_10m', '10_to_60m', '1_to_6h',
             '6_to_24h', '24h_or_more')
# Sources that cannot start resolving get an hourly recovery probe at the
# existing failure counter ceiling. Existing continuations keep normal backoff.
UNSTARTED_RESOLUTION_RETRY_SECONDS = 3600
UNSTARTED_RESOLUTION_FAILURES = frozenset(('gaierror', 'labeler endpoint unresolved'))
_UNSET = object()
UTC = dt.timezone.utc
EPOCH = dt.datetime(1970,1,1,tzinfo=UTC)
TIMED = {'alerts':'ts', 'labeler_evidence':'ts', 'labeler_probe_history':'ts',
         'derived_receipts':'ts', 'ingest_outcomes':'ts', 'discovery_events':'discovered_at',
         'posted_findings':'posted_at', 'quarantined_events':'last_quarantined_at'}
DERIVED = {'derived_label_fp','derived_labeler_lag_7d','derived_labeler_reversal_7d',
           'derived_labeler_boundary_load_7d','derived_val_dist_day','derived_labeler_entropy_7d',
           'derived_author_day','derived_author_labeler_day','boundary_edges','boundary_targets'}
CONTROL = {'meta','label_events','labelers','provider_registry','sqlite_sequence','q_segments',
           'q_pending','q_transition','q_archive','q_hot_keys','custody_archives','q_recent_seen',
           'q_recent_transition','q_recent_protected','q_recent_counts','q_recent_gaps','q_recent_sources',
           'q_recent_survey_outbox'}

LIMITS={'meta':4096,'provider_registry':10000,'labelers':100000,
        'q_recent_seen':100000000,'q_hot_keys':100000000,'custody_archives':32,
        'q_segments':33,'q_recent_protected':32,'q_recent_gaps':128,'q_recent_sources':2048}
LIMITS.update({name:10000000 for name in TIMED.keys() | DERIVED})


def clock(value):
    # The observation clock must be written in UTC itself (Z or +00:00), not merely convertible to it.
    parsed = parse_utc(value) if isinstance(value, str) and re.search(r'(Z|z|[+-]00:00)$', value.strip()) else None
    if parsed is None:
        raise ValueError('explicit UTC observation clock required')
    return parsed.astimezone(UTC)


def iso(value):
    return value.isoformat(timespec='microseconds').replace('+00:00', 'Z')


def _source_ready_at(next_due,last_request):
    backoff=clock(next_due) if next_due else EPOCH
    spacing=clock(last_request)+dt.timedelta(seconds=SOURCE_MIN_INTERVAL) if last_request else EPOCH
    return max(backoff,spacing)


PREDECESSOR_KEY = 'q:recent_predecessor'
PREDECESSOR_SCHEMA = 'labelwatch.predecessor.v1'
PREDECESSOR_FIELDS = {'schema', 'recorded', 'generation_id', 'started_at', 'observed_through', 'ended_on', 'end_reason', 'basis'}
PREDECESSOR_END_REASONS = ('store_lost', 'withdrawn', 'unknown', 'none')
# none: no record (stores without the key begun after the cutoff); undiscovered:
# init could not establish continuity; first_install: the operator declared that
# no previous epoch exists. none and undiscovered both mean continuity is unknown.
PREDECESSOR_BASES = ('predecessor_receipt', 'continuity_break', 'published_overview', 'first_install', 'undiscovered',
                     'none', 'legacy_default')
# Compatibility: stores initialised before predecessor records existed carry no
# PREDECESSOR_KEY. Every such store that started before this cutoff follows the
# one real earlier epoch, which was withdrawn and ended on 2026-10-06. A store
# without the key that started later (or was made outside recent_init) gets no
# predecessor claim: its previous epoch is reported as unknown.
LEGACY_PREDECESSOR_CUTOFF = '2026-10-15T00:00:00.000000Z'
LEGACY_PREDECESSOR = {'schema': PREDECESSOR_SCHEMA, 'recorded': True, 'generation_id': None, 'started_at': None,
                      'observed_through': None, 'ended_on': '2026-10-06', 'end_reason': 'withdrawn', 'basis': 'legacy_default'}
NO_PREDECESSOR = {'schema': PREDECESSOR_SCHEMA, 'recorded': False, 'generation_id': None, 'started_at': None,
                  'observed_through': None, 'ended_on': None, 'end_reason': 'unknown', 'basis': 'none'}
UNKNOWN_CONTINUITY = dict(NO_PREDECESSOR, basis='undiscovered')
FIRST_INSTALL = dict(NO_PREDECESSOR, end_reason='none', basis='first_install')


def predecessor_record(value):
    """Validate a predecessor record; returns it normalised or raises ValueError."""
    if not isinstance(value, dict) or set(value) != PREDECESSOR_FIELDS or value['schema'] != PREDECESSOR_SCHEMA:
        raise ValueError('predecessor record fields')
    if type(value['recorded']) is not bool or value['end_reason'] not in PREDECESSOR_END_REASONS \
            or value['basis'] not in PREDECESSOR_BASES:
        raise ValueError('predecessor record values')
    out = dict(value)
    if out['generation_id'] is not None:
        identity = uuid.UUID(str(out['generation_id']))
        if str(identity) != out['generation_id']: raise ValueError('predecessor generation id')
    for key in ('started_at', 'observed_through'):
        if out[key] is not None: out[key] = iso(clock(out[key]))
    if out['ended_on'] is not None: out['ended_on'] = dt.date.fromisoformat(out['ended_on']).isoformat()
    if out['started_at'] and out['observed_through'] and out['observed_through'] < out['started_at']:
        raise ValueError('predecessor observed_through precedes started_at')
    if not out['recorded'] and any(out[k] is not None for k in ('generation_id', 'started_at', 'observed_through', 'ended_on')):
        raise ValueError('unrecorded predecessor carries bounds')
    if (out['basis'] == 'first_install') != (out['end_reason'] == 'none') or (out['basis'] == 'first_install' and out['recorded']):
        raise ValueError('first install is the only predecessor without an end')
    return out


def micros(value):
    delta=clock(value)-EPOCH if isinstance(value,str) else value-EPOCH
    return (delta.days*86400+delta.seconds)*1000000+delta.microseconds


def from_micros(value):
    return iso(EPOCH+dt.timedelta(microseconds=value))


def day_number(owner):
    return (dt.date.fromisoformat(owner)-EPOCH.date()).days


def day_name(number):
    return (EPOCH.date()+dt.timedelta(days=number)).isoformat()


class RecentStore(Store):
    def __init__(self, *args, **kwargs):
        super().__init__(*args, **kwargs)
        self.survey_receipts = survey_enabled()

    @classmethod
    def create(cls, root, now, days=30, predecessor=None):
        """predecessor (labelwatch.predecessor.v1) is recorded when given; recent_init always gives one.

        A predecessor that ended by loss also records its interval inside the
        new window as an 'observed_then_lost' gap: the widest interval it could
        cover when its bounds are unknown, never a claim that it was quiet.
        """
        if days != 30: raise ValueError('only 30-day candidate admitted; 45 is unqualified')
        stamp = clock(now)
        if predecessor is not None:
            predecessor = predecessor_record(predecessor)
            if predecessor['started_at'] and clock(predecessor['started_at']) >= stamp:
                raise ValueError('predecessor started after this epoch')
        # Custody source-time floor remains separate from observation retention.
        store = super().create(root, period=stamp.date().isoformat(), floor='0001-01-01T00:00:00Z')
        (store.root/'archive').mkdir()
        with closing(connect(store.state)) as c:
            c.executescript('''
            CREATE TABLE q_recent_seen(event_id INTEGER PRIMARY KEY, owner_day INTEGER NOT NULL,
                observed_us INTEGER NOT NULL, target_did TEXT NOT NULL);
            CREATE INDEX recent_account_clock ON q_recent_seen(target_did,observed_us,event_id);
            CREATE INDEX recent_owner ON q_recent_seen(owner_day);
            CREATE TABLE q_recent_transition(singleton INTEGER PRIMARY KEY CHECK(singleton=1), body TEXT NOT NULL);
            CREATE TABLE q_recent_protected(owner TEXT PRIMARY KEY, dependency TEXT NOT NULL);
            CREATE TABLE q_recent_gaps(start TEXT NOT NULL,end TEXT NOT NULL,reason TEXT NOT NULL,
                PRIMARY KEY(start,end,reason));
            CREATE TABLE q_recent_counts(name TEXT PRIMARY KEY,n INTEGER NOT NULL,ceiling INTEGER NOT NULL);
            CREATE TABLE q_recent_sources(did TEXT PRIMARY KEY,endpoint TEXT,
                provider_cursor TEXT,last_page TEXT,last_observed TEXT,attempt_token TEXT,attempt_start TEXT,
                hot INTEGER NOT NULL DEFAULT 0 CHECK(hot IN (0,1,2)),next_due TEXT,
                failures INTEGER NOT NULL DEFAULT 0 CHECK(failures BETWEEN 0 AND 6),
                boot_phase TEXT NOT NULL DEFAULT 'unstarted' CHECK(boot_phase IN ('unstarted','probing','established','refused')),
                boot_probes INTEGER NOT NULL DEFAULT 0 CHECK(boot_probes BETWEEN 0 AND 72),
                boot_lo TEXT,boot_hi TEXT,boot_cursor TEXT,boot_started TEXT,boot_at TEXT,boot_reason TEXT,
                pre_epoch_skipped INTEGER NOT NULL DEFAULT 0 CHECK(pre_epoch_skipped>=0),
                undated_skipped INTEGER NOT NULL DEFAULT 0 CHECK(undated_skipped>=0),
                unavailable_since TEXT,last_failure_at TEXT,last_failure_reason TEXT CHECK(length(last_failure_reason)<=160),
                late_skipped INTEGER NOT NULL DEFAULT 0 CHECK(late_skipped>=0),
                accepted_rows INTEGER NOT NULL DEFAULT 0 CHECK(accepted_rows>=0),
                history_streak INTEGER NOT NULL DEFAULT 0 CHECK(history_streak BETWEEN 0 AND 16),
                cursor_order_unverified INTEGER NOT NULL DEFAULT 0 CHECK(cursor_order_unverified IN (0,1)),
                cursor_order_evidence TEXT CHECK(length(cursor_order_evidence)<=1024),
                provider_rejects INTEGER NOT NULL DEFAULT 0 CHECK(provider_rejects BETWEEN 0 AND 6),
                endpoint_resolved_at TEXT,
                future_skipped INTEGER NOT NULL DEFAULT 0 CHECK(future_skipped>=0),
                boot_confirm TEXT,rearm_at TEXT,rearms INTEGER NOT NULL DEFAULT 0 CHECK(rearms BETWEEN 0 AND 3),
                origin TEXT NOT NULL DEFAULT 'seeded' CHECK(origin IN ('seeded','discovered')),last_request TEXT);
            ''')
            for key, value in {'version':'8','days':'30','start':iso(stamp.replace(hour=0,minute=0,second=0,microsecond=0)-dt.timedelta(days=29)),
                               'end':iso(stamp),'generation':'0','clock':iso(stamp),'events':'0'}.items():
                db.set_meta(c, 'q:recent_'+key, value)
            db.set_meta(c,'q:recent_start',iso(stamp-dt.timedelta(days=30)))
            db.set_meta(c,'q:recent_acquisition_start',iso(stamp))
            db.set_meta(c,'q:recent_acquisition',json.dumps({'schema':'labelwatch.acquisition.v1',
                'generation_id':str(uuid.uuid4()),'started_at':iso(stamp),'basis':'local_acceptance_clock'},sort_keys=True))
            db.set_meta(c,'q:recent_gap_overflow','0')
            for table,ceiling in LIMITS.items():
                count=c.execute(f'SELECT COUNT(*) FROM "{table}"').fetchone()[0]
                c.execute('INSERT INTO q_recent_counts VALUES(?,?,?)',(table,count,ceiling))
                c.executescript(f'''CREATE TRIGGER recent_count_added_{table} AFTER INSERT ON "{table}" BEGIN
                    SELECT CASE WHEN (SELECT n>=ceiling FROM q_recent_counts WHERE name='{table}') THEN RAISE(ABORT,'recent row ceiling') END;
                    UPDATE q_recent_counts SET n=n+1 WHERE name='{table}'; END;
                CREATE TRIGGER recent_count_deleted_{table} AFTER DELETE ON "{table}" BEGIN
                    UPDATE q_recent_counts SET n=n-1 WHERE name='{table}'; END;''')
            if predecessor is not None:
                db.set_meta(c, PREDECESSOR_KEY, json.dumps(predecessor, sort_keys=True))
                if predecessor['end_reason'] == 'store_lost':
                    lo = predecessor['started_at'] or db.get_meta(c, 'q:recent_start')
                    # A published overview is a snapshot: its epoch may have kept
                    # observing until the loss, so the interval runs to this start.
                    through = None if predecessor['basis'] == 'published_overview' else predecessor['observed_through']
                    hi = min(through or iso(stamp), iso(stamp))
                    if lo < hi: store._record_gap(c, lo, hi, 'observed_then_lost')
            c.commit()
        return cls(root)

    def predecessor(self, c=None):
        """The recorded previous epoch, the documented legacy default, or 'not recorded'."""
        own = c is None
        if own: c = connect(self.state, readonly=True)
        try:
            raw = db.get_meta(c, PREDECESSOR_KEY)
            if raw is not None: return predecessor_record(json.loads(raw))
            started = self.acquisition(c)['started_at']
            return dict(LEGACY_PREDECESSOR if started < LEGACY_PREDECESSOR_CUTOFF else NO_PREDECESSOR)
        finally:
            if own: c.close()

    def require(self, c):
        present = {r[1] for r in c.execute('PRAGMA table_info(q_recent_sources)')}
        if db.get_meta(c,'q:recent_version') != '8' or not (SOURCE_COLUMNS | SOURCE_SCHEMA_COLUMNS) <= present:
            raise RuntimeError('recent schema v8 required; no implicit conversion; old evidence preserved')
        self.acquisition(c)

    @staticmethod
    def acquisition(c):
        """Creation identity is independent of advancing retention generations.

        No migration fallback: missing metadata never manufactures a start time.
        This identifies local acceptance, not historical source completeness.
        """
        try:
            value=json.loads(db.get_meta(c,'q:recent_acquisition') or 'null')
            if not isinstance(value,dict) or set(value)!={'schema','generation_id','started_at','basis'}:
                raise ValueError('acquisition fields')
            if value['schema']!='labelwatch.acquisition.v1' or value['basis']!='local_acceptance_clock':
                raise ValueError('acquisition schema or basis')
            identity=uuid.UUID(value['generation_id'])
            if identity.version!=4 or str(identity)!=value['generation_id']:raise ValueError('acquisition identity')
            started=clock(value['started_at'])
            if iso(started)!=value['started_at'] or value['started_at']!=db.get_meta(c,'q:recent_acquisition_start'):
                raise ValueError('acquisition start binding')
            if started>clock(db.get_meta(c,'q:recent_end')) or started>clock(db.get_meta(c,'q:recent_clock')):
                raise ValueError('acquisition frontier ordering')
            return value
        except (ValueError,TypeError,AttributeError,KeyError) as exc:
            raise RuntimeError('trusted acquisition metadata unavailable') from exc

    def recover(self, c, death=None):
        self.require(c)
        if c.execute('SELECT 1 FROM q_recent_transition').fetchone():
            raise RuntimeError('recent maintenance recovery required before reads or writes')
        return super().recover(c, death)

    def policies(self, c):
        tables={r[0] for r in c.execute("SELECT name FROM sqlite_master WHERE type='table'")}
        unknown=tables-set(TIMED)-DERIVED-CONTROL
        if unknown: raise RuntimeError('unclassified global tables: '+','.join(sorted(unknown)))
        return {name: ('observation-window' if name=='q_recent_seen' else
                       'time-expiry' if name in TIMED else 'invalidate-on-maintenance' if name in DERIVED
                       else 'bounded-control-or-owner') for name in sorted(tables)}

    def caps(self,c,scan=True):
        self.policies(c)
        # Finite fail-closed limits; workload viability must be measured separately.
        for table,n,maximum in c.execute('SELECT name,n,ceiling FROM q_recent_counts'):
            if n<0 or n>maximum: raise RuntimeError('recent state row ceiling: '+table)
            if scan and c.execute(f'SELECT COUNT(*) FROM "{table}"').fetchone()[0]!=n:
                raise RuntimeError('recent counter correspondence: '+table)
        if c.execute('SELECT 1 FROM meta WHERE length(value)>65536 LIMIT 1').fetchone():
            raise RuntimeError('recent control value ceiling')

    @staticmethod
    def validate_rows(rows):
        if len(rows)>10000: raise RuntimeError('bounded ingest page exceeded')
        if any(any(isinstance(value,str) and len(value.encode())>16384 for value in row) for row in rows):
            raise RuntimeError('recent event field byte ceiling')
        sizes=[len(json.dumps(row,ensure_ascii=False).encode()) for row in rows]
        if any(n>65536 for n in sizes) or sum(sizes)>16*1024**2:raise RuntimeError('recent event/batch byte ceiling')

    def _stage_observations(self,c,rows,stamp,death=None):
        if stamp<clock(db.get_meta(c,'q:recent_clock')):raise RuntimeError('observation clock regression')
        end=iso(stamp+dt.timedelta(microseconds=1))
        owner=db.get_meta(c,'q:active')
        if owner!=stamp.date().isoformat():raise RuntimeError('rotate daily observation owner before ingestion')
        accepted,duplicates=custody.stage(c,rows,owner,death)
        count=int(db.get_meta(c,'q:recent_events'))+len(accepted)
        if count>100000000:raise RuntimeError('recent observation cardinality ceiling')
        evidence=set()
        for event_id,row in accepted:
            c.execute('INSERT INTO q_pending VALUES (?,?)',(event_id,owner))
            target=row[2][5:].split('/')[0] if row[2].startswith('at://') else row[2]
            c.execute('INSERT INTO q_recent_seen VALUES (?,?,?,?)',(event_id,day_number(owner),micros(stamp),target))
            db.upsert_labeler(c,row[0],iso(stamp));ingest._track_observed_src(c,row[1] or row[0],iso(stamp),evidence)
        db.set_meta(c,'q:recent_clock',iso(stamp));db.set_meta(c,'q:recent_end',end)
        db.set_meta(c,'q:recent_events',str(count))
        return accepted,duplicates

    def ingest(self, rows, source, cursor, observed_at, death=None, injected=None):
        stamp=clock(observed_at)
        self.validate_rows(rows)
        if len(source)>1024 or len(str(cursor))>4096: raise RuntimeError('source continuation size ceiling')
        self.check_local(injected)
        with lock(self.root):
            c=connect(self.state)
            try:
                self.recover(c)
                if stamp<clock(db.get_meta(c,'q:recent_clock')): raise RuntimeError('observation clock regression')
                owner=db.get_meta(c,'q:active')
                if owner!=stamp.date().isoformat(): raise RuntimeError('rotate daily observation owner before ingestion')
                continuation='q:recent_source:'+hashlib.sha256(source.encode()).hexdigest()
                batch=hashlib.sha256(json.dumps(rows,sort_keys=True,separators=(',',':')).encode()).hexdigest()
                previous=db.get_meta(c,continuation)
                if db.get_cursor(c,source)==cursor and previous:
                    saved=json.loads(previous)
                    if saved['batch']!=batch:raise RuntimeError('opaque continuation reused with different batch')
                    return {'inserted':0,'accepted_ids':[],'duplicate_ids':[],'cursor':cursor,'replayed_page':True}
                c.execute('BEGIN IMMEDIATE')
                accepted,duplicates=self._stage_observations(c,rows,stamp,death)
                db.set_meta(c,continuation,json.dumps({'batch':batch,'count':len(rows)}))
                self.caps(c,scan=False)
                if death: death('before_recent_ingest_commit')
                db.set_cursor(c,source,cursor)
                if death: death('after_recent_ingest_commit')
                self.flush(c)
                return {'inserted':len(accepted),'accepted_ids':[x[0] for x in accepted], 'duplicate_ids':duplicates,'cursor':cursor}
            finally:c.close()

    def check_local(self, injected=None):
        """Ingest admission: only the filesystem reserve/page ceiling can refuse.

        WAL pressure is handled, never refused (public readers must not stop
        collection): see wal_gate. Over-budget backlog is disclosed in
        q:recent_wal_pinned and left to maintenance's exclusive TRUNCATE.
        """
        self.check_capacity(injected)
        self.wal_gate()

    def wal_state(self,c):
        """(busy, wal_bytes, backlog_bytes) after a PASSIVE checkpoint.

        wal_bytes is the WAL in use (frames since its last reset); backlog is the
        part readers still pin (not yet checkpointed). A large file whose frames
        are all checkpointed is reused, not growth.
        """
        busy,log,done=c.execute('PRAGMA wal_checkpoint(PASSIVE)').fetchone()
        frame=c.execute('PRAGMA page_size').fetchone()[0]+24
        log,done=max(log,0),max(done,0)
        return busy,log*frame,(log-done)*frame

    def wal_gate(self,wait=None):
        """Writer preference, bounded: never waits on readers longer than `wait`.

        Above half the budget the writer raises the checkpoint flag (new
        reader.lock holders pause up to CHECKPOINT_READER_WAIT), takes reader.lock
        exclusively for at most `wait` seconds (in-flight reads drain) and runs a
        TRUNCATE checkpoint; if readers do not drain in time it proceeds with the
        PASSIVE result. Returns the measured figures.
        """
        import time as _time
        wait=storage.CHECKPOINT_READER_WAIT if wait is None else wait
        with closing(connect(self.state)) as c:
            budget=int(db.get_meta(c,'q:wal_budget_bytes') or '268435456')
            busy,used,backlog=self.wal_state(c)
            before={'wal_bytes':used,'backlog_bytes':backlog}
            gated=None
            retry=getattr(self,'_wal_gate_retry',0.0)
            # The backoff only applies while frames are still pinned: with nothing
            # pinned a TRUNCATE needs no reader to let go.
            if used>budget//2 and (backlog==0 or _time.monotonic()>=retry):
                flag=self.root/storage.CHECKPOINT_FLAG
                flag.touch();t0=_time.monotonic()
                try:
                    with lock(self.root,'reader.lock',timeout=wait):
                        # Lease-free readers are not fenced by reader.lock: do not
                        # let the busy handler wait on them beyond a short bound.
                        c.execute('PRAGMA busy_timeout=250')
                        busy,_,_=c.execute('PRAGMA wal_checkpoint(TRUNCATE)').fetchone()
                    gated='truncate' if busy==0 else 'truncate_busy'
                except TimeoutError:
                    gated='readers_did_not_drain'
                finally:
                    try:flag.unlink()
                    except FileNotFoundError:pass
                # A failed gate is not retried for WAL_GATE_BACKOFF seconds, so a
                # pathological reader costs ingest one bounded wait per interval.
                self._wal_gate_retry=0.0 if gated=='truncate' else _time.monotonic()+WAL_GATE_BACKOFF
                busy,used,backlog=self.wal_state(c)
                gated={'result':gated,'seconds':round(_time.monotonic()-t0,3)}
            try:size=Path(str(self.state)+'-wal').stat().st_size
            except FileNotFoundError:size=0
            # Only a growing, un-checkpointed backlog counts; a large but fully
            # checkpointed WAL file is reused (and truncated at the next reset).
            pinned=backlog>budget
            previous=db.get_meta(c,'q:recent_wal_pinned')
            if pinned or previous:
                with lock(self.root):
                    if pinned:
                        stamp=dt.datetime.now(UTC);now=iso(stamp)
                        since=json.loads(previous)['since'] if previous else now
                        db.set_meta(c,'q:recent_wal_pinned',json.dumps({'since':since,'last':now,'backlog_bytes':backlog,
                                                                        'wal_file_bytes':size,'budget_bytes':budget},sort_keys=True))
                        # One store-level maintenance interval per pinned episode
                        # (same-reason intervals merge); pages are still accepted.
                        self._record_gap(c,since,iso(max(stamp,clock(since)+dt.timedelta(microseconds=1))),'maintenance')
                    else:c.execute("DELETE FROM meta WHERE key='q:recent_wal_pinned'")
                    c.commit()
            figures={'wal_bytes':used,'backlog_bytes':backlog,'wal_file_bytes':size,'budget_bytes':budget,
                     'pinned':pinned,'gate':gated,'before':before}
            self._trace_wal(figures)
            return figures

    @staticmethod
    def _trace_wal(figures):
        """Qualification-only: LABELWATCH_WAL_TRACE=<file> keeps running maxima (no effect otherwise)."""
        import os
        path=os.environ.get('LABELWATCH_WAL_TRACE')
        if not path:return
        p=Path(path)
        try:trace=json.loads(p.read_text())
        except (FileNotFoundError,ValueError):trace={'checks':0,'gates':{},'max':{}}
        trace['checks']+=1
        for key in ('wal_bytes','backlog_bytes','wal_file_bytes'):
            trace['max'][key]=max(trace['max'].get(key,0),figures[key])
        for key in ('wal_bytes','backlog_bytes'):
            trace['max']['before_'+key]=max(trace['max'].get('before_'+key,0),figures['before'][key])
        if figures['gate']:
            name=figures['gate']['result'];trace['gates'][name]=trace['gates'].get(name,0)+1
            trace['max']['gate_seconds']=max(trace['max'].get('gate_seconds',0),figures['gate']['seconds'])
        trace['pinned_checks']=trace.get('pinned_checks',0)+int(figures['pinned'])
        trace['budget_bytes']=figures['budget_bytes']
        tmp=p.with_name(p.name+'.tmp');tmp.write_text(json.dumps(trace,sort_keys=True));tmp.replace(p)

    def remember_sources(self,rows,limit=2048,request_cursor=_UNSET,next_cursor=_UNSET):
        discovery=request_cursor is not _UNSET or next_cursor is not _UNSET
        if discovery:
            for value in (request_cursor,next_cursor):
                if value is not None and (not isinstance(value,str) or len(value.encode())>4096):raise ValueError("discovery cursor bound")
        if not 0<limit<=2048 or len(rows)>limit:raise RuntimeError('source enrollment ceiling')
        with lock(self.root):
            c=connect(self.state)
            try:
                self.recover(c);c.execute('BEGIN IMMEDIATE')
                if discovery and db.get_meta(c,'q:recent_discovery_cursor')!=request_cursor:raise RuntimeError('discovery continuation changed')
                for row in rows:
                    did,endpoint=row['did'],row.get('endpoint')
                    if not isinstance(did,str) or not did.startswith('did:') or len(did.encode())>1024:raise ValueError('invalid source DID')
                    if endpoint is not None and (not isinstance(endpoint,str) or len(endpoint.encode())>2048 or not endpoint.startswith('https://')):raise ValueError('invalid source endpoint')
                    old=c.execute('SELECT endpoint FROM q_recent_sources WHERE did=?',(did,)).fetchone()
                    if old and old[0] and endpoint and old[0]!=endpoint:raise RuntimeError('source endpoint change requires explicit cursor reset')
                    # origin is fixed at first enrollment: discovery pages are 'discovered',
                    # explicit enrollment (init seed, operator roster) is 'seeded'.
                    c.execute('INSERT INTO q_recent_sources(did,endpoint,origin) VALUES (?,?,?) ON CONFLICT(did) DO UPDATE SET endpoint=COALESCE(q_recent_sources.endpoint,excluded.endpoint)',
                              (did,endpoint,'discovered' if discovery else 'seeded'))
                if c.execute('SELECT COUNT(*) FROM q_recent_sources').fetchone()[0]>limit:raise RuntimeError('source enrollment ceiling; no discovered source dropped')
                if discovery:
                    if next_cursor is None:c.execute("DELETE FROM meta WHERE key='q:recent_discovery_cursor'")
                    else:db.set_meta(c,'q:recent_discovery_cursor',next_cursor)
                self.caps(c,scan=False);c.commit()
            finally:c.close()

    def collector_discovery_cursor(self):
        with closing(connect(self.state,readonly=True)) as c:
            self.require(c)
            return db.get_meta(c,'q:recent_discovery_cursor')

    def collector_discovery_status(self):
        """One replaceable discovery record; absent on older stores is unknown."""
        with closing(connect(self.state,readonly=True)) as c:
            self.require(c)
            return json.loads(db.get_meta(c,'q:recent_discovery_status') or 'null')

    def record_discovery_outcome(self,outcome,observed_at):
        """Discovery failure never means enrolled-source observations were lost."""
        stamp=iso(clock(observed_at))
        status=outcome.get('status');reason=outcome.get('reason')
        if status not in ('accepted','refused'):raise ValueError('discovery status')
        if reason is not None and (not isinstance(reason,str) or len(reason.encode())>160):raise ValueError('discovery reason bound')
        if status=='accepted' and type(outcome.get('terminal')) is not bool:raise ValueError('discovery terminal flag')
        with lock(self.root):
            c=connect(self.state)
            try:
                self.recover(c);c.execute('BEGIN IMMEDIATE')
                previous=json.loads(db.get_meta(c,'q:recent_discovery_status') or '{}')
                if stamp<previous.get('attempted_at',stamp):raise RuntimeError('discovery clock regression')
                record={'status':status,'attempted_at':stamp,'reason':reason if status=='refused' else None,
                        'terminal':outcome.get('terminal') if status=='accepted' else None,
                        'last_success_at':stamp if status=='accepted' else previous.get('last_success_at'),
                        'last_complete_at':stamp if status=='accepted' and outcome['terminal'] else previous.get('last_complete_at'),
                        'unavailable_since':(previous.get('unavailable_since') or stamp) if status=='refused' else None}
                encoded=json.dumps(record,sort_keys=True)
                if len(encoded.encode())>1024:raise ValueError('discovery record bound')
                db.set_meta(c,'q:recent_discovery_status',encoded)
                self.caps(c,scan=False);c.commit()
            finally:c.close()

    def begin_source_attempt(self,did,observed_at):
        stamp=iso(clock(observed_at));token=str(uuid.uuid4())
        with lock(self.root):
            c=connect(self.state)
            try:
                self.recover(c);c.execute('BEGIN IMMEDIATE')
                row=c.execute('SELECT attempt_token,attempt_start FROM q_recent_sources WHERE did=?',(did,)).fetchone()
                if row is None:raise RuntimeError('source is not enrolled')
                if stamp<db.get_meta(c,'q:recent_clock'):raise RuntimeError('observation clock regression')
                if row[0]:
                    if stamp<=row[1]:raise RuntimeError('pending attempt requires advancing recovery clock')
                    self._record_gap(c,row[1],stamp,'unknown')
                c.execute('UPDATE q_recent_sources SET attempt_token=?,attempt_start=?,last_request=? WHERE did=?',(token,stamp,stamp,did))
                self.caps(c,scan=False);c.commit();return token
            finally:c.close()

    def collector_sweep_attempts(self,observed_at,stale_seconds=60):
        """Disclose attempts lost with a killed process (older than the stop deadline).

        Process loss is store-wide: one merged 'unknown' gap from the oldest lost
        attempt start to now; the attempts are cleared so sources are claimable.
        """
        if not 0<stale_seconds<=3600:raise ValueError('stale attempt bound')
        stamp=clock(observed_at);cut=iso(stamp-dt.timedelta(seconds=stale_seconds))
        with lock(self.root):
            c=connect(self.state)
            try:
                self.recover(c);c.execute('BEGIN IMMEDIATE')
                lost=list(c.execute('SELECT did,attempt_start FROM q_recent_sources WHERE attempt_token IS NOT NULL AND attempt_start<? ORDER BY attempt_start LIMIT 2048',(cut,)))
                if lost:
                    self._record_gap(c,lost[0][1],iso(stamp),'unknown')
                    c.executemany('UPDATE q_recent_sources SET attempt_token=NULL,attempt_start=NULL WHERE did=?',[(r[0],) for r in lost])
                c.commit();return [{'did':r[0],'attempt_start':r[1]} for r in lost]
            finally:c.close()

    def finish_source_attempt(self,did,attempt_token,observed_at=None,failure=True,reason=None,rejected=None):
        """A single source's failure is per-source state, never a store-wide gap.

        unavailable_since keeps the first failed attempt start until a success.
        """
        if reason is not None and (not isinstance(reason,str) or len(reason)>160):raise ValueError('failure reason bound')
        if rejected is not None and (not isinstance(rejected,str) or len(rejected)>32):raise ValueError('rejection bound')
        with lock(self.root):
            c=connect(self.state)
            try:
                self.recover(c);c.execute('BEGIN IMMEDIATE')
                row=c.execute('SELECT attempt_token,attempt_start,failures,boot_phase,provider_cursor,last_failure_reason '
                              'FROM q_recent_sources WHERE did=?',(did,)).fetchone()
                if row is None or not attempt_token or row[0]!=attempt_token:raise RuntimeError('source attempt changed')
                stamp=clock(observed_at or max(row[1],db.get_meta(c,'q:recent_clock')))
                if iso(stamp)<row[1]:raise RuntimeError('attempt clock regression')
                failures=min(SCHEDULER_POLICY['failure_counter_max'],row[2]+1) if failure else 0
                delay=min(SCHEDULER_POLICY['failure_max_seconds'],SCHEDULER_POLICY['failure_base_seconds']*2**(failures-1)) if failure else SCHEDULER_POLICY['quiet_seconds']
                if (failure and failures == SCHEDULER_POLICY['failure_counter_max']
                        and row['boot_phase'] == 'unstarted' and row['provider_cursor'] is None
                        and reason in UNSTARTED_RESOLUTION_FAILURES
                        and row['last_failure_reason'] in UNSTARTED_RESOLUTION_FAILURES):
                    delay = UNSTARTED_RESOLUTION_RETRY_SECONDS
                due=iso(stamp+dt.timedelta(seconds=delay))
                c.execute('UPDATE q_recent_sources SET attempt_token=NULL,attempt_start=NULL,hot=0,next_due=?,failures=? WHERE did=?',(due,failures,did))
                if failure:
                    c.execute('UPDATE q_recent_sources SET unavailable_since=COALESCE(unavailable_since,?),last_failure_at=?,last_failure_reason=? WHERE did=?',
                              (row[1],iso(stamp),reason or 'unspecified',did))
                    # Deterministic provider rejections are count-bounded (structural refusal);
                    # transient failures keep the backoff and reset the count.
                    rejects=c.execute('SELECT provider_rejects FROM q_recent_sources WHERE did=?',(did,)).fetchone()[0]
                    rejects=min(BOOTSTRAP_POLICY['reject_attempts'],rejects+1) if rejected else 0
                    c.execute('UPDATE q_recent_sources SET provider_rejects=? WHERE did=?',(rejects,did))
                    if rejected and rejects>=BOOTSTRAP_POLICY['reject_attempts']:
                        # Counted once, as refused (not also unavailable). Bounded re-arm:
                        # one retry after 24 h, at most 3 times, then refused_final.
                        rearms=c.execute('SELECT rearms FROM q_recent_sources WHERE did=?',(did,)).fetchone()[0]
                        final=rearms>=BOOTSTRAP_POLICY['rearms']
                        rearm=None if final else iso(stamp+dt.timedelta(seconds=BOOTSTRAP_POLICY['rearm_seconds']))
                        reason=('bootstrap_refused_final:' if final else 'bootstrap_refused:')+'provider_rejects:'+rejected
                        c.execute("UPDATE q_recent_sources SET boot_phase='refused',boot_reason=?,unavailable_since=NULL,rearm_at=? WHERE did=?",(reason,rearm,did))
                    self._survey_receipt(c, 'failure', iso(stamp), source=did)
                c.commit()
            finally:c.close()

    def collector_sources(self,limit):
        if not 0<limit<=2049:raise ValueError('source listing bound')
        c=connect(self.state,readonly=True)
        try:
            self.require(c)
            return [dict(r) for r in c.execute('SELECT did,endpoint FROM q_recent_sources ORDER BY did LIMIT ?',(limit,))]
        finally:c.close()

    def collector_next_due(self,*,exclude=()):
        """Earliest eligible request time outside this round's exclusions."""
        c=connect(self.state,readonly=True)
        try:
            self.require(c);best=None
            rows=c.execute("SELECT next_due,last_request FROM q_recent_sources WHERE boot_phase!='refused' "
                           "AND did NOT IN (SELECT value FROM json_each(?))",(json.dumps(list(exclude)),))
            for next_due,last in rows:
                due=_source_ready_at(next_due,last)
                best=due if best is None or due<best else best
            return None if best is None else iso(best)
        finally:c.close()

    def collector_retry_pressure(self,observed_at):
        stamp=clock(observed_at)
        with closing(connect(self.state,readonly=True)) as c:
            self.require(c)
            rows=c.execute("SELECT next_due,last_request FROM q_recent_sources WHERE boot_phase!='refused' AND "
                           +RETRY_SOURCE)
            count,oldest=0,None
            for next_due,last_request in rows:
                ready=_source_ready_at(next_due,last_request)
                if ready<=stamp:
                    count+=1
                    if next_due and (oldest is None or ready<oldest):
                        oldest=ready
            return {'sources':count,'oldest_lateness_seconds':
                    round((stamp-oldest).total_seconds(),3) if oldest is not None else None}

    def collector_source_status(self,limit):
        """Per-source bootstrap disclosure rows for the product (bounded listing)."""
        if not 0<limit<=2048:raise ValueError('source listing bound')
        c=connect(self.state,readonly=True)
        try:
            self.require(c)
            return [dict(r) for r in c.execute('''SELECT did,boot_phase AS bootstrap,boot_probes AS bootstrap_probes,
                boot_started AS bootstrap_started_at,boot_at AS bootstrap_established_at,boot_cursor AS bootstrap_cursor,boot_reason AS bootstrap_reason,
                pre_epoch_skipped,undated_skipped,provider_cursor IS NOT NULL AS positioned,
                unavailable_since,last_failure_at,last_failure_reason,failures,
                late_skipped,accepted_rows,cursor_order_unverified,cursor_order_evidence,provider_rejects,
                undated_skipped>0 AND accepted_rows=0 AS undated_only,endpoint_resolved_at,
                future_skipped,boot_at AS established_at,rearm_at,rearms,origin,last_request,attempt_start,last_observed
                FROM q_recent_sources ORDER BY did LIMIT ?''',(limit,))]
        finally:c.close()

    def collector_admission(self,observed_at):
        """None when ingestion at observed_at is admitted; else a store-wide reason."""
        stamp=clock(observed_at)
        with closing(connect(self.state,readonly=True)) as c:
            self.require(c)
            if c.execute('SELECT 1 FROM q_recent_transition').fetchone():return 'recent maintenance recovery required'
            if db.get_meta(c,'q:active')!=stamp.date().isoformat():return 'rotate daily observation owner before ingestion'
            return None

    def collector_epoch(self):
        """Acquisition start: the epoch floor for source-authored rows (minus the late allowance)."""
        with closing(connect(self.state,readonly=True)) as c:
            self.require(c);return self.acquisition(c)['started_at']

    def collector_source_state(self,did):
        c=connect(self.state,readonly=True)
        try:
            self.require(c)
            row=c.execute('SELECT provider_cursor,boot_phase,boot_probes,boot_lo,boot_hi,endpoint_resolved_at,boot_confirm FROM q_recent_sources WHERE did=?',(did,)).fetchone()
            if row is None:raise RuntimeError('source is not enrolled')
            return {'cursor':row[0],'phase':row[1],'probes':row[2],'lo':row[3],'hi':row[4],'endpoint_resolved_at':row[5],'confirm':row[6]}
        finally:c.close()

    def collector_resolved_endpoint(self,did,endpoint,resolved_at):
        """Persist a transport-resolved endpoint (1 GET per request afterwards).

        A configured endpoint (never resolved here) is not replaced. A changed
        resolved endpoint is a different provider namespace: the source restarts
        bootstrap from that provider's head (never continues an old cursor).
        """
        if not isinstance(endpoint,str) or len(endpoint.encode())>2048 or not endpoint.startswith('https://'):raise ValueError('invalid source endpoint')
        stamp=iso(clock(resolved_at))
        with lock(self.root):
            c=connect(self.state)
            try:
                self.recover(c);c.execute('BEGIN IMMEDIATE')
                row=c.execute('SELECT endpoint,endpoint_resolved_at FROM q_recent_sources WHERE did=?',(did,)).fetchone()
                if row is None:raise RuntimeError('source is not enrolled')
                if row[0] is not None and row[1] is None:c.rollback();return {'changed':False,'configured':True}
                changed=row[0] is not None and row[0]!=endpoint
                c.execute('UPDATE q_recent_sources SET endpoint=?,endpoint_resolved_at=? WHERE did=?',(endpoint,stamp,did))
                if changed:
                    c.execute("""UPDATE q_recent_sources SET provider_cursor=NULL,last_page=NULL,boot_phase='unstarted',boot_probes=0,
                        boot_lo=NULL,boot_hi=NULL,boot_cursor=NULL,boot_at=NULL,boot_reason=NULL,history_streak=0,boot_confirm=NULL,
                        last_failure_reason='endpoint_changed' WHERE did=? AND boot_phase!='refused'""",(did,))
                    self._survey_receipt(c, 'endpoint_reset', stamp, source=did)
                c.commit();return {'changed':changed}
            finally:c.close()

    def collector_bootstrap_summary(self):
        """Per-source acquisition disclosure; established is not completeness."""
        c=connect(self.state,readonly=True)
        try:
            self.require(c)
            phases={phase:0 for phase in BOOTSTRAP_PHASES}
            for phase,n in c.execute('SELECT boot_phase,COUNT(*) FROM q_recent_sources GROUP BY boot_phase'):phases[phase]=n
            # A positioned source predating this bootstrap is collected forward as before.
            positioned=c.execute("SELECT COUNT(*) FROM q_recent_sources WHERE boot_phase IN ('unstarted','probing') AND provider_cursor IS NOT NULL").fetchone()[0]
            skipped=c.execute('SELECT COALESCE(SUM(pre_epoch_skipped),0),COALESCE(SUM(undated_skipped),0),COALESCE(SUM(late_skipped),0),COALESCE(SUM(future_skipped),0) FROM q_recent_sources').fetchone()
            established_at=c.execute("SELECT MIN(boot_at),MAX(boot_at) FROM q_recent_sources WHERE boot_phase='established'").fetchone()
            origins=dict(c.execute('SELECT origin,COUNT(*) FROM q_recent_sources GROUP BY origin').fetchall())
            pending=[{'did':r[0],'attempt_start':r[1]} for r in c.execute(
                'SELECT did,attempt_start FROM q_recent_sources WHERE attempt_token IS NOT NULL ORDER BY attempt_start LIMIT 2048')]
            unordered=[{'did':r[0],'evidence':json.loads(r[1]) if r[1] else None} for r in c.execute(
                'SELECT did,cursor_order_evidence FROM q_recent_sources WHERE cursor_order_unverified=1 ORDER BY did LIMIT 2048')]
            undated_only=[r[0] for r in c.execute('SELECT did FROM q_recent_sources WHERE undated_skipped>0 AND accepted_rows=0 ORDER BY did LIMIT 2048')]
            rejecting=[{'did':r[0],'provider_rejects':r[1]} for r in c.execute('SELECT did,provider_rejects FROM q_recent_sources WHERE provider_rejects>0 ORDER BY did LIMIT 2048')]
            refused=[{'did':r[0],'reason':r[1]} for r in c.execute("SELECT did,boot_reason FROM q_recent_sources WHERE boot_phase='refused' ORDER BY did LIMIT 2048")]
            unavailable=[{'did':r[0],'since':r[1],'last_failure_at':r[2],'reason':r[3]} for r in c.execute(
                'SELECT did,unavailable_since,last_failure_at,last_failure_reason FROM q_recent_sources WHERE unavailable_since IS NOT NULL ORDER BY did LIMIT 2048')]
            return {**phases,'positioned_without_bootstrap':positioned,'pre_epoch_skipped':skipped[0],
                    'undated_skipped':skipped[1],'refused_sources':refused,
                    'unavailable':len(unavailable),'unavailable_sources':unavailable,'late_skipped':skipped[2],
                    'cursor_order_unverified':len(unordered),'cursor_order_unverified_sources':unordered,
                    'undated_only':len(undated_only),'undated_only_sources':undated_only,
                    'provider_rejects':len(rejecting),'provider_rejects_sources':rejecting,'future_skipped':skipped[3],
                    # Per-source collection runs forward from its establishment, not from the epoch.
                    'established_at':{'earliest':established_at[0],'latest':established_at[1]},
                    'seeded':origins.get('seeded',0),'discovered':origins.get('discovered',0),
                    # Store-level: lease-free readers pin WAL frames over budget; ingest continues.
                    'wal_pinned':json.loads(db.get_meta(c,'q:recent_wal_pinned') or 'null'),
                    'pending_attempts':len(pending),'pending_attempts_sources':pending,
                    'coverage':'unknown' if phases['unstarted']+phases['probing']+phases['refused']-positioned>0 or unavailable
                               or unordered or undated_only else 'established_sources_only'}
        finally:c.close()

    def bootstrap_step(self,did,attempt_token,observed_at,expect,phase,lo=None,hi=None,established=None,reason=None,finish=True,confirm=None,survey_encounter=None):
        """Persist one probe outcome before the next request (compare-and-set).

        established sets provider_cursor (None = provider beginning) and keeps
        the attempt open when finish=False so the probe page is accepted next.
        A refused source is excluded from claims: its coverage stays unknown.
        """
        if phase not in ('probing','established','refused'):raise ValueError('bootstrap phase')
        if confirm is not None and (not isinstance(confirm,str) or len(confirm.encode())>4096):raise ValueError('confirm cursor bound')
        for value in (lo,hi,established):
            if value is not None and (not isinstance(value,str) or not value.isdigit() or len(value)>16 or int(value)>BOOTSTRAP_POLICY['cursor_max']):
                raise ValueError('bootstrap cursor must be a bounded decimal')
        if reason is not None and (not isinstance(reason,str) or len(reason)>64):raise ValueError('bootstrap reason bound')
        stamp=iso(clock(observed_at))
        with lock(self.root):
            c=connect(self.state)
            try:
                self.recover(c);c.execute('BEGIN IMMEDIATE')
                row=c.execute('SELECT attempt_token,provider_cursor,boot_phase,boot_probes,boot_lo,boot_hi,boot_confirm FROM q_recent_sources WHERE did=?',(did,)).fetchone()
                if row is None:raise RuntimeError('source is not enrolled')
                if not attempt_token or row[0]!=attempt_token:raise RuntimeError('source attempt changed')
                if row[1] is not None:raise RuntimeError('positioned source is not bootstrapped')
                if (row[2],row[3],row[4],row[5],row[6])!=(expect['phase'],expect['probes'],expect['lo'],expect['hi'],expect.get('confirm')):raise RuntimeError('bootstrap state changed')
                if row[2] not in ('unstarted','probing'):raise RuntimeError('bootstrap already decided')
                probes=row[3]+1
                if probes>BOOTSTRAP_POLICY['total_probes']:raise RuntimeError('bootstrap probe ceiling')
                if phase=='probing' and probes>=BOOTSTRAP_POLICY['total_probes']:
                    phase,reason='refused','probe_budget_exhausted'
                c.execute('UPDATE q_recent_sources SET boot_phase=?,boot_probes=?,boot_lo=?,boot_hi=?,boot_started=COALESCE(boot_started,?),unavailable_since=NULL,provider_rejects=0,history_streak=0,boot_confirm=? WHERE did=?',
                          (phase,probes,lo,hi,stamp,confirm if phase=='probing' else None,did))
                if phase=='established':
                    c.execute('UPDATE q_recent_sources SET provider_cursor=?,boot_cursor=?,boot_at=? WHERE did=?',(established,established,stamp,did))
                if phase=='refused':
                    c.execute('UPDATE q_recent_sources SET boot_reason=? WHERE did=?',('bootstrap_refused:'+(reason or 'unspecified'),did))
                if finish or phase!='established':
                    c.execute('UPDATE q_recent_sources SET attempt_token=NULL,attempt_start=NULL,hot=0,failures=0,next_due=? WHERE did=?',(stamp,did))
                if survey_encounter is not None:
                    self._survey_receipt(c, 'probe', survey_encounter, source=did)
                self.caps(c,scan=False);c.commit()
                return {'phase':phase,'probes':probes,'lo':lo,'hi':hi,'cursor':established if phase=='established' else None,
                        'reason':'bootstrap_refused:'+reason if phase=='refused' else None}
            finally:c.close()

    def collector_cursor(self,did):
        c=connect(self.state,readonly=True)
        try:
            self.require(c);row=c.execute('SELECT provider_cursor FROM q_recent_sources WHERE did=?',(did,)).fetchone()
            if row is None:raise RuntimeError('source is not enrolled')
            return row[0]
        finally:c.close()

    def collector_claim_fair_source(self,limit=2048,observed_at=None,probing=False,exclude=()):
        """Claim one work-conserving turn from the persisted acquisition cycle."""
        return self.collector_claim_source(limit, observed_at, probing, exclude, fair=True)

    def collector_claim_source(self,limit=2048,observed_at=None,probing=False,exclude=(),*,fair=False):
        """Claim the next due source. A fair claim treats probing as a preference."""
        exclude=sorted(set(exclude))
        if len(exclude)>limit or any(not isinstance(d,str) or len(d.encode())>1024 for d in exclude):raise ValueError('claim exclusion bound')
        if not 0<limit<=2048:raise ValueError('source claim bound')
        with lock(self.root):
            c=connect(self.state)
            try:
                self.recover(c);c.execute('BEGIN IMMEDIATE')
                if c.execute('SELECT COUNT(*) FROM q_recent_sources').fetchone()[0]>limit:raise RuntimeError('source enrollment ceiling')
                claim_time=clock(observed_at or db.get_meta(c,'q:recent_clock'))
                stamp=iso(claim_time)
                # Re-arm a bounded provider refusal without extending its budgets.
                c.execute("""UPDATE q_recent_sources SET rearms=rearms+1,rearm_at=NULL,boot_reason=NULL,
                    provider_rejects=?,next_due=?,boot_phase=CASE WHEN provider_cursor IS NOT NULL OR boot_at IS NOT NULL THEN 'established'
                    WHEN boot_lo IS NOT NULL THEN 'probing' ELSE 'unstarted' END
                    WHERE boot_phase='refused' AND rearm_at IS NOT NULL AND rearm_at<=?""",
                    (BOOTSTRAP_POLICY['reject_attempts']-1,stamp,stamp))
                spaced=iso(claim_time-dt.timedelta(seconds=SOURCE_MIN_INTERVAL))
                due=' AND (next_due IS NULL OR next_due<=?) AND (last_request IS NULL OR last_request<=?) AND did NOT IN (SELECT value FROM json_each(?))'
                args=(stamp,spaced,json.dumps(exclude))
                base="SELECT did,endpoint,next_due,last_request FROM q_recent_sources WHERE boot_phase!='refused'"+due

                def rotate(sql, key):
                    previous=db.get_meta(c,key) or ''
                    return (c.execute(sql+' AND did>? ORDER BY did LIMIT 1',(*args,previous)).fetchone()
                            or c.execute(sql+' ORDER BY did LIMIT 1',args).fetchone())

                def probe():
                    sql=base+" AND provider_cursor IS NULL"
                    key='q:recent_last_probe'
                    row=c.execute(sql+" AND boot_phase='probing' ORDER BY boot_probes DESC,did LIMIT 1",args).fetchone()
                    row=(row or rotate(sql+" AND boot_phase='unstarted' AND failures=0",key)
                         or rotate(sql+" AND boot_phase='unstarted' AND failures>0",key))
                    return (row,key,'bootstrap') if row is not None else None

                def reserved(lane):
                    key='q:recent_last_catchup'
                    if lane=='retry':
                        row=c.execute(base+' AND '+RETRY_SOURCE+' ORDER BY next_due,did LIMIT 1',args).fetchone()
                        return (row,None,lane) if row is not None else None
                    row=rotate(base+' AND failures=0 AND ('+CATCHUP_SOURCE+')',key)
                    return (row,key,lane) if row is not None else None

                def current():
                    streak=int(db.get_meta(c,'q:recent_hot_streak') or '0')
                    if not 0<=streak<=SCHEDULER_POLICY['hot_streak_max']:raise RuntimeError('scheduler streak bound')
                    def candidate(hot):
                        key='q:recent_last_hot' if hot else 'q:recent_last_cold'
                        sql=base+(' AND hot>0' if hot else ' AND hot=0')
                        if fair:
                            sql+=' AND NOT '+RETRY_SOURCE
                            if hot:
                                sql+=' AND NOT COALESCE(('+CATCHUP_SOURCE+'),0)'
                        row=rotate(sql+' AND failures=0',key) or rotate(sql+' AND failures>0',key)
                        return row,key
                    cold,cold_key=candidate(False)
                    hot,hot_key=candidate(True)
                    choose_hot=hot is not None and (streak<SCHEDULER_POLICY['hot_streak_max'] or cold is None)
                    row,key=(hot,hot_key) if choose_hot else (cold,cold_key)
                    if row is not None:
                        db.set_meta(c,'q:recent_hot_streak',str(min(streak+1,SCHEDULER_POLICY['hot_streak_max']) if choose_hot else 0))
                        return row,key,'current'
                    return None

                choice=None
                if fair:
                    turn=int(db.get_meta(c,'q:recent_fair_turn') or '0')
                    if not 0<=turn<FAIR_CYCLE:raise RuntimeError('scheduler turn bound')
                    if turn<2:
                        choice=reserved(('retry','catchup')[turn])
                    choice=(choice or (probe() if probing else None) or current()
                            or reserved('catchup') or reserved('retry'))
                else:
                    choice=probe() if probing else current()
                if choice is None:
                    c.commit()
                    return None
                row,key,lane=choice
                if key is not None:
                    db.set_meta(c,key,row['did'])
                item={'did':row['did'],'endpoint':row['endpoint']}
                if fair:
                    db.set_meta(c,'q:recent_fair_turn',str((turn+1)%FAIR_CYCLE))
                    schedule={'class':lane}
                    if lane=='retry' and row['next_due']:
                        ready=_source_ready_at(row['next_due'],row['last_request'])
                        schedule['retry_lateness_seconds']=round(max(0,(claim_time-ready).total_seconds()),3)
                    item['schedule']=schedule
                self.caps(c,scan=False);c.commit();return item
            finally:c.close()

    @staticmethod
    def _schedule_success(c,source,active,request_cursor,next_cursor,stamp,force_quiet=False):
        previous=c.execute('SELECT hot FROM q_recent_sources WHERE did=?',(source,)).fetchone()[0]
        progressing=bool(active) and next_cursor is not None and next_cursor!=request_cursor
        if force_quiet:hot=0
        elif progressing:hot=1
        elif active or previous==1:hot=2  # One bounded warm observation after activity.
        else:hot=0
        delay=0 if hot==1 else SCHEDULER_POLICY['warm_seconds'] if hot==2 else SCHEDULER_POLICY['quiet_seconds']
        due=iso(stamp+dt.timedelta(seconds=delay))
        c.execute('UPDATE q_recent_sources SET hot=?,next_due=?,failures=0 WHERE did=?',(hot,due,source))

    def _survey_receipt(self, c, kind, observed_at, *, source=None, coverage_candidate=True, **payload):
        if not self.survey_receipts:
            return
        c.execute("""CREATE TABLE IF NOT EXISTS q_recent_survey_outbox(
            seq INTEGER PRIMARY KEY, payload TEXT NOT NULL)""")
        lo, hi = c.execute('SELECT min(seq),max(seq) FROM q_recent_survey_outbox').fetchone()
        if lo is not None and hi-lo >= 8191:
            raise RuntimeError('survey_outbox_full')
        event = {'epoch': self.acquisition(c)['generation_id'], 'at': iso(clock(observed_at)),
                 'kind': kind, **payload}
        if source is not None:
            endpoint, phase, cursor, unordered = c.execute("""SELECT endpoint,boot_phase,provider_cursor,
                cursor_order_unverified FROM q_recent_sources WHERE did=?""", (source,)).fetchone()
            try:
                host = urlsplit(endpoint).hostname if endpoint else None
            except ValueError:
                host = None
            event.update(source=source, established=coverage_candidate and (phase == 'established' or cursor is not None)
                         and phase != 'refused' and not unordered,
                         provider=hashlib.sha256(host.rstrip('.').encode()).hexdigest() if host else None)
        encoded = json.dumps(event, separators=(',', ':'))
        if len(encoded.encode()) > 8192:
            raise ValueError('survey receipt exceeds byte ceiling')
        seq = int(db.get_meta(c, 'q:recent_survey_seq') or 0) + 1
        c.execute('INSERT INTO q_recent_survey_outbox VALUES (?,?)', (seq, encoded))
        db.set_meta(c, 'q:recent_survey_seq', str(seq))

    def accept_page(self, rows, *, source, request_cursor, next_cursor, observed_at, death=None,
                    attempt_token=None, skipped=None, history=False, order_evidence=None,
                    survey_encounter=None, survey_late=None, survey_digest=None):
        """Opaque provider continuation CAS; no manufactured upstream cursor.

        The last bounded page remembers its exact hashes after window expiry,
        so repeated terminal tails do not become newly observed historical data.
        This is not unbounded replay identity or proof of stream continuity.
        skipped={'pre_epoch':n,'undated':m} counts rows the collector refused to
        accept as source-dated before the epoch floor (or undatable); they are a
        disclosure, never observations and never a coverage gap. 'late' counts
        rows inside the epoch but older than acceptance minus the late allowance.
        history=True marks an advancing page with all rows filtered out.
        The history cap applies while establishing collection. After inserting
        observations, a source with a known continuation keeps polling forward.
        Overlap on a cursor-following page (rows already seen) marks the source
        cursor_order_unverified: rows are still accepted, continuity is not claimed.
        """
        skipped=dict(skipped or {})
        if set(skipped)-{'pre_epoch','undated','late','future'} or any(type(v) is not int or not 0<=v<=100 for v in skipped.values()):raise ValueError('skipped row accounting')
        pre_epoch,undated,late,future=(skipped.get(k,0) for k in ('pre_epoch','undated','late','future'))
        if len(rows)+pre_epoch+undated+late+future>100:raise RuntimeError('collector page ceiling')
        if order_evidence is not None and (not isinstance(order_evidence,dict) or len(json.dumps(order_evidence))>512):raise ValueError('order evidence bound')
        for value in (request_cursor,next_cursor):
            if value is not None and (not isinstance(value,str) or len(value.encode())>4096):raise ValueError('opaque cursor bound')
        self.validate_rows(rows);stamp=clock(observed_at);self.check_local()
        page={'request':request_cursor,'next':next_cursor,'hashes':[r[9] for r in rows],
              'payloads':[custody.payload_digest(r) for r in rows]}
        if pre_epoch or undated or late or future:page['skipped']=[pre_epoch,undated,late,future]
        with lock(self.root):
            c=connect(self.state)
            try:
                self.recover(c);c.execute('BEGIN IMMEDIATE')
                current=c.execute('SELECT provider_cursor,last_page,attempt_token,attempt_start,unavailable_since FROM q_recent_sources WHERE did=?',(source,)).fetchone()
                if current is None:raise RuntimeError('source is not enrolled')
                if current[2]!=attempt_token:raise RuntimeError('source attempt changed')
                if current[3] and iso(stamp)<current[3]:raise RuntimeError('attempt clock regression')
                previous=json.loads(current[1]) if current[1] else None
                metrics={}
                unavailable=clock(current[4]) if current[4] is not None else None
                if unavailable is not None and unavailable<=stamp:
                    metrics['recovery_latency_seconds']=round((stamp-unavailable).total_seconds(),3)
                previous_digest = previous.pop('survey_digest', None) if previous else None
                coverage_candidate = bool(rows) or not skipped
                if previous==page:
                    self._schedule_success(c,source,False,request_cursor,next_cursor,stamp,force_quiet=True)
                    c.execute('UPDATE q_recent_sources SET attempt_token=NULL,attempt_start=NULL,unavailable_since=NULL WHERE did=?',(source,))
                    if survey_encounter is not None:
                        self._survey_receipt(c, 'page', survey_encounter, source=source, inserted=0,
                                             coverage_candidate=coverage_candidate,
                                             late={} if survey_digest == previous_digest else survey_late or {})
                    if survey_digest != previous_digest:
                        saved = dict(page, survey_digest=survey_digest) if survey_digest else page
                        c.execute('UPDATE q_recent_sources SET last_page=? WHERE did=?',
                                  (json.dumps(saved, sort_keys=True), source))
                    if death:death('before_recent_ingest_commit')
                    c.commit()
                    if death:death('after_recent_ingest_commit')
                    return {'inserted':0,'cursor':current[0],'replayed_page':True,**metrics}
                if current[0]!=request_cursor:raise RuntimeError('provider continuation changed; page refused')
                # Guard the full payload digest as well as canonical source hash.
                # Within retained custody, normal identity lookup checks payload.
                tail=dict(zip(previous['hashes'],previous['payloads'])) if previous else {}
                for row in rows:
                    if row[9] in tail and tail[row[9]]!=custody.payload_digest(row):raise RuntimeError('retained terminal identity content conflict')
                fresh=[row for row in rows if row[9] not in tail]
                accepted,duplicates=self._stage_observations(c,fresh,stamp,death)
                position=next_cursor if next_cursor is not None else request_cursor
                self._schedule_success(c,source,bool(rows) or bool(pre_epoch+undated+late+future),request_cursor,next_cursor,stamp)
                saved = dict(page, survey_digest=survey_digest) if survey_digest else page
                c.execute('UPDATE q_recent_sources SET provider_cursor=?,last_page=?,last_observed=?,attempt_token=NULL,attempt_start=NULL,pre_epoch_skipped=pre_epoch_skipped+?,undated_skipped=undated_skipped+?,late_skipped=late_skipped+?,future_skipped=future_skipped+?,accepted_rows=accepted_rows+?,unavailable_since=NULL,provider_rejects=0,rearms=0 WHERE did=?',(position,json.dumps(saved,sort_keys=True),iso(stamp),pre_epoch,undated,late,future,len(accepted),source))
                followed=previous is not None and previous.get('next') is not None and previous['next']==request_cursor and previous['next']!=previous['request']
                overlap=len(rows)-len(fresh)+len(duplicates)
                evidence=None
                if followed and overlap:
                    evidence=json.dumps({'kind':'overlap','request':request_cursor,'previous_request':previous['request'],'overlap':overlap,'rows':len(rows),'at':iso(stamp)},sort_keys=True)
                elif order_evidence is not None:
                    evidence=json.dumps({**order_evidence,'at':iso(stamp)},sort_keys=True)
                if evidence:
                    c.execute('UPDATE q_recent_sources SET cursor_order_unverified=1,cursor_order_evidence=COALESCE(cursor_order_evidence,?) WHERE did=?',(evidence[:1024],source))
                previous_streak,probes,accepted_rows=c.execute('SELECT history_streak,boot_probes,accepted_rows FROM q_recent_sources WHERE did=?',(source,)).fetchone()
                # Authored-time filtering does not invalidate a known continuation.
                if rows or (request_cursor is not None and accepted_rows):
                    streak=0
                else:
                    streak=previous_streak+int(history)
                if streak>=BOOTSTRAP_POLICY['history_pages']:
                    # Premature head: re-probe from here (budget applies) or refuse.
                    numeric=isinstance(position,str) and position.isdigit() and len(position)<=16 and int(position)<=BOOTSTRAP_POLICY['cursor_max']
                    if numeric and probes<BOOTSTRAP_POLICY['total_probes']-1:
                        c.execute("UPDATE q_recent_sources SET provider_cursor=NULL,boot_phase='probing',boot_lo=?,boot_hi=NULL,boot_confirm=NULL,history_streak=0,hot=0 WHERE did=?",(position,source))
                    else:
                        c.execute("UPDATE q_recent_sources SET boot_phase='refused',boot_reason='bootstrap_refused:premature_head',history_streak=0 WHERE did=?",(source,))
                else:c.execute('UPDATE q_recent_sources SET history_streak=? WHERE did=?',(streak,source))
                if survey_encounter is not None:
                    self._survey_receipt(c, 'page', survey_encounter, source=source,
                                         inserted=len(accepted), late=survey_late or {},
                                         coverage_candidate=coverage_candidate)
                self.caps(c,scan=False)
                if death:death('before_recent_ingest_commit')
                c.commit()
                if death:death('after_recent_ingest_commit')
                self.flush(c)
                if accepted:
                    lag=Counter()
                    for _, row in accepted:
                        authored=parse_utc(row[8])
                        if authored is not None:
                            seconds=(stamp-authored).total_seconds()
                            lag[LAG_BANDS[bisect_right(LAG_BOUNDARIES_SECONDS,seconds)]]+=1
                    metrics['observation_lag']=dict(lag)
                return {'inserted':len(accepted),'accepted_ids':[x[0] for x in accepted],
                        'duplicate_ids':duplicates,'cursor':position,**metrics}
            finally:c.close()

    def _check_archive_destination(self, destination):
        # Recent archives stay inside this re-admitted epoch, independent of
        # the base qualification campaign's NFS destination receipt.
        root = owned(self.root)
        dest = root / 'archive'
        if storage._unlinked(str(dest)) != dest or Path(destination) != dest:
            raise RuntimeError('recent archive must be owned by this new store')

    def archive(self, identity, destination=None, **kwargs):
        dest=self.root/'archive'
        with closing(connect(self.state,readonly=True)) as c:self.require(c)
        self._check_archive_destination(dest)
        if destination is not None and storage._unlinked(str(destination))!=dest:
            raise RuntimeError('recent archive must be owned by this new store')
        return super().archive(identity,dest,lock_name='archive.lock',**kwargs)

    def retire(self, identity, **kwargs):
        with closing(connect(self.state,readonly=True)) as c:self.require(c)
        # Same archive lock domain prevents an archive retry reopening SQLite
        # while the verified retired owner's exact sidecars are discharged.
        with lock(self.root,'archive.lock'):
            allocated=super().retire(identity,**kwargs)
            with lock(self.root),lock(self.root,'reader.lock'):
                c=connect(self.state)
                try:
                    self.require(c)
                    row=c.execute('SELECT status FROM q_segments WHERE identity=?',(identity,)).fetchone()
                    source=self.root/(identity+'.sqlite')
                    if row is None or row[0]!='RETIRED' or source.exists():raise RuntimeError('sidecar retirement authority absent')
                    sidecars=[Path(str(source)+suffix) for suffix in ('-wal','-shm')]
                    # All supported readers honor reader.lock; direct SQLite
                    # consumers are outside this new-generation ownership rule.
                    import os,stat
                    for path in sidecars:
                        if not path.exists() and not path.is_symlink():continue
                        info=path.lstat()
                        if not stat.S_ISREG(info.st_mode) or info.st_nlink!=1 or info.st_dev!=self.root.stat().st_dev or os.path.ismount(path):
                            raise RuntimeError('retired sidecar ownership boundary')
                        if path.name.endswith('-wal') and info.st_size:
                            raise RuntimeError('nonempty retired WAL preserved')
                    for path in sidecars:
                        if path.exists():allocated+=path.stat().st_blocks*512;path.unlink()
                    syncdir(self.root)
                    c.execute('BEGIN IMMEDIATE');custody.expire_owner(c,identity);c.commit()
                finally:c.close()
            return allocated

    def frontier(self):
        c=connect(self.state,readonly=True)
        try:
            self.require(c)
            if c.execute('SELECT 1 FROM q_recent_transition').fetchone():raise RuntimeError('recent maintenance recovery required')
            return {**{k:db.get_meta(c,'q:recent_'+k) for k in ('start','end','generation')},
                    'acquisition':self.acquisition(c)}
        finally:c.close()

    def _record_gap(self,c,start,end,reason):
        start,end=iso(clock(start)),iso(clock(end))
        if start>=end or reason not in ('ingest_paused','source_unavailable','cursor_reset','maintenance','unknown','warmup','observed_then_lost'):raise ValueError('invalid bounded gap')
        self._survey_receipt(c, 'gap', end, start=start, end=end, reason=reason)
        start=max(start,db.get_meta(c,'q:recent_start'))
        if start>=end:return
        # Same-reason overlapping or touching intervals merge into one row.
        for old_start,old_end in list(c.execute('SELECT start,end FROM q_recent_gaps WHERE reason=? AND start<=? AND end>=?',(reason,end,start))):
            start,end=min(start,old_start),max(end,old_end)
            c.execute('DELETE FROM q_recent_gaps WHERE start=? AND end=? AND reason=?',(old_start,old_end,reason))
        if c.execute('SELECT COUNT(*) FROM q_recent_gaps').fetchone()[0]>=128:
            # Remember the dropped interval so overflow can be released later.
            db.set_meta(c,'q:recent_gap_overflow','1')
            lo,hi=db.get_meta(c,'q:recent_gap_overflow_start'),db.get_meta(c,'q:recent_gap_overflow_end')
            db.set_meta(c,'q:recent_gap_overflow_start',min(start,lo) if lo else start)
            db.set_meta(c,'q:recent_gap_overflow_end',max(end,hi) if hi else end)
        else:c.execute('INSERT INTO q_recent_gaps VALUES(?,?,?)',(start,end,reason))

    def _release_gap_overflow(self,c):
        """After expiry, overflow becomes one merged in-window 'unknown' gap (or nothing)."""
        if db.get_meta(c,'q:recent_gap_overflow')!='1':return
        if c.execute('SELECT COUNT(*) FROM q_recent_gaps').fetchone()[0]>=128:return
        lo,hi=db.get_meta(c,'q:recent_gap_overflow_start'),db.get_meta(c,'q:recent_gap_overflow_end')
        c.execute("DELETE FROM meta WHERE key IN ('q:recent_gap_overflow_start','q:recent_gap_overflow_end')")
        db.set_meta(c,'q:recent_gap_overflow','0')
        if lo and hi:self._record_gap(c,lo,hi,'unknown')

    def record_gap(self,start,end,reason):
        with lock(self.root):
            c=connect(self.state)
            try:
                self.recover(c);c.execute('BEGIN IMMEDIATE')
                self._record_gap(c,start,end,reason);c.commit()
            finally:c.close()

    def survey_pause(self, now, *, paused):
        """Persist the outage boundary independently of outbox delivery."""
        stamp = iso(clock(now))
        key = 'q:recent_survey_paused_since'
        with closing(connect(self.state, readonly=True)) as c:
            if (db.get_meta(c, key) is not None) == paused:
                return
        with lock(self.root), closing(connect(self.state)) as c, c:
            self.recover(c)
            c.execute('BEGIN IMMEDIATE')
            previous = db.get_meta(c, key)
            if paused and previous is None:
                db.set_meta(c, key, stamp)
            elif not paused and previous is not None and stamp > previous:
                self._record_gap(c, previous, stamp, 'ingest_paused')
                c.execute('DELETE FROM meta WHERE key=?', (key,))

    def advance_day(self,now):
        """Finite daily orchestration; existing journals own each transition.

        A process interruption resumes those journals on the next invocation.
        This command does not enroll legacy data or authorize production paths.
        """
        import os
        stamp=clock(now);completed=[]
        with lock(self.root,'daily.lock'):
            with closing(connect(self.state,readonly=True)) as c:
                self.require(c)
                if stamp<clock(db.get_meta(c,'q:recent_clock')):raise RuntimeError('observation clock regression')
                pending=c.execute('SELECT 1 FROM q_recent_transition').fetchone()
            if pending:self.maintain(now)
            with lock(self.root):
                with closing(connect(self.state)) as c:self.recover(c)
            def drain():
                with closing(connect(self.state,readonly=True)) as c:
                    rows=list(c.execute("SELECT identity,status FROM q_segments WHERE status IN ('SEALED','ARCHIVED','RETIRED') ORDER BY identity LIMIT 34"))
                if len(rows)>33:raise RuntimeError('daily owner bound exceeded')
                for owner,status in rows:
                    if status=='RETIRED' and (self.root/'archive'/(owner+'.retired.json')).exists() and not any(Path(str(self.root/(owner+'.sqlite'))+suffix).exists() for suffix in ('-wal','-shm')):continue
                    if status in ('SEALED','ARCHIVED'):
                        source=self.root/(owner+'.sqlite')
                        need=source.stat().st_size*2+1048576
                        # Preserve every configured filesystem reserve after the
                        # archive temporary envelope lands on its filesystem.
                        self.admit_reserves(need,(self.root,self.root/'archive'),'daily archive allocation not admitted')
                        self.archive(owner)
                    self.retire(owner);completed.append(owner)
            drain()  # Free the two-owner queue before creating today's owner.
            self.rotate(stamp.date().isoformat())
            drain()
            result=self.maintain(now)
            return {'retired':completed,'maintenance':result}

    def maintain(self, now, archive=None, death=None):
        """Journal authority expiry before unlink; retry exact remaining files.

        All paths are new-fixture-owned. Existing campaign source/evidence is
        never enrolled. A protection dependency refuses the whole transition.
        """
        stamp=clock(now);dest=self.root/'archive'
        if archive is not None and Path(archive).resolve()!=dest.resolve():raise RuntimeError('archive mismatch')
        with lock(self.root),lock(self.root,'reader.lock'):
            c=connect(self.state)
            try:
                self.require(c)
                pending=c.execute('SELECT body FROM q_recent_transition').fetchone()
                if pending: plan=json.loads(pending[0])
                else:
                    super().recover(c)
                    if stamp<clock(db.get_meta(c,'q:recent_clock')):raise RuntimeError('observation clock regression')
                    if iso(stamp)==db.get_meta(c,'q:recent_clock') and db.get_meta(c,'q:recent_generation')!='0':
                        return {'expired_owners':[],'frontier':db.get_meta(c,'q:recent_start'),'no_change':True}
                    start=iso(stamp-dt.timedelta(days=30))
                    owners=[];files=[]
                    for owner,status in c.execute('SELECT identity,status FROM q_segments'):
                        if owner>=start[:10]:continue
                        if status!='RETIRED':raise RuntimeError('expired owner needs verified archive and source retirement first')
                        if c.execute('SELECT 1 FROM q_recent_protected WHERE owner=?',(owner,)).fetchone():raise RuntimeError('owner has retained evidence dependency')
                        row=c.execute('SELECT receipt_json FROM custody_archives WHERE identity=?',(owner,)).fetchone()
                        if not row:raise RuntimeError('expired owner custody absent')
                        receipt=json.loads(row[0])
                        if Path(receipt['archive_root']).resolve()!=dest.resolve():raise RuntimeError('foreign evidence namespace preserved')
                        members=[(dest/(owner+'.parquet'),receipt['parquet_sha256']),
                                 (dest/receipt['identity_index']['file'],receipt['identity_index']['sha256']),
                                 (dest/(owner+'.receipt.json'),None),(dest/(owner+'.retired.json'),None)]
                        for path,expected in members:
                            if path.parent.resolve()!=dest.resolve() or path.is_symlink() or path.stat().st_nlink!=1:raise RuntimeError('retirement path/link boundary')
                            digest=sha(path)
                            if expected and digest!=expected:raise RuntimeError('retirement custody corruption')
                            files.append({'name':path.name,'sha256':digest})
                        owners.append(owner)
                    self.policies(c)
                    plan={'start':start,'end':max(iso(stamp),db.get_meta(c,'q:recent_end')),'clock':iso(stamp),'owners':owners,'files':files}
                    c.execute('INSERT INTO q_recent_transition VALUES (1,?)',(json.dumps(plan,sort_keys=True),));c.commit()
                    if death:death('after_recent_plan')
                # Idempotent transaction removes all authoritative references.
                c.execute('BEGIN IMMEDIATE')
                for owner in plan['owners']:
                    c.execute('DELETE FROM q_recent_seen WHERE owner_day=?',(day_number(owner),))
                    for table,column in [('q_hot_keys','segment'),('custody_archives','identity'),('q_archive','identity'),('q_segments','identity')]:
                        c.execute(f'DELETE FROM {table} WHERE {column}=?',(owner,))
                for table,column in TIMED.items():c.execute(f'DELETE FROM {table} WHERE {column}<?',(plan['start'],))
                c.execute('DELETE FROM q_recent_seen WHERE observed_us<?',(micros(plan['start']),))
                c.execute('DELETE FROM q_recent_gaps WHERE end<=?',(plan['start'],))
                db.set_meta(c,'q:recent_start',plan['start']);self._release_gap_overflow(c)
                db.set_meta(c,'q:recent_events',str(c.execute('SELECT COUNT(*) FROM q_recent_seen').fetchone()[0]))
                for table in DERIVED:c.execute(f'DELETE FROM {table}')
                # Discovery and configured-source enrollment outlive observed
                # event expiry. Preserve their sticky endpoint/probe state;
                # the explicit 100k source cap refuses overflow. Retirement
                # of a source needs its own operator rule, never event absence.
                for key in ('start','end','clock'):db.set_meta(c,'q:recent_'+key,plan[key])
                c.commit()
                if death:death('after_recent_authority')
                # Derived catalog is repairable but must not retain missing entries.
                for path in self.root.glob('reader-catalog-*.sqlite'):
                    with sqlite3.connect(path) as cat:
                        cat.executemany('DELETE FROM entries WHERE identity=?',[(x,) for x in plan['owners']])
                        cat.commit()
                        cat.execute('PRAGMA wal_checkpoint(TRUNCATE)')
                        cat.execute('VACUUM')
                for item in plan['files']:
                    path=dest/item['name']
                    if path.exists():
                        if path.is_symlink() or path.stat().st_nlink!=1 or sha(path)!=item['sha256']:raise RuntimeError('retirement candidate changed; preserve and reconcile')
                        path.unlink();syncdir(dest)
                    if death:death('during_recent_unlink')
                # Projection invalidation + row ceilings bound semantics; VACUUM
                # reclaims global high-water pages with a measured temporary peak.
                # This isolated adapter has one state writer and fenced readers.
                if c.execute('PRAGMA wal_checkpoint(TRUNCATE)').fetchone()[0]:raise RuntimeError('state checkpoint pinned')
                self.admit_reserves(self.state.stat().st_size*2,(self.root,),'global compaction allocation not admitted')
                c.execute('VACUUM')
                c.execute('DELETE FROM q_recent_transition')
                db.set_meta(c,'q:recent_generation',str(int(db.get_meta(c,'q:recent_generation'))+1));c.commit()
                self.caps(c)
                return {'expired_owners':plan['owners'],'frontier':plan['start'],'policies':self.policies(c)}
            finally:c.close()
