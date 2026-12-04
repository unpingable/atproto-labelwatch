"""Read existing recent-store evidence and persist an opt-in survey batch."""

from contextlib import closing
from datetime import datetime, timezone
from hashlib import sha256
import json
import re
import sqlite3
import time
from urllib.parse import urlsplit

from labelwatch.longitudinal import MAX_PAGES, PAGE_SIZE, SURVEY_FILE, Survey
from recent_storage import connect


def _failure_kind(reason):
    if reason is None:
        return None
    if reason == 'labeler endpoint unresolved':
        return 'endpoint_unresolved'
    if reason == 'gaierror':
        return 'dns_error'
    if reason in ('TimeoutError', 'collector deadline exceeded'):
        return 'request_deadline'
    if re.fullmatch(r'provider status [1-5][0-9]{2}', reason):
        return reason.replace(' ', '_')
    return 'other_or_unknown'


def snapshot(store, attempted):
    with closing(connect(store.state, readonly=True)) as c:
        c.execute('PRAGMA busy_timeout=50')
        deadline = time.monotonic() + 0.25
        c.set_progress_handler(lambda: int(time.monotonic() > deadline), 1000)
        c.execute('BEGIN')
        store.require(c)
        epoch = store.acquisition(c)['generation_id']
        gaps = c.execute('SELECT start,end,reason FROM q_recent_gaps LIMIT 129').fetchall()
        overflow = c.execute("SELECT value FROM meta WHERE key='q:recent_gap_overflow'").fetchone()
        sources = {}
        for did, phase, endpoint, unavailable, reason in c.execute('''SELECT did, boot_phase, endpoint,
                unavailable_since IS NOT NULL,last_failure_reason FROM q_recent_sources
                WHERE did IN (SELECT value FROM json_each(?))''', (json.dumps(sorted(attempted)),)):
            host = urlsplit(endpoint).hostname if endpoint else None
            key = sha256((epoch + '\n' + host.rstrip('.')).encode()).hexdigest() if host else None
            sources[did] = {'phase': phase, 'provider_key': key, 'unavailable': bool(unavailable),
                            'failure_kind': _failure_kind(reason) if unavailable else None}
    return {'epoch': epoch, 'sources': sources, 'gaps': gaps,
            'gap_overflow': overflow is not None and overflow[0] == '1'}


def record_round(store, result, pages, *, now=lambda: datetime.now(timezone.utc)):
    """Survey failures are reported independently after rolling collection has committed."""
    try:
        collection = result['collection']
        refusals = [row['source'] for row in collection['results']
                    if row['source'] and row['status'] == 'refused']
        attempted = {page['source'] for page in pages} | set(refusals)
        # Account for a full database and statement rollback pages of a fresh
        # survey even though most passes write only a small batch.
        store.admit_reserves(need=2*MAX_PAGES*PAGE_SIZE + 1024*1024, paths=(store.root,))
        evidence = snapshot(store, attempted)
        stamp = now()
        Survey(store.root / SURVEY_FILE).record(stamp, pages, refusals, evidence)
        return {'status': 'recorded', 'observed_pages': len(pages), 'source_refusals': len(refusals)}
    except (OSError, RuntimeError, ValueError, sqlite3.Error):
        return {'status': 'unavailable'}
