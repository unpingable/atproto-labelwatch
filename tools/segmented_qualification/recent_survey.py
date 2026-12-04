"""Deliver the rolling store's ordered survey receipts to the durable database."""

import argparse
from contextlib import closing
from datetime import datetime, timezone
import json
import sqlite3

from labelwatch.longitudinal import BATCH_SIZE, INITIAL_BUDGET, Survey, configured, database_path
from recent_storage import RecentStore, connect, db, lock


class SurveyContinuityError(RuntimeError):
    """A producer or survey copy would omit or reuse acknowledged receipts."""


def _exists(c):
    return c.execute("SELECT 1 FROM sqlite_master WHERE name='q_recent_survey_outbox'").fetchone()


def pending(store, limit=BATCH_SIZE):
    with closing(connect(store.state, readonly=True)) as c:
        if not _exists(c):
            return []
        return [{**json.loads(payload), 'seq': seq} for seq, payload in c.execute(
            'SELECT seq,payload FROM q_recent_survey_outbox ORDER BY seq LIMIT ?', (limit,))]


def pending_count(store):
    with closing(connect(store.state, readonly=True)) as c:
        return c.execute('SELECT count(*) FROM q_recent_survey_outbox').fetchone()[0] if _exists(c) else 0


def drain(store, survey, *, now=None):
    """Write the projection first. An interrupted acknowledgement is replayable."""
    with closing(connect(store.state, readonly=True)) as c:
        epoch = store.acquisition(c)['generation_id']
        current = int(db.get_meta(c, 'q:recent_survey_seq') or 0)
        first = (c.execute('SELECT min(seq) FROM q_recent_survey_outbox').fetchone()[0]
                 if _exists(c) else None)
    frontier = survey.frontier(epoch)
    if frontier > current or frontier < (first-1 if first is not None else current):
        raise SurveyContinuityError('rolling and survey receipt frontiers disagree; reconcile the database copies')
    batch = pending(store)
    if batch:
        used = survey.path.stat().st_size if survey.path.exists() else 0
        store.admit_reserves(need=max(INITIAL_BUDGET, used)+8*1024*1024, paths=(survey.path.parent,))
        survey.deliver(batch, now=now or datetime.now(timezone.utc))
        with lock(store.root), closing(connect(store.state)) as c, c:
            store.require(c)
            c.execute('DELETE FROM q_recent_survey_outbox WHERE seq<=?', (batch[-1]['seq'],))
    left = pending_count(store)
    size = survey.path.stat().st_size if survey.path.exists() else 0
    return {'status': 'pending' if left else 'recorded', 'pending_receipts': left,
            'database_bytes': size, 'above_initial_budget': size > INITIAL_BUDGET}


def prepare_rollback(store):
    with lock(store.root), closing(connect(store.state)) as c, c:
        c.execute('BEGIN IMMEDIATE')
        store.require(c)
        if _exists(c):
            if c.execute('SELECT 1 FROM q_recent_survey_outbox LIMIT 1').fetchone():
                raise RuntimeError('drain survey receipts before rollback')
            c.execute('DROP TABLE q_recent_survey_outbox')


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--store', required=True, help='exact stopped predecessor for migration, or current store')
    modes = parser.add_mutually_exclusive_group()
    modes.add_argument('--initialize', metavar='DB', help='create a new durable survey and print its UUID')
    modes.add_argument('--prepare-rollback', action='store_true',
                       help='after draining, remove empty schema for pre-survey code; keep receipt sequence')
    args = parser.parse_args()
    store = RecentStore(args.store)
    if args.initialize:
        path = database_path(store.root, args.initialize)
        store.admit_reserves(need=INITIAL_BUDGET, paths=(path.parent,))
        print(json.dumps({'survey_id': Survey.initialize(path)}))
        return
    survey = configured(store.root)
    store.survey_receipts = True
    while True:
        status = drain(store, survey)
        if status['pending_receipts'] == 0:
            store.survey_pause(datetime.now(timezone.utc).isoformat(), paused=False)
            status = drain(store, survey)
            if args.prepare_rollback:
                prepare_rollback(store)
            with closing(connect(store.state, readonly=True)) as c:
                epoch = store.acquisition(c)['generation_id']
            status.update(acquisition_epoch=epoch, acknowledged_through=survey.frontier(epoch))
            print(json.dumps(status, sort_keys=True))
            return


if __name__ == '__main__':
    main()
