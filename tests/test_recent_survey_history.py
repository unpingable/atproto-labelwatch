from datetime import datetime, timedelta, timezone

import pytest

from labelwatch.longitudinal import Survey
from test_recent_collector_bootstrap import A, Clock, enroll, store


def test_transaction_and_retry_delivery(store, tmp_path):
    from recent_survey import drain, pending

    stamp = Clock().now()
    enroll(store, A)
    store.survey_receipts = True
    token = store.begin_source_attempt(A, stamp.isoformat())
    survey = Survey(tmp_path / 'survey.sqlite')

    def cut(point):
        if point == 'before_recent_ingest_commit':
            raise RuntimeError('cut')

    with pytest.raises(RuntimeError, match='cut'):
        store.accept_page([], source=A, request_cursor=None, next_cursor='1',
                          observed_at=stamp.isoformat(), attempt_token=token, death=cut,
                          survey_encounter=stamp.isoformat())
    assert pending(store) == []
    assert store.collector_cursor(A) is None

    def cut_after(point):
        if point == 'after_recent_ingest_commit':
            raise RuntimeError('cut')

    with pytest.raises(RuntimeError, match='cut'):
        store.accept_page([], source=A, request_cursor=None, next_cursor='1',
                          observed_at=stamp.isoformat(), attempt_token=token, death=cut_after,
                          survey_encounter=stamp.isoformat())
    assert store.collector_cursor(A) == '1'
    receipts = pending(store)
    assert len(receipts) == 1
    survey.deliver(receipts, now=stamp)
    assert drain(store, survey, now=stamp)['status'] == 'recorded'
    assert pending(store) == []
    assert survey.monthly(A, now=stamp)['months'][0]['accepted_pages'] == 1


def test_interruption_and_cross_epoch_history_outlive_daily_detail(tmp_path):
    survey = Survey(tmp_path / 'survey.sqlite')
    start = datetime(2026, 12, 1, tzinfo=timezone.utc)

    def event(seq, offset, *, kind='page', epoch='first', provider='one'):
        return {'epoch': epoch, 'seq': seq, 'at': (start + timedelta(seconds=offset)).isoformat(),
                'kind': kind, 'source': A, 'provider': provider, 'established': True,
                'inserted': 0, 'late': {'2026-10-06': 2} if seq == 1 and epoch == 'first' else {}}

    survey.deliver([event(1, 0), event(2, 120), event(3, 180, kind='failure'),
                    event(4, 43200), event(5, 43320)], now=start+timedelta(days=1))
    later = start + timedelta(days=400)
    survey.deliver([event(1, 400*86400, epoch='second', provider='two')], now=later)
    view = survey.monthly(A, now=later)
    older = next(row for row in view['months'] if row['month'] == '2026-12')
    assert older['coverage_seconds'] == 240
    assert older['accepted_pages'] == 4 and older['failed_attempts'] == 1
    assert older['late_rows'] == 2
    failure, = [row for row in view['interruptions'] if row['reason'] == 'failed_acquisition']
    assert failure['end'].startswith('2026-12-01T12:00')
    assert view['epochs'] == ['first', 'second']
    assert view['months'][0]['provider_changes'] == 1
    assert [r['encounter_day'] for r in survey.read(A, now=later)['polls']] == [later.date().isoformat()]
    assert survey.monthly(None, now=later)['months'][0]['observed_labelers'] == 1


def test_later_gap_receipt_subtracts_only_overlapping_coverage(tmp_path):
    survey = Survey(tmp_path / 'survey.sqlite')
    start = datetime(2026, 12, 31, 23, 58, tzinfo=timezone.utc)
    times = [(start + timedelta(minutes=i)).isoformat() for i in range(5)]
    survey.deliver([{'epoch': 'e', 'seq': i+1, 'at': stamp, 'kind': 'page',
                     'source': A, 'established': True} for i, stamp in enumerate(times)], now=start)
    gap = {'epoch': 'e', 'kind': 'gap', 'reason': 'maintenance',
           'at': times[4], 'start': times[1], 'end': times[3]}
    survey.deliver([{**gap, 'seq': 6}, {**gap, 'seq': 7}], now=start)
    view = survey.monthly(A, now=start+timedelta(days=1))
    assert [(row['month'], row['coverage_seconds']) for row in view['months']] == [
        ('2027-01', 60), ('2026-12', 60)]
    assert len(view['coverage_gaps']) == 1


def test_drain_and_prepare_rollback_keep_receipt_identity(store, tmp_path):
    from recent_survey import drain, pending, prepare_rollback

    stamp = Clock().now()
    store.survey_receipts = True
    survey = Survey(tmp_path / 'survey.sqlite')
    lo = stamp.isoformat()
    hi = (stamp+timedelta(seconds=1)).isoformat()
    store.record_gap(lo, hi, 'maintenance')
    with pytest.raises(RuntimeError, match='drain survey receipts'):
        prepare_rollback(store)
    assert drain(store, survey, now=stamp)['pending_receipts'] == 0
    prepare_rollback(store)
    store.record_gap(lo, hi, 'unknown')
    receipt, = pending(store)
    assert receipt['seq'] == 2
    drain(store, survey, now=stamp)
    assert {gap['reason'] for gap in survey.monthly(None, now=stamp)['coverage_gaps']} == {'maintenance', 'unknown'}


def test_missing_receipts_are_refused_without_advancing_frontier(tmp_path):
    survey = Survey(tmp_path / 'survey.sqlite')
    stamp = Clock().now()
    event = {'epoch': 'epoch', 'source': A, 'kind': 'page', 'at': stamp.isoformat()}
    with pytest.raises(ValueError, match='sequence incomplete'):
        survey.deliver([{**event, 'seq': 1}, {**event, 'seq': 3}], now=stamp)
    assert not survey.available()
    survey.deliver([{**event, 'seq': 1}], now=stamp)
    assert survey.monthly(A, now=stamp)['months'][0]['accepted_pages'] == 1


def test_missing_durable_projection_refuses_to_ack_later_receipts(store, tmp_path):
    from recent_survey import SurveyContinuityError, drain, pending

    stamp = Clock().now()
    store.survey_receipts = True
    lo = stamp.isoformat()
    hi = (stamp+timedelta(seconds=1)).isoformat()
    survey = Survey(tmp_path / 'original.sqlite')
    store.record_gap(lo, hi, 'maintenance')
    drain(store, survey, now=stamp)
    store.record_gap(lo, hi, 'unknown')
    with pytest.raises(SurveyContinuityError, match='frontiers disagree'):
        drain(store, Survey(tmp_path / 'incorrect.sqlite'), now=stamp)
    assert pending(store)[0]['seq'] == 2
    drain(store, survey, now=stamp)
    assert pending(store) == []


def test_gap_projection_is_independent_of_receipt_order(tmp_path):
    stamp = Clock().now()
    def at(seconds):
        return (stamp + timedelta(seconds=seconds)).isoformat()

    first = {'source': A, 'epoch': 'e', 'kind': 'page', 'at': at(0), 'established': True}
    last = dict(first, at=at(60))
    gap = {'epoch': 'e', 'kind': 'gap', 'at': at(30), 'start': at(10), 'end': at(30),
           'reason': 'maintenance'}
    for index, events in enumerate(((first, last, gap), (first, gap, last))):
        survey = Survey(tmp_path / f'order-{index}.sqlite')
        survey.deliver([dict(event, seq=seq) for seq, event in enumerate(events, 1)], now=stamp)
        assert survey.monthly(A, now=stamp)['months'][0]['coverage_seconds'] == 40


def test_clock_regression_keeps_counts_and_breaks_coverage(tmp_path):
    stamp = Clock().now()
    def page(seq, seconds):
        return {'epoch': 'e', 'seq': seq, 'kind': 'page', 'source': A, 'established': True,
                'at': (stamp+timedelta(seconds=seconds)).isoformat()}

    survey = Survey(tmp_path / 'survey.sqlite')
    survey.deliver([page(1, 0), page(2, 60), page(3, 30), page(4, 90)], now=stamp)
    view = survey.monthly(A, now=stamp)
    assert view['months'][0]['coverage_seconds'] == 30
    assert view['months'][0]['accepted_pages'] == 4
    assert view['interruptions'][0]['reason'] == 'clock_order_unknown'


def test_pinned_survey_survives_new_acquisition_epoch(store, tmp_path):
    from labelwatch.longitudinal import SurveyIdentityError
    from recent_storage import RecentStore
    from recent_survey import drain

    stamp = Clock().now()
    path = tmp_path / 'durable.sqlite'
    identity = Survey.initialize(path)
    survey = Survey(path, identity)
    successor_at = stamp+timedelta(days=60)
    successor = RecentStore.create(tmp_path / 'successor', successor_at.isoformat())

    for producer, when in ((store, stamp), (successor, successor_at)):
        enroll(producer, A)
        producer.survey_receipts = True
        token = producer.begin_source_attempt(A, when.isoformat())
        producer.accept_page([], source=A, request_cursor=None, next_cursor='1', observed_at=when.isoformat(),
                             attempt_token=token, survey_encounter=when.isoformat())
        drain(producer, survey, now=when)
    view = survey.monthly(A, now=successor_at)
    assert len(view['epochs']) == 2
    assert view['first_success'].startswith(stamp.date().isoformat())
    assert view['months'][0]['reappearances'] == 1
    other = tmp_path / 'unrelated.sqlite'
    Survey.initialize(other)
    with pytest.raises(SurveyIdentityError, match='identity differs'):
        drain(successor, Survey(other, identity))


def test_endpoint_reset_breaks_coverage_without_claiming_host_change(tmp_path):
    survey = Survey(tmp_path / 'survey.sqlite')
    start = Clock().now()
    events = [{'source': A, 'epoch': 'e', 'seq': seq, 'provider': 'same-host',
               'at': (start+timedelta(seconds=seq*30)).isoformat(),
               'kind': kind, 'established': kind == 'page'}
              for seq, kind in enumerate(('page', 'endpoint_reset', 'page', 'page'), 1)]
    survey.deliver(events, now=start)
    view = survey.monthly(A, now=start)
    row = view['months'][0]
    assert row['coverage_seconds'] == 30
    assert row['accepted_pages'] == 3
    assert row['provider_changes'] == 0
    assert row['endpoint_resets'] == 1
    assert view['infrastructure_changes'][0]['reason'] == 'endpoint_reset'
    assert row['failed_attempts'] == 0
    assert view['failed_since'] is None


def test_out_of_order_success_can_advance_last_success(tmp_path):
    stamp = Clock().now()
    def event(seq, seconds, kind):
        return {'epoch': 'e', 'seq': seq, 'kind': kind, 'source': A,
                'at': (stamp+timedelta(seconds=seconds)).isoformat()}

    survey = Survey(tmp_path / 'survey.sqlite')
    survey.deliver([event(1, 0, 'page'), event(2, 90, 'failure'),
                    event(3, 60, 'page')], now=stamp)
    view = survey.monthly(A, now=stamp)
    assert datetime.fromisoformat(view['last_success'].replace('Z', '+00:00')) == stamp+timedelta(seconds=60)


def test_three_year_ecosystem_keeps_earlier_months_accessible(tmp_path):
    survey = Survey(tmp_path / 'survey.sqlite')
    first = datetime(2026, 12, 4, tzinfo=timezone.utc)
    now = datetime(2029, 12, 4, tzinfo=timezone.utc)
    page = {'source': A, 'seq': 1, 'kind': 'page'}
    survey.deliver([dict(page, epoch='predecessor', at=first.isoformat())], now=first)
    survey.deliver([dict(page, epoch='successor', at=now.isoformat())], now=now)
    overview = survey.monthly(None, now=now)
    december, november = overview['months'][:2]
    assert december['month'] == '2029-12' and december['reappearances'] == 1
    assert november['observed_labelers'] == 0 and november['previously_observed_without_success'] == 1
    assert overview['older_history']
    earlier = survey.monthly(None, now=now, before=datetime.fromisoformat(overview['before_month']).date())
    assert earlier['months'][0]['month'] == '2026-12'
    assert earlier['months'][0]['first_observations'] == 1


def test_failed_source_commits_a_deliverable_receipt(store, tmp_path):
    from recent_survey import drain, pending

    stamp = Clock().now()
    enroll(store, A)
    store.survey_receipts = True
    token = store.begin_source_attempt(A, stamp.isoformat())
    end = stamp+timedelta(seconds=1)
    store.finish_source_attempt(A, token, observed_at=end.isoformat(), reason='TimeoutError')
    receipt, = pending(store)
    assert receipt['kind'] == 'failure'
    assert receipt['at'] == end.isoformat(timespec='microseconds').replace('+00:00', 'Z')
    survey = Survey(tmp_path/'survey.sqlite')
    assert drain(store, survey, now=end)['pending_receipts'] == 0
    assert survey.monthly(A, now=end)['months'][0]['failed_attempts'] == 1
