"""The survey records encounter evidence independently of rolling admission."""
from datetime import datetime, timedelta, timezone

from labelwatch.recent_collector import Collector, Limits

from test_recent_collector_bootstrap import A, Clock, Labeler, Transport, enroll, store, status


def test_accepted_cursor_reports_validated_late_authored_days_only(store):
    clock = Clock()
    clock.t = 3 * 3600
    enroll(store, A)
    labeler = Labeler(A, 4, cts={
        1: '2026-10-06T13:00:00Z',  # inside the epoch floor, older than 48 hours now
        2: '2026-10-06T14:00:00+00:00',
        3: '2026-10-08T12:00:00Z',
        4: '2026-10-05T12:00:00Z',  # before the epoch floor
    }.get)
    transport = Transport(clock, [labeler])
    pages = []
    collector = Collector(store, transport, limits=Limits(pages=6), monotonic=clock.monotonic,
                          now=clock.now, sleep=clock.sleep, survey_pages=pages)
    collector.tick()
    late_page, = [page for page in pages if page['late_by_day']]
    assert late_page['source'] == A
    assert datetime.fromisoformat(late_page['encountered_at']).date().isoformat() == '2026-10-08'
    assert late_page['late_by_day'] == {'2026-10-06': 2}
    assert late_page['inserted'] == 1
    assert status(store, A)['accepted_rows'] == 1
    assert status(store, A)['late_skipped'] == 2
    assert status(store, A)['pre_epoch_skipped'] == 1
    assert store.collector_cursor(A) == '4'
    assert 'uri' not in str(late_page)


def test_survey_keeps_authored_encounter_and_coverage_axes_separate(tmp_path):
    from labelwatch.longitudinal import Survey

    stamp = datetime(2026, 12, 4, 1, tzinfo=timezone.utc)
    survey = Survey(tmp_path / 'survey.sqlite')
    pages = [{'source': A, 'encountered_at': stamp.isoformat(), 'late_by_day': {'2026-10-06': 3}, 'inserted': 0}]
    state = {'epoch': 'epoch-test', 'sources': {A: {'phase': 'established', 'provider_key': 'opaque'}},
             'gaps': [('2026-12-02T00:00:00Z', '2026-12-02T00:10:00Z', 'maintenance')],
             'gap_overflow': False}
    assert survey.record(stamp, pages, [], state)
    assert not survey.record(stamp, pages, [], state)
    view = survey.read(A, now=stamp, days=10)
    assert view['encounters'][0]['encounter_day'] == '2026-12-04'
    assert view['encounters'][0]['authored_min_day'] == '2026-10-06'
    assert view['encounters'][0]['late_rows'] == 3
    assert view['coverage_gaps'] == [{'start': '2026-12-02T00:00:00Z',
                                      'end': '2026-12-02T00:10:00Z', 'reason': 'maintenance'}]
    assert view['coverage_basis'] == 'recorded_collector_gaps'
    assert view['polls'][0]['accepted_pages'] == 1
    assert view['retention_days'] > 30
    survey.record(stamp + timedelta(days=view['retention_days'] + 1), [], [],
                  {**state, 'gaps': []})
    assert survey.read(A, now=stamp+timedelta(days=view['retention_days']+1), days=10)['encounters'] == []


def test_survey_reserve_refusal_preserves_existing_evidence_and_recent_state(store, monkeypatch):
    from recent_survey import record_round
    from labelwatch.longitudinal import SURVEY_FILE, Survey

    clock = Clock()
    enroll(store, A)
    pages = [{'source': A, 'encountered_at': clock.now().isoformat(),
              'late_by_day': {'2026-10-06': 3}, 'inserted': 0}]
    report = {'collection': {'results': [{'source': A, 'status': 'accepted'}]}}
    assert record_round(store, report, pages, now=clock.now)['status'] == 'recorded'
    view = Survey(store.root / SURVEY_FILE).read(A, now=clock.now())
    assert view['encounters'][0]['late_rows'] == 3

    def refuse_reserve(*args, **kwargs):
        raise RuntimeError('shared_reserve_unavailable')
    monkeypatch.setattr(store, 'admit_reserves', refuse_reserve)
    current = status(store, A)
    clock.t += 120
    assert record_round(store, report, pages, now=clock.now)['status'] == 'unavailable'
    assert status(store, A) == current
    assert Survey(store.root / SURVEY_FILE).read(A, now=clock.now()) == view


def test_survey_failure_at_service_entry_keeps_committed_cursor(store, monkeypatch, capsys):
    from contextlib import nullcontext
    import json

    import recent_collect
    import recent_publish
    import recent_survey

    clock = Clock()
    clock.t = 3 * 3600
    enroll(store, A)
    labeler = Labeler(A, 2, cts=lambda i: '2026-10-06T13:00:00Z' if i == 1 else '2026-10-08T12:00:00Z')
    transport = Transport(clock, [labeler])
    monkeypatch.setenv('LABELWATCH_LONGITUDINAL_SURVEY', '1')
    monkeypatch.setattr(recent_collect, 'RecentStore', lambda path: store)
    monkeypatch.setattr(recent_collect, 'HTTPTransport', lambda: nullcontext(transport))
    monkeypatch.setattr(recent_collect, 'limits', lambda: Limits(pages=6))
    monkeypatch.setattr(recent_collect, 'Collector',
                        lambda *a, **kw: Collector(*a, **(kw | {'monotonic': clock.monotonic,
                                                               'now': clock.now, 'sleep': clock.sleep})))
    seen = []

    def refuse(*args):
        seen.extend(args[2])
        raise RuntimeError('fixture survey failure')

    monkeypatch.setattr(recent_survey, 'record_round', refuse)
    monkeypatch.setattr(recent_publish, 'write_status_quietly', lambda *args: None)
    assert recent_collect.main(['--store', str(store.root), '--network']) == 0
    report = json.loads(capsys.readouterr().out)
    assert report['survey'] == {'status': 'unavailable'}
    assert report['collection']['round']['status'] == 'ran'
    assert any(page['late_by_day'] == {'2026-10-06': 1} for page in seen)
    assert store.collector_cursor(A) == '2'
    assert status(store, A)['accepted_rows'] == 1


def test_midnight_keeps_page_day_and_round_end_state_separate(tmp_path):
    from labelwatch.longitudinal import Survey

    survey = Survey(tmp_path / 'survey.sqlite')
    previous = datetime(2026, 12, 3, 23, 57, tzinfo=timezone.utc)
    received = previous + timedelta(minutes=2)
    completed = previous + timedelta(minutes=4)
    state = {'epoch': 'epoch-test', 'gaps': [], 'gap_overflow': False,
             'sources': {A: {'phase': 'established', 'provider_key': 'prior-host'}}}
    assert survey.record(previous, [], [], state)
    page = {'source': A, 'encountered_at': received.isoformat(), 'late_by_day': {'2026-10-06': 1}, 'inserted': 0}
    changed = {**state, 'sources': {A: {'phase': 'refused', 'provider_key': 'later-host'}}}
    assert survey.record(completed, [page], [A], changed)
    view = survey.read(A, now=completed)
    today, yesterday = view['polls']
    assert today['accepted_pages'] == 0 and today['failed_attempts'] == 1
    assert today['phase'] == 'refused' and today['provider_changes'] == 1
    assert yesterday['accepted_pages'] == 1 and yesterday['failed_attempts'] == 0
    assert yesterday['phase'] == 'established' and yesterday['provider_changes'] == 0
    assert yesterday['sampled_at'] == '2026-12-03T23:57:00.000000Z'
    assert view['encounters'][0]['encounter_day'] == '2026-12-03'
