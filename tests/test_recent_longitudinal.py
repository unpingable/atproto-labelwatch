"""Collection and survey use different authored-time admission rules."""

import json
from contextlib import nullcontext

from labelwatch.recent_collector import Collector, Limits

from test_recent_collector_bootstrap import A, Clock, Labeler, Transport, enroll, store, status


def test_receipts_keep_valid_historical_rows_without_admitting_them(store):
    from recent_survey import pending

    clock = Clock()
    clock.t = 3 * 3600
    enroll(store, A)
    store.survey_receipts = True
    labeler = Labeler(A, 4, cts={
        1: '2026-10-06T13:00:00Z',
        2: '2026-10-06T14:00:00+00:00',
        3: '2026-10-08T12:00:00Z',
        4: '2026-10-05T12:00:00Z',
    }.get)
    collector = Collector(store, Transport(clock, [labeler]), limits=Limits(pages=6),
                          monotonic=clock.monotonic, now=clock.now, sleep=clock.sleep, survey=True)
    collector.tick()
    page, = [event for event in pending(store) if event.get('late')]
    assert page['source'] == A
    assert page['at'].startswith('2026-10-08')
    assert page['late'] == {'2026-10-05': 1, '2026-10-06': 2}
    assert page['inserted'] == 1
    assert status(store, A)['accepted_rows'] == 1
    assert status(store, A)['late_skipped'] == 2
    assert status(store, A)['pre_epoch_skipped'] == 1
    assert store.collector_cursor(A) == '4'
    assert 'uri' not in page


def test_survey_reserve_refusal_leaves_receipts_deliverable(store, monkeypatch, tmp_path, capsys):
    import recent_collect
    import recent_publish
    from labelwatch.longitudinal import Survey
    from recent_survey import drain, pending

    clock = Clock()
    clock.t = 3 * 3600
    enroll(store, A)
    labeler = Labeler(A, 2, cts=lambda i: '2026-10-06T13:00:00Z' if i == 1 else '2026-10-08T12:00:00Z')
    transport = Transport(clock, [labeler])
    path = tmp_path / 'survey.sqlite'
    monkeypatch.setenv('LABELWATCH_LONGITUDINAL_SURVEY', '1')
    identity = Survey.initialize(path)
    monkeypatch.setenv('LABELWATCH_SURVEY_DB', str(path))
    monkeypatch.setenv('LABELWATCH_SURVEY_ID', identity)
    store.survey_receipts = True
    monkeypatch.setattr(recent_collect, 'RecentStore', lambda path: store)
    monkeypatch.setattr(recent_collect, 'HTTPTransport', lambda: nullcontext(transport))
    monkeypatch.setattr(recent_collect, 'limits', lambda: Limits(pages=6))
    monkeypatch.setattr(recent_collect, 'Collector', lambda *a, **kw:
                        Collector(*a, **(kw | {'monotonic': clock.monotonic,
                                               'now': clock.now, 'sleep': clock.sleep})))
    monkeypatch.setattr(recent_publish, 'write_status_quietly', lambda *args: None)
    reserve = store.admit_reserves

    def refuse_survey(*args, **kwargs):
        if kwargs.get('paths') == (path.parent,):
            raise RuntimeError('fixture survey reserve failure')
        return reserve(*args, **kwargs)

    monkeypatch.setattr(store, 'admit_reserves', refuse_survey)
    assert recent_collect.main(['--store', str(store.root), '--network']) == 0
    report = json.loads(capsys.readouterr().out)
    assert report['survey']['status'] == 'unavailable'
    assert report['collection']['round']['status'] == 'ran'
    assert any(event.get('late') == {'2026-10-06': 1} for event in pending(store))
    assert store.collector_cursor(A) == '2'
    assert status(store, A)['accepted_rows'] == 1
    assert not Survey(path).available()

    monkeypatch.setattr(store, 'admit_reserves', reserve)
    survey = Survey(path)
    assert drain(store, survey, now=clock.now())['status'] == 'recorded'
    assert survey.read(A, now=clock.now())['polls'][0]['late_rows'] == 1
    assert not pending(store)


def test_terminal_history_replay_requires_historical_identity(store):
    from recent_survey import pending

    clock = Clock()
    enroll(store, A)
    store.survey_receipts = True
    for digest, day in [('first', '2026-01-01'), ('second', '2026-02-01'), ('second', '2026-02-01')]:
        stamp = clock.now().isoformat()
        token = store.begin_source_attempt(A, stamp)
        store.accept_page([], source=A, request_cursor=None, next_cursor=None, observed_at=stamp,
                          attempt_token=token, skipped={'pre_epoch': 1}, survey_encounter=stamp,
                          survey_late={day: 1}, survey_digest=digest)
        clock.t += 120
    assert [event['late'] for event in pending(store)] == [{'2026-01-01': 1}, {'2026-02-01': 1}, {}]
