from types import SimpleNamespace
from unittest.mock import Mock

import httpx
import pytest

from bot_host.edge import consumer
from bot_host.ledger.control import Control


def run_job(monkeypatch, statuses, times, content, run=None, page=None, event=None, **options):
    replies = iter(statuses)
    clock = iter(times)
    alarm = Mock()

    def request(req):
        if req.url.path.endswith('/messages'):
            return httpx.Response(200, json=page or {'data': [{'content': {'type': 'ai', 'content': content}}]})
        return httpx.Response(200, json={'run_id': 'run-1', 'status': next(replies), **(run or {})})

    client = httpx.Client(base_url='http://unit', transport=httpx.MockTransport(request))
    monkeypatch.setattr(consumer, 'httpx', SimpleNamespace(Client=lambda **kwargs: client, TransportError=httpx.TransportError))
    monkeypatch.setattr(consumer, 'time', SimpleNamespace(monotonic=lambda: next(clock), sleep=lambda delay: None))
    monkeypatch.setattr(consumer, 'signal', SimpleNamespace(alarm=alarm))
    monkeypatch.setattr('builtins.input', lambda: 'imported')
    job = {'url': 'http://unit', 'headers': {}, 'cookies': {}, 'event': {'thread': 'bot-heron', 'run_id': 'run-1', **(event or {})}}
    return consumer.deliver({**job, **options}, watchdog=True), alarm


@pytest.mark.parametrize('blocks', [['Hello world'], ['Hello ', {'type': 'text', 'text': 'world'}]])
def test_string_items_preserve_reply_order(monkeypatch, blocks):
    outcome, _ = run_job(monkeypatch, ['success'], [0, 0], blocks)
    assert outcome == {'status': 'success', 'reply': 'Hello world'}


def test_long_running_block_reply_reaches_receipt(tmp_path, monkeypatch):
    monkeypatch.delenv('BOT_TURN_TIMEOUT', raising=False)
    blocks = [{'type': 'thinking', 'text': 'private'}, {'type': 'text', 'text': 'visible '},
              {'type': 'text', 'hidden': True, 'text': 'private'}, {'type': 'tool_call', 'text': 'private'},
              {'type': 'output_text', 'text': '结果'}]
    outcome, alarm = run_job(monkeypatch, ['pending', 'running', 'success'], [0, 0, 151, 601], blocks)
    alarm.assert_called_once_with(1920)
    store = Control(tmp_path)
    try:
        store.register('heron', 'chat')
        store.accept('chat', '1', 'hi')
        store.record_import('heron', 1, 'run-1')
        assert store.send_once('heron', 1, 'chat', run_id='run-1', **outcome).status == 'accepted'
        assert store.receipt('heron', 1)['reply'] == 'visible 结果'
        assert store.pending('heron') is None
    finally:
        store.close()


@pytest.mark.parametrize(('event', 'route'), [({}, 'admit'), ({'external': True}, 'admit-external')])
def test_an_external_message_never_uses_the_admission_of_the_owner(monkeypatch, event, route):
    asked = []

    def request(req):
        asked.append(req.url.path)
        return httpx.Response(404, json={'detail': 'Not Found'})

    client = httpx.Client(base_url='http://unit', transport=httpx.MockTransport(request))
    monkeypatch.setattr(consumer, 'httpx', SimpleNamespace(Client=lambda **kwargs: client))
    with pytest.raises(RuntimeError, match='404'):  # what a unit from before external conversations answers
        consumer.deliver({'url': 'http://unit', 'headers': {}, 'cookies': {}, 'event': {'thread': 'x', 'run_id': None, **event}})
    assert asked == ['/api/bot-unit/' + route]


def serve(monkeypatch, answers, admission=()):
    """Deliver one new message to a unit that gives these pages of messages, and these answers before it admits the Run."""
    admission, answers, asked = list(admission), list(answers), []

    def request(req):
        asked.append(req.url.path.rsplit('/', 1)[-1])
        if req.method == 'POST':
            return httpx.Response(409, text=admission.pop(0)) if admission else httpx.Response(200, json={'run_id': 'run-1'})
        if req.url.path.endswith('/messages'):
            page = answers.pop(0) if len(answers) > 1 else answers[0]
            return httpx.Response(200, json={'data': [{'content': message} for message in page]})
        return httpx.Response(200, json={'run_id': 'run-1', 'status': 'success'})

    client = httpx.Client(base_url='http://unit', transport=httpx.MockTransport(request))
    monkeypatch.setattr(consumer, 'httpx', SimpleNamespace(Client=lambda **kwargs: client, TransportError=httpx.TransportError))
    monkeypatch.setattr(consumer, 'time', SimpleNamespace(monotonic=lambda: 0, sleep=lambda delay: None))
    monkeypatch.setattr('builtins.input', lambda: 'imported')
    job = {'url': 'http://unit', 'headers': {}, 'cookies': {}, 'event': {'thread': 'bot-heron', 'run_id': None}}
    return lambda: consumer.deliver(job), asked


CALL = {'type': 'ai', 'content': '', 'tool_calls': [{'name': 'read_file', 'args': {}, 'id': '1'}]}


@pytest.mark.parametrize('early', [[], [CALL]])
def test_an_answer_that_is_stored_after_the_success_is_awaited(monkeypatch, early):
    deliver, asked = serve(monkeypatch, [early, early, [CALL, {'type': 'ai', 'content': 'late'}]])
    assert deliver() == {'status': 'success', 'reply': 'late'} and asked.count('messages') == 3


def test_only_the_messages_from_the_answer_on_are_judged(monkeypatch):
    malformed, answer = {'type': 'ai', 'content': None}, {'type': 'ai', 'content': 'ok'}
    deliver, asked = serve(monkeypatch, [[malformed, answer]])
    assert deliver() == {'status': 'success', 'reply': 'ok'} and asked.count('messages') == 1
    deliver, asked = serve(monkeypatch, [[answer, malformed]])
    with pytest.raises(RuntimeError, match='malformed'):
        deliver()
    assert asked.count('messages') == 1


def test_a_success_without_any_message_still_holds_the_queue(monkeypatch):
    deliver, asked = serve(monkeypatch, [[]])
    with pytest.raises(RuntimeError, match='missing Run-scoped response'):
        deliver()
    assert asked.count('messages') == consumer.REPLY_TRIES


def test_a_repeated_admission_waits_for_the_run_of_the_earlier_attempt(monkeypatch):
    deliver, asked = serve(monkeypatch, [[{'type': 'ai', 'content': 'ok'}]], ['Thread x already has an active run'] * 2)
    assert deliver()['reply'] == 'ok' and asked.count('admit') == 3


@pytest.mark.parametrize(('text', 'tries'), [('Thread x already has an active run', None), ('Thread changed', 1)])
def test_a_refused_admission_ends(monkeypatch, text, tries):
    deliver, asked = serve(monkeypatch, [[]], [text] * 1000)
    with pytest.raises(RuntimeError, match='409'):
        deliver()
    assert asked.count('admit') == (tries or consumer.ADMISSION_TRIES)


@pytest.mark.parametrize(('message', 'reason'), [
    ({'content': [{'type': 'thinking', 'text': 'private'}]}, 'missing visible text'), ({'content': ' '}, 'missing visible text'),
    ({}, 'malformed'), ({'content': None}, 'malformed'), ({'content': {'text': 'secret'}}, 'malformed'), ({'content': [5]}, 'malformed'),
    ({'content': [{'type': 'text', 'text': None}]}, 'malformed'), ({'content': 'late', 'response_metadata': 'broken'}, 'malformed'),
    ({'content': 'late', 'additional_kwargs': None}, 'malformed'), ({'content': 'late', 'tags': 'nostream'}, 'malformed'),
    ({'content': 'late', 'tags': {}}, 'malformed'), ({'content': 'late', 'tags': [1]}, 'malformed'), ({'content': 'late', 'hidden': 'no'}, 'malformed'),
    ({'content': 'late', 'hidden': 1}, 'malformed'), ({'content': 'late', 'hidden': 0}, 'malformed'),
    ({'content': [{'type': 'text', 'text': 'late', 'hidden': 1.0}]}, 'malformed'),
    ({'content': 'late', 'response_metadata': {'tags': False}}, 'malformed'), ({'content': 'late', 'tool_calls': 'broken'}, 'malformed'),
    ({'content': [{'type': 'text', 'text': 'late', 'tags': 'broken'}]}, 'malformed'),
])
def test_an_invalid_reply_neither_falls_back_to_earlier_text_nor_counts_as_no_answer_if_malformed(message, reason):
    with pytest.raises(RuntimeError, match=reason) as error:
        consumer.reply_text([{'content': {'type': 'ai', **fields}} for fields in ({'content': 'earlier'}, message)])
    assert isinstance(error.value, consumer.NoAnswer) == (reason != 'malformed')


def test_reconnect_uses_remaining_budget(monkeypatch):
    outcome, alarm = run_job(monkeypatch, ['success'], [599, 599], 'ok', deadline=601)
    assert outcome['reply'] == 'ok'
    alarm.assert_called_once_with(122)
    completed, alarm = run_job(monkeypatch, ['success'], [602, 602], 'finished', deadline=601)
    assert completed == {'status': 'success', 'reply': 'finished'}
    alarm.assert_called_once_with(120)
    with pytest.raises(TimeoutError):
        run_job(monkeypatch, ['running'], [602, 602], 'late', deadline=601)


def run_outage(monkeypatch, replies, *, remaining):
    clock = SimpleNamespace(now=1801 - remaining)
    reads = []

    def sleep(delay):
        clock.now += delay

    def request(req):
        timeout = req.extensions['timeout']['read']
        reads.append((req.url.path.rsplit('/', 1)[-1], round(timeout, 3)))
        reply = replies.pop(0)
        if reply == 'stall':
            clock.now += timeout
            raise httpx.ReadTimeout('stalled')
        if reply == 'drop':
            raise httpx.ConnectError('dropped')
        if reads[-1][0] == 'messages':
            return httpx.Response(200, json={'data': [{'content': {'type': 'ai', 'content': reply}}]})
        return httpx.Response(200, json={'run_id': 'run-1', 'status': reply})

    client = httpx.Client(base_url='http://unit', transport=httpx.MockTransport(request), timeout=60)
    monkeypatch.setattr(consumer, 'httpx', SimpleNamespace(Client=lambda **kwargs: client, TransportError=httpx.TransportError))
    monkeypatch.setattr(consumer, 'time', SimpleNamespace(monotonic=lambda: clock.now, sleep=sleep))
    monkeypatch.setattr('builtins.input', lambda: 'imported')
    job = {'url': 'http://unit', 'headers': {}, 'cookies': {}, 'deadline': 1801,
           'event': {'thread': 'bot-heron', 'run_id': 'run-1'}}
    try:
        outcome = consumer.deliver(job)
    except (TimeoutError, httpx.TransportError) as error:
        outcome = type(error)
    assert not replies
    return outcome, reads


@pytest.mark.parametrize('failures,remaining,polls', [
    (['drop'], .05, [60, 5]),
    (['stall'], 30, [60, 5]),
    (['drop', 'stall'], .3, [60, .2, 5]),
])
@pytest.mark.parametrize('status', ['success', 'running', 'interrupted'])
def test_outage_across_deadline_gets_one_final_status_read(monkeypatch, failures, remaining, polls, status):
    monkeypatch.delenv('BOT_TURN_TIMEOUT', raising=False)
    replies = [*failures, status] + (['done'] if status == 'success' else [])
    outcome, reads = run_outage(monkeypatch, replies, remaining=remaining)
    assert outcome == {'success': {'status': 'success', 'reply': 'done'}, 'running': TimeoutError,
                       'interrupted': {'status': 'interrupted', 'stop_reason': None}}[status]
    assert reads == [('run-1', timeout) for timeout in polls] + ([('messages', 60)] if status == 'success' else [])


@pytest.mark.parametrize('replies,remaining,polls', [
    (['drop', 'drop'], 60, [60, 5]),
    (['drop', 'drop'], .05, [60, 5]),
    (['drop'], 0, [5]),
])
def test_unanswered_status_reads_stay_bounded(monkeypatch, replies, remaining, polls):
    monkeypatch.delenv('BOT_TURN_TIMEOUT', raising=False)
    outcome, reads = run_outage(monkeypatch, replies, remaining=remaining)
    assert outcome is httpx.ConnectError
    assert reads == [('run-1', timeout) for timeout in polls]


def test_completed_reply_survives_a_dropped_messages_read_after_deadline(monkeypatch):
    monkeypatch.delenv('BOT_TURN_TIMEOUT', raising=False)
    outcome, reads = run_outage(monkeypatch, ['success', 'drop', 'done'], remaining=0)
    assert outcome == {'status': 'success', 'reply': 'done'}
    assert reads == [('run-1', 5), ('messages', 60), ('messages', 5)]
    outcome, reads = run_outage(monkeypatch, ['success', 'drop', 'drop'], remaining=0)
    assert outcome is httpx.ConnectError and len(reads) == 3


def test_turn_budget_and_watchdog_are_configurable(monkeypatch):
    monkeypatch.setenv('BOT_TURN_TIMEOUT', '3600')
    outcome, alarm = run_job(monkeypatch, ['running', 'success'], [0, 1, 3599], 'ok')
    assert outcome == {'status': 'success', 'reply': 'ok'}
    alarm.assert_called_once_with(3720)
    with pytest.raises(TimeoutError, match='3600s'):
        run_job(monkeypatch, ['running', 'running'], [0, 1, 3600], 'late')


@pytest.mark.parametrize('seconds', ['600', '0', '-1', '86401', 'invalid'])
def test_turn_budget_must_outlast_model_timeout(monkeypatch, seconds):
    monkeypatch.setenv('BOT_TURN_TIMEOUT', seconds)
    with pytest.raises(ValueError):
        consumer.turn_timeout()


HIDDEN = {'type': 'ai', 'content': 'x', 'additional_kwargs': {'tool_calls': [{'name': 'ask_clarification'}]}}


@pytest.mark.parametrize(('status', 'details', 'reason'), [
    ('error', {'run': {'error': 'Run failed.'}}, 'error/None: Run failed.'),
    ('error', {'run': {'stop_reason': 'recursion_capped'}}, 'error/recursion_capped: None'),
    ('timeout', {}, 'timeout/None: None'),
    ('success', {'content': ''}, 'success/None: missing visible text in Run-scoped response'),
    ('success', {'page': {'data': [{'content': HIDDEN}]}}, 'success/None: missing Run-scoped response'),
])
def test_only_an_external_run_that_ended_without_an_answer_is_reported_as_a_failure(monkeypatch, status, details, reason):
    details = {'content': 'ok', **details}
    outcome, _ = run_job(monkeypatch, [status], [0, 0], event={'external': True}, **details)
    assert outcome == {'status': status, 'failure': reason}
    if status == 'success':
        with pytest.raises(RuntimeError, match='missing'):
            run_job(monkeypatch, [status], [0, 0], **details)
    else:
        outcome, _ = run_job(monkeypatch, [status], [0, 0], **details)
        assert outcome == {'status': status, 'stop_reason': details.get('run', {}).get('stop_reason')}


def test_the_recorded_reason_is_bounded_and_storable():
    failure = consumer.failed({'status': 'error'}, 'odd \ud800' + 'x' * 600)['failure']
    assert failure == 'error/None: odd ?' + 'x' * 483 and len(failure) == 500


@pytest.mark.parametrize(('status', 'details'), [
    ('error', {'run': {'stop_reason': 'orphan_recovered'}}), ('interrupted', {}), ('interrupted', {'run': {'stop_reason': 'x'}}),
    ('waiting_for_input', {}), ('new-status', {}),
])
def test_an_external_run_that_was_interrupted_or_recovered_is_no_failure_of_its_message(monkeypatch, status, details):
    outcome, _ = run_job(monkeypatch, [status], [0, 0], 'ok', event={'external': True}, **details)
    assert outcome == {'status': status, 'stop_reason': details.get('run', {}).get('stop_reason')}


@pytest.mark.parametrize('details', [
    {'run': {'run_id': 'other'}}, {'page': {'data': []}}, {'page': {'data': [{'content': {'type': 'human', 'content': 'hi'}}]}},
    {'page': {'data': [{}]}}, {'page': {'detail': 'x'}}, {'page': ['x']}, {'page': {'data': [{'content': {'type': 'ai'}}]}},
    {'page': {'data': [{'content': {'type': 'ai', 'content': 'real answer', 'response_metadata': 'broken'}}]}},
])
def test_an_unusable_answer_about_an_external_run_holds_its_message(monkeypatch, details):
    with pytest.raises((RuntimeError, KeyError, TypeError)) as error:
        run_job(monkeypatch, ['success'], [0, 0], 'ok', event={'external': True}, **details)
    assert not isinstance(error.value, consumer.NoAnswer)
