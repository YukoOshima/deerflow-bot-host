from types import SimpleNamespace
from unittest.mock import Mock

import httpx
import pytest

import consumer
from control import Control


def run_job(monkeypatch, statuses, times, content, **options):
    replies = iter(statuses)
    clock = iter(times)
    alarm = Mock()

    def request(req):
        if req.url.path.endswith('/messages'):
            return httpx.Response(200, json={'data': [{'content': {'type': 'ai', 'content': content}}]})
        return httpx.Response(200, json={'run_id': 'run-1', 'status': next(replies)})

    client = httpx.Client(base_url='http://unit', transport=httpx.MockTransport(request))
    monkeypatch.setattr(consumer, 'httpx', SimpleNamespace(Client=lambda **kwargs: client))
    monkeypatch.setattr(consumer, 'time', SimpleNamespace(monotonic=lambda: next(clock), sleep=lambda delay: None))
    monkeypatch.setattr(consumer, 'signal', SimpleNamespace(alarm=alarm))
    monkeypatch.setattr('builtins.input', lambda: 'imported')
    job = {'url': 'http://unit', 'headers': {}, 'cookies': {}, 'event': {'thread': 'bot-heron', 'run_id': 'run-1'}}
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


@pytest.mark.parametrize('content', [None, {'text': 'secret'}, [{'type': 'thinking', 'text': 'private'}]])
def test_invalid_reply_never_falls_back_to_earlier_text(content):
    with pytest.raises(RuntimeError, match='missing visible text'):
        consumer.reply_text([{'content': {'type': 'ai', 'content': value}} for value in ('earlier', content)])


def test_reconnect_uses_remaining_budget(monkeypatch):
    outcome, alarm = run_job(monkeypatch, ['success'], [599, 599], 'ok', deadline=601)
    assert outcome['reply'] == 'ok'
    alarm.assert_called_once_with(122)
    completed, alarm = run_job(monkeypatch, ['success'], [602, 602], 'finished', deadline=601)
    assert completed == {'status': 'success', 'reply': 'finished'}
    alarm.assert_called_once_with(120)
    with pytest.raises(TimeoutError):
        run_job(monkeypatch, ['running'], [602, 602], 'late', deadline=601)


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
