import os
import signal
import time
from concurrent.futures import ThreadPoolExecutor

import httpx
import pytest
from langchain_core.messages import (
    AIMessage,
    AIMessageChunk,
    HumanMessage,
    ToolMessage,
    message_chunk_to_message,
)

from bot_host.units import native_models
from bot_host.units.native_models import Models, encode_answer, stream_frames
from drills.fake_provider import FakeProvider
from drills.fixtures import until
from unit.native_model import NativeModel


@pytest.fixture
def catalog(tmp_path, monkeypatch):
    provider = FakeProvider()
    monkeypatch.delenv('BOT_TEST_PROFILE_KEY', raising=False)
    monkeypatch.setenv('DEER_FLOW_HOME', str(tmp_path / 'backend/.deer-flow'))
    (tmp_path / '.env').write_text('BOT_TEST_PROFILE_KEY=local-test-value')
    (tmp_path / 'config.yaml').write_text(f'''config_version: 70
sandbox: {{use: 'deerflow.sandbox.local:LocalSandboxProvider'}}
models:
  - name: primary
    use: langchain_openai:ChatOpenAI
    display_name: 测试模型
    model: provider-name
    api_key: $BOT_TEST_PROFILE_KEY
    base_url: {provider.url}
    max_retries: 0
  - name: alt
    use: langchain_openai:ChatOpenAI
    model: another
    api_key: $BOT_TEST_PROFILE_KEY
    base_url: {provider.url}
''')
    try:
        models = Models(tmp_path)
        try:
            yield models, provider
        finally:
            models.close()
    finally:
        provider.close()


def test_catalog_includes_enabled_managed_profiles_without_credentials(catalog):
    from deerflow.config.managed_models import ManagedModel, ManagedModelStore

    models, provider = catalog
    assert os.getsid(models.worker.pid) == models.worker.pid
    expected = [{'id': 'primary', 'label': '测试模型'}, {'id': 'alt', 'label': 'alt'}]
    assert models.options() == expected
    store = ManagedModelStore()
    for name in ('managed', 'disabled'):
        store.save(ManagedModel(name=name, model='managed-provider', base_url=provider.url, display_name=name,
                                enabled=name == 'managed'), expected_revision=None)
    assert models.options() == [*expected, {'id': 'managed', 'label': 'managed'}]
    assert 'BOT_TEST_PROFILE_KEY' not in os.environ
    with pytest.raises(ValueError, match='unavailable'):
        models.admit('unit', 'disabled', '127.0.0.1')


def test_a_timed_out_worker_is_replaced_without_its_grants(catalog, monkeypatch):
    models, _ = catalog
    expected = models.options()
    stale = models.admit('unit', 'primary', '127.0.0.1')
    stuck = models.worker
    os.kill(stuck.pid, signal.SIGSTOP)
    with monkeypatch.context() as short:
        short.setattr(native_models, 'REQUEST_TIMEOUT', .2)
        with pytest.raises(RuntimeError, match='timed out'):
            models.options()
    assert stuck.returncode == -signal.SIGKILL
    models.revoke('unit')
    assert models.worker is stuck
    assert models.options() == expected and models.worker is not stuck
    fresh = models.admit('unit', 'primary', '127.0.0.1')
    assert fresh['BOT_NATIVE_KEY'] != stale['BOT_NATIVE_KEY']
    for env, status in ((stale, 401), (fresh, 400)):
        reply = httpx.post(fresh['BOT_NATIVE_URL'], headers={'Authorization': 'Bearer ' + env['BOT_NATIVE_KEY']}, json={},
                           trust_env=False)
        assert reply.status_code == status
    models.worker.kill()
    models.worker.wait(timeout=5)
    assert models.options() == expected


def test_close_ends_a_waiting_request_and_prevents_a_new_worker(catalog):
    models, _ = catalog
    stuck = models.worker
    os.kill(stuck.pid, signal.SIGSTOP)
    with ThreadPoolExecutor() as pool:
        waiting = pool.submit(models.options)
        until(models.lock.locked, timeout=5)
        started = time.monotonic()
        models.close()
        with pytest.raises(RuntimeError, match='unavailable|closed'):
            waiting.result(timeout=5)
    assert time.monotonic() - started < 10 and stuck.poll() is not None
    with pytest.raises(RuntimeError, match='closed'):
        models.options()
    models.revoke('unit')
    assert models.worker is stuck


def test_model_binding_message_roundtrip_and_revocation(catalog, monkeypatch):
    models, provider = catalog
    env = models.admit('unit', 'primary', '127.0.0.1')
    assert 'local-test-value' not in str(env)
    for key, value in env.items():
        monkeypatch.setenv(key, value)
    model = NativeModel().bind_tools([{'name': 'write_file', 'description': 'Write text', 'parameters': {'type': 'object'}}])
    question = HumanMessage(content='IM: note cedar')
    first = model.invoke([question])
    call, = first.tool_calls
    assert call['name'] == 'write_file' and call['args']['content'] == 'cedar'
    answer = model.invoke([question, first, ToolMessage(content='ok', tool_call_id=call['id'])])
    assert 'ok' in answer.text
    for _, headers, body in provider.seen:
        assert headers['Authorization'] == 'Bearer local-test-value'
        assert body['model'] == 'provider-name'
        assert body['tools'][0]['function']['name'] == 'write_file'
    provider.fail = 401
    with pytest.raises(httpx.HTTPStatusError) as failed:
        model.invoke('hello')
    assert failed.value.response.status_code == 502 and 'local-test-value' not in failed.value.response.text
    models.admit('unit', 'alt', '127.0.0.1')
    with pytest.raises(httpx.HTTPStatusError) as expired:
        model.invoke('hello')
    assert expired.value.response.status_code == 401
    models.revoke('unit')


def test_termination_metadata_excludes_provider_diagnostics():
    fields = {'finish_reason': 'length', 'stop_reason': 'max_tokens', 'model_name': 'model'}
    answer = AIMessage(content='partial', response_metadata={**fields, 'headers': {'test': 'private'}, 'request_id': 'private'})
    assert AIMessage.model_validate_json(encode_answer(answer)).response_metadata == fields
    answer.response_metadata = {'status': 'incomplete', 'incomplete_details': {'reason': 'content_filter', 'other': 'private'}}
    assert AIMessage.model_validate_json(encode_answer(answer)).response_metadata == {'finish_reason': 'content_filter'}


@pytest.mark.parametrize('stream', [False, True])
def test_provider_safety_stop_prevents_tool_dispatch(catalog, monkeypatch, stream):
    from deerflow.agents.middlewares.safety_finish_reason_middleware import (
        SafetyFinishReasonMiddleware,
    )

    models, provider = catalog
    for key, value in models.admit('unit', 'primary', '127.0.0.1').items():
        monkeypatch.setenv(key, value)
    provider.answer = lambda body: (FakeProvider.answer(body)[0], 'content_filter')
    model = NativeModel().bind_tools([{'name': 'write_file', 'description': 'Write text', 'parameters': {'type': 'object'}}])
    answer = model.invoke('IM: note partial', stream=stream)
    assert bool(provider.seen[-1][2].get('stream')) == stream
    assert answer.response_metadata['finish_reason'] == 'content_filter'
    assert answer.response_metadata['model_name'] == 'provider-name'
    update = SafetyFinishReasonMiddleware().after_model({'messages': [answer]}, None)
    repaired, = update['messages']
    assert repaired.additional_kwargs['safety_termination']['suppressed_tool_call_names'] == ['write_file']
    assert not repaired.tool_calls and not repaired.invalid_tool_calls and 'tool_calls' not in repaired.additional_kwargs


def test_live_stream_delivers_text_before_finish_and_revokes_inflight(catalog, monkeypatch):
    models, provider = catalog
    for key, value in models.admit('unit', 'primary', '127.0.0.1').items():
        monkeypatch.setenv(key, value)
    provider.answer = lambda body: ({'role': 'assistant', 'content': '你好\u2028🌲'}, 'stop')
    for revoke in (False, True):
        provider.gate.clear()
        output = NativeModel().stream('hello')
        with ThreadPoolExecutor() as pool:
            try:
                first = pool.submit(next, output).result(timeout=10)
                assert first.text == '你好\u2028🌲' and 'finish_reason' not in first.response_metadata
                assert provider.seen[-1][2]['stream']
                if revoke:
                    models.revoke('unit')
                    with pytest.raises((httpx.RemoteProtocolError, httpx.ReadError)):
                        pool.submit(list, output).result(timeout=5)
            finally:
                provider.gate.set()
            if not revoke:
                final = message_chunk_to_message(first + list(output))
                assert final.text == first.text and final.response_metadata['finish_reason'] == 'stop'


def test_stream_errors_are_not_partial_success(catalog, monkeypatch):
    models, provider = catalog
    for key, value in models.admit('unit', 'primary', '127.0.0.1').items():
        monkeypatch.setenv(key, value)
    provider.fail = 401
    with pytest.raises(httpx.HTTPStatusError) as failure:
        list(NativeModel().stream('hello'))
    assert failure.value.response.status_code == 502
    provider.fail = None
    provider.cut = True
    with pytest.raises((httpx.RemoteProtocolError, httpx.ReadError)):
        list(NativeModel().stream('hello'))


def test_stream_frame_budget_fallback_and_split_tool_calls(monkeypatch):
    class Model:
        def stream(self, messages, stop):
            yield from messages

    fallback, = stream_frames(Model(), [AIMessage(content='answer')], None)
    assert AIMessageChunk.model_validate_json(fallback).chunk_position == 'last'
    metadata = {'finish_reason': 'content_filter', 'headers': {'other': 'private'}}
    chunks = [AIMessageChunk(content='', tool_call_chunks=[{'index': 0, 'id': '1', 'name': 'lookup', 'args': '{"key":'}]),
              AIMessageChunk(content='', tool_call_chunks=[{'index': 0, 'args': '"value"}'}], response_metadata=metadata),
              AIMessageChunk(content='', response_metadata=metadata, chunk_position='last')]
    frames = list(stream_frames(Model(), chunks, None))
    first, *rest = [AIMessageChunk.model_validate_json(frame) for frame in frames]
    final = message_chunk_to_message(first + rest)
    assert final.tool_calls[0]['args'] == {'key': 'value'}
    assert final.response_metadata == {'finish_reason': 'content_filter'}
    monkeypatch.setattr('bot_host.units.model_proxy.LIMIT', sum(map(len, frames)) - 1)
    with pytest.raises(ValueError, match='response budget'):
        list(stream_frames(Model(), chunks, None))


def test_rejects_model_override_and_provider_tools(catalog):
    models, provider = catalog
    env = models.admit('unit', 'alt', '127.0.0.1')
    headers = {'Authorization': 'Bearer ' + env['BOT_NATIVE_KEY']}
    for override in ({'model': 'primary'}, {'tools': [{'type': 'web_search'}]}):
        body = {'messages': [], 'stop': None, 'tools': [], **override}
        reply = httpx.post(env['BOT_NATIVE_URL'], headers=headers, json=body, trust_env=False)
        assert reply.status_code == 400
    models.revoke('unit')
    assert httpx.post(env['BOT_NATIVE_URL'], headers=headers, json={}, trust_env=False).status_code == 401
    assert not provider.seen
