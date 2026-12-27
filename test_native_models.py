import os

import httpx
import pytest
from langchain_core.messages import AIMessage, HumanMessage, ToolMessage

from fake_provider import FakeProvider
from native_models import Models, encode_answer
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


def test_provider_safety_stop_prevents_tool_dispatch(catalog, monkeypatch):
    from deerflow.agents.middlewares.safety_finish_reason_middleware import (
        SafetyFinishReasonMiddleware,
    )

    models, provider = catalog
    for key, value in models.admit('unit', 'primary', '127.0.0.1').items():
        monkeypatch.setenv(key, value)
    provider.answer = lambda body: (FakeProvider.answer(body)[0], 'content_filter')
    model = NativeModel().bind_tools([{'name': 'write_file', 'description': 'Write text', 'parameters': {'type': 'object'}}])
    answer = model.invoke('IM: note partial')
    assert answer.response_metadata['finish_reason'] == 'content_filter'
    assert answer.response_metadata['model_name'] == 'provider-name'
    update = SafetyFinishReasonMiddleware().after_model({'messages': [answer]}, None)
    repaired, = update['messages']
    assert repaired.additional_kwargs['safety_termination']['suppressed_tool_call_names'] == ['write_file']
    assert not repaired.tool_calls and not repaired.invalid_tool_calls and 'tool_calls' not in repaired.additional_kwargs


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
