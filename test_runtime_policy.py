import asyncio
import importlib.util
import json
from types import SimpleNamespace
from unittest.mock import AsyncMock, Mock

import httpx
import pytest

import runtime
from cloud import KubernetesRuntime


def load_unit(monkeypatch, tools):
    if tools is None:
        monkeypatch.delenv('BOT_POLICY', raising=False)
    else:
        monkeypatch.setenv('BOT_POLICY', json.dumps({'model': 'fixture', 'tools': tools, 'skills': ['plan', 'translate']}))
    spec = importlib.util.spec_from_file_location('policy_bot', runtime.PLUGIN / 'bot.py')
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


def test_every_sqlite_writer_must_confirm_wal_full_on_each_boot(tmp_path):
    unit = runtime.ProcessRuntime(tmp_path)
    unit.headers = {}
    writers = dict.fromkeys(('application', 'checkpointer', 'store', 'sync-0'), 'wal/full')
    with httpx.Client(base_url='http://unit', transport=httpx.MockTransport(lambda request: httpx.Response(200, json=report))) as unit.client:
        report = {**writers, 'sync-1': 'wal/full'}
        unit._verify_sqlite()
        assert unit.sqlite == report
        for report in [None, {}, {'application': 'wal/full'}, {**writers, 'application': 'wal/normal'},
                       {**writers, 'sync-1': 'wal/normal'}, {**writers, 'store': 'memory/full'}]:
            with pytest.raises(RuntimeError, match='SQLite writers must report wal/full'):
                unit._verify_sqlite()


def test_service_admission_tracks_each_policy(tmp_path, monkeypatch):
    proxy = Mock(model='demo', port=9001)
    monkeypatch.setattr(runtime.model_proxy, 'shared', lambda: proxy)
    unit = runtime.ProcessRuntime(tmp_path)
    unit.sentinel = Mock(port=9002)
    unit.policy = {'model': 'fixture', 'tools': []}
    env = {}
    assert unit._brokered(env) == () and not env
    unit.sentinel.admit.assert_not_called()
    proxy.admit.assert_not_called()
    unit.policy = {'model': 'host', 'tools': ['external_write']}
    assert unit._brokered(env) == runtime.MODEL_CONFIG
    assert env['MODEL_KEY'] == proxy.admit.return_value and env['WRITE_KEY'] == unit.sentinel.admit.return_value
    unit.policy = None
    assert unit._brokered({}) == runtime.MODEL_CONFIG
    assert proxy.admit.call_count == unit.sentinel.admit.call_count == 2


def test_required_model_fails_closed(tmp_path, monkeypatch):
    monkeypatch.setattr(runtime.model_proxy, 'shared', lambda: None)
    unit = runtime.ProcessRuntime(tmp_path)
    unit.policy = {'model': 'host', 'tools': []}
    with pytest.raises(RuntimeError, match='host model'):
        unit._brokered({})
    with pytest.raises(RuntimeError, match='host model'):
        KubernetesRuntime._brokered(unit, {})
    unit.policy['model'] = 'default'
    assert unit._brokered({}) == ()


def test_model_schemas_skills_and_execution(monkeypatch):
    bot = load_unit(monkeypatch, ['read_file'])
    persona = bot.Persona()
    read = SimpleNamespace(name='read_file')
    request = SimpleNamespace(system_message=bot.SystemMessage(content='base'), override=SimpleNamespace,
                              tools=[read, SimpleNamespace(name='bash'), object()])
    handler = AsyncMock()
    asyncio.run(persona.awrap_model_call(request, handler))
    prepared, = handler.await_args.args
    assert prepared.tools == [read]
    for skill, instruction in bot.SKILLS.items():
        assert (instruction in prepared.system_message.text) == (skill in ('plan', 'translate'))
    call = SimpleNamespace(tool_call={'id': 'call-1', 'name': 'bash'})
    executor = AsyncMock()
    denied = asyncio.run(persona.awrap_tool_call(call, executor))
    assert denied.status == 'error' and denied.tool_call_id == 'call-1'
    assert persona.wrap_tool_call(call, executor) == denied
    executor.assert_not_called()
    call.tool_call['name'] = 'read_file'
    asyncio.run(persona.awrap_tool_call(call, executor))
    executor.assert_awaited_once_with(call)


@pytest.mark.parametrize('tools, expected', [(None, ['memory_add']), ([], []), (['write_file'], ['write_file'])])
def test_fixture_skips_disabled_tools(monkeypatch, tools, expected):
    bot = load_unit(monkeypatch, tools)
    messages = [bot.SystemMessage(content=bot.PERSONA), bot.HumanMessage(content='Web: remember cedar')]
    answer = bot.OfflineModel().invoke(messages)
    assert [call['name'] for call in answer.tool_calls] == expected
    if not expected:
        assert 'Tool disabled: memory_add' in answer.text and 'Tool disabled: write_file' in answer.text
