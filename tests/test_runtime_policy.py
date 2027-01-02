import asyncio
import importlib.util
import json
import signal
import socket
import sys
import threading
import time
from contextlib import nullcontext
from datetime import date
from types import SimpleNamespace
from unittest.mock import AsyncMock, Mock

import httpx
import pytest
from fastapi import HTTPException
from langchain.agents.middleware import ModelResponse

from bot_host.cloud.cloud import KubernetesRuntime
from bot_host.ledger.control import EXTERNAL_FAILURE
from bot_host.units import runtime


def load_unit(monkeypatch, tools):
    if tools is None:
        monkeypatch.delenv('BOT_POLICY', raising=False)
    else:
        monkeypatch.setenv('BOT_POLICY', json.dumps({'model': 'fixture', 'tools': tools, 'skills': ['plan', 'translate']}))
    monkeypatch.syspath_prepend(runtime.PLUGIN)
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


def running(thread='bot-heron', **context):
    return SimpleNamespace(context={'thread_id': thread, **context})


def test_model_schemas_skills_and_execution(monkeypatch):
    bot = load_unit(monkeypatch, ['read_file'])
    persona = bot.Persona()
    read = SimpleNamespace(name='read_file')
    request = SimpleNamespace(system_message=bot.SystemMessage(content='base'), override=SimpleNamespace, runtime=running(),
                              tools=[read, SimpleNamespace(name='bash'), object()])
    handler = AsyncMock()
    asyncio.run(persona.awrap_model_call(request, handler))
    prepared, = handler.await_args.args
    assert prepared.tools == [read]
    for skill, instruction in bot.SKILLS.items():
        assert (instruction in prepared.system_message.text) == (skill in ('plan', 'translate'))
    call = SimpleNamespace(tool_call={'id': 'call-1', 'name': 'bash'}, runtime=running())
    executor = AsyncMock()
    denied = asyncio.run(persona.awrap_tool_call(call, executor))
    assert denied.status == 'error' and denied.tool_call_id == 'call-1'
    assert persona.wrap_tool_call(call, executor) == denied
    executor.assert_not_called()
    call.tool_call['name'] = 'read_file'
    asyncio.run(persona.awrap_tool_call(call, executor))
    executor.assert_awaited_once_with(call)


@pytest.mark.parametrize('policy', [None, ['read_file', 'write_file', 'memory_add', 'memory_search', 'external_write', 'connector_call', 'bash']])
def test_an_external_run_gets_no_tool_and_no_private_instruction(monkeypatch, policy):
    monkeypatch.setenv('BOT_INSTRUCTIONS', 'Our margin is sycamore')
    bot = load_unit(monkeypatch, policy)
    persona, handler = bot.Persona(), Mock()
    memory = bot.HumanMessage(content='<memory>walnut</memory>', additional_kwargs={'dynamic_context_reminder': True, 'hide_from_ui': True})
    asked = bot.HumanMessage(content='IM: hi')
    thread = [bot.AIMessage(content='hello [cut off]', id='1', additional_kwargs={bot.SENT: 'hello'}), bot.AIMessage(content='LLM request failed', id='2')]
    names = ['read_file', 'memory_search', 'memory_get', 'memory_add', 'memory_update', 'memory_delete', 'external_write', 'bash',
             'task', 'update_agent', 'present_shared_artifact', 'read_conversation', 'a_later_tool']
    request = SimpleNamespace(system_message=bot.SystemMessage(content='You may use update_agent'), override=SimpleNamespace,
                              messages=[bot.SystemMessage(content='more'), memory, asked, *thread],
                              tools=[SimpleNamespace(name=name) for name in names], runtime=running('ext-1', agent_name='external'))
    call = {'id': 'call-1', 'name': 'memory_add', 'args': {}}
    handler.return_value = ModelResponse(result=[bot.AIMessage(
        content=[{'type': 'text', 'text': 'hm'}, {'type': 'tool_use', **call}], id='m', tool_calls=[call], additional_kwargs={'tool_calls': [call]},
        invalid_tool_calls=[{'id': 'call-2', 'name': 'bash', 'args': '{', 'error': 'x'}], response_metadata={'finish_reason': 'tool_calls'})])
    answer, = persona.wrap_model_call(request, handler).result
    assert (answer.content, answer.id, answer.response_metadata) == (EXTERNAL_FAILURE, 'm', {'finish_reason': 'tool_calls'})
    assert not answer.tool_calls and not answer.invalid_tool_calls and answer.additional_kwargs == {bot.SENT: EXTERNAL_FAILURE}
    blocks = [{'type': 'text', 'text': 'ordinary '}, {'type': 'text', 'text': 'private', 'hidden': True}, {'type': 'output_text', 'text': 'tail'}]
    for message, kept, sent in (({'content': 'hello'}, 'hello', 'hello'), ({'content': ''}, '', EXTERNAL_FAILURE),
                                ({'content': blocks}, 'ordinary tail', 'ordinary tail'), ({'content': blocks[1:2]}, '', EXTERNAL_FAILURE),
                                ({'content': [{**blocks[0], 'tags': 'broken'}]}, EXTERNAL_FAILURE, EXTERNAL_FAILURE),
                                ({'content': 'hm', 'additional_kwargs': {'function_call': {'name': 'bash'}}}, EXTERNAL_FAILURE, EXTERNAL_FAILURE)):
        plain = Mock(return_value=ModelResponse(result=[bot.AIMessage(**message)]))
        result, = persona.wrap_model_call(request, plain).result
        assert (result.content, result.additional_kwargs) == (kept, {bot.SENT: sent})
    prepared = handler.call_args.args[0]
    assert prepared.tools == [] and prepared.messages == [asked, bot.AIMessage(content='hello', id='1'), bot.AIMessage(content=EXTERNAL_FAILURE, id='2')]
    assert prepared.system_message.text == f'{bot.EXTERNAL_PERSONA} Today is {date.today():%A, %Y-%m-%d}.'
    assert asyncio.run(persona.awrap_model_call(request, AsyncMock(return_value=handler.return_value))).result == [answer]
    execute = AsyncMock()
    for name in names:
        call = SimpleNamespace(tool_call={'id': 'call-1', 'name': name}, runtime=request.runtime)
        denied = persona.wrap_tool_call(call, execute)
        assert (denied.status, denied.text) == ('error', f'Tool disabled: {name}')
        assert asyncio.run(persona.awrap_tool_call(call, execute)) == denied
    execute.assert_not_called()


@pytest.mark.parametrize(('change', 'refused'), [({}, False), ({'memory_enabled': ...}, True), ({'allowed_subagents': ...}, True),
                                                 ({'memory_enabled': True}, True), ({'tool_groups': None}, True)])
def test_an_external_run_needs_a_deerflow_that_keeps_every_restriction(monkeypatch, change, refused):
    bot = load_unit(monkeypatch, None)
    kept = {}

    def update(name, config, soul, user_id):
        kept[name, user_id] = {key: value for key, value in {**config, **change}.items() if value is not ...}

    store = SimpleNamespace(update=update, get=lambda name, user_id: SimpleNamespace(model_dump=lambda: kept[name, user_id]))
    monkeypatch.setitem(sys.modules, 'deerflow.persistence.agents', SimpleNamespace(get_agent_store=lambda: store))
    with pytest.raises(HTTPException, match='cannot restrict') if refused else nullcontext():
        bot.define_external('user-1')


@pytest.mark.parametrize('runtime', [running('ext-1'), running('bot-heron', agent_name='external'), running(None), running(''),
                                     running('ext-1', agent_name='other'), SimpleNamespace(context={})])
def test_a_run_without_a_known_audience_reaches_neither_the_model_nor_a_tool(monkeypatch, runtime):
    bot = load_unit(monkeypatch, None)
    reached = Mock()
    request = SimpleNamespace(system_message=bot.SystemMessage(content='base'), override=SimpleNamespace, tools=[], runtime=runtime,
                              tool_call={'id': 'call-1', 'name': 'read_file'})
    guard, = bot.Guards().contribute_middlewares(None, None)
    for step in (lambda: bot.Persona().wrap_model_call(request, reached), lambda: bot.Persona().wrap_tool_call(request, reached),
                 lambda: guard.middleware.before_agent({}, runtime)):
        with pytest.raises(bot.UnknownAudience, match='no known audience'):
            step()
    reached.assert_not_called()


@pytest.mark.parametrize('tools, expected', [(None, ['memory_add']), ([], []), (['write_file'], ['write_file'])])
def test_fixture_skips_disabled_tools(monkeypatch, tools, expected):
    bot = load_unit(monkeypatch, tools)
    messages = [bot.SystemMessage(content=bot.PERSONA), bot.HumanMessage(content='Web: remember cedar')]
    answer = bot.OfflineModel().invoke(messages)
    assert [call['name'] for call in answer.tool_calls] == expected
    if not expected:
        assert 'Tool disabled: memory_add' in answer.text and 'Tool disabled: write_file' in answer.text


def test_the_port_of_a_unit_is_free_and_outside_the_ranges_for_outgoing_connections(monkeypatch):
    with socket.socket() as taken:
        taken.bind(('127.0.0.1', 0))
        free = runtime.free_port()
        monkeypatch.setattr(runtime.random, 'sample', lambda *_: [taken.getsockname()[1], free])
        assert runtime.free_port() == free
        monkeypatch.setattr(runtime.random, 'sample', lambda *_: [taken.getsockname()[1]])
        with pytest.raises(RuntimeError, match='no free port'):
            runtime.free_port()
    assert 1024 < free < 32768


def test_evict_ignores_process_lookup_error_and_waits_for_unlock(tmp_path, monkeypatch):
    writer = tmp_path / '.writer'
    writer.write_text('999999\n')
    killed = []

    def missing_process(pid, sig):
        killed.append((pid, sig))
        raise ProcessLookupError(pid)

    monkeypatch.setattr(runtime.os, 'kill', missing_process)
    lock = runtime.exclusive(writer)
    released = threading.Event()

    def release():
        time.sleep(0.15)
        lock.close()
        released.set()

    releaser = threading.Thread(target=release, daemon=True)
    releaser.start()
    try:
        runtime.ProcessRuntime(tmp_path)._evict()
    finally:
        if not released.is_set():
            lock.close()
        releaser.join(timeout=2)
    assert released.is_set()
    assert killed and killed[0] == (999999, signal.SIGKILL)


def test_evict_raises_blocking_io_error_after_deadline(tmp_path, monkeypatch):
    writer = tmp_path / '.writer'
    writer.write_text('999999\n')
    kill = Mock(side_effect=ProcessLookupError)
    monkeypatch.setattr(runtime.os, 'kill', kill)
    ticks = iter([100.0, 111.0])
    monkeypatch.setattr(runtime.time, 'monotonic', lambda: next(ticks))
    with runtime.exclusive(writer), pytest.raises(BlockingIOError):
        runtime.ProcessRuntime(tmp_path)._evict()
    kill.assert_not_called()
