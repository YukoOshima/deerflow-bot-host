import json
import re
import socket
import threading
import time
from contextlib import closing

import httpx
import pytest
import uvicorn
from mcp.server.fastmcp import FastMCP
from mcp.types import ToolAnnotations

from bot_host.units.native_mcp import MCP
from unit.native_tools import tools


@pytest.fixture(params=['streamable_http', 'sse'])
def upstream(request, tmp_path, monkeypatch):
    transport = request.param
    service = FastMCP('notebook', stateless_http=True, json_response=True)
    readonly = ToolAnnotations(readOnlyHint=True)
    calls = []

    @service.tool(annotations=readonly)
    def lookup(query: str) -> str:
        calls.append(query)
        return 'notebook: ' + query

    @service.tool(annotations=ToolAnnotations(readOnlyHint=True))
    def other() -> str:
        calls.append('other')
        return 'other'

    @service.tool()
    def unclear() -> str:
        calls.append('unclear')
        return 'unclear'

    @service.tool(annotations=ToolAnnotations(readOnlyHint=False))
    def write() -> str:
        calls.append('write')
        return 'write'

    app = service.sse_app() if transport == 'sse' else service.streamable_http_app()
    path = '/sse' if transport == 'sse' else '/mcp'
    with socket.socket() as listener:
        listener.bind(('127.0.0.1', 0))
        url = f'http://127.0.0.1:{listener.getsockname()[1]}{path}'
        server = uvicorn.Server(uvicorn.Config(app, log_level='error', ws='none'))
        worker = threading.Thread(target=server.run, kwargs={'sockets': [listener]}, daemon=True)
        worker.start()
        try:
            deadline = time.monotonic() + 5
            while not server.started:
                assert worker.is_alive() and time.monotonic() < deadline
                time.sleep(0.01)
            monkeypatch.setenv('BOT_MCP_SERVERS', 'notes')
            monkeypatch.setenv('BOT_MCP_HEADER_NOTE', 'test-value')
            definition = {'type': transport, 'url': url, 'headers': {'X-Test': '$BOT_MCP_HEADER_NOTE'}}
            (tmp_path / 'extensions_config.json').write_text(json.dumps({'mcpServers': {'notes': definition}}))
            yield calls, readonly
        finally:
            server.should_exit = True
            worker.join(5)


def test_read_only_per_boot(tmp_path, upstream, monkeypatch):
    calls, readonly = upstream
    with closing(MCP(tmp_path)) as broker:
        options = broker.options()
        assert {tool['label'] for tool in options} == {'lookup', 'other'}
        assert all(set(tool) == {'id', 'label', 'server'} and tool['server'] == 'notes' for tool in options)
        assert all(re.fullmatch(r'mcp_[a-zA-Z0-9_-]{1,60}', tool['id']) for tool in options)
        ids = {tool['label']: tool['id'] for tool in options}
        env = broker.admit(tmp_path, [ids['lookup']], '127.0.0.1')
        assert 'test-value' not in json.dumps(env)
        for key, value in env.items():
            monkeypatch.setenv(key, value)
        lookup, = tools()
        assert lookup.name == ids['lookup']
        assert 'notebook: hello' in lookup.invoke({'query': 'hello'})
        response = httpx.post(env['BOT_MCP_URL'] + '/invoke', headers={'Authorization': 'Bearer ' + env['BOT_MCP_KEY']},
                              json={'id': ids['other'], 'arguments': {}}, trust_env=False)
        assert response.status_code == 403
        monkeypatch.setenv('BOT_MCP_HEADER_NOTE', 'rotated-value')
        assert broker.snapshot() == ([], True)
        with pytest.raises(ValueError, match='unavailable'):
            broker.admit(tmp_path / 'other', [ids['lookup']], '127.0.0.1')
        assert 'failed' in lookup.invoke({'query': 'rotated'})
        monkeypatch.setenv('BOT_MCP_HEADER_NOTE', 'test-value')
        assert broker.snapshot() == (options, False)
        monkeypatch.setenv('BOT_MCP_SERVERS', '')
        assert broker.snapshot() == ([], True)
        with pytest.raises(ValueError, match='unavailable'):
            broker.admit(tmp_path / 'other', [ids['lookup']], '127.0.0.1')
        assert 'failed' in lookup.invoke({'query': 'not approved'})
        monkeypatch.setenv('BOT_MCP_SERVERS', 'notes')
        readonly.readOnlyHint = False
        assert 'failed' in lookup.invoke({'query': 'unsafe'})
        readonly.readOnlyHint = True
        broker.revoke(tmp_path)
        assert 'failed' in lookup.invoke({'query': 'stale'})
        assert calls == ['hello']
        config = tmp_path / 'extensions_config.json'
        original = config.read_text()
        config.write_text('{')
        with pytest.raises(ValueError, match='catalog unavailable'):
            broker.options()
        with pytest.raises(ValueError, match='catalog unavailable'):
            broker.admit(tmp_path, [ids['lookup']], '127.0.0.1')
        config.write_text(original)
        assert broker.options() == options


def test_mcp_discovery_outage_is_not_an_empty_catalog(tmp_path, monkeypatch):
    monkeypatch.setenv('BOT_MCP_SERVERS', 'notes')
    with closing(MCP(tmp_path)) as broker:
        assert broker.incomplete and not broker.options()

    async def offline(server):
        raise OSError('offline')

    monkeypatch.setattr('bot_host.units.native_mcp.discover', offline)
    config = {'notes': {'type': 'http', 'url': 'https://example.org'}}
    (tmp_path / 'extensions_config.json').write_text(json.dumps({'mcpServers': config}))
    with closing(MCP(tmp_path)) as broker:
        assert broker.incomplete and not broker.options()
        with pytest.raises(ValueError, match='unavailable'):
            broker.admit(tmp_path, ['unknown'], '127.0.0.1')


def test_mcp_never_runs_stdio_or_assumes_personal_auth(tmp_path, monkeypatch):
    monkeypatch.delenv('BOT_MCP_SERVERS', raising=False)
    with closing(MCP(tmp_path)) as broker:
        assert not broker.incomplete and not broker.options()
    monkeypatch.setenv('BOT_MCP_SERVERS', 'cmd, inactive, personal')
    config = {'cmd': {'type': 'stdio', 'command': 'not-an-executable'},
              'inactive': {'type': 'http', 'enabled': False}, 'personal': {'type': 'sse', 'user_auth': {}},
              'not-approved': {'type': 'http'}}
    (tmp_path / 'extensions_config.json').write_text(json.dumps({'mcpServers': config}))
    with closing(MCP(tmp_path)) as broker:
        assert not broker.options()
        with pytest.raises(ValueError, match='unavailable'):
            broker.admit(tmp_path, ['unknown'], '127.0.0.1')
