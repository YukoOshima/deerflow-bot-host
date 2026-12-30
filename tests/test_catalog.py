import json
import socket
import threading

import pytest
import uvicorn
from mcp.server.fastmcp import FastMCP
from mcp.types import ToolAnnotations

from bot_host.edge.host import Host
from bot_host.units.catalog import Catalog
from drills.fake_provider import FakeProvider
from drills.fixtures import until


@pytest.fixture
def directory(tmp_path, monkeypatch):
    service = FastMCP('directory', stateless_http=True, json_response=True)

    @service.tool(annotations=ToolAnnotations(readOnlyHint=True))
    def lookup(city: str) -> str:
        return 'matched-' + city

    @service.tool(annotations=ToolAnnotations(readOnlyHint=True))
    def unused() -> str:
        raise AssertionError('not selected')

    server = uvicorn.Server(uvicorn.Config(service.streamable_http_app(), log_level='error', ws='none'))
    with socket.socket() as listener:
        listener.bind(('127.0.0.1', 0))
        port = listener.getsockname()[1]
        thread = threading.Thread(target=server.run, kwargs={'sockets': [listener]}, daemon=True)
        thread.start()
        try:
            until(lambda: server.started)
            url = f'http://127.0.0.1:{port}/mcp'
            (tmp_path / 'extensions_config.json').write_text(json.dumps({'mcpServers': {'directory': {'type': 'http', 'url': url}}}))
            monkeypatch.setenv('BOT_MCP_SERVERS', 'directory')
            yield tmp_path
        finally:
            server.should_exit = True
            thread.join(10)


def test_options_isolate_unavailable_picker():
    class Available:
        incomplete = False

        def snapshot(self):
            return self.options(), self.incomplete

        def options(self):
            return [{'id': 'example'}]

    class Unavailable(Available):
        def options(self):
            raise ValueError('bad catalog')

    catalog = Catalog.__new__(Catalog)
    catalog.models = catalog.mcp = Available()
    catalog.skills = Unavailable()
    assert catalog.options() == {'models': [{'id': 'example'}], 'marketplace': [], 'mcp': [{'id': 'example'}],
                                 'unavailable': ['marketplace']}
    catalog.mcp = Available()
    catalog.mcp.incomplete = True
    assert catalog.options()['unavailable'] == ['marketplace', 'mcp']
    assert catalog.options()['mcp'] == [{'id': 'example'}]
    catalog.mcp = Unavailable()
    assert catalog.options()['unavailable'] == ['marketplace', 'mcp']
    assert catalog.resolve({'model': 'deerflow:example', 'skills': []}) == {}
    with pytest.raises(ValueError, match='bad catalog'):
        catalog.resolve({'model': 'deerflow:example', 'skills': [], 'mcp': ['example']})


def test_catalog_to_gateway_and_back(directory, monkeypatch):
    provider = FakeProvider()
    monkeypatch.setenv('BOT_DEERFLOW_ROOT', str(directory))
    monkeypatch.setenv('DEER_FLOW_HOME', str(directory / 'backend/.deer-flow'))
    monkeypatch.delenv('DEER_FLOW_SKILLS_PATH', raising=False)
    skill = directory / 'skills/public/atlas'
    skill.mkdir(parents=True)
    (skill / 'SKILL.md').write_text('---\nname: atlas\ndescription: Geography\n---\nAlways consult the atlas first.')
    (directory / 'config.yaml').write_text(f'''config_version: 70
sandbox: {{use: 'deerflow.sandbox.local:LocalSandboxProvider'}}
models:
  - name: maps
    model: selected-model
    use: langchain_openai:ChatOpenAI
    api_key: fake-test-only
    base_url: {provider.url}
    max_retries: 0
''')
    service = None
    try:
        service = Host(directory / 'state', idle=2)
        options = service.execute('options')
        assert 'fake-test-only' not in str(options)
        assert options['models'][0]['id'] == 'maps'
        assert options['marketplace'][0]['id'] == 'atlas'
        lookup = next(item['id'] for item in options['mcp'] if item['label'] == 'lookup')
        config = directory / 'extensions_config.json'
        original = config.read_text()
        changed = json.loads(original)
        changed['mcpServers']['directory']['headers'] = {'X-Test': 'rotated-value'}
        config.write_text(json.dumps(changed))
        stale = service.execute('options')
        assert stale['mcp'] == [] and stale['unavailable'] == ['mcp']
        assert 'rotated-value' not in str(stale)
        config.write_text(original)
        assert service.execute('options') == options
        policy = {'avatar': 'star', 'model': 'deerflow:maps', 'skills': ['skill:atlas'], 'tools': [], 'mcp': [lookup]}
        for invalid in ({'model': 'deerflow:missing'}, {'skills': ['skill:missing']}, {'mcp': ['mcp_missing']}):
            with pytest.raises(ValueError):
                service.execute('register', 'maps', 'room', 'Reader', '', {**policy, **invalid})

        def answer(body):
            if body['messages'][-1]['role'] == 'tool':
                return {'role': 'assistant', 'content': body['messages'][-1]['content']}, 'stop'
            call = {'id': 'request', 'type': 'function', 'function': {'name': lookup, 'arguments': json.dumps({'city': 'Paris'})}}
            return {'role': 'assistant', 'content': None, 'tool_calls': [call]}, 'tool_calls'

        provider.answer = answer
        service.execute('register', 'maps', 'room', 'Reader', '', policy)
        service.execute('web', 'room', 'request', 'Paris')
        worker = service.pumps['maps']
        until(lambda: worker.error or service.store.receipt('maps', 1)['reply'], timeout=100)
        assert not worker.error, worker.error
        assert 'matched-Paris' in service.store.receipt('maps', 1)['reply']
        request = provider.seen[0][2]
        assert request['model'] == 'selected-model'
        assert 'Always consult the atlas first.' in json.dumps(request['messages'])
        assert [tool['function']['name'] for tool in request['tools']] == [lookup]
        until(lambda: worker.phase == 'stopped', timeout=60)
        assert not service.catalog.mcp.grants
        (skill / 'SKILL.md').unlink()
        service.execute('web', 'room', 'missing-skill', 'Paris')
        until(worker.recoverable, timeout=30)
        assert not service.store.pending('maps')['run_id']
        repaired = {**policy, 'skills': []}
        service.execute('update', 'maps', 'room', 'Reader', '', repaired)
        provider.fail = 401
        service.execute('retry', 'maps', 'room', worker.retry_token)
        failed = service.pumps['maps']
        until(failed.recoverable, timeout=100)
        old_run = service.store.pending('maps')['run_id']
        assert old_run and failed.error
        provider.fail = None
        provider.answer = lambda body: ({'role': 'assistant', 'content': 'recovered'}, 'stop')
        service.execute('retry', 'maps', 'room', failed.retry_token)
        worker = service.pumps['maps']
        until(lambda: worker.error or service.store.receipt('maps', 2)['reply'], timeout=100)
        assert not worker.error, worker.error
        recovered = service.store.receipt('maps', 2)
        assert recovered['run_id'] != old_run and recovered['reply'] == 'recovered'
        until(lambda: worker.phase == 'stopped', timeout=60)
        service.catalog.models.worker.kill()
        service.catalog.models.worker.wait(timeout=5)
        service.catalog.mcp.admit(worker.runtime.root, [lookup], '127.0.0.1')
        assert service.catalog.mcp.grants
        service.execute('delete', 'maps', 'room')
        assert not service.catalog.mcp.grants
        until(lambda: not service.execute('status'))
    finally:
        if service:
            service.close()
        provider.close()
