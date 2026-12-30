import os
from pathlib import Path

import httpx
import pytest

from bot_host.units import model_proxy
from bot_host.units.model_proxy import ModelProxy
from drills.fake_provider import FakeProvider

SECRET = 'provider-key-for-tests'
UNIT = Path('/units/heron')


@pytest.fixture
def provider():
    fake = FakeProvider()
    yield fake
    fake.close()


@pytest.fixture
def proxy(provider):
    server = ModelProxy(provider.url, 'model-a', SECRET)
    yield server
    server.close()


def ask(proxy, key, path='/v1/chat/completions', **body):
    request = {'model': 'model-a', 'messages': [{'role': 'user', 'content': 'hi'}], **body}
    return httpx.post(f'http://127.0.0.1:{proxy.port}{path}', json=request, trust_env=False,
                      headers={'Authorization': f'Bearer {key}', 'X-Unit': 'private'})


def test_swaps_the_key_and_forwards_no_other_unit_header(proxy, provider):
    key = proxy.admit(UNIT)
    response = ask(proxy, key)
    assert response.json()['choices'][0]['message']['content'] == 'provider reply []'
    (path, headers, _), = provider.seen
    assert path == '/v1/chat/completions' and headers['Authorization'] == 'Bearer ' + SECRET
    assert 'X-Unit' not in headers and key not in str(headers)


def test_only_live_unit_keys_reach_the_provider(proxy, provider):
    first = proxy.admit(UNIT)
    second = proxy.admit(UNIT)  # the next boot replaces the key
    other = proxy.admit(Path('/units/crane'))
    for key in ('wrong', SECRET, first):
        assert ask(proxy, key).status_code == 401
    assert httpx.post(f'http://127.0.0.1:{proxy.port}/v1/chat/completions', json={}, trust_env=False).status_code == 401
    proxy.revoke(UNIT)
    assert ask(proxy, second).status_code == 401 and not provider.seen
    assert ask(proxy, other).status_code == 200


def test_rejects_other_models_routes_and_bodies(proxy, provider):
    key = proxy.admit(UNIT)
    assert ask(proxy, key, model='model-b').status_code == 403
    for path in ('/v1/models', '/v1/files', '/v1/chat/completions/../files', '/v1/chat/completions?x=1'):
        response = httpx.Client(trust_env=False).send(httpx.Request(
            'POST', f'http://127.0.0.1:{proxy.port}', headers={'Authorization': f'Bearer {key}'}, json={'model': 'model-a'},
            extensions={'target': path.encode()}))
        assert response.status_code == 404, path
    for content, status in ((b'["model"]', 400), (b'{', 400), (b'[' * 100_000, 400), (b'{}', 403)):
        response = httpx.post(f'http://127.0.0.1:{proxy.port}/v1/chat/completions', content=content, trust_env=False,
                              headers={'Authorization': f'Bearer {key}'})
        assert response.status_code == status
    assert not provider.seen


@pytest.mark.parametrize('status', [401, 429, 500])
def test_provider_errors_keep_the_status_but_not_the_body(proxy, provider, status):
    provider.fail = status
    response = ask(proxy, proxy.admit(UNIT))
    assert response.status_code == status and SECRET not in response.text


def test_streams_as_it_arrives(proxy, provider):
    provider.gate.clear()
    url = f'http://127.0.0.1:{proxy.port}/v1/chat/completions'
    body = {'model': 'model-a', 'stream': True, 'messages': [{'role': 'user', 'content': 'hi'}]}
    with httpx.stream('POST', url, json=body, headers={'Authorization': f'Bearer {proxy.admit(UNIT)}'}, trust_env=False) as response:
        lines = (line for line in response.iter_lines() if line)
        assert 'provider reply' in next(lines)  # the provider still holds the rest
        provider.gate.set()
        assert list(lines)[-1] == 'data: [DONE]'


def test_a_cut_provider_stream_is_not_a_complete_reply(proxy, provider):
    provider.cut = True
    with pytest.raises(httpx.RemoteProtocolError):
        ask(proxy, proxy.admit(UNIT), stream=True)


@pytest.mark.parametrize('extra', ['"Model": "model-b"', '"MODEL": "model-a"', '"\\u004dodel": "model-b"'])
def test_a_second_model_key_is_refused(proxy, provider, extra):
    body = '{"model": "model-a", "messages": [], ' + extra + '}'
    response = httpx.post(f'http://127.0.0.1:{proxy.port}/v1/chat/completions', content=body, trust_env=False,
                          headers={'Authorization': 'Bearer ' + proxy.admit(UNIT)})
    assert response.status_code == 403 and not provider.seen


def test_the_provider_gets_one_model_key_for_duplicates(proxy, provider):
    body = b'{"model": "model-b", "messages": [{"role": "user", "content": "h\\u00e9"}], "model": "model-a"}'
    response = httpx.post(f'http://127.0.0.1:{proxy.port}/v1/chat/completions', content=body, trust_env=False,
                          headers={'Authorization': 'Bearer ' + proxy.admit(UNIT)})
    assert response.status_code == 200 and provider.raw[-1].count(b'"model"') == 1
    assert provider.seen[-1][2]['messages'][0]['content'] == 'h\u00e9'


def test_one_unit_cannot_use_up_the_proxy(proxy, provider):
    provider.gate.clear()
    greedy, other = proxy.admit(UNIT), proxy.admit(Path('/units/crane'))
    url, body = f'http://127.0.0.1:{proxy.port}/v1/chat/completions', {'model': 'model-a', 'stream': True, 'messages': [{'role': 'user', 'content': 'hi'}]}
    with httpx.Client(trust_env=False, limits=httpx.Limits(max_connections=None)) as client:
        held = [client.send(client.build_request('POST', url, json=body, headers={'Authorization': 'Bearer ' + greedy}), stream=True)
                for _ in range(model_proxy.CONCURRENT)]
        assert all(response.status_code == 200 for response in held)
        assert ask(proxy, greedy).status_code == 429
        assert ask(proxy, other).status_code == 200
        proxy.revoke(UNIT)  # ends the open streams, not only new requests
        with pytest.raises((httpx.RemoteProtocolError, httpx.ReadError)):
            held[0].read()
        provider.gate.set()


def test_configuration(monkeypatch, provider):
    with pytest.raises(ValueError, match='https'):
        ModelProxy('http://provider.example/v1', 'model-a', SECRET)
    monkeypatch.setattr(model_proxy, '_shared', None)
    monkeypatch.delenv('BOT_MODEL_API_KEY', raising=False)
    assert model_proxy.shared() is None
    for name, value in (('BASE_URL', provider.url), ('API_KEY', SECRET + '\n')):
        monkeypatch.setenv('BOT_MODEL_' + name, value)
    monkeypatch.setenv('BOT_MODEL', 'model-a')
    server = model_proxy.shared()
    try:
        assert server is model_proxy.shared() and SECRET not in str(dict(os.environ))
        assert ask(server, server.admit(UNIT)).status_code == 200
    finally:
        server.close()
