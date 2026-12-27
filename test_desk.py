"""Exercise the local desk over HTTP with the host command boundary stubbed."""
import argparse
import base64
import re
import tempfile
import threading
from http.server import ThreadingHTTPServer
from pathlib import Path
from unittest.mock import Mock

import httpx
import pytest

import desk
import host
from fake_provider import FakeProvider
from fixtures import until

WORKSPACE = 'http://localhost:2026'


@pytest.fixture
def api(monkeypatch):
    request = Mock(return_value=[])
    monkeypatch.setattr(desk, 'request_host', request)
    with ThreadingHTTPServer(('127.0.0.1', 0), desk.Desk) as server:
        server.control = 'control.sock'
        server.address = f'127.0.0.1:{server.server_port}'
        server.workspace_origin = None
        thread = threading.Thread(target=server.serve_forever, args=(.01,))
        thread.start()
        try:
            with httpx.Client(base_url='http://' + server.address, trust_env=False) as client:
                yield client, server, request
        finally:
            server.shutdown()
            thread.join()


def test_live_subscription_is_read_only_and_scoped(api, monkeypatch):
    client, server, _ = api
    monkeypatch.setattr(desk, 'request_host', host.request_host)
    server.workspace_origin = WORKSPACE
    client.headers['Origin'] = WORKSPACE
    provider = FakeProvider()
    provider.gate.clear()
    monkeypatch.setenv('BOT_MODEL_API_KEY', 'test')
    monkeypatch.setenv('BOT_MODEL_BASE_URL', provider.url)
    monkeypatch.setenv('BOT_MODEL', 'model-a')
    monkeypatch.delenv('BOT_DEERFLOW_ROOT', raising=False)
    monkeypatch.setattr(host.model_proxy, '_shared', None)
    with tempfile.TemporaryDirectory(dir='/tmp') as state:
        root = Path(state)
        server.control = str(root / 'control.sock')
        with host.Server(server.control, host.Handler) as commands:
            service = commands.host = host.Host(root)
            thread = threading.Thread(target=commands.serve_forever, args=(.01,))
            thread.start()
            try:
                target = client.post('/create', json={'display_name': 'Reader'}).json()
                route = {'bot': target['bot'], 'route': target['route']}
                sent = client.post('/send', json={**route, 'id': 'once', 'text': 'hello'})
                assert sent.status_code == 202 and sent.json()['seq'] == 1
                wrong = {**route, 'bot': 'other'}
                assert client.post('/history', json=wrong).json() == []
                assert client.post('/send', json={**wrong, 'id': 'wrong', 'text': 'private'}).status_code == 409
                until(lambda: provider.seen, timeout=90)
                turn = until(lambda: client.post('/history', json=route).json()[0].get('run_id'))
                request = {**target, 'seq': 1, 'run_id': turn}
                for stale in ({'bot': 'other'}, {'route': 'other'}, {'seq': 2}, {'run_id': 'other'}):
                    assert client.post('/stream', json={**request, **stale}).status_code == 409
                assert client.post('/stream', json={**request, 'seq': True}).status_code == 400
                for join in range(2):
                    with client.stream('POST', '/stream', json=request, timeout=10) as response:
                        assert response.status_code == 200 and response.headers['content-type'].startswith('text/event-stream')
                        text = next(line for line in response.iter_lines() if 'provider reply' in line)
                        assert 'Authorization' not in text
                        assert client.post('/bots', json={}).status_code == 200
                        assert service.store.pending(target['bot'])['run_id'] == turn
                provider.gate.set()
                until(lambda: service.store.receipt(target['bot'], 1)['reply'], timeout=30)
                assert client.post('/stream', json=request).status_code == 409
                assert 'run_id' not in client.post('/history', json=route).json()[0]
                assert service.store.catalog()[0]['tail'] == 1
            finally:
                provider.gate.set()
                commands.shutdown()
                thread.join()
                service.close()
                host.model_proxy.shared().close()
                provider.close()


def test_explicit_workspace_origin_only(api):
    client, server, request = api
    headers = {'Origin': WORKSPACE, 'Access-Control-Request-Method': 'POST', 'Access-Control-Request-Headers': 'content-type'}
    assert client.options('/bots', headers=headers).status_code == 403
    assert client.post('/bots', headers={'Origin': WORKSPACE}, json={}).status_code == 403
    server.workspace_origin = desk.workspace_origin(WORKSPACE)
    for wrong in ({}, {'Origin': 'http://127.0.0.1:2026'}, {'Origin': 'http://localhost:2027'},
                  {'Origin': WORKSPACE, 'Host': 'localhost:2026'}):
        response = client.post('/bots', headers=wrong, json={})
        assert response.status_code == 403 and 'Access-Control-Allow-Origin' not in response.headers
    assert client.options('/create', headers={**headers, 'Access-Control-Request-Method': 'DELETE'}).status_code == 403
    assert client.options('/create', headers={**headers, 'Access-Control-Request-Headers': 'authorization'}).status_code == 403
    for path in ('/bots', '/options', '/create', '/update', '/delete', '/send', '/history', '/stream'):
        response = client.options(path, headers=headers)
        assert response.status_code == 204 and response.headers['Access-Control-Allow-Origin'] == WORKSPACE
        assert response.headers['Access-Control-Allow-Methods'] == 'POST'
        assert response.headers['Access-Control-Allow-Headers'] == 'Content-Type'
        assert 'Access-Control-Allow-Credentials' not in response.headers
    request.assert_not_called()


def test_native_registration_and_list(api):
    client, server, request = api
    server.workspace_origin = desk.workspace_origin('http://127.0.0.1:3000')
    client.headers['Origin'] = server.workspace_origin
    profile = {'display_name': '每日资讯', 'instructions': '用中文回答'}
    request.side_effect = lambda path, command: {'bot': command[1], 'route': command[2]}
    response = client.post('/create', json=profile)
    assert response.status_code == 200 and response.headers['Access-Control-Allow-Origin'] == server.workspace_origin
    assert 'Access-Control-Allow-Credentials' not in response.headers
    created = response.json()
    assert re.fullmatch('bot-[a-f0-9]{32}', created['bot']) and re.fullmatch('desk-[a-f0-9]{32}', created['route'])
    request.assert_called_once_with(server.control, ['register', created['bot'], created['route'], '每日资讯', '用中文回答'])
    active = {**created, **profile, 'phase': 'idle', 'policy': None, 'deleting': False}
    legacy = {'bot': 'heron', 'route': 'room', 'phase': 'stopped', 'deleting': False}
    request.side_effect = None
    request.return_value = [{**active, 'boot': 'private'}, legacy]
    assert client.post('/bots', json={}).json() == [active, {**legacy, 'display_name': '', 'instructions': '', 'policy': None}]
    request.return_value = {'error': 'host details'}
    response = client.post('/create', json=profile)
    assert response.status_code == 409 and response.headers['Access-Control-Allow-Origin'] == server.workspace_origin
    assert 'host details' not in response.text


def test_workspace_policy_and_guarded_delete(api):
    client, server, request = api
    server.workspace_origin = WORKSPACE
    client.headers['Origin'] = WORKSPACE
    options = {'model': 'test', 'tools': ['read_file']}
    request.return_value = options
    assert client.post('/options', json={}).json() == options
    request.assert_called_with(server.control, ['options'])
    policy = {'avatar': 'owl', 'model': 'deerflow:custom', 'skills': ['translate', 'skill:market'],
              'tools': ['read_file'], 'mcp': ['mcp_lookup']}
    profile = {'display_name': 'Reader', 'instructions': 'Read', 'policy': policy}
    request.side_effect = lambda path, command: {'bot': command[1], 'route': command[2]}
    created = client.post('/create', json=profile).json()
    request.assert_called_with(server.control, ['register', created['bot'], created['route'], 'Reader', 'Read', policy])
    request.side_effect = None
    request.return_value = created
    edited = {**created, **profile, 'display_name': 'Notes', 'policy': {**policy, 'tools': []}}
    assert client.post('/update', json=edited).json() == created
    request.assert_called_with(server.control, ['update', created['bot'], created['route'], 'Notes', 'Read', edited['policy']])
    active = {**edited, 'phase': 'stopped', 'deleting': False}
    request.return_value = [active]
    assert client.post('/bots', json={}).json() == [active]
    request.return_value = {'deleting': created['bot']}
    assert client.post('/delete', json=created).json() == request.return_value
    request.assert_called_with(server.control, ['delete', created['bot'], created['route']])
    request.return_value = [{**active, 'phase': 'blocked', 'deleting': 1}, {**active, 'phase': 'deleted'}]
    assert client.post('/bots', json={}).json() == [
        {**created, 'phase': 'blocked', 'deleting': True, 'display_name': '', 'instructions': '', 'policy': None}]
    client.headers['Origin'] = 'http://' + server.address
    assert client.post('/bots', json={}).json() == []


def test_policy_validation_and_stale_route(api):
    client, server, request = api
    server.workspace_origin = WORKSPACE
    client.headers['Origin'] = WORKSPACE
    target = {'bot': 'reader', 'route': 'old'}
    policy = {'avatar': 'bot', 'model': 'fixture', 'skills': [], 'tools': []}
    edit = {**target, 'display_name': 'Reader', 'instructions': '', 'policy': policy}
    for invalid in (None, {}, {**policy, 'avatar': 42}, {**policy, 'skills': 'plan'}, {**policy, 'tools': [1]},
                    {**policy, 'other': 'unexpected'}):
        assert client.post('/update', json={**edit, 'policy': invalid}).status_code == 400
    for invalid in ({'bot': 'reader'}, {**target, 'route': ''}, {**target, 'force': '1'}):
        assert client.post('/delete', json=invalid).status_code == 400
    assert client.post('/update', json=target).status_code == 400
    request.assert_not_called()
    request.return_value = {'error': 'route changed'}
    for path, data in (('/update', edit), ('/delete', target)):
        response = client.post(path, json=data)
        assert response.status_code == 409 and 'route changed' not in response.text


def test_only_profile_writes_allow_large_avatar_payloads(api):
    client, server, request = api
    client.headers['Origin'] = 'http://' + server.address
    avatar = 'data:image/jpeg;base64,' + base64.b64encode(b'\xff\xd8' + bytes(12284) + b'\xff\xd9').decode()
    policy = {'avatar': avatar, 'model': 'fixture', 'skills': [], 'tools': []}
    profile = {'display_name': 'Reader', 'instructions': '', 'policy': policy}
    assert client.post('/create', json=profile).status_code == 200
    assert client.post('/update', json={**profile, 'bot': 'reader', 'route': 'desk'}).status_code == 200
    assert request.call_args.args[1][-1] == policy
    assert client.post('/send', json={'text': avatar}).status_code == 413
    assert client.post('/create', json={'display_name': avatar * 2}).status_code == 413


def test_local_desk_legacy_and_validation(api):
    client, server, request = api
    client.headers['Origin'] = 'http://' + server.address
    for profile in ({'display_name': ' '}, {'display_name': 'z' * 65}, {'display_name': 'test', 'instructions': 'a' * 1501},
                    {'display_name': 'test', 'instructions': 7}, {'display_name': 'test', 'name': 'override'}):
        assert client.post('/create', json=profile).status_code == 400
    request.assert_not_called()
    assert client.post('/create', json={'name': 'heron'}).status_code == 200
    command = request.call_args.args[1]
    assert command[:2] == ['register', 'heron'] and len(command) == 3
    assert client.post('/send', json={'route': command[2], 'id': '1', 'text': 'hello'}).status_code == 202
    request.assert_called_with(server.control, ['web', command[2], '1', 'hello'])
    payload = {'route': command[2], 'bot': 'heron', 'display_name': '', 'id': '2', 'text': 'approved'}
    assert client.post('/handoff', json=payload).status_code == 202
    request.assert_called_with(server.control, ['handoff', command[2], '2', 'approved', 'heron', ''])
    assert client.post('/retry', json={'bot': 'heron', 'route': command[2], 'retry_token': 'abc'}).status_code == 200
    request.assert_called_with(server.control, ['retry', 'heron', command[2], 'abc'])
    assert client.post('/history', json={'route': command[2]}).status_code == 200
    request.assert_called_with(server.control, ['history', command[2]])


@pytest.mark.parametrize('value', ['*', 'null', 'http://localhost:0', 'http://localhost:65536', 'http://example.com:2026',
                                   'http://localhost:2026/', 'http://127.0.0.1:2026/path', 'http://localhost.example.com:2026'])
def test_workspace_must_be_an_exact_loopback_origin(value):
    with pytest.raises(argparse.ArgumentTypeError):
        desk.workspace_origin(value)
