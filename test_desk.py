"""Exercise the local desk over HTTP with the host command boundary stubbed."""
import argparse
import re
import threading
from http.server import HTTPServer
from unittest.mock import Mock

import httpx
import pytest

import desk

WORKSPACE = 'http://localhost:2026'


@pytest.fixture
def api(monkeypatch):
    request = Mock(return_value=[])
    monkeypatch.setattr(desk, 'request_host', request)
    with HTTPServer(('127.0.0.1', 0), desk.Desk) as server:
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
    for path in ('/bots', '/create', '/send', '/history'):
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
    active = {**created, **profile, 'phase': 'idle'}
    legacy = {'bot': 'heron', 'route': 'room', 'phase': 'stopped'}
    request.side_effect = None
    request.return_value = [{**active, 'boot': 'private', 'deleting': False}, {**legacy, 'deleting': False}, {'deleting': True}]
    assert client.post('/bots', json={}).json() == [active, {**legacy, 'display_name': '', 'instructions': ''}]
    request.return_value = {'error': 'host details'}
    response = client.post('/create', json=profile)
    assert response.status_code == 409 and response.headers['Access-Control-Allow-Origin'] == server.workspace_origin
    assert 'host details' not in response.text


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
    assert client.post('/send', json={'route': command[2], 'id': '1', 'text': 'hello'}).status_code == 200
    request.assert_called_with(server.control, ['web', command[2], '1', 'hello'])
    assert client.post('/history', json={'route': command[2]}).status_code == 200
    request.assert_called_with(server.control, ['history', command[2]])


@pytest.mark.parametrize('value', ['*', 'null', 'http://localhost:0', 'http://localhost:65536', 'http://example.com:2026',
                                   'http://localhost:2026/', 'http://127.0.0.1:2026/path', 'http://localhost.example.com:2026'])
def test_workspace_must_be_an_exact_loopback_origin(value):
    with pytest.raises(argparse.ArgumentTypeError):
        desk.workspace_origin(value)
