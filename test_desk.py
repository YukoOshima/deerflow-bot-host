"""Exercise the desk over HTTP: local mode with the host command boundary stubbed, and owner mode against a host."""
import argparse
import base64
import contextlib
import re
import subprocess
import sys
import tempfile
import threading
import time
from http.server import ThreadingHTTPServer
from pathlib import Path
from unittest.mock import Mock

import httpx
import pytest

import desk
import host
import owner
from control import Control, StaleProfile
from fake_classic import ALICE, BOB, FakeClassic, write_token
from fake_provider import FakeProvider
from fixtures import until

WORKSPACE = 'http://localhost:2026'


@pytest.fixture
def api(monkeypatch):
    request = Mock(return_value=[])

    def unwrap(path, command):
        assert command[:2] == ['desk', None] and len(command) == 3
        return request(path, command[2])

    monkeypatch.setattr(desk, 'request_host', unwrap)
    with ThreadingHTTPServer(('127.0.0.1', 0), desk.Desk) as server:
        server.control = 'control.sock'
        server.gateway = None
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
    edited = {**created, **profile, 'display_name': 'Notes', 'policy': {**policy, 'tools': []}, 'config_version': 'opened'}
    assert client.post('/update', json=edited).json() == created
    request.assert_called_with(server.control, ['update', created['bot'], created['route'], 'Notes', 'Read', edited['policy'], 'opened'])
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
    edit = {**target, 'display_name': 'Reader', 'instructions': '', 'policy': policy, 'config_version': 'opened'}
    for version in (None, 7, ['opened']):
        assert client.post('/update', json={**edit, 'config_version': version}).status_code == 400
    assert client.post('/update', json={key: value for key, value in edit.items() if key != 'config_version'}).status_code == 400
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
    request.return_value = {'error': 'host details', 'stale': True}
    response = client.post('/update', json=edit)
    assert response.status_code == 412 and response.headers['Access-Control-Allow-Origin'] == WORKSPACE
    assert 'host details' not in response.text


def test_only_profile_writes_allow_large_avatar_payloads(api):
    client, server, request = api
    client.headers['Origin'] = 'http://' + server.address
    avatar = 'data:image/jpeg;base64,' + base64.b64encode(b'\xff\xd8' + bytes(12284) + b'\xff\xd9').decode()
    policy = {'avatar': avatar, 'model': 'fixture', 'skills': [], 'tools': []}
    profile = {'display_name': 'Reader', 'instructions': '', 'policy': policy}
    assert client.post('/create', json=profile).status_code == 200
    assert client.post('/update', json={**profile, 'bot': 'reader', 'route': 'desk', 'config_version': 'opened'}).status_code == 200
    assert request.call_args.args[1][-2:] == [policy, 'opened']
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


def test_the_local_desk_refuses_proxied_requests(api):
    client, server, request = api
    server.workspace_origin = WORKSPACE
    for header in ('X-Forwarded-Host', 'X-Forwarded-For'):
        assert client.post('/bots', headers={'Origin': WORKSPACE, header: 'bots.example.com'}, json={}).status_code == 403
    request.assert_not_called()


@pytest.fixture
def owned(monkeypatch):
    """A desk and a host in owner mode, with a real unit runtime and a model that waits."""
    provider, classic = FakeProvider(), FakeClassic()
    for name, value in {'BOT_MODEL_API_KEY': 'test', 'BOT_MODEL_BASE_URL': provider.url, 'BOT_MODEL': 'model-a'}.items():
        monkeypatch.setenv(name, value)
    monkeypatch.delenv('BOT_DEERFLOW_ROOT', raising=False)
    monkeypatch.setattr(host.model_proxy, '_shared', None)
    with (tempfile.TemporaryDirectory(dir='/tmp') as state, ThreadingHTTPServer(('127.0.0.1', 0), desk.Desk) as server):
        root = Path(state)
        server.control, server.workspace_origin = str(root / 'control.sock'), 'https://deerflow.example'
        server.gateway, server.address = owner.Gateway(classic.url), f'127.0.0.1:{server.server_port}'
        with host.Server(server.control, host.Handler) as commands:
            service = commands.host = host.Host(root, owner_gateway=classic.url)
            threads = [threading.Thread(target=running.serve_forever, args=(.01,)) for running in (server, commands)]
            for thread in threads:
                thread.start()
            try:
                service.ingress(['enroll-owner', write_token(root, 'alice')])
                yield server, service, classic, provider
            finally:
                provider.gate.set()
                server.shutdown()
                commands.shutdown()
                for thread in threads:
                    thread.join()
                service.close()
                host.model_proxy.shared().close()
                provider.close()
                classic.close()


def browser(server, name, account, **headers):
    return httpx.Client(base_url=f'http://{server.address}/{account}', trust_env=False, timeout=20, headers={
        'Origin': server.workspace_origin, 'X-CSRF-Token': 'csrf', 'X-Forwarded-Host': 'deerflow.example',
        'Cookie': f'locale={{"odd"}}; access_token={name}.session; csrf_token=csrf', **headers})


def test_owner_desk_authenticates_every_route_before_the_host(owned):
    server, service, classic, _ = owned
    with browser(server, 'alice', ALICE) as alice:
        target = alice.post('/create', json={'display_name': 'Reader'}).json()
        assert service.store.account(target['bot']) == ALICE
        rows = alice.post('/bots', json={})
        assert [row['bot'] for row in rows.json()] == [target['bot']] and 'Access-Control-Allow-Origin' not in rows.headers
        assert not rows.json()[0].keys() & {'account', 'registration_id', 'held', 'error'}
        assert alice.post('/options', json={}).status_code == 200
    message = {**target, 'id': 'once', 'text': 'hello'}
    good = 'access_token=alice.session; csrf_token=csrf'
    refused = [({'Origin': 'https://evil.example'}, 403), ({'Origin': 'http://' + server.address}, 403), ({'Host': 'deerflow.example'}, 403),
               ({'X-CSRF-Token': 'other'}, 403), ({'X-CSRF-Token': ''}, 403), ({'Cookie': 'csrf_token=csrf'}, 403),
               ({'Cookie': 'access_token=alice.session; csrf_token='}, 403), ({'Cookie': good + '; access_token=bob.session'}, 403),
               ({'Cookie': 'access_token=stale; csrf_token=csrf'}, 401), ({'Content-Type': 'text/plain'}, 403)]
    for headers, status in refused:
        with browser(server, 'alice', ALICE, **headers) as client:
            for route in desk.ROUTES:
                assert client.post(route, json=message).status_code == status, (headers, route)
    for name, viewer in (('bob', ALICE), ('alice', BOB)):
        with browser(server, name, viewer) as client:
            assert client.post('/bots', json={}).status_code == 403
    with browser(server, 'alice', ALICE) as alice:
        assert alice.get('/bots').status_code == 404 and alice.options('/bots').status_code == 403
        assert httpx.post(f'http://{server.address}/bots', headers=alice.headers, json={}, trust_env=False).status_code == 403
        assert httpx.get(f'http://{server.address}/', trust_env=False).status_code == 404
        classic.fault = 503
        assert alice.post('/send', json=message).status_code == 503
        classic.fault = 'auth-disabled'
        assert alice.post('/send', json=message).status_code == 401
        classic.fault = None
        classic.disabled.add(ALICE)
        assert alice.post('/send', json=message).status_code == 401
    assert service.store.catalog()[0]['tail'] == 0


def test_owner_desk_isolates_accounts_and_ends_streams_with_the_session(owned, monkeypatch):
    server, service, classic, provider = owned
    provider.gate.clear()
    with browser(server, 'alice', ALICE) as alice, browser(server, 'bob', BOB) as bob:
        target = alice.post('/create', json={'display_name': 'Reader'}).json()
        assert bob.post('/bots', json={}).json() == []
        assert bob.post('/create', json={'display_name': 'Mine'}).status_code == 403
        assert alice.post('/send', json={**target, 'id': 'once', 'text': 'private'}).status_code == 202
        policy = {'avatar': 'bot', 'model': 'default', 'skills': [], 'tools': []}
        until(lambda: provider.seen, timeout=90)
        turn = until(lambda: alice.post('/history', json=target).json()[0].get('run_id'))
        request = {**target, 'seq': 1, 'run_id': turn}
        version = alice.post('/bots', json={}).json()[0]['config_version']
        for route, body in {'/history': target, '/send': {**target, 'id': 'steal', 'text': 'x'}, '/delete': target, '/stream': request,
                            '/update': {**target, 'display_name': 'Taken', 'instructions': '', 'policy': policy,
                                        'config_version': version},
                            '/handoff': {**target, 'id': 'steal', 'text': 'x', 'display_name': 'Reader'},
                            '/retry': {**target, 'retry_token': 'x'}}.items():
            assert bob.post(route, json=body).status_code == 409, route
        assert alice.post('/history', json={'route': target['route']}).status_code == 409
        monkeypatch.setattr(owner, 'INTERVAL', .5)
        with alice.stream('POST', '/stream', json=request) as response:
            assert response.status_code == 200 and response.headers['cache-control'] == 'no-store, no-transform'
            lines = response.iter_lines()
            assert next(line for line in lines if 'provider reply' in line)
            del classic.sessions['alice.session']
            started = time.monotonic()
            with pytest.raises((StopIteration, httpx.HTTPError)):
                while True:
                    next(lines)
            assert time.monotonic() - started < 5
        assert service.pumps[target['bot']].phase == 'busy'
        assert alice.post('/stream', json=request).status_code == 401
        provider.gate.set()
        until(lambda: service.store.receipt(target['bot'], 1)['reply'], timeout=30)


@pytest.fixture(params=['local', 'owner'])
def editor(request, monkeypatch):
    """An HTTP client of the desk, the control socket of a real host, and the account of the client."""
    for name in ('BOT_MODEL_API_KEY', 'BOT_MODEL_BASE_URL', 'BOT_MODEL', 'BOT_DEERFLOW_ROOT'):
        monkeypatch.delenv(name, raising=False)
    monkeypatch.setattr(host.model_proxy, '_shared', None)
    classic = FakeClassic() if request.param == 'owner' else None
    with (tempfile.TemporaryDirectory(dir='/tmp') as state, ThreadingHTTPServer(('127.0.0.1', 0), desk.Desk) as server):
        root = Path(state)
        server.control, server.address = str(root / 'control.sock'), f'127.0.0.1:{server.server_port}'
        server.workspace_origin = 'https://deerflow.example' if classic else WORKSPACE
        server.gateway = owner.Gateway(classic.url) if classic else None
        with host.Server(server.control, host.Handler) as commands:
            service = commands.host = host.Host(root, owner_gateway=classic.url if classic else None)
            threads = [threading.Thread(target=running.serve_forever, args=(.01,)) for running in (server, commands)]
            for thread in threads:
                thread.start()
            try:
                if classic:
                    service.ingress(['enroll-owner', write_token(root, 'alice')])
                with (browser(server, 'alice', ALICE) if classic else
                      httpx.Client(base_url='http://' + server.address, trust_env=False, headers={'Origin': WORKSPACE})) as client:
                    yield client, server.control, ALICE if classic else None
            finally:
                server.shutdown()
                commands.shutdown()
                for thread in threads:
                    thread.join()
                service.close()
                if classic:
                    classic.close()


GRANTED = {'avatar': 'bot', 'model': 'default', 'skills': [], 'tools': ['read_file', 'external_write']}
REVOKED = {**GRANTED, 'tools': ['read_file']}


def opened(client):
    row, = client.post('/bots', json={}).json()
    assert 'registration_id' not in row and re.fullmatch('[a-f0-9]{64}', row['config_version'])
    return {key: row[key] for key in ('bot', 'route', 'display_name', 'instructions', 'policy', 'config_version')}


def stored(client):
    return {key: value for key, value in opened(client).items() if key != 'config_version'}


def test_a_stale_editor_never_restores_a_revoked_tool(editor):
    client, _, _ = editor
    client.post('/create', json={'display_name': 'Reader', 'policy': GRANTED}).raise_for_status()
    first, second = opened(client), opened(client)
    assert first == second
    assert client.post('/update', json={**first, 'policy': REVOKED}).status_code == 200
    kept = stored(client)
    assert kept['policy'] == REVOKED
    for _ in range(2):
        assert client.post('/update', json={**second, 'display_name': 'Renamed'}).status_code == 412
        assert stored(client) == kept
    assert client.post('/update', json={**opened(client), 'display_name': 'Renamed'}).status_code == 200
    assert stored(client) == {**kept, 'display_name': 'Renamed'}


def test_a_profile_that_returns_to_its_old_content_is_a_new_version(editor):
    client, _, _ = editor
    client.post('/create', json={'display_name': 'Reader', 'policy': GRANTED}).raise_for_status()
    draft = opened(client)
    for policy in (REVOKED, GRANTED):
        assert client.post('/update', json={**opened(client), 'policy': policy}).status_code == 200
    current = opened(client)
    assert {**current, 'config_version': ''} == {**draft, 'config_version': ''}
    assert client.post('/update', json=draft).status_code == 412
    assert opened(client) == current


def test_a_draft_never_reaches_a_bot_registered_again_under_the_same_name(editor):
    client, control, account = editor
    register = ['register-for', account] if account else ['register']
    profile = ['heron', 'room', 'Reader', '', GRANTED]
    assert host.request_host(control, [*register, *profile]) == {'bot': 'heron', 'route': 'room'}
    draft = opened(client)
    assert client.post('/delete', json={'bot': 'heron', 'route': 'room'}).status_code == 200
    until(lambda: not host.request_host(control, ['status']))
    assert host.request_host(control, [*register, *profile]) == {'bot': 'heron', 'route': 'room'}
    current = opened(client)
    assert client.post('/update', json=draft).status_code == 412
    assert opened(client) == current


def test_a_desk_must_name_the_version_and_the_operator_need_not(editor):
    client, control, account = editor
    client.post('/create', json={'display_name': 'Reader', 'policy': GRANTED}).raise_for_status()
    draft = opened(client)
    update = ['update', draft['bot'], draft['route'], 'Reader', '', REVOKED]
    for command in (update, [*update, None], [*update, 7], [*update, draft['config_version'], 'more']):
        assert 'must name the profile version' in host.request_host(control, ['desk', account, command])['error']
    assert host.request_host(control, ['desk', account, [*update, '']])['stale'] is True
    assert opened(client) == draft
    assert host.request_host(control, update) == {'bot': draft['bot'], 'route': draft['route']}
    assert stored(client)['policy'] == REVOKED
    assert client.post('/update', json=draft).status_code == 412


def test_only_one_of_two_simultaneous_editors_wins(editor):
    client, _, _ = editor
    client.post('/create', json={'display_name': 'Reader', 'policy': GRANTED}).raise_for_status()
    draft, barrier, answers = opened(client), threading.Barrier(2), {}

    def save(name):
        barrier.wait()
        answers[name] = client.post('/update', json={**draft, 'display_name': name}).status_code

    threads = [threading.Thread(target=save, args=(name,)) for name in ('First', 'Second')]
    for thread in threads:
        thread.start()
    for thread in threads:
        thread.join()
    assert sorted(answers.values()) == [200, 412]
    assert answers[stored(client)['display_name']] == 200


def test_a_version_binds_the_registration_and_covers_old_rows(tmp_path):
    with contextlib.closing(Control(tmp_path)) as store:
        store.register('heron', 'room', 'Reader', '', GRANTED)
        store.register('crane', 'other', 'Reader', '', GRANTED)
        store.register('plain', 'third')
        store.db.execute("UPDATE profiles SET version='same'")
        assert len(set(store.config_versions().values())) == 3
        store.db.execute('ALTER TABLE profiles DROP COLUMN version')
    with contextlib.closing(Control(tmp_path)) as store:
        before = store.config_versions()
        assert len(set(before.values())) == 3
        for bot, route in (('heron', 'room'), ('plain', 'third')):
            store.update(bot, route, 'Reader', '', REVOKED, version=before[bot])
            with pytest.raises(StaleProfile):
                store.update(bot, route, 'Reader', '', GRANTED, version=before[bot])
        assert store.config_versions()['crane'] == before['crane']
        store.begin_delete('crane')
        with pytest.raises(StaleProfile):
            store.update('crane', 'other', 'Reader', '', GRANTED, version=before['crane'])
    with contextlib.closing(Control(tmp_path)) as store:
        assert store.config_versions()['heron'] != before['heron']


class QuietPump(host.Pump):
    def run(self):
        """A worker that does nothing, so only the command under test uses the store."""


@contextlib.contextmanager
def fleet(root, monkeypatch, accounts, size):
    """A host with `size` Bots for each account, whose workers stay quiet."""
    for name in ('BOT_MODEL_API_KEY', 'BOT_MODEL_BASE_URL', 'BOT_MODEL', 'BOT_DEERFLOW_ROOT'):
        monkeypatch.delenv(name, raising=False)
    monkeypatch.setattr(host.model_proxy, '_shared', None)
    service = host.Host(root, pump=QuietPump, owner_gateway=None if accounts == [None] else 'http://127.0.0.1:9')
    try:
        for account in accounts:
            prefix = {None: 'local', ALICE: 'alice', BOB: 'bob'}[account]
            if account:
                service.store.enroll(account, f'/unused/{prefix}')
            for number in range(size):
                service.store.register(f'{prefix}-{number}', f'{prefix}-room-{number}', f'{prefix} reader', f'{prefix} notes', GRANTED,
                                       account=account)
        service.tick()
        yield service
    finally:
        service.close()


def traced(service, ask):
    """The answer, and every SQL statement that this thread ran for it."""
    statements, caller = [], threading.get_ident()
    service.store.db.set_trace_callback(lambda text: statements.append(text) if threading.get_ident() == caller else None)
    try:
        return ask(), statements
    finally:
        service.store.db.set_trace_callback(None)


@pytest.mark.parametrize('account', [None, ALICE])
def test_the_number_of_status_queries_does_not_depend_on_the_number_of_bots(tmp_path, monkeypatch, account):
    counts = {}
    for size in (1, 120):
        with fleet(tmp_path / str(size), monkeypatch, [account], size) as service:
            service.store.db.execute("INSERT INTO intents SELECT bot,'write',1,'tracker/' || bot,'text','unknown',NULL FROM bots")
            desk_rows, desk_queries = traced(service, lambda service=service: service.as_desk(account, ['status']))
            rows, queries = traced(service, lambda service=service: service.execute('status'))
            assert len(desk_rows) == len(rows) == size
            assert all(row['fenced'] == ['tracker/' + row['bot']] for row in rows)
            assert {row['bot']: row['config_version'] for row in desk_rows} == service.store.config_versions()
            counts[size] = len(desk_queries), len(queries)
    assert counts == {1: (1, 3), 120: (1, 3)}


def test_an_owner_status_never_reads_the_bots_of_another_owner(tmp_path, monkeypatch):
    with fleet(tmp_path, monkeypatch, [ALICE, BOB], 60) as service:
        service.store.db.execute("UPDATE profiles SET policy='not json' WHERE bot GLOB 'bob-*'")
        rows, _ = traced(service, lambda: service.as_desk(ALICE, ['status']))
        assert {row['bot'] for row in rows} == {f'alice-{number}' for number in range(60)}
        assert {row['account'] for row in rows} == {ALICE}
        shown = str(rows)
        assert 'bob' not in shown and BOB not in shown
        assert not any(row['registration_id'] in shown for row in service.store.db.execute('SELECT registration_id FROM bots'))
        assert not {'registration_id', 'alarm_rev', 'version', 'fenced', 'snapshot'} & rows[0].keys()
        with pytest.raises(ValueError, match='Expecting value'):
            service.as_desk(BOB, ['status'])


def test_status_masks_the_profile_of_a_bot_that_is_being_deleted(tmp_path, monkeypatch):
    with fleet(tmp_path, monkeypatch, [None], 2) as service:
        service.store.db.execute("UPDATE bots SET deleting=1 WHERE bot='local-0'")
        for rows in (service.as_desk(None, ['status']), service.execute('status')):
            masked, live = sorted(rows, key=lambda row: row['bot'])
            assert masked['deleting'] and [masked[key] for key in ('display_name', 'instructions', 'policy', 'config_version')] == ['', '', None, None]
            assert live['display_name'] == 'local reader' and live['policy'] == GRANTED and live['config_version']


@pytest.mark.parametrize('arguments', [['--owner-gateway', 'http://gateway.example','--workspace-origin', 'https://deerflow.example'],
                                       ['--owner-gateway', 'https://gateway.example'], ['--owner-gateway', ''],
                                       ['--owner-gateway', 'https://gateway.example', '--workspace-origin', 'http://deerflow.example'],
                                       ['--workspace-origin', 'https://deerflow.example']])
def test_a_broken_owner_setup_never_starts_a_local_desk(arguments):
    done = subprocess.run([sys.executable, desk.__file__, '--port', '0', *arguments], capture_output=True, text=True, timeout=20, check=False)
    assert done.returncode == 2 and not done.stdout
