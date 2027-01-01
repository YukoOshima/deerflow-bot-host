"""Exercise the desk over HTTP: local mode with the host command boundary stubbed, and owner mode against a host."""
import argparse
import base64
import contextlib
import json
import re
import socket
import sqlite3
import subprocess
import sys
import tempfile
import threading
import time
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import Mock

import httpx
import pytest
from test_items import Store
from test_owner import Answers, FakeUnit

from bot_host import owner
from bot_host.desk import desk
from bot_host.edge import host, pump
from bot_host.edge import server as edge_server
from bot_host.ledger import control
from bot_host.ledger.control import Control, StaleProfile
from bot_host.units.runtime import ROOT
from drills.fake_classic import ALICE, BOB, FakeClassic, write_token
from drills.fake_provider import FakeProvider
from drills.fixtures import until
from unit import items

WORKSPACE = 'http://localhost:2026'
CLIENT = '33333333-3333-4333-8333-333333333333'


@pytest.fixture
def api(monkeypatch):
    request = Mock(return_value=[])

    def unwrap(path, command):
        assert command[:2] == ['desk', None] and len(command) == 3
        return request(path, command[2])

    monkeypatch.setattr(desk, 'request_host', unwrap)
    with desk.Server(('127.0.0.1', 0), desk.Desk) as server:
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
    for path in ('/bots', '/options', '/create', '/update', '/delete', '/send', '/history', '/stream', '/items', '/item'):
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


def test_a_client_id_of_a_creation_reaches_the_host_unchanged(api):
    client, server, request = api
    client.headers['Origin'] = 'http://' + server.address
    request.return_value = created = {'bot': 'bot-1', 'route': 'desk-1'}
    policy = {'avatar': 'bot', 'model': 'default', 'skills': [], 'tools': []}
    body = {'id': CLIENT, 'display_name': ' Reader ', 'instructions': 'Read', 'policy': policy}
    for _ in range(2):
        assert client.post('/create', json=body).json() == created
        request.assert_called_with(server.control, ['create', CLIENT, 'Reader', 'Read', policy])
    request.reset_mock()
    for wrong in ({'id': 'reader'}, {'id': ''}, {'id': 7}, {'id': CLIENT.upper().replace('3', 'A')}, {'name': 'heron'}, {'bot': 'heron'}, {'route': 'room'}):
        assert client.post('/create', json={**body, **wrong}).status_code == 400
    assert client.post('/create', json={'id': CLIENT, 'name': 'heron'}).status_code == 400
    request.assert_not_called()


@pytest.mark.parametrize(('reply', 'status'), [(None, 503), (b'', 504), (b'{"bot":', 504)])
def test_a_lost_answer_of_the_host_is_not_called_invalid(api, monkeypatch, reply, status):
    client, server, _ = api
    client.headers['Origin'] = 'http://' + server.address
    monkeypatch.setattr(desk, 'request_host', host.request_host)
    with tempfile.TemporaryDirectory(dir='/tmp') as state, socket.socket(socket.AF_UNIX) as control:
        server.control = str(Path(state) / 'control.sock')

        def serve():
            connection, _ = control.accept()
            with connection, connection.makefile('rb') as source:
                source.readline()
                connection.sendall(reply)

        if reply is not None:
            control.bind(server.control)
            control.listen()
            thread = threading.Thread(target=serve)
            thread.start()
        assert client.post('/create', json={'id': CLIENT, 'display_name': 'Reader'}).status_code == status
        if reply is not None:
            thread.join(5)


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
    with (tempfile.TemporaryDirectory(dir='/tmp') as state, desk.Server(('127.0.0.1', 0), desk.Desk) as server):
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
    with (tempfile.TemporaryDirectory(dir='/tmp') as state, desk.Server(('127.0.0.1', 0), desk.Desk) as server):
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
    monkeypatch.setattr(control, 'MAX_BOTS', size)  # these tests need more Bots than an account may have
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
            service.store.db.execute(
                "INSERT INTO intents(bot,intent,seq,resource,content,state,detail) SELECT bot,'write',1,'tracker/' || bot,'text','unknown',NULL FROM bots"
            )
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


class ItemRoute:
    """The Item route of every ItemUnit. It records what reaches a unit. `during` runs after a change is stored."""

    def __init__(self):
        self.seen, self.during, self.answer = [], None, None

    def items(self, unit, change):
        self.seen.append((unit.root.name, change))
        if unit.database is None:
            unit.root.mkdir(parents=True, exist_ok=True)
            unit.database = Store(unit.root / 'items.db')
        try:
            result = unit.database.list() if change is None else unit.database.apply(**change)
        except items.Refused as refusal:
            result = {'error': str(refusal), 'status': refusal.status}
        if self.during:
            self.during()
        return result if self.answer is None else self.answer


@pytest.fixture
def panel(monkeypatch):
    """A desk and a host in owner mode for two owners. The units are fakes that keep Items by the rules of the real ones."""
    for name in ('BOT_MODEL_API_KEY', 'BOT_MODEL_BASE_URL', 'BOT_MODEL', 'BOT_DEERFLOW_ROOT'):
        monkeypatch.delenv(name, raising=False)
    monkeypatch.setattr(host.model_proxy, '_shared', None)
    route, classic = ItemRoute(), FakeClassic()

    class ItemUnit(FakeUnit):
        database = None

        def items(self, change=None):
            return route.items(self, change)

        def destroy(self):
            if self.database:
                self.database.engine.dispose()
                self.database = None
                (self.root / 'items.db').unlink()

    with (tempfile.TemporaryDirectory(dir='/tmp') as state, desk.Server(('127.0.0.1', 0), desk.Desk) as server,
          ThreadPoolExecutor() as pool):
        root = Path(state)
        server.control, server.workspace_origin = str(root / 'control.sock'), 'https://deerflow.example'
        server.gateway, server.address = owner.Gateway(classic.url), f'127.0.0.1:{server.server_port}'
        with host.Server(server.control, host.Handler) as commands:
            service = commands.host = host.Host(root, ItemUnit, idle=600, pump=Answers, owner_gateway=classic.url)
            threads = [threading.Thread(target=running.serve_forever, args=(.01,)) for running in (server, commands)]
            for thread in threads:
                thread.start()
            try:
                for name in ('alice', 'bob'):
                    service.ingress(['enroll-owner', write_token(root, name)])
                with browser(server, 'alice', ALICE) as alice, browser(server, 'bob', BOB) as bob:
                    for bot in ('heron', 'crane'):
                        host.request_host(server.control, ['register-for', ALICE, bot, bot + '-room', bot, ''])
                    yield SimpleNamespace(alice=alice, bob=bob, service=service, commands=commands, classic=classic, route=route, server=server,
                                          later=lambda *arguments, **fields: pool.submit(ask_item, *arguments, **fields))
            finally:
                route.during = None
                server.shutdown()
                commands.shutdown()
                for thread in threads:
                    thread.join()
                service.close()
                classic.close()


def selected(client, bot='heron'):
    row, = [row for row in client.post('/bots', json={}).json() if row['bot'] == bot]
    return {key: row[key] for key in ('bot', 'route', 'config_version')}


def ask_item(client, target, action=None, *, path=None, **fields):
    """The status and the JSON body of one Item request. Without an action it lists."""
    response = client.post(path or ('/item' if action else '/items'), json={**target, **({'action': action} if action else {}), **fields})
    assert response.headers['content-type'].startswith('application/json') and response.headers['cache-control'] == 'no-store'
    return response.status_code, response.json()


def failure(code, outcome='unchanged'):
    return {'error': code, 'outcome': outcome}


def register_again(store):
    """End the registration and give its name, route and owner to a new one, faster than any worker notices."""
    store.begin_delete('heron')
    store.finish_delete('heron')
    store.register('heron', 'heron-room', 'heron', '', account=ALICE)


class Hold:
    """Keeps every request inside the unit, after its change is stored, until `release`."""

    def __init__(self, route):
        self.entered, self.release = threading.Event(), threading.Event()
        route.during = self

    def __call__(self):
        self.entered.set()
        assert self.release.wait(20)


def test_an_owner_reads_creates_and_moves_items_and_polling_never_wakes_a_bot(panel):
    alice, worker = panel.alice, panel.service.pumps['heron']
    target = selected(alice)
    for _ in range(3):
        alice.post('/bots', json={}).raise_for_status()
        alice.post('/history', json={'bot': 'heron', 'route': 'heron-room'}).raise_for_status()
    assert worker.runtime.boots == 0 and panel.route.seen == []
    assert ask_item(alice, target) == (200, {'items': []}) and worker.runtime.boots == 1
    status, created = ask_item(alice, target, 'create', key='create-1', title='发布 1.4')
    item = created['item']
    assert status == 200 and item.keys() == set(items.FIELDS) and (item['state'], item['revision']) == ('planned', 1)
    assert ask_item(alice, target, 'create', key='create-1', title='发布 1.4') == (200, created)
    move = {'id': item['id'], 'revision': 1}
    status, asked = ask_item(alice, target, 'move', key='ask-1', state='needs_you', prompt='现在发布吗?', **move)
    assert status == 200 and (asked['item']['revision'], asked['item']['prompt']) == (2, '现在发布吗?')
    for expected, message, fields in (
            (409, 'stale revision: the Item is at 2', {'key': 'late', 'state': 'canceled', **move}),
            (409, 'another request', {'key': 'ask-1', 'state': 'waiting', **move}),
            (409, 'from needs_you to done', {'key': 'skip', 'state': 'done', 'id': item['id'], 'revision': 2}),
            (404, 'unknown Item', {'key': 'lost', 'state': 'done', 'id': '0' * 32, 'revision': 1}),
            (422, 'six states', {'key': 'odd', 'state': 'paused', **move})):
        status, refused = ask_item(alice, target, 'move', **fields)
        assert status == expected and message in refused.pop('message') and refused == failure('refused')
    assert ask_item(alice, target) == (200, {'items': [asked['item']]})
    assert [ask_item(alice, selected(alice, 'crane'))[1], panel.service.store.catalog()[0]['tail']] == [{'items': []}, 0]


def files_of(unit, thread=None):
    folder = unit.root / 'home/users/default/threads' / (thread or 'bot-' + unit.root.name) / 'user-data/outputs'
    folder.mkdir(parents=True, exist_ok=True)
    return folder


def test_an_owner_reads_the_files_of_a_sleeping_bot_and_nobody_else_does(panel, monkeypatch):
    unit = panel.service.pumps['heron'].runtime
    chat = {'bot': 'heron', 'route': 'heron-room'}
    assert panel.alice.post('/files', json=chat).json() == {'files': [], 'more': False}
    (files_of(unit) / '报告.md').write_text('# mine')
    (files_of(unit, 'ext-' + '0' * 32) / 'theirs.md').write_text('of another chat')
    shown, = panel.alice.post('/files', json=chat).json()['files']
    assert shown['path'] == 'outputs/报告.md' and shown['size'] == 6

    def ask(client, **fields):
        return client.post('/file', json={**chat, 'path': 'outputs/报告.md', **fields})

    answer = ask(panel.alice)
    assert answer.json() == {'path': 'outputs/报告.md', 'content': 'IyBtaW5l'} and answer.headers['cache-control'] == 'no-store'
    assert not unit.boots and panel.service.pumps['heron'].phase == 'stopped'
    assert [ask(panel.alice, path=path).status_code for path in ('outputs/other', 'outputs/theirs.md', 'outputs/../../secret')] == [404] * 3
    monkeypatch.setattr(host.unit_files, 'MAX_FILE', 5)
    assert ask(panel.alice).status_code == 413
    for refused in (ask(panel.bob), ask(panel.alice, bot='crane'), ask(panel.alice, bot='nobody'), panel.bob.post('/files', json=chat)):
        assert refused.status_code == 409 and '报告' not in refused.text
    assert [panel.alice.post('/file', json=body).status_code for body in (chat, {**chat, 'path': 1}, {**chat, 'path': 'a', 'more': 'b'})] == [400] * 3


@pytest.mark.parametrize('operation', ['files', 'file'])
def test_no_file_of_an_ended_registration_reaches_its_successor(panel, monkeypatch, operation):
    unit = panel.service.pumps['heron'].runtime
    (files_of(unit) / 'a').write_text('old')
    name = {'files': 'listing', 'file': 'read'}[operation]
    work = getattr(host.unit_files, name)

    def replaced(*args):
        found = work(*args)
        register_again(panel.service.store)
        return found

    monkeypatch.setattr(host.unit_files, name, replaced)
    answer = panel.alice.post('/' + operation, json={'bot': 'heron', 'route': 'heron-room', **({'path': 'outputs/a'} if operation == 'file' else {})})
    assert answer.status_code == 409


@pytest.mark.parametrize(('ended', 'status'), [('ended', 401), ('disabled', 401), ('csrf', 403), ('other account', 403)])
def test_no_operation_works_without_a_live_session_of_the_account(panel, ended, status):
    (files_of(panel.service.pumps['heron'].runtime) / 'a').write_text('mine')
    headers = {}
    if ended == 'ended':
        del panel.classic.sessions['alice.session']
    elif ended == 'disabled':
        panel.classic.disabled.add(ALICE)
    elif ended == 'csrf':
        headers = {'X-CSRF-Token': 'forged'}
    with browser(panel.server, 'bob' if ended == 'other account' else 'alice', ALICE, **headers) as client:
        for route in desk.ROUTES:
            answer = client.post(route, json={'bot': 'heron', 'route': 'heron-room', 'path': 'outputs/a'})
            assert answer.status_code == status and 'mine' not in answer.text, route
    assert not panel.service.pumps['heron'].runtime.boots


def test_a_slow_disk_holds_up_no_other_command_and_a_failure_tells_no_detail(panel, monkeypatch):
    entered, release = threading.Event(), threading.Event()

    def slow(root, thread):
        entered.set()
        assert release.wait(10)
        raise PermissionError(str(root))

    monkeypatch.setattr(host.unit_files, 'listing', slow)
    chat = {'bot': 'heron', 'route': 'heron-room'}
    with ThreadPoolExecutor(1) as pool:
        waiting = pool.submit(panel.alice.post, '/files', json=chat)
        try:
            assert entered.wait(5)
            assert host.request_host(panel.server.control, ['status'])
        finally:
            release.set()
        assert waiting.result().status_code == 503 and str(panel.service.root) not in waiting.result().text
    monkeypatch.setattr(panel.service, 'cloud', object())
    assert panel.alice.post('/files', json=chat).status_code == 501
    monkeypatch.setattr(panel.service, 'cloud', None)


def test_a_client_id_belongs_to_one_account_and_makes_one_bot(panel):
    alice, bob, service = panel.alice, panel.bob, panel.service
    policy = {'avatar': 'bot', 'model': 'default', 'skills': [], 'tools': []}
    body = {'id': CLIENT, 'display_name': 'Reader', 'instructions': 'Private', 'policy': policy}
    before = len(service.store.catalog())
    answers = [panel.later(alice, {}, **body, path='/create') for _ in range(4)]
    created, = {json.dumps(answer.result(20)) for answer in answers}
    status, created = json.loads(created)
    assert status == 200 and created.keys() == {'bot', 'route'} and len(service.store.catalog()) == before + 1
    status, other = ask_item(bob, {}, **body, path='/create')
    assert status == 200 and not set(other.values()) & set(created.values())
    assert [row['bot'] for row in bob.post('/bots', json={}).json()] == [other['bot']]
    assert service.store.account(created['bot']) == ALICE and service.store.account(other['bot']) == BOB
    assert alice.post('/create', json={**body, 'display_name': 'Other'}).status_code == 409
    service.model = None
    assert alice.post('/create', json={**body, 'id': CLIENT.replace('3', '4'), 'policy': {**policy, 'model': 'host'}}).status_code == 409
    with pytest.raises(ValueError, match='host model unavailable'):
        service.as_desk(ALICE, ['create', CLIENT.replace('3', '4'), 'Reader', '', {**policy, 'model': 'host'}])
    row, = [row for row in alice.post('/bots', json={}).json() if row['bot'] == created['bot']]
    assert row['display_name'] == 'Reader'
    assert bob.post('/delete', json=created).status_code == 409
    assert alice.post('/delete', json=created).status_code == 200
    assert alice.post('/create', json=body).status_code == 409
    until(lambda: service.store.registration_id(created['bot']) is None, timeout=5)
    assert alice.post('/create', json=body).status_code == 409
    assert {row['bot'] for row in alice.post('/bots', json={}).json()} == {'heron', 'crane'}


def test_a_repeat_needs_no_catalog_and_the_catalog_never_blocks_the_other_commands(panel, monkeypatch):
    service, asked = panel.service, []

    def resolve(policy):
        assert not panel.commands.commands.locked()
        asked.append(policy['model'])
        if len(asked) > 1:
            raise ValueError('unknown DeerFlow model')

    monkeypatch.setattr(service, 'catalog', SimpleNamespace(resolve=resolve, mcp=SimpleNamespace(revoke=lambda root: None), close=lambda: None))
    body = {'id': CLIENT, 'display_name': 'Reader', 'instructions': '', 'policy': {'avatar': 'bot', 'model': 'deerflow:custom', 'skills': [], 'tools': []}}
    monkeypatch.setattr(service, 'tick', lambda: None)
    first = panel.alice.post('/create', json=body)
    assert first.status_code == 200 and panel.alice.post('/create', json=body).json() == first.json() and asked == ['deerflow:custom']
    assert panel.alice.post('/create', json={**body, 'id': CLIENT.replace('3', '4')}).status_code == 409 and len(asked) == 2


BODY = {'id': CLIENT, 'display_name': 'Reader', 'instructions': '', 'policy': {'avatar': 'bot', 'model': 'default', 'skills': [], 'tools': []}}


@pytest.mark.parametrize('error', [OSError('disk'), RuntimeError('thread'), ValueError('profile of another Bot'), sqlite3.OperationalError('locked')])
def test_a_stored_creation_is_never_denied_when_its_worker_cannot_start(panel, monkeypatch, error):
    service, build, failed = panel.service, panel.service.build, []

    def fail_once(registration_id):
        if not failed:
            failed.append(registration_id)
            raise error
        return build(registration_id)

    monkeypatch.setattr(service, 'build', fail_once)
    with panel.commands.commands:  # the server loop waits, so the command meets the failure
        answer = panel.later(panel.alice, {}, **BODY, path='/create')
        monkeypatch.setattr(panel.commands, 'service_actions', lambda: None)
    status, created = answer.result(20)
    assert status == 200 and failed
    assert panel.alice.post('/create', json=BODY).json() == created
    until(lambda: created['bot'] in service.pumps, timeout=5)
    assert len([row for row in service.store.catalog() if row['bot'].startswith('bot-')]) == 1


def test_a_stored_bot_is_listed_before_it_has_a_worker(panel, monkeypatch):
    def refuse():
        raise RuntimeError("can't start new thread")

    make = panel.service.worker

    def worker(bot, unit):
        made = make(bot, unit)
        made.start = refuse
        return made

    monkeypatch.setattr(panel.service, 'worker', worker)
    created = panel.alice.post('/create', json=BODY).json()
    row, = [row for row in panel.alice.post('/bots', json={}).json() if row['bot'] == created['bot']]
    assert (row['route'], row['phase'], row['deleting'], row['display_name']) == (created['route'], 'starting', False, 'Reader')
    assert created['bot'] not in {row['bot'] for row in panel.bob.post('/bots', json={}).json()}
    panel.service.store.begin_delete(created['bot'])
    row, = [row for row in panel.alice.post('/bots', json={}).json() if row['bot'] == created['bot']]
    assert (row['phase'], row['deleting']) == ('deleting', True)


def test_a_worker_without_a_thread_is_tried_again_and_stops_nobody(panel, monkeypatch):
    service, make, refused = panel.service, panel.service.worker, []

    def worker(bot, unit):
        made = make(bot, unit)
        if bot.startswith('bot-') and len(refused) < 3:
            def start():
                refused.append(bot)
                raise RuntimeError("can't start new thread")
            made.start = start
        return made

    monkeypatch.setattr(service, 'worker', worker)
    created = panel.alice.post('/create', json=BODY).json()
    until(lambda: created['bot'] in service.pumps, timeout=5)
    assert len(refused) == 3 and service.pumps[created['bot']].is_alive()
    assert {row['bot'] for row in panel.alice.post('/bots', json={}).json()} == {'heron', 'crane', created['bot']}


@pytest.mark.parametrize(('error', 'status'), [
    (sqlite3.OperationalError('disk I/O error'), 504), (OSError('disk'), 504), (RuntimeError('unexpected'), 504),
    (PermissionError('not enrolled'), 403), (ValueError('refused'), 409), (sqlite3.IntegrityError('constraint'), 409)])
def test_only_a_refusal_frees_the_client_id_of_a_creation(panel, monkeypatch, error, status):
    monkeypatch.setattr(panel.service.store, 'create', Mock(side_effect=error))
    assert panel.alice.post('/create', json=BODY).status_code == status


def test_parallel_creations_stop_at_the_limit_of_the_account(panel, monkeypatch):
    monkeypatch.setattr(control, 'MAX_BOTS', 4)  # Alice has two Bots already
    bodies = [{**BODY, 'id': CLIENT.replace('3', str(digit), 1)} for digit in range(6)]
    with ThreadPoolExecutor(6) as pool:
        answers = list(pool.map(lambda body: panel.alice.post('/create', json=body), bodies))
    assert sorted(answer.status_code for answer in answers) == [200, 200, 422, 422, 422, 422]
    assert len(panel.alice.post('/bots', json={}).json()) == 4
    assert panel.bob.post('/create', json=BODY).status_code == 200


def test_a_host_that_stops_says_that_it_did_nothing(panel):
    with panel.commands.commands:
        panel.commands.closing = True
    assert panel.alice.post('/create', json=BODY).status_code == 503
    assert panel.alice.post('/delete', json={'bot': 'heron', 'route': 'heron-room'}).status_code == 503
    assert not panel.service.store.deleting('heron')


@pytest.fixture
def catalog(panel, monkeypatch):
    """Each request to the catalog waits until the test gives it an error or None."""
    asked, lock = [], threading.Lock()

    def resolve(policy):
        call = SimpleNamespace(release=threading.Event(), error=None)
        with lock:
            asked.append(call)
        assert call.release.wait(20)
        if call.error:
            raise call.error

    monkeypatch.setattr(panel.service, 'catalog', SimpleNamespace(resolve=resolve, mcp=SimpleNamespace(revoke=lambda root: None), close=lambda: None))
    body = {**BODY, 'policy': {**BODY['policy'], 'model': 'deerflow:custom'}}
    with ThreadPoolExecutor(2) as pool:
        def create():
            count = len(asked)
            answer = pool.submit(panel.alice.post, '/create', json=body)
            until(lambda: len(asked) > count, timeout=10)

            def finish(error=None):
                asked[count].error = error
                asked[count].release.set()
                return answer.result(20)
            return finish
        try:
            yield create
        finally:
            for call in asked:
                call.release.set()


UNKNOWN_MODEL = ValueError('unknown DeerFlow model')


def test_a_repeat_that_the_catalog_fails_returns_what_the_first_request_stored(panel, catalog):
    first, second = catalog(), catalog()
    created = first()
    assert created.status_code == 200
    repeated = second(UNKNOWN_MODEL)
    assert (repeated.status_code, repeated.json()) == (200, created.json()) and not panel.commands.creating


def test_no_failure_is_a_refusal_while_the_same_creation_still_runs(panel, catalog, monkeypatch):
    create, constraint = panel.service.store.create, [sqlite3.IntegrityError('constraint')]

    def fail_once(*arguments, **fields):
        if constraint:
            raise constraint.pop()
        return create(*arguments, **fields)

    monkeypatch.setattr(panel.service.store, 'create', fail_once)
    first, second = catalog(), catalog()
    assert second().status_code == 504  # the ledger refused it after the catalog had confirmed it
    third = catalog()
    assert third(UNKNOWN_MODEL).status_code == 504
    assert first().status_code == 200 and not panel.commands.creating


@pytest.mark.parametrize(('error', 'status'), [(OSError('no answer'), 503), (PermissionError('not allowed'), 403), (KeyError('id'), 504)])
def test_a_failed_catalog_leaves_nothing_behind(panel, catalog, error, status):
    assert catalog()(error).status_code == status and not panel.commands.creating
    assert catalog()(UNKNOWN_MODEL).status_code == 409 and not panel.commands.creating
    assert catalog()().status_code == 200


def test_many_connections_at_once_are_not_refused(panel):
    """Nothing is accepted while the loops stand still, so only the queue of each socket holds the connections."""
    with panel.commands.commands:
        time.sleep(.1)
        waiting = []
        try:
            for _ in range(40):
                client = socket.socket(socket.AF_UNIX)
                waiting.append(client)
                client.settimeout(2)
                client.connect(panel.server.control)
        finally:
            for client in waiting:
                client.close()
    assert panel.server.request_queue_size == panel.commands.request_queue_size == 128


@pytest.mark.parametrize(('path', 'change'), [
    ('/items', {'action': 'create'}), ('/items', {'key': 'a'}), ('/items', {'route': None}), ('/items', {'config_version': 7}),
    ('/item', {}), ('/item', {'action': 'delete', 'key': 'a'}), ('/item', {'action': ['create']}),
    ('/item', {'action': 'create', 'key': 'a'}), ('/item', {'action': 'create', 'key': 'a', 'title': '\ud800'}),
    ('/item', {'action': 'create', 'key': 'a', 'title': 'b', 'policy': {}}),
    *(('/item', {'action': 'move', 'key': 'a', 'id': 'b', 'state': 'done', 'revision': revision}) for revision in ('1', True, 0, -1, 1.0, 10**18)),
    ('/item', {'action': 'move', 'key': 'a', 'id': 'b', 'state': 'done', 'revision': 1, 'prompt': None})])
def test_a_malformed_item_request_never_reaches_the_host(api, path, change):
    client, server, _ = api
    server.control = '/nonexistent'
    body = {'bot': 'heron', 'route': 'room', 'config_version': 'opened', **change}
    response = client.post(path, headers={'Origin': 'http://' + server.address, 'Content-Type': 'application/json'}, content=json.dumps(body))
    assert (response.status_code, response.json()) == (400, failure('invalid'))


def test_items_are_out_of_reach_without_the_exact_selection(panel):
    alice, bob = panel.alice, panel.bob
    target = selected(alice)
    change = {'key': 'steal', 'title': 'x'}
    for client, wrong in ((bob, target), (alice, {**target, 'route': 'crane-room'}), (alice, {**target, 'bot': 'crane'}),
                          (alice, {**target, 'bot': 'nobody'})):
        assert ask_item(client, wrong) == ask_item(client, wrong, 'create', **change) == (409, failure('unknown_bot'))
    assert ask_item(alice, {**target, 'config_version': 'older'}, 'create', **change) == (412, failure('stale_selection'))
    host.request_host(panel.server.control, ['delete', 'heron'])
    until(lambda: panel.service.store.registration_id('heron') is None, timeout=5)
    until(lambda: 'heron' not in panel.service.pumps, timeout=5)
    host.request_host(panel.server.control, ['register-for', ALICE, 'heron', 'heron-room', 'heron', ''])
    assert ask_item(alice, target, 'create', **change) == (412, failure('stale_selection'))
    assert panel.route.seen == [] and [worker.runtime.boots for worker in panel.service.pumps.values()] == [0, 0]
    assert ask_item(alice, selected(alice)) == (200, {'items': []})


@pytest.mark.parametrize(('end', 'expected'), [
    ('logout', (401, 'session')), ('other account', (403, 'session')), ('token', (403, 'owner')), ('delete', (409, 'unknown_bot')),
    ('register again', (409, 'unknown_bot'))])
def test_an_answer_is_withheld_when_access_ends_while_the_unit_works(panel, end, expected):
    alice, store, status, code = panel.alice, panel.service.store, *expected
    target = selected(alice)
    assert ask_item(alice, target, 'create', key='first', title='private title')[0] == 200

    def cut():
        if end == 'logout':
            del panel.classic.sessions['alice.session']
        elif end == 'other account':
            panel.classic.sessions['alice.session'] = BOB
        elif end == 'token':
            panel.classic.tokens.clear()
        elif end == 'delete':
            store.begin_delete('heron')
        else:
            register_again(store)
        panel.route.during = None

    panel.route.during = cut
    assert ask_item(alice, target, 'create', key='second', title='private title') == (status, failure(code, 'unknown'))
    assert len(panel.route.seen) == 2


def test_a_listing_is_withheld_after_a_logout_and_changed_nothing(panel):
    target = selected(panel.alice)
    panel.route.during = panel.classic.sessions.clear
    assert ask_item(panel.alice, target) == (401, failure('session'))


@pytest.mark.parametrize(('end', 'expected'), [
    ('logout', (401, 'session')), ('gateway', (403, 'owner')), ('token', (403, 'owner')), ('delete', (409, 'unknown_bot')),
    ('register again', (409, 'unknown_bot'))])
def test_a_queued_request_is_never_sent_after_access_ended(panel, monkeypatch, end, expected):
    monkeypatch.setattr(panel.service, 'tick', lambda: None)
    target, store, worker = selected(panel.alice), panel.service.store, panel.service.pumps['heron']
    hold = Hold(panel.route)
    running = worker.ask_items()
    assert hold.entered.wait(5)
    queued = panel.later(panel.alice, target, 'create', key='late', title='x')
    until(lambda: worker.visits, timeout=5)
    if end == 'logout':
        panel.classic.sessions.clear()
    elif end == 'gateway':
        panel.classic.fault = 503
    elif end == 'token':
        panel.classic.tokens.clear()
    elif end == 'delete':
        store.begin_delete('heron')
    else:
        register_again(store)
    hold.release.set()
    status, code = expected
    assert running.result(5) == [] and queued.result(10) == (status, failure(code))
    assert panel.route.seen == [('heron', None)]


def test_a_profile_change_before_an_item_wake_rejects_the_old_selection(panel, monkeypatch):
    target, worker = selected(panel.alice), panel.service.pumps['heron']
    enqueue = worker.ask_items

    def change_profile(*arguments):
        panel.service.store.update('heron', 'heron-room', 'Reader', '', REVOKED, version=target['config_version'])
        return enqueue(*arguments)

    monkeypatch.setattr(worker, 'ask_items', change_profile)
    assert ask_item(panel.alice, target, 'create', key='late', title='x') == (412, failure('stale_selection'))
    assert worker.runtime.boots == 0 and not panel.route.seen


def test_a_session_that_ended_wakes_no_bot(panel, monkeypatch):
    target, worker = selected(panel.alice), panel.service.pumps['heron']
    ask_items = worker.ask_items
    monkeypatch.setattr(worker, 'ask_items', lambda *arguments: (panel.classic.sessions.clear(), ask_items(*arguments))[1])
    assert ask_item(panel.alice, target, 'create', key='late', title='x') == (401, failure('session'))
    assert worker.runtime.boots == 0 and worker.phase == 'stopped' and worker.is_alive() and panel.route.seen == []


@pytest.mark.parametrize(('keys', 'expected'), [(('one', 'two'), [200, 409]), (('same', 'same'), [200, 200])])
def test_simultaneous_moves_have_one_effect(panel, keys, expected):
    target = selected(panel.alice)
    item = ask_item(panel.alice, target, 'create', key='create-1', title='x')[1]['item']
    answers = [panel.later(panel.alice, target, 'move', key=key, id=item['id'], revision=1, state='in_progress') for key in keys]
    answers = sorted((answer.result(10) for answer in answers), key=lambda answer: answer[0])
    assert [status for status, _ in answers] == expected
    current, = ask_item(panel.alice, target)[1]['items']
    assert current['revision'] == 2 and answers[0][1] == {'item': current}
    assert answers[1][1] == {'item': current} or 'stale revision' in answers[1][1]['message']


def test_a_slow_bot_holds_up_no_other_bot_and_its_queue_is_bounded(panel, monkeypatch):
    alice, worker = panel.alice, panel.service.pumps['heron']
    heron, crane = selected(alice), selected(alice, 'crane')
    hold = Hold(panel.route)
    slow = panel.later(alice, heron)
    assert hold.entered.wait(5)
    panel.route.during = None
    ticks, tick = [], panel.service.tick
    monkeypatch.setattr(panel.service, 'tick', lambda: (tick(), ticks.append(1)))
    assert ask_item(alice, crane, 'create', key='create-1', title='x')[0] == 200
    assert {row['bot'] for row in alice.post('/bots', json={}).json()} == {'heron', 'crane'}
    until(lambda: len(ticks) > 2, timeout=5)
    monkeypatch.setattr(edge_server, 'DESK_WAIT', .2)
    assert ask_item(alice, heron, 'create', key='late', title='x') == (503, failure('unavailable'))
    waiting = [worker.ask_items() for _ in range(pump.MAX_VISITS)]
    assert ask_item(alice, heron, 'create', key='late', title='x') == (503, failure('unavailable'))
    assert not slow.done()
    hold.release.set()
    assert slow.result(10) == (200, {'items': []}) and [future.result(5) for future in waiting] == [[]] * pump.MAX_VISITS
    assert [change for _, change in panel.route.seen if change and change['key'] == 'late'] == []


def test_a_lost_answer_is_unknown_and_the_same_key_settles_it(panel):
    target = selected(panel.alice)

    def lose():
        panel.route.during = None
        raise httpx.ReadTimeout('secret detail')

    panel.route.during = lose
    assert ask_item(panel.alice, target, 'create', key='create-1', title='x') == (504, failure('no_answer', 'unknown'))
    status, repeated = ask_item(panel.alice, target, 'create', key='create-1', title='x')
    assert status == 200 and ask_item(panel.alice, target) == (200, {'items': [repeated['item']]})
    panel.route.during = lose
    assert ask_item(panel.alice, target) == (504, failure('no_answer'))


def test_only_the_public_fields_of_an_item_leave_the_desk(panel):
    target = selected(panel.alice)
    item = ask_item(panel.alice, target, 'create', key='create-1', title='x')[1]['item']
    panel.route.answer = [{**item, 'x-boot': 'secret', 'registration_id': 'secret'}]
    assert ask_item(panel.alice, target) == (200, {'items': [item]})
    for answer in ([{'id': 'secret'}], [{**item, 'revision': 'secret'}], [{**item, 'revision': True}], ['secret'], {'failure': 'secret'}):
        panel.route.answer = answer
        assert ask_item(panel.alice, target) == (504, failure('no_answer'))
        assert ask_item(panel.alice, target, 'create', key='create-2', title='x') == (504, failure('no_answer', 'unknown'))
    for status in (401, 403, 404, 503):
        panel.route.answer = {'error': 'secret', 'status': status}
        assert ask_item(panel.alice, target) == (503, failure('unavailable'))


@pytest.mark.parametrize(('reply', 'status', 'code', 'outcome'), [
    (None, 503, 'unavailable', 'unchanged'), (b'', 504, 'no_answer', 'unknown'), (b'[]\n', 504, 'no_answer', 'unknown'),
    (b'{"error":"secret"}\n', 504, 'no_answer', 'unknown'), (b'{"failure":"other","sent":true}\n', 504, 'no_answer', 'unknown')])
def test_a_host_that_disappears_leaves_an_explicit_outcome(api, reply, status, code, outcome):
    client, server, _ = api
    target = {'bot': 'heron', 'route': 'room', 'config_version': 'opened'}
    client.headers['Origin'] = 'http://' + server.address
    with tempfile.TemporaryDirectory(dir='/tmp') as state, socket.socket(socket.AF_UNIX) as control:
        server.control = str(Path(state) / 'control.sock')

        def serve():
            connection, _ = control.accept()
            with connection, connection.makefile('rb') as source:
                source.readline()
                connection.sendall(reply)

        if reply is not None:
            control.bind(server.control)
            control.listen()
            thread = threading.Thread(target=serve)
            thread.start()
        assert ask_item(client, target, 'create', key='create-1', title='x') == (status, failure(code, outcome))
        if reply is not None:
            thread.join(5)


def test_the_desk_changes_items_of_a_real_unit(editor):
    client, control, account = editor
    client.timeout = 60
    created = client.post('/create', json={'display_name': 'Reader'}).json()
    target = selected(client, created['bot'])

    def patient(*arguments, **fields):
        return until(lambda: (answer := ask_item(client, target, *arguments, **fields))[0] != 503 and answer, timeout=90)

    status, first = patient('create', key='create-1', title='发布 1.4')
    assert status == 200 and patient('create', key='create-1', title='发布 1.4') == (200, first)
    move = {'id': first['item']['id'], 'revision': 1, 'state': 'needs_you', 'prompt': '现在发布吗?'}
    status, asked = patient('move', key='ask-1', **move)
    assert status == 200 and asked['item']['revision'] == 2
    status, refused = patient('move', key='ask-2', **move)
    assert (status, refused) == (409, {**failure('refused'), 'message': 'stale revision: the Item is at 2'})
    assert host.request_host(control, ['items', created['bot']]) == [asked['item']]
    if account:
        with pytest.MonkeyPatch.context() as patched:
            patched.setitem(client.headers, 'X-CSRF-Token', 'other')
            assert client.post('/items', json=target).status_code == 403
    assert client.post('/delete', json={key: created[key] for key in ('bot', 'route')}).status_code == 200
    assert ask_item(client, target) == (409, failure('unknown_bot'))


@pytest.mark.parametrize('arguments', [['--owner-gateway', 'http://gateway.example','--workspace-origin', 'https://deerflow.example'],
                                       ['--owner-gateway', 'https://gateway.example'], ['--owner-gateway', ''],
                                       ['--owner-gateway', 'https://gateway.example', '--workspace-origin', 'http://deerflow.example'],
                                       ['--workspace-origin', 'https://deerflow.example']])
def test_a_broken_owner_setup_never_starts_a_local_desk(arguments):
    done = subprocess.run([sys.executable, ROOT / 'desk.py', '--port', '0', *arguments], capture_output=True, text=True, timeout=20, check=False)
    assert done.returncode == 2 and not done.stdout
