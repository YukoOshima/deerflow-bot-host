"""The package against a fake desk over real sockets, behind the kind of middleware that the Gateway uses."""
import json
import re
import socket
import subprocess
import sys
import threading
import time
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from types import SimpleNamespace

import httpx
import pytest
import uvicorn
from deerflow_extension_api.auth import (
    EXTENSION_PRINCIPAL_RESOLVER_KEY,
    ExtensionPrincipal,
)
from fastapi import FastAPI

HERE = Path(__file__).resolve().parent
sys.path[:0] = [str(HERE), str(HERE.parent)]

import deerflow_extension_bots as package
from deerflow_extension_bots import router
from fake_desk import FakeDesk, frame

USER = '11111111-1111-4111-8111-111111111111'
ORIGIN = 'http://localhost:2026'
HEADERS = {'Origin': ORIGIN, 'X-CSRF-Token': 'guard', 'Cookie': 'theme=dark; access_token=session; csrf_token=guard; other=1'}
CHAT = {'bot': 'b', 'route': 'r'}
TURN = {**CHAT, 'seq': 1, 'run_id': 'run-1'}


def until(read, timeout=5):
    deadline = time.monotonic() + timeout
    while not read():
        assert time.monotonic() < deadline, 'timeout'
        time.sleep(.01)


@pytest.fixture
def desk():
    with FakeDesk() as fake:
        yield fake


@pytest.fixture
def gateway(desk):
    principal = SimpleNamespace(value=ExtensionPrincipal(USER))
    app = FastAPI()
    setattr(app.state, EXTENSION_PRINCIPAL_RESOLVER_KEY, lambda request: principal.value)
    app.include_router(router.build_router(desk.url))

    @app.middleware('http')
    async def passthrough(request, call_next):
        return await call_next(request)

    @app.get('/me')
    async def me():
        return {}

    server = uvicorn.Server(uvicorn.Config(app, port=0, log_level='warning', ws='none', lifespan='off'))
    thread = threading.Thread(target=server.run, daemon=True)
    thread.start()
    until(lambda: server.started)
    port = server.servers[0].sockets[0].getsockname()[1]
    with httpx.Client(base_url=f'http://127.0.0.1:{port}', trust_env=False, timeout=20) as client:
        client.principal = principal
        yield client
    server.should_exit = server.force_exit = True
    thread.join(5)


def post(gateway, operation, body, headers=HEADERS):
    return gateway.post('/api/extensions/bots/' + operation, json=body, headers=headers)


def test_only_what_the_desk_needs_is_forwarded(gateway, desk):
    other = '22222222-2222-4222-8222-222222222222'
    noise = {'Referer': 'http://localhost:2026/x', 'X-User-Id': other, 'X-Forwarded-For': '10.0.0.1', 'X-Forwarded-Host': 'evil', 'Authorization': 'Bearer x', 'X-Deerflow-Plugin-Viewer': 'someone'}
    assert post(gateway, f'bots?user={other}&account={other}', {}, {**HEADERS, **noise}).json() == []
    request, = desk.requests
    assert request['line'] == f'POST /{USER}/bots HTTP/1.1' and request['body'] == {}
    names = [name.lower() for name, _ in request['headers']]
    assert sorted(names) == ['accept', 'accept-encoding', 'connection', 'content-length', 'content-type', 'cookie', 'host', 'origin', 'user-agent', 'x-csrf-token']
    headers = {name.lower(): value for name, value in request['headers']}
    assert headers['host'] == desk.url.removeprefix('http://')
    assert headers['cookie'] == 'access_token=session; csrf_token=guard'
    assert headers['origin'] == ORIGIN and headers['x-csrf-token'] == 'guard' and headers['accept-encoding'] == 'identity'


def test_text_is_passed_on_unchanged_and_half_a_surrogate_pair_is_refused(gateway, desk):
    body = {**CHAT, 'id': 'one', 'text': '你好 😀'}
    assert post(gateway, 'send', body).status_code == 202
    assert [request['body'] for request in desk.requests] == [body]
    broken = gateway.post('/api/extensions/bots/send', content=json.dumps({**body, 'text': '\ud83d'}), headers=HEADERS)
    assert (broken.status_code, broken.json()) == (400, {'code': 'invalid'})
    assert len(desk.requests) == 1


def test_send_keeps_the_accepted_status(gateway, desk):
    answer = post(gateway, 'send', {**CHAT, 'id': 'one', 'text': 'hello'})
    assert (answer.status_code, answer.json()) == (202, {'bot': 'b', 'seq': 1})


@pytest.mark.parametrize(('operation', 'body', 'status'), [
    ('delete', CHAT, 404), ('items', CHAT, 404), ('bots', {'bot': 'b'}, 400), ('history', {'route': 'r'}, 400), ('stream', {**TURN, 'seq': True}, 400),
    ('stream', {**TURN, 'seq': '1'}, 400), ('send', {**CHAT, 'id': 'one', 'text': 'x' * 9000}, 400), ('bots', [], 400)])
def test_other_operations_and_bodies_do_not_reach_the_desk(gateway, desk, operation, body, status):
    assert post(gateway, operation, body).status_code == status
    assert not desk.requests


@pytest.mark.parametrize('headers', [
    {'Origin': ''}, {'X-CSRF-Token': ''}, {'Origin': b'http://caf\xe9'}, {'X-CSRF-Token': b'\xe9'}, {'Cookie': b'access_token=\xe9; csrf_token=guard'}, {'Cookie': 'csrf_token=guard'}, {'Cookie': 'access_token=a; access_token=b; csrf_token=guard'}])
def test_incomplete_or_doubled_credentials_do_not_reach_the_desk(gateway, desk, headers):
    kept = {name: value for name, value in {**HEADERS, **headers}.items() if value}
    assert post(gateway, 'bots', {}, kept).json() == {'code': 'no_access'}
    assert not desk.requests


@pytest.mark.parametrize('name', ['Origin', 'X-CSRF-Token'])
def test_a_header_sent_twice_does_not_reach_the_desk(gateway, desk, name):
    assert post(gateway, 'bots', {}, [*HEADERS.items(), (name, HEADERS[name])]).status_code == 403
    assert not desk.requests


@pytest.mark.parametrize('principal', [None, ExtensionPrincipal(USER, is_internal=True), ExtensionPrincipal('../x')])
def test_a_caller_without_a_real_account_does_not_reach_the_desk(gateway, desk, principal):
    gateway.principal.value = principal
    assert post(gateway, 'bots', {}).status_code == 403
    assert not desk.requests


@pytest.mark.parametrize(('answered', 'status', 'code'), [
    (400, 400, 'invalid'), (401, 403, 'session'), (403, 403, 'no_access'), (409, 409, 'conflict'), (302, 503, 'unavailable'), (307, 503, 'unavailable'), (500, 503, 'unavailable'), (503, 503, 'unavailable')])
@pytest.mark.parametrize('operation', ['history', 'stream'])
def test_refusals_of_the_desk_carry_a_code_and_no_detail(gateway, desk, operation, answered, status, code):
    answer = post(gateway, operation, {**(TURN if operation == 'stream' else CHAT), 'bot': str(answered)})
    assert (answer.status_code, answer.json()) == (status, {'code': code})
    assert len(desk.requests) == 1
    until(lambda: not desk.open)


def test_an_answer_without_end_is_unavailable(gateway, desk, monkeypatch):
    monkeypatch.setattr(router, 'ANSWER_LIMIT', 1)
    assert (post(gateway, 'bots', {}).status_code, len(desk.requests)) == (503, 1)


def test_a_body_that_does_not_arrive_is_given_up(gateway, desk, monkeypatch, caplog):
    monkeypatch.setattr(router, 'BODY_WAIT', 1)
    address = (gateway.base_url.host, gateway.base_url.port)
    lines = ['POST /api/extensions/bots/bots HTTP/1.1', 'Host: gateway', *(f'{name}: {value}' for name, value in HEADERS.items()), 'Content-Length: 50', '', '{']
    with socket.create_connection(address, timeout=10) as slow:
        slow.sendall('\r\n'.join(lines).encode())
        started = time.monotonic()
        assert slow.recv(100).startswith(b'HTTP/1.1 503') and .9 < time.monotonic() - started < 5
    with socket.create_connection(address, timeout=10) as leaving:
        leaving.sendall('\r\n'.join(lines).encode())
    time.sleep(.3)
    assert gateway.get('/me').status_code == 200
    assert not [record for record in caplog.records if record.exc_info] and not desk.requests


def test_an_absent_desk_is_unavailable(gateway, desk):
    assert post(gateway, 'bots', {}).status_code == 200
    desk.__exit__()
    assert (post(gateway, 'bots', {}).status_code, post(gateway, 'bots', {}).json()) == (503, {'code': 'unavailable'})


def test_a_hanging_desk_is_given_up_and_blocks_nobody(gateway, desk, monkeypatch):
    monkeypatch.setitem(router.ANSWER_WAIT, 'history', 1)
    with ThreadPoolExecutor(8) as pool:
        waiting = [pool.submit(post, gateway, 'history', {**CHAT, 'bot': 'hang'}) for _ in range(8)]
        until(lambda: desk.open == 8)
        started = time.monotonic()
        assert gateway.get('/me').status_code == 200
        assert time.monotonic() - started < .5
        assert {job.result().status_code for job in waiting} == {503}
    until(lambda: not desk.open)


def test_a_stream_arrives_piece_by_piece(gateway, desk):
    delays = []
    with gateway.stream('POST', '/api/extensions/bots/stream', json={**TURN, 'bot': 'paced'}, headers=HEADERS) as answer:
        assert answer.headers['cache-control'] == 'no-store, no-transform' and answer.headers['content-type'].startswith('text/event-stream')
        for line in answer.iter_lines():
            if '"sent"' in line:
                delays.append(time.time() * 1000 - json.loads(line[6:])[0]['sent'])
    assert len(delays) == 6 and max(delays) < 250


def test_a_browser_that_leaves_a_silent_stream_frees_the_desk(gateway, desk):
    for _ in range(20):
        with gateway.stream('POST', '/api/extensions/bots/stream', json=TURN, headers=HEADERS) as answer:
            assert next(answer.iter_raw()) == frame('metadata', {'run_id': 'run-1'})
            assert desk.open
    until(lambda: not desk.open)
    assert len(desk.requests) == 20 and desk.peak < 5


@pytest.mark.parametrize('address', [None, '', 'https://127.0.0.1:1', 'http://localhost:1', 'http://127.0.0.1', 'http://127.0.0.1:70000', 'http://127.0.0.1:1/',
                                     'http://127.0.0.1:1@example.com', 'http://127.0.0.1:1\n'])
def test_the_desk_address_is_loopback_only(address):
    with pytest.raises(ValueError):
        router.build_router(address)


def test_install_contributes_one_page_and_one_route():
    pages, routers = [], []
    registry = SimpleNamespace(plugin=lambda page: pages.append(page) or True, routers=routers.extend)
    package.install(registry, {'desk_url': 'http://127.0.0.1:8787'})
    assert [page.namespace for page in pages] == ['bots'] and [route.path for route in routers[0].routes] == ['/api/extensions/bots/{operation}']
    with pytest.raises(ValueError):
        package.install(registry, {'desk_url': 'http://127.0.0.1:8787', 'token': 'x'})


def test_the_browser_module_keeps_no_state_outside_its_mount():
    code = (HERE.parent / 'deerflow_extension_bots/static/page.mjs').read_text()
    assert not re.search(r'^(let|var) ', code, re.MULTILINE)
    assert not re.search(r'localStorage|sessionStorage|indexedDB|innerHTML *=|\bwindow\b|globalThis', code)


def test_browser_module():
    subprocess.run(['node', '--test', str(HERE / 'page.test.mjs'), str(HERE / 'mount.test.mjs')], check=True, timeout=60)
