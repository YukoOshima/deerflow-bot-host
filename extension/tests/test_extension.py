"""The package against a fake desk over real sockets, behind the kind of middleware that the Gateway uses."""
import json
import re
import socket
import subprocess
import sys
import threading
import time
import tomllib
from concurrent.futures import ThreadPoolExecutor
from dataclasses import replace
from graphlib import TopologicalSorter
from pathlib import Path
from types import SimpleNamespace

import httpx
import pytest
import uvicorn
from deerflow.extensions.loader import _compatible
from deerflow_extension_api.auth import (
    EXTENSION_PRINCIPAL_RESOLVER_KEY,
    ExtensionPrincipal,
)
from fastapi import FastAPI

HERE = Path(__file__).resolve().parent
sys.path[:0] = [str(HERE), str(HERE.parent)]

import deerflow_extension_bots as package
from deerflow_extension_bots import desk as desk_client
from deerflow_extension_bots import router
from deerflow_extension_bots.operations import OPERATIONS
from fake_desk import FakeDesk, frame

USER = '11111111-1111-4111-8111-111111111111'
ORIGIN = 'http://localhost:2026'
HEADERS = {'Origin': ORIGIN, 'X-CSRF-Token': 'guard', 'Cookie': 'theme=dark; access_token=session; csrf_token=guard; other=1'}
CHAT = {'bot': 'b', 'route': 'r'}
TURN = {**CHAT, 'seq': 1, 'run_id': 'run-1'}
PROFILE = {'display_name': 'Reader', 'instructions': '', 'policy': {'avatar': 'bot', 'model': 'default', 'skills': [], 'tools': []}}
SELECTION = {**CHAT, 'config_version': 'v1'}
FILE = {**CHAT, 'path': 'outputs/报告.md'}
MOVE = {**SELECTION, 'action': 'move', 'key': 'k', 'id': 'i', 'revision': 1, 'state': 'needs_you'}
CHANGES = {
    'create': {'id': '33333333-3333-4333-8333-333333333333', **PROFILE}, 'update': {**SELECTION, **PROFILE}, 'delete': CHAT,
    'retry': {**CHAT, 'retry_token': 't'}, 'item': {**SELECTION, 'action': 'create', 'key': 'k', 'title': 'x'}}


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
    ('handoff', CHAT, 404), ('enroll-owner', {}, 404), ('options', CHAT, 400), ('delete', SELECTION, 400), ('retry', CHAT, 400), ('items', CHAT, 400),
    ('files', FILE, 400), ('file', CHAT, 400), ('file', {**FILE, 'path': ['outputs/a']}, 400),
    ('create', PROFILE, 400), ('create', {**CHANGES['create'], 'route': 'r'}, 400), ('create', {**CHANGES['create'], 'policy': None}, 400),
    ('update', {**CHAT, **PROFILE}, 400), ('update', {**CHANGES['update'], 'policy': []}, 400),
    ('item', SELECTION, 400), ('item', {**MOVE, 'revision': '1'}, 400), ('item', {**MOVE, 'revision': True}, 400), ('item', {**MOVE, 'prompt': None}, 400),
    ('item', {**MOVE, 'action': 'create'}, 400), ('item', {**MOVE, 'action': 'delete'}, 400), ('item', {**MOVE, 'action': ['move']}, 400), ('bots', {'bot': 'b'}, 400), ('history', {'route': 'r'}, 400), ('stream', {**TURN, 'seq': True}, 400),
    ('stream', {**TURN, 'seq': '1'}, 400), ('send', {**CHAT, 'id': 'one', 'text': 'x' * 9000}, 400), ('bots', [], 400)])
def test_other_operations_and_bodies_do_not_reach_the_desk(gateway, desk, operation, body, status):
    assert post(gateway, operation, body).status_code == status
    assert not desk.requests


@pytest.mark.parametrize(('operation', 'body'), [*CHANGES.items(), ('options', {}), ('files', CHAT), ('file', FILE), ('items', SELECTION), ('item', MOVE), ('item', {**MOVE, 'prompt': '现在?'})])
def test_each_operation_is_forwarded_for_the_verified_account_only(gateway, desk, operation, body):
    assert post(gateway, operation, body).status_code == 200
    request, = desk.requests
    assert request['line'] == f'POST /{USER}/{operation} HTTP/1.1' and request['body'] == body


@pytest.mark.parametrize('operation', [*CHANGES, 'send', 'items'])
def test_only_a_profile_with_its_picture_may_be_large(gateway, desk, operation):
    body = {**CHANGES, 'send': {**CHAT, 'id': 'one', 'text': ''}, 'items': SELECTION}[operation]

    def padded(size):
        return json.dumps(body).encode().ljust(size)

    limit = 32768 if operation in ('create', 'update') else 8192
    for size, status in ((limit, {200, 202}), (limit + 1, {400})):
        assert gateway.post('/api/extensions/bots/' + operation, content=padded(size), headers=HEADERS).status_code in status
    assert len(desk.requests) == 1


@pytest.mark.parametrize(('operation', 'limit', 'field'), [('create', 32768, 'instructions'), ('update', 32768, 'instructions'), ('item', 8192, 'title')])
def test_a_body_does_not_grow_on_its_way_to_the_desk(gateway, desk, operation, limit, field):
    def compact(text):
        return json.dumps({**CHANGES[operation], field: text}, separators=(',', ':')).encode()

    body = compact('x' * (limit - len(compact(''))))
    assert len(body) == limit
    assert gateway.post('/api/extensions/bots/' + operation, content=body, headers=HEADERS).status_code == 200
    request, = desk.requests
    assert int({name.lower(): value for name, value in request['headers']}['content-length']) <= limit


@pytest.mark.parametrize(('operation', 'body'), [('items', SELECTION), ('item', MOVE), ('create', CHANGES['create']), ('history', CHAT)])
def test_a_browser_that_leaves_takes_its_request_along(gateway, desk, caplog, operation, body):
    desk.held.add(operation)
    data = json.dumps(body).encode()
    lines = [f'POST /api/extensions/bots/{operation} HTTP/1.1', 'Host: gateway', *(f'{name}: {value}' for name, value in HEADERS.items()), f'Content-Length: {len(data)}', '', '']
    with socket.create_connection((gateway.base_url.host, gateway.base_url.port), timeout=10) as leaving:
        leaving.sendall('\r\n'.join(lines).encode() + data[:5])
        time.sleep(.1)
        leaving.sendall(data[5:])
        until(lambda: desk.open == 1 and desk.requests)
    until(lambda: not desk.open, timeout=3)
    assert [request['body'] for request in desk.requests] == [body]
    assert gateway.get('/me').status_code == 200
    assert not [record for record in caplog.records if record.exc_info]


def test_only_a_creation_can_meet_the_limit_of_bots(gateway, desk):
    for operation in CHANGES:
        desk.prepared[operation] = 422, {'error': 'private detail'}
    full = post(gateway, 'create', CHANGES['create'])
    assert (full.status_code, full.json()) == (422, {'code': 'limit'})
    assert all(post(gateway, operation, CHANGES[operation]).json()['code'] != 'limit' for operation in CHANGES if operation != 'create')


@pytest.mark.parametrize(('operation', 'body', 'known'), [
    ('files', CHAT, {404: 'unsupported', 501: 'unsupported', 409: 'conflict'}),
    ('file', FILE, {404: 'missing', 413: 'large', 501: 'unsupported', 409: 'conflict'})])
def test_a_file_that_cannot_be_shown_has_a_reason(gateway, desk, operation, body, known):
    for status, code in known.items():
        answer = post(gateway, operation, {**body, 'bot': str(status)})
        assert (answer.status_code, answer.json()) == (status, {'code': code})
    assert post(gateway, 'history', {**CHAT, 'bot': '404'}).json() == {'code': 'unavailable'}


def test_a_policy_that_json_cannot_carry_is_refused(gateway, desk):
    for value in ('NaN', '1e999', '"\\ud83d"'):
        body = json.dumps(CHANGES['create']).replace('"default"', value)
        assert gateway.post('/api/extensions/bots/create', content=body, headers=HEADERS).json() == {'code': 'invalid'}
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
@pytest.mark.parametrize('operation', ['history', 'stream', 'options'])
def test_refusals_of_the_desk_carry_a_code_and_no_detail(gateway, desk, operation, answered, status, code):
    if operation == 'options':
        desk.prepared['options'] = answered, {'error': 'private detail'}
    answer = post(gateway, operation, {} if operation == 'options' else {**(TURN if operation == 'stream' else CHAT), 'bot': str(answered)})
    assert (answer.status_code, answer.json()) == (status, {'code': code})
    assert len(desk.requests) == 1
    until(lambda: not desk.open)


@pytest.mark.parametrize('operation', ['create', 'update', 'delete', 'retry'])
def test_a_refused_change_says_which_kind_of_refusal_it_was(gateway, desk, operation):
    for answered, status, code in ((400, 400, 'invalid'), (401, 403, 'session'), (403, 403, 'no_access'), (409, 409, 'conflict'), (412, 412, 'stale'),
                                   (413, 400, 'invalid'), (503, 503, 'unavailable'), (504, 504, 'no_answer'), (500, 504, 'no_answer')):
        desk.prepared[operation] = answered, {'error': 'private detail', 'outcome': 'unchanged', 'message': 'private detail'}
        answer = post(gateway, operation, CHANGES[operation])
        assert (answer.status_code, answer.json()) == (status, {'code': code})


@pytest.mark.parametrize(('answered', 'error', 'outcome', 'status', 'code'), [
    (400, 'invalid', 'unchanged', 400, 'invalid'), (401, 'session', 'unknown', 403, 'session'), (403, 'session', 'unchanged', 403, 'no_access'),
    (403, 'owner', 'unknown', 403, 'no_access'), (404, 'refused', 'unchanged', 404, 'refused'), (409, 'refused', 'unchanged', 409, 'conflict'),
    (409, 'unknown_bot', 'unknown', 409, 'conflict'), (422, 'refused', 'unchanged', 422, 'refused'), (412, 'stale_selection', 'unchanged', 412, 'stale'),
    (503, 'unavailable', 'unchanged', 503, 'unavailable'), (503, 'session', 'unknown', 503, 'unavailable'), (504, 'no_answer', 'unknown', 504, 'no_answer')])
def test_a_refused_item_keeps_its_reason_and_outcome_and_nothing_else(gateway, desk, answered, error, outcome, status, code):
    desk.prepared['item'] = answered, {'error': error, 'outcome': outcome, 'message': 'stale revision: 2', 'registration_id': 'private'}
    answer = post(gateway, 'item', MOVE)
    expected = {'code': code, 'error': error, 'outcome': outcome, **({'message': 'stale revision: 2'} if error == 'refused' else {})}
    assert (answer.status_code, answer.json()) == (status, expected)


@pytest.mark.parametrize('body', [[], None, 'private', {'error': 'private', 'outcome': 'unchanged'}, {'error': 'refused', 'outcome': 'private'}, {'error': ['refused']},
                                  {'error': 'refused', 'outcome': 'unchanged', 'message': 'x' * 9000}])
def test_an_item_refusal_in_an_unknown_form_only_tells_what_its_status_proves(gateway, desk, body):
    for operation, answered, code, outcome in (
            ('item', 400, 'invalid', 'unchanged'), ('item', 403, 'no_access', 'unknown'), ('item', 404, 'refused', 'unchanged'),
            ('item', 409, 'conflict', 'unknown'), ('item', 412, 'stale', 'unknown'), ('item', 422, 'refused', 'unchanged'),
            ('item', 503, 'unavailable', 'unknown'), ('items', 409, 'conflict', 'unchanged'), ('items', 503, 'unavailable', 'unchanged')):
        desk.prepared[operation] = answered, body
        answer = post(gateway, operation, MOVE if operation == 'item' else SELECTION)
        assert (answer.status_code, answer.json()) == (answered, {'code': code, 'outcome': outcome})


def test_the_reason_of_an_item_refusal_is_always_text_that_can_be_sent(gateway, desk):
    for message, shown in (('\ud83d', {'message': '?'}), (7, {}), ({'private': 1}, {})):
        desk.prepared['item'] = 409, {'error': 'refused', 'outcome': 'unchanged', 'message': message}
        assert post(gateway, 'item', MOVE).json() == {'code': 'conflict', 'error': 'refused', 'outcome': 'unchanged', **shown}


@pytest.mark.parametrize(('operation', 'body'), [*CHANGES.items(), ('items', SELECTION)])
def test_a_lost_answer_is_not_the_same_as_a_desk_that_was_never_reached(gateway, desk, operation, body):
    def expected(code, outcome):
        return {'code': code, **({'error': code, 'outcome': outcome} if operation in ('item', 'items') else {})}

    desk.prepared[operation] = None
    lost = post(gateway, operation, body)
    assert (lost.status_code, lost.json()) == (504, expected('no_answer', 'unknown' if operation == 'item' else 'unchanged'))
    desk.__exit__()
    absent = post(gateway, operation, body)
    assert (absent.status_code, absent.json()) == (503, expected('unavailable', 'unchanged'))


def test_an_answer_without_end_is_unavailable(gateway, desk, monkeypatch):
    monkeypatch.setattr(desk_client, 'ANSWER_LIMIT', 1)
    assert (post(gateway, 'bots', {}).status_code, len(desk.requests)) == (503, 1)


def test_a_body_that_does_not_arrive_is_given_up(gateway, desk, monkeypatch, caplog):
    monkeypatch.setattr(router, 'BODY_WAIT', 1)
    address = (gateway.base_url.host, gateway.base_url.port)
    lines = ['POST /api/extensions/bots/bots HTTP/1.1', 'Host: gateway', *(f'{name}: {value}' for name, value in HEADERS.items()), 'Content-Length: 50', '', '{']
    with socket.create_connection(address, timeout=10) as slow:
        slow.sendall('\r\n'.join(lines).encode())
        started = time.monotonic()
        assert slow.recv(100).startswith(b'HTTP/1.1 503') and .9 < time.monotonic() - started < 5
    with socket.create_connection(address, timeout=10) as slow:
        slow.sendall('\r\n'.join(lines).replace('/bots/bots', '/bots/item').replace('Content-Length', 'Connection: close\r\nContent-Length').encode())
        with slow.makefile('rb') as answer:
            assert json.loads(answer.read().rpartition(b'\r\n')[2]) == {'code': 'unavailable', 'error': 'unavailable', 'outcome': 'unchanged'}
    with socket.create_connection(address, timeout=10) as leaving:
        leaving.sendall('\r\n'.join(lines).encode())
    time.sleep(.3)
    assert gateway.get('/me').status_code == 200
    assert not [record for record in caplog.records if record.exc_info] and not desk.requests


def test_an_absent_desk_is_unavailable(gateway, desk):
    assert post(gateway, 'bots', {}).status_code == 200
    desk.__exit__()
    assert (post(gateway, 'bots', {}).status_code, post(gateway, 'bots', {}).json()) == (503, {'code': 'unavailable'})


@pytest.mark.parametrize(('operation', 'body', 'status'), [('history', CHAT, 503), ('item', MOVE, 504), ('update', CHANGES['update'], 504)])
def test_a_hanging_desk_is_given_up_and_blocks_nobody(gateway, desk, monkeypatch, operation, body, status):
    monkeypatch.setitem(OPERATIONS, operation, replace(OPERATIONS[operation], wait=1))
    with ThreadPoolExecutor(8) as pool:
        waiting = [pool.submit(post, gateway, operation, {**body, 'bot': 'hang'}) for _ in range(8)]
        until(lambda: desk.open == 8)
        started = time.monotonic()
        assert gateway.get('/me').status_code == 200
        assert time.monotonic() - started < .5
        assert {job.result().status_code for job in waiting} == {status}
    until(lambda: not desk.open)


def test_every_wait_has_an_end_and_fits_what_is_in_front_of_it():
    # 60 seconds: the page's own limit for Items. 30 seconds: the Next.js proxy, for everything else.
    assert desk_client.IDLE_LIMIT < OPERATIONS['item'].wait == OPERATIONS['items'].wait < 60
    assert all(operation.wait < 30 for operation in OPERATIONS.values() if not operation.item)


def test_an_item_may_answer_later_than_an_idle_stream(gateway, desk, monkeypatch):
    monkeypatch.setattr(desk_client, 'IDLE_LIMIT', .2)
    monkeypatch.setitem(OPERATIONS, 'items', replace(OPERATIONS['items'], wait=2))
    started = time.monotonic()
    assert post(gateway, 'items', {**SELECTION, 'bot': 'hang'}).status_code == 504 and time.monotonic() - started > 1.5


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
            chunks = answer.iter_raw()  # without a name it is collected at once, and that ends the connection
            assert next(chunks) == frame('metadata', {'run_id': 'run-1'})
            assert desk.open
    until(lambda: not desk.open)
    assert len(desk.requests) == 20 and desk.peak < 5


@pytest.mark.parametrize('address', [None, '', 'https://127.0.0.1:1', 'http://localhost:1', 'http://127.0.0.1', 'http://127.0.0.1:70000', 'http://127.0.0.1:1/',
                                     'http://127.0.0.1:1@example.com', 'http://127.0.0.1:1\n'])
def test_the_desk_address_is_loopback_only(address):
    with pytest.raises(ValueError):
        router.build_router(address)


def test_a_host_whose_pages_cannot_call_the_backend_refuses_the_package():
    """DeerFlow 2.2.0 has API 0.2.9 and no `requestBackend`. Without this the page would load there and stay empty."""
    assert package.install.__deerflow_api__ == '0.2.10'
    project = tomllib.loads((HERE.parent / 'pyproject.toml').read_text())['project']
    assert 'deerflow-extension-api>=0.2.10,<0.3' in project['dependencies']
    assert not _compatible(package.install.__deerflow_api__, '0.2.9') and _compatible(package.install.__deerflow_api__, '0.2.16')


@pytest.mark.parametrize('status', [301, 302, 303, 307, 308])
def test_a_redirect_of_the_desk_takes_the_credentials_nowhere(gateway, desk, status):
    with FakeDesk() as elsewhere:
        desk.location = elsewhere.url + '/elsewhere/bots'
        assert post(gateway, 'history', {**CHAT, 'bot': str(status)}).status_code == 503
        assert desk.arrived == 1 and not elsewhere.arrived


def test_install_contributes_one_page_and_one_route():
    pages, routers = [], []
    registry = SimpleNamespace(plugin=lambda page: pages.append(page) or True, routers=routers.extend)
    package.install(registry, {'desk_url': 'http://127.0.0.1:8787'})
    assert [page.namespace for page in pages] == ['bots'] and [route.path for route in routers[0].routes] == ['/api/extensions/bots/{operation}']
    with pytest.raises(ValueError):
        package.install(registry, {'desk_url': 'http://127.0.0.1:8787', 'token': 'x'})


STATIC = HERE.parent / 'deerflow_extension_bots/static'


@pytest.mark.parametrize('file', sorted(STATIC.rglob('*.mjs')), ids=lambda file: file.relative_to(STATIC).as_posix())
def test_a_browser_module_keeps_no_state_outside_its_mount(file):
    code = file.read_text()
    assert not re.search(r'^(export )?(let|var) ', code, re.MULTILINE)
    assert not re.search(r'^(export )?const \w+ = new (Map|Set|WeakMap)', code, re.MULTILINE)
    assert not re.search(r'localStorage|sessionStorage|indexedDB|innerHTML *=|\bwindow\b|globalThis', code)


def relative_paths(code):
    """Every quoted relative path, in a comment too. So the form and the line breaks of an import do not matter."""
    return re.findall(r"""['"`](\.{1,2}/[^'"`]+)['"`]""", code)


@pytest.mark.parametrize('code', [
    "import {a} from '../page.mjs';", "import {\n  a,\n} from '../page.mjs';", "import {a}\n  from '../page.mjs'", 'import {a} from "../page.mjs";',
    "import '../page.mjs';", "export * from '../page.mjs';", "export {a} from '../page.mjs';", "const page = () => import('../page.mjs');",
    "import /* the page */ ('../page.mjs');"])
def test_an_import_of_a_quoted_relative_path_is_seen_in_every_form(code):
    assert relative_paths(code) == ['../page.mjs']


def test_browser_modules_depend_in_one_direction():
    """The parts do not know the page, `ui`, `desk` and `markdown` know no part, and no module imports itself through others."""
    root = STATIC.resolve()
    imports = {file.relative_to(root).as_posix(): [
        (file.parent / target).resolve().relative_to(root).as_posix() for target in relative_paths(file.read_text())]
        for file in root.rglob('*.mjs')}
    below = {'ui': {'ui'}, 'desk': {'desk'}, 'markdown': {'markdown', 'ui'}, 'shell': {'shell', 'desk', 'ui'}, 'items': {'items', 'desk', 'ui'},
             'files': {'files', 'markdown', 'desk', 'ui'}, 'settings': {'settings', 'desk', 'ui'}, 'chat': {'chat', 'items', 'files', 'markdown', 'desk', 'ui'}}
    for file, targets in imports.items():
        assert set(targets) <= imports.keys(), file  # './a.mjs?x' would be another module
        folder = file.rpartition('/')[0]
        assert not folder or {target.rpartition('/')[0] for target in targets} <= below[folder], file
        assert 'page.mjs' not in targets, file
    TopologicalSorter(imports).prepare()  # raises on a cycle


def test_the_manifest_names_every_browser_file():
    manifest = json.loads((STATIC.parent / 'ui_manifest.json').read_text())
    assert manifest['files'] == sorted(f'static/{file.relative_to(STATIC).as_posix()}' for file in STATIC.rglob('*') if file.is_file()) and manifest['entry'] in manifest['files']


def test_browser_modules():
    suites = sorted(HERE.glob('*.test.mjs'))
    assert suites, 'No browser tests found'
    subprocess.run(['node', '--test', *suites], check=True, timeout=120)
