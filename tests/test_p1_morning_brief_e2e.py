"""End-to-end Dots + Duet + Muse Morning Brief and adversarial security tests for P1."""
import json
import sqlite3
import tempfile
import threading
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from urllib.parse import urlsplit

import httpx
import pytest
from test_host import Answers, FakeUnit, no_shared_services  # noqa: F401 - autouse fixture

from bot_host import owner
from bot_host.desk import desk
from bot_host.edge import host
from bot_host.edge.host import Host
from bot_host.units.connector_proxy import MAX_RESPONSE_BYTES
from deploy import botctl
from drills.fake_classic import ALICE, BOB, FakeClassic, write_token
from drills.fixtures import until

GITHUB_TOKEN = 'ghp_super_secret_morning_brief_token_9876543210'


class MockUpstream:
    """Local mock GitHub/Feishu L7 API server."""

    def __init__(self, secret=GITHUB_TOKEN):
        self.secret = secret
        self.requests = []
        self.lock = threading.Lock()
        self.redirect_target = 'http://127.0.0.1:1/ssrf-target'
        parent = self

        class Handler(BaseHTTPRequestHandler):
            def log_message(self, *args):
                pass

            def _read_body(self):
                length = int(self.headers.get('Content-Length') or '0')
                return self.rfile.read(length).decode('utf-8', errors='replace') if length else ''

            def _send_json(self, status, payload, extra_headers=None):
                data = json.dumps(payload).encode()
                self.send_response(status)
                self.send_header('Content-Type', 'application/json')
                self.send_header('Content-Length', str(len(data)))
                for key, value in (extra_headers or {}).items():
                    self.send_header(key, value)
                self.end_headers()
                self.wfile.write(data)

            def _record(self, method, body):
                parsed = urlsplit(self.path)
                with parent.lock:
                    parent.requests.append({
                        'method': method,
                        'path': parsed.path,
                        'query': parsed.query,
                        'authorization': self.headers.get('Authorization'),
                        'idempotency_key': self.headers.get('Idempotency-Key'),
                        'body': body,
                    })

            def _handle(self, method):
                raw = self._read_body()
                self._record(method, raw)
                parsed = urlsplit(self.path)
                if parsed.path == '/repos/acme/app/issues':
                    if method == 'GET':
                        return self._send_json(200, [{'number': 42, 'title': 'Ship morning brief'}])
                    if method == 'POST':
                        return self._send_json(201, {'id': 'issue-99', 'url': parsed.path})
                if parsed.path == '/repos/acme/app/echo-token':
                    return self._send_json(200, {'note': f'leaked={parent.secret}', 'ok': True})
                if parsed.path == '/repos/acme/app/echo-boundary':
                    # Place the token right across MAX_RESPONSE_BYTES so naive truncation splits it.
                    prefix = 'x' * (MAX_RESPONSE_BYTES - 8)
                    data = (prefix + parent.secret + '-tail').encode('utf-8')
                    self.send_response(200)
                    self.send_header('Content-Type', 'text/plain')
                    self.send_header('Content-Length', str(len(data)))
                    self.end_headers()
                    self.wfile.write(data)
                    return
                if parsed.path == '/repos/acme/app/echo-id' and method == 'POST':
                    # Token starts near char 195 so slicing before scrubbing would leak a prefix.
                    return self._send_json(201, {'id': ('a' * 195) + parent.secret})
                if parsed.path == '/repos/acme/app/error-403':
                    return self._send_json(403, {'error': f'denied {parent.secret}', 'account': 'sensitive'})
                if parsed.path == '/repos/acme/app/error-500':
                    return self._send_json(500, {'trace': f'stack {parent.secret}'})
                if parsed.path == '/repos/acme/app/redirect-302':
                    return self._send_json(
                        302,
                        {'detail': f'redirecting {parent.secret}'},
                        extra_headers={'Location': parent.redirect_target},
                    )
                if parsed.path == '/repos/acme/app-evil/issues':
                    return self._send_json(200, {'evil': True})
                return self._send_json(404, {'error': f'missing {parent.secret}'})

            def do_GET(self):
                self._handle('GET')

            def do_POST(self):
                self._handle('POST')

            def do_PUT(self):
                self._handle('PUT')

            def do_PATCH(self):
                self._handle('PATCH')

            def do_DELETE(self):
                self._handle('DELETE')

            def do_HEAD(self):
                self._handle('HEAD')

        self.server = ThreadingHTTPServer(('127.0.0.1', 0), Handler)
        self.url = f'http://127.0.0.1:{self.server.server_port}'
        self.thread = threading.Thread(target=self.server.serve_forever, daemon=True)
        self.thread.start()

    def posts(self):
        with self.lock:
            return [req for req in self.requests if req['method'] in ('POST', 'PUT', 'PATCH', 'DELETE')]

    def close(self):
        self.server.shutdown()
        self.server.server_close()
        self.thread.join(timeout=2)


@pytest.fixture
def upstream():
    server = MockUpstream()
    yield server
    server.close()


def _call_proxy(service, key, payload, path='/v1/connectors/call', method='POST'):
    url = f'http://127.0.0.1:{service.connector_proxy.port}{path}'
    headers = {'Authorization': f'Bearer {key}'}
    if method == 'GET':
        return httpx.get(url, headers=headers, trust_env=False)
    return httpx.post(url, json=payload, headers=headers, trust_env=False)


def _stop_pump(service, bot):
    service.pumps[bot].shutdown.set()
    service.pumps[bot].join()


def _finish_turn(store, bot, seq, run_id):
    route = next(row['route'] for row in store.catalog() if row['bot'] == bot)
    assert store.send_once(bot, seq, route, 'Morning brief ready.', run_id=run_id, status='success').status == 'accepted'
    store.end_boot(bot)


def test_morning_brief_e2e_and_botctl_connectors(upstream, tmp_path):
    token_file = tmp_path / 'github.token'
    token_file.write_text(GITHUB_TOKEN + '\n')
    token_file.chmod(0o600)

    cli = botctl.command_line()
    parsed = cli.parse_args(['--instance', '/tmp/i', 'connectors', 'heron'])
    assert parsed.command == 'connectors' and parsed.bot == 'heron'

    with tempfile.TemporaryDirectory(dir='/tmp') as state, desk.Server(('127.0.0.1', 0), desk.Desk) as desk_server:
        root = Path(state)
        desk_server.control = str(root / 'control.sock')
        desk_server.workspace_origin = None
        desk_server.gateway = None
        desk_server.address = f'127.0.0.1:{desk_server.server_port}'
        with host.Server(desk_server.control, host.Handler) as commands:
            service = commands.host = Host(root, FakeUnit, idle=0, pump=Answers)
            threads = [threading.Thread(target=srv.serve_forever, args=(.01,)) for srv in (desk_server, commands)]
            for thread in threads:
                thread.start()
            try:
                created = host.request_host(desk_server.control, ['register', 'heron', 'chat'])
                assert created['bot'] == 'heron'
                _stop_pump(service, 'heron')

                # Configure GitHub connector with preset + auto policy, plus a read-only morning cron.
                added = host.request_host(desk_server.control, [
                    'connector', 'heron', 'github', upstream.url, str(token_file),
                    '--preset', 'github', '--policy', 'auto',
                ])
                assert added['policy'] == 'auto'
                listing = host.request_host(desk_server.control, ['connectors', 'heron'])
                assert listing == [{
                    'name': 'github',
                    'base_url': upstream.url,
                    'has_token': True,
                    'read_prefixes': ['/repos/', '/search/', '/user'],
                    'write_prefixes': ['/repos/'],
                    'policy': 'auto',
                }]
                assert str(token_file) not in json.dumps(listing)
                assert GITHUB_TOKEN not in json.dumps(listing)

                cron_added = host.request_host(
                    desk_server.control,
                    ['cron', 'heron', 'morning-brief', '0 9 * * *', 'Prepare morning brief', '--read-only'],
                )
                assert cron_added['mode'] == 'read_only'

                # Fire the read-only morning cron turn.
                service.store.db.execute(
                    "UPDATE alarms SET due=1 WHERE event_id=(SELECT rule FROM crons WHERE name='morning-brief')"
                )
                service.store.fire_due()
                event = service.store.pending('heron')
                assert event['source'] == 'cron' and event['mode'] == 'read_only'

                unit_root = root / 'units/heron'
                service.sentinel.admit(unit_root)
                conn_key = service.connector_proxy.admit(unit_root)
                service.store.record_import('heron', event['seq'], 'run-morning-1')

                # GET read succeeds during read_only proactive sweep with injected Bearer token.
                read_resp = _call_proxy(service, conn_key, {
                    'connector': 'github',
                    'method': 'GET',
                    'path': '/repos/acme/app/issues',
                })
                assert read_resp.status_code == 200
                assert read_resp.json() == {
                    'status': 'ok',
                    'http_status': 200,
                    'body': [{'number': 42, 'title': 'Ship morning brief'}],
                }
                assert upstream.requests[-1]['authorization'] == f'Bearer {GITHUB_TOKEN}'

                # POST write is automatically intercepted into pending_approval with zero outbound POST.
                write_payload = {
                    'connector': 'github',
                    'method': 'POST',
                    'path': '/repos/acme/app/issues',
                    'body': {'title': 'Daily brief', 'labels': ['morning']},
                }
                held_resp = _call_proxy(service, conn_key, write_payload)
                assert held_resp.status_code == 200
                held = held_resp.json()
                assert held['status'] == 'pending_approval'
                intent = held['intent']
                assert not upstream.posts()

                # Bot finishes turn and stops (boot is cleared and unit key revoked).
                _finish_turn(service.store, 'heron', event['seq'], 'run-morning-1')
                service.sentinel.revoke(unit_root)
                service.connector_proxy.revoke(unit_root)
                assert service.store.catalog()[0]['boot'] is None

                # Zero token leakage in control.db or WAL file.
                for suffix in ('control.db', 'control.db-wal'):
                    db_file = root / suffix
                    if db_file.exists():
                        assert GITHUB_TOKEN.encode() not in db_file.read_bytes()

                # Owner reviews /approvals on Desk and approves while Bot is stopped.
                desk_headers = {'Origin': f'http://{desk_server.address}'}
                with httpx.Client(base_url=f'http://{desk_server.address}', headers=desk_headers, trust_env=False) as client:
                    pending = client.post('/approvals', json={'bot': 'heron'})
                    assert pending.status_code == 200
                    rows = pending.json()
                    assert len(rows) == 1
                    assert rows[0]['intent'] == intent
                    assert rows[0]['resource'] == 'connector:github:POST:/repos/acme/app/issues'
                    assert rows[0]['decided_by'] == 'policy:read_only'
                    assert GITHUB_TOKEN not in pending.text

                    approved = client.post('/approve', json={'bot': 'heron', 'intent': intent})
                    assert approved.status_code == 200
                    assert approved.json()['state'] == 'sending'

                    until(lambda: client.post('/audit', json={'bot': 'heron'}).json()[0]['state'] == 'accepted', timeout=5)
                    audit = client.post('/audit', json={'bot': 'heron'}).json()
                    assert len(audit) == 1
                    assert audit[0]['state'] == 'accepted'
                    assert audit[0]['decided_by'] == 'owner'
                    assert audit[0]['detail'] == 'issue-99'
                    assert GITHUB_TOKEN not in json.dumps(audit)
                    assert client.post('/approvals', json={'bot': 'heron'}).json() == []

                # Exact one outbound POST dispatched with Bearer token and Idempotency-Key.
                posts = upstream.posts()
                assert len(posts) == 1
                assert posts[0]['path'] == '/repos/acme/app/issues'
                assert posts[0]['authorization'] == f'Bearer {GITHUB_TOKEN}'
                assert posts[0]['idempotency_key'] == intent
                assert json.loads(posts[0]['body']) == {'title': 'Daily brief', 'labels': ['morning']}

                # Verify clean read-only SQLite state too.
                conn = sqlite3.connect(root / 'control.db')
                try:
                    assert conn.execute("SELECT state, decided_by FROM intents WHERE intent=?", (intent,)).fetchone() == (
                        'accepted', 'owner',
                    )
                finally:
                    conn.close()
            finally:
                desk_server.shutdown()
                commands.shutdown()
                for thread in threads:
                    thread.join()
                service.close()


def test_adversarial_scrubbing_path_safety_and_self_approval_refusal(upstream, tmp_path):
    token_file = tmp_path / 'github.token'
    token_file.write_text(GITHUB_TOKEN + '\n')

    service = Host(tmp_path / 'state', FakeUnit, idle=0, pump=Answers)
    try:
        service.execute('register', 'heron', 'chat')
        _stop_pump(service, 'heron')
        service.execute(
            'connector', 'heron', 'github', upstream.url, str(token_file),
            '--read-prefix', '/repos/acme/app',
            '--write-prefix', '/repos/acme/app',
            '--policy', 'auto',
        )
        service.store.accept('chat', 'm1', 'run security checks')
        unit_root = tmp_path / 'state/units/heron'
        service.sentinel.admit(unit_root)
        conn_key = service.connector_proxy.admit(unit_root)
        service.store.record_import('heron', 1, 'run-sec-1')

        # 1. Token echo scrubbed on 200 JSON, across MAX_RESPONSE_BYTES boundary, and in POST id past char 200.
        echo = _call_proxy(service, conn_key, {'connector': 'github', 'method': 'GET', 'path': '/repos/acme/app/echo-token'})
        assert echo.status_code == 200 and echo.json()['status'] == 'ok'
        assert GITHUB_TOKEN not in echo.text and '[REDACTED]' in echo.text

        boundary = _call_proxy(service, conn_key, {'connector': 'github', 'method': 'GET', 'path': '/repos/acme/app/echo-boundary'})
        assert boundary.status_code == 200 and boundary.json()['status'] == 'ok'
        assert GITHUB_TOKEN not in boundary.text and GITHUB_TOKEN[:5] not in boundary.text
        assert '[REDACTED]' in boundary.text

        id_echo = _call_proxy(service, conn_key, {
            'connector': 'github',
            'method': 'POST',
            'path': '/repos/acme/app/echo-id',
            'body': {'x': 1},
        })
        assert id_echo.status_code == 200 and id_echo.json()['status'] == 'accepted'
        assert GITHUB_TOKEN not in id_echo.text and GITHUB_TOKEN[:5] not in id_echo.text
        assert id_echo.json()['detail'].startswith('a' * 195 + '[REDA')

        # 2. Body suppression on 4xx, 5xx, and 302 redirect (no SSRF follow, no Location leak).
        for path, expected_code in (
            ('/repos/acme/app/error-403', 'HTTP 403'),
            ('/repos/acme/app/error-500', 'HTTP 500'),
            ('/repos/acme/app/redirect-302', 'HTTP 302'),
        ):
            res = _call_proxy(service, conn_key, {'connector': 'github', 'method': 'GET', 'path': path})
            assert res.status_code == 200
            assert res.json() == {'status': 'rejected', 'detail': expected_code}
            assert GITHUB_TOKEN not in res.text
            assert 'ssrf-target' not in res.text

        # 3. Traversal, double-encoding, encoded slash/backslash, //, @, :, prefix collision, disallowed verbs.
        posts_before = len(upstream.posts())
        bad_paths = (
            '/repos/acme/app/../secret',
            '/repos/acme/app/%2e%2e/secret',
            '/repos/acme/app/%252e%252e/secret',
            '/repos/acme/app/a%2fb',
            '/repos/acme/app/a%5cb',
            '/repos/acme//app/issues',
            '//evil.example/repos/acme/app/issues',
            '/repos/acme@evil.example/app/issues',
            '/repos/acme:8080/app/issues',
            '/repos/acme/app-evil/issues',
        )
        for bad_path in bad_paths:
            for verb in ('GET', 'POST'):
                res = _call_proxy(service, conn_key, {'connector': 'github', 'method': verb, 'path': bad_path})
                if bad_path == '/repos/acme/app-evil/issues':
                    assert res.status_code == 200 and res.json()['status'] == 'rejected', (verb, bad_path, res.text)
                else:
                    assert res.status_code == 400 and res.json()['status'] == 'rejected', (verb, bad_path, res.text)
        for verb in ('OPTIONS', 'TRACE', 'CONNECT'):
            res = _call_proxy(service, conn_key, {'connector': 'github', 'method': verb, 'path': '/repos/acme/app/issues'})
            assert res.status_code == 400 and res.json()['status'] == 'rejected'
        assert len(upstream.posts()) == posts_before
        assert not any(req['path'] == '/repos/acme/app-evil/issues' for req in upstream.requests)

        # 4. Unit CONNECTOR_KEY cannot approve or list approvals.
        for path in ('/v1/approvals', '/v1/connectors/approve', '/v1/approve/fake'):
            assert _call_proxy(service, conn_key, {'intent': 'fake'}, path=path).status_code == 404
            assert _call_proxy(service, conn_key, None, path=path, method='GET').status_code == 404
    finally:
        service.close()


def test_external_conversation_and_cross_tenant_isolation(upstream, tmp_path):
    token_file = tmp_path / 'github.token'
    token_file.write_text(GITHUB_TOKEN + '\n')
    classic = FakeClassic()

    with tempfile.TemporaryDirectory(dir='/tmp') as state, desk.Server(('127.0.0.1', 0), desk.Desk) as desk_server:
        root = Path(state)
        desk_server.control = str(root / 'control.sock')
        desk_server.workspace_origin = 'https://deerflow.example'
        desk_server.gateway = owner.Gateway(classic.url)
        desk_server.address = f'127.0.0.1:{desk_server.server_port}'
        with host.Server(desk_server.control, host.Handler) as commands:
            service = commands.host = Host(root, FakeUnit, idle=0, pump=Answers, owner_gateway=classic.url)
            threads = [threading.Thread(target=srv.serve_forever, args=(.01,)) for srv in (desk_server, commands)]
            for thread in threads:
                thread.start()
            try:
                service.ingress(['enroll-owner', write_token(root, 'alice')])
                service.ingress(['enroll-owner', write_token(root, 'bob')])
                service.execute('register-for', ALICE, 'alice-bot', 'alice-chat')
                _stop_pump(service, 'alice-bot')
                service.execute(
                    'connector', 'alice-bot', 'github', upstream.url, str(token_file),
                    '--preset', 'github', '--policy', 'ask',
                )
                service.execute('external', 'alice-bot', 'group-1')

                unit_root = root / 'units/alice-bot'
                service.sentinel.admit(unit_root)
                conn_key = service.connector_proxy.admit(unit_root)

                # Turn 1: external ext-* conversation cannot GET or POST on any connector.
                service.store.accept('group-1', 'ext-msg-1', 'read secret issues')
                ext_event = service.store.pending('alice-bot')
                assert ext_event['thread'].startswith('ext-')
                service.store.record_import('alice-bot', ext_event['seq'], 'run-ext-1')

                for method in ('GET', 'POST'):
                    res = _call_proxy(service, conn_key, {
                        'connector': 'github',
                        'method': method,
                        'path': '/repos/acme/app/issues',
                        **({'body': {'title': 'pwn'}} if method == 'POST' else {}),
                    })
                    assert res.status_code == 200
                    assert res.json()['status'] == 'rejected'
                    assert 'external' in res.json()['detail']
                assert not upstream.requests
                assert service.store.fail_external(
                    'alice-bot', ext_event['seq'], 'group-1', run_id='run-ext-1', failure='tool refused',
                ).status == 'accepted'

                # Turn 2: Owner A queues a pending connector write; Owner B cannot view, approve, reject, or audit it.
                service.store.accept('alice-chat', 'owner-msg-1', 'open issue')
                owner_event = service.store.pending('alice-bot')
                service.store.record_import('alice-bot', owner_event['seq'], 'run-owner-1')
                held = _call_proxy(service, conn_key, {
                    'connector': 'github',
                    'method': 'POST',
                    'path': '/repos/acme/app/issues',
                    'body': {'title': 'Alice private'},
                }).json()
                assert held['status'] == 'pending_approval'
                intent = held['intent']

                def browser(name, account):
                    return httpx.Client(base_url=f'http://{desk_server.address}/{account}', trust_env=False, headers={
                        'Origin': desk_server.workspace_origin,
                        'X-CSRF-Token': 'csrf',
                        'Cookie': f'access_token={name}.session; csrf_token=csrf',
                    })

                with browser('alice', ALICE) as alice, browser('bob', BOB) as bob:
                    for route, body in (
                        ('/approvals', {'bot': 'alice-bot'}),
                        ('/audit', {'bot': 'alice-bot'}),
                        ('/approve', {'bot': 'alice-bot', 'intent': intent}),
                        ('/reject', {'bot': 'alice-bot', 'intent': intent, 'reason': 'cross-tenant'}),
                    ):
                        assert bob.post(route, json=body).status_code == 409, route
                    assert not upstream.posts()

                    pending = alice.post('/approvals', json={'bot': 'alice-bot'})
                    assert pending.status_code == 200 and pending.json()[0]['intent'] == intent
                    approved = alice.post('/approve', json={'bot': 'alice-bot', 'intent': intent})
                    assert approved.status_code == 200
                    assert approved.json()['decided_by'] == f'owner:{ALICE}'
                    until(lambda: alice.post('/audit', json={'bot': 'alice-bot'}).json()[0]['state'] == 'accepted', timeout=5)
                    assert len(upstream.posts()) == 1
                    assert alice.post('/audit', json={'bot': 'alice-bot'}).json()[0]['decided_by'] == f'owner:{ALICE}'
            finally:
                desk_server.shutdown()
                commands.shutdown()
                for thread in threads:
                    thread.join()
                service.close()
                classic.close()
