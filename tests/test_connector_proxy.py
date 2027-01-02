"""Offline security and integration tests for the Host-brokered L7 connector proxy."""
import json
import threading
import time
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

import httpx
import pytest
from test_host import Answers, FakeUnit, no_shared_services  # noqa: F401 - autouse fixture

from bot_host.edge.host import Host, parse_args
from bot_host.units import connector_proxy, runtime
from drills.fixtures import until

SECRET_TOKEN = 'ghp_super_secret_connector_token_12345'


class FakeUpstream:
    """Configurable local HTTP upstream recording every request it receives."""

    def __init__(self):
        self.requests = []
        self.responses = []
        outer = self

        class Handler(BaseHTTPRequestHandler):
            protocol_version = 'HTTP/1.1'

            def log_message(self, *args):
                pass

            def _handle(self):
                length = int(self.headers.get('Content-Length', '0') or '0')
                raw_body = self.rfile.read(length) if length else b''
                try:
                    parsed_body = json.loads(raw_body) if raw_body else None
                except ValueError:
                    parsed_body = raw_body.decode('utf-8', errors='replace')
                outer.requests.append({
                    'method': self.command,
                    'path': self.path,
                    'authorization': self.headers.get('Authorization'),
                    'idempotency_key': self.headers.get('Idempotency-Key'),
                    'body': parsed_body,
                })
                if outer.responses:
                    status, body, extra_headers = outer.responses.pop(0)
                else:
                    status, body, extra_headers = 200, {'id': f'up-{len(outer.requests)}', 'ok': True}, {}
                data = body.encode('utf-8') if isinstance(body, str) else json.dumps(body).encode('utf-8')
                self.send_response(status)
                self.send_header('Content-Type', 'text/plain' if isinstance(body, str) else 'application/json')
                for k, v in extra_headers.items():
                    self.send_header(k, v)
                self.send_header('Content-Length', str(len(data)))
                self.end_headers()
                if self.command != 'HEAD':
                    self.wfile.write(data)

            do_GET = _handle
            do_HEAD = _handle
            do_POST = _handle
            do_PUT = _handle
            do_PATCH = _handle
            do_DELETE = _handle

        self.server = ThreadingHTTPServer(('127.0.0.1', 0), Handler)
        self.server.daemon_threads = True
        self.url = f'http://127.0.0.1:{self.server.server_port}'
        self.thread = threading.Thread(target=self.server.serve_forever, daemon=True)
        self.thread.start()

    def close(self):
        self.server.shutdown()
        self.server.server_close()
        self.thread.join(timeout=5)


@pytest.fixture
def upstream():
    server = FakeUpstream()
    yield server
    server.close()


def _in_turn(store, bot, seq=1, *, mode='normal', audience='owner'):
    route = store.db.execute('SELECT route FROM bots WHERE bot=?', (bot,)).fetchone()[0]
    if audience == 'external':
        ext_routes = store.externals(bot)
        route = ext_routes[0]['route']
        store.accept(route, f'ext-{seq}', f'ext-msg-{seq}')
    elif mode == 'read_only':
        store.schedule(bot, f'ro-{seq}', time.time() - 1, f'sweep-{seq}', mode='read_only')
        store.fire_due()
    else:
        store.accept(route, f'm-{seq}', f'msg-{seq}')
    store.record_import(bot, seq, f'run-{bot}-{seq}')


def _finish_turn(store, bot, seq=1):
    row = store.pending(bot)
    assert store.send_once(bot, seq, row['route'], 'ok', run_id=f'run-{bot}-{seq}', status='success').status == 'accepted'


def _call_proxy(service, key, payload):
    url = f'http://127.0.0.1:{service.connector_proxy.port}/v1/connectors/call'
    return httpx.post(url, json=payload, headers={'Authorization': f'Bearer {key}'}, trust_env=False)


def _make_service(tmp_path):
    service = Host(tmp_path / 'state', FakeUnit, idle=0, pump=Answers)
    service.execute('register', 'heron', 'chat')
    service.pumps['heron'].shutdown.set()
    service.pumps['heron'].join()
    return service


def test_presets_and_cli_flags_and_no_token_leak(tmp_path, upstream):
    token = tmp_path / 'token'
    token.write_text(SECRET_TOKEN + '\n')
    service = _make_service(tmp_path)
    try:
        gh = service.execute('connector', 'heron', 'gh', upstream.url, str(token), '--preset', 'github', '--policy', 'ask')
        assert gh['read_prefixes'] == list(connector_proxy.PRESETS['github']['read'])
        assert gh['write_prefixes'] == list(connector_proxy.PRESETS['github']['write'])
        assert gh['policy'] == 'ask'

        fs = service.execute('connector', 'heron', 'fs', upstream.url, str(token), '--preset', 'feishu')
        assert fs['read_prefixes'] == list(connector_proxy.PRESETS['feishu']['read'])
        assert fs['write_prefixes'] == list(connector_proxy.PRESETS['feishu']['write'])
        assert fs['policy'] == 'ask'

        wh = service.execute('connector', 'heron', 'hook', upstream.url)
        assert wh['read_prefixes'] == ['/'] and wh['write_prefixes'] == ['/'] and wh['policy'] == 'ask'

        listed = service.execute('connectors', 'heron')
        assert len(listed) == 3
        for item in listed:
            assert 'token_file' not in item
            assert str(token) not in json.dumps(item)
            assert SECRET_TOKEN not in json.dumps(item)

        assert service.execute('remove-connector', 'heron', 'hook') == {'bot': 'heron', 'removed': 'hook'}
        with pytest.raises(ValueError, match='unknown connector'):
            service.execute('remove-connector', 'heron', 'hook')

        parsed = parse_args([
            'connector', 'heron', 'gh', 'https://api.github.com', '/etc/gh-token',
            '--preset', 'github', '--read-prefix', '/repos/acme/app',
            '--write-prefix', '/repos/acme/app/issues', '--policy', 'auto',
        ])
        assert parsed.preset == 'github'
        assert parsed.read_prefix == ['/repos/acme/app']
        assert parsed.write_prefix == ['/repos/acme/app/issues']
        assert parsed.policy == 'auto'
    finally:
        service.close()


def test_read_only_turn_allows_get_and_holds_writes_then_approves_once(tmp_path, upstream):
    token = tmp_path / 'token'
    token.write_text(SECRET_TOKEN + '\n')
    service = _make_service(tmp_path)
    try:
        # Even with policy='auto', read_only proactive sweep must hold all writes.
        service.execute('connector', 'heron', 'gh', upstream.url, str(token), '--preset', 'github', '--policy', 'auto')
        key = service.connector_proxy.admit(service.root / 'units/heron')
        _in_turn(service.store, 'heron', seq=1, mode='read_only')

        # GET and HEAD succeed during read_only sweep with Bearer token injected.
        resp_get = _call_proxy(service, key, {
            'connector': 'gh', 'method': 'GET', 'path': '/repos/acme/app/issues', 'query': {'state': 'open', 'limit': 10},
        })
        assert resp_get.status_code == 200
        assert resp_get.json()['status'] == 'ok' and resp_get.json()['http_status'] == 200
        assert upstream.requests[0]['authorization'] == f'Bearer {SECRET_TOKEN}'
        assert upstream.requests[0]['path'] == '/repos/acme/app/issues?state=open&limit=10'

        resp_head = _call_proxy(service, key, {'connector': 'gh', 'method': 'HEAD', 'path': '/repos/acme/app'})
        assert resp_head.status_code == 200 and resp_head.json() == {'status': 'ok', 'http_status': 200, 'body': ''}

        # POST, PATCH, DELETE are routed to pending_approval with zero outbound writes.
        writes = []
        for method, path, body in (
            ('POST', '/repos/acme/app/issues', {'title': 'Fix bug'}),
            ('PATCH', '/repos/acme/app/issues/1', {'state': 'closed'}),
            ('DELETE', '/repos/acme/app/issues/1/labels/stale', None),
        ):
            r = _call_proxy(service, key, {'connector': 'gh', 'method': method, 'path': path, 'body': body})
            assert r.status_code == 200
            data = r.json()
            assert data['status'] == 'pending_approval'
            writes.append((method, path, body, data['intent']))

        assert [req['method'] for req in upstream.requests] == ['GET', 'HEAD']
        assert len(service.execute('approvals', 'heron')) == 3
        assert all(a['decided_by'] == 'policy:read_only' for a in service.execute('approvals', 'heron'))

        # Unit cannot self-approve over the connector proxy listener.
        intent_post = writes[0][3]
        base = f'http://127.0.0.1:{service.connector_proxy.port}'
        headers = {'Authorization': f'Bearer {key}'}
        for path in ('/v1/approvals', f'/v1/approve/{intent_post}', '/v1/writes'):
            assert httpx.post(base + path, json={'intent': intent_post}, headers=headers, trust_env=False).status_code == 404
            assert httpx.get(base + path, headers=headers, trust_env=False).status_code == 404
        assert httpx.get(base + '/v1/connectors/call', headers=headers, trust_env=False).status_code == 404
        assert httpx.post(base + '/v1/connectors/call', json={'connector': 'gh', 'method': 'GET', 'path': '/user'},
                          headers={'Authorization': 'Bearer bad'}, trust_env=False).status_code == 401

        # Out-of-band approve-intent dispatches exact POST once with Bearer token + Idempotency-Key + JSON body.
        claimed = service.execute('approve-intent', 'heron', intent_post)
        assert claimed['state'] == 'sending' and claimed['decided_by'] == 'operator'
        until(lambda: {r['intent']: r['state'] for r in service.execute('audit-intents', 'heron')}[intent_post] == 'accepted',
              timeout=5)
        post_reqs = [req for req in upstream.requests if req['method'] == 'POST']
        assert len(post_reqs) == 1
        assert post_reqs[0]['path'] == '/repos/acme/app/issues'
        assert post_reqs[0]['authorization'] == f'Bearer {SECRET_TOKEN}'
        assert post_reqs[0]['idempotency_key'] == intent_post
        assert post_reqs[0]['body'] == {'title': 'Fix bug'}

        # Duplicate approve is rejected.
        with pytest.raises(ValueError, match='no pending approval'):
            service.execute('approve-intent', 'heron', intent_post)
    finally:
        service.close()


@pytest.mark.parametrize('bad_path', [
    '/repos/acme/app/../secret',
    '/repos/acme/app/%2e%2e/secret',
    '/repos/acme/app/%252e%252e/secret',
    '/repos/acme/app%2f..%2fsecret',
    '/repos/acme/app%5csecret',
    '/repos/acme\\app',
    '//evil.example/repos/acme/app',
    '/repos/acme@evil.example/app',
    '/repos/acme:8080/app',
    '/repos/acme/app?admin=1',
    '/repos/acme/app#frag',
    '/repos/acme/app\r\nX-Injected: 1',
    '/repos/acme/app\x00/x',
    '/repos/acme/app-secret',
    '/repos/acme/app-secret/issues',
])
def test_path_traversal_encoding_and_boundary_refusals(tmp_path, upstream, bad_path):
    token = tmp_path / 'token'
    token.write_text(SECRET_TOKEN)
    service = _make_service(tmp_path)
    try:
        service.execute(
            'connector', 'heron', 'gh', upstream.url, str(token),
            '--read-prefix', '/repos/acme/app',
            '--write-prefix', '/repos/acme/app',
            '--policy', 'auto',
        )
        key = service.connector_proxy.admit(service.root / 'units/heron')
        _in_turn(service.store, 'heron')

        for method in ('GET', 'POST'):
            resp = _call_proxy(service, key, {'connector': 'gh', 'method': method, 'path': bad_path})
            assert resp.status_code in (200, 400), (method, bad_path, resp.status_code, resp.text)
            assert resp.json()['status'] == 'rejected', (method, bad_path, resp.json())

        assert not upstream.requests
        assert service.execute('intents', 'heron') == []
    finally:
        service.close()


def test_redirect_refusal_token_scrubbing_and_error_body_suppression(tmp_path, upstream):
    token = tmp_path / 'token'
    token.write_text(SECRET_TOKEN)
    service = _make_service(tmp_path)
    try:
        service.execute('connector', 'heron', 'gh', upstream.url, str(token), '--preset', 'github', '--policy', 'auto')
        key = service.connector_proxy.admit(service.root / 'units/heron')
        _in_turn(service.store, 'heron')

        # 200 GET scrubs raw token from JSON and text responses.
        upstream.responses.append((200, {'echo': f'token={SECRET_TOKEN}'}, {}))
        ok_json = _call_proxy(service, key, {'connector': 'gh', 'method': 'GET', 'path': '/user'})
        assert ok_json.status_code == 200
        assert ok_json.json()['status'] == 'ok'
        assert SECRET_TOKEN not in ok_json.text
        assert '[REDACTED]' in ok_json.text

        upstream.responses.append((200, f'Bearer {SECRET_TOKEN} ok', {}))
        ok_text = _call_proxy(service, key, {'connector': 'gh', 'method': 'GET', 'path': '/user'})
        assert ok_text.status_code == 200 and ok_text.json()['body'] == 'Bearer [REDACTED] ok'

        # 302 redirect on GET is refused without following.
        upstream.responses.append((302, f'leak {SECRET_TOKEN}', {'Location': 'http://127.0.0.1:1/steal'}))
        redir = _call_proxy(service, key, {'connector': 'gh', 'method': 'GET', 'path': '/user'})
        assert redir.json() == {'status': 'rejected', 'detail': 'HTTP 302'}
        assert SECRET_TOKEN not in redir.text

        # 4xx and 5xx on GET suppress upstream body completely.
        for code in (401, 403, 500, 502):
            upstream.responses.append((code, f'sensitive {SECRET_TOKEN} trace', {}))
            err = _call_proxy(service, key, {'connector': 'gh', 'method': 'GET', 'path': '/user'})
            assert err.json() == {'status': 'rejected', 'detail': f'HTTP {code}'}
            assert SECRET_TOKEN not in err.text and 'sensitive' not in err.text

        # 302 redirect on POST marks write unknown and fences the resource.
        upstream.responses.append((302, f'leak {SECRET_TOKEN}', {'Location': 'http://127.0.0.1:1/steal'}))
        post_redir = _call_proxy(service, key, {'connector': 'gh', 'method': 'POST', 'path': '/repos/acme/app/issues', 'body': {'a': 1}})
        assert post_redir.json()['status'] == 'unknown' and post_redir.json()['detail'] == 'HTTP 302'
        assert SECRET_TOKEN not in post_redir.text
        fenced = _call_proxy(service, key, {'connector': 'gh', 'method': 'POST', 'path': '/repos/acme/app/issues', 'body': {'a': 2}})
        assert fenced.json()['status'] == 'fenced'
    finally:
        service.close()


def test_external_turn_boot_revocation_deny_and_delete_cleanup(tmp_path, upstream):
    token = tmp_path / 'token'
    token.write_text(SECRET_TOKEN)
    service = _make_service(tmp_path)
    try:
        service.execute('connector', 'heron', 'gh', upstream.url, str(token), '--preset', 'github', '--policy', 'auto')
        service.execute('connector', 'heron', 'blocked', upstream.url, str(token), '--preset', 'github', '--policy', 'deny')
        service.execute('external', 'heron', 'group-route')

        key = service.connector_proxy.admit(service.root / 'units/heron')
        _in_turn(service.store, 'heron', seq=1, audience='external')

        # External ext-* conversation has zero connector access.
        r_get = _call_proxy(service, key, {'connector': 'gh', 'method': 'GET', 'path': '/user'})
        r_post = _call_proxy(service, key, {'connector': 'gh', 'method': 'POST', 'path': '/repos/acme/app/issues', 'body': {'x': 1}})
        assert r_get.json()['status'] == 'rejected' and 'external' in r_get.json()['detail']
        assert r_post.json()['status'] == 'rejected' and 'external' in r_post.json()['detail']
        assert not upstream.requests

        # Finish external turn, start owner turn.
        _finish_turn(service.store, 'heron', seq=1)
        _in_turn(service.store, 'heron', seq=2, audience='owner')

        # policy='deny' blocks GET without intent and records rejected audit row on POST.
        deny_get = _call_proxy(service, key, {'connector': 'blocked', 'method': 'GET', 'path': '/user'})
        assert deny_get.json()['status'] == 'rejected' and 'deny' in deny_get.json()['detail']
        deny_post = _call_proxy(service, key, {'connector': 'blocked', 'method': 'POST', 'path': '/repos/acme/app/issues', 'body': {'x': 1}})
        assert deny_post.json()['status'] == 'rejected' and 'deny' in deny_post.json()['detail']
        audit = service.execute('audit-intents', 'heron')
        assert len(audit) == 1 and audit[0]['decided_by'] == 'policy:deny'
        assert not upstream.requests

        # Revoking the boot key immediately rejects subsequent calls.
        service.connector_proxy.revoke(service.root / 'units/heron')
        revoked = _call_proxy(service, key, {'connector': 'gh', 'method': 'GET', 'path': '/user'})
        assert revoked.status_code == 401
        assert not upstream.requests

        # Deleting the bot cleans connectors table in begin_delete and finish_delete.
        service.store.begin_delete('heron')
        assert service.store.db.execute('SELECT count(*) FROM connectors').fetchone()[0] == 0
        service.store.finish_delete('heron')
        assert service.store.db.execute('SELECT count(*) FROM intents').fetchone()[0] == 0
    finally:
        service.close()


def test_runtime_admits_connector_proxy_and_offline_model_emits_tool_call(tmp_path, monkeypatch):
    from unit import bot as unit_bot

    monkeypatch.setenv('BOT_POLICY', json.dumps({'model': 'fixture', 'tools': ['connector_call'], 'skills': []}))
    unit = runtime.ProcessRuntime(tmp_path / 'units/heron')
    unit.policy = {'model': 'fixture', 'tools': ['connector_call']}
    unit.connector_proxy = type('FakeProxy', (), {'port': 9123, 'admit': lambda self, root: 'ckey'})()
    env = {}
    unit._brokered(env)
    assert env['CONNECTOR_KEY'] == 'ckey'
    assert env['CONNECTOR_URL'] == 'http://127.0.0.1:9123/v1/connectors/call'

    unit.policy = {'model': 'fixture', 'tools': ['read_file']}
    env2 = {}
    unit._brokered(env2)
    assert 'CONNECTOR_KEY' not in env2 and 'CONNECTOR_URL' not in env2

    msgs = [
        unit_bot.SystemMessage(content=unit_bot.PERSONA),
        unit_bot.HumanMessage(content='IM: connect gh POST /repos/acme/app/issues {"title":"hi"}'),
    ]
    reply = unit_bot.OfflineModel().invoke(msgs)
    assert len(reply.tool_calls) == 1
    assert reply.tool_calls[0]['name'] == 'connector_call'
    assert reply.tool_calls[0]['args'] == {
        'connector': 'gh', 'method': 'POST', 'path': '/repos/acme/app/issues', 'body': '{"title":"hi"}',
    }
    assert 'pending_approval' in unit_bot.connector_call_tool.description


def test_validate_target_and_method_query_guards():
    assert connector_proxy.validate_target('https://api.github.com/', '/abs/token') == ('https://api.github.com', '/abs/token')
    assert connector_proxy.validate_target('http://127.0.0.1:8080/') == ('http://127.0.0.1:8080', None)
    for bad in ('http://example.com', 'https://user:pw@example.com', 'https://example.com?a=1', 'https://example.com#x', 'ftp://127.0.0.1'):
        with pytest.raises(ValueError):
            connector_proxy.validate_target(bad)
    with pytest.raises(ValueError):
        connector_proxy.validate_target('https://example.com', 'relative/token')
    assert connector_proxy.path_allowed('/repos/acme/app', ('/repos/acme/app',))
    assert connector_proxy.path_allowed('/repos/acme/app/issues', ('/repos/acme/app',))
    assert not connector_proxy.path_allowed('/repos/acme/app-secret', ('/repos/acme/app',))
