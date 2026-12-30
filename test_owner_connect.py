"""Owner self-enrollment through a real desk and control socket, with a local Gateway stand-in."""
import json
import stat
import tarfile
import threading
import uuid
from concurrent.futures import ThreadPoolExecutor
from contextlib import contextmanager
from http.cookies import SimpleCookie

import pytest

import test_deploy
import test_desk
import test_owner
from bot_host import owner
from bot_host.desk import desk
from bot_host.edge import host
from drills.fake_classic import ALICE, BOB, FakeClassic, Handler, token, write_token
from drills.fixtures import until
from test_deploy import botctl, configure, create
from test_desk import browser
from test_owner import Answers, FakeUnit, reply

short, api, quick = test_deploy.short, test_desk.api, test_owner.quick

PATS = '/api/v1/auth/pats'
WORKSPACE = 'https://deerflow.example'


class GatewayHandler(Handler):
    def do_GET(self):
        fault = self.server.classic.bearer_fault
        if self.headers['Authorization'] and fault:
            return self.answer(fault, b'{}')
        super().do_GET()

    def valid_session(self):
        cookies = SimpleCookie(self.headers['Cookie'] or '')
        return (set(cookies) == {'access_token', 'csrf_token'}
                and cookies['access_token'].value == 'alice.session'
                and cookies['csrf_token'].value == self.headers['X-CSRF-Token'] == 'csrf'
                and not self.headers['Authorization'])

    def do_POST(self):
        if self.path != PATS or not self.valid_session():
            return self.answer(403, b'{}')
        gateway = self.server.classic
        body = json.loads(self.rfile.read(int(self.headers['Content-Length'])))
        key = str(uuid.uuid4())
        value = token(uuid.uuid4().hex)
        gateway.created[key] = value
        gateway.bodies.append(body)
        gateway.tokens[value] = gateway.issued_to
        answer = {'id': key, 'name': body['name'], 'scopes': body['scopes'],
                  'created_at': '2026-01-01T00:00:00Z', 'expires_at': '2026-04-01T00:00:00Z'}
        if not gateway.omit_token:
            answer['token'] = value
        self.answer(201, json.dumps(answer).encode())

    def do_DELETE(self):
        if not self.path.startswith(PATS + '/') or not self.valid_session():
            return self.answer(403, b'{}')
        gateway = self.server.classic
        key = self.path.removeprefix(PATS + '/')
        if key not in gateway.created:
            return self.answer(404, b'{}')
        gateway.revoked.append(key)
        gateway.tokens.pop(gateway.created[key], None)
        self.answer(200, b'{"message":"Token revoked"}')


@pytest.fixture
def gateway():
    classic = FakeClassic()
    classic.server.RequestHandlerClass = GatewayHandler
    classic.bearer_fault, classic.issued_to, classic.omit_token = None, ALICE, False
    classic.created, classic.bodies, classic.revoked = {}, [], []
    yield classic
    classic.close()


@contextmanager
def running(root, gateway, **settings):
    control = str(root / 'control.sock')
    with desk.Server(('127.0.0.1', 0), desk.Desk) as api, host.Server(control, host.Handler) as commands:
        api.control, api.workspace_origin = control, WORKSPACE
        api.gateway, api.address = owner.Gateway(gateway.url), f'127.0.0.1:{api.server_port}'
        commands.host = host.Host(root, FakeUnit, pump=Answers, owner_gateway=gateway.url, **settings)
        threads = [threading.Thread(target=server.serve_forever, args=(.01,)) for server in (api, commands)]
        for thread in threads:
            thread.start()
        try:
            with browser(api, 'alice', ALICE) as client:
                yield client, commands.host
        finally:
            api.shutdown()
            commands.shutdown()
            for thread in threads:
                thread.join()
            commands.host.close()


@pytest.fixture
def opened(short, gateway, quick):
    with running(short, gateway, self_enroll=True) as pair:
        yield pair


def only_token(root):
    path, = (root / 'owners').iterdir()
    return path


def state(client, operation):
    response = client.post('/' + operation, json={})
    assert response.status_code == 200
    return response.json()


def test_disabled_by_default_but_manual_enrollment_still_works(short, gateway, quick):
    with running(short, gateway) as (client, service):
        for operation in ('access', 'connect'):
            assert state(client, operation) == {'state': 'closed'}
        control = str(short / 'control.sock')
        assert host.request_host(control, ['desk', ALICE, ['connect', token('alice')]]) == {'state': 'closed'}
        assert not service.store.token_file(ALICE)
        assert host.request_host(control, ['enroll-owner', write_token(short, 'alice')]) == {'account': ALICE}
        assert state(client, 'access') == {'state': 'ready'}
        assert client.post('/create', json={'display_name': 'Reader'}).status_code == 200
        assert not gateway.created


def test_local_host_cannot_enable_enrollment(short, quick):
    with pytest.raises(ValueError, match='owner'):
        host.Host(short, FakeUnit, pump=Answers, self_enroll=True).close()


def test_disabling_enrollment_preserves_existing_grants_until_revocation(short, gateway, quick):
    with running(short, gateway, self_enroll=True) as (client, _):
        assert state(client, 'connect') == {'state': 'ready'}
    (short / 'control.sock').unlink(missing_ok=True)
    with running(short, gateway) as (client, _):
        assert state(client, 'access') == {'state': 'ready'}
        value, = gateway.created.values()
        gateway.tokens.pop(value)
        assert state(client, 'access') == {'state': 'closed'}
        assert state(client, 'connect') == {'state': 'closed'}
        assert len(gateway.created) == 1


def test_opt_in_is_an_owner_only_host_setting(short, monkeypatch):
    root = create(short / 'instance')
    calls = {}
    monkeypatch.setattr(botctl, 'redeliver_early_stop', lambda: None)
    monkeypatch.setattr(botctl, 'become', lambda _, script, args, env: calls.update({script: args}))
    botctl.serve(botctl.Instance(root), 'edge')
    assert '--self-enroll' not in calls['host.py']
    configure(root, edge='self_enroll = true')
    with pytest.raises(botctl.DeployError):
        botctl.Instance(root)
    configure(root, edge='owner_gateway = "https://deerflow.example"')
    instance = botctl.Instance(root)
    for component in ('edge', 'desk'):
        botctl.serve(instance, component)
    assert '--self-enroll' in calls['host.py'] and '--self-enroll' not in calls['desk.py']


def test_two_tabs_grant_once_and_the_bot_replies(opened, gateway, short, capfd, caplog):
    client, service = opened
    assert state(client, 'access') == {'state': 'needed'}
    assert not gateway.created
    barrier = threading.Barrier(2, timeout=5)

    def click():
        barrier.wait()
        return state(client, 'connect')

    with ThreadPoolExecutor(2) as pool:
        clicks = [pool.submit(click) for _ in range(2)]
        assert [click.result() for click in clicks] == [{'state': 'ready'}] * 2
    assert state(client, 'access') == {'state': 'ready'}
    assert gateway.bodies == [{'name': 'Bots page (Bot Host)', 'scopes': ['subagents:read'], 'expires_in_days': 90}]
    value, = gateway.created.values()
    path = only_token(short)
    assert service.store.token_file(ALICE)
    assert path.read_text().strip() == value
    assert stat.S_IMODE(path.stat().st_mode) == 0o600
    assert stat.S_IMODE(path.parent.stat().st_mode) == 0o700
    assert not gateway.revoked
    made = client.post('/create', json={'id': str(uuid.uuid4()), 'display_name': 'Reader'})
    assert made.status_code == 200 and value not in made.text
    bot = made.json()['bot']
    assert service.store.account(bot) == ALICE
    sent = client.post('/send', json={'bot': bot, 'route': made.json()['route'], 'id': 'once', 'text': 'hello'})
    assert sent.status_code == 202 and value not in sent.text
    assert reply(service, sent.json()['seq'], bot) == 'ok'
    assert value not in ''.join(capfd.readouterr()) + caplog.text
    assert all(value.encode() not in file.read_bytes() for file in short.glob('control.db*'))


def test_only_the_viewers_live_session_can_grant(opened, gateway):
    client, _ = opened
    for op in ('/access', '/connect'):
        for headers in ({'Origin': 'https://other.example'}, {'X-CSRF-Token': 'wrong'}):
            assert client.post(op, headers=headers, json={}).status_code == 403
        request = client.build_request('POST', op, json={})
        del request.headers['X-CSRF-Token']
        assert client.send(request).status_code == 403
        for extra in ({'account': BOB}, {'token': token('bob')}):
            assert client.post(op, json=extra).status_code == 400
    gateway.sessions['alice.session'] = BOB
    assert client.post('/connect', json={}).status_code == 403
    gateway.sessions.clear()
    assert client.post('/connect', json={}).status_code == 401
    assert not gateway.created


def test_another_accounts_token_is_revoked_and_never_installed(opened, gateway, short, capfd, caplog):
    client, service = opened
    gateway.issued_to = BOB
    refusal = client.post('/connect', json={})
    assert refusal.is_error
    key, = gateway.created
    assert gateway.revoked == [key]
    assert not service.store.token_file(ALICE) and not service.store.token_file(BOB)
    assert not list((short / 'owners').glob('*'))
    value = gateway.created[key]
    assert value not in refusal.text + ''.join(capfd.readouterr()) + caplog.text
    assert all(value.encode() not in file.read_bytes() for file in short.glob('control.db*'))


def test_a_failed_replacement_preserves_the_current_registration(opened, gateway, short):
    client, service = opened
    assert state(client, 'connect') == {'state': 'ready'}
    previous, = gateway.created.values()
    original_registration = service.store.token_file(ALICE)
    gateway.tokens.pop(previous)
    gateway.issued_to = BOB
    assert client.post('/connect', json={}).is_error
    assert service.store.token_file(ALICE) == original_registration
    assert only_token(short).read_text().strip() == previous
    assert len(gateway.created) == 2 and gateway.revoked == [next(reversed(gateway.created))]


def test_restore_neither_copies_nor_reuses_the_original_token(short, gateway, quick):
    instance = botctl.Instance(create(short / 'original', edge=f'owner_gateway = "{gateway.url}"\nself_enroll = true'))
    with running(instance.state, gateway, self_enroll=True) as (client, _):
        assert state(client, 'connect') == {'state': 'ready'}
    original, = gateway.created.values()
    archive = short / 'copy.tar'
    botctl.backup(instance, archive)
    assert original.encode() not in archive.read_bytes()
    restored = create(short / 'restored')
    with tarfile.open(archive) as bundle:
        assert not any(name.startswith('state/owners/') for name in bundle.getnames())
        bundle.extractall(restored, filter='data')
    with running(restored / 'state', gateway, self_enroll=True) as (client, _):
        assert state(client, 'access') == {'state': 'needed'}
        assert state(client, 'connect') == {'state': 'ready'}
        assert state(client, 'access') == {'state': 'ready'}
    assert len(gateway.created) == 2
    assert only_token(instance.state).read_text().strip() == original
    assert only_token(restored / 'state').read_text().strip() == next(reversed(gateway.created.values()))


def test_local_mode_has_no_enrollment_routes(api):
    client, server, request = api
    client.headers['Origin'] = 'http://' + server.address
    for op in ('/access', '/connect'):
        assert client.post(op, json={}).is_client_error
    request.assert_not_called()


@pytest.mark.parametrize('registered', [True, False])
def test_a_lost_host_reply_only_revokes_unregistered_tokens(opened, gateway, monkeypatch, registered):
    client, _ = opened

    def lose_reply(path, command):
        if command[2][0] != 'connect':
            return host.request_host(path, command)
        if registered:
            host.request_host(path, command)
        raise ConnectionResetError

    monkeypatch.setattr(desk, 'request_host', lose_reply)
    result = client.post('/connect', json={})
    key, = gateway.created
    assert gateway.created[key] not in result.text
    if registered:
        assert not gateway.revoked
        assert state(client, 'access') == {'state': 'ready'}
    else:
        assert result.is_error and gateway.revoked == [key]
        assert state(client, 'access') == {'state': 'needed'}


def test_creation_with_an_id_but_no_token_is_rolled_back(opened, gateway, short):
    client, service = opened
    gateway.omit_token = True
    assert client.post('/connect', json={}).is_error
    key, = gateway.created
    assert gateway.revoked == [key]
    assert not service.store.token_file(ALICE)
    assert not list((short / 'owners').glob('*'))


def test_a_storage_failure_revokes_the_new_token(opened, gateway, short):
    client, service = opened
    with service.store.transaction() as db:
        db.execute("CREATE TRIGGER full BEFORE INSERT ON owners BEGIN SELECT RAISE(ABORT, 'out of space'); END")
    result = client.post('/connect', json={})
    key, = gateway.created
    assert result.is_error and gateway.revoked == [key]
    assert not service.store.token_file(ALICE)
    assert not list((short / 'owners').glob('*'))


def test_self_enrollment_does_not_remove_a_manual_token_file(opened, gateway, short):
    client, _ = opened
    folder = short / 'owners'
    folder.mkdir(mode=0o700, exist_ok=True)
    manual = folder / f'{ALICE}.manual'
    manual.write_text(token('alice'))
    manual.chmod(0o600)
    assert host.request_host(str(short / 'control.sock'), ['enroll-owner', str(manual)]) == {'account': ALICE}
    gateway.tokens.pop(token('alice'))
    assert state(client, 'connect') == {'state': 'ready'}
    assert manual.exists() and manual.read_text() == token('alice')


def test_a_missing_manual_file_can_be_replaced_without_writing_to_it(opened, gateway, short):
    client, _ = opened
    path = write_token(short, 'alice')
    assert host.request_host(str(short / 'control.sock'), ['enroll-owner', path]) == {'account': ALICE}
    (short / 'alice.token').unlink()
    assert state(client, 'access') == {'state': 'needed'}
    assert state(client, 'connect') == {'state': 'ready'}
    assert not (short / 'alice.token').exists()
    assert only_token(short).read_text().strip() in gateway.created.values()


def test_unusable_token_verdicts_do_not_trigger_renewal(opened, gateway):
    client, _ = opened
    assert state(client, 'connect') == {'state': 'ready'}
    for status in (503, 200):
        gateway.bearer_fault = status
        for op in ('/access', '/connect'):
            assert client.post(op, json={}).status_code == 503
    assert len(gateway.created) == 1 and not gateway.revoked


def test_renewal_clears_a_stopped_bots_warning_without_sending_another_message(opened, gateway):
    client, service = opened
    assert state(client, 'connect') == {'state': 'ready'}
    bot = client.post('/create', json={'display_name': 'Reader'}).json()
    sent = client.post('/send', json={**bot, 'id': 'first', 'text': 'hello'})
    assert reply(service, sent.json()['seq'], bot['bot']) == 'ok'
    value, = gateway.created.values()
    gateway.tokens.pop(value)
    worker = service.pumps[bot['bot']]
    until(lambda: worker.held and worker.phase == 'stopped' and not worker.revoked.is_set(), timeout=5)
    assert state(client, 'bots')[0]['held']
    assert state(client, 'connect') == {'state': 'ready'}
    assert not state(client, 'bots')[0].get('held')
    assert worker.runtime.boots == 1
    assert only_token(service.root).read_text().strip() != value


def test_renewal_resumes_a_queued_message(opened, gateway):
    client, service = opened
    assert state(client, 'connect') == {'state': 'ready'}
    bot = client.post('/create', json={'display_name': 'Reader'}).json()
    value, = gateway.created.values()
    gateway.tokens.pop(value)
    sent = client.post('/send', json={'bot': bot['bot'], 'route': bot['route'], 'id': 'queued', 'text': 'hello'})
    assert sent.status_code == 202
    worker = service.pumps[bot['bot']]
    until(lambda: worker.held, timeout=5)
    assert state(client, 'access') == {'state': 'needed'}
    assert state(client, 'connect') == {'state': 'ready'}
    assert len(gateway.created) == 2
    assert reply(service, sent.json()['seq'], bot['bot']) == 'ok'
    assert not worker.held
