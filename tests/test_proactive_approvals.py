"""Adversarial and end-to-end tests for Sentinel out-of-band approvals and read-only proactive sweeps."""
import asyncio
import json
import sqlite3
import tempfile
import threading
import time
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import AsyncMock

import httpx
import pytest
from langchain_core.messages import HumanMessage, SystemMessage
from test_host import Answers, FakeUnit, no_shared_services  # noqa: F401 - autouse fixture

from bot_host import owner
from bot_host.desk import desk
from bot_host.edge import host
from bot_host.edge.host import Host, parse_args
from bot_host.ledger import schema
from bot_host.ledger.control import Control
from deploy import botctl
from drills.fake_classic import ALICE, BOB, FakeClassic, write_token
from drills.fake_target import TOKEN, Target
from drills.fixtures import until


@pytest.fixture
def target():
    server = Target()
    yield server
    server.release.set()
    server.shutdown()
    server.server_close()


def in_turn(store, bot, seq=1, *, mode='normal'):
    """Place the Bot in an active owner turn with the requested mode."""
    if seq == 1:
        store.begin_boot(bot)
    route = store.db.execute('SELECT route FROM bots WHERE bot=?', (bot,)).fetchone()[0]
    if mode == 'read_only':
        store.schedule(bot, f'ro-{seq}', time.time() - 1, f'sweep-{seq}', mode='read_only')
        store.fire_due()
    else:
        store.accept(route, f'm{seq}', f'hi-{seq}')
    store.record_import(bot, seq, f'run-{bot}-{seq}')


def propose(service, bot, resource, content):
    boot = next((row['boot'] for row in service.store.catalog() if row['bot'] == bot), None)
    return service.sentinel.propose(bot, boot, resource, content)


def finish_turn(store, bot, seq=1, *, run_id=None):
    route = next(row['route'] for row in store.catalog() if row['bot'] == bot)
    assert store.send_once(bot, seq, route, 'ok', run_id=run_id or f'run-{bot}-{seq}', status='success').status == 'accepted'


def test_ask_policy_holds_persists_blocks_unit_self_approval_and_dispatches_once(tmp_path, target):
    token = tmp_path / 'token'
    token.write_text(TOKEN + '\n')
    state = tmp_path / 'state'

    service = Host(state, FakeUnit, idle=0, pump=Answers)
    try:
        service.execute('register', 'heron', 'chat')
        service.pumps['heron'].shutdown.set()
        service.pumps['heron'].join()
        assert service.execute('grant', 'heron', 'tracker', target.url, str(token), '--policy', 'ask') == {
            'bot': 'heron', 'grant': 'tracker', 'policy': 'ask'}
        grants = service.execute('grants', 'heron')
        assert grants == [{'name': 'tracker', 'url': target.url, 'has_token': True, 'policy': 'ask'}]
        assert str(token) not in json.dumps(grants)

        in_turn(service.store, 'heron')
        held = propose(service, 'heron', 'tracker/issue-7', 'shipped')
        assert held['status'] == 'pending_approval' and not target.seen
        intent = held['intent']

        # Replaying during the same turn returns the held status without creating a duplicate or sending HTTP.
        assert propose(service, 'heron', 'tracker/issue-7', 'shipped') == held
        assert not target.seen

        # Control.intents() keeps the exact legacy 5-key shape.
        legacy_row, = service.execute('intents', 'heron')
        assert set(legacy_row.keys()) == {'intent', 'seq', 'resource', 'state', 'detail'}
        assert legacy_row['state'] == 'pending_approval'

        # Unit cannot self-approve over the Sentinel listener even with a valid boot key.
        unit_key = service.sentinel.admit(service.root / 'units/heron')
        base = f'http://127.0.0.1:{service.sentinel.port}'
        headers = {'Authorization': f'Bearer {unit_key}'}
        for path in ('/v1/approvals', f'/v1/approve/{intent}', f'/v1/writes/{intent}/approve'):
            assert httpx.post(base + path, json={'intent': intent}, headers=headers, trust_env=False).status_code == 404
            assert httpx.get(base + path, headers=headers, trust_env=False).status_code == 404
        assert httpx.post(base + '/v1/writes', json={'resource': 'tracker/issue-7', 'content': 'shipped'},
                          headers={'Authorization': 'Bearer wrong'}, trust_env=False).status_code == 401
        assert not target.seen
    finally:
        service.close()

    # Pending approval survives a host restart with zero outbound HTTP.
    restarted = Host(state, FakeUnit, idle=0, pump=Answers)
    try:
        restarted.pumps['heron'].shutdown.set()
        restarted.pumps['heron'].join()
        pending = restarted.execute('approvals', 'heron')
        assert len(pending) == 1 and pending[0]['intent'] == intent
        assert pending[0]['content'] == 'shipped' and pending[0]['decided_by'] == 'policy:ask'
        assert pending[0]['decided_at'] is None and TOKEN not in json.dumps(pending)

        # Out-of-band approval works even while the Bot is stopped / between turns.
        finish_turn(restarted.store, 'heron')
        assert restarted.store.catalog()[0]['boot'] is None
        claimed = restarted.execute('approve-intent', 'heron', intent)
        assert claimed == {'bot': 'heron', 'intent': intent, 'state': 'sending',
                           'resource': 'tracker/issue-7', 'decided_by': 'operator'}

        # Second approval attempt is refused immediately.
        with pytest.raises(ValueError, match='no pending approval'):
            restarted.execute('approve-intent', 'heron', intent)

        until(lambda: restarted.execute('audit-intents', 'heron')[0]['state'] == 'accepted', timeout=5)
        assert len(target.seen) == 1
        assert target.seen[0] == {'intent': intent, 'resource': 'tracker/issue-7', 'content': 'shipped',
                                  'authorization': 'Bearer ' + TOKEN, 'key': intent}
        audit, = restarted.execute('audit-intents', 'heron')
        assert audit['decided_by'] == 'operator' and audit['decided_at'] is not None
        assert restarted.execute('approvals', 'heron') == []

        # Replaying the exact same intent in a re-opened turn returns cached accepted with no second HTTP.
        restarted.store.begin_boot('heron')
        restarted.store.db.execute('UPDATE bots SET ack=0 WHERE bot=?', ('heron',))
        replayed = propose(restarted, 'heron', 'tracker/issue-7', 'shipped')
        assert replayed['status'] == 'accepted' and replayed['intent'] == intent and len(target.seen) == 1
    finally:
        restarted.close()


def test_deny_policy_and_reject_intent_send_no_http(tmp_path, target):
    service = Host(tmp_path, FakeUnit, idle=0, pump=Answers)
    try:
        service.execute('register', 'heron', 'chat')
        service.pumps['heron'].shutdown.set()
        service.pumps['heron'].join()
        service.execute('grant', 'heron', 'blocked', target.url, '--policy', 'deny')
        service.execute('grant', 'heron', 'gated', target.url, '--policy', 'ask')
        in_turn(service.store, 'heron')

        denied = propose(service, 'heron', 'blocked/item', 'nope')
        assert denied['status'] == 'rejected' and 'deny' in denied['detail']

        held = propose(service, 'heron', 'gated/item', 'maybe')
        assert held['status'] == 'pending_approval'
        rejected = service.execute('reject-intent', 'heron', held['intent'], '--reason', 'not needed')
        assert rejected == {'bot': 'heron', 'intent': held['intent'], 'state': 'rejected',
                            'detail': 'not needed', 'decided_by': 'operator'}
        with pytest.raises(ValueError, match='no pending approval'):
            service.execute('approve-intent', 'heron', held['intent'])

        audit = {row['resource']: row for row in service.execute('audit-intents', 'heron')}
        assert audit['blocked/item']['decided_by'] == 'policy:deny'
        assert audit['gated/item']['decided_by'] == 'operator'
        assert audit['gated/item']['detail'] == 'not needed'
        assert not target.seen
    finally:
        service.close()


def test_approve_intent_does_not_block_the_host_command_lock(target):
    entered, release = threading.Event(), threading.Event()
    calls = []
    with tempfile.TemporaryDirectory(dir='/tmp') as state:
        root = Path(state)
        control = str(root / 'control.sock')
        with host.Server(control, host.Handler) as server:
            service = server.host = Host(root, FakeUnit, idle=0, pump=Answers)

            def slow_transport(row, resource, content):
                calls.append((row['intent'], resource, content))
                entered.set()
                assert release.wait(5)
                return 'accepted', 'c-slow'

            service.sentinel.transport = slow_transport
            thread = threading.Thread(target=server.serve_forever, args=(.01,))
            thread.start()
            try:
                host.request_host(control, ['register', 'heron', 'chat'])
                service.pumps['heron'].shutdown.set()
                service.pumps['heron'].join()
                host.request_host(control, ['grant', 'heron', 'tracker', target.url, '--policy', 'ask'])
                in_turn(service.store, 'heron')
                held = propose(service, 'heron', 'tracker/slow', 'payload')
                assert held['status'] == 'pending_approval'

                started = time.monotonic()
                approved = host.request_host(control, ['approve-intent', 'heron', held['intent']])
                assert approved['state'] == 'sending'
                # Wait until the outbound transport is actively blocked.
                assert entered.wait(5)
                # Another Host command completes immediately while the transport is still blocked.
                status_started = time.monotonic()
                rows = host.request_host(control, ['status'])
                assert rows[0]['bot'] == 'heron'
                assert time.monotonic() - status_started < 1.0
                assert time.monotonic() - started < 2.0

                release.set()
                until(lambda: host.request_host(control, ['audit-intents', 'heron'])[0]['state'] == 'accepted', timeout=5)
                assert calls == [(held['intent'], 'tracker/slow', 'payload')]
            finally:
                release.set()
                server.shutdown()
                thread.join()
                service.close()


def test_read_only_proactive_cron_and_alarm_override_auto_grant(tmp_path, target):
    service = Host(tmp_path, FakeUnit, idle=0, pump=Answers)
    try:
        service.execute('register', 'heron', 'chat')
        service.pumps['heron'].shutdown.set()
        service.pumps['heron'].join()
        # Grant is explicitly `auto`.
        service.execute('grant', 'heron', 'tracker', target.url, '--policy', 'auto')

        added = service.execute('cron', 'heron', 'morning-sweep', '0 9 * * *', 'check issues', '--read-only')
        assert added['mode'] == 'read_only'
        assert service.execute('crons', 'heron') == [added]
        # Repeating the same rule with a different mode fails.
        with pytest.raises(ValueError, match='cron name in use'):
            service.execute('cron', 'heron', 'morning-sweep', '0 9 * * *', 'check issues')

        # Fire the read-only cron due alarm.
        service.store.db.execute('UPDATE alarms SET due=1 WHERE event_id=(SELECT rule FROM crons WHERE name=?)', ('morning-sweep',))
        service.store.fire_due()
        event = service.store.pending('heron')
        assert event['source'] == 'cron' and event['mode'] == 'read_only'
        service.store.begin_boot('heron')
        service.store.record_import('heron', event['seq'], 'run-ro-1')

        # Even with an `auto` grant, write is held as pending_approval with zero outbound HTTP.
        held = propose(service, 'heron', 'tracker/issue-1', 'draft summary')
        assert held['status'] == 'pending_approval' and not target.seen
        pending = service.execute('approvals', 'heron')
        assert pending[0]['decided_by'] == 'policy:read_only'
        finish_turn(service.store, 'heron', event['seq'], run_id='run-ro-1')

        # Fire a read-only one-shot alarm too.
        assert service.execute('alarm', 'heron', 'once-ro', '0', 'inspect alerts', '--read-only') == {
            'scheduled': 'once-ro', 'mode': 'read_only'}
        service.store.fire_due()
        alarm_event = service.store.pending('heron')
        assert alarm_event['source'] == 'alarm' and alarm_event['mode'] == 'read_only'
        service.store.record_import('heron', alarm_event['seq'], 'run-ro-2')
        held2 = propose(service, 'heron', 'tracker/issue-2', 'draft alert')
        assert held2['status'] == 'pending_approval' and not target.seen

        # Explicit out-of-band approval releases the held write once.
        service.execute('approve-intent', 'heron', held['intent'])
        until(lambda: {r['intent']: r['state'] for r in service.execute('audit-intents', 'heron')}[held['intent']] == 'accepted',
              timeout=5)
        assert [req['resource'] for req in target.seen] == ['tracker/issue-1']
    finally:
        service.close()


def test_fenced_resource_blocks_approval_until_settled(tmp_path, target):
    service = Host(tmp_path, FakeUnit, idle=0, pump=Answers)
    try:
        service.execute('register', 'heron', 'chat')
        service.pumps['heron'].shutdown.set()
        service.pumps['heron'].join()
        service.execute('grant', 'heron', 'tracker', target.url, '--policy', 'ask')
        in_turn(service.store, 'heron')
        held = propose(service, 'heron', 'tracker/issue-7', 'queued')
        assert held['status'] == 'pending_approval'

        # Simulate an unknown write fencing the same resource after the approval was queued.
        service.store.db.execute(
            "INSERT INTO intents(bot,intent,seq,resource,content,state,detail) VALUES('heron','fence1',1,'tracker/issue-7','prev','unknown','502')"
        )
        with pytest.raises(ValueError, match='no known outcome'):
            service.execute('approve-intent', 'heron', held['intent'])
        assert not target.seen

        # Once the operator settles the unknown write as rejected, approval can proceed.
        service.execute('intent', 'heron', 'fence1', 'rejected')
        service.execute('approve-intent', 'heron', held['intent'])
        until(lambda: {r['intent']: r['state'] for r in service.execute('audit-intents', 'heron')}[held['intent']] == 'accepted',
              timeout=5)
        assert len(target.seen) == 1
    finally:
        service.close()


def test_legacy_control_db_migrates_cleanly(tmp_path):
    db_path = tmp_path / 'control.db'
    db = sqlite3.connect(db_path)
    db.row_factory = sqlite3.Row
    db.execute('PRAGMA journal_mode=WAL')
    db.execute('PRAGMA synchronous=FULL')
    schema.create(db)
    db.execute("INSERT INTO bots(bot,route) VALUES('heron','chat')")
    db.execute("INSERT INTO grants VALUES('heron','tracker','https://example.com/hook',NULL)")
    db.execute("INSERT INTO intents VALUES('heron','old1',1,'tracker/1','hi','accepted','c-1')")
    db.execute("INSERT INTO crons VALUES('heron','daily','0 9 * * *','rule-1')")
    db.execute("INSERT INTO alarms VALUES('heron','rule-1',9999999999,'brief')")
    db.execute("INSERT INTO mail(bot,seq,source,event_id,text,attempt,audience) VALUES('heron',1,'im','m1','hello',1,'owner')")
    db.commit()
    db.close()

    store = Control(tmp_path)
    try:
        assert store.grants('heron') == [{'name': 'tracker', 'url': 'https://example.com/hook', 'has_token': False, 'policy': 'auto'}]
        assert 'mode' not in store.crons('heron')[0]
        assert store.db.execute("SELECT mode FROM crons WHERE bot='heron' AND name='daily'").fetchone()[0] == 'normal'
        assert store.pending('heron')['mode'] == 'normal'
        assert store.intents('heron') == [{'intent': 'old1', 'seq': 1, 'resource': 'tracker/1', 'state': 'accepted', 'detail': 'c-1'}]
        audit = store.audit_intents('heron')
        assert audit[0]['created_at'] is None and audit[0]['decided_at'] is None and audit[0]['decided_by'] is None
    finally:
        store.close()


def test_owner_desk_approval_routes_isolate_accounts_and_record_actor(target):
    classic = FakeClassic()
    with tempfile.TemporaryDirectory(dir='/tmp') as state, desk.Server(('127.0.0.1', 0), desk.Desk) as server:
        root = Path(state)
        server.control = str(root / 'control.sock')
        server.workspace_origin = 'https://deerflow.example'
        server.gateway = owner.Gateway(classic.url)
        server.address = f'127.0.0.1:{server.server_port}'
        with host.Server(server.control, host.Handler) as commands:
            service = commands.host = Host(root, FakeUnit, idle=0, pump=Answers, owner_gateway=classic.url)
            threads = [threading.Thread(target=running.serve_forever, args=(.01,)) for running in (server, commands)]
            for thread in threads:
                thread.start()
            try:
                service.ingress(['enroll-owner', write_token(root, 'alice')])
                service.ingress(['enroll-owner', write_token(root, 'bob')])
                service.execute('register-for', ALICE, 'alice-bot', 'alice-chat')
                service.pumps['alice-bot'].shutdown.set()
                service.pumps['alice-bot'].join()
                service.execute('grant', 'alice-bot', 'tracker', target.url, '--policy', 'ask')
                in_turn(service.store, 'alice-bot')
                held = propose(service, 'alice-bot', 'tracker/pr-1', 'ready')
                assert held['status'] == 'pending_approval'

                def browser(name, account):
                    return httpx.Client(base_url=f'http://{server.address}/{account}', trust_env=False, headers={
                        'Origin': server.workspace_origin, 'X-CSRF-Token': 'csrf',
                        'Cookie': f'access_token={name}.session; csrf_token=csrf'})

                with browser('alice', ALICE) as alice, browser('bob', BOB) as bob:
                    # Cross-tenant isolation: Bob cannot view, approve, reject, or audit Alice's Bot.
                    for route, body in (('/approvals', {'bot': 'alice-bot'}),
                                        ('/audit', {'bot': 'alice-bot'}),
                                        ('/approve', {'bot': 'alice-bot', 'intent': held['intent']}),
                                        ('/reject', {'bot': 'alice-bot', 'intent': held['intent'], 'reason': 'no'})):
                        assert bob.post(route, json=body).status_code == 409, route
                    assert not target.seen

                    # Validation checks.
                    assert alice.post('/approvals', json={'bot': ''}).status_code == 400
                    assert alice.post('/approve', json={'bot': 'alice-bot'}).status_code == 400

                    pending = alice.post('/approvals', json={'bot': 'alice-bot'})
                    assert pending.status_code == 200 and pending.json()[0]['intent'] == held['intent']

                    approved = alice.post('/approve', json={'bot': 'alice-bot', 'intent': held['intent']})
                    assert approved.status_code == 200 and approved.json()['decided_by'] == f'owner:{ALICE}'
                    until(lambda: alice.post('/audit', json={'bot': 'alice-bot'}).json()[0]['state'] == 'accepted', timeout=5)
                    assert len(target.seen) == 1
                    assert alice.post('/audit', json={'bot': 'alice-bot'}).json()[0]['decided_by'] == f'owner:{ALICE}'
            finally:
                server.shutdown()
                commands.shutdown()
                for thread in threads:
                    thread.join()
                service.close()
                classic.close()


def test_unit_read_only_marker_and_cli_flags():
    from unit import bot as unit_bot

    assert 'pending_approval' in unit_bot.external_write_tool.description
    middleware = unit_bot.Persona()
    req = SimpleNamespace(
        runtime=SimpleNamespace(context={'thread_id': 'bot-heron', 'agent_name': ''}),
        system_message=SystemMessage(content=[{'type': 'text', 'text': 'base'}]),
        messages=[HumanMessage(content=f'{unit_bot.READ_ONLY_MARKER}\nIM: sweep issues')],
        tools=[],
        override=lambda **kw: kw,
    )
    prepared = middleware._prepare(req)
    rendered = ' '.join(block['text'] for block in prepared['system_message'].content_blocks)
    assert unit_bot.READ_ONLY_NOTE in rendered

    parsed = parse_args(['--root', '/tmp/s', 'grant', 'heron', 'tracker', 'https://example.com', '--policy', 'ask'])
    assert parsed.policy == 'ask'
    parsed_ro = parse_args(['cron', 'heron', 'sweep', '0 9 * * *', 'check', '--read-only'])
    assert parsed_ro.read_only is True
    parsed_reason = parse_args(['reject-intent', 'heron', 'abc', '--reason', 'not safe'])
    assert parsed_reason.reason == 'not safe'

    cli = botctl.command_line()
    assert cli.parse_args(['--instance', '/tmp/i', 'approvals', 'heron']).command == 'approvals'
    assert cli.parse_args(['--instance', '/tmp/i', 'approve', 'heron', 'abc']).intent == 'abc'
    rej = cli.parse_args(['--instance', '/tmp/i', 'reject', 'heron', 'abc', '--reason', 'skip'])
    assert rej.command == 'reject' and rej.reason == 'skip'


def test_persona_handles_request_without_messages():
    from unit import bot as unit_bot

    middleware = unit_bot.Persona()
    req = SimpleNamespace(
        runtime=SimpleNamespace(context={'thread_id': 'bot-heron', 'agent_name': ''}),
        system_message=SystemMessage(content='base'),
        tools=[],
        override=SimpleNamespace,
    )
    prepared = middleware._prepare(req)
    assert unit_bot.READ_ONLY_NOTE not in prepared.system_message.text

    handler = AsyncMock()
    asyncio.run(middleware.awrap_model_call(req, handler))
    wrapped, = handler.await_args.args
    assert unit_bot.READ_ONLY_NOTE not in wrapped.system_message.text
