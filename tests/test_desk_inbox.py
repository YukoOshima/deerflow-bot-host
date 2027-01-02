"""Tests for the Desk Approvals and Activity Inbox HTML and HTTP workflow."""
import json
import re
import tempfile
import threading
import time
from pathlib import Path

import httpx
import pytest
from test_host import Answers, FakeUnit, no_shared_services  # noqa: F401 - autouse fixture

from bot_host.desk import desk
from bot_host.edge import host
from bot_host.edge.host import Host
from drills.fake_target import TOKEN, Target
from drills.fixtures import until


@pytest.fixture
def target():
    server = Target()
    yield server
    server.release.set()
    server.shutdown()
    server.server_close()


@pytest.fixture
def live_desk():
    """Serve a real local Host and Desk pair over loopback HTTP."""
    with tempfile.TemporaryDirectory(dir='/tmp') as state_dir:
        state = Path(state_dir)
        control_path = str(state / 'control.sock')
        with host.Server(control_path, host.Handler) as commands, desk.Server(('127.0.0.1', 0), desk.Desk) as server:
            service = commands.host = Host(state, FakeUnit, idle=0, pump=Answers)
            server.control = control_path
            server.gateway = None
            server.workspace_origin = None
            server.address = f'127.0.0.1:{server.server_port}'
            threads = [threading.Thread(target=running.serve_forever, args=(.01,)) for running in (commands, server)]
            for thread in threads:
                thread.start()
            try:
                origin = 'http://' + server.address
                with httpx.Client(base_url=origin, trust_env=False, headers={'Origin': origin}, timeout=10) as client:
                    yield client, service, state
            finally:
                server.shutdown()
                commands.shutdown()
                for thread in threads:
                    thread.join()
                service.close()


def _in_turn(store, bot, seq=1, *, mode='normal'):
    if seq == 1:
        store.begin_boot(bot)
    route = store.db.execute('SELECT route FROM bots WHERE bot=?', (bot,)).fetchone()[0]
    if mode == 'read_only':
        store.schedule(bot, f'ro-{seq}', 0, f'sweep-{seq}', mode='read_only')
        store.fire_due()
    else:
        store.accept(route, f'm-{seq}', f'msg-{seq}', source='web')
    store.record_import(bot, seq, f'run-{bot}-{seq}')


def _propose(service, bot, resource, content):
    boot = next((row['boot'] for row in service.store.catalog() if row['bot'] == bot), None)
    return service.sentinel.propose(bot, boot, resource, content)


def test_desk_html_structure_invariants_and_xss_safety(live_desk):
    client, _, _ = live_desk
    response = client.get('/')
    assert response.status_code == 200
    assert response.headers['content-type'].startswith('text/html')
    assert response.headers['x-content-type-options'] == 'nosniff'
    assert response.headers['x-frame-options'] == 'DENY'
    html = response.text

    # Exactly one <a> link on the page so drills/desk.mjs getByRole('link') stays unique.
    links = re.findall(r'<a\b[^>]*>', html, flags=re.IGNORECASE)
    assert len(links) == 1
    assert 'href="http://localhost:2026/workspace/chats/new"' in links[0]

    # Zero unsafe HTML injection sinks anywhere in the document.
    for sink in ('innerHTML', 'outerHTML', 'insertAdjacentHTML', 'document.write'):
        assert sink not in html, f'unexpected unsafe sink: {sink}'

    # Required view tabs, panels, and labels preserved for inbox & drills/desk.mjs.
    for element_id in ('views', 'tab-chat', 'tab-approvals', 'tab-audit', 'approvals', 'audit', 'messages', 'send', 'notice'):
        assert f'id="{element_id}"' in html
    for label in ('Bot 名称', '消息', '拒绝原因'):
        assert label in html
    for button_text in ('创建', '发送', '对话', '待审批', '审计动态', '批准执行', '拒绝'):
        assert button_text in html


def test_desk_inbox_e2e_approve_standard_and_reject_connector_write(live_desk, target, tmp_path):
    client, service, _ = live_desk
    token_file = tmp_path / 'token'
    token_file.write_text(TOKEN + '\n')

    created = client.post('/create', json={'name': 'heron'})
    assert created.status_code == 200
    bot = created.json()['bot']
    route = created.json()['route']
    service.pumps[bot].shutdown.set()
    service.pumps[bot].join()

    service.execute('grant', bot, 'tracker', target.url, str(token_file), '--policy', 'ask')

    _in_turn(service.store, bot, seq=1, mode='normal')
    std_held = _propose(service, bot, 'tracker/issue-7', 'shipped')
    assert std_held['status'] == 'pending_approval'

    connector_payload = json.dumps({
        'method': 'POST',
        'path': '/repos/acme/app/issues',
        'query': {'draft': '1'},
        'body': {'title': '<img src=x onerror=alert(1)>'},
    })
    conn_intent = 'conn-intent-001'
    with service.store.lock, service.store.db:
        service.store.db.execute(
            '''INSERT INTO intents(bot,intent,seq,resource,content,state,detail,created_at,decided_at,decided_by)
               VALUES(?,?,?,?,?,'pending_approval',?,?,NULL,?)''',
            (bot, conn_intent, 1, 'connector:github:POST:/repos/acme/app/issues', connector_payload,
             'awaiting operator approval (read-only proactive turn)', time.time(), 'policy:read_only'),
        )
    assert not target.seen

    pending = client.post('/approvals', json={'bot': bot})
    assert pending.status_code == 200
    pending_rows = pending.json()
    assert len(pending_rows) == 2
    by_intent = {row['intent']: row for row in pending_rows}
    assert by_intent[std_held['intent']]['resource'] == 'tracker/issue-7'
    assert by_intent[conn_intent]['resource'] == 'connector:github:POST:/repos/acme/app/issues'
    assert by_intent[conn_intent]['decided_by'] == 'policy:read_only'
    assert json.loads(by_intent[conn_intent]['content'])['method'] == 'POST'
    assert TOKEN not in json.dumps(pending_rows)

    history = client.post('/history', json={'route': route})
    assert history.status_code == 200
    assert any(row['seq'] == 1 and row['source'] == 'web' for row in history.json())

    # Approve standard tracker write: dispatches exactly once and moves to accepted.
    approved = client.post('/approve', json={'bot': bot, 'intent': std_held['intent']})
    assert approved.status_code == 200
    assert approved.json()['state'] == 'sending'
    until(lambda: {row['intent']: row['state'] for row in client.post('/audit', json={'bot': bot}).json()}[std_held['intent']] == 'accepted',
          timeout=5)
    assert len(target.seen) == 1
    assert target.seen[0]['resource'] == 'tracker/issue-7'
    assert target.seen[0]['content'] == 'shipped'

    # Reject connector write with custom reason: no second HTTP request, reason persisted in audit.
    rejected = client.post('/reject', json={'bot': bot, 'intent': conn_intent, 'reason': 'payload contains untrusted html'})
    assert rejected.status_code == 200
    assert rejected.json()['state'] == 'rejected'
    assert len(target.seen) == 1

    # Queue is now empty and audit holds both outcomes.
    assert client.post('/approvals', json={'bot': bot}).json() == []
    audit_rows = {row['intent']: row for row in client.post('/audit', json={'bot': bot}).json()}
    assert audit_rows[std_held['intent']]['state'] == 'accepted'
    assert audit_rows[std_held['intent']]['decided_by'] == 'owner'
    assert audit_rows[conn_intent]['state'] == 'rejected'
    assert audit_rows[conn_intent]['detail'] == 'payload contains untrusted html'
    assert audit_rows[conn_intent]['decided_by'] == 'owner'
