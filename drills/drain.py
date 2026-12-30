"""The S3 drain API in the host's idle path. Needs a DeerFlow revision that has /api/lifecycle (PR #9463)."""
import os
import signal
import tempfile
from pathlib import Path

from bot_host.edge.host import Host
from bot_host.units.runtime import checked
from drills.demo import DrillPump
from drills.fixtures import ProbeRuntime, turn, until


class PassiveRuntime(ProbeRuntime):
    passive = True


def exercise(host):
    host.execute('register', 'heron', 'chat')
    worker = host.pumps['heron']
    worker.hold = True  # stop between "drained" and process exit
    host.execute('send', 'chat', '1', 'I prefer cedar notebooks')
    if not worker.draining.wait(60):
        raise RuntimeError(host.execute('status'))
    unit, store = worker.runtime, worker.store
    client, headers = unit.client, {'x-csrf-token': unit.client.cookies['csrf_token']}
    path = '/api/threads/bot-heron/runs'
    assert worker.drained == 'drained', worker.drained
    facts = [fact['content'] for fact in checked(client.get('/api/memory'))['facts']]
    assert facts == ['User prefers cedar notebooks']
    print('wait_drained: Runs finished, the debounced extraction is stored, the Gateway still runs')

    first, = checked(client.get(path))
    assert client.get('/health/ready').status_code == 503 and client.get('/health').status_code == 200
    resume = {'assistant_id': 'lead_agent', 'command': {'resume': 'continue'}}
    reuse = {'config': {'configurable': {'thread_id': 'bot-heron'}}}
    bodies = [(path + suffix, body) for suffix in ('', '/stream', '/wait') for body in (turn('native'), resume)]
    bodies += [('/api/runs' + suffix, body) for suffix in ('/stream', '/wait')
               for body in (turn('fresh'), dict(turn('reuse'), **reuse), dict(resume, **reuse))]
    for url, body in bodies:
        response = client.post(url, json=body, headers=headers)
        assert response.status_code == 503 and response.json()['detail']['code'] == 'gateway_draining', (url, response.text[:300])
    admit = {'bot': 'heron', 'thread': 'bot-heron', 'seq': 9, 'text': 'bypass', 'attempt': 1}
    assert client.post('/api/bot-unit/admit', json=admit, headers=unit.headers).status_code == 503
    assert [run['run_id'] for run in checked(client.get(path))] == [first['run_id']]
    print(f'{len(bodies) + 1} admission requests during drain: all 503, no new Run')

    assert host.execute('send', 'chat', '2', 'while draining')['seq'] == 2
    assert store.catalog()[0]['ack'] == 1
    unit.child.kill()  # no graceful shutdown: everything must be stored already
    assert unit.child.wait(timeout=10) == -signal.SIGKILL
    worker.release.set()
    until(lambda: store.receipt('heron', 2)['reply'], timeout=60)
    assert store.receipt('heron', 2)['reply'] == 'Heron: while draining'
    runs = checked(unit.client.get(path))
    assert len(runs) == 2 and {run['status'] for run in runs} == {'success'}
    facts = [fact['content'] for fact in checked(unit.client.get('/api/memory'))['facts']]
    assert facts == ['User prefers cedar notebooks']
    print('SIGKILL after drain, then wake: 2 Runs for 2 envelopes, memory kept', store.catalog()[0])


if __name__ == '__main__':
    os.umask(0o077)
    root = Path(tempfile.mkdtemp(prefix='.state-drain-', dir='.'))
    print(root)
    service = Host(root, idle=.2, pump=DrillPump)
    service.backend = PassiveRuntime
    try:
        exercise(service)
    finally:
        service.pumps and service.pumps['heron'].release.set()
        service.close()
