"""Separate negative control: a second authorized client during host drain."""
import json
import os
import tempfile
from pathlib import Path

from bot_host.edge.host import Host
from bot_host.units.runtime import ProcessRuntime, checked
from drills.demo import DrillPump
from drills.fixtures import ProbeRuntime, turn, until


def admissions(worker):
    unit = worker.runtime
    client = unit.client
    headers = {'x-csrf-token': client.cookies['csrf_token']}
    path = '/api/threads/bot-heron/runs'

    def post(url, body, expected=200):
        assert worker.phase == 'draining'
        response = client.post(url, json=body, headers=headers)
        print('POST', url, response.status_code)
        assert response.status_code == expected, response.text[:500]
        assert worker.phase == 'draining'
        return response

    def runs():
        return {row['run_id']: row['status'] for row in checked(client.get(path))}

    def when_free(url, body):
        """A cancelled Run reads `interrupted` before its thread slot is released. 409 there creates nothing."""
        def send():
            assert worker.phase == 'draining'
            response = client.post(url, json=body, headers=headers)
            print('POST', url, response.status_code)
            if response.status_code == 409 and 'already has an active run' in response.text:
                return None
            assert response.status_code == 200, response.text[:500]
            return response
        return until(send)

    def one(url, body, post=post):
        before = runs()
        response = post(url, body)
        run_id, = runs().keys() - before.keys()
        def finished():
            status = runs()[run_id]
            return status if status not in ('pending', 'running') else None

        status = until(finished)
        print('  +1', run_id, status)
        if url.endswith('/stream'):
            assert response.headers['content-location'] == path + '/' + run_id
        assert status == 'success'
        return run_id

    def pause_before_model():
        one(path, dict(turn('breakpoint'), interrupt_before=['model']))
        assert 'model' in checked(client.get('/api/threads/bot-heron/state'))['next']

    assert len(runs()) == 1
    for suffix in ('', '/stream', '/wait'):
        one(path + suffix, turn('native' + suffix))
    resume = {'assistant_id': 'lead_agent', 'command': {'resume': 'continue'}}
    post(path + '/resume', resume, 405)
    post(path, resume, 409)
    for suffix in ('', '/stream', '/wait'):
        pause_before_model()
        one(path + suffix, resume)
    for suffix in ('/stream', '/wait'):
        url = '/api/runs' + suffix
        response = post(url, turn('fresh' + suffix))
        assert 'Heron: fresh' in response.text, response.text[:500]
        config = {'configurable': {'thread_id': 'bot-heron'}}
        one(url, dict(turn('reuse' + suffix), config=config))
        pause_before_model()
        one(url, dict(resume, config=config))
    post('/api/runs', turn('absent'), 404)
    target = post(path, dict(turn('hold-inputs'), stream_mode=['messages-tuple', 'values'])).json()['run_id']
    inputs = path + '/' + target + '/inputs'
    try:
        until((unit.root / 'waiting').exists)
        assert runs()[target] == 'running'
        for mode in ('steer', 'queue'):
            item = post(inputs, {'mode': mode, 'request_id': mode, 'text': 'IM: ' + mode}).json()
            print(' ', mode, item['status'])
            assert item['target_run_id'] == target
        upload = {'mode': 'queue', 'request_id': 'upload', 'text': 'IM: attached'}
        item = checked(client.post(inputs, headers=headers, data={'input': json.dumps(upload)},
                                   files={'files': ('sample.txt', b'sample', 'text/plain')}))
        assert item['target_run_id'] == target and item['files']
    finally:
        (unit.root / 'release').touch()
    until(lambda: len(runs()) == 19 and set(runs().values()) == {'success'})
    items = checked(client.get('/api/threads/bot-heron/inputs'))['items']
    print('inputs after release:', [(item['mode'], item['status']) for item in items])
    assert len(items) == 3 and all(item['status'] == 'applied' for item in items)
    (unit.root / 'waiting').unlink()
    (unit.root / 'release').unlink()
    target = post(path, dict(turn('hold-retry'), stream_mode=['messages-tuple', 'values'])).json()['run_id']
    inputs = path + '/' + target + '/inputs'
    try:
        until((unit.root / 'waiting').exists)
        item = post(inputs, {'mode': 'queue', 'request_id': 'retry', 'text': 'IM: retry'}).json()
        post(path + '/' + target + '/cancel', {}, 202)
    finally:
        (unit.root / 'release').touch()
    until(lambda: runs()[target] == 'interrupted')
    resumed = one(inputs + '/' + item['id'] + '/retry', {}, when_free)
    assert post(inputs + '/' + item['id'] + '/retry', {}).json()['run_id'] == resumed
    post(path + '/' + resumed + '/stream', {})
    assert len(runs()) == 21
    assert worker.phase == 'draining' and worker.store.catalog()[0]['tail'] == 1
    print('S3', worker.phase, 'runs=', len(runs()), 'tail=1')


def probe(host):
    host.execute('register', 'heron', 'chat')
    worker = host.pumps['heron']
    worker.barrier_timeout = 120
    worker.hold = True
    host.execute('send', 'chat', '1', 'normal')
    if not worker.draining.wait(100):
        raise RuntimeError(host.execute('status'))
    unit = worker.runtime
    try:
        other = ProcessRuntime(unit.root)
        try:
            other.attach_volume()
        except BlockingIOError:
            print('S1 second managed attachment refused')
        else:
            other.pause()
            raise AssertionError('concurrent attachment')
        client = unit.client
        print('S3', worker.phase, checked(client.get('/health/ready')))
        admissions(worker)
    finally:
        worker.release.set()


if __name__ == '__main__':
    os.umask(0o077)
    root = Path(tempfile.mkdtemp(prefix='.state-probe-', dir='.'))
    service = Host(root, idle=.2, pump=DrillPump)
    service.backend = ProbeRuntime
    print(root)
    try:
        probe(service)
    finally:
        service.close()
