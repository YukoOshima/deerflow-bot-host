"""Separate negative control: a second authorized client during host drain."""
import os
import tempfile
import time
from pathlib import Path

from demo import DrillPump
from host import Host
from runtime import ProcessRuntime, checked


def probe(host):
    host.execute('register', 'heron', 'chat')
    worker = host.pumps['heron']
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
        path = '/api/threads/bot-heron/runs'
        body = {'assistant_id': 'lead_agent', 'input': {'messages': [{'role': 'user', 'content': 'IM: ordinary client'}]}}
        result = checked(client.post(path, json=body, headers={'x-csrf-token': client.cookies['csrf_token']}))
        deadline = time.monotonic()+8
        while result['status'] in ('running', 'pending') and time.monotonic() < deadline:
            time.sleep(.1)
            result = checked(client.get(path + '/' + result['run_id']))
        print('S3 native POST during host drain:', result['status'], 'runs=', len(checked(client.get(path))),
              'tail=', host.store.catalog()[0]['tail'])
        assert result['status'] == 'success' and worker.phase == 'draining'
    finally:
        worker.release.set()


if __name__ == '__main__':
    os.umask(0o077)
    root = Path(tempfile.mkdtemp(prefix='.state-probe-', dir='.'))
    service = Host(root, idle=.2, pump=DrillPump)
    try:
        probe(service)
    finally:
        service.close()
