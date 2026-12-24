"""One delivery attempt. No control.db or unit filesystem access required."""
import json
import os
import signal
import time

import httpx

from runtime import checked


def deliver(job):
    event = job['event']
    with httpx.Client(base_url=job['url'], headers=job['headers'], cookies=job['cookies'],
                      timeout=60, trust_env=False) as client:
        run_id = event['run_id']
        if not run_id:
            run_id = checked(client.post('/api/bot-unit/admit', json=event))['run_id']
        print(json.dumps({'run_id': run_id}), flush=True)
        if input() != 'imported':
            raise RuntimeError('control plane did not confirm import')
        path = f"/api/threads/{event['thread']}/runs/{run_id}"
        deadline = time.monotonic() + 90
        while time.monotonic() < deadline:
            run = checked(client.get(path))
            if run['run_id'] != run_id:
                raise RuntimeError('unexpected Run')
            status = run['status']
            if status == 'success':
                messages = checked(client.get(path + '/messages'))['data']
                for row in reversed(messages):
                    message = row['content']
                    if message['type'] == 'ai' and message['content']:
                        return {'status': status, 'reply': message['content']}
                raise RuntimeError('missing Run-scoped response')
            if status not in ('pending', 'running'):
                return {'status': status, 'stop_reason': run.get('stop_reason')}
            time.sleep(.05)
        raise TimeoutError(run_id)


if __name__ == '__main__':
    signal.alarm(150)  # a unit that answers byte by byte must not hold the pump
    try:
        print(json.dumps(deliver(json.loads(input()))), flush=True)
    except httpx.TransportError:
        raise SystemExit(os.EX_TEMPFAIL)
