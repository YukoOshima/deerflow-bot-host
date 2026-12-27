"""One delivery attempt. No control.db or unit filesystem access required."""
import json
import os
import signal
import time

import httpx

from runtime import checked
from stream_events import hidden


def turn_timeout():
    seconds = int(os.environ.get('BOT_TURN_TIMEOUT', '1800'))
    if not 600 < seconds <= 86400:
        raise ValueError('BOT_TURN_TIMEOUT must be between 601 and 86400 seconds')
    return seconds


def reply_text(messages):
    for row in reversed(messages):
        message = row['content']
        if message['type'] != 'ai' or any(hidden(fields) for fields in (
                message, message.get('additional_kwargs', {}), message.get('response_metadata', {}))):
            continue
        content = message.get('content')
        if isinstance(content, list):
            content = ''.join(block['text'] for block in content if isinstance(block, dict)
                              and block.get('type') in ('text', 'output_text') and not hidden(block)
                              and isinstance(block.get('text'), str))
        if not isinstance(content, str) or not content.strip():
            raise RuntimeError('missing visible text in Run-scoped response')
        return content
    raise RuntimeError('missing Run-scoped response')


def deliver(job, *, watchdog=False):
    budget = turn_timeout()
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
        if watchdog:
            signal.alarm(budget + 120)
        deadline = time.monotonic() + budget
        while time.monotonic() < deadline:
            run = checked(client.get(path))
            if run['run_id'] != run_id:
                raise RuntimeError('unexpected Run')
            status = run['status']
            if status == 'success':
                messages = checked(client.get(path + '/messages'))['data']
                return {'status': status, 'reply': reply_text(messages)}
            if status not in ('pending', 'running'):
                return {'status': status, 'stop_reason': run.get('stop_reason')}
            time.sleep(.05)
        raise TimeoutError(f'Run {run_id} exceeded BOT_TURN_TIMEOUT ({budget}s)')


if __name__ == '__main__':
    signal.alarm(150)  # a unit that answers byte by byte must not hold the pump
    try:
        print(json.dumps(deliver(json.loads(input()), watchdog=True)), flush=True)
    except httpx.TransportError:
        raise SystemExit(os.EX_TEMPFAIL)
