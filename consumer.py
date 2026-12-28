"""One delivery attempt. No control.db or unit filesystem access required."""
import json
import os
import signal
import time

import httpx

from runtime import checked
from stream_events import hidden, visible_text


def turn_timeout():
    seconds = int(os.environ.get('BOT_TURN_TIMEOUT', '1800'))
    if not 600 < seconds <= 86400:
        raise ValueError('BOT_TURN_TIMEOUT must be between 601 and 86400 seconds')
    return seconds


class NoAnswer(RuntimeError):
    """A Run that ended, and whose messages are readable, without text for the chat."""


def readable(content):
    """Whether a missing text in this content means that there is none, and not that this code cannot read it."""
    if not isinstance(content, list):
        return isinstance(content, str)
    return all(isinstance(block, str) or isinstance(block, dict) and (
        block.get('type') not in ('text', 'output_text') or isinstance(block.get('text'), str)) for block in content)


def reply_text(messages):
    answered = False
    for row in reversed(messages):
        message = row['content']
        if message['type'] != 'ai':
            continue
        answered = True
        parts = (message, message.get('additional_kwargs', {}), message.get('response_metadata', {}))
        if not all(isinstance(fields, dict) and isinstance(fields.get('tags') or [], list) for fields in parts):
            raise RuntimeError('malformed Run-scoped response')
        if any(hidden(fields) for fields in parts):
            continue
        if not readable(message.get('content')):
            raise RuntimeError('malformed Run-scoped response')
        content = visible_text(message['content'])
        if not content.strip():
            raise NoAnswer('missing visible text in Run-scoped response')
        return content
    raise (NoAnswer if answered else RuntimeError)('missing Run-scoped response')


def failed(run, reason):
    """The outcome that lets the host settle an external message. Only for a Run that has certainly ended by itself."""
    text = f'{run["status"]}/{run.get("stop_reason")}: {reason}'
    return {'status': run['status'], 'failure': text.encode(errors='replace').decode()[:500]}


def read_run(client, path, deadline):
    """Return the Run and whether this was the one status read allowed at the deadline."""
    remaining = deadline - time.monotonic()
    retried = False
    while remaining > 0:
        try:
            return checked(client.get(path, timeout=min(remaining, 5)) if retried else client.get(path)), False
        except httpx.TransportError:
            if not retried:
                time.sleep(.1)
            remaining = deadline - time.monotonic()
            if retried and remaining > 0:
                raise
            retried = True
    return checked(client.get(path, timeout=5)), True


def read_messages(client, path):
    try:
        return checked(client.get(path))['data']
    except httpx.TransportError:
        time.sleep(.1)
        return checked(client.get(path, timeout=5))['data']


def deliver(job, *, watchdog=False):
    budget = turn_timeout()
    event = job['event']
    with httpx.Client(base_url=job['url'], headers=job['headers'], cookies=job['cookies'],
                      timeout=60, trust_env=False) as client:
        run_id = event['run_id']
        interrupted = False
        if not run_id:
            # A route of its own: a unit from before external conversations answers 404 instead of running it as the owner's.
            path = '/api/bot-unit/admit' + ('-external' if event.get('external') else '')
            admission = checked(client.post(path, json=event))
            run_id = admission['run_id']
            interrupted = admission.get('status') == 'interrupted' and admission.get('stop_reason') is None
        print(json.dumps({'run_id': run_id, 'interrupted': interrupted}), flush=True)
        if input() != 'imported':
            raise RuntimeError('control plane did not confirm import')
        path = f"/api/threads/{event['thread']}/runs/{run_id}"
        started = time.monotonic()
        deadline = min(started + budget, job.get('deadline', started + budget))
        if watchdog:
            signal.alarm(max(0, int(deadline - started)) + 120)
        while True:
            run, expired = read_run(client, path, deadline)
            if run['run_id'] != run_id:
                raise RuntimeError('unexpected Run')
            status = run['status']
            external = event.get('external')
            if status == 'success':
                messages = read_messages(client, path + '/messages')
                try:
                    return {'status': status, 'reply': reply_text(messages)}
                except NoAnswer as error:
                    if not external:
                        raise
                    return failed(run, error)
            if external and status in ('error', 'timeout') and run.get('stop_reason') != 'orphan_recovered':
                return failed(run, run.get('error'))
            if status not in ('pending', 'running'):
                return {'status': status, 'stop_reason': run.get('stop_reason')}
            if expired:
                raise TimeoutError(f'Run {run_id} exceeded BOT_TURN_TIMEOUT ({budget}s)')
            time.sleep(.05)


if __name__ == '__main__':
    signal.alarm(150)  # a unit that answers byte by byte must not hold the pump
    try:
        print(json.dumps(deliver(json.loads(input()), watchdog=True)), flush=True)
    except httpx.TransportError:
        raise SystemExit(os.EX_TEMPFAIL)
