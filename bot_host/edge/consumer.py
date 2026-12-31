"""One delivery attempt. No control.db or unit filesystem access required."""
import json
import os
import signal
import time

import httpx

from bot_host.units.runtime import checked
from unit.answers import answer_text

ADMISSION_TRIES = 300
REPLY_TRIES = 50


def turn_timeout():
    seconds = int(os.environ.get('BOT_TURN_TIMEOUT', '1800'))
    if not 600 < seconds <= 86400:
        raise ValueError('BOT_TURN_TIMEOUT must be between 601 and 86400 seconds')
    return seconds


class NoAnswer(RuntimeError):
    """A Run that ended, and whose messages are readable, without text for the chat."""


def reply_text(messages):
    answered = False
    for row in reversed(messages):
        message = row['content']
        if message['type'] != 'ai':
            continue
        text = answer_text(message)
        answered = True
        if text is None:
            continue
        if not text.strip():
            raise NoAnswer('missing visible text in Run-scoped response')
        return text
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


def admit(client, path, event):
    """Start the Run of a message, or find the one that an earlier attempt started: the key of the message makes a repeat safe.

    DeerFlow looks for the key late. Until the earlier Run has stored its first message, it can answer that the thread is busy.
    """
    for _ in range(ADMISSION_TRIES):
        response = client.post(path, json=event)
        if response.status_code != 409 or 'already has an active run' not in response.text:
            break
        time.sleep(.2)
    return checked(response)


def read_reply(client, path):
    """A Run can report success shortly before its last messages are stored, so a missing answer is read again."""
    for _ in range(REPLY_TRIES):
        messages = read_messages(client, path)
        if any(row['content']['type'] == 'ai' and answer_text(row['content']) is not None for row in reversed(messages)):
            break
        time.sleep(.2)
    return reply_text(messages)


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
            admission = admit(client, path, event)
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
                try:
                    return {'status': status, 'reply': read_reply(client, path + '/messages')}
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
