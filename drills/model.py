"""A real chat-completions client in the Gateway, a provider key that never enters the unit."""
import argparse
import json
import os
import secrets
import subprocess
import tempfile
from pathlib import Path

import httpx

from bot_host.edge.host import BACKENDS, Host
from bot_host.units import model_proxy
from bot_host.units.runtime import checked
from drills.fake_provider import FakeProvider
from drills.fixtures import until


def passive(backend):
    """Memory in middleware mode: the extraction of a finished turn waits until the unit stops."""
    class Passive(BACKENDS[backend]):
        def _brokered(self, env):
            edit = ('mode: tool', 'mode: middleware, backend_config: {debounce_seconds: 300, token_counting: char}')
            return (*super()._brokered(env), edit)

    return Passive


def drill(backend):
    root = Path(tempfile.mkdtemp(prefix='.state-model-', dir='.')).resolve()
    provider, secret, value = FakeProvider(), 'provider-' + secrets.token_hex(16), secrets.token_hex(6)
    os.environ.update(BOT_MODEL_API_KEY=secret, BOT_MODEL_BASE_URL=provider.url, BOT_MODEL='model-a')
    host = Host(root, backend, idle=3)
    host.backend = passive(backend)
    try:
        host.execute('register', 'heron', 'chat')
        worker = host.pumps['heron']
        host.execute('send', 'chat', '1', 'note ' + value)
        until(lambda: worker.error or host.store.receipt('heron', 1)['reply'], timeout=90)
        assert worker.error is None and 'provider reply' in host.store.receipt('heron', 1)['reply'], host.execute('status')
        proxy, unit = model_proxy.shared(), worker.runtime
        key, = proxy.units
        note, = root.glob('units/heron/home/users/*/threads/bot-heron/user-data/workspace/note.txt')
        assert note.read_text() == value
        assert len(provider.seen) == 2 and all(headers['Authorization'] == 'Bearer ' + secret for _, headers, _ in provider.seen)
        tools = {tool['function']['name'] for tool in provider.seen[0][2]['tools']}
        assert {'write_file', 'read_file'} <= tools
        print('turn: 2 provider calls with the host key, streamed =', provider.seen[0][2].get('stream', False), '| native write_file ran')

        if backend == 'process':
            environment = subprocess.check_output(['ps', 'eww', '-o', 'command=', '-p', str(unit.child.pid)], text=True)
        else:
            environment = subprocess.check_output(['docker', 'inspect', unit.name], text=True)
            environment += subprocess.check_output(['docker', 'exec', unit.name, 'cat', '/proc/1/environ'], text=True)
        assert key in environment and secret not in environment
        until(lambda: worker.phase == 'stopped', timeout=60)
        extraction, = provider.seen[2:]
        assert 'newFacts' in json.dumps(extraction[2]) and extraction[1]['Authorization'] == 'Bearer ' + secret
        print('stop: the pending memory extraction still reached the provider')
        assert not [path for path in root.rglob('*') if path.is_file() and secret.encode() in path.read_bytes()]
        print('provider key: absent from the unit environment and from every state file')

        body = {'model': 'model-a', 'messages': [{'role': 'user', 'content': 'hi'}]}
        late = httpx.post(f'http://127.0.0.1:{proxy.port}/v1/chat/completions', json=body, trust_env=False,
                          headers={'Authorization': 'Bearer ' + key})
        assert late.status_code == 401 and len(provider.seen) == 3
        print('unit key: refused after the stop')
        host.execute('send', 'chat', '2', 'again')
        until(lambda: worker.error or host.store.receipt('heron', 2)['reply'], timeout=90)
        assert worker.error is None and key not in proxy.units and len(provider.seen) == 4
        assert value in json.dumps(provider.seen[3][2]['messages'])
        facts = [fact['content'] for fact in checked(worker.runtime.client.get('/api/memory'))['facts']]
        assert facts == ['User prefers cedar']
        print('PASS', backend, 'woke with a new key and its history')
    finally:
        host.close()
        provider.close()


if __name__ == '__main__':
    os.umask(0o077)
    parser = argparse.ArgumentParser()
    parser.add_argument('backend', choices=BACKENDS)
    drill(parser.parse_args().backend)
