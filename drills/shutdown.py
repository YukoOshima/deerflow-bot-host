"""SIGTERM during a native Run. Stop only on model, HTTP and Gateway log barriers."""
import argparse
import json
import os
import shutil
import signal
import tempfile
import threading
import time
from concurrent.futures import ThreadPoolExecutor
from datetime import UTC, datetime
from pathlib import Path

from bot_host.edge.host import BACKENDS
from bot_host.units import runtime
from bot_host.units.runtime import PLUGIN, checked
from drills.fixtures import turn, until

RUNS = '/api/threads/target/runs'
HEARTBEAT = 'Run lease heartbeat stopped'
FLUSH = 'Memory queue flush completed'
BATCH = 'Memory update batch done: 1 succeeded, 0 failed'
QUEUED = 'Memory update queued for thread target, queue size: 1'
CASES = ('T1', 'T2', 'T3', 'P1', 'P2', 'P3', 'CT', 'CP', 'P4')
DOCKER = ('T1', 'T2', 'P1', 'P2', 'P4')
INCOMPLETE = 'Memory queue flush did not finish'
MARKERS = {'INFO:     Shutting down': 'stop', 'Waiting for connections': 'http', 'Model gate released': 'release',
           'Waiting for application shutdown': 'lifespan', 'ChannelService stopped': 'channels',
           'Processing 1 queued': 'batch', QUEUED: 'queued', BATCH: 'saved', FLUSH: 'flush', INCOMPLETE: 'tail',
           HEARTBEAT: 'heartbeat', 'was cancelled': 'cancelled', 'Run drain exceeded': 'timeout',
           'Drained 1 in-flight': 'drained', 'Persistence engine closed': 'db', 'Finished server process': 'finished'}


def stamp():
    return datetime.now(UTC).isoformat(timespec='milliseconds')


def monitor(pipe, log):
    with pipe, log.open('a') as output:
        for line in pipe:
            print(stamp(), line, end='', file=output, flush=True)


def exercise(base, backend, case, fixed, drain_first=False):
    root = base / case
    passive = 'P' in case
    control = case.startswith('C')
    stream = case.endswith('1')
    overlap = case == 'P4'
    cancel_before_flush = overlap and drain_first
    late = case.endswith('2')
    timeout = case.endswith('3')
    log = root.resolve().with_suffix('.log')
    release = root / 'release'
    extracted = root / 'extracted'
    plugin = shutil.copytree(PLUGIN, base / ('plugin-' + case))
    config = (plugin / 'config.yaml').read_text().replace('bot:OfflineModel', 'shutdown_model:ShutdownModel')
    if backend == 'docker':
        config = config.replace('mode: tool', 'mode: tool, backend_config: {token_counting: char}')
    if passive:
        config = config.replace('mode: tool', 'mode: middleware')
    (plugin / 'config.yaml').write_text(config)
    runtime.PLUGIN = plugin.resolve()

    class Observed(BACKENDS[backend]):
        def _launch(self, env, port, output):
            if self.boots:
                return super()._launch(env, port, output)
            reader, writer = os.pipe()
            self.reader = threading.Thread(target=monitor, args=(os.fdopen(reader), log))
            self.reader.start()
            with os.fdopen(writer, 'w') as sink:
                return super()._launch(env, port, sink)

    unit = Observed(root)
    unit.provision()
    pool = ThreadPoolExecutor(2)

    def post(path, body):
        response = unit.client.post(path, json=body, headers=unit.headers)
        assert response.status_code == 200, response.status_code
        return response

    def logged(text):
        until(lambda: text in log.read_text(), 20)

    def facts():
        return checked(unit.client.get('/api/memory'))['facts']

    try:
        unit.attach_volume()
        unit.resume()
        if overlap:
            post('/api/threads', {'thread_id': 'seed'})
            post('/api/threads/seed/runs/wait', turn('I prefer cedar notebooks less than maple notebooks'))
            logged('Memory update queued for thread seed, queue size: 1')
        post('/api/threads', {'thread_id': 'target'})
        if not control:
            (root / 'gate').touch()
        body = turn('I prefer cedar notebooks' if passive else 'remember cedar')
        pending = pool.submit(post, RUNS + ('/stream' if stream else '/wait' if control else ''), body)
        if not stream:
            response = pending.result()
        if not control:
            until((root / 'waiting').exists)
        run, = checked(unit.client.get(RUNS))
        original = run['run_id']
        assert run['status'] == ('success' if control else 'running')
        if control and passive:
            logged(QUEUED)
        if not stream and not control:
            assert response.json()['run_id'] == original
        assert [fact['content'] for fact in facts()] == (['Notebook preference: cedar'] if case == 'CT' else [])
        assert 'Processing 1 queued' not in log.read_text()
        child = unit.child
        sent = stamp()
        start = time.monotonic()
        stopped = pool.submit(unit._stop)
        if stream:
            logged('Waiting for connections to close')
            release.touch()
            response = pending.result()
            assert response.headers['content-location'] == RUNS + '/' + original
            events = [line for line in response.text.splitlines() if line.startswith('event:')]
            assert events[-1] == 'event: end' and 'event: error' not in events
        elif cancel_before_flush:
            # Cancellation drains the gated model before seed extraction can start.
            logged(HEARTBEAT)
            release.touch()
            logged('Drained 1 in-flight')
            until((root / 'extracting').exists)
            extracted.touch()
            logged(FLUSH)
            assert time.monotonic() - start < 30
        elif overlap:
            logged('Processing 1 queued memory updates')
            until((root / 'extracting').exists)
            release.touch()
            logged(f'Run {original} -> success')
            extracted.touch()
            logged(FLUSH if fixed else INCOMPLETE)
            assert time.monotonic() - start < 30
        elif late:
            logged(HEARTBEAT)
            assert 'Drained 1 in-flight' not in log.read_text()
            release.touch()
        elif timeout:
            logged('Finished server process')
            assert 'Run drain exceeded 5.0s' in log.read_text()
            release.touch()
        code = child.wait(timeout=60)
        elapsed = time.monotonic() - start
        exited = stamp()
        stopped.result()
        unit.reader.join()
        unit.pause()
        first = log.read_text()
        markers = {**MARKERS, f'Run {original} -> success': 'success'}
        timeline = [(name, line.split()[0][11:23]) for line in first.splitlines()
                    for text, name in markers.items() if text in line]
        order = [name for name, _ in timeline]
        assert code == (0 if backend == 'docker' else -signal.SIGTERM), code
        assert 'leaving its connection open' not in first
        docker_timeout = timeout and backend == 'docker'
        before, _, after = first.partition('Finished server process')
        assert 'Traceback' not in before and 'ERROR' not in before
        if docker_timeout:
            assert 'ValueError: no active connection' in after and 'was cancelled' in after
            assert 'Could not identify final checkpoint' in after and 'Run completion hook failed' in after
            assert all('Task was destroyed but it is pending' in line for line in after.splitlines() if 'ERROR' in line)
        else:
            assert 'Traceback' not in after and 'ERROR' not in after
        assert 'Application shutdown complete' in first
        assert ('Run drain exceeded' in first) == timeout
        if drain_first:
            expected = ['stop', 'lifespan', 'channels', 'heartbeat', 'flush', 'db', 'finished']
            assert [name for name in order if name in expected] == expected, timeline
        elif not fixed:
            expected = ['stop', 'lifespan', 'channels', 'tail' if overlap else 'flush', 'heartbeat', 'db', 'finished']
            assert [name for name in order if name in expected] == expected, timeline
        if stream:
            assert order.index('http') < order.index('release') < order.index('success') < order.index('lifespan')
        if late or cancel_before_flush:
            assert order.index('heartbeat') < order.index('release') < order.index('cancelled') < order.index('drained')
            assert '1 settled within 5.0s' in first
        if timeout:
            assert '0 settled within 5.0s' in first and 'budget exhausted before persisting' in first
        if cancel_before_flush:
            assert order.index('drained') < order.index('batch') < order.index('saved') < order.index('flush')
            assert INCOMPLETE not in first and 'success' not in order
        elif overlap:
            assert order.index('batch') < order.index('release') < order.index('queued') < order.index('success') < order.index('saved')
            assert (INCOMPLETE in first) != fixed
            if fixed:
                assert order.index('saved') < order.index('heartbeat') < order.index('batch', order.index('saved')) < order.index('flush')
                assert 'Memory updated successfully for thread target' in first
        assert (QUEUED in first) == (passive and not (late or timeout or cancel_before_flush))
        assert first.count(BATCH) == int(passive and not (late or timeout)) + int(fixed)
        unit.attach_volume()
        unit.resume()
        run, = checked(unit.client.get(RUNS))
        assert run['run_id'] == original
        messages = [row['content'] for row in checked(unit.client.get(RUNS + '/' + original + '/messages'))['data']]
        status = run['status'], run['stop_reason']
        expected = ('interrupted' if late or timeout or cancel_before_flush else 'success', None)
        if timeout and not docker_timeout:
            expected = ('error', 'orphan_recovered')
        assert status == expected, status
        tools = [msg for msg in messages if msg['type'] == 'tool' and msg['name'] == 'memory_add']
        memory = facts()
        stored = sorted(item['content'] for item in memory)
        result = None
        if case in ('CT', 'T1'):
            tool, = tools
            result = json.loads(tool['content'])
            assert tool['status'] == 'success' and result['status'] == 'added' and result['fact_id']
            assert 'memory_add: ' + tool['content'] in messages[-1]['content']
            assert stored == ['Notebook preference: cedar'] and memory[0]['id'] == result['fact_id']
        else:
            assert not tools
            expected = ['User prefers maple notebooks'] if overlap else []
            if case in ('CP', 'P1') or fixed:
                expected.insert(0, 'User prefers cedar notebooks')
            assert stored == expected, stored
        if passive and status[0] == 'success':
            assert messages[-1]['content'] == 'Heron: I prefer cedar notebooks'
        print(json.dumps({'backend': backend, 'case': case, 'fixed': fixed, 'drain_first': drain_first, 'start': sent, 'timeline': timeline,
                          'exit': exited, 'code': code, 'seconds': round(elapsed, 3), 'http': response.status_code,
                          'client': 'end' if stream else 'wait' if control else response.json()['status'],
                          'restart': status, 'memory_add': result, 'facts': stored, 'tracebacks': first.count('Traceback'),
                          'pending_tasks': first.count('Task was destroyed but it is pending')}))
    finally:
        release.touch()
        extracted.touch()
        pool.shutdown()
        unit.pause()
        runtime.PLUGIN = PLUGIN


if __name__ == '__main__':
    os.umask(0o077)
    parser = argparse.ArgumentParser()
    parser.add_argument('backend', choices=BACKENDS)
    parser.add_argument('cases', nargs='*')
    parser.add_argument('--fixed', action='store_true', help='P4 only: expect both facts on a patched copy')
    parser.add_argument('--drain-first', action='store_true', help='expect Run drain before a single memory flush')
    args = parser.parse_args()
    if args.drain_first and args.fixed:
        parser.error('--drain-first and --fixed describe different orders')
    base = Path(tempfile.mkdtemp(prefix='.state-shutdown-', dir='.'))
    print(args.backend, base)
    if args.fixed:
        assert args.cases == ['P4'] and args.backend == 'process'
    for case in args.cases or (DOCKER if args.backend == 'docker' else CASES):
        assert case in CASES
        exercise(base, args.backend, case, args.fixed, args.drain_first)
