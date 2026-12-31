"""The maintenance Pod of a stopped cloud unit and the connection to it, for a snapshot and for a restore. See SNAPSHOTS.md.

The Pod is a recorded boot with the name of the Gateway Pod. So every fence against a second writer covers it too, also
after this process was killed. It gets no storage credential: only this host talks to the bucket.
"""
import json
import secrets
import socket
import subprocess
import sys
import time
from contextlib import closing, contextmanager

import httpx

from bot_host.cloud import cloud_api
from bot_host.cloud.cloud_journal import WriterFence
from bot_host.snapshots.unit_maintenance import PORT
from bot_host.units.runtime import checked

PYTHON = '/srv/backend/.venv/bin/python'
PROGRAM = '/maintenance/unit_maintenance.py'
SCRATCH = '12Gi'
BUILD = 1800
SILENCE = 120
TRANSFERS = 3
POLL = .5


class Interrupted(RuntimeError):
    """The Bot has work or is being stopped, so nobody waits for this archive any more."""


class Connection:
    """Requests to the maintenance Pod. A port-forward that ended is replaced for as long as the Pod runs."""

    def __init__(self, unit, token, cancelled=lambda: False, timeout=60):
        self.unit, self.child, self.cancelled = unit, None, cancelled
        self.client = httpx.Client(headers={'Authorization': f'Bearer {token}'}, timeout=timeout, trust_env=False)

    def _proceed(self):
        if self.cancelled():
            raise Interrupted('the snapshot was interrupted')

    def _url(self, path):
        if not self.child or self.child.poll() is not None:
            self.unit._running()
            with socket.socket() as probe:
                probe.bind(('127.0.0.1', 0))
                self.unit.forward_port = probe.getsockname()[1]
            with self.unit.log.open('a') as log:
                self.child = self.unit._forward(log)
        return f'http://127.0.0.1:{self.unit.forward_port}{path}'

    def reports(self, pending):
        """Every status of the Pod until its time is over. While the Pod runs, a lost answer counts as the state `pending`."""
        heard = time.monotonic()
        deadline = heard + BUILD
        while time.monotonic() < deadline:
            self._proceed()
            try:
                report = checked(self.client.get(self._url('/status')))
                heard = time.monotonic()
            except httpx.TransportError:
                self.unit._running()
                if time.monotonic() - heard > SILENCE:
                    raise cloud_api.Unconfirmed(f'no answer over the port-forward for {SILENCE} seconds; see {self.unit.log}') from None
                report = {'state': pending}
            yield report

    def close(self):
        self.client.close()
        if self.child and self.child.poll() is None:
            self.child.terminate()
            try:
                self.child.wait(timeout=5)
            except subprocess.TimeoutExpired:
                self.child.kill()


def _create_maintenance(unit, boot, *mode):
    """`-E` and `-s` keep the module paths of the Gateway image and of the volume out of this program."""
    return unit._create_pod(boot, 'JOB', SCRATCH, {
        'name': 'maintenance', 'workingDir': '/',
        'command': [PYTHON, '-E', '-s', PROGRAM, *mode, '/unit', '/tmp', '/boot/JOB', str(PORT)],
    })


@contextmanager
def maintenance_pod(unit, job, consequence, *mode, tunnel):
    """Run the Pod for one archive. It ends with the evidence that a Gateway needs, or its record keeps the unit fenced."""
    token = secrets.token_hex(32)
    try:
        unit._open_boot({'JOB': json.dumps({**job, 'token': token})},
                        lambda boot: _create_maintenance(unit, boot, *mode), 'maintenance-' + secrets.token_hex(8))
        cloud_api.wait_for(unit._running)
        with closing(tunnel(unit, token)) as connected:
            yield connected
    finally:
        failure = sys.exception()
        try:
            unit._evict()
        except (OSError, RuntimeError) as error:
            earlier = f'. Before that, the work failed: {failure}' if failure else ''
            raise WriterFence(f'the maintenance Pod is not proven stopped, so {consequence} and the Bot can neither wake '
                              f'nor be deleted. Run `cloud_recovery.py stop` for it: {error}{earlier}') from error
