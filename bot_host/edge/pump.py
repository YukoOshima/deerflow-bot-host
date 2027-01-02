"""The worker of one Bot. Its thread alone starts, uses and stops the unit: turns, Item requests, idle stops and the delete."""
import json
import os
import secrets
import signal
import sqlite3
import subprocess
import threading
import time
import traceback
from collections import deque
from concurrent.futures import Future

import httpx

from bot_host import owner, process
from bot_host.edge.consumer import turn_timeout
from bot_host.edge.failures import REPEAT, UnknownBot, Unsent
from bot_host.ledger.control import StaleProfile
from bot_host.ledger.schema import OWNER
from bot_host.snapshots import retired
from bot_host.units import ov_memory_proxy

HELD_RETRY = 5
REVOKE_GRACE = 3
BOOT_ERRORS = (OSError, ValueError, RuntimeError, KeyError, httpx.HTTPError, subprocess.SubprocessError)
MAX_VISITS = 8


class Pump(threading.Thread):
    def __init__(self, store, bot, runtime, idle):
        super().__init__(name=bot)
        self.store, self.bot, self.runtime, self.idle = store, bot, runtime, idle
        self.shutdown = threading.Event()
        self.phase = 'stopped'
        self.error = self.drained = None
        self.attached = False
        self.retry_token = None
        self.stop_token = None
        self.provision_refused = False
        self.provision_token = None
        self.turn_timeout = turn_timeout()
        self.timed_run = None
        self.deadline = None
        self.interrupted = threading.Event()
        self.shutdown_run = None
        self.sync_recovery = None
        self.reconnected = False
        self.consumer = None
        self.refusal = None
        self.held = None
        self.revoked = threading.Event()
        self.revoking = threading.Lock()
        self.revocation = threading.Lock()
        self.halted = threading.Event()
        self.watch = None
        self.snapshots = None
        self.snapshot = None
        self.profile = threading.Lock()
        self.visits = deque()
        self.visiting = threading.Lock()
        self.visits_closed = False

    def ask_items(self, change=None, gate=None):
        """Queue one Item request for this pump, which alone starts, uses and stops the unit. Returns its future.

        A future that is cancelled in time was never sent. Requests live in memory only: the operator repeats a lost one.
        `gate` raises when the request may no longer be sent. The pump calls it before a wake and right before it sends.
        """
        with self.visiting:
            if self.visits_closed:
                raise Unsent(self.no_visits())
            self.visits = deque(visit for visit in self.visits if not visit[0].cancelled())
            if len(self.visits) >= MAX_VISITS:
                raise Unsent(f'{MAX_VISITS} Item requests already wait for this Bot; nothing was sent')
            future = Future()
            self.visits.append((future, change, gate))
            return future

    def no_visits(self):
        return f'the Bot takes no Item request now ({self.error or "its worker is ending"}); nothing was sent. See status'

    def close_visits(self):
        """Refuse every Item request that was not sent, and all later ones."""
        with self.visiting:
            self.visits_closed = True
            visits, self.visits = self.visits, deque()
        for future, *_ in visits:
            self.refuse_visit(future, Unsent(self.no_visits()))

    @staticmethod
    def refuse_visit(future, error):
        if future.set_running_or_notify_cancel():
            future.set_exception(error)

    def next_visit(self):
        with self.visiting:
            while self.visits:
                visit = self.visits.popleft()
                if not visit[0].cancelled():
                    return visit
        return None

    def admit_visit(self, future, gate):
        """Whether the request may still be sent. A gate that breaks refuses, and never ends the pump."""
        if future.cancelled():
            return False
        try:
            if gate:
                gate()
        except (OSError, RuntimeError, ValueError, sqlite3.Error) as error:
            known = isinstance(error, (PermissionError, UnknownBot, StaleProfile))
            self.refuse_visit(future, error if known else Unsent(f'the last check broke: {type(error).__name__}; nothing was sent'))
            return False
        return True

    def serve_visit(self, future, change, gate=None):
        """Answer one Item request between two turns, and wake the unit for it. False: a stop was not confirmed.

        No Run and no message is created. A wake that fails is the answer to this request and leaves the Bot asleep:
        without a waiting message there would be no retry token to release a blocked one.
        """
        if self.phase == 'stopped':
            if not self.admit_visit(future, gate):
                return True
            if not self.admit_wake():
                self.refuse_visit(future, PermissionError(f'owner not verified: {self.held}; nothing was sent'))
                return True
            try:
                self.boot()
            except (*BOOT_ERRORS, sqlite3.Error) as error:
                self.provision_refused = False
                traceback.print_exc()
                self.refuse_visit(future, Unsent(f'the unit did not start: {error}; nothing was sent'))
                return self.shutdown.is_set() or self.revoked.is_set() or self.leave_unit()
        admitted = self.shutdown.is_set() or self.revoked.is_set() or self.admit_visit(future, gate)
        if self.shutdown.is_set() or self.revoked.is_set():
            if not future.done():
                self.refuse_visit(future, PermissionError(f'owner not verified: {self.held}; nothing was sent') if self.revoked.is_set()
                                  else Unsent('the Bot is stopping; nothing was sent'))
            return True
        self.phase = 'idle'
        if not admitted or not future.set_running_or_notify_cancel():
            return True
        try:
            future.set_result(self.runtime.items(change))
        except (httpx.HTTPError, OSError, RuntimeError, ValueError) as error:
            future.set_exception(RuntimeError(f'no usable answer from the unit: {type(error).__name__}: {str(error)[:300]}. {REPEAT}'))
            lost = isinstance(error, httpx.TransportError) and not isinstance(error, httpx.TimeoutException)
            if lost and not self.shutdown.is_set() and not self.revoked.is_set():
                return self.leave_unit()
        return True

    def leave_unit(self):
        """Stop a unit that did not start or that no longer answers. The next request or message starts it again."""
        if not self.stop_unit():
            return False
        self.end_watch()
        return True

    def boot(self):
        """Start the stopped unit. A failure raises, unless a revocation caused it: then the loop confirms the stop."""
        with self.profile:
            self.phase = 'starting'
        self.attached = provisioned = False
        try:
            self.runtime.provision()
            provisioned = True
            self.runtime.attach_volume()
            self.attached = True
            if not self.revoked.is_set():
                self.runtime.resume()
        except BOOT_ERRORS:
            if not self.revoked.is_set():
                self.provision_refused = not provisioned
                raise

    def admit_wake(self):
        """Verify the owner right before a wake, and keep verifying until the unit is down."""
        if not self.refusal:
            return True
        self.end_watch()
        self.finish_revocation()
        self.held = self.refusal()
        if self.held:
            return False
        halted = self.halted = threading.Event()
        self.watch = owner.Watch(self.refusal, lambda reason: self.revoke(reason, halted))
        self.watch.start()
        return True

    def end_watch(self):
        """End the verification of this boot. A revocation that did not start yet does nothing from here on."""
        with self.revoking:
            self.halted.set()
        if self.watch:
            self.watch.ended.set()
            self.watch = None

    def finish_revocation(self):
        """Wait for a revocation that already runs. It ends keys and containers by names that the next boot uses again.

        Call `end_watch` first, because the revocation itself waits for the end of its boot.
        """
        with self.revocation:
            pass

    def revoke(self, reason, halted=None):
        """Stop streams, writes and the turn now, then end the unit until its pump confirms the stop.

        `halted` identifies the boot that the refusal is about. Any other boot stays untouched.
        """
        with self.revocation:
            with self.revoking:
                halted = halted or self.halted
                if halted is not self.halted or halted.is_set():
                    return
                self.held = reason
                self.revoked.set()
                self.interrupted.set()
            print(f'{self.bot}: owner authorization ended: {reason}', flush=True)
            if getattr(self.runtime, 'sentinel', None):
                self.runtime.sentinel.revoke(self.runtime.root)
            if getattr(self.runtime, 'connector_proxy', None):
                self.runtime.connector_proxy.revoke(self.runtime.root)
            if revoke_access := getattr(self.runtime, 'revoke_access', None):
                revoke_access()
            if mem_proxy := (getattr(self.runtime, 'memory_proxy', None) or ov_memory_proxy.shared()):
                mem_proxy.revoke(self.runtime.root)
            if child := self.consumer:
                child.kill()
            while not halted.wait(REVOKE_GRACE):
                self._kill()

    def hold(self):
        """Confirm the stop of a revoked unit. Mail stays queued, and the next wake verifies the owner again."""
        if not self.stop_unit():
            return False
        self.end_watch()
        self.record_shutdown_run()
        with self.revoking:
            self.interrupted.clear()
            self.revoked.clear()
        return True

    def record_shutdown_run(self):
        """Record the Run that a confirmed stop interrupted, before its replay. Returns the error that prevented it."""
        interrupted, self.shutdown_run = self.shutdown_run, None
        if interrupted:
            try:
                self.store.confirm_shutdown_run(self.bot, *interrupted)
            except (ValueError, sqlite3.Error) as error:
                print(f'{self.bot}: shutdown Run not confirmed: {error}', flush=True)
                return error
        return None

    def stop_unit(self):
        """Pause the unit. A transient failure gets one confirmation retry."""
        try:
            self.runtime.pause()
        except (OSError, RuntimeError, subprocess.SubprocessError):
            return self.finish_idle_stop()
        self.phase = 'stopped'
        return True

    def interrupt_turn(self):
        self.interrupted.set()
        if child := self.consumer:
            child.kill()

    def recoverable(self):
        return self.phase == 'blocked' and not self.is_alive() and self.retry_token is not None

    def abort(self):
        """End the unit and its turn now. Docker calls can hang, so they stay off the caller's thread."""
        self.shutdown.set()
        threading.Thread(target=self._kill, name=self.bot + '-kill', daemon=True).start()

    def _kill(self):
        try:
            self.runtime.kill()
        except (OSError, RuntimeError, subprocess.SubprocessError) as error:
            print(f'{self.bot}: kill failed, the pump still stops the unit: {error}', flush=True)

    def before_send(self, child, event):
        pass

    def after_create(self, child, event, run_id):
        pass

    @staticmethod
    def _tell(child, line):
        """Write a line to the consumer. One that ended reads nothing, and its exit code decides what follows."""
        try:
            os.write(child.stdin.fileno(), line.encode() + b'\n')
        except BrokenPipeError:
            pass

    def before_stop(self):
        pass

    def interrupt_unit(self, event):
        try:
            pending = self.store.pending(self.bot)
            if not pending or (pending['seq'], pending['attempt']) != (event['seq'], event['attempt']):
                return
            run_id = pending['run_id']
            if run_id is None:
                if pending['admission_revision'] is not None:
                    self.shutdown_run = (event['seq'], event['attempt'], None)
                return
            for probe in range(2):
                try:
                    response = self.runtime.client.get(f'/api/threads/{event["thread"]}/runs/{run_id}',
                                                       headers=self.runtime.headers, timeout=1)
                    break
                except httpx.TransportError:
                    if probe:
                        raise
            response.raise_for_status()
            run = response.json()
            if isinstance(run, dict) and run.get('run_id') == run_id and run.get('status') in ('pending', 'running'):
                self.shutdown_run = (event['seq'], event['attempt'], run_id)
        except (httpx.HTTPError, ValueError, sqlite3.Error) as error:
            print(f'{self.bot}: could not confirm active Run before shutdown: {type(error).__name__}', flush=True)
        finally:
            self._kill()

    def attempt(self, event):
        unit = self.runtime
        self.reconnected = False
        if not event['run_id']:
            self.store.prepare_admission(self.bot, event['seq'], event['attempt'])
        job = {'url': unit.url, 'headers': unit.headers, 'cookies': dict(unit.client.cookies),
               'event': {key: event[key] for key in ('thread', 'bot', 'seq', 'source', 'text', 'run_id', 'attempt')}}
        if event['audience'] != OWNER:
            job['event']['external'] = True
        elif event.get('mode') == 'read_only':
            job['event']['mode'] = 'read_only'
        if event['run_id'] and event['run_id'] == self.timed_run:
            job['deadline'] = self.deadline
        with subprocess.Popen(process.command('bot_host.edge.consumer'), stdin=subprocess.PIPE,
                              stdout=subprocess.PIPE, text=True, start_new_session=True,
                              env={'PATH': os.environ['PATH'], 'BOT_TURN_TIMEOUT': str(self.turn_timeout)}) as child:
            self.consumer = child
            if self.interrupted.is_set():
                child.kill()
                if event['run_id']:
                    self.interrupt_unit(event)
                else:
                    self._kill()
                return False
            self.before_send(child, event)
            self._tell(child, json.dumps(job))
            first = child.stdout.readline()
            if first:
                admission = json.loads(first)
                run_id = admission['run_id']
                self.after_create(child, event, run_id)
                if child.poll() is None:
                    self.store.record_import(self.bot, event['seq'], run_id, event['attempt'], admission.get('interrupted') is True)
                    if run_id != self.timed_run:
                        self.timed_run = run_id
                        self.deadline = time.monotonic() + self.turn_timeout
                    self._tell(child, 'imported')
            reply = child.stdout.readline()
            code = child.wait()
            self.consumer = None
            if code == -signal.SIGKILL:
                if self.interrupted.is_set():
                    self.interrupt_unit(event)
                return False
            if code == os.EX_TEMPFAIL:
                if self.revoked.is_set():
                    return False
                reconnect = getattr(unit, 'reconnect', None)
                if first and reconnect and not self.store.deleting(self.bot) and reconnect(run_id):
                    self.reconnected = True
                    return False
                unit.confirm_exit()
                unit.pause()
                self.phase = 'stopped'
                return False
            if code or not first or not reply:
                raise RuntimeError(f'consumer failed ({code}); holding sequence {event["seq"]}')
            outcome = json.loads(reply)
            if failure := outcome.get('failure'):
                print(f'{self.bot}: external message {event["seq"]} got no answer; its receipt has the reason', flush=True)
                result = self.store.fail_external(self.bot, event['seq'], event['route'], run_id=run_id, failure=failure)
            elif outcome['status'] != 'success':
                self.store.retry_orphan(self.bot, event['seq'], event['attempt'], run_id, **outcome)
                return True
            else:
                result = self.store.send_once(self.bot, event['seq'], event['route'], run_id=run_id, **outcome)
            if result.status != 'accepted':
                raise RuntimeError(f'reply needs reconciliation: {result.status}')
            return True

    def confirm_stop(self):
        try:
            self.runtime.pause()
        except (OSError, RuntimeError, subprocess.SubprocessError) as error:
            self.error = f'stop not confirmed: {error}'
            return False
        return True

    def run(self):
        try:
            if not self.store.deleting(self.bot):
                if clear := getattr(self.runtime, 'clear_scratch', None):
                    clear()
                if self.sync_recovery is not None:
                    action, self.sync_recovery = self.sync_recovery, None
                    try:
                        if action == 'rescue':
                            self.runtime.rescue_and_pause()
                        elif action == 'discard':
                            self.runtime.discard_unsynced_and_pause(confirm_discard=True)
                        else:
                            raise ValueError(f'unknown sync recovery action: {action}')
                    except (OSError, ValueError, RuntimeError, KeyError, sqlite3.Error, httpx.HTTPError, subprocess.SubprocessError) as error:
                        self.error = f'{action}-sync failed: {error}'
                        self.phase = 'blocked'
                        traceback.print_exc()
                        return
                    self.phase = 'stopped'
                    self.record_shutdown_run()
                elif self.phase == 'draining':
                    if not self.finish_idle_stop():
                        return
                    self.record_shutdown_run()
                self.loop()
        except (OSError, ValueError, RuntimeError, KeyError, sqlite3.Error, httpx.HTTPError, subprocess.SubprocessError) as error:
            if not self.store.deleting(self.bot):
                self.error = str(error)
                traceback.print_exc()
        finally:
            self.close_visits()
            stopped = self.phase != 'blocked' and self.confirm_stop()
            self.end_watch()
            self.finish_revocation()
            if stopped and (error := self.record_shutdown_run()):
                self.error = f'shutdown Run not confirmed: {error}'
            elif stopped and self.error and self.provision_refused:
                self.provision_token = secrets.token_hex(16)
            if stopped and self.error and self.attached and self.store.pending(self.bot):
                self.retry_token = secrets.token_hex(16)
            self.phase = 'blocked' if self.error else 'stopped'
            if self.store.deleting(self.bot):
                self.delete()

    def delete(self):
        self.phase = 'deleting'
        try:
            if getattr(self.runtime, 'sentinel', None):
                self.runtime.sentinel.revoke(self.runtime.root)
            if getattr(self.runtime, 'connector_proxy', None):
                self.runtime.connector_proxy.revoke(self.runtime.root)
            if revoke_access := getattr(self.runtime, 'revoke_access', None):
                revoke_access()
            if mem_proxy := (getattr(self.runtime, 'memory_proxy', None) or ov_memory_proxy.shared()):
                mem_proxy.revoke(self.runtime.root)
            self.runtime.destroy()
            if binding := self.store.snapshot(self.bot):
                retired.purge(binding)
            if left := self.runtime.residue():
                raise RuntimeError(f'delete left {left}')
            self.store.finish_delete(self.bot)
        except (OSError, RuntimeError, ValueError, sqlite3.Error, subprocess.SubprocessError) as error:
            self.phase, self.error = 'blocked', f'delete incomplete: {error}'
            traceback.print_exc()
        else:
            self.phase, self.error = 'deleted', None

    def finish_idle_stop(self):
        if not self.confirm_stop():
            self.stop_token = secrets.token_hex(16)
            self.phase = 'blocked'
            return False
        self.phase = 'stopped'
        return True

    def take_snapshot(self):
        """Back up the stopped unit. Mail, a delete, a shutdown and a revoked owner end the wait and the publication."""
        def admitted():
            self.snapshot = 'publishing'
            refusal = self.refusal and self.refusal()
            return f'owner not verified: {refusal}' if refusal else None

        self.snapshot = 'queued'
        self.snapshot = self.snapshots.take(self.bot, self.runtime, self.drained,
                                            lambda: self.shutdown.is_set() or self.revoked.is_set(), admitted)

    def settle_snapshot(self):
        """Whether no maintenance Pod of the snapshot can still write. An unproven end blocks the Bot like any other stop."""
        return not getattr(self.runtime, 'owns_boot', False) or self.finish_idle_stop()

    def loop(self):
        last = time.monotonic()
        while not self.shutdown.is_set():
            if self.revoked.is_set():
                if not self.hold():
                    return
                continue
            if visit := self.next_visit():
                if not self.serve_visit(*visit):
                    return
                last = time.monotonic()
                if self.shutdown.is_set() or self.revoked.is_set():
                    continue
            event = self.store.pending(self.bot)
            if event:
                crashed = reconnected = False
                while True:
                    if self.shutdown.is_set() or not event:
                        if event and self.reconnected:
                            self.interrupt_unit(event)
                        return
                    if self.phase == 'stopped':
                        if not self.admit_wake():
                            self.shutdown.wait(HELD_RETRY)
                            break
                        self.boot()
                        if self.shutdown.is_set():
                            return
                        if self.revoked.is_set():
                            break
                    self.phase = 'busy'
                    if self.attempt(event):
                        last = time.monotonic()
                        self.phase = 'idle'
                        break
                    if self.revoked.is_set():
                        break
                    if self.reconnected and not reconnected:
                        reconnected = True
                    elif crashed:
                        raise RuntimeError('repeated delivery crash; holding queue')
                    else:
                        crashed = True
                    event = self.store.pending(self.bot)
            elif self.phase == 'idle' and time.monotonic()-last >= self.idle:
                self.phase = 'draining'
                # A gate that closed cannot reopen, so any outcome ends in a stop. Mail stays in control.db.
                self.drained = self.runtime.drain()
                if self.drained not in (None, 'drained'):
                    print(f'{self.bot}: drain ended with {self.drained}; relying on the graceful stop', flush=True)
                self.before_stop()
                if not self.stop_unit():
                    return
                if self.snapshots and not self.shutdown.is_set() and not self.revoked.is_set():
                    self.take_snapshot()
                    if not self.settle_snapshot():
                        return
                self.end_watch()
            else:
                self.shutdown.wait(.025)
