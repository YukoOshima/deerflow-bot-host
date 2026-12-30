import argparse
import json
import os
import re
import secrets
import signal
import socket
import socketserver
import sqlite3
import subprocess
import sys
import threading
import time
import traceback
from collections import Counter, deque
from concurrent.futures import Future, wait
from copy import deepcopy
from pathlib import Path

import httpx

from bot_host import owner, process, webhook
from bot_host.edge import unit_files
from bot_host.edge.consumer import turn_timeout
from bot_host.ledger.control import (
    OWNER,
    TOOLS,
    BotLimit,
    Control,
    EventConflict,
    InvalidReceipt,
    StaleProfile,
    owner_thread,
    validate_policy,
)
from bot_host.snapshots import idle_snapshot
from bot_host.units import cells, model_proxy, sentinel
from bot_host.units.catalog import Catalog, needs_catalog
from bot_host.units.runtime import CellRuntime, DockerRuntime, ProcessRuntime

BACKENDS = {'process': ProcessRuntime, 'docker': DockerRuntime, 'cells': CellRuntime}
HELD_RETRY = 5
REVOKE_GRACE = 3
BOOT_ERRORS = (OSError, ValueError, RuntimeError, KeyError, httpx.HTTPError, subprocess.SubprocessError)
COMMAND_ERRORS = (OSError, RuntimeError, ValueError, TypeError, sqlite3.Error, subprocess.SubprocessError)
REVISION = re.compile('[0-9]{1,18}')
MAX_VISITS = 8
VISIT_WAIT = 180
VISIT_ANSWER = 60
DESK_WAIT = 20
CONFIRM_WAIT = 10
REPEAT = 'The outcome is unknown: repeat the same command with the same key'


class Unsent(RuntimeError):
    """An Item request that no unit received."""


class Unavailable(RuntimeError):
    """The host could not take this command and did nothing."""


class SessionEnded(PermissionError):
    """The desk did not confirm the session of the browser that waits for an Item request."""


class UnknownBot(ValueError):
    """No live registration matches. The reason stays out of the answer."""

    def __init__(self):
        super().__init__('unknown bot')


ITEM_FAILURES = ((SessionEnded, 'session'), (PermissionError, 'owner'), (UnknownBot, 'unknown_bot'), (StaleProfile, 'stale_selection'),
                 (ValueError, 'invalid'))
FILE_FAILURES = ((UnknownBot, 'unknown_bot'), (unit_files.Missing, 'missing'), (unit_files.TooLarge, 'large'), (ValueError, 'invalid'))


def command_failure(error, desk):
    """The answer to a command that failed. A desk also learns whether the command can have changed something.

    Neither mark means that the host refused it: a ValueError, or a constraint of the ledger, which rolls back.
    """
    if isinstance(error, (PermissionError, owner.Unverified)):
        kind = {'denied': True}
    elif desk and isinstance(error, BotLimit):
        kind = {'full': True}
    elif not desk or isinstance(error, (ValueError, TypeError, sqlite3.IntegrityError)):
        kind = {}
    else:
        kind = {'unavailable': True} if isinstance(error, Unavailable) else {'unknown': True}
    return {'error': str(error), **kind}


def item_failure(error, sent):
    """What a desk may know about an Item request that failed. The text of the error is for the operator only."""
    code = next((code for kind, code in ITEM_FAILURES if isinstance(error, kind)), 'no_answer' if sent else 'unavailable')
    return {'failure': code, 'sent': sent}


class Resolved(dict):
    """A policy that the catalog confirmed without the command lock, for the registration that had the name before."""
    registration_id = None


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
            if self.runtime.sentinel:
                self.runtime.sentinel.revoke(self.runtime.root)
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
                if self.phase == 'draining':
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
            self.runtime.destroy()
            if binding := self.store.snapshot(self.bot):
                idle_snapshot.purge(binding)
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


class Host:
    def __init__(self, root, backend='process', idle=10, pump=Pump, owner_gateway=None, self_enroll=False):
        gateway = owner.Gateway(owner_gateway) if owner_gateway is not None else None
        if gateway and os.environ.get('BOT_DEERFLOW_ROOT'):
            raise ValueError('BOT_DEERFLOW_ROOT is a single-user catalog; owner mode cannot offer it')
        if self_enroll and not gateway:
            raise ValueError('--self-enroll needs --owner-gateway')
        # A name, or for a drill a runtime class. It is set before the first tick, which starts the units of a restart.
        self.root, self.backend, self.idle, self.pump = root, BACKENDS.get(backend, backend), idle, pump
        turn_timeout()
        self.shutdown_grace = int(os.environ.get('BOT_SHUTDOWN_GRACE', '15'))
        if not 0 <= self.shutdown_grace <= 300:
            raise ValueError('BOT_SHUTDOWN_GRACE must be between 0 and 300 seconds')
        target = idle_snapshot.configured(self.backend)
        publishers = idle_snapshot.publisher_limit() if target else None
        # Before the first pump: all units share these, and bad settings must stop the host.
        proxy = model_proxy.shared()
        self.model = proxy.model if proxy else None
        self.cloud = None
        publisher = idle_snapshot.IdleSnapshots
        if backend == 'kubernetes':
            from bot_host.cloud.cloud import Cluster
            from bot_host.cloud.cloud_snapshot import CloudIdleSnapshots
            if proxy:
                raise ValueError('Kubernetes units cannot reach the host loopback model proxy')
            self.cloud = Cluster()
            publisher = CloudIdleSnapshots
            if target:
                target = self.cloud.bucket, self.cloud.endpoint
        elif issubclass(self.backend, CellRuntime):
            cells.shared()
        self.catalog = None
        try:
            if not self.cloud and (checkout := os.environ.get('BOT_DEERFLOW_ROOT')):
                self.catalog = Catalog(Path(checkout).resolve(strict=True))
            self.store = Control(root, cloud=self.cloud.target if self.cloud else None, owned=gateway is not None,
                                 snapshots=target)
        except Exception:
            if self.catalog:
                self.catalog.close()
            if self.cloud:
                self.cloud.close()
            raise
        self.sentinel = sentinel.Sentinel(self.store)
        self.owners = owner.Owners(gateway, self.store, root, self_enroll) if gateway else None
        self.snapshots = publisher(self.store, target, publishers) if target else None
        self.sweeper = idle_snapshot.RetiredSweeper(self.store)
        self.pumps = {}
        self.store.catalog()
        self.tick()
        self.sweeper.start()

    def worker(self, bot, unit):
        worker = self.pump(self.store, bot, unit, self.idle)
        worker.registration_id = unit.registration_id
        worker.snapshots = self.snapshots
        if self.owners:
            account = self.store.account(bot)
            worker.refusal = lambda: self.owners.check(account)
        return worker

    def build(self, registration_id):
        """A worker for one registration, or None if that ended before the worker was complete.

        A delete can end at any moment, and the unit and the owner are looked up by the reusable name. No lock covers
        the construction. Instead the registration is read before and after it: an ID never returns, so if both reads
        find it, everything in between belongs to it.
        """
        row = self.store.registration(registration_id)
        if row is None:
            return None
        root = self.root / 'units' / row['bot']
        try:
            unit = self.cloud.runtime(root, self.store) if self.cloud else self.backend(root)
            unit.registration_id = registration_id
            unit.sentinel = self.sentinel
            unit.display_name = row['display_name']
            unit.instructions = row['instructions']
            unit.policy = row['policy']
            unit.catalog = self.catalog
            unit.generations = self.store
            worker = self.worker(row['bot'], unit)
        except Exception:
            if self.store.registration(registration_id) is None:
                return None
            raise
        return worker if self.store.registration(registration_id) else None

    def tick(self):
        """Fire what is due and give every registration one worker.

        A finished delete leaves the roster before its worker reports `deleted`. So these workers go first, and the
        roster that is read afterwards cannot list their Bots. A worker of an earlier registration keeps the name
        until its thread has ended.

        Only `build` reads a profile here, so an invalid one cannot end the server loop for the workers that run. A
        starting host reads the whole catalog before its first tick, so there an invalid one stops it before any worker.
        """
        self.pumps = {bot: worker for bot, worker in self.pumps.items() if worker.phase != 'deleted'}
        roster = self.store.roster()
        if any(row['alarm'] is not None and row['alarm'] <= time.time() for row in roster):
            self.store.fire_due()
        known = {row['bot']: row['registration_id'] for row in roster}
        for bot, worker in list(self.pumps.items()):
            if known.get(bot) != worker.registration_id and self.store.registration_id(bot) != worker.registration_id:
                worker.shutdown.set()
                if not worker.is_alive():
                    del self.pumps[bot]
        for bot, registration_id in known.items():
            if bot not in self.pumps and (worker := self.build(registration_id)):
                try:
                    worker.start()
                except RuntimeError as error:  # no thread left: the next tick tries again, and the other Bots go on
                    print(f'{bot}: worker not started: {error}', flush=True)
                    continue
                self.pumps[bot] = worker

    def tick_after_commit(self):
        """Start the worker of a stored registration. A failure must not deny what is stored; the server loop ticks again."""
        try:
            self.tick()
        except (*COMMAND_ERRORS, KeyError) as error:
            print(f'worker start failed after a registration: {type(error).__name__}', flush=True)

    def close(self):
        deadline = time.monotonic() + self.shutdown_grace
        self.sweeper.shutdown.set()
        for worker in self.pumps.values():
            worker.shutdown.set()
        for worker in self.pumps.values():
            worker.join(max(0, deadline - time.monotonic()))
        for worker in self.pumps.values():
            if worker.is_alive():
                worker.interrupt_turn()
        for worker in self.pumps.values():
            worker.join()
        self.sweeper.join(1)
        self.sentinel.close()
        if self.catalog:
            self.catalog.close()
        self.store.close()
        if self.cloud:
            self.cloud.close()

    def available_tools(self):
        tools = list(TOOLS)
        if self.cloud or not issubclass(self.backend, CellRuntime):
            tools.remove('bash')
        if self.cloud:
            tools.remove('external_write')
        return tools

    def options(self):
        result = {'model': self.model, 'tools': self.available_tools()}
        if self.catalog:
            result.update(self.catalog.options())
        return result

    def check_selection(self, policy):
        """Check a policy without a call to the catalog. Returns whether it also needs that call."""
        validate_policy(policy)
        if policy['model'] == 'host' and not self.model:
            raise ValueError('host model unavailable')
        if not set(policy['tools']).issubset(self.available_tools()):
            raise ValueError('tool unavailable')
        if needs_catalog(policy) and not self.catalog:
            raise ValueError('DeerFlow catalog unavailable')
        return needs_catalog(policy)

    def check_policy(self, policy):
        if self.check_selection(policy) and not isinstance(policy, Resolved):
            self.catalog.resolve(policy)

    def registration_id(self, bot):
        return self.store.registration_id(bot)

    def prepare(self, command):
        """The slow catalog work of a command, or None if it has none.

        Call this with the command lock and the returned function without it. That function returns another one, which
        ends the command and needs the lock again. A command that the host refuses anyway has no catalog work: the
        normal path reports the refusal. Everything that can change in between is checked again when the command ends.
        """
        prefix, account = [], None
        creation = None
        if isinstance(command, list) and len(command) == 3 and command[0] == 'desk':
            _, account, desk_command = command
            prefix = command[:2]
            if (account is not None) != bool(self.owners):
                return None
            match desk_command:
                case ['options'] | ['register', str(), str(), *_]:
                    pass
                case ['create', str() as client_id, str() as name, str() as instructions, policy]:
                    creation = client_id, name, instructions, policy
                    if self.store.created(*creation, account=account):
                        return None
                case ['update', str() as bot, str(), _, _, _, str()] if self.store.account(bot) == account:
                    pass
                case _:
                    return None
            command = desk_command
        registration_id = None
        match command:
            case ['options']:
                return self.prepare_options
            case ['register', _, _, str(), str(), policy]:
                position = 5
            case ['register-for', str(), _, _, str(), str(), policy]:
                position = 6
            case ['create', _, _, _, policy] if prefix:
                position = 4
            case ['update', str() as bot, _, _, _, policy, *version] if len(version) < 2:
                position = 5
                registration_id = self.registration_id(bot)
            case _:
                return None
        if not self.check_selection(policy):
            return None

        def failed(error):
            """A repeat of a creation can fail here while the first request is already done. Then this is no refusal."""
            if creation and self.store.created(*creation, account=account):
                return self.dispatch([*prefix, command])
            raise error

        def resolve():
            try:
                self.catalog.resolve(policy)
            except COMMAND_ERRORS as error:
                failure = error if isinstance(error, (PermissionError, ValueError)) else Unavailable(str(error))
                return lambda: failed(failure)
            resolved = Resolved(policy)
            resolved.registration_id = registration_id
            confirmed = [*command[:position], resolved, *command[position + 1:]]
            return lambda: self.dispatch([*prefix, confirmed] if prefix else confirmed)

        return resolve

    def prepare_options(self):
        options = self.options()
        return lambda: options

    def dispatch(self, command):
        if command[:1] == ['desk']:
            _, account, desk_command = command
            return self.as_desk(account, desk_command)
        return self.execute(*command)

    def subscription(self, bot, route, seq, run_id):
        if type(seq) is not int or not all(isinstance(field, str) and field for field in (bot, route, run_id)):
            raise ValueError('invalid stream request')
        worker = self.pumps.get(bot)
        if not worker or worker.phase != 'busy' or worker.revoked.is_set():
            raise ValueError('no active turn')
        unit = worker.runtime
        client = unit.client
        if not client or client.is_closed or not self.current_turn(bot, route, seq, run_id):
            raise ValueError('stale turn')
        return worker, client, dict(unit.headers), dict(client.cookies)

    def current_turn(self, bot, route, seq, run_id):
        """Whether the owner's own turn is this one. A desk never follows an external conversation."""
        event = self.store.pending(bot)
        return event and (event['audience'], event['route'], event['seq'], event['run_id']) == (OWNER, route, seq, run_id)

    def register(self, account, bot, route, *profile):
        if len(profile) not in (0, 2, 3) or not all(isinstance(field, str) for field in profile[:2]):
            raise ValueError('expected a bot, a route and an optional profile')
        if len(profile) == 3:
            self.check_policy(profile[2])
        self.store.register(bot, route, *profile, account=account)
        self.tick_after_commit()
        return {'bot': bot, 'route': route}

    def create(self, account, client_id, name, instructions, *policy):
        """Register a Bot that a client named, once. A repeat skips the policy check: a tool or model can be gone since then."""
        if len(policy) > 1 or not isinstance(name, str) or not isinstance(instructions, str):
            raise ValueError('expected a client ID and a profile')
        if policy and not self.store.created(client_id, name, instructions, *policy, account=account):
            self.check_policy(*policy)
        created = self.store.create(client_id, name, instructions, *policy, account=account)
        self.tick_after_commit()
        return created

    def observed(self, row, pump):
        """A status row with what its worker holds in memory. It reads neither the store nor the disk."""
        return dict(row, phase=pump.phase, error=pump.error, drained=pump.drained, held=pump.held, sqlite=getattr(pump.runtime, 'sqlite', None),
                    **({'editable_blocked': True, 'retry_token': pump.retry_token}
                       if not row['deleting'] and pump.recoverable() else {}),
                    **({'stop_token': pump.stop_token} if not row['deleting'] and pump.stop_token and not pump.is_alive() else {}),
                    **({'cloud_unit': pump.runtime.unit} if self.cloud else {}))

    def as_desk(self, account, command):
        """Run a desk command. In owner mode the account comes from a verified session and limits every Bot."""
        if (account is not None) != bool(self.owners):
            raise ValueError('the desk and the host run in different modes')
        match command:
            case ['options']:
                return self.execute(*command)
            case ['status']:
                # A stored Bot without a worker is listed too: a page takes one that is missing for deleted.
                return [self.observed(row, pump) if (pump := self.pumps.get(row['bot']))
                        else dict(row, phase='deleting' if row['deleting'] else 'starting', error=None, drained=None, held=None, sqlite=None)
                        for row in self.store.desk_status(account)]
            case ['register', str() as bot, str() as route, *profile]:
                return self.register(account, bot, route, *profile)
            case ['create', client_id, name, instructions, *policy]:
                return self.create(account, client_id, name, instructions, *policy)
            case (['update' | 'delete' | 'retry' | 'stream', str() as bot, str(), *_] | ['history', str(), str() as bot]
                  | ['web', str(), str(), str(), str() as bot] | ['handoff', str(), str(), str(), str() as bot, str()]):
                if self.store.account(bot) != account:
                    raise ValueError('unknown bot')
            case ['history' | 'web', *_] if account is None:
                pass
            case _:
                raise ValueError('not a desk command')
        if command[0] == 'update':
            if len(command) != 7 or not isinstance(command[6], str):
                raise ValueError('a desk update must name the profile version that it edits')
            try:
                return self.execute(*command)
            except StaleProfile as error:
                return {'error': str(error), 'stale': True}
        return self.subscription(*command[1:]) if command[0] == 'stream' else self.execute(*command)

    def access(self, account, ask):
        """The answer of `ask` for the desk. A sleeping Bot forgets a refusal that is over, because it asks again only before a wake."""
        try:
            state = ask()
        except owner.Unverified as error:
            raise (PermissionError if error.denied else Unavailable)(str(error)) from None
        if state == 'ready':
            for pump in list(self.pumps.values()):
                if pump.held and pump.phase == 'stopped' and not pump.revoked.is_set() and self.store.account(pump.bot) == account:
                    pump.held = None
        return {'state': state}

    def ingress(self, command):
        """Commands that ask the classic Gateway. They use the store only, so they need no server lock.

        `im-registrations` asks no Gateway: a deletion must stay visible when the owner cannot be verified.
        """
        match command:
            case ['im-registrations', *registration_ids] if (0 < len(registration_ids) <= 100
                                                             and all(isinstance(item, str) for item in registration_ids)):
                return {'registrations': self.store.registration_states(registration_ids)}
            case ['enroll-owner', str() as token_file] if self.owners:
                return {'account': self.owners.enroll(token_file)}
            case ['desk', str() as account, ['access']] if self.owners:
                return self.access(account, lambda: self.owners.access(account))
            case ['desk', str() as account, ['connect', str() as token]] if self.owners:
                return self.access(account, lambda: self.owners.connect(account, token))
            case ['im-binding', str() as bot, str() as route]:
                binding = self.store.binding(bot, route)
                self.require_owner(bot)
                return binding
            case ['im-send', str() as bot, str() as route, str() as registration_id, str() as event_id, str() as text]:
                self.store.check_binding(bot, route, registration_id)
                self.require_owner(bot)
                return self.store.accept(route, event_id, text, expected_bot=bot, registration_id=registration_id)
            case ['webhook-send', str() as bot, str() as route, str() as registration_id, str() as event_id, str() as text]:
                self.store.check_binding(bot, route, registration_id)
                self.require_owner(bot)
                try:
                    return self.store.accept(route, event_id, text, source='webhook', expected_bot=bot, registration_id=registration_id)
                except EventConflict as error:
                    return {'conflict': str(error)}
            case ['worker-receipt', str() as bot, str() as route, str() as registration_id, str() as item, str() as outcome, str() as text]:
                self.store.check_binding(bot, route, registration_id)
                self.require_owner(bot)
                try:
                    return self.store.accept_worker_receipt(bot, route, registration_id, item, outcome, text)
                except InvalidReceipt as error:
                    return {'invalid': str(error)}
                except EventConflict as error:
                    return {'conflict': str(error)}
            case ['im-receipt', str() as bot, str() as route, str() as registration_id, int() | str() as seq]:
                self.store.check_binding(bot, route, registration_id)
                self.require_owner(bot)
                return self.store.receipt(bot, int(seq), route=route, registration_id=registration_id)
            case _:
                raise ValueError('bad ingress command, or no owner mode')

    def item_request(self, command):
        """The worker and the change of an Item command. It reads the store only; `answer_items` does the waiting.

        The unit alone knows the rules of Items, so a malformed change is refused there and not here.
        """
        match command:
            case ['items', str() as bot]:
                change = None
            case ['item', str() as bot, 'create', str() as key, str() as title]:
                change = {'key': key, 'action': 'create', 'title': title}
            case ['item', str() as bot, 'move', str() as key, str() as item_id, int() | str() as revision, str() as state, *prompt] if (
                    not prompt or len(prompt) == 1 and isinstance(prompt[0], str)):
                if not REVISION.fullmatch(str(revision)):
                    raise ValueError('the revision must be a whole number')
                change = {'key': key, 'action': 'move', 'id': item_id, 'revision': int(revision), 'state': state,
                          **({'prompt': prompt[0]} if prompt else {})}
            case _:
                raise ValueError('expected items <bot>, item <bot> create <key> <title>, or '
                                 'item <bot> move <key> <id> <revision> <state> [<prompt>]')
        worker = self.pumps.get(bot)
        if not worker or self.store.registration_id(bot) != worker.registration_id or self.store.deleting(bot):
            raise UnknownBot
        return worker, change

    def desk_item_request(self, account, command, confirm):
        """The worker, the change and the gate of an Item command from a desk. Like `item_request` it only reads the store.

        A desk names the route and the configuration version that it shows, so a Bot registered again under the same
        name and route is refused. The gate asks everything again: the owner, then the session through `confirm`, and
        last the registration, which is a local read. The worker belongs to one registration, whose ID never returns.
        """
        if (account is not None) != bool(self.owners):
            raise ValueError('the desk and the host run in different modes')
        match command:
            case ['items' | 'item' as name, str() as bot, str() as route, str() as version, *change]:
                worker, change = self.item_request([name, bot, *change])
            case _:
                raise ValueError('a desk Item command must name the Bot, its route and its configuration version')

        def selected():
            found = self.store.selection(bot, route, account)
            if not found or found[0] != worker.registration_id:
                raise UnknownBot
            if found[1] != version:
                raise StaleProfile('the Bot changed since this version')

        def gate():
            if worker.refusal and (refusal := worker.refusal()):
                raise PermissionError(f'owner not verified: {refusal}')
            confirm()
            selected()

        selected()
        return worker, change, gate

    def desk_file_request(self, account, command):
        """The work of a file command from a desk, and a check that its Bot is still the same one.

        The files are read without the command lock. A registration ends only after its directory is gone, and its ID
        never returns, so an answer between two equal checks holds files of this registration only.
        """
        if (account is not None) != bool(self.owners):
            raise ValueError('the desk and the host run in different modes')
        match command:
            case ['files', str() as bot, str() as route]:
                work = unit_files.listing
            case ['file', str() as bot, str() as route, str() as path]:
                def work(root, thread):
                    return unit_files.read(root, thread, path)
            case _:
                raise ValueError('expected files <bot> <route> or file <bot> <route> <path>')
        if not self.store.selection(bot, route, account):
            raise UnknownBot
        if self.cloud:
            return None
        worker = self.pumps.get(bot)
        if not worker:
            raise Unavailable('the Bot is starting')

        def answer():
            found = work(worker.runtime.root, owner_thread(bot))
            selected = self.store.selection(bot, route, account)
            if not selected or selected[0] != worker.registration_id:
                raise UnknownBot
            return found

        return answer

    def answer_items(self, worker, change, gate=None, patience=None):
        """Wait for the pump of one registration, without the command lock. Every wait here has an end."""
        patience = VISIT_WAIT if patience is None else patience
        if worker.refusal and (refusal := worker.refusal()):
            raise PermissionError(f'owner not verified: {refusal}; nothing was sent')
        future = worker.ask_items(change, gate)
        wait([future], patience)
        if future.cancel():
            raise Unsent(f'the Bot had no time for an Item request within {patience} seconds (phase {worker.phase}, '
                         f'snapshot {worker.snapshot}); nothing was sent. Repeat the command later')
        wait([future], VISIT_ANSWER)
        if not future.done():
            raise RuntimeError(f'the unit did not answer in time. {REPEAT}')
        return future.result()

    def require_owner(self, bot):
        if self.owners and (refusal := self.owners.check(self.store.account(bot))):
            raise PermissionError(f'owner not verified: {refusal}')

    def execute(self, command, *args):
        match command, args:
            case 'options', ():
                return self.options()
            case 'register', (bot, route, *profile):
                return self.register(None, bot, route, *profile)
            case 'register-for', (str() as account, bot, route, *profile):
                return self.register(account, bot, route, *profile)
            case 'update', (bot, route, name, instructions, policy, *version) if len(version) < 2:
                self.check_policy(policy)
                if isinstance(policy, Resolved) and policy.registration_id != self.registration_id(bot):
                    raise StaleProfile('the bot was registered again since this request')
                worker = self.pumps.get(bot)
                if not worker:
                    raise ValueError('bot must be stopped')
                with worker.profile:
                    if worker.phase != 'stopped' and not worker.recoverable():
                        raise ValueError('bot must be stopped')
                    self.store.update(bot, route, name, instructions, policy, blocked=worker.recoverable(),
                                      version=version[0] if version else None)
                    worker.runtime.display_name = name.strip()
                    worker.runtime.instructions = instructions.strip()
                    worker.runtime.policy = deepcopy(dict(policy))
                return {'bot': bot, 'route': route}
            case 'confirm-stop', (bot, token):
                worker = self.pumps.get(bot)
                if (not worker or worker.is_alive() or not worker.stop_token or token != worker.stop_token
                        or self.store.deleting(bot)):
                    raise ValueError('no matching unconfirmed idle stop')
                replacement = self.worker(bot, worker.runtime)
                replacement.phase = 'draining'
                replacement.shutdown_run = worker.shutdown_run
                self.pumps[bot] = replacement
                replacement.start()
                return {'confirming_stop': bot}
            case 'cloud-retry', (bot, token):
                worker = self.pumps.get(bot)
                if (not self.cloud or not worker or worker.is_alive() or worker.phase != 'blocked' or worker.stop_token
                        or not worker.provision_token or token != worker.provision_token or self.store.deleting(bot)):
                    raise ValueError('no matching refused cloud provisioning')
                replacement = self.worker(bot, worker.runtime)
                self.pumps[bot] = replacement
                replacement.start()
                return {'retrying_provision': bot}
            case 'retry', (bot, route, token):
                worker = self.pumps.get(bot)
                if not worker or not worker.recoverable() or token != worker.retry_token:
                    raise ValueError('stale retry or stop not confirmed')
                replacement = self.build(worker.registration_id)
                if not replacement:
                    raise ValueError('stale retry: the registration has ended')
                self.store.operator_retry(bot, route)
                self.pumps[bot] = replacement
                replacement.start()
                return {'retrying': bot}
            case 'send', (route, event_id, text):
                return self.store.accept(route, event_id, text)
            case 'handoff', (route, event_id, text, bot, display_name):
                return self.store.accept(route, event_id, text, source='web', target=(bot, display_name))
            case 'web', (route, event_id, text, str() as bot):
                return self.store.accept(route, event_id, text, source='web', expected_bot=bot)
            case 'web', (route, event_id, text):
                return self.store.accept(route, event_id, text, source='web')
            case 'external', (str() as bot, str() as route):
                return self.store.add_external(bot, route)
            case 'externals', (str() as bot,):
                return self.store.externals(bot)
            case 'alarm', (bot, event_id, seconds, text):
                self.store.schedule(bot, event_id, time.time()+int(seconds), text)
                return {'scheduled': event_id}
            case 'cron', (str() as bot, str() as name, str() as expression, str() as text):
                return self.store.add_cron(bot, name, expression, text)
            case 'crons', (str() as bot,):
                return self.store.crons(bot)
            case 'cancel-cron', (str() as bot, str() as name):
                self.store.cancel_cron(bot, name)
                return {'cancelled': name}
            case 'wait', (str() as bot, str() as name, str() as rule, str() as text, *seconds) if len(seconds) < 2:
                pinned = webhook.load(self.root / 'webhook', rule)
                if not pinned or pinned['bot'] != bot or 'item' in pinned:
                    raise ValueError('this Bot has no such webhook rule')
                return self.store.add_wait(bot, name, rule, text, *map(int, seconds), route=pinned['route'],
                                           registration_id=pinned['registration_id'])
            case 'waits', (str() as bot,):
                return self.store.waits(bot)
            case 'cancel-wait', (str() as bot, str() as name):
                self.store.cancel_wait(bot, name)
                return {'cancelled': name}
            case 'delete', (bot, *route) if not route or len(route) == 1 and isinstance(route[0], str):
                self.store.begin_delete(bot, *route)
                worker = self.pumps.get(bot)
                if self.catalog and worker:
                    self.catalog.mcp.revoke(worker.runtime.root)
                if worker and worker.phase == 'blocked':
                    worker.join(1)  # its thread is about to end, and only a new worker retries
                if worker and worker.is_alive():
                    worker.abort()
                elif worker:  # blocked earlier: a new worker resumes the delete
                    del self.pumps[bot]
                    self.tick()
                return {'deleting': bot}
            case 'history', (route, str() as bot):
                return self.store.history(route, bot)
            case 'history', (route,):
                return self.store.history(route)
            case 'personas', (bot,):
                return self.store.personas(bot)
            case 'receipt', (bot, seq):
                return self.store.receipt(bot, int(seq))
            case 'grant', (bot, name, url, *token_file) if len(token_file) < 2:
                self.store.grant(bot, name, *sentinel.target(url, *token_file))
                return {'bot': bot, 'grant': name}
            case 'intents', (bot,):
                return self.store.intents(bot)
            case 'intent', (bot, intent, 'accepted' | 'rejected' as decision):
                self.store.settle(bot, intent, decision, 'settled by the operator', held='unknown')
                return {'bot': bot, 'intent': intent, 'state': decision}
            case 'retired-snapshots', ():
                return self.sweeper.report()
            case 'forget-snapshots', (str() as unit,):
                self.store.forget_retired(unit)
                return {'forgotten': unit}
            case 'status', ():
                rows, epochs = self.store.status()
                return [dict(self.observed(row, pump),
                             **({'snapshot': {'state': pump.snapshot, 'epoch': epochs.get(row['bot'])}}
                                if row['bot'] in epochs or self.snapshots else {}),
                             **({'cloud_boot': pump.runtime.boot_summary()} if self.cloud else {}),
                             **({'cloud_retry_token': pump.provision_token}
                                if self.cloud and not row['deleting'] and pump.provision_token and not pump.is_alive() else {}))
                        for row in rows if (pump := self.pumps.get(row['bot']))]
            case _:
                raise ValueError('expected options, register, register-for, enroll-owner, update, retry, cloud-retry, confirm-stop, personas, send, web, external, externals, alarm, cron, crons, cancel-cron, wait, waits, cancel-wait, items, item, history, '
                                 'receipt, im-binding, im-registrations, im-send, im-receipt, grant, intents, intent, retired-snapshots, forget-snapshots, status or delete; see README, OWNER and SNAPSHOTS')


class Handler(socketserver.StreamRequestHandler):
    def stream(self, account, bot, route, seq, run_id):
        from bot_host.edge.stream_events import follow

        with self.server.commands:
            if self.server.closing:
                raise Unavailable('host stopping')
            worker, client, headers, cookies = self.server.host.as_desk(account, ['stream', bot, route, seq, run_id])
        self.wfile.write(b'{"stream":true}\n')
        try:
            with httpx.Client(base_url=client.base_url, headers=headers, cookies=cookies, trust_env=False, timeout=45) as upstream:
                for frame in follow(upstream, owner_thread(bot), run_id):
                    if (worker.shutdown.is_set() or worker.revoked.is_set() or worker.runtime.client is not client or client.is_closed
                            or not self.server.host.current_turn(bot, route, seq, run_id)):
                        break
                    self.wfile.write(frame)
        except (httpx.HTTPError, OSError, ValueError, RuntimeError, sqlite3.Error):
            return

    def confirm(self):
        """Ask the waiting desk whether its session still holds. No answer in time is a refusal."""
        try:
            self.request.settimeout(CONFIRM_WAIT)
            self.wfile.write(b'{"confirm":true}\n')
            held = json.loads(self.rfile.readline(4096)) == {'confirmed': True}
        except (OSError, ValueError):
            held = False
        if not held:
            raise SessionEnded('the desk did not confirm the session')

    def desk_items(self, account, command):
        """Answer an Item command of a desk with `answer`, or with `failure` and whether the unit may have received it.

        The command lock covers the lookup only. The answer passes the same gate as the request, so a session, an owner
        or a registration that ended in between gets no Item.
        """
        host = self.server.host
        try:
            with self.server.commands:
                if self.server.closing:
                    raise Unsent('host stopping')
                worker, change, gate = host.desk_item_request(account, command, self.confirm)
        except (OSError, RuntimeError, ValueError, sqlite3.Error) as error:
            return item_failure(error, sent=False)
        try:
            answer = host.answer_items(worker, change, gate, DESK_WAIT)
        except (OSError, RuntimeError, ValueError, sqlite3.Error) as error:
            return item_failure(error, sent=not isinstance(error, (Unsent, PermissionError, UnknownBot, StaleProfile)))
        try:
            gate()
        except (OSError, RuntimeError, ValueError, sqlite3.Error) as error:
            return item_failure(error, sent=True)
        return {'answer': answer}

    def desk_files(self, account, command):
        """Answer a file command of a desk with `answer` or `failure`. It neither wakes the Bot nor changes anything."""
        try:
            with self.server.commands:
                if self.server.closing:
                    raise Unavailable('host stopping')
                work = self.server.host.desk_file_request(account, command)
            return {'answer': work()} if work else {'failure': 'unsupported'}
        except (OSError, RuntimeError, ValueError, sqlite3.Error) as error:
            return {'failure': next((code for kind, code in FILE_FAILURES if isinstance(error, kind)), 'unavailable')}

    def run(self, command):
        host = self.server.host
        asks_access = (isinstance(command, list) and len(command) == 3 and command[0] == 'desk' and isinstance(command[2], list)
                       and command[2][:1] in (['access'], ['connect']))
        if asks_access or isinstance(command, list) and command[:1] and command[0] in (
                'enroll-owner', 'im-binding', 'im-registrations', 'im-send', 'im-receipt', 'webhook-send', 'worker-receipt'):
            with self.server.commands:
                if self.server.closing:
                    raise Unavailable('host stopping')
            return host.ingress(command)
        if isinstance(command, list) and command[:1] and command[0] in ('items', 'item'):
            with self.server.commands:
                if self.server.closing:
                    raise Unavailable('host stopping')
                request = host.item_request(command)
            return host.answer_items(*request)
        with self.server.commands:
            if self.server.closing:
                raise Unavailable('host stopping')
            catalog_work = host.prepare(command)
            if not catalog_work:
                return host.dispatch(command)
            creation = (command[1], command[2][1]) if command[0] == 'desk' and command[2][0] == 'create' else None
            if creation:
                self.server.creating[creation] += 1
        try:
            finish = catalog_work()
        except BaseException:
            with self.server.commands:
                self.server.end_creation(creation)
            raise
        with self.server.commands:
            self.server.end_creation(creation)
            if self.server.closing:
                raise Unavailable('host stopping')
            try:
                return finish()
            except (ValueError, Unavailable, sqlite3.IntegrityError) as error:
                if creation in self.server.creating:  # the same creation is on its way and can still store the Bot
                    raise RuntimeError('the same creation is still running') from error
                raise

    def handle(self):
        self.request.settimeout(3)
        command = None
        try:
            command = json.loads(self.rfile.readline(65536))
            match command:
                case ['desk', account, ['stream', bot, route, seq, run_id]]:
                    if not self.server.subscribers.acquire(blocking=False):
                        raise ValueError('too many streams')
                    try:
                        return self.stream(account, bot, route, seq, run_id)
                    finally:
                        self.server.subscribers.release()
                case ['desk', account, ['items' | 'item', *_] as item_command]:
                    result = self.desk_items(account, item_command)
                case ['desk', account, ['files' | 'file', *_] as file_command]:
                    result = self.desk_files(account, file_command)
                case _:
                    result = self.run(command)
        except (*COMMAND_ERRORS, owner.Unverified) as error:
            result = command_failure(error, isinstance(command, list) and command[:1] == ['desk'])
        self.wfile.write(json.dumps(result).encode() + b'\n')


class Server(socketserver.ThreadingMixIn, socketserver.UnixStreamServer):
    daemon_threads = True
    request_queue_size = 128

    def __init__(self, *args, **kwargs):
        self.commands = threading.Lock()
        self.closing = False
        self.subscribers = threading.BoundedSemaphore(16)
        self.creating = Counter()  # creations that wait for the catalog, by account and client ID; needs the command lock
        super().__init__(*args, **kwargs)

    def end_creation(self, creation):
        if not creation:
            return
        self.creating[creation] -= 1
        if not self.creating[creation]:
            del self.creating[creation]

    def server_close(self):
        with self.commands:
            self.closing = True
        super().server_close()

    def service_actions(self):
        with self.commands:
            self.host.tick()


def request_host(path, command):
    with socket.socket(socket.AF_UNIX) as client:
        client.connect(path)
        client.sendall(json.dumps(command).encode() + b'\n')
        return json.loads(client.makefile().readline())


def main():
    os.umask(0o077)
    parser = argparse.ArgumentParser()
    parser.add_argument('--root', type=Path, default=Path('.state'))
    parser.add_argument('--backend', choices=[*BACKENDS, 'kubernetes'], default='process')
    parser.add_argument('--idle', type=float, default=10)
    parser.add_argument('--owner-gateway', help='classic Gateway origin; serve verifies the owner of every Bot there')
    parser.add_argument('--self-enroll', action='store_true', help='serve lets every account of that Gateway enroll itself on the Bots page')
    parser.add_argument('command', nargs='+')
    args = parser.parse_args()
    path = str(args.root / 'control.sock')
    if args.command == ['serve']:
        host = Host(args.root, args.backend, args.idle, owner_gateway=args.owner_gateway, self_enroll=args.self_enroll)
        try:
            Path(path).unlink(missing_ok=True)
            with Server(path, Handler) as server:
                server.host = host
                signal.signal(signal.SIGTERM, signal.default_int_handler)
                server.serve_forever(poll_interval=.1)
        except KeyboardInterrupt:
            pass
        finally:
            Path(path).unlink(missing_ok=True)
            host.close()
    else:
        response = request_host(path, args.command)
        print(json.dumps(response, ensure_ascii=False))
        if isinstance(response, dict) and 'error' in response:
            sys.exit(1)
