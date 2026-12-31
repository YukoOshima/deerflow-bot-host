"""The private socket of the host. It owns the command lock, and decides which command runs with it, without it or in two halves."""
import json
import socket
import socketserver
import sqlite3
import threading
from collections import Counter

import httpx

from bot_host import owner
from bot_host.edge.failures import (
    COMMAND_ERRORS,
    SessionEnded,
    Unavailable,
    UnknownBot,
    Unsent,
    command_failure,
    file_failure,
    item_failure,
)
from bot_host.ledger.control import StaleProfile, owner_thread

DESK_WAIT = 20
CONFIRM_WAIT = 10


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
            return file_failure(error)

    def run(self, command):
        host = self.server.host
        if host.is_ingress(command):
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
