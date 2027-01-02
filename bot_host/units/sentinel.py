"""Host-side broker for external writes. A unit proposes a write; the host holds the token of the target and sends it.

One request per write, without retries. A write whose outcome is not known fences its resource until an operator
settles it, so nothing is sent twice by guessing.
"""
import json
import re
import secrets
import sqlite3
import threading
import time
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from urllib.parse import urlsplit

import httpx

from bot_host.units.model_proxy import Unit

LIMIT = 64 * 1024
RESOURCE = re.compile(r'[a-z][a-z0-9-]{0,39}(/[\w.:-]{1,100})?')  # <grant>[/<key>]; the whole text is the fence
LOCAL = ('127.0.0.1', 'localhost')


def target(url, token_file=None):
    """Settings of a grant, checked. The token stays in its file, outside control.db."""
    parts = urlsplit(url)
    if parts.scheme != 'https' and not (parts.scheme == 'http' and parts.hostname in LOCAL):
        raise ValueError('a grant needs an https URL')
    if parts.username or parts.password:
        raise ValueError('put the credential in a token file, not in the URL')
    if token_file is not None and not token_file.startswith('/'):
        raise ValueError('the token file needs an absolute path')
    return url, token_file


def send_once(row, resource, content):
    """One request. Returns accepted with the provider's ID, rejected when nothing was written, else unknown."""
    headers = {'Idempotency-Key': row['intent']}
    if row['token_file']:
        try:
            with open(row['token_file']) as file:
                headers['Authorization'] = 'Bearer ' + file.read().strip()
        except (OSError, ValueError) as error:
            return 'rejected', f'not sent: token file: {type(error).__name__}'
    local = urlsplit(row['url']).hostname in LOCAL
    try:
        with httpx.Client(timeout=httpx.Timeout(15, connect=5), trust_env=not local, follow_redirects=False) as client:
            response = client.post(row['url'], headers=headers, json={'intent': row['intent'], 'resource': resource, 'content': content})
    except (httpx.ConnectError, httpx.ConnectTimeout, httpx.UnsupportedProtocol, httpx.InvalidURL) as error:
        return 'rejected', f'not sent: {type(error).__name__}'
    except httpx.HTTPError as error:
        return 'unknown', type(error).__name__
    # A response body can quote the token or account details. Only an ID leaves the host.
    if response.is_success:
        try:
            provider_id = str(response.json()['id'])[:200]
        except (ValueError, KeyError, TypeError):
            provider_id = f'HTTP {response.status_code}'
        return 'accepted', provider_id
    if 400 <= response.status_code < 500:
        return 'rejected', f'HTTP {response.status_code}'
    return 'unknown', f'HTTP {response.status_code}'


class Handler(BaseHTTPRequestHandler):
    protocol_version = 'HTTP/1.1'
    timeout = 10  # for each read from and write to the unit

    def log_message(self, *args):
        pass

    def reply(self, status, body):
        data = json.dumps(body).encode()
        self.close_connection = True
        self.send_response(status)
        self.send_header('Content-Type', 'application/json')
        self.send_header('Content-Length', str(len(data)))
        self.send_header('Connection', 'close')
        self.end_headers()
        self.wfile.write(data)

    def refuse(self, status, detail):
        self.reply(status, {'status': 'rejected', 'detail': detail})

    def do_GET(self):
        self.refuse(404, 'not found')

    def do_POST(self):
        service = self.server.service
        scheme, _, key = self.headers.get('Authorization', '').partition(' ')
        unit = service.unit(key) if scheme == 'Bearer' else None
        if unit is None:
            return self.refuse(401, 'unknown unit key')
        if self.path != '/v1/writes':
            return self.refuse(404, 'not found')
        if not unit.enter(self.connection):
            return self.refuse(429, 'too many requests in progress')
        try:
            self.write(service, unit)
        except OSError:
            self.close_connection = True  # the unit stopped sending or reading; the outcome is in control.db
        finally:
            unit.leave(self.connection)

    def write(self, service, unit):
        try:
            length = int(self.headers.get('Content-Length', ''))
            if not 0 < length <= LIMIT:
                return self.refuse(413, 'unsupported request size')
            body = self.rfile.read(length)
            if len(body) != length:  # the unit ended or was stopped in the request; a shorter body can still be JSON
                return self.refuse(400, 'incomplete request')
            request = json.loads(body)
            resource, content = request['resource'], request['content']
            if not (isinstance(resource, str) and RESOURCE.fullmatch(resource) and isinstance(content, str) and content.strip()):
                raise ValueError
        except (KeyError, RecursionError, TypeError, ValueError):
            return self.refuse(400, 'expected resource <grant>[/<key>] and content')
        self.reply(200, service.propose(unit.root.name, unit.boot, resource, content))


class Sentinel:
    def __init__(self, store):
        self.store, self.units, self.lock = store, {}, threading.Lock()
        self._dispatches, self._dispatch_lock = set(), threading.Lock()
        self.transport = send_once
        self.server = ThreadingHTTPServer(('127.0.0.1', 0), Handler)
        self.server.daemon_threads = True
        self.server.service = self
        self.port = self.server.server_port
        threading.Thread(target=self.server.serve_forever, name='sentinel', daemon=True).start()

    def propose(self, bot, boot, resource, content):
        """Check, lock and send. Every outcome is a status for the unit, never an exception."""
        try:
            verdict, row = self.store.prepare(bot, boot, resource, content)
            if verdict == 'send':
                verdict, detail = self.transport(row, resource, content)
                self.store.settle(bot, row['intent'], verdict, detail)
                row = {'intent': row['intent'], 'detail': detail}
        except Exception as error:  # noqa: BLE001 - a row left in `sending` keeps the resource fenced
            print(f'sentinel: {bot}: {type(error).__name__}: {error}', flush=True)
            return {'status': 'unknown', 'detail': 'the host could not record the outcome'}
        return {'status': verdict, **row}

    def dispatch_approved(self, bot, claimed):
        """Execute an approved outbound write off the Host command lock and settle its outcome."""
        try:
            if claimed.get('kind') == 'connector':
                from bot_host.units.connector_proxy import send_connector_write
                verdict, detail = send_connector_write(claimed)
            else:
                verdict, detail = self.transport(claimed, claimed['resource'], claimed['content'])
            self.store.settle(bot, claimed['intent'], verdict, detail, held='sending',
                              decided_by=claimed.get('decided_by'))
        except Exception as error:  # noqa: BLE001 - a row left in `sending` keeps the resource fenced
            print(f'sentinel: {bot}: approved write {claimed["intent"]}: {type(error).__name__}: {error}', flush=True)
        finally:
            current = threading.current_thread()
            with self._dispatch_lock:
                self._dispatches.discard(current)

    def approve(self, bot, intent, *, decided_by='operator'):
        """Claim a pending_approval intent atomically and dispatch its HTTP call asynchronously."""
        claimed = self.store.claim_approval(bot, intent, decided_by=decided_by)
        claimed['decided_by'] = decided_by
        thread = threading.Thread(
            target=self.dispatch_approved,
            args=(bot, claimed),
            name=f'sentinel-approve-{bot}-{intent}',
            daemon=True,
        )
        with self._dispatch_lock:
            self._dispatches.add(thread)
        thread.start()
        return {'bot': bot, 'intent': intent, 'state': 'sending',
                'resource': claimed['resource'], 'decided_by': decided_by}

    def unit(self, key):
        with self.lock:
            return next((unit for known, unit in self.units.items() if secrets.compare_digest(known.encode(), key.encode())), None)

    def current_boot(self, root):
        with self.lock:
            return next((unit.boot for unit in self.units.values() if unit.root == root), None)

    def admit(self, root):
        """A key for the unit that starts now. It stands for the boot ID that control.db holds for the Bot."""
        self.revoke(root)
        unit = Unit(root)
        unit.boot = self.store.begin_boot(root.name)
        if unit.boot is None:
            raise ValueError('unknown bot')
        key = secrets.token_hex(32)
        with self.lock:
            self.units[key] = unit
        return key

    def revoke(self, root):
        """End the key of a unit and its boot ID. A request that already passed the key check is refused in prepare."""
        with self.lock:
            ended = [unit for unit in self.units.values() if unit.root == root]
            self.units = {known: unit for known, unit in self.units.items() if unit.root != root}
        try:
            self.store.end_boot(root.name)  # before the connections end, so a request that they wake finds no boot
        except sqlite3.Error as error:  # the stop of a unit goes on; its key is gone already
            print(f'sentinel: {root.name}: boot not ended: {error}', flush=True)
        for unit in ended:
            unit.end()

    def close(self):
        self.server.shutdown()
        deadline = time.monotonic() + 5.0
        with self._dispatch_lock:
            pending = list(self._dispatches)
        for thread in pending:
            thread.join(max(0.0, deadline - time.monotonic()))
        self.server.server_close()
