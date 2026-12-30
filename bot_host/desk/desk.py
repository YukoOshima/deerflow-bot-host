"""HTTP boundary of a running Bot Host: a trusted single-user loopback UI, or owner mode behind the DeerFlow workspace."""
import argparse
import json
import re
import secrets
import socket
import threading
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path

from bot_host import owner
from bot_host.edge.host import request_host
from bot_host.ledger.control import CLIENT_ID, validate_policy

ROUTES = ('/bots', '/options', '/create', '/update', '/delete', '/history', '/send', '/handoff', '/retry', '/stream', '/items', '/item', '/files', '/file')
REFUSALS = {'denied': 403, 'stale': 412, 'full': 422, 'unavailable': 503, 'unknown': 504}
FILE_FAILURES = {'invalid': 400, 'missing': 404, 'unknown_bot': 409, 'large': 413, 'unsupported': 501, 'unavailable': 503}
ITEM_DEADLINE = 120
ITEM_ANSWER = 1024 * 1024
ITEM_FIELDS = {'id': str, 'title': str, 'state': str, 'prompt': (str, type(None)), 'revision': int,
               'created_at': (int, float), 'updated_at': (int, float)}
ITEM_REQUESTS = {('/items', None): (), ('/item', 'create'): ('key', 'title'), ('/item', 'move'): ('key', 'id', 'revision', 'state')}
ITEM_FAILURES = {'invalid': 400, 'owner': 403, 'unknown_bot': 409, 'stale_selection': 412, 'unavailable': 503, 'no_answer': 504}


def item_command(path, data):
    """The host command of an Item request. Only the exact fields of the API pass; the unit checks what they say."""
    action = data.get('action')
    if action is not None and not isinstance(action, str) or (path, action) not in ITEM_REQUESTS:
        raise ValueError('unknown action')
    fields = ['bot', 'route', 'config_version', *(['action'] if action else []), *ITEM_REQUESTS[path, action]]
    if action == 'move' and 'prompt' in data:
        fields.append('prompt')
    if data.keys() != set(fields):
        raise ValueError('unexpected fields')
    for name in fields:
        if name == 'revision':
            if type(data[name]) is not int or not 0 < data[name] < 10**18:
                raise ValueError('bad revision')
        elif not isinstance(data[name], str):
            raise ValueError('bad field')
        else:
            data[name].encode()
    return [path[1:], *(data[name] for name in fields)]


def shown_item(value):
    """The public fields of one Item. The unit wrote it, so anything else in it stays here."""
    if not isinstance(value, dict) or not all(name in value and not isinstance(value[name], bool) and isinstance(value[name], kind)
                                             for name, kind in ITEM_FIELDS.items()):
        raise ValueError('not an Item')
    return {name: value[name] for name in ITEM_FIELDS}


def profile(data):
    name = data['display_name'].strip()
    instructions = data.get('instructions', '').strip()
    if not name or len(name) > 64 or len(instructions) > 1500:
        raise ValueError('invalid profile')
    if 'policy' not in data:
        return [name, instructions]
    policy = data['policy']
    validate_policy(policy)
    return [name, instructions, policy]


def workspace_origin(value):
    match = re.fullmatch(r'http://(?:localhost|127.0.0.1):([1-9][0-9]{0,4})', value)
    if not match or int(match[1]) > 65535:
        raise argparse.ArgumentTypeError('expected http://localhost:PORT or http://127.0.0.1:PORT')
    return value


class Server(ThreadingHTTPServer):
    request_queue_size = 128
    connecting = threading.Lock()


class Desk(BaseHTTPRequestHandler):
    timeout = 5
    cors_origin = None
    account = None

    def allow_api(self):
        if self.headers.get_all('Host') != [self.server.address]:
            return False
        if self.headers.get_all('X-Forwarded-Host') or self.headers.get_all('X-Forwarded-For'):
            return False
        origins = self.headers.get_all('Origin')
        if origins == ['http://' + self.server.address]:
            return True
        if self.server.workspace_origin and origins == [self.server.workspace_origin]:
            self.cors_origin = self.server.workspace_origin
            return True
        return False

    def session(self):
        """The session cookie of a request that the workspace itself sent, or None."""
        if (self.headers.get_all('Host') != [self.server.address]
                or self.headers.get_all('Origin') != [self.server.workspace_origin]
                or len(self.headers.get_all('Cookie') or ()) != 1):
            return None
        cookies = [pair.strip().partition('=')[::2] for pair in self.headers['Cookie'].split(';')]
        credentials = [pair for pair in cookies if pair[0] in ('access_token', 'csrf_token')]
        named = dict(credentials)
        if len(credentials) != 2 or not owner.same_token(named.get('csrf_token', ''), self.headers.get('X-CSRF-Token', '')):
            return None
        return named.get('access_token')

    def allow_owner(self):
        """Verify the session on the classic Gateway. The viewer in the path only detects a page of another account."""
        match = re.fullmatch('/([0-9a-f-]{36})(/[a-z]+)', self.path)
        cookie = self.session()
        if not match or not cookie:
            self.send_error(403)
            return False
        viewer, self.path = match.groups()
        self.cookie = cookie
        try:
            account = self.server.gateway.session(cookie)
        except owner.Unverified as error:
            self.send_error(401 if error.denied else 503)
            return False
        if account != viewer:
            self.send_error(403)
            return False
        self.account = account
        return True

    def connect(self):
        """Let the host keep a token of the signed-in user. A token that the host did not take is revoked again."""
        host = lambda *command: request_host(self.server.control, self.ask(list(command)))
        browser = self.cookie, self.headers['X-CSRF-Token']
        with self.server.connecting:
            found = host('access')
            if found.get('state') != 'needed':
                return found
            try:
                token_id, token = self.server.gateway.create_token(*browser)
            except owner.Unverified as error:
                return {'error': str(error), **({'denied': True} if error.denied else {'unavailable': True})}
            answer = {'error': 'no answer', 'unknown': True}
            try:
                answer = host('connect', token)
            except (OSError, ValueError):
                try:
                    if host('access') == {'state': 'ready'}:
                        answer = {'state': 'ready'}
                except (OSError, ValueError):
                    pass
            finally:
                if answer.get('state') != 'ready' and not self.server.gateway.revoke_token(*browser, token_id):
                    print(f'connect: token {token_id} may still be valid; its user can revoke it', flush=True)
            return answer

    def session_refusal(self):
        try:
            return None if self.server.gateway.session(self.cookie) == self.account else 'another account'
        except owner.Unverified as error:
            return str(error)

    def session_status(self):
        """None while the session of this request holds, else the HTTP status of its refusal."""
        if not self.account:
            return None
        try:
            return None if self.server.gateway.session(self.cookie) == self.account else 403
        except owner.Unverified as error:
            return 401 if error.denied else 503

    @staticmethod
    def new_route():
        return 'desk-' + secrets.token_hex(16)

    def ask(self, command):
        return ['desk', self.account, command]

    def ask_items(self, command):
        """The answer of the host to an Item command, and the status of a session that ended meanwhile.

        The host asks for the session again right before it sends the request and before it gives the answer away.
        After the command left this process, a broken connection can hide a stored change.
        """
        refusal, sent = None, False
        try:
            with socket.socket(socket.AF_UNIX) as client:
                client.settimeout(ITEM_DEADLINE)
                client.connect(self.server.control)
                sent = True
                client.sendall(json.dumps(self.ask(command)).encode() + b'\n')
                with client.makefile('rb') as source:
                    while (answer := json.loads(source.readline(ITEM_ANSWER))) == {'confirm': True}:
                        refusal = self.session_status()
                        client.sendall(json.dumps({'confirmed': refusal is None}).encode() + b'\n')
            if not isinstance(answer, dict):
                raise TypeError('not an answer')
        except (OSError, TypeError, ValueError, RecursionError):
            answer = {'failure': 'no_answer' if sent else 'unavailable', 'sent': sent}
        return answer, refusal

    def item_answer(self, data):
        """The HTTP status and body of an Item request. `outcome` says whether this request can have changed an Item."""
        try:
            command = item_command(self.path, data)
        except ValueError:
            return 400, {'error': 'invalid', 'outcome': 'unchanged'}
        answer, refusal = self.ask_items(command)
        listing = self.path == '/items'
        if 'answer' in answer:
            found = answer['answer']
            if isinstance(found, dict) and found.keys() == {'error', 'status'}:
                if found['status'] in (409, 422) or found['status'] == 404 and data.get('action') == 'move':
                    return found['status'], {'error': 'refused', 'outcome': 'unchanged', 'message': found['error']}
                return 503, {'error': 'unavailable', 'outcome': 'unchanged'}
            try:
                return 200, {'items': [shown_item(item) for item in found]} if listing else {'item': shown_item(found)}
            except (TypeError, ValueError):
                answer = {'failure': 'no_answer', 'sent': True}
        failure = answer.get('failure')
        outcome = 'unchanged' if listing or answer.get('sent') is False else 'unknown'
        if failure == 'session':
            return refusal or 503, {'error': 'session', 'outcome': outcome}
        if failure not in ITEM_FAILURES:
            failure = 'no_answer'
        return ITEM_FAILURES[failure], {'error': failure, 'outcome': outcome}

    def end_headers(self):
        if self.cors_origin:
            self.send_header('Access-Control-Allow-Origin', self.cors_origin)
            self.send_header('Vary', 'Origin')
        super().end_headers()

    def do_OPTIONS(self):
        if (self.server.gateway or self.path not in ROUTES or not self.allow_api()
                or self.headers['Access-Control-Request-Method'] != 'POST'
                or self.headers.get('Access-Control-Request-Headers', '').lower() != 'content-type'):
            return self.send_error(403)
        self.send_response(204)
        self.send_header('Access-Control-Allow-Methods', 'POST')
        self.send_header('Access-Control-Allow-Headers', 'Content-Type')
        self.end_headers()

    def respond(self, body, content_type, status=None):
        self.send_response(status or (202 if self.path in ('/send', '/handoff') else 200))
        self.send_header('Content-Type', content_type + '; charset=utf-8')
        self.send_header('Cache-Control', 'no-store')
        self.send_header('X-Frame-Options', 'DENY')
        self.send_header('X-Content-Type-Options', 'nosniff')
        self.end_headers()
        self.wfile.write(body)

    def do_GET(self):
        if self.server.gateway or self.path != '/' or self.headers.get_all('Host') != [self.server.address]:
            return self.send_error(404)
        self.respond(Path(__file__).with_name('desk.html').read_bytes(), 'text/html')

    def stream(self, data):
        if (data.keys() != {'bot', 'route', 'seq', 'run_id'} or type(data['seq']) is not int or data['seq'] <= 0
                or not all(isinstance(data[key], str) and data[key] for key in ('bot', 'route', 'run_id'))):
            return self.send_error(400)
        command = ['stream', data['bot'], data['route'], data['seq'], data['run_id']]
        with socket.socket(socket.AF_UNIX) as client:
            client.settimeout(5)
            client.connect(self.server.control)
            client.sendall(json.dumps(self.ask(command)).encode() + b'\n')
            with client.makefile('rb') as source:
                if json.loads(source.readline(4096)) != {'stream': True}:
                    return self.send_error(409)
                client.settimeout(50)
                self.send_response(200)
                self.send_header('Content-Type', 'text/event-stream; charset=utf-8')
                self.send_header('Cache-Control', 'no-store, no-transform')
                self.send_header('Connection', 'close')
                self.end_headers()
                watch = owner.Watch(self.session_refusal, lambda refusal: self.cut(client)) if self.account else None
                if watch:
                    watch.start()
                try:
                    while chunk := source.read1(16384):
                        self.wfile.write(chunk)
                except OSError:
                    return
                finally:
                    if watch:
                        watch.ended.set()

    def cut(self, client):
        """End a stream whose session ended. The shutdown wakes a read that waits for the next frame."""
        for connection in (client, self.connection):
            try:
                connection.shutdown(socket.SHUT_RDWR)
            except OSError:
                pass

    def do_POST(self):
        if self.headers.get_content_type() != 'application/json':
            return self.send_error(403)
        if self.server.gateway:
            if not self.allow_owner():
                return
        elif not self.allow_api():
            return self.send_error(403)
        try:
            size = int(self.headers['Content-Length'] or '0')
            limit = 32768 if self.path in ('/create', '/update') else 8192
            if not 0 < size <= limit:
                return self.send_error(413)
            data = json.loads(self.rfile.read(size))
            if self.path == '/stream' and isinstance(data, dict):
                return self.stream(data)
            if self.path in ('/items', '/item') and isinstance(data, dict):
                status, answer = self.item_answer(data)
                try:
                    return self.respond(json.dumps(answer).encode(), 'application/json', status)
                except OSError:
                    return
            if not isinstance(data, dict) or not all(isinstance(value, str) for key, value in data.items() if key != 'policy'):
                return self.send_error(400)
            if 'policy' in data and self.path not in ('/create', '/update'):
                return self.send_error(400)
            match self.path:
                case '/bots':
                    command = ['status']
                case '/options' | '/access' | '/connect':
                    if data or self.path != '/options' and not self.account:
                        return self.send_error(400 if data else 404)
                    command = [self.path[1:]]
                case '/create':
                    if 'id' in data:
                        if data.keys() - {'id', 'display_name', 'instructions', 'policy'} or not CLIENT_ID.fullmatch(data['id']):
                            return self.send_error(400)
                        command = ['create', data['id'], *profile(data)]
                    elif data.keys() == {'name'}:
                        command = ['register', data['name'], self.new_route()]
                    elif data.keys() <= {'display_name', 'instructions', 'policy'}:
                        command = ['register', 'bot-' + secrets.token_hex(16), self.new_route(), *profile(data)]
                    else:
                        return self.send_error(400)
                case '/update' | '/delete':
                    fields = {'bot', 'route'}
                    if self.path == '/update':
                        fields.update(('display_name', 'instructions', 'policy', 'config_version'))
                    if data.keys() != fields or not data['bot'] or not data['route']:
                        return self.send_error(400)
                    command = [self.path[1:], data['bot'], data['route']]
                    if self.path == '/update':
                        command.extend((*profile(data), data['config_version']))
                case '/history':
                    command = ['history', data['route']]
                case '/retry':
                    command = ['retry', data['bot'], data['route'], data['retry_token']]
                case '/files' | '/file':
                    fields = ('bot', 'route') if self.path == '/files' else ('bot', 'route', 'path')
                    if data.keys() != set(fields):
                        return self.send_error(400)
                    command = [self.path[1:], *(data[name] for name in fields)]
                case '/handoff':
                    command = ['handoff', data['route'], data['id'], data['text'], data['bot'], data['display_name']]
                case '/send':
                    command = ['web', data['route'], data['id'], data['text']]
                case _:
                    return self.send_error(404)
            if self.path in ('/history', '/send') and 'bot' in data:
                command.append(data['bot'])
        except (KeyError, ValueError):
            return self.send_error(400)
        except OSError:
            return self.send_error(503)
        try:
            result = self.connect() if command == ['connect'] else request_host(self.server.control, self.ask(command))
        except (FileNotFoundError, ConnectionRefusedError):
            return self.send_error(503)
        except (OSError, ValueError):  # the host ended before its answer, and the command may have run
            return self.send_error(504)
        if isinstance(result, dict) and 'error' in result:
            return self.send_error(next((status for mark, status in REFUSALS.items() if result.get(mark)), 409))
        if self.path in ('/files', '/file'):
            if 'answer' not in result:
                return self.send_error(FILE_FAILURES.get(result.get('failure'), 503))
            result = result['answer']
        if self.path == '/bots':
            catalog = []
            for row in result:
                if row['phase'] == 'deleted':
                    continue
                deleting = bool(row['deleting']) or row['phase'] == 'deleting'
                if deleting and not self.cors_origin and not self.account:
                    continue
                details = {} if deleting else row
                catalog.append({'bot': row['bot'], 'route': row['route'], 'phase': row['phase'], 'deleting': deleting,
                                **({'held': True} if details.get('held') else {}),
                                **({'config_version': details['config_version']} if details.get('config_version') else {}),
                                **({'editable_blocked': True, 'retry_token': details['retry_token']}
                                   if details.get('editable_blocked') else {}),
                                'policy': details.get('policy'), 'display_name': details.get('display_name', ''),
                                'instructions': details.get('instructions', '')})
            result = catalog
        self.respond(json.dumps(result).encode(), 'application/json')


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument('--root', type=Path, default=Path('.state'))
    parser.add_argument('--port', type=int, default=8787)
    parser.add_argument('--workspace-origin')
    parser.add_argument('--owner-gateway', help='classic Gateway origin; every request needs a DeerFlow session')
    args = parser.parse_args()
    try:
        gateway = owner.Gateway(args.owner_gateway) if args.owner_gateway is not None else None
        if gateway:
            owner.origin(args.workspace_origin or '')
        elif args.workspace_origin is not None:
            workspace_origin(args.workspace_origin)
    except (ValueError, argparse.ArgumentTypeError) as error:
        parser.error(str(error))
    with Server(('127.0.0.1', args.port), Desk) as server:
        server.control = str(args.root / 'control.sock')
        server.address = f'127.0.0.1:{server.server_port}'
        server.workspace_origin = args.workspace_origin
        server.gateway = gateway
        print('http://' + server.address, flush=True)
        try:
            server.serve_forever()
        except KeyboardInterrupt:
            pass
