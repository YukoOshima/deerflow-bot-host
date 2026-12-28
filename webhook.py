"""Hand signed webhook requests and Worker receipts on this machine to Bots of a running Host. Listens on loopback only. See WEBHOOK.md."""
import argparse
import contextlib
import hashlib
import hmac
import json
import os
import re
import secrets
import signal
import socket
import sys
import threading
import time
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path

from im_core import MAX_COMMAND, HostError, ask, read_secret, registration_of

FRESH_SECONDS = 300
REQUEST_SECONDS = 10
MAX_BODY = 60_000
MAX_REQUESTS = 16
MIN_SECRET = 32
RULE = ITEM = re.compile('[0-9a-f]{32}')
ENDPOINT = re.compile('/webhooks/([0-9a-f]{32})')
EVENT_ID = re.compile('[A-Za-z0-9._:-]{1,128}')
UNUSABLE = (OSError, ValueError, KeyError, TypeError)


class Refused(Exception):
    def __init__(self, status, reason):
        super().__init__(reason)
        self.status = status


def say(message):
    print('webhook: ' + message, flush=True)


def signing_secret(path):
    secret = read_secret(path)
    if len(secret) < MIN_SECRET:
        raise ValueError(f'a signing secret needs at least {MIN_SECRET} characters')
    return secret


def signature(secret, rule, timestamp, body):
    signed = b'\n'.join([b'v1', rule.encode(), timestamp.encode(), body])
    return 'sha256=' + hmac.new(secret.encode(), signed, hashlib.sha256).hexdigest()


def rule_file(folder, rule):
    if not RULE.fullmatch(rule):
        raise ValueError('a rule is 32 hexadecimal digits')
    return folder / f'{rule}.json'


def load(folder, rule):
    """The pinned values of a rule, or None. Nothing here asks the Host for a newer registration."""
    try:
        values = json.loads(rule_file(folder, rule).read_text())
    except FileNotFoundError:
        return None
    if (not isinstance(values, dict) or values.keys() - {'item'} != {'bot', 'route', 'registration_id', 'secret_file'}
            or not all(isinstance(value, str) and value for value in values.values())):
        raise ValueError('malformed rule')
    return values


def bind(root, bot, route, secret_file, item=None):
    """Create a rule for the registration that has these names now. Its random ID is never used again.

    With an Item it is the rule of a Worker: it takes the receipt for this Item and no events.
    """
    if item is not None and not ITEM.fullmatch(item):
        raise ValueError('an Item id is 32 hexadecimal digits')
    if Path(secret_file).resolve().is_relative_to(root.resolve()):
        raise ValueError('keep the secret file outside the state directory, which holds the units and is backed up')
    signing_secret(secret_file)
    binding = ask(root / 'control.sock', ['im-binding', bot, route])
    if binding.get('external'):
        raise ValueError('an external conversation takes no webhook: bind the route of the owner')
    values = {'bot': bot, 'route': route, 'secret_file': secret_file, 'registration_id': registration_of(binding), **({'item': item} if item else {})}
    folder, rule = root / 'webhook', secrets.token_hex(16)
    folder.mkdir(exist_ok=True, mode=0o700)
    partial = folder / f'{rule}.partial'
    with os.fdopen(os.open(partial, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600), 'w') as output:
        json.dump(values, output)
        output.flush()
        os.fsync(output.fileno())
    partial.replace(rule_file(folder, rule))
    return {'rule': rule, 'path': f'/webhooks/{rule}'}


def registration_state(control, registration_id):
    try:
        return ask(control, ['im-registrations', registration_id], timeout=5)['registrations'][registration_id]
    except (*UNUSABLE, HostError):
        return 'not known: no usable answer of the Host'


def describe(root):
    result = []
    for path in sorted((root / 'webhook').glob('*.json')):
        try:
            values = load(path.parent, path.stem)
        except UNUSABLE as error:
            result.append({'rule': path.stem, 'problem': type(error).__name__})
            continue
        if values:
            state = registration_state(root / 'control.sock', values.pop('registration_id'))
            result.append({'rule': path.stem, **values, 'registration': state})
    return result


def message(body):
    """The event ID and the text of a verified body."""
    try:
        event = json.loads(body.decode())
        if event.keys() != {'id', 'text'} or not EVENT_ID.fullmatch(event['id']) or not event['text'].strip():
            raise ValueError
        event['text'].encode()
    except (ValueError, AttributeError, TypeError, RecursionError):
        raise Refused(400, 'expected a JSON object with a valid id and text') from None
    return event['id'], event['text']


def once(pairs):
    """A JSON object that names each field once. Of two outcomes, the later one must not win silently."""
    if len(dict(pairs)) != len(pairs):
        raise ValueError('a field appears twice')
    return dict(pairs)


def receipt(body, item):
    """The Item, the outcome and the text of a verified body for the rule of this Item. The Host checks the values."""
    try:
        values = json.loads(body.decode(), object_pairs_hook=once)
        if values.keys() != {'item', 'outcome', 'text'} or not all(isinstance(value, str) for value in values.values()):
            raise ValueError
    except (ValueError, AttributeError, RecursionError):
        raise Refused(400, 'expected a JSON object with an item, an outcome and a text') from None
    if values['item'] != item:
        raise Refused(400, 'this rule belongs to another Item')
    return item, values['outcome'], values['text']


class Endpoint(BaseHTTPRequestHandler):
    timeout = 5

    def setup(self):
        super().setup()
        self.deadline = threading.Timer(REQUEST_SECONDS, self.expire)
        self.deadline.daemon = True
        self.deadline.start()

    def expire(self):
        """End a request that trickles in. The answer can still leave."""
        with contextlib.suppress(OSError):
            self.connection.shutdown(socket.SHUT_RD)

    def finish(self):
        self.deadline.cancel()
        super().finish()

    def log_message(self, *arguments):
        """The library would log the request line, which anybody can fill."""

    def single(self, name):
        values = self.headers.get_all(name) or []
        return values[0] if len(values) == 1 else ''

    def read_body(self):
        length = self.single('Content-Length')
        if 'Transfer-Encoding' in self.headers or not re.fullmatch('[1-9][0-9]{0,8}', length):
            raise Refused(411, 'one Content-Length is required')
        if int(length) > MAX_BODY:
            raise Refused(413, 'the body is too large')
        body = self.rfile.read(int(length))
        if len(body) != int(length):
            raise Refused(400, 'the body is incomplete')
        return body

    def verified(self, rule, body):
        """The pinned rule of a request that its secret signed for exactly this endpoint, now and with this body."""
        try:
            values = load(self.server.folder, rule)
            secret = signing_secret(values['secret_file']) if values else None
        except UNUSABLE as error:
            say(f'rule {rule} is not usable: {type(error).__name__}')
            raise Refused(503, 'try again later') from None
        timestamp, offered = self.single('X-Webhook-Timestamp'), self.single('X-Webhook-Signature')
        if (not secret or not re.fullmatch('[0-9]{10}', timestamp) or abs(time.time() - int(timestamp)) > FRESH_SECONDS
                or not hmac.compare_digest(signature(secret, rule, timestamp, body).encode(), offered.encode())):
            raise Refused(401, 'not authorized')
        return values

    def deliver(self, rule, values, body):
        """The sequence number that the Host committed. Without one there is no ACK. The rule decides what the body must be."""
        control, bot, pinned = self.server.control, values['bot'], values['registration_id']
        if 'item' in values:
            command = ['worker-receipt', bot, values['route'], pinned, *receipt(body, values['item'])]
            used = 'this Item already has another receipt'
        else:
            event_id, text = message(body)
            command = ['webhook-send', bot, values['route'], pinned, f'{rule}:{event_id}', text]
            used = 'this id was used with another text'
        if len(json.dumps(command)) > MAX_COMMAND:
            raise Refused(413, 'the text is too large')
        try:
            answer = ask(control, command)
        except HostError:
            if registration_state(control, pinned) == 'deleted':
                raise Refused(410, 'the Bot was deleted') from None
            raise Refused(503, 'try again later') from None
        except UNUSABLE:
            raise Refused(503, 'try again later') from None
        if answer.keys() == {'bot', 'seq'} and answer['bot'] == bot and type(answer['seq']) is int and answer['seq'] > 0:
            return answer['seq']
        if answer.keys() == {'conflict'} and isinstance(answer['conflict'], str):
            raise Refused(409, used)
        if answer.keys() == {'invalid'} and isinstance(answer['invalid'], str):
            raise Refused(400, answer['invalid'])
        raise Refused(503, 'try again later')

    def do_POST(self):
        label = 'unknown path'
        try:
            endpoint = ENDPOINT.fullmatch(self.path)
            if not endpoint:
                raise Refused(404, 'not found')
            rule = endpoint[1]
            body = self.read_body()
            label = 'unverified request'
            values = self.verified(rule, body)
            label = 'rule ' + rule
            status, answer = 202, {'seq': self.deliver(rule, values, body)}
        except Refused as refusal:
            status, answer = refusal.status, {'error': str(refusal)}
        say(f'{label}: {status}')
        content = json.dumps(answer).encode()
        self.send_response(status)
        self.send_header('Content-Type', 'application/json')
        self.send_header('Content-Length', str(len(content)))
        self.end_headers()
        self.wfile.write(content)


class Server(ThreadingHTTPServer):
    def __init__(self, root, port):
        self.folder, self.control = root / 'webhook', root / 'control.sock'
        self.places = threading.BoundedSemaphore(MAX_REQUESTS)
        super().__init__(('127.0.0.1', port), Endpoint)

    def process_request_thread(self, request, client_address):
        if not self.places.acquire(blocking=False):
            return self.shutdown_request(request)
        try:
            super().process_request_thread(request, client_address)
        finally:
            self.places.release()

    def handle_error(self, request, client_address):
        say(f'a request ended early: {type(sys.exception()).__name__}')


def serve(root, port):
    with Server(root, port) as server:
        signal.signal(signal.SIGTERM, signal.default_int_handler)
        say(f'listening on http://127.0.0.1:{server.server_port}')
        with contextlib.suppress(KeyboardInterrupt):
            server.serve_forever()


def main(arguments=None):
    os.umask(0o077)
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--root', type=Path, default=Path('.state'), help='state directory of the Host')
    commands = parser.add_subparsers(dest='command', required=True)
    commands.add_parser('serve').add_argument('--port', type=int, default=8788)
    binding = commands.add_parser('bind')
    binding.add_argument('bot')
    binding.add_argument('route')
    binding.add_argument('--secret-file', required=True, help='absolute path of a private file')
    binding.add_argument('--item', help='make it the rule of a Worker, for the receipt of this Item only')
    commands.add_parser('unbind').add_argument('rule')
    commands.add_parser('list')
    options = parser.parse_args(arguments)
    try:
        if not options.root.is_dir():
            raise ValueError('no state directory of a Host at --root')
        match options.command:
            case 'serve':
                return serve(options.root, options.port)
            case 'bind':
                result = bind(options.root, options.bot, options.route, options.secret_file, options.item)
            case 'unbind':
                rule_file(options.root / 'webhook', options.rule).unlink()
                result = {'unbound': options.rule}
            case 'list':
                result = describe(options.root)
    except (*UNUSABLE, OverflowError, HostError) as error:
        sys.exit(f'webhook: {error}')
    print(json.dumps(result, ensure_ascii=False))


if __name__ == '__main__':
    main()
