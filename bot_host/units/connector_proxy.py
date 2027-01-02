"""Host-side L7 connector proxy (Muse hatch-authd style).

A unit proposes an HTTP call against a named connector configured by the owner.
The host injects credentials from token_file, enforces URL/path/method boundaries,
allows GET/HEAD reads during read-only proactive sweeps, and routes all writes
through Sentinel's intent/approval/fence ledger.
"""
import json
import secrets
import sqlite3
import threading
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from urllib.parse import unquote, urlsplit

import httpx

from bot_host.units.model_proxy import Unit

LIMIT = 64 * 1024
MAX_RESPONSE_BYTES = 256 * 1024
MAX_DECODE_PASSES = 5
LOCAL = ('127.0.0.1', 'localhost')
READ_METHODS = ('GET', 'HEAD')
WRITE_METHODS = ('POST', 'PUT', 'PATCH', 'DELETE')
FORBIDDEN_PATH_CHARS = ('\\', '\0', '\r', '\n', '?', '#', '@', ':')

PRESETS = {
    'github': {
        'read': ('/repos/', '/search/', '/user'),
        'write': ('/repos/',),
    },
    'feishu': {
        'read': ('/open-apis/im/v1/', '/open-apis/docx/v1/', '/open-apis/calendar/v4/', '/open-apis/bitable/v1/'),
        'write': ('/open-apis/im/v1/messages', '/open-apis/docx/v1/', '/open-apis/calendar/v4/'),
    },
    'webhook': {
        'read': ('/',),
        'write': ('/',),
    },
}


def _has_control(text):
    return any(ord(ch) < 0x20 or ord(ch) == 0x7F for ch in text)


def validate_target(base_url, token_file=None):
    """Validate connector base_url and optional token_file. Returns (clean_url, token_file)."""
    if not isinstance(base_url, str) or not base_url or _has_control(base_url):
        raise ValueError('connector needs a valid base URL')
    if '?' in base_url or '#' in base_url:
        raise ValueError('connector base URL must not contain query or fragment')
    parts = urlsplit(base_url)
    if parts.scheme != 'https' and not (parts.scheme == 'http' and parts.hostname in LOCAL):
        raise ValueError('connector needs an https URL')
    if not parts.hostname:
        raise ValueError('connector needs a valid host')
    if parts.username or parts.password:
        raise ValueError('put the credential in a token file, not in the URL')
    if token_file is not None and (not isinstance(token_file, str) or not token_file.startswith('/') or '\0' in token_file):
        raise ValueError('the token file needs an absolute path')
    return base_url.rstrip('/'), token_file


def _decode_iteratively(value):
    current = value
    for _ in range(MAX_DECODE_PASSES):
        nxt = unquote(current)
        if nxt == current:
            return current
        current = nxt
    raise ValueError('excessive percent-encoding in path')


def normalize_subpath(raw_path):
    """Validate and normalize a connector request subpath.

    Blocks protocol-relative paths, backslashes, control chars, query/fragment
    injection, @/: authority confusion, and raw or multi-encoded traversal
    segments or encoded slashes.
    """
    if not isinstance(raw_path, str) or not raw_path.startswith('/') or raw_path.startswith('//'):
        raise ValueError('invalid connector path')
    if any(ch in raw_path for ch in FORBIDDEN_PATH_CHARS) or _has_control(raw_path):
        raise ValueError('invalid character in connector path')
    if '//' in raw_path:
        raise ValueError('invalid empty segment in connector path')

    raw_segments = raw_path.split('/')[1:]
    for seg in raw_segments:
        if seg in ('.', '..'):
            raise ValueError('path traversal is not allowed')
        decoded_seg = _decode_iteratively(seg)
        if (decoded_seg in ('.', '..') or '/' in decoded_seg or '\\' in decoded_seg
                or any(ch in decoded_seg for ch in FORBIDDEN_PATH_CHARS) or _has_control(decoded_seg)):
            raise ValueError('invalid encoded segment in connector path')

    decoded_full = _decode_iteratively(raw_path)
    if any(ch in decoded_full for ch in FORBIDDEN_PATH_CHARS) or _has_control(decoded_full):
        raise ValueError('invalid character in decoded connector path')
    if any(seg in ('.', '..') for seg in decoded_full.split('/')[1:]):
        raise ValueError('path traversal is not allowed')

    return raw_path.rstrip('/') or '/'


def path_allowed(norm_path, prefixes):
    """Check segment-boundary prefix match against allowed prefixes."""
    try:
        safe_path = normalize_subpath(norm_path)
    except ValueError:
        return False
    for prefix in prefixes:
        if not isinstance(prefix, str) or not prefix.startswith('/'):
            continue
        if prefix == '/':
            return True
        base = prefix.rstrip('/')
        if base and (safe_path == base or safe_path.startswith(base + '/')):
            return True
    return False


def _validate_query(query):
    if query is None:
        return {}
    if not isinstance(query, dict):
        raise TypeError('query must be a JSON object of scalar values')
    validated = {}
    for key, value in query.items():
        if not isinstance(key, str) or not key or any(ch in key for ch in ('\0', '\r', '\n')):
            raise ValueError('invalid query parameter name')
        if not isinstance(value, (str, int, float, bool)):
            raise TypeError('query parameter values must be scalars')
        validated[key] = value
    return validated


def _read_token(token_file):
    if not token_file:
        return None
    with open(token_file) as file:
        return file.read().strip()


def _scrub(text, token):
    if token:
        return text.replace(token, '[REDACTED]')
    return text


def send_connector_write(row):
    """Execute one approved or auto-authorized connector write without retries.

    Returns (verdict, detail). Never exposes raw upstream response bodies.
    """
    try:
        payload = json.loads(row['content'])
        method = payload['method']
        norm_path = normalize_subpath(payload['path'])
        query = _validate_query(payload.get('query'))
        body = payload.get('body')
        if method not in WRITE_METHODS:
            return 'rejected', 'method not allowed for connector write'
        base_url, token_file = validate_target(row['base_url'], row['token_file'])
    except (KeyError, TypeError, ValueError) as error:
        return 'rejected', f'invalid write payload: {type(error).__name__}'

    headers = {'Idempotency-Key': row['intent']}
    token = None
    if token_file:
        try:
            token = _read_token(token_file)
            headers['Authorization'] = 'Bearer ' + token
        except (OSError, ValueError) as error:
            return 'rejected', f'not sent: token file: {type(error).__name__}'

    url = base_url + norm_path
    local = urlsplit(base_url).hostname in LOCAL
    kwargs = {'headers': headers}
    if query:
        kwargs['params'] = query
    if body is not None:
        kwargs['json'] = body
    try:
        with httpx.Client(timeout=httpx.Timeout(15, connect=5), trust_env=not local, follow_redirects=False) as client:
            response = client.request(method, url, **kwargs)
    except (httpx.ConnectError, httpx.ConnectTimeout, httpx.UnsupportedProtocol, httpx.InvalidURL) as error:
        return 'rejected', f'not sent: {type(error).__name__}'
    except httpx.HTTPError as error:
        return 'unknown', type(error).__name__

    if response.is_success:
        try:
            provider_id = _scrub(str(response.json()['id']), token)[:200]
        except (ValueError, KeyError, TypeError):
            provider_id = f'HTTP {response.status_code}'
        return 'accepted', provider_id
    if 400 <= response.status_code < 500:
        return 'rejected', f'HTTP {response.status_code}'
    return 'unknown', f'HTTP {response.status_code}'


class Handler(BaseHTTPRequestHandler):
    protocol_version = 'HTTP/1.1'
    timeout = 10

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
        if self.path != '/v1/connectors/call':
            return self.refuse(404, 'not found')
        if not unit.enter(self.connection):
            return self.refuse(429, 'too many requests in progress')
        try:
            self.call(service, unit)
        except OSError:
            self.close_connection = True
        finally:
            unit.leave(self.connection)

    def call(self, service, unit):
        try:
            length = int(self.headers.get('Content-Length', ''))
            if not 0 < length <= LIMIT:
                return self.refuse(413, 'unsupported request size')
            raw = self.rfile.read(length)
            if len(raw) != length:
                return self.refuse(400, 'incomplete request')
            request = json.loads(raw)
            if not isinstance(request, dict):
                raise TypeError('request must be an object')
            connector = request['connector']
            method = request['method']
            raw_path = request['path']
            if not (isinstance(connector, str) and connector and isinstance(method, str)):
                raise ValueError('expected connector, method and path')
            method = method.upper()
            if method not in (*READ_METHODS, *WRITE_METHODS):
                return self.refuse(400, f'unsupported method: {method}')
            query = _validate_query(request.get('query'))
            norm_path = normalize_subpath(raw_path)
            body = request.get('body')
        except (KeyError, RecursionError, TypeError, ValueError) as error:
            return self.refuse(400, str(error) or 'invalid connector request')
        self.reply(200, service.dispatch(unit.root.name, unit.boot, connector, method, norm_path, query, body))


class ConnectorProxy:
    def __init__(self, store, sentinel=None):
        self.store = store
        self.sentinel = sentinel
        self.units = {}
        self.lock = threading.Lock()
        self.write_transport = send_connector_write
        self.server = ThreadingHTTPServer(('127.0.0.1', 0), Handler)
        self.server.daemon_threads = True
        self.server.service = self
        self.port = self.server.server_port
        threading.Thread(target=self.server.serve_forever, name='connector-proxy', daemon=True).start()

    def dispatch(self, bot, boot, connector, method, norm_path, query, body):
        if method in READ_METHODS:
            return self._handle_read(bot, boot, connector, method, norm_path, query)
        return self._handle_write(bot, boot, connector, method, norm_path, query, body)

    def _handle_read(self, bot, boot, connector, method, norm_path, query):
        try:
            allowed, info = self.store.prepare_connector_read(bot, boot, connector)
        except Exception as error:  # noqa: BLE001
            print(f'connector-proxy: {bot}: {type(error).__name__}: {error}', flush=True)
            return {'status': 'rejected', 'detail': 'host could not verify connector access'}
        if not allowed:
            return {'status': 'rejected', 'detail': info}
        if not path_allowed(norm_path, info['read_prefixes']):
            return {'status': 'rejected', 'detail': 'method or path not allowed for connector'}
        try:
            base_url, token_file = validate_target(info['base_url'], info['token_file'])
        except ValueError as error:
            return {'status': 'rejected', 'detail': str(error)}

        headers = {}
        token = None
        if token_file:
            try:
                token = _read_token(token_file)
                headers['Authorization'] = 'Bearer ' + token
            except (OSError, ValueError) as error:
                return {'status': 'rejected', 'detail': f'not sent: token file: {type(error).__name__}'}

        url = base_url + norm_path
        local = urlsplit(base_url).hostname in LOCAL
        try:
            with (
                httpx.Client(timeout=httpx.Timeout(15, connect=5), trust_env=not local, follow_redirects=False) as client,
                client.stream(method, url, headers=headers, params=query or None) as response,
            ):
                if not response.is_success:
                    return {'status': 'rejected', 'detail': f'HTTP {response.status_code}'}
                if method == 'HEAD':
                    return {'status': 'ok', 'http_status': response.status_code, 'body': ''}
                token_pad = min(len(token.encode('utf-8')), 4096) if token else 0
                read_limit = MAX_RESPONSE_BYTES + token_pad
                buf = bytearray()
                truncated = False
                for chunk in response.iter_bytes():
                    if not chunk:
                        continue
                    remaining = read_limit - len(buf)
                    if remaining <= 0:
                        truncated = True
                        break
                    if len(chunk) > remaining:
                        buf.extend(chunk[:remaining])
                        truncated = True
                        break
                    buf.extend(chunk)
                status_code = response.status_code
        except httpx.HTTPError as error:
            return {'status': 'rejected', 'detail': f'not sent: {type(error).__name__}'}

        scrubbed = _scrub(bytes(buf).decode('utf-8', errors='replace'), token)
        if truncated:
            return {'status': 'ok', 'http_status': status_code, 'body': scrubbed[:MAX_RESPONSE_BYTES]}
        try:
            parsed = json.loads(scrubbed)
            return {'status': 'ok', 'http_status': status_code, 'body': parsed}
        except ValueError:
            return {'status': 'ok', 'http_status': status_code, 'body': scrubbed}

    def _handle_write(self, bot, boot, connector, method, norm_path, query, body):
        content = json.dumps(
            {'method': method, 'path': norm_path, 'query': query or {}, 'body': body},
            ensure_ascii=False,
            sort_keys=True,
        )
        try:
            verdict, row = self.store.prepare_connector_write(bot, boot, connector, method, norm_path, content)
            if verdict == 'send':
                verdict, detail = self.write_transport(row)
                self.store.settle(bot, row['intent'], verdict, detail)
                row = {'intent': row['intent'], 'detail': detail}
        except Exception as error:  # noqa: BLE001 - a row left in `sending` keeps the resource fenced
            print(f'connector-proxy: {bot}: {type(error).__name__}: {error}', flush=True)
            return {'status': 'unknown', 'detail': 'the host could not record the outcome'}
        return {'status': verdict, **row}

    def unit(self, key):
        with self.lock:
            return next((unit for known, unit in self.units.items() if secrets.compare_digest(known.encode(), key.encode())), None)

    def admit(self, root, *, boot=None):
        """Issue a per-boot key for the unit, sharing Sentinel's boot ID when active."""
        existing = boot
        if existing is None and self.sentinel is not None:
            candidate = self.sentinel.current_boot(root)
            if isinstance(candidate, str) and candidate:
                existing = candidate
        self.revoke(root, end_boot=(existing is None))
        unit = Unit(root)
        unit.boot = existing if existing is not None else self.store.begin_boot(root.name)
        if unit.boot is None:
            raise ValueError('unknown bot')
        key = secrets.token_hex(32)
        with self.lock:
            self.units[key] = unit
        return key

    def revoke(self, root, *, end_boot=True):
        """Invalidate the unit's connector key and close live connections."""
        with self.lock:
            ended = [unit for unit in self.units.values() if unit.root == root]
            self.units = {known: unit for known, unit in self.units.items() if unit.root != root}
        if end_boot:
            try:
                self.store.end_boot(root.name)
            except sqlite3.Error as error:
                print(f'connector-proxy: {root.name}: boot not ended: {error}', flush=True)
        for unit in ended:
            unit.end()

    def close(self):
        self.server.shutdown()
        self.server.server_close()
