import asyncio
import hashlib
import json
import os
import re
import secrets
import threading
from contextlib import AsyncExitStack, asynccontextmanager
from dataclasses import dataclass
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from urllib.parse import urlsplit

import httpx

from bot_host.units.model_proxy import Unit

MCP_ERRORS = (AttributeError, ExceptionGroup, KeyError, OSError, RuntimeError, TypeError, ValueError, httpx.HTTPError)


@dataclass(frozen=True)
class Server:
    name: str
    url: str
    headers: dict
    sse: bool


def servers(path):
    approved = {name.strip() for name in os.getenv('BOT_MCP_SERVERS', '').split(',') if name.strip()}
    if not approved:
        return {}
    result = {}
    configured = json.loads(path.read_text()).get('mcpServers', {})
    for name in sorted(approved.intersection(configured)):
        config = configured[name]
        if config.get('enabled', True) is not True or config.get('agent_auth') or config.get('task_toolsets'):
            continue
        if any(config.get(field) is not None for field in ('oauth', 'user_auth', 'headers_from_context', 'user_oauth')):
            continue
        transport = config.get('type', 'stdio').strip().lower()
        if transport not in ('sse', 'http', 'streamable_http', 'streamable-http', 'streamablehttp'):
            continue
        url = config['url']
        parsed = urlsplit(url)
        local = parsed.hostname in ('127.0.0.1', 'localhost', '::1')
        if not parsed.hostname or parsed.username is not None or not (parsed.scheme == 'https' or local and parsed.scheme == 'http'):
            raise ValueError('MCP requires HTTPS or loopback HTTP')
        headers = {}
        for key, value in config.get('headers', {}).items():
            if value.startswith('$'):
                if not re.fullmatch(r'\$BOT_MCP_HEADER_[A-Za-z0-9_]+', value):
                    raise ValueError('unapproved header variable')
                value = os.environ[value[1:]]
            headers[key] = value
        result[name] = Server(name, url, headers, transport == 'sse')
    return result


@asynccontextmanager
async def session(server):
    from mcp import ClientSession
    from mcp.client.sse import sse_client
    from mcp.client.streamable_http import streamable_http_client

    async with AsyncExitStack() as stack:
        if server.sse:
            transport = sse_client(server.url, headers=server.headers,
                                   httpx_client_factory=lambda **kwargs: httpx.AsyncClient(trust_env=False, **kwargs))
        else:
            client = await stack.enter_async_context(httpx.AsyncClient(headers=server.headers, trust_env=False, timeout=30))
            transport = streamable_http_client(server.url, http_client=client)
        streams = await stack.enter_async_context(transport)
        connection = await stack.enter_async_context(ClientSession(*streams[:2]))
        await connection.initialize()
        yield connection


async def catalog(connection, server):
    result = {}
    cursor = None
    for page in range(32):
        listing = await connection.list_tools(cursor)
        for tool in listing.tools:
            if not tool.annotations or tool.annotations.readOnlyHint is not True:
                continue
            identity = json.dumps([server.name, server.url, tool.name]).encode()
            slug = re.sub('[^A-Za-z0-9_-]', '_', tool.name)[:39]
            identifier = f'mcp_{slug}_{hashlib.sha256(identity).hexdigest()[:20]}'
            if identifier in result:
                raise ValueError('duplicate MCP tool')
            result[identifier] = {'id': identifier, 'label': tool.name, 'server': server.name,
                                  'description': tool.description or tool.name, 'schema': tool.inputSchema}
        cursor = listing.nextCursor
        if not cursor:
            return result
    raise ValueError('excessive MCP pagination')


async def discover(server):
    async with asyncio.timeout(15), session(server) as connection:
        return await catalog(connection, server)


async def invoke(server, tool, arguments, grant):
    async with asyncio.timeout(30), session(server) as connection:
        current = await catalog(connection, server)
        if current.get(tool['id']) != tool or not grant.live:
            raise ValueError('MCP grant or tool changed')
        result = await connection.call_tool(tool['label'], arguments)
        if result.isError:
            raise RuntimeError('MCP tool failed')
        return result.structuredContent if result.structuredContent is not None else [
            item.model_dump(mode='json') for item in result.content if item.type == 'text']


class Handler(BaseHTTPRequestHandler):
    timeout = 10

    def log_message(self, *args):
        pass

    def reply(self, status, body=None):
        encoded = json.dumps(body).encode()
        if len(encoded) > 1024 * 1024:
            status, encoded = 502, b'null'
        self.send_response(status)
        self.send_header('Content-Type', 'application/json')
        self.send_header('Content-Length', str(len(encoded)))
        self.end_headers()
        self.wfile.write(encoded)

    def do_POST(self):
        broker = self.server.broker
        with broker.lock:
            grant = broker.grants.get(self.headers.get('Authorization'))
        if not grant or not grant.enter(self.connection):
            return self.reply(403)
        try:
            if self.path == '/tools':
                return self.reply(200, list(grant.tools.values()))
            if self.path != '/invoke':
                return self.reply(404)
            try:
                size = int(self.headers.get('Content-Length', ''))
                if not 0 < size <= 1024 * 1024:
                    return self.reply(413)
                payload = json.loads(self.rfile.read(size))
                tool = grant.tools.get(payload['id'])
                arguments = payload['arguments']
                if not tool or not isinstance(arguments, dict):
                    return self.reply(403)
            except (KeyError, TypeError, ValueError, RecursionError):
                return self.reply(400)
            try:
                server = broker.servers[tool['server']]
                if servers(broker.path).get(server.name) != server:
                    return self.reply(403)
                answer = asyncio.run(invoke(server, tool, arguments, grant))
            except MCP_ERRORS as error:
                print('MCP request failed:', type(error).__name__, flush=True)
                return self.reply(502)
            self.reply(200, answer)
        finally:
            grant.leave(self.connection)


class MCP:
    def __init__(self, root):
        self.path = root / 'extensions_config.json'
        self.lock = threading.Lock()
        self.grants = {}
        self.catalog = {}
        self.incomplete = False
        self.server = None
        try:
            self.servers = servers(self.path)
        except MCP_ERRORS as error:
            self.incomplete = True
            self.servers = {}
            print('MCP discovery failed:', type(error).__name__, flush=True)
        for server in self.servers.values():
            try:
                self.catalog.update(asyncio.run(discover(server)))
            except MCP_ERRORS as error:
                self.incomplete = True
                print('MCP server not available:', server.name, type(error).__name__, flush=True)
        if self.catalog:
            self.server = ThreadingHTTPServer(('127.0.0.1', 0), Handler)
            self.server.broker = self
            threading.Thread(target=self.server.serve_forever, name='mcp-proxy', daemon=True).start()

    def options(self):
        return self.snapshot()[0]

    def snapshot(self):
        if not self.catalog and self.incomplete:
            return [], True
        try:
            current = servers(self.path)
        except MCP_ERRORS:
            raise ValueError('MCP catalog unavailable') from None
        visible = [{key: tool[key] for key in ('id', 'label', 'server')} for tool in self.catalog.values()
                   if self.servers[tool['server']] == current.get(tool['server'])]
        return visible, self.incomplete or self.servers != current

    def admit(self, root, ids, address):
        self.revoke(root)
        if not ids:
            return {}
        if not self.server or not set(ids).issubset(item['id'] for item in self.options()):
            raise ValueError('unavailable MCP tool')
        key = secrets.token_hex(32)
        grant = Unit(root)
        grant.tools = {identifier: self.catalog[identifier] for identifier in ids}
        with self.lock:
            self.grants['Bearer ' + key] = grant
        return {'BOT_MCP_URL': f'http://{address}:{self.server.server_port}', 'BOT_MCP_KEY': key}

    def revoke(self, root):
        with self.lock:
            for key, grant in list(self.grants.items()):
                if grant.root == root:
                    self.grants.pop(key).end()

    def close(self):
        if self.server:
            self.server.shutdown()
            self.server.server_close()
            self.server = None
        with self.lock:
            for grant in self.grants.values():
                grant.end()
            self.grants.clear()
