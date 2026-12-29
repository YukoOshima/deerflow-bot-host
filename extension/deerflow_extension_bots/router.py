"""Forward the page's requests to the desk of one Bot Host. The desk decides; this route only narrows what reaches it.

All I/O is asynchronous: the desk asks this same Gateway who the caller is before it answers.
"""
import asyncio
import json
import re
from contextlib import AsyncExitStack

import httpx
from deerflow_extension_api.auth import resolve_principal
from fastapi import APIRouter, Request
from fastapi.responses import JSONResponse, Response, StreamingResponse
from starlette.requests import ClientDisconnect

FIELDS = {
    'bots': {},
    'history': {'bot': str, 'route': str},
    'send': {'bot': str, 'route': str, 'id': str, 'text': str},
    'stream': {'bot': str, 'route': str, 'seq': int, 'run_id': str},
}
BODY_LIMIT = 8192
BODY_WAIT = 10
ANSWER_LIMIT = 8 * 1024 * 1024
# The page asks for the list and the history again and again. A desk that hangs must not hide a changed account for long.
ANSWER_WAIT = {'bots': 6, 'history': 6, 'send': 15, 'stream': 15}
IDLE_LIMIT = 50
CREDENTIALS = ('access_token', 'csrf_token')
# The desk's 401 becomes 403: the page's fetch leaves for /login on every 401, and the Gateway has just accepted this session.
REFUSALS = {400: (400, 'invalid'), 401: (403, 'session'), 403: (403, 'no_access'), 409: (409, 'conflict')}
# Without no-transform the Next.js proxy compresses the stream and holds it back.
STREAM_HEADERS = {'Cache-Control': 'no-store, no-transform', 'X-Accel-Buffering': 'no', 'X-Content-Type-Options': 'nosniff'}


def desk_address(value):
    match = re.fullmatch(r'http://127\.0\.0\.1:([1-9][0-9]{0,4})', value) if isinstance(value, str) else None
    if not match or int(match[1]) > 65535:
        raise ValueError('desk_url must be http://127.0.0.1:PORT')
    return value


def refusal(status, code):
    """`code` marks an answer of this route. The Gateway's own 409, for a page of another account, has none."""
    return JSONResponse({'code': code}, status, headers={'Cache-Control': 'no-store'})


def credentials(request):
    """The headers that the desk needs to verify this browser session, or None."""
    origins, tokens = request.headers.getlist('origin'), request.headers.getlist('x-csrf-token')
    pairs = [pair.strip().partition('=')[::2] for header in request.headers.getlist('cookie') for pair in header.split(';')]
    found = [(name, value) for name, value in pairs if name in CREDENTIALS]
    if len(origins) != 1 or len(tokens) != 1 or sorted(name for name, _ in found) != sorted(CREDENTIALS):
        return None
    headers = {'Origin': origins[0], 'X-CSRF-Token': tokens[0], 'Cookie': '; '.join(f'{name}={value}' for name, value in found)}
    return headers if all(value.isascii() for value in headers.values()) else None


async def read_body(request, fields):
    body = bytearray()
    try:
        async with asyncio.timeout(BODY_WAIT):
            async for chunk in request.stream():
                body += chunk
                if len(body) > BODY_LIMIT:
                    return None
    except ClientDisconnect:
        return None
    try:
        data = json.loads(body)
        json.dumps(data, ensure_ascii=False).encode()  # half of a surrogate pair cannot be sent on
    except (ValueError, RecursionError):
        return None
    if not isinstance(data, dict) or data.keys() != fields.keys() or any(type(data[name]) is not kind for name, kind in fields.items()):
        return None
    return data


class Relay(StreamingResponse):
    """Close the desk connection however the answer ends, also when the browser left before the first byte."""

    def __init__(self, upstream, close):
        self.close = close
        super().__init__(self.chunks(upstream), headers=STREAM_HEADERS, media_type='text/event-stream')

    async def chunks(self, upstream):
        try:
            async for chunk in upstream.aiter_raw():
                yield chunk
        except httpx.HTTPError:
            return

    async def __call__(self, scope, receive, send):
        try:
            await super().__call__(scope, receive, send)
        finally:
            await asyncio.shield(self.close())


async def forward(desk, account, operation, data, headers):
    try:
        async with AsyncExitStack() as stack, asyncio.timeout(ANSWER_WAIT[operation]):
            # The address is plain HTTP on this machine. verify=False only avoids loading CA files on the event loop for each request.
            client = await stack.enter_async_context(httpx.AsyncClient(
                base_url=desk, trust_env=False, follow_redirects=False, verify=False, timeout=httpx.Timeout(IDLE_LIMIT, connect=5)))
            upstream = await client.send(client.build_request(
                'POST', f'/{account}/{operation}', json=data, headers={**headers, 'Accept-Encoding': 'identity'}), stream=True)
            stack.push_async_callback(upstream.aclose)
            if upstream.status_code not in (200, 202):
                return refusal(*REFUSALS.get(upstream.status_code, (503, 'unavailable')))
            if operation == 'stream':
                return Relay(upstream, stack.pop_all().aclose)
            body = bytearray()
            async for chunk in upstream.aiter_raw():
                body += chunk
                if len(body) > ANSWER_LIMIT:
                    return refusal(503, 'unavailable')
            return Response(bytes(body), upstream.status_code, media_type='application/json', headers={'Cache-Control': 'no-store'})
    except (httpx.HTTPError, TimeoutError):
        return refusal(503, 'unavailable')


def build_router(desk_url):
    desk = desk_address(desk_url)
    router = APIRouter(prefix='/api/extensions/bots', tags=['bots'])

    @router.post('/{operation}')
    async def operate(operation: str, request: Request):
        principal = resolve_principal(request)
        if principal is None or principal.is_internal:
            return refusal(403, 'no_access')
        if operation not in FIELDS:
            return refusal(404, 'unknown')
        headers = credentials(request)
        if headers is None or not re.fullmatch('[0-9a-f-]{36}', principal.user_id):
            return refusal(403, 'no_access')
        try:
            data = await read_body(request, FIELDS[operation])
        except TimeoutError:
            return refusal(503, 'unavailable')
        if data is None:
            return refusal(400, 'invalid')
        return await forward(desk, principal.user_id, operation, data, headers)

    return router
