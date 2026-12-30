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

CHAT = {'bot': str, 'route': str}
PROFILE = {'display_name': str, 'instructions': str, 'policy': dict}
SELECTION = {**CHAT, 'config_version': str}
MOVE = {**SELECTION, 'action': 'move', 'key': str, 'id': str, 'revision': int, 'state': str}
# Every body that an operation takes: exactly these fields, each of this type or with this value.
SHAPES = {
    'bots': [{}],
    'history': [CHAT],
    'send': [{**CHAT, 'id': str, 'text': str}],
    'stream': [{**CHAT, 'seq': int, 'run_id': str}],
    'options': [{}],
    'access': [{}],
    'connect': [{}],
    'create': [{'id': str, **PROFILE}],
    'update': [{**SELECTION, **PROFILE}],
    'delete': [CHAT],
    'retry': [{**CHAT, 'retry_token': str}],
    'files': [CHAT],
    'file': [{**CHAT, 'path': str}],
    'items': [SELECTION],
    'item': [{**SELECTION, 'action': 'create', 'key': str, 'title': str}, MOVE, {**MOVE, 'prompt': str}],
}
BODY_LIMIT = {**dict.fromkeys(SHAPES, 8192), 'create': 32768, 'update': 32768}  # these two carry a picture
BODY_WAIT = 10
ANSWER_LIMIT = 8 * 1024 * 1024
# The page asks for the list and the history again and again. A desk that hangs must not hide a changed account for long.
# The Next.js proxy gives up after 30 silent seconds, so the catalog has less. An Item can wait behind a running turn;
# the page waits 60 seconds for it, and this route ends a little earlier, so that the page still gets an answer.
ANSWER_WAIT = {'bots': 6, 'history': 6, 'send': 15, 'stream': 15, 'options': 25, 'access': 15, 'connect': 25, 'create': 25, 'update': 25, 'delete': 15, 'retry': 15,
               'files': 15, 'file': 25,
               'items': 55, 'item': 55}
IDLE_LIMIT = 50
CREDENTIALS = ('access_token', 'csrf_token')
# The desk's 401 becomes 403: the page's fetch leaves for /login on every 401, and the Gateway has just accepted this session.
REFUSALS = {400: (400, 'invalid'), 401: (403, 'session'), 403: (403, 'no_access'), 409: (409, 'conflict'), 412: (412, 'stale'),
            413: (400, 'invalid')}
# A desk from before one of these operations answers 404, and one that cannot do it 501.
OWN_REFUSALS = {'files': {404: 'unsupported', 501: 'unsupported'}, 'file': {404: 'missing', 413: 'large', 501: 'unsupported'},
                'access': {404: 'unsupported', 501: 'unsupported'}, 'connect': {404: 'unsupported', 501: 'unsupported'}}
ACCESS = ('access', 'connect')
STATES = ('ready', 'needed', 'closed')
ITEMS = ('items', 'item')
# After these were sent, a missing answer is 504 and not 503: the desk can have done the work.
LOST = ('connect', 'create', 'update', 'delete', 'retry', *ITEMS)
FAILURE_LIMIT = 8192
ITEM_ERRORS = ('invalid', 'session', 'owner', 'refused', 'unknown_bot', 'stale_selection', 'unavailable', 'no_answer')
# Without no-transform the Next.js proxy compresses the stream and holds it back.
STREAM_HEADERS = {'Cache-Control': 'no-store, no-transform', 'X-Accel-Buffering': 'no', 'X-Content-Type-Options': 'nosniff'}


def desk_address(value):
    match = re.fullmatch(r'http://127\.0\.0\.1:([1-9][0-9]{0,4})', value) if isinstance(value, str) else None
    if not match or int(match[1]) > 65535:
        raise ValueError('desk_url must be http://127.0.0.1:PORT')
    return value


def refusal(status, code, detail=None):
    """`code` marks an answer of this route. The Gateway's own 409, for a page of another account, has none."""
    return JSONResponse({'code': code, **(detail or {})}, status, headers={'Cache-Control': 'no-store'})


def credentials(request):
    """The headers that the desk needs to verify this browser session, or None."""
    origins, tokens = request.headers.getlist('origin'), request.headers.getlist('x-csrf-token')
    pairs = [pair.strip().partition('=')[::2] for header in request.headers.getlist('cookie') for pair in header.split(';')]
    found = [(name, value) for name, value in pairs if name in CREDENTIALS]
    if len(origins) != 1 or len(tokens) != 1 or sorted(name for name, _ in found) != sorted(CREDENTIALS):
        return None
    headers = {'Origin': origins[0], 'X-CSRF-Token': tokens[0], 'Cookie': '; '.join(f'{name}={value}' for name, value in found)}
    return headers if all(value.isascii() for value in headers.values()) else None


def unanswered(operation, sent):
    """The refusal for a desk that gave no usable answer. `outcome` says whether an Item can have changed."""
    code = 'no_answer' if sent and operation in LOST else 'unavailable'
    outcome = 'unknown' if sent and operation == 'item' else 'unchanged'
    return refusal(504 if code == 'no_answer' else 503, code, {'error': code, 'outcome': outcome} if operation in ITEMS else None)


async def refused(operation, upstream):
    """The refusal of the desk in the words of this route. Only a refused Item keeps a text, which the unit wrote for its owner."""
    status = upstream.status_code
    if operation == 'item' and status in (404, 422):
        known = status, 'refused'
    elif operation == 'create' and status == 422:
        known = status, 'limit'
    elif status in OWN_REFUSALS.get(operation, ()):
        known = 501 if operation in ACCESS else status, OWN_REFUSALS[operation][status]
    else:
        known = REFUSALS.get(status) or ((504, 'no_answer') if operation in LOST and status != 503 else (503, 'unavailable'))
    if operation not in ITEMS:
        return refusal(*known)
    body = bytearray()
    async for chunk in upstream.aiter_raw():
        body += chunk
        if len(body) > FAILURE_LIMIT:
            body = b''
            break
    try:
        found = json.loads(body)
        error, outcome, message = found['error'], found['outcome'], found.get('message')
    except (AttributeError, KeyError, RecursionError, TypeError, ValueError):
        error = outcome = None
    if error not in ITEM_ERRORS or outcome not in ('unchanged', 'unknown'):
        return refusal(*known, {'outcome': 'unchanged' if operation == 'items' or status in (400, 404, 413, 422) else 'unknown'})
    return refusal(*known, {'error': error, 'outcome': outcome,
                            **({'message': message.encode(errors='replace').decode()} if error == 'refused' and isinstance(message, str) else {})})


def fits(data, shape):
    return data.keys() == shape.keys() and all(
        type(data[name]) is kind if isinstance(kind, type) else data[name] == kind for name, kind in shape.items())


async def read_body(request, operation):
    """The body for the desk, written again from the known fields, or None."""
    body = bytearray()
    try:
        async with asyncio.timeout(BODY_WAIT):
            async for chunk in request.stream():
                body += chunk
                if len(body) > BODY_LIMIT[operation]:
                    return None
    except ClientDisconnect:
        return None
    try:
        data = json.loads(body)
        if not isinstance(data, dict) or not any(fits(data, shape) for shape in SHAPES[operation]):
            return None
        return json.dumps(data, ensure_ascii=False, allow_nan=False, separators=(',', ':')).encode()  # half of a surrogate pair cannot be sent on
    except (ValueError, RecursionError):
        return None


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


def access_state(answer):
    """The state only: whatever else a desk answers here stays out of the browser."""
    try:
        state = json.loads(answer)['state']
    except (KeyError, RecursionError, TypeError, ValueError):
        return None
    return state if state in STATES else None


async def forward(desk, account, operation, body, headers):
    try:
        async with AsyncExitStack() as stack, asyncio.timeout(ANSWER_WAIT[operation]):
            # The address is plain HTTP on this machine. verify=False only avoids loading CA files on the event loop for each request.
            client = await stack.enter_async_context(httpx.AsyncClient(
                base_url=desk, trust_env=False, follow_redirects=False, verify=False,
                timeout=httpx.Timeout(IDLE_LIMIT if operation == 'stream' else None, connect=5)))
            upstream = await client.send(client.build_request(
                'POST', f'/{account}/{operation}', content=body,
                headers={**headers, 'Content-Type': 'application/json', 'Accept-Encoding': 'identity'}), stream=True)
            stack.push_async_callback(upstream.aclose)
            if upstream.status_code not in (200, 202):
                return await refused(operation, upstream)
            if operation == 'stream':
                return Relay(upstream, stack.pop_all().aclose)
            answer = bytearray()
            async for chunk in upstream.aiter_raw():
                answer += chunk
                if len(answer) > ANSWER_LIMIT:
                    return unanswered(operation, sent=True)
            if operation in ACCESS:
                state = access_state(answer)
                return JSONResponse({'state': state}, headers={'Cache-Control': 'no-store'}) if state else unanswered(operation, sent=True)
            return Response(bytes(answer), upstream.status_code, media_type='application/json', headers={'Cache-Control': 'no-store'})
    except (httpx.ConnectError, httpx.ConnectTimeout):
        return unanswered(operation, sent=False)
    except (httpx.HTTPError, TimeoutError):
        return unanswered(operation, sent=True)


async def while_connected(request, work):
    """The result of `work`, or None if the browser left first. The body must be read already."""
    async def left():
        while (await request.receive())['type'] != 'http.disconnect':
            pass

    work, gone = asyncio.create_task(work), asyncio.create_task(left())
    try:
        await asyncio.wait({work, gone}, return_when=asyncio.FIRST_COMPLETED)
        return work.result() if work.done() else None
    finally:
        for task in (work, gone):
            task.cancel()
        await asyncio.gather(work, gone, return_exceptions=True)


def build_router(desk_url):
    desk = desk_address(desk_url)
    router = APIRouter(prefix='/api/extensions/bots', tags=['bots'])

    @router.post('/{operation}')
    async def operate(operation: str, request: Request):
        principal = resolve_principal(request)
        if principal is None or principal.is_internal:
            return refusal(403, 'no_access')
        if operation not in SHAPES:
            return refusal(404, 'unknown')
        headers = credentials(request)
        if headers is None or not re.fullmatch('[0-9a-f-]{36}', principal.user_id):
            return refusal(403, 'no_access')
        try:
            body = await read_body(request, operation)
        except TimeoutError:
            return unanswered(operation, sent=False)
        if body is None:
            return refusal(400, 'invalid')
        answering = forward(desk, principal.user_id, operation, body, headers)
        if operation == 'stream':  # `Relay` takes the connection over and closes it
            return await answering
        return await while_connected(request, answering) or Response(status_code=499)  # nobody is left to read it

    return router
