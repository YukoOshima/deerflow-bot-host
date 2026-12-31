"""Forward the page's requests to the desk of one Bot Host. The desk decides; this route only narrows what reaches it.

All I/O is asynchronous: the desk asks this same Gateway who the caller is before it answers.
"""
import asyncio
import json
import re

from deerflow_extension_api.auth import resolve_principal
from fastapi import APIRouter, Request
from fastapi.responses import Response
from starlette.requests import ClientDisconnect

from deerflow_extension_bots.answers import refusal, unanswered
from deerflow_extension_bots.desk import desk_address, forward
from deerflow_extension_bots.operations import OPERATIONS

BODY_WAIT = 10
CREDENTIALS = ('access_token', 'csrf_token')


def credentials(request):
    """The headers that the desk needs to verify this browser session, or None."""
    origins, tokens = request.headers.getlist('origin'), request.headers.getlist('x-csrf-token')
    pairs = [pair.strip().partition('=')[::2] for header in request.headers.getlist('cookie') for pair in header.split(';')]
    found = [(name, value) for name, value in pairs if name in CREDENTIALS]
    if len(origins) != 1 or len(tokens) != 1 or sorted(name for name, _ in found) != sorted(CREDENTIALS):
        return None
    headers = {'Origin': origins[0], 'X-CSRF-Token': tokens[0], 'Cookie': '; '.join(f'{name}={value}' for name, value in found)}
    return headers if all(value.isascii() for value in headers.values()) else None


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
                if len(body) > operation.body_limit:
                    return None
    except ClientDisconnect:
        return None
    try:
        data = json.loads(body)
        if not isinstance(data, dict) or not any(fits(data, shape) for shape in operation.shapes):
            return None
        return json.dumps(data, ensure_ascii=False, allow_nan=False, separators=(',', ':')).encode()  # half of a surrogate pair cannot be sent on
    except (ValueError, RecursionError):
        return None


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
        known = OPERATIONS.get(operation)
        if known is None:
            return refusal(404, 'unknown')
        headers = credentials(request)
        if headers is None or not re.fullmatch('[0-9a-f-]{36}', principal.user_id):
            return refusal(403, 'no_access')
        try:
            body = await read_body(request, known)
        except TimeoutError:
            return unanswered(known, sent=False)
        if body is None:
            return refusal(400, 'invalid')
        answering = forward(desk, principal.user_id, operation, body, headers)
        if known.stream:  # `Relay` takes the connection over and closes it
            return await answering
        return await while_connected(request, answering) or Response(status_code=499)  # nobody is left to read it

    return router
