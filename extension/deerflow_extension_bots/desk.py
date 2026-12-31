"""One request to the desk of a Bot Host."""
import asyncio
import re
from contextlib import AsyncExitStack

import httpx
from fastapi.responses import JSONResponse, Response, StreamingResponse

from deerflow_extension_bots.answers import access_state, refused, unanswered
from deerflow_extension_bots.operations import OPERATIONS

ANSWER_LIMIT = 8 * 1024 * 1024
IDLE_LIMIT = 50
# Without no-transform the Next.js proxy compresses the stream and holds it back.
STREAM_HEADERS = {'Cache-Control': 'no-store, no-transform', 'X-Accel-Buffering': 'no', 'X-Content-Type-Options': 'nosniff'}


def desk_address(value):
    match = re.fullmatch(r'http://127\.0\.0\.1:([1-9][0-9]{0,4})', value) if isinstance(value, str) else None
    if not match or int(match[1]) > 65535:
        raise ValueError('desk_url must be http://127.0.0.1:PORT')
    return value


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


async def forward(desk, account, name, body, headers):
    operation = OPERATIONS[name]
    try:
        async with AsyncExitStack() as stack, asyncio.timeout(operation.wait):
            # The address is plain HTTP on this machine. verify=False only avoids loading CA files on the event loop for each request.
            client = await stack.enter_async_context(httpx.AsyncClient(
                base_url=desk, trust_env=False, follow_redirects=False, verify=False,
                timeout=httpx.Timeout(IDLE_LIMIT if operation.stream else None, connect=5)))
            upstream = await client.send(client.build_request(
                'POST', f'/{account}/{name}', content=body,
                headers={**headers, 'Content-Type': 'application/json', 'Accept-Encoding': 'identity'}), stream=True)
            stack.push_async_callback(upstream.aclose)
            if upstream.status_code not in (200, 202):
                return await refused(operation, upstream)
            if operation.stream:
                return Relay(upstream, stack.pop_all().aclose)
            answer = bytearray()
            async for chunk in upstream.aiter_raw():
                answer += chunk
                if len(answer) > ANSWER_LIMIT:
                    return unanswered(operation, sent=True)
            if operation.state_only:
                state = access_state(answer)
                return JSONResponse({'state': state}, headers={'Cache-Control': 'no-store'}) if state else unanswered(operation, sent=True)
            return Response(bytes(answer), upstream.status_code, media_type='application/json', headers={'Cache-Control': 'no-store'})
    except (httpx.ConnectError, httpx.ConnectTimeout):
        return unanswered(operation, sent=False)
    except (httpx.HTTPError, TimeoutError):
        return unanswered(operation, sent=True)
