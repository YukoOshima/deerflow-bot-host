"""Negative controls of the transport drill. They do what router.py must not do. Only the drill loads this module."""
import time

import httpx
from deerflow_extension_api import extension
from fastapi import APIRouter, Request
from fastapi.responses import StreamingResponse

from deerflow_extension_bots.router import credentials


@extension(api='0.2.3', name='drill-control')
def install(registry, config):
    router = APIRouter(prefix='/api/extensions/drill-control')

    @router.post('/compressible')
    async def compressible(request: Request):
        """The same stream without no-transform."""
        data, headers = await request.json(), credentials(request)

        async def chunks():
            async with httpx.AsyncClient(trust_env=False, timeout=60) as client, client.stream('POST', config['desk_url'] + '/x/stream', json=data, headers=headers) as answer:
                async for chunk in answer.aiter_raw():
                    yield chunk

        return StreamingResponse(chunks(), headers={'Cache-Control': 'no-store'}, media_type='text/event-stream')

    @router.post('/blocking')
    async def blocking():
        time.sleep(2)  # noqa: ASYNC251 - the point of this control
        return {}

    registry.routers((router,))
