import json
import os

import httpx
from langchain_core.tools import StructuredTool


def tools():
    url = os.environ.pop('BOT_MCP_URL', None)
    key = os.environ.pop('BOT_MCP_KEY', None)
    if not url and not key:
        return []
    if not url or not key:
        raise RuntimeError('missing MCP grant')
    headers = {'Authorization': 'Bearer ' + key}
    response = httpx.post(url + '/tools', headers=headers, trust_env=False, timeout=10)
    response.raise_for_status()

    def build(item):
        def invoke(**arguments):
            try:
                reply = httpx.post(url + '/invoke', json={'id': item['id'], 'arguments': arguments},
                                   headers=headers, trust_env=False, timeout=40)
                reply.raise_for_status()
                return json.dumps(reply.json(), ensure_ascii=False)
            except (httpx.HTTPError, ValueError):
                return 'MCP tool failed or permission withdrawn'

        return StructuredTool.from_function(func=invoke, name=item['id'], args_schema=item['schema'],
                                            description=item['description'], infer_schema=False)

    return [build(item) for item in response.json()]
