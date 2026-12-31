"""What the browser gets when the desk refused, or gave no usable answer."""
import json

from fastapi.responses import JSONResponse

# The desk's 401 becomes 403: the page's fetch leaves for /login on every 401, and the Gateway has just accepted this session.
REFUSALS = {400: (400, 'invalid'), 401: (403, 'session'), 403: (403, 'no_access'), 409: (409, 'conflict'), 412: (412, 'stale'),
            413: (400, 'invalid')}
STATES = ('ready', 'needed', 'closed')
FAILURE_LIMIT = 8192
ITEM_ERRORS = ('invalid', 'session', 'owner', 'refused', 'unknown_bot', 'stale_selection', 'unavailable', 'no_answer')


def refusal(status, code, detail=None):
    """`code` marks an answer of this route. The Gateway's own 409, for a page of another account, has none."""
    return JSONResponse({'code': code, **(detail or {})}, status, headers={'Cache-Control': 'no-store'})


def unanswered(operation, sent):
    """The refusal for a desk that gave no usable answer. `outcome` says whether an Item can have changed."""
    code = 'no_answer' if sent and operation.lost else 'unavailable'
    outcome = 'unknown' if sent and operation.changes_item else 'unchanged'
    return refusal(504 if code == 'no_answer' else 503, code, {'error': code, 'outcome': outcome} if operation.item else None)


async def item_reason(operation, upstream):
    """The outcome, and what a refused Item keeps of the desk's own words: only a text that the unit wrote for its owner."""
    status, body = upstream.status_code, bytearray()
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
        return {'outcome': 'unchanged' if not operation.changes_item or status in (400, 404, 413, 422) else 'unknown'}
    return {'error': error, 'outcome': outcome,
            **({'message': message.encode(errors='replace').decode()} if error == 'refused' and isinstance(message, str) else {})}


async def refused(operation, upstream):
    """The refusal of the desk in the words of this route."""
    status = upstream.status_code
    known = operation.refusals.get(status) or REFUSALS.get(status) or (
        (504, 'no_answer') if operation.lost and status != 503 else (503, 'unavailable'))
    return refusal(*known, await item_reason(operation, upstream) if operation.item else None)


def access_state(answer):
    """The state only: whatever else a desk answers here stays out of the browser."""
    try:
        state = json.loads(answer)['state']
    except (KeyError, RecursionError, TypeError, ValueError):
        return None
    return state if state in STATES else None
