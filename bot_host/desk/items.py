"""The Item API of the desk: the host command of a request, and what the browser learns from the answer."""
import json
import socket

ITEM_DEADLINE = 120
ITEM_ANSWER = 1024 * 1024
ITEM_FIELDS = {'id': str, 'title': str, 'state': str, 'prompt': (str, type(None)), 'revision': int,
               'created_at': (int, float), 'updated_at': (int, float)}
ITEM_REQUESTS = {('/items', None): (), ('/item', 'create'): ('key', 'title'), ('/item', 'move'): ('key', 'id', 'revision', 'state')}
ITEM_FAILURES = {'invalid': 400, 'owner': 403, 'unknown_bot': 409, 'stale_selection': 412, 'unavailable': 503, 'no_answer': 504}


def item_command(path, data):
    """The host command of an Item request. Only the exact fields of the API pass; the unit checks what they say."""
    action = data.get('action')
    if action is not None and not isinstance(action, str) or (path, action) not in ITEM_REQUESTS:
        raise ValueError('unknown action')
    fields = ['bot', 'route', 'config_version', *(['action'] if action else []), *ITEM_REQUESTS[path, action]]
    if action == 'move' and 'prompt' in data:
        fields.append('prompt')
    if data.keys() != set(fields):
        raise ValueError('unexpected fields')
    for name in fields:
        if name == 'revision':
            if type(data[name]) is not int or not 0 < data[name] < 10**18:
                raise ValueError('bad revision')
        elif not isinstance(data[name], str):
            raise ValueError('bad field')
        else:
            data[name].encode()
    return [path[1:], *(data[name] for name in fields)]


def shown_item(value):
    """The public fields of one Item. The unit wrote it, so anything else in it stays here."""
    if not isinstance(value, dict) or not all(name in value and not isinstance(value[name], bool) and isinstance(value[name], kind)
                                             for name, kind in ITEM_FIELDS.items()):
        raise ValueError('not an Item')
    return {name: value[name] for name in ITEM_FIELDS}


def ask_items(control, command, session_status):
    """The answer of the host to an Item command, and the status of a session that ended meanwhile.

    The host asks for the session again right before it sends the request and before it gives the answer away.
    After the command left this process, a broken connection can hide a stored change.
    """
    refusal, sent = None, False
    try:
        with socket.socket(socket.AF_UNIX) as client:
            client.settimeout(ITEM_DEADLINE)
            client.connect(control)
            sent = True
            client.sendall(json.dumps(command).encode() + b'\n')
            with client.makefile('rb') as source:
                while (answer := json.loads(source.readline(ITEM_ANSWER))) == {'confirm': True}:
                    refusal = session_status()
                    client.sendall(json.dumps({'confirmed': refusal is None}).encode() + b'\n')
        if not isinstance(answer, dict):
            raise TypeError('not an answer')
    except (OSError, TypeError, ValueError, RecursionError):
        answer = {'failure': 'no_answer' if sent else 'unavailable', 'sent': sent}
    return answer, refusal


def item_answer(path, data, ask):
    """The HTTP status and body of an Item request. `outcome` says whether this request can have changed an Item.

    `ask` takes the host command and returns what `ask_items` returns.
    """
    try:
        command = item_command(path, data)
    except ValueError:
        return 400, {'error': 'invalid', 'outcome': 'unchanged'}
    answer, refusal = ask(command)
    listing = path == '/items'
    if 'answer' in answer:
        found = answer['answer']
        if isinstance(found, dict) and found.keys() == {'error', 'status'}:
            if found['status'] in (409, 422) or found['status'] == 404 and data.get('action') == 'move':
                return found['status'], {'error': 'refused', 'outcome': 'unchanged', 'message': found['error']}
            return 503, {'error': 'unavailable', 'outcome': 'unchanged'}
        try:
            return 200, {'items': [shown_item(item) for item in found]} if listing else {'item': shown_item(found)}
        except (TypeError, ValueError):
            answer = {'failure': 'no_answer', 'sent': True}
    failure = answer.get('failure')
    outcome = 'unchanged' if listing or answer.get('sent') is False else 'unknown'
    if failure == 'session':
        return refusal or 503, {'error': 'session', 'outcome': outcome}
    if failure not in ITEM_FAILURES:
        failure = 'no_answer'
    return ITEM_FAILURES[failure], {'error': failure, 'outcome': outcome}
