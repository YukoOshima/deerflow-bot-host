"""Read-only projection of a single Gateway Run for the Bot desk."""
import json
import re

MAX_FRAME = 1024 * 1024


def frames(response):
    """Parse the Gateway's one-data-line format, never buffering oversized state snapshots."""
    line = bytearray()
    overflow = False
    event = data = cursor = None
    for chunk in response.iter_bytes():
        pieces = chunk.split(b'\n')
        for index, piece in enumerate(pieces):
            if len(line) + len(piece) > MAX_FRAME:
                overflow = True
            if not overflow:
                line.extend(piece)
            if index == len(pieces) - 1:
                break
            if overflow:
                if event != b'values':
                    raise ValueError('oversize stream frame')
            elif line in (b'', b'\r'):
                if event:
                    yield event, data, cursor
                event = data = cursor = None
            elif line.startswith(b'event: '):
                if event is not None:
                    raise ValueError('duplicate event field')
                event = bytes(line[7:]).rstrip(b'\r')
            elif line.startswith(b'data: ') and event in (b'metadata', b'messages', b'messages-tuple'):
                if data is not None:
                    raise ValueError('duplicate data field')
                data = bytes(line[6:])
            elif line.startswith(b'id: '):
                if cursor is not None:
                    raise ValueError('duplicate event id')
                cursor = bytes(line[4:]).rstrip(b'\r')
            elif line.startswith(b': heartbeat'):
                yield b'heartbeat', None, None
            line.clear()
            overflow = False


def hidden(fields):
    if not isinstance(fields, dict):
        return True
    if any(fields.get(key) for key in ('hidden', 'hide_from_ui', 'is_hidden', 'nostream', 'tool_calls', 'function_call')):
        return True
    tags = fields.get('tags') or []
    return not isinstance(tags, list) or any(tag in tags for tag in ('langsmith:hidden', 'langsmith:nostream', 'nostream', 'middleware:summarize'))


def visible_text(content):
    if isinstance(content, str):
        return content
    if not isinstance(content, list):
        return ''
    parts = []
    for block in content:
        if isinstance(block, str):
            parts.append(block)
        elif (isinstance(block, dict) and block.get('type') in ('text', 'output_text')
              and not hidden(block) and isinstance(block.get('text'), str)):
            parts.append(block['text'])
    return ''.join(parts)


def visible(payload):
    if not isinstance(payload, list) or len(payload) != 2:
        return
    message, context = payload
    if not isinstance(message, dict) or not isinstance(context, dict):
        return
    if context.get('langgraph_node') != 'model' or context.get('ls_model_type') != 'chat':
        return
    if not re.fullmatch('model:[a-zA-Z0-9_-]+', str(context.get('checkpoint_ns'))):
        return
    if message.get('type') not in ('AIMessageChunk', 'ai') or not isinstance(message.get('id'), str) or not message['id']:
        return
    if any(message.get(key) for key in ('tool_call_chunks', 'invalid_tool_calls', 'tool_call_id', 'name')):
        return
    if any(hidden(fields) for fields in (context, message, message.get('additional_kwargs', {}), message.get('response_metadata', {}))):
        return
    if content := visible_text(message.get('content')):
        return message['id'], message['type'], content


def encode(event, payload):
    return f'event: {event}\ndata: {json.dumps(payload)}\n\n'.encode()


def follow(client, thread, run_id):
    """Join with GET only. Never forward raw Gateway bytes or replay thread values."""
    if not all(re.fullmatch('[a-zA-Z0-9_-]{1,128}', value) for value in (thread, run_id)):
        raise ValueError('invalid stream identity')
    identity = {'thread_id': thread, 'run_id': run_id}
    bound = partial = False
    messages = {}
    with client.stream('GET', f'/api/threads/{thread}/runs/{run_id}/stream', follow_redirects=False) as response:
        response.raise_for_status()
        if response.headers.get('content-type', '').split(';')[0] != 'text/event-stream':
            raise ValueError('not a Run stream')
        for event, data, cursor in frames(response):
            if event == b'heartbeat':
                yield b': heartbeat\n\n'
                continue
            if event == b'end':
                yield encode('end', None)
                return
            if event in (b'gap', b'error'):
                return
            if event == b'metadata' and data is None:
                raise ValueError('missing Run metadata')
            if data is None:
                continue
            try:
                payload = json.loads(data)
            except (ValueError, RecursionError):
                raise ValueError('invalid stream payload') from None
            if event == b'metadata':
                if bound or not isinstance(payload, dict) or any(payload.get(key) != value for key, value in identity.items()):
                    raise ValueError('mismatched Run stream')
                bound = True
                yield encode('metadata', identity)
            elif part := visible(payload):
                if not bound:
                    if not cursor or not re.fullmatch(rb'[0-9]+-[1-9][0-9]*', cursor):
                        continue
                    partial = bound = True
                    yield encode('metadata', {**identity, 'partial': True})
                source_id, kind, text = part
                if source_id in messages and kind == 'ai':
                    continue
                if len(messages) >= 256 and source_id not in messages:
                    raise ValueError('too many model messages')
                local_id = messages.setdefault(source_id, f'{run_id}-{len(messages)}')
                yield encode('messages', [{'type': 'AIMessageChunk', 'id': local_id, 'content': text}, {'partial': True} if partial else {}])
