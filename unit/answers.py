"""What a chat sees of a model message. The Host and the unit share it, so that a thread keeps what its chat got."""
FLAGS = ('hidden', 'hide_from_ui', 'is_hidden', 'nostream')
CALLS = {'tool_calls': list, 'function_call': dict}
HIDING_TAGS = ('langsmith:hidden', 'langsmith:nostream', 'nostream', 'middleware:summarize')
TEXT = ('text', 'output_text')


def hidden(fields):
    if not isinstance(fields, dict):
        return True
    if any(fields.get(key) for key in (*FLAGS, *CALLS)):
        return True
    tags = fields.get('tags') or []
    return not isinstance(tags, list) or any(tag in tags for tag in HIDING_TAGS)


def visible_text(content):
    if isinstance(content, str):
        return content
    if not isinstance(content, list):
        return ''
    parts = []
    for block in content:
        if isinstance(block, str):
            parts.append(block)
        elif isinstance(block, dict) and block.get('type') in TEXT and not hidden(block) and isinstance(block.get('text'), str):
            parts.append(block['text'])
    return ''.join(parts)


def well_formed(fields):
    """Whether `hidden` can judge these fields, and does not only take the safe side."""
    if not isinstance(fields, dict) or not all(isinstance(fields.get(key), bool | None) for key in FLAGS):
        return False
    tags = fields.get('tags')
    return ((tags is None or isinstance(tags, list) and all(isinstance(tag, str) for tag in tags))
            and all(fields.get(key) is None or isinstance(fields[key], kind) for key, kind in CALLS.items()))


def answer_text(message):
    """The text of an AI message for its chat, or None for a hidden message or a tool call. Never a guess about a malformed one."""
    parts = (message, message.get('additional_kwargs', {}), message.get('response_metadata', {}))
    if not all(map(well_formed, parts)):
        raise RuntimeError('malformed Run-scoped response')
    if any(map(hidden, parts)):
        return None
    content = message.get('content')
    if not isinstance(content, str) and not (isinstance(content, list) and all(
            isinstance(block, str) or isinstance(block, dict) and (
                block.get('type') not in TEXT or isinstance(block.get('text'), str) and well_formed(block)) for block in content)):
        raise RuntimeError('malformed Run-scoped response')
    return visible_text(content)
