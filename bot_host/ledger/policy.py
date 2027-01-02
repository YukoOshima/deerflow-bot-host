"""What a Bot may use and how it looks: the rules for the policy in its profile."""
import base64
import re

TOOLS = ('read_file', 'write_file', 'memory_add', 'memory_search', 'external_write', 'connector_call', 'bash')


def valid_avatar(avatar):
    if avatar in ('bot', 'fox', 'cat', 'panda', 'owl', 'rocket', 'star', 'leaf'):
        return True
    if not isinstance(avatar, str):
        return False
    if re.fullmatch('(circle|square|hexagon|drop|cloud|pill):(red|orange|yellow|green|teal|blue|purple|pink|gray)', avatar):
        return True
    prefix = 'data:image/jpeg;base64,'
    if not avatar.startswith(prefix):
        return False
    encoded = avatar[len(prefix):]
    if len(encoded) > 16 * 1024:
        return False
    try:
        image = base64.b64decode(encoded, validate=True)
    except ValueError:
        return False
    return (image.startswith(b'\xff\xd8') and image.endswith(b'\xff\xd9')
            and base64.b64encode(image).decode() == encoded)


def catalog_id(value, prefix):
    return isinstance(value, str) and value.startswith(prefix) and len(prefix) < len(value) <= 256 and value.isprintable()


def validate_policy(policy):
    if not isinstance(policy, dict) or policy.keys() - {'mcp'} != {'avatar', 'model', 'skills', 'tools'}:
        raise ValueError('bad policy')
    if not valid_avatar(policy['avatar']) or not (policy['model'] in ('default', 'fixture', 'host') or catalog_id(policy['model'], 'deerflow:')):
        raise ValueError('bad avatar or model')
    for key in ('skills', 'tools', 'mcp'):
        values = policy.get(key, [])
        if (not isinstance(values, list) or len(values) > 64 or not all(isinstance(item, str) for item in values)
                or len(set(values)) != len(values)):
            raise ValueError(f'bad {key}')
    if not set(policy['tools']).issubset(TOOLS):
        raise ValueError('bad tools')
    if any(item not in ('summarize', 'translate', 'plan') and not catalog_id(item, 'skill:') for item in policy['skills']):
        raise ValueError('bad skills')
    if any(not re.fullmatch('mcp_[a-zA-Z0-9_-]{1,60}', name) for name in policy.get('mcp', [])):
        raise ValueError('bad mcp')
