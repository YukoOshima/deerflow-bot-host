"""What the page can ask the desk. Everything that differs between two operations is in this table."""
from collections.abc import Mapping
from dataclasses import dataclass, field

CHAT = {'bot': str, 'route': str}
PROFILE = {'display_name': str, 'instructions': str, 'policy': dict}
SELECTION = {**CHAT, 'config_version': str}
MOVE = {**SELECTION, 'action': 'move', 'key': str, 'id': str, 'revision': int, 'state': str}
PICTURE_LIMIT = 32768


@dataclass(frozen=True, kw_only=True)
class Operation:
    shapes: tuple[dict, ...] = ({},)  # every body that it takes: exactly these fields, each of this type or with this value
    # The page asks for the list and the history again and again. A desk that hangs must not hide a changed account for long.
    # The Next.js proxy gives up after 30 silent seconds, so the catalog has less. An Item can wait behind a running turn;
    # the page waits 60 seconds for it, and this route ends a little earlier, so that the page still gets an answer.
    wait: float
    body_limit: int = 8192
    lost: bool = False  # after it was sent, a missing answer is 504 and not 503: the desk can have done the work
    refusals: Mapping[int, tuple[int, str]] = field(default_factory=dict)  # a status of the desk with a meaning of its own here
    stream: bool = False
    state_only: bool = False  # the browser gets only the state of the access
    item: bool = False  # a refusal has an outcome and the reason of the desk
    changes_item: bool = False


# A desk from before one of these operations answers 404, and one that cannot do it 501.
NO_ACCESS_ROUTE = {404: (501, 'unsupported'), 501: (501, 'unsupported')}
NO_FILES = {404: (404, 'unsupported'), 501: (501, 'unsupported')}
OPERATIONS = {
    'bots': Operation(wait=6),
    'history': Operation(shapes=(CHAT,), wait=6),
    'send': Operation(shapes=({**CHAT, 'id': str, 'text': str},), wait=15),
    'stream': Operation(shapes=({**CHAT, 'seq': int, 'run_id': str},), wait=15, stream=True),
    'options': Operation(wait=25),
    'access': Operation(wait=15, refusals=NO_ACCESS_ROUTE, state_only=True),
    'connect': Operation(wait=25, refusals=NO_ACCESS_ROUTE, state_only=True, lost=True),
    'create': Operation(shapes=({'id': str, **PROFILE},), wait=25, body_limit=PICTURE_LIMIT, lost=True, refusals={422: (422, 'limit')}),
    'update': Operation(shapes=({**SELECTION, **PROFILE},), wait=25, body_limit=PICTURE_LIMIT, lost=True),
    'delete': Operation(shapes=(CHAT,), wait=15, lost=True),
    'retry': Operation(shapes=({**CHAT, 'retry_token': str},), wait=15, lost=True),
    'files': Operation(shapes=(CHAT,), wait=15, refusals=NO_FILES),
    'file': Operation(shapes=({**CHAT, 'path': str},), wait=25, refusals={404: (404, 'missing'), 413: (413, 'large'), 501: (501, 'unsupported')}),
    'items': Operation(shapes=(SELECTION,), wait=55, lost=True, item=True),
    'item': Operation(shapes=({**SELECTION, 'action': 'create', 'key': str, 'title': str}, MOVE, {**MOVE, 'prompt': str}), wait=55, lost=True,
                      refusals={404: (404, 'refused'), 422: (422, 'refused')}, item=True, changes_item=True),
}
