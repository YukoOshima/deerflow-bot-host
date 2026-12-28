"""Items of one Bot: durable work records in the database of its own unit.

RFC #9332 names the six states. The transitions and the limits below are choices of this extension.
Nothing here sends a message, starts a Run or sets an alarm.
"""
import hashlib
import json
import re
import time
from uuid import uuid4

TRANSITIONS = {
    'planned': {'in_progress', 'waiting', 'needs_you', 'canceled'},
    'in_progress': {'waiting', 'needs_you', 'done', 'canceled'},
    'waiting': {'in_progress', 'needs_you', 'canceled'},
    'needs_you': {'in_progress', 'waiting', 'canceled'},
    'done': set(),
    'canceled': set(),
}
CLOSED = ('done', 'canceled')
MAX_TITLE = 200
MAX_PROMPT = 500
MAX_OPEN = 100
MAX_PROMPTS = 3
RECENT_CLOSED = 20
ID = re.compile('[0-9a-f]{32}')
KEY = re.compile(r'[A-Za-z0-9._:/-]{1,128}', re.ASCII)
FIELDS = ('id', 'title', 'state', 'prompt', 'revision', 'created_at', 'updated_at')
COLUMNS = ', '.join(FIELDS)
SCHEMA = (
    '''CREATE TABLE IF NOT EXISTS bot_unit_items(
        id TEXT PRIMARY KEY, title TEXT NOT NULL,
        state TEXT NOT NULL CHECK(state IN ('planned', 'in_progress', 'waiting', 'needs_you', 'done', 'canceled')),
        prompt TEXT, revision INTEGER NOT NULL, created_at REAL NOT NULL, updated_at REAL NOT NULL,
        CHECK((state = 'needs_you') = (prompt IS NOT NULL)))''',
    '''CREATE TABLE IF NOT EXISTS bot_unit_item_requests(
        key TEXT PRIMARY KEY, digest TEXT NOT NULL, result TEXT NOT NULL, created_at REAL NOT NULL)''',
)


class Refused(ValueError):
    """The request changed nothing. `status` is the HTTP status that says why."""

    def __init__(self, status, detail):
        super().__init__(detail)
        self.status = status


def require_durable(conn):
    """Read both levels back on the connection that writes, inside its transaction, where neither can change."""
    journal, synchronous = (conn.exec_driver_sql(f'PRAGMA {name}').scalar() for name in ('journal_mode', 'synchronous'))
    if (journal, synchronous) != ('wal', 2):
        raise Refused(503, f'Items need WAL and synchronous FULL; this connection reports {journal} and {synchronous}')


def text(value, name, limit):
    if not isinstance(value, str) or not value.strip() or len(value) > limit or '\0' in value:
        raise Refused(422, f'{name} must be a text of 1 to {limit} characters')
    try:
        value.encode()
    except UnicodeEncodeError:
        raise Refused(422, f'{name} is not valid Unicode') from None
    return value


def item(row):
    return dict(zip(FIELDS, row, strict=True))


def count(conn, condition):
    return conn.exec_driver_sql(f'SELECT count(*) FROM bot_unit_items WHERE {condition}').scalar()


def create(conn, now, title):
    text(title, 'title', MAX_TITLE)
    if count(conn, f'state NOT IN {CLOSED}') >= MAX_OPEN:
        raise Refused(409, f'this Bot already has {MAX_OPEN} open Items')
    created = item((uuid4().hex, title, 'planned', None, 1, now, now))
    conn.exec_driver_sql(f'INSERT INTO bot_unit_items({COLUMNS}) VALUES(?,?,?,?,?,?,?)', tuple(created.values()))
    return created


def move(conn, now, id, revision, state, prompt=None):
    if not isinstance(id, str) or not ID.fullmatch(id) or type(revision) is not int or not isinstance(state, str) or state not in TRANSITIONS:
        raise Refused(422, 'a move needs the id of an Item, its current revision and one of the six states')
    if state == 'needs_you':
        text(prompt, 'prompt', MAX_PROMPT)
    elif prompt is not None:
        raise Refused(422, 'only needs_you takes a prompt')
    row = conn.exec_driver_sql(f'SELECT {COLUMNS} FROM bot_unit_items WHERE id=?', (id,)).fetchone()
    if not row:
        raise Refused(404, 'unknown Item')
    current = item(row)
    if current['revision'] != revision:
        raise Refused(409, f'stale revision: the Item is at {current["revision"]}')
    if state not in TRANSITIONS[current['state']]:
        raise Refused(409, f'an Item cannot go from {current["state"]} to {state}')
    if state == 'needs_you' and count(conn, "state = 'needs_you'") >= MAX_PROMPTS:
        raise Refused(409, f'{MAX_PROMPTS} Items already wait for an answer')
    moved = {**current, 'state': state, 'prompt': prompt, 'revision': revision + 1, 'updated_at': now}
    changed = conn.exec_driver_sql(
        'UPDATE bot_unit_items SET state=?, prompt=?, revision=?, updated_at=? WHERE id=? AND revision=? AND state=?',
        (state, prompt, revision + 1, now, id, revision, current['state']))
    if changed.rowcount != 1:
        raise Refused(409, 'the Item changed at the same time')
    return moved


ACTIONS = {'create': (create, {'title'}, set()), 'move': (move, {'id', 'revision', 'state'}, {'prompt'})}


def apply(conn, request):
    """Run one change in the transaction that the caller commits. The same key and request give the first result again."""
    if not isinstance(request.get('key'), str) or not KEY.fullmatch(request['key']):
        raise Refused(422, 'key must have 1 to 128 letters, digits or . _ : / -')
    arguments = {name: value for name, value in request.items() if name not in ('key', 'action')}
    action = request.get('action')
    if not isinstance(action, str) or action not in ACTIONS:
        raise Refused(422, 'action must be create or move')
    change, required, optional = ACTIONS[action]
    if not required <= arguments.keys() <= required | optional:
        raise Refused(422, f'{action} takes {", ".join(sorted(required | optional))}')
    digest = hashlib.sha256(json.dumps([action, arguments], sort_keys=True).encode()).hexdigest()
    conn.exec_driver_sql('BEGIN IMMEDIATE')
    require_durable(conn)
    for statement in SCHEMA:
        conn.exec_driver_sql(statement)
    recorded = conn.exec_driver_sql('SELECT digest, result FROM bot_unit_item_requests WHERE key=?', (request['key'],)).fetchone()
    if recorded:
        if recorded[0] != digest:
            raise Refused(409, 'this key belongs to another request')
        return json.loads(recorded[1])
    now = time.time()
    result = change(conn, now, **arguments)
    conn.exec_driver_sql('INSERT INTO bot_unit_item_requests VALUES(?,?,?,?)', (request['key'], digest, json.dumps(result), now))
    return result


def listing(conn):
    """Every open Item, oldest first, then the Items that closed last. Reading creates no table."""
    if not conn.exec_driver_sql("SELECT 1 FROM sqlite_master WHERE type='table' AND name='bot_unit_items'").fetchone():
        return []
    rows = conn.exec_driver_sql(f'''SELECT {COLUMNS} FROM bot_unit_items
                                   WHERE state NOT IN {CLOSED} OR id IN (
                                       SELECT id FROM bot_unit_items WHERE state IN {CLOSED}
                                       ORDER BY updated_at DESC, id LIMIT {RECENT_CLOSED})
                                   ORDER BY state IN {CLOSED},
                                            CASE WHEN state IN {CLOSED} THEN -updated_at ELSE created_at END, id''')
    return [item(row) for row in rows]
