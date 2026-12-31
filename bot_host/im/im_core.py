"""Provider-independent half of the IM bridge: its ledger, its Host client and the delivery of replies.

The bridge is a trusted process next to the Host. It commits an authenticated message to its own ledger before the
provider gets an ACK, hands it to the Host with a stable event ID, and sends the reply that the Host stored.
"""
import fcntl
import json
import logging
import os
import socket
import sqlite3
import stat
import threading
import time
from contextlib import contextmanager
from dataclasses import dataclass

MAX_WAITING = 100
MAX_COMMAND = 60_000
REMEMBER_SECONDS = 30 * 86400
OPEN_STATES = ('received', 'accepted')
REVIEW_BATCH = 100
DELETED = 'the Bot was deleted'
UNLISTED = 'the Host has no record of this registration'


class HostError(Exception):
    """The Host answered and refused the command."""


class Full(Exception):
    """A valid message found no free place. It is not stored, so the provider must keep it and offer it again."""


@dataclass
class Outcome:
    """Result of one provider request: sent, refused (nothing was sent), later (not sent, try again) or unknown."""
    status: str
    detail: str = ''
    wait: float = 0


def quiet():
    """Keep credentials and message text out of library logs: the Telegram token is part of every request URL."""
    for name in ('httpx', 'httpcore', 'websockets', 'asyncio', 'Lark'):
        logger = logging.getLogger(name)
        logger.setLevel(logging.CRITICAL + 1)
        logger.disabled = True


def say(message):
    print('im: ' + message, flush=True)


def read_secret(path):
    """Read a credential from a private file of this user."""
    if not isinstance(path, str) or not path.startswith('/'):
        raise ValueError('a credential file needs an absolute path')
    with os.fdopen(os.open(path, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK)) as file:
        details = os.fstat(file.fileno())
        if not stat.S_ISREG(details.st_mode) or details.st_uid != os.getuid() or details.st_mode & 0o077:
            raise ValueError('a credential file must be a regular file of this user with mode 0600')
        value = file.read(4096).strip()
    if not value or not value.isprintable() or ' ' in value:
        raise ValueError('a credential file must hold exactly one value')
    return value


def only_one(path):
    """Hold a lock for this process. Two bridges on one ledger would send a reply twice."""
    handle = os.fdopen(os.open(path, os.O_RDWR | os.O_CREAT | os.O_NOFOLLOW, 0o600), 'a')
    try:
        fcntl.flock(handle, fcntl.LOCK_EX | fcntl.LOCK_NB)
    except OSError as error:
        handle.close()
        raise ValueError('another bridge serves this state directory') from error
    return handle


def clean(text):
    """Replace lone surrogates, which neither SQLite nor a UTF-8 request can carry."""
    return text.encode('utf-16', 'surrogatepass').decode('utf-16', 'replace')


def cut(text, start, limit, weigh):
    """End of the part that begins at start and stays within the limit, after a line break when one is near."""
    size, end = 0, start
    while end < len(text):
        size += weigh(text[end])
        if size > limit:
            break
        end += 1
    if end < len(text):
        newline = text.rfind('\n', start + (end - start) // 2, end)
        if newline >= 0:
            return newline + 1
    return end


def ask(path, command, timeout=15):
    """One command on the Host socket. Repeating a command is safe: the Host deduplicates the event ID.

    In owner mode the Host asks the classic Gateway twice before it answers, with five seconds for each request.
    """
    with socket.socket(socket.AF_UNIX) as client:
        client.settimeout(timeout)
        client.connect(str(path))
        client.sendall(json.dumps(command).encode() + b'\n')
        with client.makefile('rb') as source:
            line = source.readline()
    if not line.endswith(b'\n'):
        raise ValueError('the Host ended its answer early')
    result = json.loads(line)
    if not isinstance(result, dict):
        raise TypeError('unexpected answer of the Host')
    if 'error' in result:
        raise HostError(str(result['error'])[:200])
    return result


def registration_of(binding):
    """The registration ID in an `im-binding` answer of the Host."""
    value = binding.get('registration_id')
    if not isinstance(value, str) or not value:
        raise ValueError('the Host returned no registration ID')
    return value


def registration(path, bot, route):
    return registration_of(ask(path, ['im-binding', bot, route]))


def retire_deleted(ledger, control, binding=None):
    """End every binding, or the given one, whose exact registration the Host reports as deleted. Returns their IDs.

    Only this answer ends a binding. An error, a missing or malformed answer and an unknown registration end nothing.
    """
    bindings, ended = ledger.kept(binding), []
    for start in range(0, len(bindings), REVIEW_BATCH):
        batch = bindings[start:start + REVIEW_BATCH]
        states = ask(control, ['im-registrations', *(row['registration_id'] for row in batch)], timeout=5)['registrations']
        if not isinstance(states, dict) or any(states.get(row['registration_id']) not in ('live', 'deleted', 'unknown') for row in batch):
            raise ValueError('unexpected registration state')
        for row in batch:
            state = states[row['registration_id']]
            if state != 'deleted':
                ledger.note_listing(row, state == 'live')
                continue
            dropped = ledger.retire(row['id'], row['registration_id'])
            if dropped is not None:
                ended.append(row['id'])
                say(f'binding {row["id"]} ended: Bot {row["bot"]} was deleted; dropped {dropped} open messages or replies')
    return ended


class Ledger:
    """im.db. A rollback journal with secure_delete leaves no cleared message text in a WAL or in free pages."""

    def __init__(self, folder):
        folder.mkdir(parents=True, exist_ok=True, mode=0o700)
        self.lock = threading.Lock()
        self.db = sqlite3.connect(folder / 'im.db', check_same_thread=False, isolation_level=None, timeout=2)
        self.db.row_factory = sqlite3.Row
        if self.db.execute('PRAGMA journal_mode=DELETE').fetchone()[0] != 'delete':
            raise RuntimeError('im.db requires a rollback journal')
        self.db.execute('PRAGMA synchronous=EXTRA')
        self.db.execute('PRAGMA secure_delete=ON')
        self.db.executescript('''
            CREATE TABLE IF NOT EXISTS bindings(
                id INTEGER PRIMARY KEY AUTOINCREMENT, provider TEXT NOT NULL, account TEXT NOT NULL,
                sender TEXT NOT NULL, bot TEXT NOT NULL, route TEXT NOT NULL, registration_id TEXT NOT NULL,
                bound_at REAL NOT NULL, state TEXT NOT NULL DEFAULT 'active', problem TEXT);
            CREATE UNIQUE INDEX IF NOT EXISTS one_bot_per_sender ON bindings(provider, account, sender)
                WHERE state != 'retired';
            CREATE UNIQUE INDEX IF NOT EXISTS one_sender_per_bot ON bindings(bot) WHERE state != 'retired';
            CREATE TABLE IF NOT EXISTS events(
                id INTEGER PRIMARY KEY AUTOINCREMENT, event_id TEXT NOT NULL UNIQUE, binding INTEGER NOT NULL,
                received_at REAL NOT NULL, text TEXT, seq INTEGER, state TEXT NOT NULL DEFAULT 'received',
                position INTEGER NOT NULL DEFAULT 0, part_end INTEGER, started REAL, detail TEXT);
            CREATE INDEX IF NOT EXISTS by_binding ON events(binding, state, id);
            CREATE TABLE IF NOT EXISTS listeners(provider TEXT PRIMARY KEY, detail TEXT NOT NULL, since REAL NOT NULL);
        ''')

    def close(self):
        with self.lock:
            self.db.close()

    @contextmanager
    def transaction(self):
        with self.lock, self.db:
            self.db.execute('BEGIN IMMEDIATE')
            yield self.db

    def rows(self, query, *values):
        with self.lock:
            return [dict(row) for row in self.db.execute(query, values)]

    def bind(self, provider, account, sender, bot, route, registration_id):
        with self.transaction() as db:
            try:
                cursor = db.execute('''INSERT INTO bindings(provider,account,sender,bot,route,registration_id,bound_at)
                                       VALUES(?,?,?,?,?,?,?)''',
                                    (provider, account, sender, bot, route, registration_id, time.time()))
            except sqlite3.IntegrityError as error:
                raise ValueError('this sender or this Bot already has a binding; unbind it first') from error
            return cursor.lastrowid

    def unbind(self, binding):
        """Repeating it for a binding that ended with its Bot is no error, because the bridge can be faster than the operator."""
        with self.transaction() as db:
            if db.execute("UPDATE bindings SET state='retired' WHERE id=? AND state!='retired'", (binding,)).rowcount:
                self._abandon(db, binding, 'the binding was removed')
            elif not db.execute('SELECT 1 FROM bindings WHERE id=? AND problem=?', (binding, DELETED)).fetchone():
                raise ValueError('unknown binding')

    def mark_stale(self, binding):
        with self.transaction() as db:
            if db.execute('''UPDATE bindings SET state='stale',problem='the Bot was registered again'
                             WHERE id=? AND state='active' ''', (binding,)).rowcount:
                self._abandon(db, binding, 'the binding is stale')

    def retire(self, binding, registration_id):
        """End the binding of a deleted registration for good and drop its open work, in one transaction.

        Returns the number of dropped messages and replies, or None when the binding had ended already. The event IDs
        stay, so a message that the provider offers again is no new one for a later binding.
        """
        with self.transaction() as db:
            if not db.execute('''UPDATE bindings SET state='retired',problem=? WHERE id=? AND registration_id=?
                                 AND state!='retired' ''', (DELETED, binding, registration_id)).rowcount:
                return None
            return self._abandon(db, binding, DELETED)

    def note_listing(self, row, listed):
        """Show an active binding whose registration the Host does not know. A courier's own problem has precedence."""
        old, new = (UNLISTED, None) if listed else (None, UNLISTED)
        if row['state'] == 'active' and row['problem'] == old:
            with self.transaction() as db:
                db.execute("UPDATE bindings SET problem=? WHERE id=? AND state='active' AND problem IS ?", (new, row['id'], old))

    @staticmethod
    def _abandon(db, binding, reason):
        return db.execute('''UPDATE events SET state='dropped',text=NULL,detail=? WHERE binding=?
                             AND state NOT IN ('delivered','dropped')''', (reason, binding)).rowcount

    def report(self, binding, problem):
        with self.transaction() as db:
            db.execute("UPDATE bindings SET problem=? WHERE id=? AND state='active' AND problem IS NOT ?",
                       (problem, binding, problem))

    def listener(self, provider, detail):
        with self.transaction() as db:
            db.execute('''INSERT INTO listeners VALUES(?,?,?) ON CONFLICT(provider) DO UPDATE
                          SET detail=excluded.detail,since=excluded.since WHERE detail!=excluded.detail''',
                       (provider, detail, time.time()))

    def active(self, binding=None):
        return self.rows("SELECT * FROM bindings WHERE state='active' AND (? IS NULL OR id=?) ORDER BY id", binding, binding)

    def kept(self, binding=None):
        """Bindings that hold their sender and their Bot name: the active and the stale ones, of every account."""
        return self.rows("SELECT * FROM bindings WHERE state!='retired' AND (? IS NULL OR id=?) ORDER BY id", binding, binding)

    def journal(self, provider, account, sender, event_id, text, sent_at):
        """Store a message of a bound sender. The caller may ACK the provider when this returns, whatever it returns.

        sent_at is the earliest time that the provider's timestamp allows. A Telegram second that contains the moment
        of the binding is therefore refused: the message may have been meant for the Bot that was bound before.
        """
        text = clean(text)
        with self.transaction() as db:
            binding = db.execute('''SELECT id,bound_at FROM bindings WHERE provider=? AND account=? AND sender=?
                                    AND state='active' ''', (provider, account, sender)).fetchone()
            if not binding:
                return 'unbound'
            if db.execute('SELECT 1 FROM events WHERE event_id=?', (event_id,)).fetchone():
                return 'duplicate'
            if sent_at < binding['bound_at']:
                return 'older than the binding'
            if not text.strip() or len(json.dumps(text)) > MAX_COMMAND:
                return 'no text, or too much of it'
            waiting = db.execute(f'''SELECT count(*) FROM events WHERE binding=? AND state IN {OPEN_STATES}''',
                                 (binding['id'],)).fetchone()[0]
            if waiting >= MAX_WAITING:
                raise Full('too many messages wait for this Bot')
            db.execute('INSERT INTO events(event_id,binding,received_at,text) VALUES(?,?,?,?)',
                       (event_id, binding['id'], time.time(), text))
            return 'stored'

    def oldest(self, binding, state):
        found = self.rows('SELECT * FROM events WHERE binding=? AND state=? ORDER BY id LIMIT 1', binding, state)
        return found[0] if found else None

    def accepted(self, event, seq):
        """The Host owns the message from here on, so its text leaves this ledger."""
        with self.transaction() as db:
            db.execute("UPDATE events SET state='accepted',seq=?,text=NULL WHERE id=? AND state='received'", (seq, event))

    def claim(self, event, position, part_end, now):
        """Record that a part is about to leave. Returns its end and the time of an earlier unsettled request, or None."""
        with self.transaction() as db:
            row = db.execute('''SELECT events.* FROM events JOIN bindings ON bindings.id=events.binding
                                WHERE events.id=? AND events.state='accepted' AND bindings.state='active' AND position=?''',
                             (event, position)).fetchone()
            if not row:
                return None
            if row['started'] is not None:
                return row['part_end'], row['started']
            db.execute('UPDATE events SET part_end=?,started=? WHERE id=?', (part_end, now, event))
            return part_end, None

    def release(self, event):
        """The first request of this part certainly did not arrive."""
        with self.transaction() as db:
            db.execute("UPDATE events SET part_end=NULL,started=NULL WHERE id=? AND state='accepted'", (event,))

    def advance(self, event, position):
        with self.transaction() as db:
            db.execute("UPDATE events SET position=?,part_end=NULL,started=NULL WHERE id=? AND state='accepted'",
                       (position, event))

    def finish(self, event, state, detail=None):
        with self.transaction() as db:
            db.execute("UPDATE events SET state=?,detail=? WHERE id=? AND state='accepted'", (state, detail, event))

    def settle(self, event, decision):
        """An operator decides about a reply that is unknown or rejected."""
        changes = {
            'arrived': ("state='accepted',position=part_end,part_end=NULL,started=NULL", ('unknown',)),
            'retry': ("state='accepted',part_end=NULL,started=NULL", ('unknown', 'rejected')),
            'drop': ("state='dropped'", ('unknown', 'rejected')),
        }
        change, states = changes[decision]
        with self.transaction() as db:
            marks = ','.join('?' for state in states)
            if not db.execute(f'''UPDATE events SET {change},detail='settled by the operator: {decision}' WHERE id=?
                                  AND state IN ({marks})
                                  AND binding IN (SELECT id FROM bindings WHERE state='active')''',
                              (event, *states)).rowcount:
                raise ValueError('no reply with this ID waits for this decision')

    def forget(self, now):
        """Event IDs outlive every provider redelivery. Older ones only grow the file."""
        with self.transaction() as db:
            db.execute("DELETE FROM events WHERE state IN ('delivered','dropped') AND received_at<?", (now - REMEMBER_SECONDS,))

    def status(self):
        return {
            'listeners': self.rows('SELECT * FROM listeners ORDER BY provider'),
            'bindings': self.rows(f'''SELECT bindings.*,(SELECT count(*) FROM events WHERE binding=bindings.id
                                      AND state IN {OPEN_STATES}) AS waiting
                                      FROM bindings WHERE state!='retired' ORDER BY id'''),
            'attention': self.rows('''SELECT events.id,bot,seq,events.state,detail FROM events
                                      JOIN bindings ON bindings.id=events.binding
                                      WHERE events.state IN ('unknown','rejected') ORDER BY events.id'''),
            'ended': self.rows('''SELECT id,provider,account,sender,bot,route,problem,(SELECT count(*) FROM events
                                  WHERE binding=bindings.id AND detail=problem) AS dropped
                                  FROM bindings WHERE state='retired' AND problem=? ORDER BY id DESC LIMIT 20''', DELETED),
        }


class Channel:
    """What a provider adapter supplies. window is how long it deduplicates a repeated request, in seconds."""
    name = ''
    account = ''
    limit = 0
    window = 0

    def __init__(self, ledger):
        self.ledger = ledger
        self.strangers = set()
        self.crowded = set()
        self.state = None

    def weigh(self, character):
        raise NotImplementedError

    def send(self, sender, text, key):
        raise NotImplementedError

    def listen(self, stop):
        raise NotImplementedError

    def note(self, detail):
        """Record a change of the connection. A poll that ends after the stop changes nothing."""
        if self.state != 'stopped' and detail != self.state:
            self.ledger.listener(self.name, detail)
            self.state = detail
            say(f'{self.name}: {detail}')

    def receive(self, sender, event_id, text, sent_at):
        """Return only when the provider may get its ACK. The log names a sender once and never quotes a message."""
        try:
            outcome = self.ledger.journal(self.name, self.account, sender, event_id, text, sent_at)
        except Full as error:
            if sender not in self.crowded:
                self.crowded.add(sender)
                say(f'{self.name}: holds back messages of {sender}: {error}')
            raise
        if outcome == 'stored':
            self.crowded.discard(sender)
        if outcome == 'unbound':
            if sender not in self.strangers and len(self.strangers) < 100:
                self.strangers.add(sender)
                say(f'{self.name}: ignored sender {sender}, who has no binding')
        elif outcome not in ('stored', 'duplicate'):
            say(f'{self.name}: refused a message of {sender}: {outcome}')
        return outcome


class Courier(threading.Thread):
    """Serves one binding in order: messages to the Host, then the replies to exactly the bound sender."""

    def __init__(self, ledger, channel, binding, control, stop, clock=time.time):
        super().__init__(name=f'courier-{binding["id"]}', daemon=True)
        self.ledger, self.channel, self.binding, self.control = ledger, channel, binding, control
        self.stop, self.clock = stop, clock
        self.failures = self.attempts = self.polls = 0
        self.problem = None if binding['problem'] == UNLISTED else binding['problem']
        self.crashed = True

    def run(self):
        while True:
            delay = self.turn()
            if delay is None or self.stop.wait(delay):
                break
        self.crashed = False

    def turn(self):
        """One pass. Returns the seconds until the next one, or None when the binding ended."""
        problem = None
        try:
            if not self.ledger.active(self.binding['id']):
                return None
            delay = self.step()
        except HostError as error:
            delay, problem = 0, f'the Host refused: {error}'
            if self.deleted() or self.stale():
                return None
        except (OSError, ValueError, KeyError, TypeError, sqlite3.Error) as error:
            delay, problem = 0, f'no usable answer: {type(error).__name__}'
        if problem != self.problem:
            try:
                self.ledger.report(self.binding['id'], problem)
                self.problem = problem
                say(f'binding {self.binding["id"]}: {problem or "the Host answers again"}')
            except sqlite3.Error as error:
                say(f'binding {self.binding["id"]}: ledger unavailable: {type(error).__name__}')
        self.failures = min(self.failures + 1, 6) if problem else 0
        return min(2 ** self.failures, 60) if problem else delay

    def deleted(self):
        """Whether the Host confirms that the refusal is final. Any other refusal can pass, so it keeps the messages."""
        try:
            return bool(retire_deleted(self.ledger, self.control, self.binding['id']))
        except (OSError, ValueError, KeyError, TypeError, HostError, sqlite3.Error):
            return False

    def stale(self):
        """Compare the registration only. A binding is never moved to another one.

        This finds a Bot that was registered again after a delete that left no record, by an earlier release of the Host.
        """
        binding = self.binding
        try:
            if registration(self.control, binding['bot'], binding['route']) == binding['registration_id']:
                return False
            self.ledger.mark_stale(binding['id'])
        except (OSError, ValueError, TypeError, HostError, sqlite3.Error):
            return False
        say(f'binding {binding["id"]} is stale: Bot {binding["bot"]} was registered again')
        return True

    def reply(self, event):
        """Read the stored reply, or None. The Host answers only while the owner and the registration are valid."""
        address = [self.binding[key] for key in ('bot', 'route', 'registration_id')]
        receipt = ask(self.control, ['im-receipt', *address, event['seq']])
        if (receipt['bot'], receipt['seq'], receipt['event_id']) != (self.binding['bot'], event['seq'], event['event_id']):
            raise ValueError('receipt of another message')
        if receipt['reply'] is None:
            return None
        if not isinstance(receipt['reply'], str):
            raise TypeError('unexpected reply')
        return clean(receipt['reply'])

    def step(self):
        address = [self.binding[key] for key in ('bot', 'route', 'registration_id')]
        while event := self.ledger.oldest(self.binding['id'], 'received'):
            answer = ask(self.control, ['im-send', *address, event['event_id'], event['text']])
            if answer['bot'] != self.binding['bot'] or type(answer['seq']) is not int or answer['seq'] < 1:
                raise ValueError('receipt of another Bot')
            self.ledger.accepted(event['id'], answer['seq'])
        event = self.ledger.oldest(self.binding['id'], 'accepted')
        if not event:
            return .5
        reply = self.reply(event)
        if reply is None:
            self.polls = min(self.polls + 1, 5)
            return self.polls
        self.polls = 0
        return self.deliver(event, reply)

    def deliver(self, event, reply):
        """Send the parts that are left. A part whose request may have arrived is never sent again by guessing.

        The caller has just read the reply. Every further part asks the Host again before it is claimed, so a refusal
        leaves that part unclaimed and certainly not sent.
        """
        position, verified = event['position'], True
        while position < len(reply):
            if not verified and self.reply(event) != reply:
                raise ValueError('the stored reply changed')
            verified = True
            if self.stop.is_set():
                return 0
            end = cut(reply, position, self.channel.limit, self.channel.weigh)
            if event['started'] is None and not reply[position:end].strip():
                self.ledger.advance(event['id'], end)
                position = end
                continue
            claim = self.ledger.claim(event['id'], position, end, self.clock())
            if not claim:
                return 0
            end, earlier = claim
            if earlier is not None and not (self.channel.window and 0 <= self.clock() - earlier <= self.channel.window):
                self.unknown(event, 'an earlier request may have arrived')
                return 0
            outcome = self.channel.send(self.binding['sender'], reply[position:end], f'{event["event_id"]}/{position}')
            if outcome.status == 'sent':
                self.ledger.advance(event['id'], end)
                event = dict(event, started=None)
                position, verified = end, False
                self.attempts = 0
                continue
            if outcome.status == 'unknown' and self.channel.window:
                return self.again(outcome)
            if outcome.status == 'later':
                if earlier is None:
                    self.ledger.release(event['id'])
                return self.again(outcome)
            if outcome.status == 'refused' and earlier is None:
                self.ledger.finish(event['id'], 'rejected', outcome.detail)
                say(f'reply {event["id"]} was rejected: {outcome.detail}')
            else:
                self.unknown(event, outcome.detail)
            return 0
        self.ledger.finish(event['id'], 'delivered')
        return 0

    def again(self, outcome):
        self.attempts = min(self.attempts + 1, 6)
        delay = max(outcome.wait, min(2 ** self.attempts, 60))
        say(f'binding {self.binding["id"]}: {outcome.detail}; next attempt in {delay:.0f} s')
        return delay

    def unknown(self, event, detail):
        self.ledger.finish(event['id'], 'unknown', detail)
        say(f'reply {event["id"]} has no known outcome: {detail}')
