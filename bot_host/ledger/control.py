import hashlib
import hmac
import json
import re
import secrets
import sqlite3
import threading
import time
from contextlib import contextmanager
from dataclasses import dataclass
from typing import Literal

from bot_host.ledger import cron, schema
from bot_host.ledger.policy import validate_policy
from bot_host.ledger.schema import OWNER, VOLUME_IDENTITY
from bot_host.units.connector_proxy import WRITE_METHODS, path_allowed
from bot_host.units.root_files import exclusive

MAX_ATTEMPTS = 3
MAX_BOTS = 20  # for each account of owner mode; the page of the extension names this number
MAX_CRONS = 32
MAX_WAITS = 32
OPEN_WAIT_SECONDS = 7 * 86400
MAX_WAIT_SECONDS = 366 * 86400
OUTCOMES = ('completed', 'failed')
MAX_RECEIPT_TEXT = 4000
GRANT_POLICIES = ('auto', 'ask', 'deny')
TURN_MODES = ('normal', 'read_only')
CLIENT_ID = re.compile('[0-9a-f]{8}(-[0-9a-f]{4}){3}-[0-9a-f]{12}')
EXTERNAL_THREAD = re.compile('ext-[0-9a-f]{32}')
EXTERNAL_FAILURE = 'Sorry, I could not answer this message.'
# Every route that reaches a live Bot, with its audience: `owner`, or the thread of one external conversation.
ROUTES = '''(SELECT bot, route, registration_id, 'owner' AS audience FROM bots WHERE NOT deleting
    UNION ALL SELECT externals.bot, externals.route, externals.registration_id, externals.thread FROM externals
        JOIN bots USING(bot, registration_id) WHERE NOT deleting) AS routes'''


def owner_thread(bot):
    """The thread of the owner's own conversation inside the unit."""
    return 'bot-' + bot


class StaleProfile(ValueError):
    pass


class BotLimit(ValueError):
    """The account has as many Bots as it may have. Nothing was stored."""


class EventConflict(ValueError):
    """An event ID came back with another text. The stored message stays as it is."""


class InvalidReceipt(ValueError):
    """A Worker receipt that no repeat can make acceptable."""


def worker_message(item, outcome, text):
    """The message of a Worker receipt: one JSON object, in which the text of the Worker stays a string.

    It depends on these three values only, so the same receipt is always the same message.
    """
    if not isinstance(item, str) or not re.fullmatch('[0-9a-f]{32}', item):
        raise InvalidReceipt('item must be the id of an Item')
    if outcome not in OUTCOMES:
        raise InvalidReceipt('outcome must be completed or failed')
    if not isinstance(text, str) or not text.strip() or len(text) > MAX_RECEIPT_TEXT or '\0' in text:
        raise InvalidReceipt(f'text must have 1 to {MAX_RECEIPT_TEXT} characters')
    try:
        text.encode()
    except UnicodeEncodeError:
        raise InvalidReceipt('text is not valid Unicode') from None
    return json.dumps({'worker_receipt': {'item': item, 'outcome': outcome, 'text': text}}, ensure_ascii=False)


@dataclass(frozen=True)
class Delivery:
    status: Literal['accepted', 'rejected_before_send', 'unknown']
    provider_id: str | None = None


class Control:
    def __init__(self, root, *, cloud=None, owned=False, snapshots=None, recover=True):
        """Lock and open the ledger. `recover` settles what an earlier host left open, and only a starting host may do that.

        An operator command passes False: it proves nothing about the other Bots, and must see a boot that did not end.
        """
        root.mkdir(parents=True, exist_ok=True, mode=0o700)
        self.owner = exclusive(root / '.control.lock')
        self.lock = threading.Lock()
        self.db = sqlite3.connect(root / 'control.db', check_same_thread=False, isolation_level=None)
        self.db.row_factory = sqlite3.Row
        self.db.execute('PRAGMA journal_mode=WAL')
        self.db.execute('PRAGMA synchronous=FULL')
        if self.db.execute('PRAGMA journal_mode').fetchone()[0] != 'wal' or self.db.execute('PRAGMA synchronous').fetchone()[0] != 2:
            raise RuntimeError('control.db requires WAL and FULL')
        self.db.execute('PRAGMA secure_delete=ON')  # deleted mail must not stay in free pages
        schema.create(self.db)
        self.naming_key = bytes.fromhex(self.db.execute('SELECT key FROM naming').fetchone()['key'])
        try:
            schema.migrate(self.db, self.transaction, owned)
        except ValueError:
            self.close()
            raise
        if snapshots and self.db.execute('SELECT 1 FROM snapshots WHERE bucket!=? OR endpoint IS NOT ?', snapshots).fetchone():
            self.close()
            raise ValueError('snapshot bucket or endpoint differs from that of the registered Bots')
        self.owned = owned
        self.cloud = cloud
        if self.db.execute('''SELECT 1 FROM bots LEFT JOIN cloud_units USING(bot)
                              WHERE cloud_units.target IS NOT ?''', (cloud,)).fetchone():
            self.close()
            raise ValueError('cloud target differs from the registered units')
        if recover:
            # This process is the only owner, so a request that was in progress belongs to a host that stopped,
            # and so does every unit that it had admitted.
            self.db.execute("UPDATE intents SET state='unknown', detail='the host stopped during the request' WHERE state='sending'")
            self.db.execute('UPDATE bots SET boot=NULL')
            self.db.execute('DELETE FROM externals WHERE registration_id NOT IN (SELECT registration_id FROM bots)')
        self._truncate_wal()

    def _truncate_wal(self):
        return not self.db.execute('PRAGMA wal_checkpoint(TRUNCATE)').fetchone()[0]

    def close(self):
        with self.lock:
            self.db.close()
        self.owner.close()

    @contextmanager
    def transaction(self):
        with self.lock, self.db:
            self.db.execute('BEGIN IMMEDIATE')
            yield self.db

    @staticmethod
    def _profile(db, bot, display_name, instructions, policy):
        if (not isinstance(display_name, str) or not display_name.strip() or len(display_name) > 64
                or re.search(r'[\x00-\x1f\x7f]', display_name)):
            raise ValueError('bad display name')
        if not isinstance(instructions, str) or len(instructions) > 1500 or '\x00' in instructions:
            raise ValueError('bad instructions')
        if policy is not None:
            validate_policy(policy)
        latest = db.execute('SELECT revision,display_name,instructions FROM personas WHERE bot=? ORDER BY revision DESC LIMIT 1',
                            (bot,)).fetchone()
        identity = display_name.strip(), instructions.strip()
        if not latest or latest[1:] != identity:
            db.execute('INSERT INTO personas VALUES(?,?,?,?)', (bot, latest[0] + 1 if latest else 1, *identity))
        db.execute('INSERT OR REPLACE INTO profiles(bot,display_name,instructions,policy,version) VALUES(?,?,?,?,?)',
                   (bot, *identity, json.dumps(policy) if policy is not None else None, secrets.token_hex(16)))

    @staticmethod
    def _config_version(row):
        """An opaque version of one Bot. It names one registration and one write of its whole profile, so none returns.

        It is a digest, because the registration ID itself is the secret of an IM binding.
        """
        return hashlib.sha256(f'{row["registration_id"]}:{row["version"] or ""}'.encode()).hexdigest()

    def config_versions(self):
        with self.lock:
            return {row['bot']: self._config_version(row) for row in self.db.execute(
                'SELECT bot,registration_id,version FROM bots LEFT JOIN profiles USING(bot) WHERE NOT deleting')}

    def personas(self, bot):
        with self.lock:
            return [dict(row) for row in self.db.execute('''SELECT revision,display_name,instructions FROM personas
                                                           WHERE bot=? ORDER BY revision''', (bot,))]

    def enroll(self, account, token_file):
        """Let an account own Bots. The token stays in its file, outside control.db."""
        with self.transaction() as db:
            db.execute('INSERT OR REPLACE INTO owners VALUES(?,?)', (account, token_file))

    def token_file(self, account):
        with self.lock:
            row = self.db.execute('SELECT token_file FROM owners WHERE account=?', (account,)).fetchone()
            return row['token_file'] if row else None

    def account(self, bot):
        with self.lock:
            row = self.db.execute('SELECT account FROM bots WHERE bot=?', (bot,)).fetchone()
            return row['account'] if row else None

    def registration_id(self, bot):
        """The registration that has the name now, also while it is being deleted."""
        with self.lock:
            row = self.db.execute('SELECT registration_id FROM bots WHERE bot=?', (bot,)).fetchone()
            return row['registration_id'] if row else None

    def selection(self, bot, route, account):
        """The registration ID and configuration version of the live Bot that a desk of this account selected, or None."""
        with self.lock:
            row = self.db.execute('''SELECT registration_id,version FROM bots LEFT JOIN profiles USING(bot)
                                     WHERE bot=? AND route=? AND account IS ? AND NOT deleting''', (bot, route, account)).fetchone()
            return (row['registration_id'], self._config_version(row)) if row else None

    @staticmethod
    def _bound(db, bot, route, registration_id):
        """The audience of the one registration that an adapter bound to. A Bot registered again under the same names is another one."""
        row = all(isinstance(field, str) and field for field in (bot, route, registration_id)) and db.execute(
            f'SELECT audience FROM {ROUTES} WHERE bot=? AND route=? AND registration_id=?', (bot, route, registration_id)).fetchone()
        if not row:
            raise ValueError('unknown binding')
        return row['audience']

    @classmethod
    def _bound_owner(cls, db, bot, route, registration_id):
        """The same for what only the owner's side may do. An external conversation has no Worker and no wait."""
        if cls._bound(db, bot, route, registration_id) != OWNER:
            raise ValueError('unknown binding')

    def check_binding(self, bot, route, registration_id):
        with self.lock:
            self._bound(self.db, bot, route, registration_id)

    def binding(self, bot, route):
        """The registration that an adapter pins. `external` marks the route of an external conversation."""
        with self.lock:
            row = self.db.execute(f'SELECT registration_id,audience FROM {ROUTES} WHERE bot=? AND route=?', (bot, route)).fetchone()
            if not row:
                raise ValueError('unknown binding')
            return {'registration_id': row['registration_id'], **({'external': True} if row['audience'] != OWNER else {})}

    def register(self, bot, route, display_name=None, instructions='', policy=None, *, account=None):
        with self.transaction() as db:
            self._register(db, bot, route, display_name, instructions, policy, account)

    def _register(self, db, bot, route, display_name, instructions, policy, account):
        if not re.fullmatch('[a-z][a-z0-9-]{0,39}', bot) or not isinstance(route, str) or not route:
            raise ValueError('bad bot or route')
        if display_name is None and (instructions or policy is not None):
            raise ValueError('missing display name')
        if self.owned != (account is not None):
            raise ValueError('owner mode registers a Bot for an account, and local mode never does')
        if account is not None and not db.execute('SELECT 1 FROM owners WHERE account=?', (account,)).fetchone():
            raise PermissionError('the owner is not enrolled')
        # A Bot that is still being deleted counts, because its unit and its files still exist.
        if account is not None and db.execute('SELECT count(*) FROM bots WHERE account=?', (account,)).fetchone()[0] >= MAX_BOTS:
            raise BotLimit(f'an account has at most {MAX_BOTS} Bots')
        if db.execute(f'SELECT 1 FROM {ROUTES} WHERE route=? AND audience!=?', (route, OWNER)).fetchone():
            raise ValueError('route in use')
        db.execute('INSERT INTO bots(bot,route,account,registration_id) VALUES(?,?,?,?)',
                   (bot, route, account, secrets.token_hex(32)))
        if display_name is not None:
            self._profile(db, bot, display_name, instructions, policy)
        if self.cloud is not None:
            db.execute('INSERT INTO cloud_units(bot,target,unit) VALUES(?,?,?)', (bot, self.cloud, secrets.token_hex(16)))

    def _creation(self, account, client_id):
        """The Bot ID, the route and the record key of a creation that a client named.

        The digest is keyed with a secret of this ledger and covers the account. So nobody can compute the names of a
        Bot from a client ID, and two accounts that use the same client ID get two unrelated Bots.
        """
        if not isinstance(client_id, str) or not CLIENT_ID.fullmatch(client_id):
            raise ValueError('bad client ID')
        names, request = (hmac.new(self.naming_key, json.dumps([kind, account, client_id]).encode(), 'sha256').hexdigest()
                          for kind in ('names', 'request'))
        return 'bot-' + names[:32], 'desk-' + names[32:], request

    @staticmethod
    def _creation_content(registration_id, display_name, instructions, policy):
        return hashlib.sha256(json.dumps([registration_id, display_name.strip(), instructions.strip(), policy], sort_keys=True).encode()).hexdigest()

    def _repeated(self, db, request, profile):
        """Whether this creation is already done. Its record stays after a delete, so the client ID never makes a second Bot."""
        row = db.execute('''SELECT creations.registration_id, content, deleting FROM creations LEFT JOIN bots USING(registration_id)
                            WHERE request=?''', (request,)).fetchone()
        if not row:
            return False
        if row['deleting'] != 0:
            raise ValueError('the Bot of this client ID was deleted')
        if row['content'] != self._creation_content(row['registration_id'], *profile):
            raise ValueError('client ID reused with different content')
        return True

    def created(self, client_id, display_name, instructions, policy=None, *, account=None):
        with self.lock:
            return self._repeated(self.db, self._creation(account, client_id)[2], (display_name, instructions, policy))

    def create(self, client_id, display_name, instructions, policy=None, *, account=None):
        """Register a Bot under names that follow from the client ID. An exact repeat changes nothing and returns the same names.

        The content is compared with that of the first request, so a repeat that arrives after an edit is still one.
        """
        bot, route, request = self._creation(account, client_id)
        with self.transaction() as db:
            if not self._repeated(db, request, (display_name, instructions, policy)):
                self._register(db, bot, route, display_name, instructions, policy, account)
                registration_id = db.execute('SELECT registration_id FROM bots WHERE bot=?', (bot,)).fetchone()['registration_id']
                db.execute('INSERT INTO creations VALUES(?,?,?)',
                           (request, registration_id, self._creation_content(registration_id, display_name, instructions, policy)))
        return {'bot': bot, 'route': route}

    def add_external(self, bot, route):
        """Give one external conversation, a group or a person other than the owner, a route of its own to the Bot.

        The route decides the audience of its messages, and nothing in a message can. The thread is random, so no
        participant can choose it, and it stays the same for this registration. Repeating the command changes nothing.
        """
        if not isinstance(route, str) or not route:
            raise ValueError('bad route')
        with self.transaction() as db:
            row = db.execute('SELECT registration_id FROM bots WHERE bot=? AND NOT deleting', (bot,)).fetchone()
            if not row:
                raise ValueError('unknown bot')
            taken = db.execute(f'SELECT bot,audience FROM {ROUTES} WHERE route=?', (route,)).fetchone()
            if taken and (taken['bot'] != bot or taken['audience'] == OWNER):
                raise ValueError('route in use')
            thread = taken['audience'] if taken else 'ext-' + secrets.token_hex(16)
            # REPLACE: a host from before this table can have deleted the Bot of an earlier row.
            db.execute('INSERT OR REPLACE INTO externals VALUES(?,?,?,?)', (route, bot, row['registration_id'], thread))
        return {'bot': bot, 'route': route, 'thread': thread}

    def externals(self, bot):
        with self.lock:
            return [dict(row) for row in self.db.execute(
                f'SELECT route,audience AS thread FROM {ROUTES} WHERE bot=? AND audience!=? ORDER BY route', (bot, OWNER))]

    def update(self, bot, route, display_name, instructions, policy, *, blocked=False, version=None):
        """Replace the whole profile. With a version, only if nobody wrote it or registered the Bot again since that version."""
        if not isinstance(route, str) or policy is None:
            raise ValueError('missing route or policy')
        with self.transaction() as db:
            if version is not None:
                current = db.execute('''SELECT registration_id,version FROM bots LEFT JOIN profiles USING(bot)
                                        WHERE bot=? AND NOT deleting''', (bot,)).fetchone()
                if not current or self._config_version(current) != version:
                    raise StaleProfile('the profile changed since this version')
            if not db.execute('''SELECT 1 FROM bots WHERE bot=? AND route=? AND NOT deleting
                                 AND boot IS NULL AND (tail=ack OR ?)''', (bot, route, blocked)).fetchone():
                raise ValueError('unknown route or bot not stopped with empty queue')
            self._profile(db, bot, display_name, instructions, policy)

    def cloud_unit(self, bot):
        with self.lock:
            return self.db.execute('SELECT unit,volume FROM cloud_units WHERE bot=?', (bot,)).fetchone()

    def volume_identity(self, bot):
        with self.lock:
            return self.db.execute(f'SELECT {",".join(VOLUME_IDENTITY)} FROM cloud_units WHERE bot=?', (bot,)).fetchone()

    @staticmethod
    def _complete_identity(volume, identity):
        found = volume, *identity
        if len(found) != 1 + len(VOLUME_IDENTITY) or not all(isinstance(value, str) and value for value in found):
            raise RuntimeError('incomplete cloud volume identity')
        return found

    def bind_volume(self, unit, volume, identity):
        """Register a volume with its whole identity, once. Every later call must bring the same values."""
        found = self._complete_identity(volume, identity)
        columns = 'volume', *VOLUME_IDENTITY
        with self.transaction() as db:
            row = db.execute(f'SELECT {",".join(columns)} FROM cloud_units WHERE unit=?', (unit,)).fetchone()
            if row and all(value is None for value in row):
                db.execute(f'UPDATE cloud_units SET {",".join(f"{column}=?" for column in columns)} WHERE unit=?', (*found, unit))
            elif not row or tuple(row) != found:
                raise RuntimeError('cloud volume identity changed')

    def reconcile_volume(self, unit, volume, identity):
        """Complete a registration that has only a volume name, with values that an operator confirmed. Never replaces an identity."""
        found = self._complete_identity(volume, identity)
        with self.transaction() as db:
            if db.execute(f'''UPDATE cloud_units SET {",".join(f"{column}=?" for column in VOLUME_IDENTITY)}
                              WHERE unit=? AND volume=? AND {" AND ".join(f"{column} IS NULL" for column in VOLUME_IDENTITY)}
                              AND NOT EXISTS(SELECT 1 FROM restores WHERE restores.bot=cloud_units.bot)''',
                          (*found[1:], unit, volume)).rowcount != 1:
                raise RuntimeError('the registration is not one of a volume name alone')

    def restoration(self, bot):
        """The unfinished restore of a lost cloud volume, or None. While there is one, the Bot can neither boot nor be forgotten."""
        with self.lock:
            row = self.db.execute('SELECT operation,epoch,lost_volume,claim,volume,volume_uid FROM restores WHERE bot=?', (bot,)).fetchone()
            return dict(row) if row else None

    @staticmethod
    def _refuse_restoration(db, bot):
        if db.execute('SELECT 1 FROM restores WHERE bot=?', (bot,)).fetchone():
            raise RuntimeError('a restore of the Bot is unfinished')

    def issue_generation(self, bot):
        with self.transaction() as db:
            self._refuse_restoration(db, bot)
            binding = db.execute('''SELECT cloud_units.unit FROM bots LEFT JOIN cloud_units USING(bot)
                                    WHERE bot=? AND NOT deleting''', (bot,)).fetchone()
            if not binding:
                raise ValueError('unknown or deleting Bot')
            db.execute('INSERT OR IGNORE INTO generations VALUES(?,?,0,0)', (bot, binding['unit'] or secrets.token_hex(16)))
            db.execute('UPDATE generations SET issued=issued+1 WHERE bot=?', (bot,))
            row = db.execute('SELECT unit,issued,confirmed FROM generations WHERE bot=?', (bot,)).fetchone()
            return dict(row)

    def generation(self, bot):
        """The unit of a Bot with its last issued and last confirmed epoch, or None before the first boot."""
        with self.lock:
            row = self.db.execute('SELECT unit,issued,confirmed FROM generations WHERE bot=?', (bot,)).fetchone()
            return dict(row) if row else None

    def confirm_generation(self, bot, generation):
        with self.transaction() as db:
            if db.execute('''UPDATE generations SET confirmed=issued WHERE bot=? AND unit=? AND issued=?
                             AND confirmed<issued AND EXISTS(SELECT 1 FROM bots WHERE bot=? AND NOT deleting)''',
                          (bot, generation['unit'], generation['issued'], bot)).rowcount != 1:
                raise RuntimeError('stale boot generation')

    def plan_snapshot(self, bot, bucket, endpoint):
        """The state that a snapshot of a stopped, idle Bot must still have when it is recorded, or None if it has work.

        The target is stored before the first upload, so that a delete finds the objects of an interrupted one.
        """
        with self.transaction() as db:
            row = db.execute('''SELECT unit,issued AS epoch,tail,alarm_rev FROM bots JOIN generations USING(bot)
                                WHERE bot=? AND NOT deleting AND boot IS NULL AND tail=imported AND tail=ack
                                AND issued=confirmed
                                AND NOT EXISTS(SELECT 1 FROM alarms WHERE alarms.bot=bots.bot AND due<=?)''',
                             (bot, time.time())).fetchone()
            if not row:
                return None
            db.execute('INSERT OR IGNORE INTO snapshots(bot,unit,bucket,endpoint) VALUES(?,?,?,?)',
                       (bot, row['unit'], bucket, endpoint))
            if not db.execute('SELECT 1 FROM snapshots WHERE bot=? AND unit=? AND bucket=? AND endpoint IS ?',
                              (bot, row['unit'], bucket, endpoint)).fetchone():
                raise ValueError('snapshot target changed')
            return dict(row)

    def record_snapshot(self, bot, plan, manifest):
        """Compare and set: the snapshot counts only if no message, alarm change, boot or delete came since the plan."""
        if manifest['epoch'] != plan['epoch']:
            raise ValueError('the manifest names another epoch')
        with self.transaction() as db:
            return db.execute('''UPDATE snapshots SET epoch=?,manifest=?,tail=?,alarm_rev=? WHERE bot=? AND unit=?
                AND EXISTS(SELECT 1 FROM bots JOIN generations USING(bot) WHERE bots.bot=snapshots.bot
                           AND NOT deleting AND boot IS NULL AND tail=? AND imported=tail AND ack=tail AND alarm_rev=?
                           AND generations.unit=snapshots.unit AND issued=? AND confirmed=issued
                           AND NOT EXISTS(SELECT 1 FROM alarms WHERE alarms.bot=bots.bot AND due<=?))''',
                              (plan['epoch'], json.dumps(manifest), plan['tail'], plan['alarm_rev'], bot, plan['unit'],
                               plan['tail'], plan['alarm_rev'], plan['epoch'], time.time())).rowcount == 1

    def snapshot(self, bot):
        """Where the snapshots of a Bot are, and the epoch recorded last. None: nothing was ever uploaded for it."""
        with self.lock:
            row = self.db.execute('SELECT unit,bucket,endpoint,epoch FROM snapshots WHERE bot=?', (bot,)).fetchone()
            return dict(row) if row else None

    def begin_boot(self, bot):
        """Admit the unit that starts now, in place of any earlier one. Returns its boot ID, or None for an unknown Bot.

        The ID is random, so that of a Bot which was deleted and registered again matches no earlier one.
        """
        boot = secrets.token_hex(8)
        with self.transaction() as db:
            return boot if db.execute('UPDATE bots SET boot=? WHERE bot=?', (boot, bot)).rowcount else None

    def end_boot(self, bot):
        """No unit of the Bot is admitted from this commit on."""
        with self.transaction() as db:
            db.execute('UPDATE bots SET boot=NULL WHERE bot=?', (bot,))

    def begin_delete(self, bot, route=None):
        """Fence the Bot in one transaction: no ingress, alarm, dispatch or reply after this commit."""
        with self.transaction() as db:
            if db.execute('UPDATE bots SET deleting=1 WHERE bot=? AND (? IS NULL OR route=?)', (bot, route, route)).rowcount != 1:
                raise ValueError('unknown bot')
            db.execute('DELETE FROM alarms WHERE bot=?', (bot,))
            db.execute('DELETE FROM crons WHERE bot=?', (bot,))
            db.execute('DELETE FROM waits WHERE bot=?', (bot,))
            db.execute('DELETE FROM grants WHERE bot=?', (bot,))
            db.execute('DELETE FROM connectors WHERE bot=?', (bot,))
            db.execute('DELETE FROM externals WHERE bot=?', (bot,))
            db.execute('DELETE FROM profiles WHERE bot=?', (bot,))
            db.execute('DELETE FROM personas WHERE bot=?', (bot,))
            db.execute('DELETE FROM run_personas WHERE bot=?', (bot,))
            db.execute("UPDATE creations SET content='' WHERE registration_id=(SELECT registration_id FROM bots WHERE bot=?)", (bot,))

    def deleting(self, bot):
        with self.lock:
            row = self.db.execute('SELECT deleting FROM bots WHERE bot=?', (bot,)).fetchone()
            return bool(row and row['deleting'])

    def finish_delete(self, bot):
        """Forget the Bot. The catalog row goes last, after its text left the WAL, so an interrupted delete resumes."""
        with self.transaction() as db:
            if not db.execute('SELECT 1 FROM bots WHERE bot=? AND deleting', (bot,)).fetchone():
                raise ValueError('not deleting')
            self._refuse_restoration(db, bot)
            for table in ('mail', 'orphans', 'alarms', 'crons', 'waits', 'intents', 'grants', 'connectors', 'generations', 'externals'):
                db.execute(f'DELETE FROM {table} WHERE bot=?', (bot,))
        with self.lock:
            if not self._truncate_wal():
                raise RuntimeError('another reader keeps deleted rows in the control.db WAL')
        with self.transaction() as db:
            db.execute('DELETE FROM cloud_units WHERE bot=? AND EXISTS(SELECT 1 FROM bots WHERE bot=? AND deleting)', (bot, bot))
            now = time.time()
            db.execute('''INSERT INTO retired_snapshots(unit,bucket,endpoint,retired,clean)
                          SELECT unit,bucket,endpoint,?,? FROM snapshots JOIN bots USING(bot) WHERE bot=? AND deleting''', (now, now, bot))
            db.execute('DELETE FROM snapshots WHERE bot=? AND EXISTS(SELECT 1 FROM bots WHERE bot=? AND deleting)', (bot, bot))
            db.execute('''INSERT OR IGNORE INTO retired_registrations
                          SELECT registration_id,? FROM bots WHERE bot=? AND deleting''', (now, bot))
            db.execute('DELETE FROM bots WHERE bot=? AND deleting', (bot,))
        with self.lock:
            self._truncate_wal()  # best effort: only the name and route remain, until the next start at the latest

    def registration_states(self, registration_ids):
        """Tell an IM adapter whether each registration is `live`, `deleted` or `unknown`.

        A delete cannot be taken back, so a registration counts as deleted from its fence on. The row of the Bot proves
        that until the transaction that removes it leaves a permanent record in its place. The record holds no Bot name,
        and its ID belongs to no later Bot. `unknown` proves nothing: an earlier release deleted Bots without a record.
        """
        with self.lock:
            return {row['registration_id']: row['state'] for row in self.db.execute(
                '''SELECT asked.value AS registration_id,
                          CASE WHEN bots.deleting OR gone.registration_id IS NOT NULL THEN 'deleted'
                               WHEN bots.bot IS NOT NULL THEN 'live' ELSE 'unknown' END AS state
                   FROM json_each(?) AS asked LEFT JOIN bots ON bots.registration_id=asked.value
                   LEFT JOIN retired_registrations AS gone ON gone.registration_id=asked.value''',
                (json.dumps(registration_ids),))}

    def retired_snapshots(self):
        """The snapshot prefixes of deleted Bots. A record holds no Bot name, and its random unit belongs to no later Bot."""
        with self.lock:
            return [dict(row) for row in self.db.execute('SELECT * FROM retired_snapshots ORDER BY retired,unit')]

    def record_sweep(self, unit):
        with self.transaction() as db:
            db.execute('UPDATE retired_snapshots SET clean=? WHERE unit=?', (time.time(), unit))

    def forget_retired(self, unit):
        """The operator takes over a prefix. No sweep starts for it after this commit."""
        with self.transaction() as db:
            if not db.execute('DELETE FROM retired_snapshots WHERE unit=?', (unit,)).rowcount:
                raise ValueError('unknown retired snapshot prefix')

    def _catalog(self, registration_id=None):
        with self.lock:
            return [{**{key: value for key, value in dict(row).items() if key != 'alarm_rev'},
                     'policy': json.loads(row['policy']) if row['policy'] is not None else None}
                    for row in self.db.execute('''SELECT bots.*, profiles.policy,
                coalesce(profiles.display_name,'') AS display_name, coalesce(profiles.instructions,'') AS instructions,
                (SELECT min(due) FROM alarms WHERE alarms.bot=bots.bot) AS alarm FROM bots LEFT JOIN profiles USING(bot)
                WHERE ? IS NULL OR registration_id=?''', (registration_id, registration_id))]

    def catalog(self):
        return self._catalog()

    def roster(self):
        """The name, registration and next alarm of every Bot, also while it is being deleted. It reads no profile."""
        with self.lock:
            return [dict(row) for row in self.db.execute('''SELECT bot,registration_id,
                (SELECT min(due) FROM alarms WHERE alarms.bot=bots.bot) AS alarm FROM bots''')]

    def registration(self, registration_id):
        """The catalog row of one registration, also while it is being deleted. None after that, even if the name is in use again."""
        return next(iter(self._catalog(registration_id)), None)

    @staticmethod
    def _status_query(condition):
        """Each Bot with its profile and the version of that same profile. A Bot that is being deleted shows no profile."""
        return f'''SELECT bots.*, profiles.policy, profiles.version,
            coalesce(profiles.display_name,'') AS display_name, coalesce(profiles.instructions,'') AS instructions,
            (SELECT min(due) FROM alarms WHERE alarms.bot=bots.bot) AS alarm
            FROM bots LEFT JOIN profiles ON profiles.bot=bots.bot AND NOT bots.deleting WHERE {condition}'''

    def _status_row(self, row):
        return {**{key: value for key, value in dict(row).items() if key not in ('alarm_rev', 'version')},
                'policy': json.loads(row['policy']) if row['policy'] is not None else None,
                'config_version': None if row['deleting'] else self._config_version(row)}

    def status(self):
        """Every Bot for the operator, with its unsettled writes, and the last snapshot epoch of each Bot that has a target.

        The number of queries does not depend on the number of Bots, and one lock covers them all.
        """
        with self.lock:
            rows = self.db.execute(self._status_query('1')).fetchall()
            unsettled = self.db.execute("SELECT bot,resource FROM intents WHERE state='unknown' ORDER BY bot,seq,rowid").fetchall()
            epochs = {row['bot']: row['epoch'] for row in self.db.execute('SELECT bot,epoch FROM snapshots')}
        fenced = {}
        for write in unsettled:
            fenced.setdefault(write['bot'], []).append(write['resource'])
        return [{**self._status_row(row), 'fenced': fenced.get(row['bot'], [])} for row in rows], epochs

    def desk_status(self, account):
        """The Bots of one account, or those of local mode for None, in one query. The secret of an IM binding stays here."""
        with self.lock:
            rows = self.db.execute(self._status_query('bots.account IS ?'), (account,)).fetchall()
        return [{key: value for key, value in self._status_row(row).items() if key != 'registration_id'} for row in rows]

    @staticmethod
    def _accept(db, bot, source, event_id, text, audience, *, mode='normal'):
        """Queue one message with its audience, which nothing changes afterwards."""
        if mode not in TURN_MODES:
            raise ValueError(f'bad turn mode: {mode}')
        if not event_id or not text.strip():
            raise ValueError('empty event')
        if audience != OWNER:  # two conversations can use the same event ID, and neither may get the message of the other
            source, event_id = 'external', f'{audience}/{event_id}'
        existing = db.execute('SELECT seq,text FROM mail WHERE bot=? AND source=? AND event_id=?',
                              (bot, source, event_id)).fetchone()
        if existing:
            if existing['text'] != text:
                raise EventConflict('event id reused with different content')
            return existing['seq']
        seq = db.execute('UPDATE bots SET tail=tail+1 WHERE bot=? RETURNING tail', (bot,)).fetchone()[0]
        db.execute('INSERT INTO mail(bot,seq,source,event_id,text,attempt,audience,mode) VALUES(?,?,?,?,?,1,?,?)',
                   (bot, seq, source, event_id, text, audience, mode))
        return seq

    def accept(self, route, event_id, text, *, source='im', target=None, expected_bot=None, registration_id=None):
        """Queue an event once. A new webhook event ends the waits for its rule in the same transaction; a repeat ends none.

        The registered route decides the audience, in this transaction. An external conversation takes IM messages only.
        """
        if source not in ('im', 'web', 'webhook'):
            raise ValueError('unknown ingress source')
        with self.transaction() as db:
            if registration_id is not None:
                self._bound(db, expected_bot, route, registration_id)
            rows = db.execute(f'''SELECT bot,tail,audience,coalesce(display_name,'') AS display_name FROM {ROUTES}
                                JOIN bots USING(bot) LEFT JOIN profiles USING(bot) WHERE routes.route=?''', (route,)).fetchall()
            if len(rows) > 1:
                raise ValueError('ambiguous route: two conversations have it')
            row = rows[0] if rows else None
            if (not row or (expected_bot is not None and row['bot'] != expected_bot) or (source != 'im' and row['audience'] != OWNER)
                    or (target is not None and (row['bot'], row['display_name']) != target)):
                raise ValueError('unknown route')
            bot = row['bot']
            seq = self._accept(db, bot, source, event_id, text, row['audience'])
            if source == 'webhook' and seq > row['tail']:
                self._match_waits(db, bot, event_id.partition(':')[0], seq)
        return {'bot': bot, 'seq': seq}

    def accept_worker_receipt(self, bot, route, registration_id, item, outcome, text):
        """Queue how the work on an Item ended. An Item has one receipt, whoever sends it, because its ID is the event ID.

        This changes no Item: Items live in the database of the unit, which shares no transaction with this one.
        """
        message = worker_message(item, outcome, text)
        with self.transaction() as db:
            self._bound_owner(db, bot, route, registration_id)
            return {'bot': bot, 'seq': self._accept(db, bot, 'worker', item, message, OWNER)}

    def schedule(self, bot, event_id, due, text, *, mode='normal'):
        if mode not in TURN_MODES:
            raise ValueError(f'bad turn mode: {mode}')
        with self.transaction() as db:
            if not db.execute('SELECT 1 FROM bots WHERE bot=? AND NOT deleting', (bot,)).fetchone() or not event_id or not text.strip():
                raise ValueError('bad alarm')
            if db.execute("SELECT 1 FROM mail WHERE bot=? AND source='alarm' AND event_id=?", (bot, event_id)).fetchone():
                raise ValueError('alarm already fired')
            db.execute('INSERT INTO alarms(bot,event_id,due,text,mode) VALUES(?,?,?,?,?)', (bot, event_id, due, text, mode))
            db.execute('UPDATE bots SET alarm_rev=alarm_rev+1 WHERE bot=?', (bot,))

    @staticmethod
    def _crons(db, bot):
        return db.execute('''SELECT name,expression,text,due,rule,crons.mode FROM crons JOIN alarms
                             ON alarms.bot=crons.bot AND alarms.event_id=crons.rule
                             WHERE crons.bot=? ORDER BY name''', (bot,)).fetchall()

    @staticmethod
    def _describe_cron(row):
        mode = row['mode'] or 'normal'
        return {'name': row['name'], 'expression': row['expression'], 'text': row['text'],
                'next': cron.timestamp(row['due']), **({'mode': mode} if mode != 'normal' else {})}

    def add_cron(self, bot, name, expression, text, *, mode='normal'):
        """Send the text at every match of a UTC cron expression.

        The next occurrence is a row in `alarms` under a random rule ID, so everything that looks at alarms sees it.
        Repeating the same command changes nothing.
        """
        if mode not in TURN_MODES:
            raise ValueError(f'bad turn mode: {mode}')
        if not isinstance(name, str) or not re.fullmatch('[a-z][a-z0-9-]{0,39}', name):
            raise ValueError('bad cron name')
        if not isinstance(text, str) or not text.strip():
            raise ValueError('bad cron text')
        schedule = cron.parse(expression)
        due = schedule.following(time.time())
        with self.transaction() as db:
            if not db.execute('SELECT 1 FROM bots WHERE bot=? AND NOT deleting', (bot,)).fetchone():
                raise ValueError('unknown bot')
            rows = {row['name']: row for row in self._crons(db, bot)}
            if known := rows.get(name):
                if (known['expression'], known['text'], known['mode'] or 'normal') != (schedule.expression, text, mode):
                    raise ValueError('cron name in use: cancel it first')
                return self._describe_cron(known)
            if len(rows) >= MAX_CRONS:
                raise ValueError(f'a Bot has at most {MAX_CRONS} crons')
            rule = secrets.token_hex(16)
            db.execute('INSERT OR REPLACE INTO crons(bot,name,expression,rule,mode) VALUES(?,?,?,?,?)',
                       (bot, name, schedule.expression, rule, mode))
            db.execute('INSERT INTO alarms(bot,event_id,due,text,mode) VALUES(?,?,?,?,?)', (bot, rule, due, text, mode))
            db.execute('UPDATE bots SET alarm_rev=alarm_rev+1 WHERE bot=?', (bot,))
        return {'name': name, 'expression': schedule.expression, 'text': text, 'next': cron.timestamp(due),
                **({'mode': mode} if mode != 'normal' else {})}

    def crons(self, bot):
        with self.lock:
            return [self._describe_cron(row) for row in self._crons(self.db, bot)]

    def cancel_cron(self, bot, name):
        """End a rule. An occurrence that is already in the queue stays there."""
        with self.transaction() as db:
            row = db.execute('DELETE FROM crons WHERE bot=? AND name=? RETURNING rule', (bot, name)).fetchone()
            if not row:
                raise ValueError('unknown cron')
            db.execute('DELETE FROM alarms WHERE bot=? AND event_id=?', (bot, row['rule']))
            db.execute('UPDATE bots SET alarm_rev=alarm_rev+1 WHERE bot=?', (bot,))

    @staticmethod
    def _waits(db, bot):
        return db.execute('''SELECT name,hook,seconds,rule,text,due FROM waits JOIN alarms
                             ON alarms.bot=waits.bot AND alarms.event_id=waits.rule
                             WHERE waits.bot=? ORDER BY name''', (bot,)).fetchall()

    @staticmethod
    def _describe_wait(row):
        return {'name': row['name'], 'webhook': row['hook'], 'text': row['text'],
                'deadline': time.strftime('%Y-%m-%dT%H:%M:%SZ', time.gmtime(row['due']))}

    @staticmethod
    def _drop_wait(db, bot, rule):
        db.execute('DELETE FROM waits WHERE bot=? AND rule=?', (bot, rule))
        db.execute('DELETE FROM alarms WHERE bot=? AND event_id=?', (bot, rule))
        db.execute('UPDATE bots SET alarm_rev=alarm_rev+1 WHERE bot=?', (bot,))

    def _end_wait(self, db, bot, name, rule, text, event_seq=None):
        """Queue the only message that a wait ever sends, and remove the wait. The caller holds the transaction."""
        outcome = {'wait': name, 'match_confirmed': event_seq is not None}
        if event_seq is not None:
            outcome['event_seq'] = event_seq
        self._accept(db, bot, 'wait', name, json.dumps(outcome) + '\n' + text, OWNER)
        self._drop_wait(db, bot, rule)

    def _match_waits(self, db, bot, hook, event_seq):
        """End the waits for this webhook rule. One whose deadline has passed is left to `fire_due`."""
        now = time.time()
        for wait in self._waits(db, bot):
            if wait['hook'] == hook and wait['due'] > now:
                self._end_wait(db, bot, wait['name'], wait['rule'], wait['text'], event_seq)

    def add_wait(self, bot, name, hook, text, seconds=OPEN_WAIT_SECONDS, *, route, registration_id):
        """Send the text once: with the first new event of a webhook rule, or at the deadline without one.

        The deadline is a row in `alarms` under a random rule ID, like the next occurrence of a cron. The message has
        the name as its event ID, so a name that sent its message is never used again. Repeating the same command
        before that changes nothing and keeps the first deadline.
        """
        if not isinstance(name, str) or not re.fullmatch('[a-z][a-z0-9-]{0,39}', name):
            raise ValueError('bad wait name')
        if not isinstance(text, str) or not text.strip():
            raise ValueError('bad wait text')
        if not isinstance(hook, str) or not re.fullmatch('[0-9a-f]{32}', hook):
            raise ValueError('bad webhook rule')
        if type(seconds) is not int or not 0 < seconds <= MAX_WAIT_SECONDS:
            raise ValueError(f'a wait takes 1 to {MAX_WAIT_SECONDS} seconds')
        with self.transaction() as db:
            self._bound_owner(db, bot, route, registration_id)
            rows = {row['name']: row for row in self._waits(db, bot)}
            if known := rows.get(name):
                if (known['hook'], known['text'], known['seconds']) != (hook, text, seconds):
                    raise ValueError('wait name in use: cancel it first')
                return self._describe_wait(known)
            if ended := db.execute("SELECT seq FROM mail WHERE bot=? AND source='wait' AND event_id=?", (bot, name)).fetchone():
                raise ValueError(f'the wait already ended with message {ended["seq"]}: use a new name')
            if len(rows) >= MAX_WAITS:
                raise ValueError(f'a Bot has at most {MAX_WAITS} waits')
            rule = secrets.token_hex(16)
            db.execute('INSERT INTO waits VALUES(?,?,?,?,?)', (bot, name, hook, seconds, rule))
            db.execute("INSERT INTO alarms(bot,event_id,due,text,mode) VALUES(?,?,?,?,'normal')", (bot, rule, time.time() + seconds, text))
            db.execute('UPDATE bots SET alarm_rev=alarm_rev+1 WHERE bot=?', (bot,))
            return self._describe_wait(next(row for row in self._waits(db, bot) if row['name'] == name))

    def waits(self, bot):
        with self.lock:
            return [self._describe_wait(row) for row in self._waits(self.db, bot)]

    def cancel_wait(self, bot, name):
        """End a wait without a message. If its message is already in the queue, there is no wait to cancel."""
        with self.transaction() as db:
            row = db.execute('SELECT rule FROM waits WHERE bot=? AND name=?', (bot, name)).fetchone()
            if not row:
                raise ValueError('unknown wait')
            self._drop_wait(db, bot, row['rule'])

    def fire_due(self):
        """Queue everything that is due, and move each cron to its next match after now, in one transaction.

        A cron has at most one unanswered message, so neither downtime nor a held queue lets its missed occurrences pile up.
        """
        now = time.time()
        with self.transaction() as db:
            alarms = db.execute('''SELECT alarms.*,expression,waits.name AS wait FROM alarms
                                   LEFT JOIN crons ON crons.bot=alarms.bot AND crons.rule=alarms.event_id
                                   LEFT JOIN waits ON waits.bot=alarms.bot AND waits.rule=alarms.event_id
                                   WHERE due<=? ORDER BY due,crons.name,waits.name,alarms.event_id''', (now,)).fetchall()
            for alarm in alarms:
                bot, event_id = alarm['bot'], alarm['event_id']
                if alarm['wait'] is not None:
                    self._end_wait(db, bot, alarm['wait'], event_id, alarm['text'])
                    continue
                if alarm['expression'] is None:
                    self._accept(db, bot, 'alarm', event_id, alarm['text'], OWNER, mode=alarm['mode'] or 'normal')
                    db.execute('DELETE FROM alarms WHERE bot=? AND event_id=?', (bot, event_id))
                else:
                    if not db.execute('''SELECT 1 FROM bots JOIN mail USING(bot) WHERE bot=? AND seq>ack
                                         AND source='cron' AND event_id GLOB ?''', (bot, event_id + ':*')).fetchone():
                        self._accept(db, bot, 'cron', f'{event_id}:{int(alarm["due"])}', alarm['text'], OWNER,
                                     mode=alarm['mode'] or 'normal')
                    db.execute('UPDATE alarms SET due=? WHERE bot=? AND event_id=?',
                               (cron.parse(alarm['expression']).following(now), bot, event_id))
                db.execute('UPDATE bots SET alarm_rev=alarm_rev+1 WHERE bot=?', (bot,))

    @staticmethod
    def _thread(row):
        """The thread of a message. Only the exact audience `owner` leads to that of the owner.

        A row without a known audience, for example one that an older host queued, gets a thread of its own.
        """
        if row['audience'] == OWNER:
            return owner_thread(row['bot'])
        if row['audience'] and EXTERNAL_THREAD.fullmatch(row['audience']):
            return row['audience']
        return 'ext-' + hashlib.sha256(f'{row["registration_id"]}/{row["seq"]}'.encode()).hexdigest()[:32]

    def pending(self, bot):
        """The next message with its thread, and the route that asked, or None if no conversation may get the reply."""
        with self.lock:
            row = self.db.execute(f'''SELECT mail.*,routes.route,bots.registration_id FROM bots JOIN mail USING(bot)
                LEFT JOIN {ROUTES} ON routes.bot=mail.bot AND routes.audience=mail.audience
                WHERE mail.bot=? AND seq=ack+1 AND NOT deleting''', (bot,)).fetchone()
            return {**dict(row), 'thread': self._thread(row)} if row else None

    def history(self, route, expected_bot=None):
        """The last messages of the owner's route. Those of external conversations are not among them."""
        with self.lock:
            rows = self.db.execute('''SELECT seq,source,text,reply,run_id FROM mail JOIN bots USING(bot)
                                      WHERE route=? AND NOT deleting AND (? IS NULL OR bot=?) AND audience=?
                                      ORDER BY seq DESC LIMIT 50''', (route, expected_bot, expected_bot, OWNER)).fetchall()
            turns = [dict(row) for row in reversed(rows)]
            for turn in turns:
                if not turn['run_id'] or turn['reply'] is not None:
                    del turn['run_id']
            return turns

    def receipt(self, bot, seq, *, route=None, registration_id=None):
        """One message with its reply. With a route, only a message of that conversation."""
        with self.lock:
            asked = None
            if route is not None or registration_id is not None:
                asked = self._bound(self.db, bot, route, registration_id)
            row = self.db.execute('SELECT * FROM mail WHERE bot=? AND seq=?', (bot, seq)).fetchone()
            if not row or asked not in (None, row['audience']):
                raise ValueError('unknown receipt')
            receipt = dict(row)
            if row['source'] == 'external':
                receipt['event_id'] = row['event_id'].partition('/')[2]
            receipt['run_personas'] = [dict(link) for link in self.db.execute(
                'SELECT attempt,run_id,revision FROM run_personas WHERE bot=? AND seq=? ORDER BY attempt', (bot, seq))]
            return receipt

    def prepare_admission(self, bot, seq, attempt):
        with self.transaction() as db:
            revision = db.execute('SELECT coalesce(max(revision),0) FROM personas WHERE bot=?', (bot,)).fetchone()[0]
            changed = db.execute('''UPDATE mail SET admission_revision=? WHERE bot=? AND seq=? AND attempt=?
                AND run_id IS NULL AND (admission_revision IS NULL OR admission_revision=?)
                AND seq=(SELECT ack+1 FROM bots WHERE bot=? AND NOT deleting)''',
                                 (revision, bot, seq, attempt, revision, bot))
            if changed.rowcount != 1:
                raise ValueError('stale admission or persona changed before import; reconcile before retry')

    def record_import(self, bot, seq, run_id, attempt=1, interrupted=False):
        with self.transaction() as db:
            updated = db.execute('UPDATE bots SET imported=? WHERE bot=? AND ack=? AND tail>=? AND NOT deleting',
                                 (seq, bot, seq-1, seq))
            db.execute('''INSERT INTO run_personas SELECT bot,seq,attempt,?,
                          coalesce(admission_revision,(SELECT max(revision) FROM personas WHERE bot=mail.bot),0)
                          FROM mail WHERE bot=? AND seq=? AND attempt=? AND run_id IS NULL''', (run_id, bot, seq, attempt))
            match = db.execute('''UPDATE mail SET run_id=?, shutdown_run=CASE
                WHEN run_id IS NOT NULL THEN shutdown_run
                WHEN shutdown_run='' AND ? THEN ? END WHERE bot=? AND seq=? AND attempt=?
                AND (run_id IS NULL OR run_id=?) AND NOT EXISTS(SELECT 1 FROM orphans WHERE run_id=?)''',
                               (run_id, interrupted, run_id, bot, seq, attempt, run_id, run_id))
            if not run_id or updated.rowcount != 1 or match.rowcount != 1:
                raise ValueError('out-of-order import or changed Run')

    def operator_retry(self, bot, route):
        """Give the blocked queue head a new attempt. The route is that of the owner or of the conversation that waits."""
        with self.transaction() as db:
            event = db.execute(f'''SELECT seq,attempt,run_id FROM bots JOIN mail USING(bot)
                                   WHERE bot=? AND boot IS NULL AND NOT deleting AND seq=ack+1 AND reply IS NULL
                                   AND EXISTS(SELECT 1 FROM {ROUTES} WHERE routes.bot=mail.bot AND routes.route=?
                                              AND routes.audience IN (?,mail.audience))''', (bot, route, OWNER)).fetchone()
            if not event:
                raise ValueError('no matching blocked turn')
            if event['run_id']:
                db.execute('INSERT INTO orphans VALUES(?,?,?,?)', (bot, event['seq'], event['attempt'], event['run_id']))
            db.execute('UPDATE mail SET attempt=max(1,attempt)+1,run_id=NULL,admission_revision=NULL,shutdown_run=NULL WHERE bot=? AND seq=?',
                       (bot, event['seq']))

    def confirm_shutdown_run(self, bot, seq, attempt, run_id):
        """An empty marker awaits the first admission replay; NULL authorizes nothing."""
        with self.transaction() as db:
            changed = db.execute('''UPDATE mail SET shutdown_run=coalesce(run_id,'') WHERE bot=? AND seq=? AND attempt=?
                AND run_id IS ? AND (run_id IS NOT NULL OR admission_revision IS NOT NULL)
                AND reply IS NULL AND seq=(SELECT ack+1 FROM bots WHERE bot=? AND boot IS NULL AND NOT deleting)''',
                                 (bot, seq, attempt, run_id, bot))
            if changed.rowcount != 1:
                raise ValueError('shutdown Run no longer matches the stopped queue head')

    def retry_orphan(self, bot, seq, attempt, run_id, status, stop_reason):
        with self.transaction() as db:
            if (status, stop_reason) != ('error', 'orphan_recovered') and not (
                    (status, stop_reason) == ('interrupted', None) and db.execute(
                        'SELECT 1 FROM mail WHERE bot=? AND seq=? AND attempt=? AND run_id=? AND shutdown_run=run_id',
                        (bot, seq, attempt, run_id)).fetchone()):
                raise RuntimeError(f'Run {run_id} stopped: {status}/{stop_reason}; holding sequence {seq}')
            if attempt >= MAX_ATTEMPTS:
                raise RuntimeError(f'sequence {seq} exhausted {attempt} attempts; last Run {run_id}')
            changed = db.execute('''UPDATE mail SET attempt=?,run_id=NULL,admission_revision=NULL,shutdown_run=NULL WHERE bot=? AND seq=?
                AND attempt=? AND run_id=? AND reply IS NULL
                AND seq=(SELECT ack+1 FROM bots WHERE bot=?)''', (max(1, attempt)+1, bot, seq, attempt, run_id, bot))
            if changed.rowcount != 1:
                raise ValueError('stale Run or attempt')
            db.execute('INSERT INTO orphans VALUES(?,?,?,?)', (bot, seq, attempt, run_id))

    def send_once(self, bot, seq, route, reply, *, run_id, status):
        """The local outbound provider is the receipt row itself; no network retries."""
        if status != 'success' or not isinstance(reply, str) or not reply.strip():
            return Delivery('rejected_before_send')
        return self._settle(bot, seq, route, run_id, reply)

    def fail_external(self, bot, seq, route, *, run_id, failure):
        """Answer an external message whose Run ended without a usable answer, and record why, so that the queue goes on.

        An external Run has no tool and so no outside effect. That is why nobody has to look at it first, unlike a Run
        of the owner, which this refuses.
        """
        if not isinstance(failure, str) or not failure.strip():  # without a reason it would pass for an ordinary answer
            return Delivery('rejected_before_send')
        return self._settle(bot, seq, route, run_id, EXTERNAL_FAILURE, failure)

    def _settle(self, bot, seq, route, run_id, reply, failure=None):
        """Store the one reply of the queue head and its ACK together. A repeat of the same settlement changes nothing."""
        try:
            with self.transaction() as db:
                row = db.execute(f'''SELECT reply,failure,ack,mail.audience FROM bots JOIN mail USING(bot)
                    LEFT JOIN {ROUTES} ON routes.bot=mail.bot AND routes.audience=mail.audience
                    WHERE mail.bot=? AND seq=? AND routes.route IS ? AND run_id=? AND NOT deleting''',
                                 (bot, seq, route, run_id)).fetchone()
                if (not row or failure is not None and row['audience'] == OWNER
                        or row['reply'] is not None and (row['reply'], row['failure']) != (reply, failure)):
                    return Delivery('rejected_before_send')
                if row['reply'] is None:
                    if row['ack'] != seq-1:
                        return Delivery('rejected_before_send')
                    db.execute('UPDATE mail SET reply=?,failure=?,shutdown_run=NULL WHERE bot=? AND seq=?', (reply, failure, bot, seq))
                    db.execute('UPDATE bots SET ack=? WHERE bot=?', (seq, bot))
            return Delivery('accepted', f'local:{bot}:{seq}')
        except sqlite3.Error:
            return Delivery('unknown')

    def grant(self, bot, name, url, token_file=None, *, policy='auto'):
        """Pre-authorize writes of a Bot to one target. The token stays in its file."""
        if not re.fullmatch('[a-z][a-z0-9-]{0,39}', name):
            raise ValueError('bad grant name')
        if policy not in GRANT_POLICIES:
            raise ValueError('policy must be auto, ask or deny')
        with self.transaction() as db:
            if not db.execute('SELECT 1 FROM bots WHERE bot=? AND NOT deleting', (bot,)).fetchone():
                raise ValueError('unknown bot')
            db.execute('INSERT OR REPLACE INTO grants(bot,name,url,token_file,policy) VALUES(?,?,?,?,?)',
                       (bot, name, url, token_file, policy))

    def grants(self, bot):
        """List grants of a Bot without exposing token file paths."""
        with self.lock:
            return [{'name': row['name'], 'url': row['url'], 'has_token': bool(row['token_file']),
                     'policy': row['policy'] or 'auto'}
                    for row in self.db.execute('SELECT name,url,token_file,policy FROM grants WHERE bot=? ORDER BY name', (bot,))]

    def add_connector(self, bot, name, base_url, token_file=None, *, read_prefixes, write_prefixes, policy='ask'):
        """Configure an L7 connector for a Bot. The token stays in its file."""
        if not isinstance(name, str) or not re.fullmatch('[a-z][a-z0-9-]{0,39}', name):
            raise ValueError('bad connector name')
        if policy not in GRANT_POLICIES:
            raise ValueError('policy must be auto, ask or deny')
        if isinstance(read_prefixes, (str, bytes)) or isinstance(write_prefixes, (str, bytes)):
            raise TypeError('prefixes must be a sequence of strings')
        reads = list(read_prefixes)
        writes = list(write_prefixes)
        if not all(isinstance(p, str) and p.startswith('/') for p in (*reads, *writes)):
            raise ValueError('prefixes must start with /')
        with self.transaction() as db:
            if not db.execute('SELECT 1 FROM bots WHERE bot=? AND NOT deleting', (bot,)).fetchone():
                raise ValueError('unknown bot')
            db.execute('''INSERT OR REPLACE INTO connectors(bot,name,base_url,token_file,read_prefixes,write_prefixes,policy)
                          VALUES(?,?,?,?,?,?,?)''',
                       (bot, name, base_url, token_file, json.dumps(reads), json.dumps(writes), policy))

    def connectors(self, bot):
        """List connectors of a Bot without exposing token file paths."""
        with self.lock:
            return [{'name': row['name'], 'base_url': row['base_url'], 'has_token': bool(row['token_file']),
                     'read_prefixes': json.loads(row['read_prefixes']), 'write_prefixes': json.loads(row['write_prefixes']),
                     'policy': row['policy'] or 'ask'}
                    for row in self.db.execute(
                        'SELECT name,base_url,token_file,read_prefixes,write_prefixes,policy FROM connectors WHERE bot=? ORDER BY name',
                        (bot,))]

    def remove_connector(self, bot, name):
        """Remove a configured connector from a Bot."""
        with self.transaction() as db:
            if db.execute('DELETE FROM connectors WHERE bot=? AND name=?', (bot, name)).rowcount != 1:
                raise ValueError('unknown connector')

    def prepare_connector_read(self, bot, boot, connector):
        """Verify boot, active owner turn, and connector policy before an L7 read."""
        with self.transaction() as db:
            admitted = db.execute('SELECT registration_id FROM bots WHERE bot=? AND boot=?', (bot, boot)).fetchone()
            if not admitted:
                return False, 'not the current boot'
            turn = db.execute('''SELECT imported,audience,mode FROM bots JOIN mail ON mail.bot=bots.bot AND seq=imported
                                 WHERE bots.bot=? AND NOT deleting AND imported=ack+1''', (bot,)).fetchone()
            if not turn:
                return False, 'no turn in progress'
            if turn['audience'] != OWNER:
                return False, 'an external conversation has no connector access'
            row = db.execute('''SELECT name,base_url,token_file,read_prefixes,write_prefixes,policy
                                FROM connectors WHERE bot=? AND name=?''', (bot, connector)).fetchone()
            if not row:
                return False, 'unknown connector'
            policy = row['policy'] or 'ask'
            if policy == 'deny':
                return False, 'blocked by connector policy: deny'
            return True, {
                'name': row['name'],
                'base_url': row['base_url'],
                'token_file': row['token_file'],
                'read_prefixes': json.loads(row['read_prefixes']),
                'write_prefixes': json.loads(row['write_prefixes']),
                'policy': policy,
            }

    def prepare_connector_write(self, bot, boot, connector, method, norm_path, content):
        """Verify, deduplicate, policy-gate, and fence a connector write in one transaction."""
        resource = f'connector:{connector}:{method}:{norm_path}'
        with self.transaction() as db:
            admitted = db.execute('SELECT registration_id FROM bots WHERE bot=? AND boot=?', (bot, boot)).fetchone()
            if not admitted:
                return 'rejected', {'detail': 'not the current boot'}
            turn = db.execute('''SELECT imported,audience,mode FROM bots JOIN mail ON mail.bot=bots.bot AND seq=imported
                                 WHERE bots.bot=? AND NOT deleting AND imported=ack+1''', (bot,)).fetchone()
            if not turn:
                return 'rejected', {'detail': 'no turn in progress'}
            if turn['audience'] != OWNER:
                return 'rejected', {'detail': 'an external conversation has no connector access'}
            row = db.execute('''SELECT base_url,token_file,write_prefixes,policy
                                FROM connectors WHERE bot=? AND name=?''', (bot, connector)).fetchone()
            if not row:
                return 'rejected', {'detail': 'unknown connector'}
            if not path_allowed(norm_path, json.loads(row['write_prefixes'])):
                return 'rejected', {'detail': 'method or path not allowed for connector'}
            intent = hashlib.sha256('\0'.join((admitted['registration_id'], str(turn['imported']), resource, content)).encode()).hexdigest()[:16]
            known = db.execute("SELECT intent,state,detail FROM intents WHERE bot=? AND intent=? AND state!='rejected'",
                               (bot, intent)).fetchone()
            if known:
                return known['state'], {'intent': known['intent'], 'detail': known['detail']}
            now = time.time()
            policy = row['policy'] or 'ask'
            if policy == 'deny':
                detail = 'blocked by connector policy: deny'
                db.execute('''INSERT OR REPLACE INTO intents(bot,intent,seq,resource,content,state,detail,created_at,decided_at,decided_by)
                              VALUES(?,?,?,?,?,'rejected',?,?,?,?)''',
                           (bot, intent, turn['imported'], resource, content, detail, now, now, 'policy:deny'))
                return 'rejected', {'intent': intent, 'detail': detail}
            held = db.execute("SELECT intent FROM intents WHERE bot=? AND resource=? AND state IN ('sending','unknown')",
                              (bot, resource)).fetchone()
            if held:
                return 'fenced', {'intent': intent, 'detail': f'write {held["intent"]} to this resource has no known outcome'}
            turn_mode = turn['mode'] or 'normal'
            if turn_mode == 'read_only':
                detail = 'awaiting operator approval (read-only proactive turn)'
                db.execute('''INSERT OR REPLACE INTO intents(bot,intent,seq,resource,content,state,detail,created_at,decided_at,decided_by)
                              VALUES(?,?,?,?,?,'pending_approval',?,?,NULL,?)''',
                           (bot, intent, turn['imported'], resource, content, detail, now, 'policy:read_only'))
                return 'pending_approval', {'intent': intent, 'detail': detail}
            if policy == 'ask':
                detail = 'awaiting operator approval'
                db.execute('''INSERT OR REPLACE INTO intents(bot,intent,seq,resource,content,state,detail,created_at,decided_at,decided_by)
                              VALUES(?,?,?,?,?,'pending_approval',?,?,NULL,?)''',
                           (bot, intent, turn['imported'], resource, content, detail, now, 'policy:ask'))
                return 'pending_approval', {'intent': intent, 'detail': detail}
            db.execute('''INSERT OR REPLACE INTO intents(bot,intent,seq,resource,content,state,detail,created_at,decided_at,decided_by)
                          VALUES(?,?,?,?,?,'sending',NULL,?,NULL,NULL)''',
                       (bot, intent, turn['imported'], resource, content, now))
            return 'send', {'kind': 'connector', 'intent': intent, 'resource': resource, 'content': content,
                            'base_url': row['base_url'], 'token_file': row['token_file']}

    def prepare(self, bot, boot, resource, content):
        """Everything that must hold before an external write, in one transaction.

        The request comes from the unit that is admitted now, the Bot is live and in a turn, a grant covers the
        resource, and no earlier write to the resource is unsettled. `send` means that the intent is now `sending`
        and holds the resource. The grants are the owner's, so a turn of anyone else has none.

        The ID of a write names the registration, because a Bot registered again under the same name repeats the
        sequence numbers. An answer for the earlier Bot then finds no write to settle, and the target sees a new key.
        A write stored under the older ID, made from the name, still gives its outcome to a replay. A rejected one was
        not written, so it is sent under a new ID: a target can know the older one from an earlier registration.
        """
        with self.transaction() as db:
            # The key of a request was checked before this transaction. Its unit can have stopped since then.
            admitted = db.execute('SELECT registration_id FROM bots WHERE bot=? AND boot=?', (bot, boot)).fetchone()
            if not admitted:
                return 'rejected', {'detail': 'not the current boot'}
            turn = db.execute('''SELECT imported,audience,mode FROM bots JOIN mail ON mail.bot=bots.bot AND seq=imported
                                 WHERE bots.bot=? AND NOT deleting AND imported=ack+1''', (bot,)).fetchone()
            if not turn:
                return 'rejected', {'detail': 'no turn in progress'}
            if turn['audience'] != OWNER:
                return 'rejected', {'detail': 'an external conversation has no grant'}
            grant = db.execute('SELECT url,token_file,policy FROM grants WHERE bot=? AND name=?',
                               (bot, resource.partition('/')[0])).fetchone()
            if not grant:
                return 'rejected', {'detail': 'no grant for this resource'}
            # A replayed turn proposes the same write again. It gets the recorded outcome, not a second request.
            intent, legacy = (hashlib.sha256('\0'.join((scope, str(turn['imported']), resource, content)).encode()).hexdigest()[:16]
                              for scope in (admitted['registration_id'], bot))
            known = db.execute("SELECT intent,state,detail FROM intents WHERE bot=? AND intent IN (?,?) AND state!='rejected'",
                               (bot, intent, legacy)).fetchone()
            if known:
                return known['state'], {'intent': known['intent'], 'detail': known['detail']}
            now = time.time()
            policy = grant['policy'] or 'auto'
            if policy == 'deny':
                detail = 'blocked by grant policy: deny'
                db.execute('''INSERT OR REPLACE INTO intents(bot,intent,seq,resource,content,state,detail,created_at,decided_at,decided_by)
                              VALUES(?,?,?,?,?,'rejected',?,?,?,?)''',
                           (bot, intent, turn['imported'], resource, content, detail, now, now, 'policy:deny'))
                return 'rejected', {'intent': intent, 'detail': detail}
            held = db.execute("SELECT intent FROM intents WHERE bot=? AND resource=? AND state IN ('sending','unknown')",
                              (bot, resource)).fetchone()
            if held:
                return 'fenced', {'intent': intent, 'detail': f'write {held["intent"]} to this resource has no known outcome'}
            turn_mode = turn['mode'] or 'normal'
            if turn_mode == 'read_only':
                detail = 'awaiting operator approval (read-only proactive turn)'
                db.execute('''INSERT OR REPLACE INTO intents(bot,intent,seq,resource,content,state,detail,created_at,decided_at,decided_by)
                              VALUES(?,?,?,?,?,'pending_approval',?,?,NULL,?)''',
                           (bot, intent, turn['imported'], resource, content, detail, now, 'policy:read_only'))
                return 'pending_approval', {'intent': intent, 'detail': detail}
            if policy == 'ask':
                detail = 'awaiting operator approval'
                db.execute('''INSERT OR REPLACE INTO intents(bot,intent,seq,resource,content,state,detail,created_at,decided_at,decided_by)
                              VALUES(?,?,?,?,?,'pending_approval',?,?,NULL,?)''',
                           (bot, intent, turn['imported'], resource, content, detail, now, 'policy:ask'))
                return 'pending_approval', {'intent': intent, 'detail': detail}
            db.execute('''INSERT OR REPLACE INTO intents(bot,intent,seq,resource,content,state,detail,created_at,decided_at,decided_by)
                          VALUES(?,?,?,?,?,'sending',NULL,?,NULL,NULL)''',
                       (bot, intent, turn['imported'], resource, content, now))
            return 'send', {'intent': intent, 'url': grant['url'], 'token_file': grant['token_file']}

    def settle(self, bot, intent, state, detail, held='sending', *, decided_by=None):
        """Record the outcome of a request, or with held='unknown' the decision of an operator."""
        if state not in ('accepted', 'rejected', 'unknown'):
            raise ValueError('expected accepted, rejected or unknown')
        with self.transaction() as db:
            if decided_by is not None or held == 'unknown':
                done = db.execute('UPDATE intents SET state=?,detail=?,decided_at=?,decided_by=? WHERE bot=? AND intent=? AND state=?',
                                  (state, detail, time.time(), decided_by or 'operator', bot, intent, held))
            else:
                done = db.execute('UPDATE intents SET state=?,detail=?,decided_at=? WHERE bot=? AND intent=? AND state=?',
                                  (state, detail, time.time(), bot, intent, held))
            if done.rowcount != 1:
                raise ValueError(f'no {held} write with this ID')

    def intents(self, bot):
        with self.lock:
            return [dict(row) for row in self.db.execute(
                'SELECT intent,seq,resource,state,detail FROM intents WHERE bot=? ORDER BY seq,rowid', (bot,))]

    def approvals(self, bot):
        """Pending out-of-band write approvals for a Bot (includes content, never credentials)."""
        with self.lock:
            return [dict(row) for row in self.db.execute(
                '''SELECT intent,seq,resource,content,state,detail,created_at,decided_at,decided_by
                   FROM intents WHERE bot=? AND state='pending_approval' ORDER BY seq,rowid''', (bot,))]

    def audit_intents(self, bot):
        """Full audit log of external write intents for a Bot."""
        with self.lock:
            return [dict(row) for row in self.db.execute(
                '''SELECT intent,seq,resource,content,state,detail,created_at,decided_at,decided_by
                   FROM intents WHERE bot=? ORDER BY seq,rowid''', (bot,))]

    def claim_approval(self, bot, intent, *, decided_by='operator'):
        """Atomically transition a pending_approval intent to sending after re-checking grant/connector and fence."""
        with self.transaction() as db:
            if not db.execute('SELECT 1 FROM bots WHERE bot=? AND NOT deleting', (bot,)).fetchone():
                raise ValueError('unknown bot')
            row = db.execute("SELECT intent,resource,content FROM intents WHERE bot=? AND intent=? AND state='pending_approval'",
                             (bot, intent)).fetchone()
            if not row:
                raise ValueError('no pending approval with this ID')
            is_connector = row['resource'].startswith('connector:')
            if is_connector:
                parts = row['resource'].split(':', 3)
                if len(parts) != 4:
                    raise ValueError('bad connector resource')
                _, connector_name, method, norm_path = parts
                if method not in WRITE_METHODS:
                    raise ValueError('method not allowed for connector')
                connector = db.execute('SELECT base_url,token_file,write_prefixes,policy FROM connectors WHERE bot=? AND name=?',
                                       (bot, connector_name)).fetchone()
                if not connector:
                    raise ValueError('unknown connector')
                if (connector['policy'] or 'ask') == 'deny':
                    raise ValueError('connector policy is deny')
                if not path_allowed(norm_path, json.loads(connector['write_prefixes'])):
                    raise ValueError('method or path not allowed for connector')
            else:
                grant = db.execute('SELECT url,token_file,policy FROM grants WHERE bot=? AND name=?',
                                   (bot, row['resource'].partition('/')[0])).fetchone()
                if not grant:
                    raise ValueError('no grant for this resource')
                if (grant['policy'] or 'auto') == 'deny':
                    raise ValueError('grant policy is deny')
            held = db.execute("SELECT intent FROM intents WHERE bot=? AND resource=? AND state IN ('sending','unknown')",
                              (bot, row['resource'])).fetchone()
            if held:
                raise ValueError(f'write {held["intent"]} to this resource has no known outcome')
            done = db.execute('''UPDATE intents SET state='sending',detail='approved; sending',decided_at=?,decided_by=?
                                 WHERE bot=? AND intent=? AND state='pending_approval' ''',
                              (time.time(), decided_by, bot, intent))
            if done.rowcount != 1:
                raise ValueError('no pending approval with this ID')
            if is_connector:
                return {'kind': 'connector', 'intent': row['intent'], 'resource': row['resource'], 'content': row['content'],
                        'base_url': connector['base_url'], 'token_file': connector['token_file']}
            return {'intent': row['intent'], 'resource': row['resource'], 'content': row['content'],
                    'url': grant['url'], 'token_file': grant['token_file']}

    def reject_approval(self, bot, intent, *, reason='rejected by operator', decided_by='operator'):
        """Reject a pending_approval intent out-of-band without sending anything."""
        detail = reason.strip() if isinstance(reason, str) and reason.strip() else 'rejected by operator'
        with self.transaction() as db:
            done = db.execute('''UPDATE intents SET state='rejected',detail=?,decided_at=?,decided_by=?
                                 WHERE bot=? AND intent=? AND state='pending_approval' ''',
                              (detail, time.time(), decided_by, bot, intent))
            if done.rowcount != 1:
                raise ValueError('no pending approval with this ID')
            return {'bot': bot, 'intent': intent, 'state': 'rejected', 'detail': detail, 'decided_by': decided_by}
