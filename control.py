import re
import sqlite3
import threading
import time
from contextlib import contextmanager
from dataclasses import dataclass
from typing import Literal

from runtime import exclusive

MAX_ATTEMPTS = 3


@dataclass(frozen=True)
class Delivery:
    status: Literal['accepted', 'rejected_before_send', 'unknown']
    provider_id: str | None = None


class Control:
    def __init__(self, root):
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
        self.db.executescript('''
            CREATE TABLE IF NOT EXISTS bots(
                bot TEXT PRIMARY KEY, route TEXT NOT NULL UNIQUE, tail INTEGER DEFAULT 0,
                imported INTEGER DEFAULT 0, ack INTEGER DEFAULT 0,
                CHECK(ack <= imported AND imported <= tail AND imported <= ack+1));
            CREATE TABLE IF NOT EXISTS mail(
                bot TEXT, seq INTEGER, source TEXT, event_id TEXT, text TEXT, run_id TEXT UNIQUE,
                reply TEXT, attempt INTEGER NOT NULL DEFAULT 1,
                PRIMARY KEY(bot, seq), UNIQUE(bot, source, event_id));
            CREATE TABLE IF NOT EXISTS orphans(
                bot TEXT, seq INTEGER, attempt INTEGER, run_id TEXT UNIQUE NOT NULL,
                PRIMARY KEY(bot, seq, attempt));
            CREATE TABLE IF NOT EXISTS alarms(
                bot TEXT, event_id TEXT, due REAL, text TEXT, PRIMARY KEY(bot, event_id));
            CREATE INDEX IF NOT EXISTS by_due ON alarms(due);
        ''')
        if not any(row['name'] == 'attempt' for row in self.db.execute('PRAGMA table_info(mail)')):
            self.db.execute('ALTER TABLE mail ADD COLUMN attempt INTEGER NOT NULL DEFAULT 0')
        if not any(row['name'] == 'deleting' for row in self.db.execute('PRAGMA table_info(bots)')):
            self.db.execute('ALTER TABLE bots ADD COLUMN deleting INTEGER NOT NULL DEFAULT 0')
            self.db.execute('VACUUM')  # rows deleted before secure_delete was on are still in free pages
        if not any(row['name'] == 'sent' for row in self.db.execute('PRAGMA table_info(mail)')):
            self.db.execute('ALTER TABLE mail ADD COLUMN sent TEXT')  # the provider's message ID
            self.db.execute('ALTER TABLE mail ADD COLUMN sent_try REAL')  # start of a send that may have arrived
        self._truncate_wal()

    def _truncate_wal(self):
        return not self.db.execute('PRAGMA wal_checkpoint(TRUNCATE)').fetchone()[0]

    def close(self):
        self.db.close()
        self.owner.close()

    @contextmanager
    def transaction(self):
        with self.lock, self.db:
            self.db.execute('BEGIN IMMEDIATE')
            yield self.db

    def register(self, bot, route):
        if not re.fullmatch('[a-z][a-z0-9-]{0,39}', bot) or not route:
            raise ValueError('bad bot or route')
        with self.transaction() as db:
            db.execute('INSERT INTO bots(bot,route) VALUES(?,?)', (bot, route))

    def begin_delete(self, bot):
        """Fence the Bot in one transaction: no ingress, alarm, dispatch or reply after this commit."""
        with self.transaction() as db:
            if db.execute('UPDATE bots SET deleting=1 WHERE bot=?', (bot,)).rowcount != 1:
                raise ValueError('unknown bot')
            db.execute('DELETE FROM alarms WHERE bot=?', (bot,))

    def deleting(self, bot):
        with self.lock:
            row = self.db.execute('SELECT deleting FROM bots WHERE bot=?', (bot,)).fetchone()
            return bool(row and row['deleting'])

    def finish_delete(self, bot):
        """Forget the Bot. The catalog row goes last, after its text left the WAL, so an interrupted delete resumes."""
        with self.transaction() as db:
            if not db.execute('SELECT 1 FROM bots WHERE bot=? AND deleting', (bot,)).fetchone():
                raise ValueError('not deleting')
            for table in ('mail', 'orphans', 'alarms'):
                db.execute(f'DELETE FROM {table} WHERE bot=?', (bot,))
        with self.lock:
            if not self._truncate_wal():
                raise RuntimeError('another reader keeps deleted rows in the control.db WAL')
        with self.transaction() as db:
            db.execute('DELETE FROM bots WHERE bot=? AND deleting', (bot,))
        with self.lock:
            self._truncate_wal()  # best effort: only the name and route remain, until the next start at the latest

    def catalog(self):
        with self.lock:
            return [dict(row) for row in self.db.execute('''SELECT *,
                (SELECT min(due) FROM alarms WHERE alarms.bot=bots.bot) AS alarm FROM bots''')]

    @staticmethod
    def _accept(db, bot, source, event_id, text):
        if not event_id or not text.strip():
            raise ValueError('empty event')
        existing = db.execute('SELECT seq,text FROM mail WHERE bot=? AND source=? AND event_id=?',
                              (bot, source, event_id)).fetchone()
        if existing:
            if existing['text'] != text:
                raise ValueError('event id reused with different content')
            return existing['seq']
        seq = db.execute('UPDATE bots SET tail=tail+1 WHERE bot=? RETURNING tail', (bot,)).fetchone()[0]
        db.execute('INSERT INTO mail(bot,seq,source,event_id,text,attempt) VALUES(?,?,?,?,?,1)',
                   (bot, seq, source, event_id, text))
        return seq

    def accept(self, route, event_id, text, source='im'):
        with self.transaction() as db:
            row = db.execute('SELECT bot FROM bots WHERE route=? AND NOT deleting', (route,)).fetchone()
            if not row:
                raise ValueError('unknown route')
            bot = row['bot']
            seq = self._accept(db, bot, source, event_id, text)
        return {'bot': bot, 'seq': seq}

    def schedule(self, bot, event_id, due, text):
        with self.transaction() as db:
            if not db.execute('SELECT 1 FROM bots WHERE bot=? AND NOT deleting', (bot,)).fetchone() or not event_id or not text.strip():
                raise ValueError('bad alarm')
            if db.execute("SELECT 1 FROM mail WHERE bot=? AND source='alarm' AND event_id=?", (bot, event_id)).fetchone():
                raise ValueError('alarm already fired')
            db.execute('INSERT INTO alarms VALUES(?,?,?,?)', (bot, event_id, due, text))

    def fire_due(self):
        with self.transaction() as db:
            alarms = db.execute('SELECT * FROM alarms WHERE due<=? ORDER BY due,event_id', (time.time(),)).fetchall()
            for alarm in alarms:
                self._accept(db, alarm['bot'], 'alarm', alarm['event_id'], alarm['text'])
                db.execute('DELETE FROM alarms WHERE bot=? AND event_id=?', (alarm['bot'], alarm['event_id']))

    def pending(self, bot):
        with self.lock:
            row = self.db.execute('''SELECT mail.*,route FROM bots JOIN mail USING(bot)
                WHERE bot=? AND seq=ack+1 AND NOT deleting''', (bot,)).fetchone()
            return dict(row) if row else None

    def receipt(self, bot, seq):
        with self.lock:
            row = self.db.execute('SELECT * FROM mail WHERE bot=? AND seq=?', (bot, seq)).fetchone()
            if not row:
                raise ValueError('unknown receipt')
            return dict(row)

    def record_import(self, bot, seq, run_id, attempt=1):
        with self.transaction() as db:
            updated = db.execute('UPDATE bots SET imported=? WHERE bot=? AND ack=? AND tail>=?',
                                 (seq, bot, seq-1, seq))
            match = db.execute('''UPDATE mail SET run_id=? WHERE bot=? AND seq=? AND attempt=?
                AND (run_id IS NULL OR run_id=?) AND NOT EXISTS(SELECT 1 FROM orphans WHERE run_id=?)''',
                               (run_id, bot, seq, attempt, run_id, run_id))
            if not run_id or updated.rowcount != 1 or match.rowcount != 1:
                raise ValueError('out-of-order import or changed Run')

    def retry_orphan(self, bot, seq, attempt, run_id, status, stop_reason):
        if (status, stop_reason) != ('error', 'orphan_recovered'):
            raise RuntimeError(f'Run {run_id} stopped: {status}/{stop_reason}; holding sequence {seq}')
        with self.transaction() as db:
            if attempt >= MAX_ATTEMPTS:
                raise RuntimeError(f'sequence {seq} exhausted {attempt} attempts; last Run {run_id}')
            changed = db.execute('''UPDATE mail SET attempt=?,run_id=NULL WHERE bot=? AND seq=?
                AND attempt=? AND run_id=? AND reply IS NULL
                AND seq=(SELECT ack+1 FROM bots WHERE bot=?)''', (max(1, attempt)+1, bot, seq, attempt, run_id, bot))
            if changed.rowcount != 1:
                raise ValueError('stale Run or attempt')
            db.execute('INSERT INTO orphans VALUES(?,?,?,?)', (bot, seq, attempt, run_id))

    def send_once(self, bot, seq, route, reply, *, run_id, status):
        """The local outbound provider is the receipt row itself; no network retries."""
        if status != 'success':
            return Delivery('rejected_before_send')
        try:
            with self.transaction() as db:
                row = db.execute('''SELECT reply,ack FROM bots JOIN mail USING(bot)
                    WHERE bot=? AND seq=? AND route=? AND run_id=? AND NOT deleting''', (bot, seq, route, run_id)).fetchone()
                if not row or not reply or row['reply'] not in (None, reply):
                    return Delivery('rejected_before_send')
                if row['reply'] is None:
                    if row['ack'] != seq-1:
                        return Delivery('rejected_before_send')
                    db.execute('UPDATE mail SET reply=? WHERE bot=? AND seq=?', (reply, bot, seq))
                    db.execute('UPDATE bots SET ack=? WHERE bot=?', (seq, bot))
            return Delivery('accepted', f'local:{bot}:{seq}')
        except sqlite3.Error:
            return Delivery('unknown')

    def outbox(self, prefix):
        """The oldest committed reply of each Bot on an external route that has no provider receipt yet."""
        with self.lock:
            return [dict(row) for row in self.db.execute('''SELECT bot,route,min(seq) AS seq,run_id,reply,sent_try
                FROM bots JOIN mail USING(bot) WHERE NOT deleting AND substr(route,1,?)=?
                AND reply IS NOT NULL AND sent IS NULL GROUP BY bot''', (len(prefix), prefix))]

    def claim_send(self, bot, seq, now):
        """Record the start of a send before the request leaves. None: the Bot is fenced or the reply has a receipt."""
        with self.transaction() as db:
            row = db.execute('''SELECT sent_try FROM bots JOIN mail USING(bot)
                WHERE bot=? AND seq=? AND reply IS NOT NULL AND sent IS NULL AND NOT deleting''', (bot, seq)).fetchone()
            if not row:
                return None
            if row['sent_try'] is None:
                db.execute('UPDATE mail SET sent_try=? WHERE bot=? AND seq=?', (now, bot, seq))
            return row['sent_try'] or now

    def settle_send(self, bot, seq, provider_id=None):
        """Store the provider receipt, or forget a send that the provider refused."""
        change = 'sent=?' if provider_id else 'sent_try=?'
        with self.transaction() as db:
            done = db.execute(f'UPDATE mail SET {change} WHERE bot=? AND seq=? AND reply IS NOT NULL AND sent IS NULL',
                              (provider_id, bot, seq))
            if done.rowcount != 1:
                raise ValueError('no reply waits for a receipt')
