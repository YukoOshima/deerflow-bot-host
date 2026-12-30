"""Verify real owners on the classic DeerFlow Gateway. Every doubt is a refusal."""
import contextlib
import json
import os
import queue
import re
import secrets
import sqlite3
import stat
import threading
import time
import uuid
from pathlib import Path
from urllib.parse import urlsplit

import httpx

INTERVAL = 30
DEADLINE = 5
ANSWER_LIMIT = 16 * 1024
TOKEN_DAYS = 90
LOOPBACK = ('127.0.0.1', 'localhost')
SESSION = re.compile(r'[A-Za-z0-9_.-]{1,4096}')
TOKEN = re.compile(r'dfp_[0-9A-Za-z]{20,100}')


class Unverified(Exception):
    """The Gateway did not confirm the owner. `denied` separates its verdict from an unusable answer.

    `replaceable` means that a new token helps: the Gateway refused this one, or its file is gone.
    """

    def __init__(self, reason, denied=False, replaceable=False):
        super().__init__(reason)
        self.denied, self.replaceable = denied, replaceable


def origin(value):
    """An exact HTTPS origin, or HTTP on this machine. Credentials travel over it."""
    parts = urlsplit(value)
    if (parts.scheme != 'https' and not (parts.scheme == 'http' and parts.hostname in LOOPBACK)
            or not parts.hostname or parts.username is not None or parts.password is not None or parts.port == 0
            or value != f'{parts.scheme}://{parts.netloc}' or value != value.lower()):
        raise ValueError('expected https://HOST[:PORT], or http://localhost:PORT on this machine')
    return value


def real_user(answer):
    """The account of a `/me` answer. The synthetic user of an auth-disabled Gateway has no UUID."""
    try:
        user = answer['id']
        if str(uuid.UUID(user)) != user or answer['needs_setup'] is not False or answer['disabled'] is not False:
            raise ValueError
    except (AttributeError, KeyError, TypeError, ValueError):
        raise Unverified('the Gateway did not name an active account', denied=True) from None
    return user


def private_text(path):
    """The start of a private regular file. The checks cover the opened file, and nothing here waits for a FIFO."""
    handle = os.open(path, os.O_RDONLY | os.O_NONBLOCK | os.O_NOCTTY | os.O_CLOEXEC)
    try:
        mode = os.fstat(handle).st_mode
        if not stat.S_ISREG(mode):
            raise ValueError('the token file must be a regular file')
        if mode & 0o077:
            raise ValueError('the token file must be private to its user (chmod 600)')
        return os.read(handle, 256).decode(errors='replace')
    finally:
        os.close(handle)


class Gateway:
    def __init__(self, url):
        self.url = origin(url)

    def _read(self, client, request, answers):
        try:
            with client.stream(**request) as response:
                body = b''
                for chunk in response.iter_bytes(4096):
                    body += chunk
                    if len(body) > ANSWER_LIMIT:
                        raise ValueError
                answers.put((response.status_code, json.loads(body) if response.status_code in (200, 201) else None))
        except (httpx.HTTPError, ValueError, RecursionError, RuntimeError, OSError) as error:
            answers.put((None, type(error).__name__))

    def _me(self, headers):
        return self._ask('GET', '/api/v1/auth/me', headers)

    def _ask(self, method, path, headers, body=None):
        """One answer within a deadline for the whole call. httpx limits each read only."""
        answers = queue.SimpleQueue()
        local = urlsplit(self.url).hostname in LOOPBACK
        client = httpx.Client(base_url=self.url, timeout=DEADLINE, trust_env=not local, follow_redirects=False)
        try:
            request = {'method': method, 'url': path, 'headers': headers, **({} if body is None else {'json': body})}
            threading.Thread(target=self._read, args=(client, request, answers), daemon=True).start()
            return answers.get(timeout=DEADLINE)
        except queue.Empty:
            return None, 'deadline'
        finally:
            client.close()

    def _account(self, headers):
        status, answer = self._me(headers)
        if status == 200:
            return real_user(answer)
        if status in (401, 403):
            raise Unverified(f'the Gateway answered {status}', denied=True, replaceable=True)
        raise Unverified(f'the Gateway check failed: {status or answer}')

    def session(self, cookie):
        """The account of a browser session."""
        if not SESSION.fullmatch(cookie):
            raise Unverified('no usable session', denied=True)
        return self._account({'Cookie': 'access_token=' + cookie})

    def token(self, path):
        """The account of a personal access token. The file is checked and read each time, so a rotation needs no restart."""
        try:
            token = private_text(path).strip()
        except OSError as error:
            raise Unverified(f'token file: {type(error).__name__}', replaceable=isinstance(error, FileNotFoundError)) from None
        except ValueError as error:
            raise Unverified(str(error)) from None
        if not TOKEN.fullmatch(token):
            raise Unverified('the token file holds no personal access token')
        status, answer = self._me({})
        if status == 200:
            raise Unverified('the Gateway does not require authentication')
        if status != 401:
            raise Unverified(f'the Gateway check failed: {status or answer}')
        return self._account({'Authorization': 'Bearer ' + token})

    @staticmethod
    def _browser(cookie, csrf):
        if not SESSION.fullmatch(cookie) or not SESSION.fullmatch(csrf):
            raise Unverified('no usable session', denied=True)
        return {'Cookie': f'access_token={cookie}; csrf_token={csrf}', 'X-CSRF-Token': csrf}

    def create_token(self, cookie, csrf):
        """A new token of the signed-in user, as (id, token). The token can be unusable: with the ID the caller can revoke it."""
        status, answer = self._ask('POST', '/api/v1/auth/pats', self._browser(cookie, csrf), {
            'name': 'Bots page (Bot Host)', 'scopes': ['subagents:read'], 'expires_in_days': TOKEN_DAYS})
        if status in (401, 403):
            raise Unverified(f'the Gateway answered {status}', denied=True)
        try:
            token_id = str(uuid.UUID(answer['id']))
        except (AttributeError, KeyError, TypeError, ValueError):
            raise Unverified(f'the Gateway gave no token: {status}') from None
        return token_id, str(answer.get('token'))

    def revoke_token(self, cookie, csrf, token_id):
        """Whether the Gateway confirmed that this token of the signed-in user is revoked."""
        return self._ask('DELETE', f'/api/v1/auth/pats/{token_id}', self._browser(cookie, csrf))[0] == 200


class Owners:
    """Standing authorization of each owner: a token file per account, checked on the Gateway."""

    def __init__(self, gateway, store, root=None, self_enroll=False):
        self.gateway, self.store, self.root, self.self_enroll = gateway, store, root and root.resolve(), self_enroll
        self.connecting = threading.Lock()

    def enroll(self, token_file):
        if not Path(token_file).is_absolute():
            raise ValueError('the token file needs an absolute path')
        private_text(token_file)
        account = self.gateway.token(token_file)
        self.store.enroll(account, token_file)
        return account

    def token_file(self, account):
        """A token that an owner brought is stored relative to the state, so a restored copy never uses that of the original."""
        found = self.store.token_file(account)
        return self.root / found if found and self.root else found

    def access(self, account):
        """`ready`, or `needed` or `closed` if only a new token helps. Any other doubt raises `Unverified`."""
        token_file = self.token_file(account)
        try:
            if token_file and self.gateway.token(token_file) == account:
                return 'ready'
        except Unverified as error:
            if not error.replaceable:
                raise Unverified(str(error)) from None
        return 'needed' if self.self_enroll else 'closed'

    def connect(self, account, token):
        """Enroll the account with a token of its own. Until the store has the new file, the old one stays in use."""
        if not self.self_enroll:
            return 'closed'
        if str(uuid.UUID(account)) != account or not TOKEN.fullmatch(token):
            raise ValueError('expected an account and a personal access token')
        with self.connecting:
            folder = self.root / 'owners'
            folder.mkdir(mode=0o700, exist_ok=True)
            old, path = self.store.token_file(account), folder / f'{account}.{secrets.token_hex(8)}'
            try:
                with open(os.open(path, os.O_WRONLY | os.O_CREAT | os.O_EXCL | os.O_CLOEXEC, 0o600), 'w') as file:
                    file.write(token)
                    file.flush()
                    os.fsync(file.fileno())
                if self.gateway.token(path) != account:
                    raise Unverified('the token belongs to another account', denied=True)
                self.store.enroll(account, f'owners/{path.name}')
            except BaseException:
                path.unlink(missing_ok=True)
                raise
            if old and not Path(old).is_absolute():  # the file of an operator is not ours
                with contextlib.suppress(OSError):
                    (self.root / old).unlink(missing_ok=True)
        return 'ready'

    def check(self, account):
        """Return None for a live owner, else the reason to refuse. A check that breaks is a refusal too."""
        try:
            token_file = self.token_file(account)
            if not token_file:
                return 'the owner is not enrolled'
            if self.gateway.token(token_file) != account:
                return 'the token belongs to another account'
        except Unverified as error:
            return str(error)
        except (OSError, ValueError, RuntimeError, sqlite3.Error, httpx.HTTPError, httpx.InvalidURL) as error:
            return type(error).__name__
        return None


class Watch(threading.Thread):
    """Repeat a check at a fixed interval, and call `revoke` once at the first refusal, or when the check breaks."""

    def __init__(self, check, revoke):
        super().__init__(name='owner-watch', daemon=True)
        self.check, self.revoke = check, revoke
        self.ended = threading.Event()

    def run(self):
        started = time.monotonic()
        refusal = None
        while not refusal and not self.ended.wait(max(0, started + INTERVAL - time.monotonic())):
            started = time.monotonic()
            refusal = 'the owner check broke'
            try:
                refusal = self.check()
            finally:
                if refusal and not self.ended.is_set():
                    self.revoke(refusal)


def same_token(cookie, header):
    return bool(cookie) and secrets.compare_digest(cookie.encode(), header.encode())
