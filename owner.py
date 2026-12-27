"""Verify real owners on the classic DeerFlow Gateway. Every doubt is a refusal."""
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
LOOPBACK = ('127.0.0.1', 'localhost')
SESSION = re.compile(r'[A-Za-z0-9_.-]{1,4096}')
TOKEN = re.compile(r'dfp_[0-9A-Za-z]{20,100}')


class Unverified(Exception):
    """The Gateway did not confirm the owner. `denied` separates its verdict from an unusable answer."""

    def __init__(self, reason, denied=False):
        super().__init__(reason)
        self.denied = denied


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

    def _read(self, client, headers, answers):
        try:
            with client.stream('GET', '/api/v1/auth/me', headers=headers) as response:
                body = b''
                for chunk in response.iter_bytes(4096):
                    body += chunk
                    if len(body) > ANSWER_LIMIT:
                        raise ValueError
                answers.put((response.status_code, json.loads(body) if response.status_code == 200 else None))
        except (httpx.HTTPError, ValueError, RecursionError, RuntimeError, OSError) as error:
            answers.put((None, type(error).__name__))

    def _me(self, headers):
        """One answer within a deadline for the whole call. httpx limits each read only."""
        answers = queue.SimpleQueue()
        local = urlsplit(self.url).hostname in LOOPBACK
        client = httpx.Client(base_url=self.url, timeout=DEADLINE, trust_env=not local, follow_redirects=False)
        try:
            threading.Thread(target=self._read, args=(client, headers, answers), daemon=True).start()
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
            raise Unverified(f'the Gateway answered {status}', denied=True)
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
            raise Unverified(f'token file: {type(error).__name__}') from None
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


class Owners:
    """Standing authorization of each owner: a token file per account, checked on the Gateway."""

    def __init__(self, gateway, store):
        self.gateway, self.store = gateway, store

    def enroll(self, token_file):
        if not Path(token_file).is_absolute():
            raise ValueError('the token file needs an absolute path')
        private_text(token_file)
        account = self.gateway.token(token_file)
        self.store.enroll(account, token_file)
        return account

    def check(self, account):
        """Return None for a live owner, else the reason to refuse. A check that breaks is a refusal too."""
        try:
            token_file = self.store.token_file(account)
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
