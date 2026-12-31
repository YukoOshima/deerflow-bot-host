"""Telegram private chats through long polling.

Only the holder of the bot token can poll, over TLS, so no public webhook exists that a third party could call.
getUpdates confirms every update below the offset. The offset moves only after the ledger committed the message.
"""
import contextlib
import re
import sqlite3

import httpx

from bot_host.im.im_core import Channel, Full, Outcome

TOKEN = re.compile(r'([1-9][0-9]{4,15}):[A-Za-z0-9_-]{30,64}')
SENDER = re.compile('[1-9][0-9]{0,15}')
POLL_SECONDS = 25
FULL_SECONDS = 5
NOT_SENT = (httpx.ConnectError, httpx.ConnectTimeout, httpx.PoolTimeout, httpx.ProxyError)


class Refused(Exception):
    """Telegram answered a poll with an error code."""

    def __init__(self, code, wait):
        super().__init__(code)
        self.code, self.wait = code, wait


def retry_after(body):
    parameters = body.get('parameters')
    value = parameters.get('retry_after') if isinstance(parameters, dict) else None
    return value if type(value) is int and value > 0 else 0


def direct_text(update):
    """The sender, message ID, time and text of a private message that a person typed, else None."""
    message = update.get('message') if isinstance(update, dict) else None
    if not isinstance(message, dict) or 'sender_chat' in message or 'via_bot' in message or 'business_connection_id' in message:
        return None
    chat, author = message.get('chat'), message.get('from')
    if not isinstance(chat, dict) or not isinstance(author, dict) or chat.get('type') != 'private' or author.get('is_bot') is not False:
        return None
    numbers = author.get('id'), chat.get('id'), message.get('message_id'), message.get('date')
    if any(type(number) is not int for number in numbers) or numbers[0] != numbers[1]:
        return None
    text = message.get('text')
    return str(numbers[0]), numbers[2], numbers[3], text if isinstance(text, str) else ''


class Telegram(Channel):
    name = 'telegram'
    limit = 4096

    def __init__(self, ledger, token, base='https://api.telegram.org'):
        super().__init__(ledger)
        self.offset = None
        match = TOKEN.fullmatch(token)
        if not match:
            raise ValueError('the Telegram token file holds no bot token')
        self.account = match[1]
        self.client = httpx.Client(base_url=f'{base}/bot{token}/', timeout=httpx.Timeout(20, connect=5),
                                   follow_redirects=False, trust_env=base.startswith('https:'),
                                   limits=httpx.Limits(max_keepalive_connections=0))

    def weigh(self, character):
        return 2 if ord(character) > 0xffff else 1

    def send(self, sender, text, key):
        """One request without a retry. Telegram has no idempotency key, so a lost answer stays unknown."""
        payload = {'chat_id': int(sender), 'text': text, 'link_preview_options': {'is_disabled': True}}
        try:
            response = self.client.post('sendMessage', json=payload)
        except NOT_SENT as error:
            return Outcome('later', f'telegram was not reached: {type(error).__name__}')
        except httpx.HTTPError as error:
            return Outcome('unknown', f'telegram: {type(error).__name__}')
        try:
            body = response.json()
        except ValueError:
            body = None
        if not isinstance(body, dict):
            return Outcome('unknown', f'telegram: unreadable HTTP {response.status_code}')
        if response.is_success and body.get('ok') is True:
            return Outcome('sent')
        code = body.get('error_code')
        if body.get('ok') is not False or type(code) is not int or not 400 <= code < 500:
            return Outcome('unknown', f'telegram: HTTP {response.status_code}')
        if code == 429:
            return Outcome('later', 'telegram limits the rate', retry_after(body))
        if code in (401, 404):
            return Outcome('later', 'telegram refused the bot token', 60)
        return Outcome('refused', f'telegram: error {code}')

    def poll(self):
        payload = {'timeout': POLL_SECONDS, 'allowed_updates': ['message']}
        if self.offset is not None:
            payload['offset'] = self.offset
        response = self.client.post('getUpdates', json=payload, timeout=httpx.Timeout(POLL_SECONDS + 10, connect=5))
        body = response.json()
        if not isinstance(body, dict):
            raise TypeError('unexpected answer')
        if body.get('ok') is not True:
            raise Refused(body.get('error_code'), retry_after(body))
        updates = body.get('result')
        if not isinstance(updates, list):
            raise TypeError('unexpected answer')
        return updates

    def take(self, updates):
        """Commit each message, then move the offset that confirms it. An exception confirms nothing further.

        One offset confirms everything below it, so a message without a free place also holds back all later updates.
        """
        for update in updates:
            following = update['update_id'] + 1
            if found := direct_text(update):
                sender, message_id, sent_at, text = found
                self.receive(sender, f'telegram:{self.account}:{sender}:{message_id}', text, sent_at)
            self.offset = following

    def listen(self, stop):
        """Poll until the stop. A restart polls without an offset, and the ledger recognises what it already has."""
        failures = 0
        while not stop.is_set():
            try:
                self.take(self.poll())
                if stop.is_set():
                    break
                self.note('connected')
                failures = 0
                continue
            except Full as error:
                with contextlib.suppress(sqlite3.Error):
                    self.note(f'updates are held back: {error}')
                failures = 0
                stop.wait(FULL_SECONDS)
                continue
            except Refused as error:
                reasons = {401: 'the bot token was refused', 404: 'the bot token was refused',
                           409: 'another poller or a webhook uses this bot'}
                problem, wait = reasons.get(error.code, f'refused with error {error.code}'), error.wait
            except (httpx.HTTPError, ValueError, KeyError, TypeError, sqlite3.Error) as error:
                problem, wait = f'polling failed: {type(error).__name__}', 0
            failures = min(failures + 1, 6)
            try:
                self.note(problem)
            except sqlite3.Error:
                pass
            stop.wait(max(wait, min(2 ** failures, 60)))

    def close(self):
        self.client.close()
