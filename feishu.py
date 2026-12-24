"""Feishu as the IM network. The host holds the app secret; a unit never talks to Feishu.

Events arrive on a long connection and are answered only after control.db committed them. Replies leave
through an outbox: one request at a time per Bot, in sequence order, with a send ID that Feishu deduplicates.
"""
import asyncio
import hashlib
import json
import os
import sqlite3
import threading
import time

import httpx

PREFIX = 'feishu:'
WINDOW = 3000  # Feishu deduplicates a send ID for one hour; stop repeating a request before that
TEXT_BYTES = 100_000  # Feishu refuses a text message above 150 KB
STALE_TOKEN = {99991661, 99991663, 99991668}


def credentials():
    """Read the app settings once and take the secret out of the environment that child processes inherit."""
    app_id, secret = os.environ.get('FEISHU_APP_ID', '').strip(), os.environ.pop('FEISHU_APP_SECRET', '').strip()
    if bool(app_id) != bool(secret):
        raise RuntimeError('set both FEISHU_APP_ID and FEISHU_APP_SECRET, or neither')
    domain = os.environ.get('FEISHU_DOMAIN', 'https://open.feishu.cn').rstrip('/')
    return (app_id, secret, domain) if app_id else None


class Feishu:
    def __init__(self, store, app_id, secret, domain, start=True):
        self.store, self.app_id, self.secret, self.domain = store, app_id, secret, domain
        self.client = httpx.Client(base_url=domain, timeout=10, trust_env=False)
        self.token, self.token_until = None, 0
        self.errors, self.retry = {}, {}  # per Bot: the last failure, and (not before, delay)
        self.clock = time.time
        self.closed = threading.Event()
        self.threads = [threading.Thread(target=target, name=target.__name__, daemon=True)
                        for target in (self.deliver, self.listen)] if start else []
        for thread in self.threads:
            thread.start()

    def close(self):
        """The listener is a daemon thread: the SDK has no stop. An event that arrives later gets no ACK."""
        self.closed.set()
        if self.threads:
            self.threads[0].join()
        self.client.close()

    # --- Inbound -------------------------------------------------------------

    def listen(self):
        import lark_oapi as lark
        import lark_oapi.ws.client as sdk

        sdk.loop = asyncio.new_event_loop()  # the SDK runs on a module-level loop; give it one that this thread owns
        asyncio.set_event_loop(sdk.loop)
        while not self.closed.is_set():
            try:
                lark.ws.Client(self.app_id, self.secret, event_handler=self.handler(), domain=self.domain,
                               log_level=lark.LogLevel.WARNING).start()
            except Exception as error:  # noqa: BLE001 - the SDK raises its own types; the next attempt reports again
                print(f'feishu: long connection failed, next attempt in 30 s: {type(error).__name__}: {error}', flush=True)
            self.closed.wait(30)

    def handler(self):
        import lark_oapi as lark

        return lark.EventDispatcherHandler.builder('', '').register_p2_im_message_receive_v1(self.on_message).build()

    def on_message(self, data):
        message, sender = data.event.message, data.event.sender
        self.receive(message.message_id, message.chat_id, message.chat_type, message.message_type,
                     message.content, sender.sender_type)

    def receive(self, message_id, chat_id, chat_type, message_type, content, sender_type):
        """Return after the commit. An exception leaves the event without ACK, so Feishu sends it again."""
        if self.closed.is_set():
            raise RuntimeError('the host is stopping')
        if chat_type != 'p2p' or sender_type != 'user':
            return None
        route = PREFIX + chat_id
        try:
            if message_type != 'text':
                raise ValueError(f'{message_type} messages are not supported')
            return self.store.accept(route, message_id, json.loads(content)['text'], source='feishu')
        except (ValueError, KeyError, TypeError) as error:
            # An unknown route is how an operator learns the route of a new conversation. The text is not logged.
            print(f'feishu: dropped {message_id} on {route}: {error}', flush=True)
            return None

    # --- Outbound ------------------------------------------------------------

    def deliver(self):
        while not self.closed.wait(.2):
            try:
                self.flush()
            except sqlite3.Error as error:
                print(f'feishu: outbox unreadable: {error}', flush=True)

    def flush(self):
        waiting = self.store.outbox(PREFIX)
        for bot in set(self.errors) - {row['bot'] for row in waiting}:  # settled by the operator, or deleted
            del self.errors[bot]
            self.retry.pop(bot, None)
        for row in waiting:
            bot = row['bot']
            before, delay = self.retry.get(bot, (0, .5))
            if time.monotonic() < before:
                continue
            try:
                error = self.send(row)
            except (sqlite3.Error, ValueError) as failure:
                error = f'control.db: {failure}'
            if error:
                delay = min(delay*2, 60)
                self.errors[bot], self.retry[bot] = f'sequence {row["seq"]}: {error}', (time.monotonic()+delay, delay)
            else:
                self.errors.pop(bot, None)
                self.retry.pop(bot, None)

    def send(self, row):
        """One request. Returns None once the reply has a receipt or needs none, else the reason it is still waiting."""
        bot, seq = row['bot'], row['seq']
        started = self.store.claim_send(bot, seq, self.clock())
        if started is None:
            return None
        if self.clock() - started > WINDOW:
            return 'held: an earlier request may have arrived and Feishu no longer deduplicates it; see README'
        try:
            token = self.tenant_token()
        except (httpx.HTTPError, ValueError, KeyError) as error:
            self.store.settle_send(bot, seq)
            return f'no tenant token: {type(error).__name__}: {error}'
        text = row['reply'].encode()[:TEXT_BYTES].decode(errors='ignore')
        body = {'receive_id': row['route'][len(PREFIX):], 'msg_type': 'text',
                'content': json.dumps({'text': text}, ensure_ascii=False),
                'uuid': hashlib.sha256(f'{bot}/{seq}/{row["run_id"]}'.encode()).hexdigest()[:40]}
        try:
            response = self.client.post('/open-apis/im/v1/messages', params={'receive_id_type': 'chat_id'},
                                        json=body, headers={'Authorization': 'Bearer ' + token})
        except (httpx.ConnectError, httpx.ConnectTimeout) as error:
            self.store.settle_send(bot, seq)  # the request never left
            return type(error).__name__
        except httpx.HTTPError as error:
            return f'{type(error).__name__}, outcome unknown'
        if response.status_code >= 500:
            return f'HTTP {response.status_code}, outcome unknown'
        try:
            result = response.json()
            code = result['code']
            if code == 0:
                self.store.settle_send(bot, seq, result['data']['message_id'])
                return None
            message = str(result.get('msg', ''))[:200]
        except (ValueError, KeyError, TypeError):
            code, message = response.status_code, 'unreadable response'
        if code in STALE_TOKEN:
            self.token = None
        self.store.settle_send(bot, seq)  # Feishu refused the request
        return f'refused: {code} {message}'

    def tenant_token(self):
        if not self.token or time.monotonic() >= self.token_until:
            response = self.client.post('/open-apis/auth/v3/tenant_access_token/internal',
                                        json={'app_id': self.app_id, 'app_secret': self.secret})
            result = response.json()
            if result['code'] != 0:
                raise ValueError(f'{result["code"]} {str(result.get("msg", ""))[:200]}')
            self.token, self.token_until = result['tenant_access_token'], time.monotonic() + max(result['expire']-300, 60)
        return self.token
