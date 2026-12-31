"""Feishu private chats: events through the official SDK's long connection, replies through the message API.

The app secret opens the connection, over TLS, so its events are authenticated and no public callback exists.
The SDK answers an event with 200 after the handler returned and with 500 when it raised, and Feishu then repeats it.
"""
import asyncio
import contextlib
import hashlib
import json
import re
import sqlite3
import threading
import time
from urllib.parse import urlsplit

import httpx
import lark_oapi
import lark_oapi.ws.client as sdk
from lark_oapi.ws.model import ClientConfig

from bot_host.im.im_core import Channel, Outcome, quiet

DOMAINS = ('https://open.feishu.cn', 'https://open.larksuite.com')
APP = re.compile('cli_[A-Za-z0-9]{4,64}')
SENDER = re.compile('ou_[A-Za-z0-9]{4,64}')
STALE_TOKEN = {99991661, 99991663, 99991668}
RATE_LIMIT = {230020, 99991400}
IN_PROGRESS = 230049
NOT_SENT = (httpx.ConnectError, httpx.ConnectTimeout, httpx.PoolTimeout, httpx.ProxyError)


class Connection(lark_oapi.ws.Client):
    """The SDK client with two changes: a bounded endpoint request, and a lost connection that ends start().

    The SDK reconnects inside a task that nobody awaits. A refusal there would leave start() waiting forever.
    """

    def __init__(self, *args, connected, **options):
        super().__init__(*args, **options)
        self.connected = connected
        self.failure = None

    def _get_conn_url(self):
        response = httpx.post(self._domain + '/callback/ws/endpoint', headers={'locale': 'zh'}, timeout=15,
                              json={'AppID': self._app_id, 'AppSecret': self._app_secret},
                              trust_env=self._domain.startswith('https:'))
        body = response.json()
        if body['code'] != 0:
            raise ConnectionError(f'error {int(body["code"])}')
        if config := body['data'].get('ClientConfig'):
            self._configure(ClientConfig(config))
        url = body['data']['URL']
        if self._domain.startswith('https:') and urlsplit(url).scheme != 'wss':
            raise ConnectionError('an endpoint without TLS')
        return url

    async def _connect(self):
        try:
            await super()._connect()
        except Exception as error:
            self.failure = str(error) if type(error) is ConnectionError else type(error).__name__
            raise
        self.connected()

    async def _reconnect(self):
        asyncio.get_running_loop().stop()
        raise ConnectionError('connection lost')


class Feishu(Channel):
    name = 'feishu'
    limit = 20_000
    window = 3000

    def __init__(self, ledger, app_id, secret, domain=DOMAINS[0]):
        super().__init__(ledger)
        if not isinstance(app_id, str) or not APP.fullmatch(app_id):
            raise ValueError('bad Feishu app ID')
        self.account, self.secret, self.domain = app_id, secret, domain
        self.client = httpx.Client(base_url=domain, timeout=httpx.Timeout(20, connect=5), follow_redirects=False,
                                   trust_env=domain.startswith('https:'), limits=httpx.Limits(max_keepalive_connections=0))
        self.token_lock = threading.Lock()
        self.token, self.token_until = None, 0

    def weigh(self, character):
        return len(character.encode())

    def on_message(self, data):
        """Runs on the connection's loop. Feishu allows three seconds, and this only commits to the local ledger.

        An exception, also the one for a full queue, becomes the 500 that makes Feishu offer the event again.
        """
        header, message, sender = data.header, data.event.message, data.event.sender
        if header.app_id != self.account:
            raise ValueError('event of another app')
        if message.chat_type != 'p2p' or sender.sender_type != 'user':
            return
        if not message.message_id or not sender.sender_id.open_id:
            raise ValueError('event without an identity')
        text = ''
        if message.message_type == 'text':
            content = json.loads(message.content)
            text = content.get('text') if isinstance(content, dict) else None
        self.receive(sender.sender_id.open_id, f'feishu:{message.message_id}', text if isinstance(text, str) else '',
                     int(message.create_time) / 1000)

    def connection(self):
        handler = lark_oapi.EventDispatcherHandler.builder('', '').register_p2_im_message_receive_v1(self.on_message).build()
        return Connection(self.account, self.secret, event_handler=handler, domain=self.domain,
                          log_level=lark_oapi.LogLevel.CRITICAL, connected=lambda: self.note('connected'))

    def listen(self, stop):
        """Hold one connection until the stop. The SDK runs on a module-level loop, so one process serves one app."""
        failures = 0
        while not stop.is_set():
            started = time.monotonic()
            loop = sdk.loop = asyncio.new_event_loop()
            asyncio.set_event_loop(loop)
            loop.set_exception_handler(lambda *details: None)
            connection = self.connection()
            quiet()
            loop.create_task(self.watch(stop))
            with contextlib.suppress(Exception):
                connection.start()
            self.end(loop, connection)
            if stop.is_set():
                break
            failures = 1 if time.monotonic() - started > 60 else min(failures + 1, 6)
            with contextlib.suppress(sqlite3.Error):
                self.note(f'connection failed: {connection.failure}' if connection.failure else 'connection lost')
            stop.wait(min(2 ** failures, 60))

    @staticmethod
    async def watch(stop):
        while not stop.is_set():
            await asyncio.sleep(.2)
        asyncio.get_running_loop().stop()

    @staticmethod
    def end(loop, connection):
        async def finish():
            others = asyncio.all_tasks() - {asyncio.current_task()}
            for task in others:
                task.cancel()
            await asyncio.gather(*others, return_exceptions=True)
            await asyncio.wait_for(connection._disconnect(), 5)
        with contextlib.suppress(Exception):
            loop.run_until_complete(finish())
        loop.close()

    def tenant_token(self):
        with self.token_lock:
            if not self.token or time.monotonic() >= self.token_until:
                response = self.client.post('/open-apis/auth/v3/tenant_access_token/internal',
                                            json={'app_id': self.account, 'app_secret': self.secret})
                body = response.json()
                if body['code'] != 0:
                    raise ValueError('refused')
                self.token = body['tenant_access_token']
                self.token_until = time.monotonic() + max(body['expire'] - 600, 60)
            return self.token

    def send(self, sender, text, key):
        """One request. Feishu keeps at most one message per uuid for an hour, so the same key is safe to repeat."""
        try:
            token = self.tenant_token()
        except (httpx.HTTPError, ValueError, KeyError, TypeError) as error:
            return Outcome('later', f'feishu gave no access token: {type(error).__name__}')
        payload = {'receive_id': sender, 'msg_type': 'text', 'content': json.dumps({'text': text}, ensure_ascii=False),
                   'uuid': hashlib.sha256(key.encode()).hexdigest()[:40]}
        try:
            response = self.client.post('/open-apis/im/v1/messages', params={'receive_id_type': 'open_id'}, json=payload,
                                        headers={'Authorization': 'Bearer ' + token})
        except NOT_SENT as error:
            return Outcome('later', f'feishu was not reached: {type(error).__name__}')
        except httpx.HTTPError as error:
            return Outcome('unknown', f'feishu: {type(error).__name__}')
        try:
            code = response.json()['code']
        except (ValueError, KeyError, TypeError):
            code = None
        if response.is_success and code == 0:
            return Outcome('sent')
        if type(code) is not int or code == 0 or code == IN_PROGRESS or not (response.is_success or 400 <= response.status_code < 500):
            return Outcome('unknown', f'feishu: HTTP {response.status_code}')
        if code in STALE_TOKEN:
            with self.token_lock:
                self.token = None
            return Outcome('later', 'feishu refused the access token')
        if code in RATE_LIMIT or response.status_code == 429:
            return Outcome('later', 'feishu limits the rate')
        return Outcome('refused', f'feishu: error {code}')

    def close(self):
        self.client.close()
