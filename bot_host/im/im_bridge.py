"""Connect Telegram and Feishu private chats to Bots of a running Host. See IM.md."""
import argparse
import contextlib
import json
import os
import signal
import sqlite3
import sys
import threading
import time
from pathlib import Path

from bot_host.im import im_telegram
from bot_host.im.im_core import (
    Courier,
    HostError,
    Ledger,
    only_one,
    quiet,
    read_secret,
    registration,
    retire_deleted,
    say,
)

REVIEW_SECONDS = 5
UNUSABLE = (OSError, ValueError, KeyError, TypeError, HostError, sqlite3.Error)


def feishu():
    """The Feishu SDK is large and optional, so only a configured app loads it."""
    from bot_host.im import im_feishu
    return im_feishu


def settings(path):
    """Read the operator's file. It names credential files and holds no credential itself."""
    config = json.loads(Path(path).read_text())
    if not isinstance(config, dict) or not config or config.keys() - {'telegram', 'feishu'}:
        raise ValueError('expected a telegram section, a feishu section or both')
    shapes = {'telegram': ({'token_file'}, set()), 'feishu': ({'app_id', 'secret_file'}, {'domain'})}
    for name, section in config.items():
        required, optional = shapes[name]
        if not isinstance(section, dict) or not required <= section.keys() <= required | optional:
            raise ValueError(f'bad {name} section')
    if 'feishu' in config and config['feishu'].get('domain', feishu().DOMAINS[0]) not in feishu().DOMAINS:
        raise ValueError('unknown Feishu domain')
    return config


def channels(config, ledger):
    result = {}
    if section := config.get('telegram'):
        result['telegram'] = im_telegram.Telegram(ledger, read_secret(section['token_file']))
    if section := config.get('feishu'):
        result['feishu'] = feishu().Feishu(ledger, section['app_id'], read_secret(section['secret_file']),
                                           section.get('domain', feishu().DOMAINS[0]))
    return result


def bind(ledger, control, config, provider, sender, bot, route):
    """Pin one sender to the registration that the Bot has now. Nothing else ever writes a registration ID.

    Bindings of deleted Bots end first, because they would hold the sender or the name while no bridge serves.
    """
    if provider not in config:
        raise ValueError(f'no {provider} section in the config')
    pattern = im_telegram.SENDER if provider == 'telegram' else feishu().SENDER
    if not pattern.fullmatch(sender):
        raise ValueError(f'bad {provider} sender ID')
    channel = channels({provider: config[provider]}, ledger)[provider]
    account = channel.account
    channel.close()
    pinned = registration(control, bot, route)
    with contextlib.suppress(*UNUSABLE):
        retire_deleted(ledger, control)
    number = ledger.bind(provider, account, sender, bot, route, pinned)
    return {'binding': number, 'provider': provider, 'account': account, 'sender': sender,
            'bot': bot, 'route': route, 'registration_id': pinned}


class Bridge:
    def __init__(self, ledger, control, adapters):
        self.ledger, self.control, self.adapters = ledger, control, adapters
        self.stop = threading.Event()
        self.couriers = {}
        self.foreign = set()
        self.next_review = 0
        self.review_problem = None
        self.listeners = [threading.Thread(target=adapter.listen, args=(self.stop,), name=name, daemon=True)
                          for name, adapter in adapters.items()]

    def start(self):
        self.tick()
        for listener in self.listeners:
            listener.start()

    def review(self):
        """End the bindings of deleted Bots, also idle, stale and foreign ones, for which no courier asks the Host."""
        if time.monotonic() < self.next_review:
            return
        problem = None
        try:
            retire_deleted(self.ledger, self.control)
        except HostError as error:
            problem = f'the Host refused: {error}'
        except UNUSABLE as error:
            problem = f'no usable answer: {type(error).__name__}'
        self.next_review = time.monotonic() + REVIEW_SECONDS
        if problem != self.review_problem:
            self.review_problem = problem
            say(f'deleted Bots are {"not detected: " + problem if problem else "detected again"}')

    def tick(self):
        """Follow the bindings. A thread that died unexpectedly ends the process, so a supervisor can restart it."""
        self.review()
        for number, courier in list(self.couriers.items()):
            if not courier.is_alive():
                if courier.crashed:
                    raise RuntimeError(f'{courier.name} ended unexpectedly')
                del self.couriers[number]
        for binding in self.ledger.active():
            if binding['id'] in self.couriers:
                continue
            adapter = self.adapters.get(binding['provider'])
            if not adapter or adapter.account != binding['account']:
                if binding['id'] not in self.foreign:
                    self.foreign.add(binding['id'])
                    say(f'binding {binding["id"]} belongs to another account and stays idle')
                continue
            courier = self.couriers[binding['id']] = Courier(self.ledger, adapter, binding, self.control, self.stop)
            courier.start()

    def serve(self):
        self.start()
        while not self.stop.wait(1):
            for listener in self.listeners:
                if not listener.is_alive():
                    raise RuntimeError(f'the {listener.name} listener ended unexpectedly')
            try:
                self.tick()
            except sqlite3.Error as error:
                say(f'ledger unavailable: {type(error).__name__}')

    def close(self):
        """Let a request in progress finish, so its outcome is recorded. Pollers are daemon threads."""
        self.stop.set()
        deadline = time.monotonic() + 45
        for courier in self.couriers.values():
            courier.join(max(0, deadline - time.monotonic()))
        for listener in self.listeners:
            if listener.is_alive():
                listener.join(6 if listener.name == 'feishu' else 0)
        for adapter in self.adapters.values():
            with contextlib.suppress(sqlite3.Error):
                adapter.note('stopped')


def serve(folder, control, config):
    with only_one(folder / 'serve.lock'):
        ledger = Ledger(folder)
        ledger.forget(time.time())
        bridge = Bridge(ledger, control, channels(config, ledger))
        signal.signal(signal.SIGTERM, signal.default_int_handler)
        say('serving ' + ', '.join(sorted(bridge.adapters)))
        try:
            bridge.serve()
        except KeyboardInterrupt:
            pass
        finally:
            bridge.close()


def main(arguments=None):
    os.umask(0o077)
    quiet()
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--root', type=Path, default=Path('.state'), help='state directory of the Host')
    parser.add_argument('--config', type=Path, help='JSON file that names the credential files')
    commands = parser.add_subparsers(dest='command', required=True)
    commands.add_parser('serve')
    commands.add_parser('status')
    command = commands.add_parser('bind')
    command.add_argument('provider', choices=['telegram', 'feishu'])
    for name in ('sender', 'bot', 'route'):
        command.add_argument(name)
    commands.add_parser('unbind').add_argument('binding', type=int)
    command = commands.add_parser('settle')
    command.add_argument('reply', type=int)
    command.add_argument('decision', choices=['arrived', 'retry', 'drop'])
    args = parser.parse_args(arguments)
    folder, control = args.root / 'im', args.root / 'control.sock'
    try:
        if not args.root.is_dir():
            raise ValueError('no state directory of a Host at --root')
        if args.command in ('serve', 'bind') and not args.config:
            raise ValueError(f'{args.command} needs --config')
        folder.mkdir(exist_ok=True, mode=0o700)
        if args.command == 'serve':
            return serve(folder, control, settings(args.config))
        ledger = Ledger(folder)
        try:
            if args.command == 'bind':
                result = bind(ledger, control, settings(args.config), args.provider, args.sender, args.bot, args.route)
            elif args.command == 'unbind':
                ledger.unbind(args.binding)
                result = {'unbound': args.binding}
            elif args.command == 'settle':
                ledger.settle(args.reply, args.decision)
                result = {'reply': args.reply, 'decision': args.decision}
            else:
                result = ledger.status()
        finally:
            ledger.close()
    except (OSError, ValueError, TypeError, RuntimeError, HostError, sqlite3.Error) as error:
        sys.exit(f'im: {error}')
    print(json.dumps(result, ensure_ascii=False))
