"""The service that owns the worker of every Bot, and the meaning of every command. See REFERENCE.md."""
import argparse
import json
import os
import re
import signal
import sys
import time
from concurrent.futures import wait
from copy import deepcopy
from pathlib import Path

from bot_host import owner, webhook
from bot_host.edge import unit_files
from bot_host.edge.consumer import turn_timeout
from bot_host.edge.failures import (
    COMMAND_ERRORS,
    REPEAT,
    Unavailable,
    UnknownBot,
    Unsent,
)
from bot_host.edge.pump import Pump
from bot_host.edge.server import Handler, Server, request_host
from bot_host.ledger.control import (
    Control,
    EventConflict,
    InvalidReceipt,
    StaleProfile,
    owner_thread,
)
from bot_host.ledger.policy import TOOLS, validate_policy
from bot_host.ledger.schema import OWNER
from bot_host.snapshots import idle_snapshot, retired
from bot_host.units import (
    cells,
    connector_proxy,
    model_proxy,
    ov_memory_proxy,
    sentinel,
)
from bot_host.units.catalog import Catalog, needs_catalog
from bot_host.units.runtime import (
    CellRuntime,
    DockerRuntime,
    ProcessRuntime,
    VeFaaSCellRuntime,
)

BACKENDS = {'process': ProcessRuntime, 'docker': DockerRuntime, 'cells': CellRuntime, 'vefaas_cells': VeFaaSCellRuntime}
REVISION = re.compile('[0-9]{1,18}')
VISIT_WAIT = 180
VISIT_ANSWER = 60


def _parse_grant_args(rest):
    """Parse optional token_file and --policy auto|ask|deny from grant arguments."""
    token_file = None
    policy = None
    index = 0
    while index < len(rest):
        arg = rest[index]
        if arg == '--policy':
            if policy is not None or index + 1 >= len(rest):
                raise ValueError('expected a single --policy auto|ask|deny')
            policy = rest[index + 1]
            index += 2
        elif isinstance(arg, str) and not arg.startswith('--') and token_file is None:
            token_file = arg
            index += 1
        else:
            raise ValueError('unexpected grant argument')
    return token_file, 'auto' if policy is None else policy


def _parse_mode_flag(rest):
    """Parse optional --read-only flag for alarms and crons."""
    if not rest:
        return 'normal'
    if rest == ('--read-only',):
        return 'read_only'
    raise ValueError('expected optional --read-only')


def _parse_reason_flag(rest, default):
    """Parse optional --reason <text> flag for reject-intent."""
    if not rest:
        return default
    if len(rest) == 2 and rest[0] == '--reason' and isinstance(rest[1], str):
        return rest[1]
    raise ValueError('expected optional --reason <text>')


def _parse_connector_args(rest):
    """Parse optional token_file, --preset, --read-prefix, --write-prefix, and --policy for connector."""
    token_file = None
    preset = None
    read_prefixes = []
    write_prefixes = []
    policy = None
    index = 0
    while index < len(rest):
        arg = rest[index]
        if arg == '--preset':
            if preset is not None or index + 1 >= len(rest):
                raise ValueError('expected a single --preset github|feishu|webhook')
            preset = rest[index + 1]
            index += 2
        elif arg == '--read-prefix':
            if index + 1 >= len(rest):
                raise ValueError('expected prefix after --read-prefix')
            read_prefixes.append(rest[index + 1])
            index += 2
        elif arg == '--write-prefix':
            if index + 1 >= len(rest):
                raise ValueError('expected prefix after --write-prefix')
            write_prefixes.append(rest[index + 1])
            index += 2
        elif arg == '--policy':
            if policy is not None or index + 1 >= len(rest):
                raise ValueError('expected a single --policy auto|ask|deny')
            policy = rest[index + 1]
            index += 2
        elif isinstance(arg, str) and not arg.startswith('--') and token_file is None:
            token_file = arg
            index += 1
        else:
            raise ValueError('unexpected connector argument')
    if preset is None and not read_prefixes and not write_prefixes:
        preset = 'webhook'
    if preset is not None:
        if preset not in connector_proxy.PRESETS:
            raise ValueError(f'unknown preset: {preset}')
        defaults = connector_proxy.PRESETS[preset]
        if not read_prefixes:
            read_prefixes = list(defaults['read'])
        if not write_prefixes:
            write_prefixes = list(defaults['write'])
    for prefix in (*read_prefixes, *write_prefixes):
        if prefix != '/':
            connector_proxy.normalize_subpath(prefix)
    return token_file, read_prefixes, write_prefixes, 'ask' if policy is None else policy


class Resolved(dict):
    """A policy that the catalog confirmed without the command lock, for the registration that had the name before."""
    registration_id = None


class Host:
    def __init__(self, root, backend='process', idle=10, pump=Pump, owner_gateway=None, self_enroll=False):
        gateway = owner.Gateway(owner_gateway) if owner_gateway is not None else None
        if gateway and os.environ.get('BOT_DEERFLOW_ROOT'):
            raise ValueError('BOT_DEERFLOW_ROOT is a single-user catalog; owner mode cannot offer it')
        if self_enroll and not gateway:
            raise ValueError('--self-enroll needs --owner-gateway')
        # A name, or for a drill a runtime class. It is set before the first tick, which starts the units of a restart.
        self.root, self.backend, self.idle, self.pump = root, BACKENDS.get(backend, backend), idle, pump
        turn_timeout()
        self.shutdown_grace = int(os.environ.get('BOT_SHUTDOWN_GRACE', '15'))
        if not 0 <= self.shutdown_grace <= 300:
            raise ValueError('BOT_SHUTDOWN_GRACE must be between 0 and 300 seconds')
        target = idle_snapshot.configured(self.backend)
        publishers = idle_snapshot.publisher_limit() if target else None
        # Before the first pump: all units share these, and bad settings must stop the host.
        proxy = model_proxy.shared()
        self.model = proxy.model if proxy else None
        self.cloud = None
        publisher = idle_snapshot.IdleSnapshots
        if backend == 'kubernetes':
            from bot_host.cloud.cloud import Cluster
            from bot_host.cloud.cloud_snapshot import CloudIdleSnapshots
            if proxy:
                raise ValueError('Kubernetes units cannot reach the host loopback model proxy')
            self.cloud = Cluster()
            publisher = CloudIdleSnapshots
            if target:
                target = self.cloud.bucket, self.cloud.endpoint
        elif issubclass(self.backend, CellRuntime):
            cells.shared()
        elif issubclass(self.backend, VeFaaSCellRuntime):
            from bot_host.units import vefaas_cells
            vefaas_cells.shared(root)
        self.catalog = None
        self.memory_proxy = None
        try:
            self.memory_proxy = ov_memory_proxy.shared(root)
            if self.cloud and self.memory_proxy:
                raise ValueError('Kubernetes units cannot reach the host loopback memory proxy')
            if not self.cloud and (checkout := os.environ.get('BOT_DEERFLOW_ROOT')):
                self.catalog = Catalog(Path(checkout).resolve(strict=True))
            self.store = Control(root, cloud=self.cloud.target if self.cloud else None, owned=gateway is not None,
                                 snapshots=target)
        except Exception:
            if self.memory_proxy:
                self.memory_proxy.close()
            if self.catalog:
                self.catalog.close()
            if self.cloud:
                self.cloud.close()
            raise
        self.sentinel = sentinel.Sentinel(self.store)
        self.connector_proxy = connector_proxy.ConnectorProxy(self.store, self.sentinel)
        self.owners = owner.Owners(gateway, self.store, root, self_enroll) if gateway else None
        self.snapshots = publisher(self.store, target, publishers) if target else None
        self.sweeper = retired.RetiredSweeper(self.store)
        self.pumps = {}
        self.store.catalog()
        self.tick()
        self.sweeper.start()

    def worker(self, bot, unit):
        worker = self.pump(self.store, bot, unit, self.idle)
        worker.registration_id = unit.registration_id
        worker.snapshots = self.snapshots
        if self.owners:
            account = self.store.account(bot)
            worker.refusal = lambda: self.owners.check(account)
        return worker

    def build(self, registration_id):
        """A worker for one registration, or None if that ended before the worker was complete.

        A delete can end at any moment, and the unit and the owner are looked up by the reusable name. No lock covers
        the construction. Instead the registration is read before and after it: an ID never returns, so if both reads
        find it, everything in between belongs to it.
        """
        row = self.store.registration(registration_id)
        if row is None:
            return None
        root = self.root / 'units' / row['bot']
        try:
            unit = self.cloud.runtime(root, self.store) if self.cloud else self.backend(root)
            unit.registration_id = registration_id
            unit.sentinel = self.sentinel
            unit.connector_proxy = self.connector_proxy
            unit.memory_proxy = self.memory_proxy
            unit.owner_account = row.get('account')
            unit.display_name = row['display_name']
            unit.instructions = row['instructions']
            unit.policy = row['policy']
            unit.catalog = self.catalog
            unit.generations = self.store
            worker = self.worker(row['bot'], unit)
        except Exception:
            if self.store.registration(registration_id) is None:
                return None
            raise
        return worker if self.store.registration(registration_id) else None

    def tick(self):
        """Fire what is due and give every registration one worker.

        A finished delete leaves the roster before its worker reports `deleted`. So these workers go first, and the
        roster that is read afterwards cannot list their Bots. A worker of an earlier registration keeps the name
        until its thread has ended.

        Only `build` reads a profile here, so an invalid one cannot end the server loop for the workers that run. A
        starting host reads the whole catalog before its first tick, so there an invalid one stops it before any worker.
        """
        self.pumps = {bot: worker for bot, worker in self.pumps.items() if worker.phase != 'deleted'}
        roster = self.store.roster()
        if any(row['alarm'] is not None and row['alarm'] <= time.time() for row in roster):
            self.store.fire_due()
        known = {row['bot']: row['registration_id'] for row in roster}
        for bot, worker in list(self.pumps.items()):
            if known.get(bot) != worker.registration_id and self.store.registration_id(bot) != worker.registration_id:
                worker.shutdown.set()
                if not worker.is_alive():
                    del self.pumps[bot]
        for bot, registration_id in known.items():
            if bot not in self.pumps and (worker := self.build(registration_id)):
                try:
                    worker.start()
                except RuntimeError as error:  # no thread left: the next tick tries again, and the other Bots go on
                    print(f'{bot}: worker not started: {error}', flush=True)
                    continue
                self.pumps[bot] = worker

    def tick_after_commit(self):
        """Start the worker of a stored registration. A failure must not deny what is stored; the server loop ticks again."""
        try:
            self.tick()
        except (*COMMAND_ERRORS, KeyError) as error:
            print(f'worker start failed after a registration: {type(error).__name__}', flush=True)

    def close(self):
        deadline = time.monotonic() + self.shutdown_grace
        self.sweeper.shutdown.set()
        for worker in self.pumps.values():
            worker.shutdown.set()
        for worker in self.pumps.values():
            worker.join(max(0, deadline - time.monotonic()))
        for worker in self.pumps.values():
            if worker.is_alive():
                worker.interrupt_turn()
        for worker in self.pumps.values():
            worker.join()
        self.sweeper.join(1)
        self.sentinel.close()
        self.connector_proxy.close()
        if self.memory_proxy:
            self.memory_proxy.close()
        if self.catalog:
            self.catalog.close()
        self.store.close()
        if self.cloud:
            self.cloud.close()

    def available_tools(self):
        tools = list(TOOLS)
        if self.cloud or not issubclass(self.backend, (CellRuntime, VeFaaSCellRuntime)):
            tools.remove('bash')
        if self.cloud:
            tools.remove('external_write')
            tools.remove('connector_call')
        return tools

    def options(self):
        result = {'model': self.model, 'tools': self.available_tools()}
        if self.catalog:
            result.update(self.catalog.options())
        return result

    def check_selection(self, policy):
        """Check a policy without a call to the catalog. Returns whether it also needs that call."""
        validate_policy(policy)
        if policy['model'] == 'host' and not self.model:
            raise ValueError('host model unavailable')
        if not set(policy['tools']).issubset(self.available_tools()):
            raise ValueError('tool unavailable')
        if needs_catalog(policy) and not self.catalog:
            raise ValueError('DeerFlow catalog unavailable')
        return needs_catalog(policy)

    def check_policy(self, policy):
        if self.check_selection(policy) and not isinstance(policy, Resolved):
            self.catalog.resolve(policy)

    def registration_id(self, bot):
        return self.store.registration_id(bot)

    def prepare(self, command):
        """The slow catalog work of a command, or None if it has none.

        Call this with the command lock and the returned function without it. That function returns another one, which
        ends the command and needs the lock again. A command that the host refuses anyway has no catalog work: the
        normal path reports the refusal. Everything that can change in between is checked again when the command ends.
        """
        prefix, account = [], None
        creation = None
        if isinstance(command, list) and len(command) == 3 and command[0] == 'desk':
            _, account, desk_command = command
            prefix = command[:2]
            if (account is not None) != bool(self.owners):
                return None
            match desk_command:
                case ['options'] | ['register', str(), str(), *_]:
                    pass
                case ['create', str() as client_id, str() as name, str() as instructions, policy]:
                    creation = client_id, name, instructions, policy
                    if self.store.created(*creation, account=account):
                        return None
                case ['update', str() as bot, str(), _, _, _, str()] if self.store.account(bot) == account:
                    pass
                case _:
                    return None
            command = desk_command
        registration_id = None
        match command:
            case ['options']:
                return self.prepare_options
            case ['register', _, _, str(), str(), policy]:
                position = 5
            case ['register-for', str(), _, _, str(), str(), policy]:
                position = 6
            case ['create', _, _, _, policy] if prefix:
                position = 4
            case ['update', str() as bot, _, _, _, policy, *version] if len(version) < 2:
                position = 5
                registration_id = self.registration_id(bot)
            case _:
                return None
        if not self.check_selection(policy):
            return None

        def failed(error):
            """A repeat of a creation can fail here while the first request is already done. Then this is no refusal."""
            if creation and self.store.created(*creation, account=account):
                return self.dispatch([*prefix, command])
            raise error

        def resolve():
            try:
                self.catalog.resolve(policy)
            except COMMAND_ERRORS as error:
                failure = error if isinstance(error, (PermissionError, ValueError)) else Unavailable(str(error))
                return lambda: failed(failure)
            resolved = Resolved(policy)
            resolved.registration_id = registration_id
            confirmed = [*command[:position], resolved, *command[position + 1:]]
            return lambda: self.dispatch([*prefix, confirmed] if prefix else confirmed)

        return resolve

    def prepare_options(self):
        options = self.options()
        return lambda: options

    def dispatch(self, command):
        if command[:1] == ['desk']:
            _, account, desk_command = command
            return self.as_desk(account, desk_command)
        return self.execute(*command)

    def subscription(self, bot, route, seq, run_id):
        if type(seq) is not int or not all(isinstance(field, str) and field for field in (bot, route, run_id)):
            raise ValueError('invalid stream request')
        worker = self.pumps.get(bot)
        if not worker or worker.phase != 'busy' or worker.revoked.is_set():
            raise ValueError('no active turn')
        unit = worker.runtime
        client = unit.client
        if not client or client.is_closed or not self.current_turn(bot, route, seq, run_id):
            raise ValueError('stale turn')
        return worker, client, dict(unit.headers), dict(client.cookies)

    def current_turn(self, bot, route, seq, run_id):
        """Whether the owner's own turn is this one. A desk never follows an external conversation."""
        event = self.store.pending(bot)
        return event and (event['audience'], event['route'], event['seq'], event['run_id']) == (OWNER, route, seq, run_id)

    def register(self, account, bot, route, *profile):
        if len(profile) not in (0, 2, 3) or not all(isinstance(field, str) for field in profile[:2]):
            raise ValueError('expected a bot, a route and an optional profile')
        if len(profile) == 3:
            self.check_policy(profile[2])
        self.store.register(bot, route, *profile, account=account)
        self.tick_after_commit()
        return {'bot': bot, 'route': route}

    def create(self, account, client_id, name, instructions, *policy):
        """Register a Bot that a client named, once. A repeat skips the policy check: a tool or model can be gone since then."""
        if len(policy) > 1 or not isinstance(name, str) or not isinstance(instructions, str):
            raise ValueError('expected a client ID and a profile')
        if policy and not self.store.created(client_id, name, instructions, *policy, account=account):
            self.check_policy(*policy)
        created = self.store.create(client_id, name, instructions, *policy, account=account)
        self.tick_after_commit()
        return created

    def observed(self, row, pump):
        """A status row with what its worker holds in memory. It reads neither the store nor the disk."""
        return dict(row, phase=pump.phase, error=pump.error, drained=pump.drained, held=pump.held, sqlite=getattr(pump.runtime, 'sqlite', None),
                    **({'editable_blocked': True, 'retry_token': pump.retry_token}
                       if not row['deleting'] and pump.recoverable() else {}),
                    **({'stop_token': pump.stop_token} if not row['deleting'] and pump.stop_token and not pump.is_alive() else {}),
                    **({'cloud_unit': pump.runtime.unit} if self.cloud else {}))

    def as_desk(self, account, command):
        """Run a desk command. In owner mode the account comes from a verified session and limits every Bot."""
        if (account is not None) != bool(self.owners):
            raise ValueError('the desk and the host run in different modes')
        match command:
            case ['options']:
                return self.execute(*command)
            case ['status']:
                # A stored Bot without a worker is listed too: a page takes one that is missing for deleted.
                return [self.observed(row, pump) if (pump := self.pumps.get(row['bot']))
                        else dict(row, phase='deleting' if row['deleting'] else 'starting', error=None, drained=None, held=None, sqlite=None)
                        for row in self.store.desk_status(account)]
            case ['register', str() as bot, str() as route, *profile]:
                return self.register(account, bot, route, *profile)
            case ['create', client_id, name, instructions, *policy]:
                return self.create(account, client_id, name, instructions, *policy)
            case (['update' | 'delete' | 'retry' | 'stream', str() as bot, str(), *_] | ['history', str(), str() as bot]
                  | ['web', str(), str(), str(), str() as bot] | ['handoff', str(), str(), str(), str() as bot, str()]
                  | ['approvals' | 'audit-intents', str() as bot]
                  | ['approve-intent', str() as bot, str()]
                  | ['reject-intent', str() as bot, str(), *_]):
                if self.store.account(bot) != account:
                    raise ValueError('unknown bot')
            case ['history' | 'web', *_] if account is None:
                pass
            case _:
                raise ValueError('not a desk command')
        if command[0] == 'approve-intent':
            if len(command) != 3 or not command[2]:
                raise ValueError('expected approve-intent <bot> <intent>')
            actor = f'owner:{account}' if account is not None else 'owner'
            return self.sentinel.approve(command[1], command[2], decided_by=actor)
        if command[0] == 'reject-intent':
            if len(command) < 3 or not command[2]:
                raise ValueError('expected reject-intent <bot> <intent> [--reason <text>]')
            actor = f'owner:{account}' if account is not None else 'owner'
            reason = _parse_reason_flag(tuple(command[3:]), f'rejected by {actor}')
            return self.store.reject_approval(command[1], command[2], reason=reason, decided_by=actor)
        if command[0] == 'update':
            if len(command) != 7 or not isinstance(command[6], str):
                raise ValueError('a desk update must name the profile version that it edits')
            try:
                return self.execute(*command)
            except StaleProfile as error:
                return {'error': str(error), 'stale': True}
        return self.subscription(*command[1:]) if command[0] == 'stream' else self.execute(*command)

    def access(self, account, ask):
        """The answer of `ask` for the desk. A sleeping Bot forgets a refusal that is over, because it asks again only before a wake."""
        try:
            state = ask()
        except owner.Unverified as error:
            raise (PermissionError if error.denied else Unavailable)(str(error)) from None
        if state == 'ready':
            for pump in list(self.pumps.values()):
                if pump.held and pump.phase == 'stopped' and not pump.revoked.is_set() and self.store.account(pump.bot) == account:
                    pump.held = None
        return {'state': state}

    @staticmethod
    def is_ingress(command):
        """Whether `ingress` answers this command, which then runs without the command lock."""
        if not isinstance(command, list):
            return False
        asks_access = (len(command) == 3 and command[0] == 'desk' and isinstance(command[2], list)
                       and command[2][:1] in (['access'], ['connect']))
        return asks_access or bool(command) and command[0] in (
            'enroll-owner', 'im-binding', 'im-registrations', 'im-send', 'im-receipt', 'webhook-send', 'worker-receipt')

    def ingress(self, command):
        """Commands that ask the classic Gateway. They use the store only, so they need no server lock.

        `im-registrations` asks no Gateway: a deletion must stay visible when the owner cannot be verified.
        """
        match command:
            case ['im-registrations', *registration_ids] if (0 < len(registration_ids) <= 100
                                                             and all(isinstance(item, str) for item in registration_ids)):
                return {'registrations': self.store.registration_states(registration_ids)}
            case ['enroll-owner', str() as token_file] if self.owners:
                return {'account': self.owners.enroll(token_file)}
            case ['desk', str() as account, ['access']] if self.owners:
                return self.access(account, lambda: self.owners.access(account))
            case ['desk', str() as account, ['connect', str() as token]] if self.owners:
                return self.access(account, lambda: self.owners.connect(account, token))
            case ['im-binding', str() as bot, str() as route]:
                binding = self.store.binding(bot, route)
                self.require_owner(bot)
                return binding
            case ['im-send', str() as bot, str() as route, str() as registration_id, str() as event_id, str() as text]:
                self.store.check_binding(bot, route, registration_id)
                self.require_owner(bot)
                return self.store.accept(route, event_id, text, expected_bot=bot, registration_id=registration_id)
            case ['webhook-send', str() as bot, str() as route, str() as registration_id, str() as event_id, str() as text]:
                self.store.check_binding(bot, route, registration_id)
                self.require_owner(bot)
                try:
                    return self.store.accept(route, event_id, text, source='webhook', expected_bot=bot, registration_id=registration_id)
                except EventConflict as error:
                    return {'conflict': str(error)}
            case ['worker-receipt', str() as bot, str() as route, str() as registration_id, str() as item, str() as outcome, str() as text]:
                self.store.check_binding(bot, route, registration_id)
                self.require_owner(bot)
                try:
                    return self.store.accept_worker_receipt(bot, route, registration_id, item, outcome, text)
                except InvalidReceipt as error:
                    return {'invalid': str(error)}
                except EventConflict as error:
                    return {'conflict': str(error)}
            case ['im-receipt', str() as bot, str() as route, str() as registration_id, int() | str() as seq]:
                self.store.check_binding(bot, route, registration_id)
                self.require_owner(bot)
                return self.store.receipt(bot, int(seq), route=route, registration_id=registration_id)
            case _:
                raise ValueError('bad ingress command, or no owner mode')

    def item_request(self, command):
        """The worker and the change of an Item command. It reads the store only; `answer_items` does the waiting.

        The unit alone knows the rules of Items, so a malformed change is refused there and not here.
        """
        match command:
            case ['items', str() as bot]:
                change = None
            case ['item', str() as bot, 'create', str() as key, str() as title]:
                change = {'key': key, 'action': 'create', 'title': title}
            case ['item', str() as bot, 'move', str() as key, str() as item_id, int() | str() as revision, str() as state, *prompt] if (
                    not prompt or len(prompt) == 1 and isinstance(prompt[0], str)):
                if not REVISION.fullmatch(str(revision)):
                    raise ValueError('the revision must be a whole number')
                change = {'key': key, 'action': 'move', 'id': item_id, 'revision': int(revision), 'state': state,
                          **({'prompt': prompt[0]} if prompt else {})}
            case _:
                raise ValueError('expected items <bot>, item <bot> create <key> <title>, or '
                                 'item <bot> move <key> <id> <revision> <state> [<prompt>]')
        worker = self.pumps.get(bot)
        if not worker or self.store.registration_id(bot) != worker.registration_id or self.store.deleting(bot):
            raise UnknownBot
        return worker, change

    def desk_item_request(self, account, command, confirm):
        """The worker, the change and the gate of an Item command from a desk. Like `item_request` it only reads the store.

        A desk names the route and the configuration version that it shows, so a Bot registered again under the same
        name and route is refused. The gate asks everything again: the owner, then the session through `confirm`, and
        last the registration, which is a local read. The worker belongs to one registration, whose ID never returns.
        """
        if (account is not None) != bool(self.owners):
            raise ValueError('the desk and the host run in different modes')
        match command:
            case ['items' | 'item' as name, str() as bot, str() as route, str() as version, *change]:
                worker, change = self.item_request([name, bot, *change])
            case _:
                raise ValueError('a desk Item command must name the Bot, its route and its configuration version')

        def selected():
            found = self.store.selection(bot, route, account)
            if not found or found[0] != worker.registration_id:
                raise UnknownBot
            if found[1] != version:
                raise StaleProfile('the Bot changed since this version')

        def gate():
            if worker.refusal and (refusal := worker.refusal()):
                raise PermissionError(f'owner not verified: {refusal}')
            confirm()
            selected()

        selected()
        return worker, change, gate

    def desk_file_request(self, account, command):
        """The work of a file command from a desk, and a check that its Bot is still the same one.

        The files are read without the command lock. A registration ends only after its directory is gone, and its ID
        never returns, so an answer between two equal checks holds files of this registration only.
        """
        if (account is not None) != bool(self.owners):
            raise ValueError('the desk and the host run in different modes')
        match command:
            case ['files', str() as bot, str() as route]:
                work = unit_files.listing
            case ['file', str() as bot, str() as route, str() as path]:
                def work(root, thread):
                    return unit_files.read(root, thread, path)
            case _:
                raise ValueError('expected files <bot> <route> or file <bot> <route> <path>')
        if not self.store.selection(bot, route, account):
            raise UnknownBot
        if self.cloud:
            return None
        worker = self.pumps.get(bot)
        if not worker:
            raise Unavailable('the Bot is starting')

        def answer():
            found = work(worker.runtime.root, owner_thread(bot))
            selected = self.store.selection(bot, route, account)
            if not selected or selected[0] != worker.registration_id:
                raise UnknownBot
            return found

        return answer

    def answer_items(self, worker, change, gate=None, patience=None):
        """Wait for the pump of one registration, without the command lock. Every wait here has an end."""
        patience = VISIT_WAIT if patience is None else patience
        if worker.refusal and (refusal := worker.refusal()):
            raise PermissionError(f'owner not verified: {refusal}; nothing was sent')
        future = worker.ask_items(change, gate)
        wait([future], patience)
        if future.cancel():
            raise Unsent(f'the Bot had no time for an Item request within {patience} seconds (phase {worker.phase}, '
                         f'snapshot {worker.snapshot}); nothing was sent. Repeat the command later')
        wait([future], VISIT_ANSWER)
        if not future.done():
            raise RuntimeError(f'the unit did not answer in time. {REPEAT}')
        return future.result()

    def require_owner(self, bot):
        if self.owners and (refusal := self.owners.check(self.store.account(bot))):
            raise PermissionError(f'owner not verified: {refusal}')

    def execute(self, command, *args):
        match command, args:
            case 'options', ():
                return self.options()
            case 'register', (bot, route, *profile):
                return self.register(None, bot, route, *profile)
            case 'register-for', (str() as account, bot, route, *profile):
                return self.register(account, bot, route, *profile)
            case 'update', (bot, route, name, instructions, policy, *version) if len(version) < 2:
                self.check_policy(policy)
                if isinstance(policy, Resolved) and policy.registration_id != self.registration_id(bot):
                    raise StaleProfile('the bot was registered again since this request')
                worker = self.pumps.get(bot)
                if not worker:
                    raise ValueError('bot must be stopped')
                with worker.profile:
                    if worker.phase != 'stopped' and not worker.recoverable():
                        raise ValueError('bot must be stopped')
                    self.store.update(bot, route, name, instructions, policy, blocked=worker.recoverable(),
                                      version=version[0] if version else None)
                    worker.runtime.display_name = name.strip()
                    worker.runtime.instructions = instructions.strip()
                    worker.runtime.policy = deepcopy(dict(policy))
                return {'bot': bot, 'route': route}
            case 'confirm-stop', (bot, token):
                worker = self.pumps.get(bot)
                if (not worker or worker.is_alive() or not worker.stop_token or token != worker.stop_token
                        or self.store.deleting(bot)):
                    raise ValueError('no matching unconfirmed idle stop')
                replacement = self.worker(bot, worker.runtime)
                replacement.phase = 'draining'
                replacement.shutdown_run = worker.shutdown_run
                self.pumps[bot] = replacement
                replacement.start()
                return {'confirming_stop': bot}
            case 'cloud-retry', (bot, token):
                worker = self.pumps.get(bot)
                if (not self.cloud or not worker or worker.is_alive() or worker.phase != 'blocked' or worker.stop_token
                        or not worker.provision_token or token != worker.provision_token or self.store.deleting(bot)):
                    raise ValueError('no matching refused cloud provisioning')
                replacement = self.worker(bot, worker.runtime)
                self.pumps[bot] = replacement
                replacement.start()
                return {'retrying_provision': bot}
            case 'retry', (bot, route, token):
                worker = self.pumps.get(bot)
                if not worker or not worker.recoverable() or token != worker.retry_token:
                    raise ValueError('stale retry or stop not confirmed')
                replacement = self.build(worker.registration_id)
                if not replacement:
                    raise ValueError('stale retry: the registration has ended')
                self.store.operator_retry(bot, route)
                self.pumps[bot] = replacement
                replacement.start()
                return {'retrying': bot}
            case 'rescue-sync', (str() as bot,):
                worker = self.pumps.get(bot)
                if not worker or self.store.deleting(bot):
                    raise ValueError('unknown bot')
                if not isinstance(worker.runtime, VeFaaSCellRuntime):
                    raise TypeError('rescue-sync is only supported for vefaas_cells bots')
                if worker.phase == 'blocked' and worker.is_alive():
                    worker.join(0.1)
                if worker.is_alive():
                    raise ValueError('bot must be blocked before rescue-sync')
                replacement = self.worker(bot, worker.runtime)
                replacement.phase = 'draining'
                replacement.sync_recovery = 'rescue'
                replacement.shutdown_run = worker.shutdown_run
                self.pumps[bot] = replacement
                replacement.start()
                return {'rescuing_sync': bot, 'rescued_files_location': 'archive_only'}
            case 'discard-sync', (str() as bot, *rest):
                if len(rest) != 1 or rest[0] not in ('--confirm', True):
                    raise ValueError('discard-sync requires --confirm')
                worker = self.pumps.get(bot)
                if not worker or self.store.deleting(bot):
                    raise ValueError('unknown bot')
                if not isinstance(worker.runtime, VeFaaSCellRuntime):
                    raise TypeError('discard-sync is only supported for vefaas_cells bots')
                if worker.phase == 'blocked' and worker.is_alive():
                    worker.join(0.1)
                if worker.is_alive():
                    raise ValueError('bot must be blocked before discard-sync')
                replacement = self.worker(bot, worker.runtime)
                replacement.phase = 'draining'
                replacement.sync_recovery = 'discard'
                replacement.shutdown_run = worker.shutdown_run
                self.pumps[bot] = replacement
                replacement.start()
                return {'discarding_sync': bot}
            case 'send', (route, event_id, text):
                return self.store.accept(route, event_id, text)
            case 'handoff', (route, event_id, text, bot, display_name):
                return self.store.accept(route, event_id, text, source='web', target=(bot, display_name))
            case 'web', (route, event_id, text, str() as bot):
                return self.store.accept(route, event_id, text, source='web', expected_bot=bot)
            case 'web', (route, event_id, text):
                return self.store.accept(route, event_id, text, source='web')
            case 'external', (str() as bot, str() as route):
                return self.store.add_external(bot, route)
            case 'externals', (str() as bot,):
                return self.store.externals(bot)
            case 'alarm', (bot, event_id, seconds, text, *rest):
                mode = _parse_mode_flag(tuple(rest))
                self.store.schedule(bot, event_id, time.time()+int(seconds), text, mode=mode)
                return {'scheduled': event_id, 'mode': mode} if mode == 'read_only' else {'scheduled': event_id}
            case 'cron', (str() as bot, str() as name, str() as expression, str() as text, *rest):
                mode = _parse_mode_flag(tuple(rest))
                return self.store.add_cron(bot, name, expression, text, mode=mode)
            case 'crons', (str() as bot,):
                return self.store.crons(bot)
            case 'cancel-cron', (str() as bot, str() as name):
                self.store.cancel_cron(bot, name)
                return {'cancelled': name}
            case 'wait', (str() as bot, str() as name, str() as rule, str() as text, *seconds) if len(seconds) < 2:
                pinned = webhook.load(self.root / 'webhook', rule)
                if not pinned or pinned['bot'] != bot or 'item' in pinned:
                    raise ValueError('this Bot has no such webhook rule')
                return self.store.add_wait(bot, name, rule, text, *map(int, seconds), route=pinned['route'],
                                           registration_id=pinned['registration_id'])
            case 'waits', (str() as bot,):
                return self.store.waits(bot)
            case 'cancel-wait', (str() as bot, str() as name):
                self.store.cancel_wait(bot, name)
                return {'cancelled': name}
            case 'delete', (bot, *route) if not route or len(route) == 1 and isinstance(route[0], str):
                self.store.begin_delete(bot, *route)
                worker = self.pumps.get(bot)
                if self.catalog and worker:
                    self.catalog.mcp.revoke(worker.runtime.root)
                if self.sentinel and worker:
                    self.sentinel.revoke(worker.runtime.root)
                if self.connector_proxy and worker:
                    self.connector_proxy.revoke(worker.runtime.root)
                if worker and (revoke_access := getattr(worker.runtime, 'revoke_access', None)):
                    revoke_access()
                if self.memory_proxy and worker:
                    self.memory_proxy.revoke(worker.runtime.root)
                if worker and worker.phase == 'blocked':
                    worker.join(1)  # its thread is about to end, and only a new worker retries
                if worker and worker.is_alive():
                    worker.abort()
                elif worker and getattr(worker.runtime, 'lease', None) is not None:
                    replacement = self.worker(bot, worker.runtime)
                    self.pumps[bot] = replacement
                    replacement.start()
                elif worker:  # blocked earlier: a new worker resumes the delete
                    del self.pumps[bot]
                    self.tick()
                return {'deleting': bot}
            case 'history', (route, str() as bot):
                return self.store.history(route, bot)
            case 'history', (route,):
                return self.store.history(route)
            case 'personas', (bot,):
                return self.store.personas(bot)
            case 'receipt', (bot, seq):
                return self.store.receipt(bot, int(seq))
            case 'grant', (str() as bot, str() as name, str() as url, *rest):
                token_file, policy = _parse_grant_args(tuple(rest))
                target_url, target_token = sentinel.target(url, token_file)
                self.store.grant(bot, name, target_url, target_token, policy=policy)
                return {'bot': bot, 'grant': name, **({'policy': policy} if policy != 'auto' else {})}
            case 'grants', (str() as bot,):
                return self.store.grants(bot)
            case 'connector', (str() as bot, str() as name, str() as base_url, *rest):
                token_file, read_prefixes, write_prefixes, policy = _parse_connector_args(tuple(rest))
                target_url, target_token = connector_proxy.validate_target(base_url, token_file)
                self.store.add_connector(
                    bot, name, target_url, target_token,
                    read_prefixes=read_prefixes, write_prefixes=write_prefixes, policy=policy,
                )
                return {'bot': bot, 'connector': name, 'policy': policy,
                        'read_prefixes': read_prefixes, 'write_prefixes': write_prefixes}
            case 'connectors', (str() as bot,):
                return self.store.connectors(bot)
            case 'remove-connector', (str() as bot, str() as name):
                self.store.remove_connector(bot, name)
                return {'bot': bot, 'removed': name}
            case 'intents', (bot,):
                return self.store.intents(bot)
            case 'approvals', (str() as bot,):
                return self.store.approvals(bot)
            case 'audit-intents', (str() as bot,):
                return self.store.audit_intents(bot)
            case 'approve-intent', (str() as bot, str() as intent):
                return self.sentinel.approve(bot, intent, decided_by='operator')
            case 'reject-intent', (str() as bot, str() as intent, *rest):
                reason = _parse_reason_flag(tuple(rest), 'rejected by operator')
                return self.store.reject_approval(bot, intent, reason=reason, decided_by='operator')
            case 'intent', (bot, intent, 'accepted' | 'rejected' as decision):
                self.store.settle(bot, intent, decision, 'settled by the operator', held='unknown', decided_by='operator')
                return {'bot': bot, 'intent': intent, 'state': decision}
            case 'retired-snapshots', ():
                return self.sweeper.report()
            case 'forget-snapshots', (str() as unit,):
                self.store.forget_retired(unit)
                return {'forgotten': unit}
            case 'status', ():
                rows, epochs = self.store.status()
                return [dict(self.observed(row, pump),
                             **({'snapshot': {'state': pump.snapshot, 'epoch': epochs.get(row['bot'])}}
                                if row['bot'] in epochs or self.snapshots else {}),
                             **({'cloud_boot': pump.runtime.boot_summary()} if self.cloud else {}),
                             **({'cloud_retry_token': pump.provision_token}
                                if self.cloud and not row['deleting'] and pump.provision_token and not pump.is_alive() else {}))
                        for row in rows if (pump := self.pumps.get(row['bot']))]
            case _:
                raise ValueError('expected options, register, register-for, enroll-owner, update, retry, cloud-retry, confirm-stop, rescue-sync, discard-sync, personas, send, web, external, externals, alarm, cron, crons, cancel-cron, wait, waits, cancel-wait, items, item, history, '
                                 'receipt, im-binding, im-registrations, im-send, im-receipt, grant, grants, connector, connectors, remove-connector, intents, intent, approvals, audit-intents, approve-intent, reject-intent, retired-snapshots, forget-snapshots, status or delete; see REFERENCE, OWNER and SNAPSHOTS')


def parse_args(argv=None):
    parser = argparse.ArgumentParser()
    parser.add_argument('--root', type=Path, default=Path('.state'))
    parser.add_argument('--backend', choices=[*BACKENDS, 'kubernetes'], default='process')
    parser.add_argument('--idle', type=float, default=10)
    parser.add_argument('--owner-gateway', help='classic Gateway origin; serve verifies the owner of every Bot there')
    parser.add_argument('--self-enroll', action='store_true', help='serve lets every account of that Gateway enroll itself on the Bots page')
    parser.add_argument('--confirm', action='store_true', help='confirm discarding unsynced remote files for discard-sync')
    parser.add_argument('--policy', choices=('auto', 'ask', 'deny'), help='Sentinel approval policy for grant or connector')
    parser.add_argument('--preset', choices=tuple(connector_proxy.PRESETS), help='connector prefix preset')
    parser.add_argument('--read-prefix', action='append', default=[], help='allowed read path prefix for connector')
    parser.add_argument('--write-prefix', action='append', default=[], help='allowed write path prefix for connector')
    parser.add_argument('--read-only', action='store_true', help='enforce read-only proactive mode for cron or alarm')
    parser.add_argument('--reason', help='reason for rejecting a pending write intent')
    parser.add_argument('command', nargs='+')
    return parser.parse_args(argv)


def main():
    os.umask(0o077)
    args = parse_args()
    path = str(args.root / 'control.sock')
    if args.command == ['serve']:
        host = Host(args.root, args.backend, args.idle, owner_gateway=args.owner_gateway, self_enroll=args.self_enroll)
        try:
            Path(path).unlink(missing_ok=True)
            with Server(path, Handler) as server:
                server.host = host
                signal.signal(signal.SIGTERM, signal.default_int_handler)
                server.serve_forever(poll_interval=.1)
        except KeyboardInterrupt:
            pass
        finally:
            Path(path).unlink(missing_ok=True)
            host.close()
    else:
        command = list(args.command)
        if args.confirm:
            command.append('--confirm')
        if args.policy is not None:
            command.extend(['--policy', args.policy])
        if args.preset is not None:
            command.extend(['--preset', args.preset])
        for prefix in args.read_prefix:
            command.extend(['--read-prefix', prefix])
        for prefix in args.write_prefix:
            command.extend(['--write-prefix', prefix])
        if args.read_only:
            command.append('--read-only')
        if args.reason is not None:
            command.extend(['--reason', args.reason])
        response = request_host(path, command)
        print(json.dumps(response, ensure_ascii=False))
        if isinstance(response, dict) and 'error' in response:
            sys.exit(1)
