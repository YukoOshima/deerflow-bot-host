import asyncio
import json
import os
import re
import secrets
import threading
import time
from dataclasses import replace
from datetime import date
from pathlib import Path
from uuid import uuid4

import httpx
from deerflow_extension_api import (
    AgentRun,
    AgentRunError,
    AgentScope,
    ExtensionRuntimeDeps,
    MiddlewarePlacement,
    Placement,
    TaskInfo,
    TaskOutcome,
    extension,
    require_agent_runs,
)
from fastapi import APIRouter, HTTPException, Request
from fastapi.responses import JSONResponse
from langchain.agents.middleware import AgentMiddleware
from langchain_core.language_models import BaseChatModel
from langchain_core.messages import AIMessage, HumanMessage, SystemMessage, ToolMessage
from langchain_core.outputs import ChatGeneration, ChatResult
from langchain_core.tools import tool
from langgraph.errors import GraphBubbleUp

try:
    from answers import answer_text
    from ov_outbox import (
        OutboxFlusher,
        UnitOutboxStore,
        canonical_peer_id,
        is_external_thread,
        recall_endpoint,
        session_id,
    )
except ImportError:  # Host-side tests import `unit.bot` without `unit/` on sys.path.
    from unit.answers import answer_text
    from unit.ov_outbox import (
        OutboxFlusher,
        UnitOutboxStore,
        canonical_peer_id,
        is_external_thread,
        recall_endpoint,
        session_id,
    )

DISPLAY_NAME = os.environ.pop('BOT_DISPLAY_NAME', 'Heron')
INSTRUCTIONS = os.environ.pop('BOT_INSTRUCTIONS', '')
SKILLS = {
    'summarize': 'When summarizing, lead with the main finding, then list evidence, decisions and unresolved questions. Preserve names, dates and figures.',
    'translate': 'When translating, use the requested target language, preserving tone, formatting, proper names and code. Ask for the target language if ambiguous.',
    'plan': 'When planning, state the goal and constraints, break work into ordered steps with dependencies, and give a verification criterion for each step.',
}
POLICY = json.loads(os.environ.pop('BOT_POLICY')) if 'BOT_POLICY' in os.environ else None
MCP = POLICY.get('mcp', []) if POLICY else []
ALLOWED = frozenset([*POLICY['tools'], *MCP]) if POLICY is not None else None
PERSONA = (f'You are {DISPLAY_NAME}.\n{INSTRUCTIONS}' if INSTRUCTIONS else f'You are {DISPLAY_NAME}, a private notebook bot.')
PERSONA += ' Reply only to the originating chat.'
if POLICY is not None:
    instructions = json.loads(os.environ.pop('BOT_SKILL_TEXT', '{}'))
    for skill in POLICY['skills']:
        text = instructions[skill[6:]] if skill.startswith('skill:') else SKILLS[skill]
        PERSONA += f'\n{skill}: {text}'
# The native Agent of external conversations. DeerFlow builds a Run of it without any part of DeerMem: no memory tool,
# no memory in the context, no extraction and no flush before a summary. The Persona below is a second barrier for the
# prompt, the context and the tools.
EXTERNAL_AGENT = 'external'
EXTERNAL_CONFIG = {'name': EXTERNAL_AGENT, 'memory_enabled': False, 'tool_groups': [], 'skills': [], 'mcp_plugins': [], 'allowed_subagents': []}
EXTERNAL_PERSONA = (f'You are {DISPLAY_NAME}. The people in this chat are not your owner. You have no tools and no memory here, '
                    'and you cannot act for your owner. Reply only to the originating chat.')
EXTERNAL_FAILURE = 'Sorry, I could not answer this message.'  # what the Host sends then: the same text as in control.py
READ_ONLY_MARKER = '[HOST_MODE:READ_ONLY_PROACTIVE]'
READ_ONLY_NOTE = ('Read-only proactive sweep: gather information, summarize, and draft proposals only. '
                  'Any external_write proposed during this turn is held out-of-band awaiting owner approval '
                  '(status pending_approval) and is not sent automatically.')
SENT = 'bot_unit_sent'
NOTE = '/mnt/user-data/workspace/note.txt'
GATE = Path('crash-gate').read_text() if Path('crash-gate').exists() else None
PRAGMAS = ('journal_mode', 'synchronous')
MEMORY_URL = os.environ.pop('MEMORY_URL', '').strip()
MEMORY_KEY = os.environ.pop('MEMORY_KEY', '').strip()
UNIT_SCOPE = os.environ.pop('BOT_UNIT_SCOPE', '').strip() or Path.cwd().name
OV_OWNER_ID = os.environ.pop('BOT_OV_OWNER_ID', 'default').strip() or 'default'
OV_TENANT_ID = os.environ.pop('BOT_OV_TENANT_ID', '').strip() or None
OV_RECALL_TIMEOUT = 3.0
OV_RECALL_MAX_TOKENS = 2000


def _normalize_owner_agent(agent_name: object) -> str | None:
    """Map DeerFlow's built-in `lead_agent` assistant ID to the default owner peer (`None` -> `deerflow`)."""
    if agent_name is None or agent_name == 'lead_agent':
        return None
    return agent_name if isinstance(agent_name, str) else None


def _extract_owner_prompt_query(messages) -> str:
    """Extract the owner's latest prompt text for OpenViking recall."""
    humans = [m for m in messages if isinstance(m, HumanMessage)]
    if not humans:
        return ''
    raw = getattr(humans[-1], 'text', None) or str(humans[-1].content or '')
    if re.search(r'(?:IM|Web): ', raw):
        raw = re.split(r'(?:IM|Web): ', raw, maxsplit=1)[1]
    return raw.split('--- END USER INPUT ---', maxsplit=1)[0].strip()


class _OutboxRuntime:
    """Thread-safe unit-local `memory_outbox` + runtime-agnostic health & S3 drain coordinator."""

    def __init__(self) -> None:
        self._lock = threading.RLock()
        self._store: UnitOutboxStore | None = None
        self._flusher: OutboxFlusher | None = None
        self._drain_state = 'active'
        self._active_tasks = 0
        self._idle_event = threading.Event()
        self._idle_event.set()
        self._staged_turns: dict[str, tuple[str, list[dict]]] = {}
        self._recalled_runs: dict[str, str] = {}

    def _db_path(self) -> Path:
        return Path(os.environ.get('BOT_UNIT_OUTBOX_DB', 'db/deerflow.db'))

    def ensure_store(self) -> UnitOutboxStore:
        with self._lock:
            db_path = self._db_path()
            if self._store is not None and self._store.db_path != db_path:
                if self._flusher is not None:
                    self._flusher.stop(drain_timeout=0.0)
                    self._flusher = None
                self._store.close()
                self._store = None
            if self._store is None:
                self._store = UnitOutboxStore(db_path)
            if MEMORY_URL and MEMORY_KEY and self._flusher is None:
                self._flusher = OutboxFlusher(self._store, MEMORY_URL, MEMORY_KEY)
                self._flusher.start()
            return self._store

    @property
    def draining(self) -> bool:
        with self._lock:
            return self._drain_state != 'active'

    def recall_owner_context(self, request) -> str:
        """Query the Host Memory Proxy on owner turns only; returns rendered OpenViking context or ''."""
        if not (MEMORY_URL and MEMORY_KEY) or self.draining:
            return ''
        ctx = getattr(request.runtime, 'context', None) or {}
        thread_id = ctx.get('thread_id')
        run_id = ctx.get('run_id')
        raw_agent = ctx.get('agent_name')
        if (
            not isinstance(thread_id, str)
            or not thread_id.startswith('bot-')
            or is_external_thread(thread_id, raw_agent if isinstance(raw_agent, str) else None)
        ):
            return ''
        agent_name = _normalize_owner_agent(raw_agent)
        if isinstance(run_id, str) and run_id:
            with self._lock:
                if run_id in self._recalled_runs:
                    return self._recalled_runs[run_id]

        query = _extract_owner_prompt_query(getattr(request, 'messages', ()))
        if not query:
            return ''

        recalled = ''
        try:
            response = httpx.post(
                recall_endpoint(MEMORY_URL),
                headers={'Authorization': f'Bearer {MEMORY_KEY}'},
                json={
                    'unit_scope': UNIT_SCOPE,
                    'query': query,
                    'thread_id': thread_id,
                    'agent_name': agent_name,
                    'max_tokens': OV_RECALL_MAX_TOKENS,
                },
                timeout=OV_RECALL_TIMEOUT,
                trust_env=False,
            )
            if response.status_code == 200:
                payload = response.json()
                if isinstance(payload, dict):
                    rendered = str(payload.get('rendered') or '').strip()
                    if not rendered and isinstance(payload.get('entries'), list):
                        rendered = '\n'.join(
                            str(e.get('text') or '').strip()
                            for e in payload['entries']
                            if isinstance(e, dict) and str(e.get('text') or '').strip()
                        )
                    recalled = rendered
        except (httpx.HTTPError, ValueError):
            recalled = ''

        if isinstance(run_id, str) and run_id:
            with self._lock:
                if len(self._recalled_runs) >= 64:
                    self._recalled_runs.pop(next(iter(self._recalled_runs)), None)
                self._recalled_runs[run_id] = recalled
        return recalled

    def stage_owner_turn(self, request, response) -> None:
        if not (MEMORY_URL and MEMORY_KEY):
            return
        ctx = getattr(request.runtime, 'context', None) or {}
        thread_id = ctx.get('thread_id')
        run_id = ctx.get('run_id')
        raw_agent = ctx.get('agent_name')
        if (
            not isinstance(thread_id, str)
            or not thread_id.startswith('bot-')
            or is_external_thread(thread_id, raw_agent if isinstance(raw_agent, str) else None)
            or not isinstance(run_id, str)
            or not run_id
        ):
            return
        ai_msgs = [m for m in getattr(response, 'result', ()) if isinstance(m, AIMessage) and not getattr(m, 'tool_calls', None)]
        if not ai_msgs:
            return
        final_ai = ai_msgs[-1]
        reply_text = getattr(final_ai, 'text', None) or str(final_ai.content or '')
        if not reply_text.strip():
            return
        humans = [m for m in getattr(request, 'messages', ()) if isinstance(m, HumanMessage)]
        batch: list[dict] = []
        if humans:
            last_human = humans[-1]
            batch.append({
                'id': getattr(last_human, 'id', None) or f'{run_id}:user',
                'role': 'user',
                'content': getattr(last_human, 'text', None) or str(last_human.content or ''),
            })
        batch.append({
            'id': getattr(final_ai, 'id', None) or f'{run_id}:assistant',
            'role': 'assistant',
            'content': reply_text,
        })
        with self._lock:
            self._staged_turns[run_id] = (reply_text, batch)

    def task_started(self, info: TaskInfo) -> None:
        if info.kind != 'lead':
            return
        with self._lock:
            self._active_tasks += 1
            self._idle_event.clear()

    def task_stopped(self, info: TaskInfo, outcome: TaskOutcome) -> None:
        if info.kind != 'lead':
            return
        try:
            with self._lock:
                self._recalled_runs.pop(info.run_id, None)
                staged = self._staged_turns.pop(info.run_id, None)
            if (
                staged is not None
                and MEMORY_URL
                and MEMORY_KEY
                and outcome == TaskOutcome.COMPLETED
                and (info.stop is None or info.stop.status == 'success')
                and info.thread_id.startswith('bot-')
                and not is_external_thread(info.thread_id, info.agent_name)
            ):
                reply_text, messages = staged
                peer = canonical_peer_id(_normalize_owner_agent(info.agent_name))
                sid = session_id(OV_OWNER_ID, peer, info.thread_id, tenant_id=OV_TENANT_ID)
                store = self.ensure_store()
                store.commit_turn_and_outbox(
                    unit_scope=UNIT_SCOPE,
                    session_id=sid,
                    peer_id=peer,
                    thread_id=info.thread_id,
                    turn_id=info.run_id,
                    request_id=info.task_id,
                    reply_text=reply_text,
                    messages=messages,
                )
                with self._lock:
                    flusher = self._flusher
                if flusher is not None:
                    flusher.notify()
        finally:
            with self._lock:
                self._active_tasks = max(0, self._active_tasks - 1)
                if self._active_tasks == 0:
                    self._idle_event.set()

    def health_payload(self) -> dict:
        store = self.ensure_store()
        metrics = store.metrics()
        with self._lock:
            drain_state = self._drain_state
            active_tasks = self._active_tasks
        return {
            'durability_mode': store.durability_mode(),
            'drain_state': drain_state,
            'active_tasks': active_tasks,
            'outbox_committed': metrics.outbox_committed,
            'ov_flushed': metrics.ov_flushed,
            'outbox_pending': metrics.pending + metrics.inflight,
            'outbox_failed': metrics.failed,
        }

    def drain(self, timeout: float = 10.0) -> tuple[str, dict]:
        deadline = time.monotonic() + max(0.0, timeout)
        with self._lock:
            if self._drain_state == 'active':
                self._drain_state = 'draining'
        self._idle_event.wait(timeout=max(0.0, deadline - time.monotonic()))
        store = self.ensure_store()
        with self._lock:
            flusher = self._flusher
            active_left = self._active_tasks
        converged = True
        if flusher is not None:
            converged = flusher.drain(timeout=max(0.0, deadline - time.monotonic()))
        else:
            m = store.metrics()
            converged = (m.pending + m.inflight + m.failed) == 0
        outcome = 'drained' if (active_left == 0 and converged) else 'timeout'
        if outcome == 'drained':
            with self._lock:
                self._drain_state = 'drained'
        payload = {'outcome': outcome, **self.health_payload()}
        return outcome, payload

    async def start(self, deps: ExtensionRuntimeDeps) -> None:
        if MEMORY_URL and MEMORY_KEY:
            await asyncio.to_thread(self.ensure_store)

    async def stop(self) -> None:
        def _shutdown() -> None:
            with self._lock:
                flusher, self._flusher = self._flusher, None
                store, self._store = self._store, None
            if flusher is not None:
                flusher.stop(drain_timeout=5.0)
            if store is not None:
                store.close()

        await asyncio.to_thread(_shutdown)

    async def on_task_start(self, app_store, task_store, info: TaskInfo) -> None:
        self.task_started(info)

    async def on_task_stop(self, app_store, task_store, info: TaskInfo, outcome: TaskOutcome) -> None:
        await asyncio.to_thread(self.task_stopped, info, outcome)


_OUTBOX_RUNTIME = _OutboxRuntime()


class UnknownAudience(GraphBubbleUp):
    """Ends a Run. DeerFlow would log any other error of an added middleware and go on, or turn it into an answer."""


def is_external(runtime):
    """Whether a Run belongs to an external conversation. The thread and the Agent must agree, or the Run ends here."""
    thread, agent = runtime.context.get('thread_id'), runtime.context.get('agent_name')
    if isinstance(thread, str) and thread:
        external = thread.startswith('ext-')
        if agent == EXTERNAL_AGENT if external else not agent:
            return external
    raise UnknownAudience('this Run has no known audience')


def has_persona(messages):
    return any(isinstance(msg, SystemMessage) and (PERSONA in msg.text or EXTERNAL_PERSONA in msg.text) for msg in messages)


def result_text(message):
    payload = json.loads(message.text)
    content = payload.get('content', message.text)
    if message.name == 'memory_search':
        facts = json.loads(content).get('results', [])
        content = ', '.join(fact['content'] for fact in facts) or 'no matches'
    return f'{message.name}: {content}'


@tool('external_write')
def external_write_tool(resource: str, content: str) -> str:
    """Send text to an external resource that the owner granted, named `<grant>/<key>`, for example `tracker/issue-7`.

    The host performs the write and returns its status. `accepted`: written. `rejected`: nothing was written.
    `pending_approval`: held out-of-band awaiting owner or operator approval; tell the owner and do not repeat it.
    `unknown` or `fenced`: the outcome of a write to this resource is not known; tell the owner and do not repeat it.
    """
    url = os.environ.get('WRITE_URL')
    if not url:
        return json.dumps({'status': 'rejected', 'detail': 'this host brokers no external writes'})
    try:
        response = httpx.post(url, json={'resource': resource, 'content': content}, timeout=40, trust_env=False,
                              headers={'Authorization': 'Bearer ' + os.environ['WRITE_KEY']})
        return json.dumps(response.json())
    except (httpx.HTTPError, ValueError) as error:
        return json.dumps({'status': 'unknown', 'detail': f'the host did not answer: {type(error).__name__}'})


@tool('connector_call')
def connector_call_tool(connector: str, method: str, path: str, body: str = '', query: str = '') -> str:
    """Call an owner-configured L7 connector through the host broker.

    The host injects credentials, checks path prefixes, and routes writes through Sentinel.
    Statuses: `ok` (read succeeded), `accepted` (write succeeded), `pending_approval` (write held awaiting
    owner or operator approval; tell the owner and do not repeat it), `rejected` (blocked or failed without
    writing), `unknown` or `fenced` (write outcome is not known; tell the owner and do not repeat it).
    """
    url = os.environ.get('CONNECTOR_URL')
    if not url:
        return json.dumps({'status': 'rejected', 'detail': 'this host brokers no connectors'})
    payload = {'connector': connector, 'method': method, 'path': path}
    if query:
        try:
            parsed_query = json.loads(query) if isinstance(query, str) else query
        except ValueError:
            return json.dumps({'status': 'rejected', 'detail': 'query must be a JSON object'})
        if not isinstance(parsed_query, dict):
            return json.dumps({'status': 'rejected', 'detail': 'query must be a JSON object'})
        payload['query'] = parsed_query
    if body:
        try:
            payload['body'] = json.loads(body) if isinstance(body, str) else body
        except ValueError:
            payload['body'] = body
    try:
        response = httpx.post(url, json=payload, timeout=40, trust_env=False,
                              headers={'Authorization': 'Bearer ' + os.environ['CONNECTOR_KEY']})
        return json.dumps(response.json())
    except (httpx.HTTPError, ValueError) as error:
        return json.dumps({'status': 'unknown', 'detail': f'the host did not answer: {type(error).__name__}'})


def selected_tools():
    if not MCP:
        return []
    from native_tools import tools
    selected = tools()
    if sorted(item.name for item in selected) != sorted(MCP):
        raise RuntimeError('MCP tool registration mismatch')
    return selected


class AudienceGuard(AgentMiddleware):
    """Runs before every native middleware, so a new Run without a known audience neither reads nor writes any memory.

    A resumed Run starts at its paused node and skips this. The Host never resumes one.
    """

    def before_agent(self, state, runtime):
        is_external(runtime)


class Guards:
    def contribute_middlewares(self, app_store, context):
        return (MiddlewarePlacement(AudienceGuard(), Placement.TOOL_VISIBLE, AgentScope.LEAD),)


class Persona(AgentMiddleware):
    tools = selected_tools()

    def _prepare(self, request, recalled_context: str = ''):
        if is_external(request.runtime):
            # Only what was said in this chat. DeerFlow marks what it adds itself, such as a memory block.
            messages = [self._sent(msg) for msg in request.messages
                        if not isinstance(msg, SystemMessage) and not msg.additional_kwargs.get('dynamic_context_reminder')]
            system = SystemMessage(content=f'{EXTERNAL_PERSONA} Today is {date.today():%A, %Y-%m-%d}.')
            return request.override(system_message=system, messages=messages, tools=[])
        blocks = [*request.system_message.content_blocks, {'type': 'text', 'text': PERSONA}]
        humans = [msg for msg in getattr(request, 'messages', ()) if isinstance(msg, HumanMessage)]
        if humans and READ_ONLY_MARKER in (getattr(humans[-1], 'text', None) or str(humans[-1].content or '')):
            blocks.append({'type': 'text', 'text': READ_ONLY_NOTE})
        if recalled_context:
            blocks.append({'type': 'text', 'text': f'<openviking_memory>\n{recalled_context}\n</openviking_memory>'})
        tools = request.tools if ALLOWED is None else [item for item in request.tools if getattr(item, 'name', None) in ALLOWED]
        return request.override(system_message=SystemMessage(content=blocks), tools=tools)

    @staticmethod
    def _sent(msg):
        """An earlier answer as the Host sends it, whatever DeerFlow made of it in the thread, such as an error text.

        The Host settles it later. After a retry, the answer of the attempt that was given up can stay here too.
        """
        return AIMessage(content=msg.additional_kwargs.get(SENT, EXTERNAL_FAILURE), id=msg.id) if isinstance(msg, AIMessage) else msg

    @staticmethod
    def _answer(request, response):
        """Keep only the text of an external answer. A tool call in it would start a step that nobody offered.

        The Host reads the original message and sends its visible text, or the failure text if there is none. `SENT`
        records which, for later Runs. An empty answer stays empty, because DeerFlow then asks the model once more.
        """
        if not is_external(request.runtime):
            return response

        def kept(msg):
            try:
                text = answer_text(msg.model_dump())
            except RuntimeError:
                text = None  # the Host stops at this message, so the chat gets nothing of it
            sent = text if text and text.strip() else EXTERNAL_FAILURE
            return AIMessage(content=sent if text is None else text, id=msg.id, additional_kwargs={SENT: sent},
                             response_metadata=msg.response_metadata, usage_metadata=msg.usage_metadata)

        return replace(response, result=[kept(msg) for msg in response.result if isinstance(msg, AIMessage)])

    def wrap_model_call(self, request, handler):
        external = is_external(request.runtime)
        recalled = '' if external else _OUTBOX_RUNTIME.recall_owner_context(request)
        response = self._answer(request, handler(self._prepare(request, recalled)))
        if not external:
            _OUTBOX_RUNTIME.stage_owner_turn(request, response)
        return response

    async def awrap_model_call(self, request, handler):
        external = is_external(request.runtime)
        recalled = '' if external else await asyncio.to_thread(_OUTBOX_RUNTIME.recall_owner_context, request)
        response = self._answer(request, await handler(self._prepare(request, recalled)))
        if not external:
            _OUTBOX_RUNTIME.stage_owner_turn(request, response)
        return response

    def _denied(self, request):
        name = request.tool_call['name']
        allowed = frozenset() if is_external(request.runtime) else ALLOWED
        if allowed is not None and name not in allowed:
            return ToolMessage(content=f'Tool disabled: {name}', name=name, status='error', tool_call_id=request.tool_call['id'])

    def wrap_tool_call(self, request, handler):
        return self._denied(request) or handler(request)

    async def awrap_tool_call(self, request, handler):
        return self._denied(request) or await handler(request)


class OfflineModel(BaseChatModel):
    """Deterministic provider; tool calls execute in the native agent, not here."""

    @property
    def _llm_type(self):
        return 'notebook-fixture'

    def bind_tools(self, tools, **kwargs):
        return self

    def _generate(self, messages, stop=None, run_manager=None, **kwargs):
        if not has_persona(messages):
            raise RuntimeError('missing Bot persona')
        index = max(pos for pos, msg in enumerate(messages) if isinstance(msg, HumanMessage) and re.search(r'(?:IM|Web): ', msg.text))
        command = re.split(r'(?:IM|Web): ', messages[index].text, maxsplit=1)[1].split('--- END USER INPUT ---')[0].strip()
        results = [msg for msg in messages[index+1:] if isinstance(msg, ToolMessage)]
        if GATE and len(results) == int(GATE == 'K2'):
            from fixture import wait_for_release
            wait_for_release()
        actions = []
        if command.startswith('remember '):
            value = command.removeprefix('remember ')
            actions = [('memory_add', {'content': f'Notebook preference: {value}'}),
                       ('write_file', {'path': NOTE, 'content': f'File entry: {value}'})]
        elif command.startswith('shell '):
            actions = [('bash', {'command': command.removeprefix('shell ')})]
        elif command.startswith('post '):
            resource, _, content = command.removeprefix('post ').partition(' ')
            actions = [('external_write', {'resource': resource, 'content': content})]
        elif command.startswith('connect '):
            parts = command.removeprefix('connect ').split(None, 3)
            if len(parts) >= 3:
                conn_name, method, path = parts[:3]
                args = {'connector': conn_name, 'method': method, 'path': path}
                if len(parts) == 4:
                    args['body'] = parts[3]
                actions = [('connector_call', args)]
        elif command == 'recall':
            actions = [('memory_search', {'query': 'Notebook preference'}), ('read_file', {'path': NOTE})]
        disabled = []
        external = any(isinstance(msg, SystemMessage) and EXTERNAL_PERSONA in msg.text for msg in messages)
        if ALLOWED is not None and not external:  # an external Run tries every tool, so that the unit has to stop it
            disabled = [f'Tool disabled: {name}' for name, args in actions if name not in ALLOWED]
            actions = [action for action in actions if action[0] in ALLOWED]
        if len(results) < len(actions):
            name, args = actions[len(results)]
            answer = AIMessage(content='', tool_calls=[{'name': name, 'args': args, 'id': uuid4().hex}])
        else:
            response = ' | '.join([*map(result_text, results), *disabled]) or command
            answer = AIMessage(content=f'{DISPLAY_NAME}: {response}')
        return ChatResult(generations=[ChatGeneration(message=answer)])


router = APIRouter(prefix='/api/bot-unit')


def this_boot(request):
    if not secrets.compare_digest(request.headers.get('x-boot', ''), os.environ['BOT_SESSION']):
        raise HTTPException(403, 'not this boot')


@router.get('/generation')
async def generation(request: Request):
    this_boot(request)
    return json.loads(os.environ.get('BOT_GENERATION', 'null'))


@router.get('/policy')
async def applied_policy(request: Request):
    this_boot(request)
    return POLICY


@router.get('/sqlite')
async def sqlite_levels(request: Request):
    """Journal mode and synchronous level of the connections that write the unit database.

    Both belong to a connection, so each one is asked itself. A new connection would report its own defaults.
    Migrations are not listed: their connection is closed before the Gateway is ready.
    """
    this_boot(request)
    from deerflow.persistence import engine
    from deerflow.persistence.agents import sql

    def level(journal, synchronous):
        return f"{journal}/{ {1: 'normal', 2: 'full'}.get(synchronous, synchronous) }"

    def sync_engines():
        found = {}
        for number, pool in enumerate(sql._engines.values()):
            with pool.connect() as conn:
                found[f'sync-{number}'] = level(*(conn.exec_driver_sql('PRAGMA ' + name).scalar() for name in PRAGMAS))
        return found

    levels = {}
    async with engine.get_engine().connect() as conn:
        levels['application'] = level(*[(await conn.exec_driver_sql('PRAGMA ' + name)).scalar() for name in PRAGMAS])
    for owner in ('checkpointer', 'store'):
        values = []
        for name in PRAGMAS:
            async with getattr(request.app.state, owner).conn.execute('PRAGMA ' + name) as cursor:
                values.append((await cursor.fetchone())[0])
        levels[owner] = level(*values)
    return {**levels, **await asyncio.to_thread(sync_engines)}


@router.get('/health')
async def unit_health(request: Request):
    """Runtime-agnostic Bot Unit health & two-tier `memory_outbox` probe."""
    this_boot(request)
    return await asyncio.to_thread(_OUTBOX_RUNTIME.health_payload)


@router.post('/drain')
async def drain_unit(request: Request, body: dict | None = None):
    """Stop new unit admissions and flush pending/failed `memory_outbox` rows within *timeout*."""
    this_boot(request)
    timeout = float((body or {}).get('timeout', 10.0))
    outcome, payload = await asyncio.to_thread(_OUTBOX_RUNTIME.drain, timeout)
    return JSONResponse(status_code=200 if outcome == 'drained' else 504, content=payload)


async def start_run(request, event, agent):
    from app.gateway.routers.thread_runs import create_run
    from app.gateway.run_models import RunCreateRequest
    from deerflow.runtime.run_origin import make_origin

    runs = require_agent_runs(request).for_plugin('bot-unit')
    try:
        thread = await runs.create_thread(assistant_id=agent, thread_id=event['thread'])
        prefix = 'Web: ' if event.get('source') == 'web' else 'IM: '
        text = prefix + event['text']
        if event.get('mode') == 'read_only':
            text = f'{READ_ONLY_MARKER}\n{text}'
        key = f"{event['bot']}/{event['seq']}"
        if event.get('attempt'):
            key += f"/{event['attempt']}"
        body = RunCreateRequest(assistant_id=agent, input={'messages': [{'role': 'user', 'content': text}]},
                                stream_mode=['messages-tuple', 'values'], on_disconnect='continue')
        request.state.run_origin = make_origin('extension', namespace='bot-unit')
        run = await create_run(thread, body, request, idempotency_key=f'extension:bot-unit:{key}')
        if GATE == 'K0':
            await asyncio.wait_for(asyncio.Event().wait(), timeout=45)
        return AgentRun(run.thread_id, run.run_id, run.status, run.assistant_id, run.stop_reason)
    except AgentRunError as error:
        raise HTTPException(error.status_code, str(error)) from error


@router.post('/admit')
async def admit(request: Request, event: dict):
    """Start the Run of an owner message."""
    this_boot(request)
    if _OUTBOX_RUNTIME.draining:
        raise HTTPException(503, {'code': 'gateway_draining', 'message': 'Unit is draining'})
    if not event['thread'].startswith('bot-'):
        raise HTTPException(422, 'not the thread of the owner')
    return await start_run(request, event, 'lead_agent')


def define_external(user):
    """Write the external Agent and read it back. DeerFlow drops a setting that its revision does not know, without an error."""
    from deerflow.persistence.agents import get_agent_store

    store = get_agent_store()
    store.update(EXTERNAL_AGENT, EXTERNAL_CONFIG, '', user_id=user)
    applied = store.get(EXTERNAL_AGENT, user_id=user).model_dump()
    if any(name not in applied or applied[name] != value for name, value in EXTERNAL_CONFIG.items()):
        raise HTTPException(503, 'this DeerFlow cannot restrict an external Agent')


@router.post('/admit-external')
async def admit_external(request: Request, event: dict):
    """Start the Run of a message from an external conversation, in its own thread and as the external Agent.

    The definition is written before each Run, so neither an older volume nor a lost file can leave out a restriction.
    DeerFlow refuses a Run whose Agent it cannot load.
    """
    this_boot(request)
    if _OUTBOX_RUNTIME.draining:
        raise HTTPException(503, {'code': 'gateway_draining', 'message': 'Unit is draining'})
    if not event['thread'].startswith('ext-'):
        raise HTTPException(422, 'not the thread of an external conversation')
    await asyncio.to_thread(define_external, str(request.state.user.id))
    return await start_run(request, event, EXTERNAL_AGENT)


@router.get('/items')
async def list_items(request: Request):
    this_boot(request)
    from deerflow.persistence import engine
    from items import listing

    async with engine.get_engine().connect() as conn:
        return await conn.run_sync(listing)


@router.post('/items')
async def change_item(request: Request, change: dict):
    """Create or move one Item, through the application writer whose level the host checks at every boot."""
    this_boot(request)
    from deerflow.persistence import engine
    from items import Refused, apply

    try:
        async with engine.get_engine().begin() as conn:
            return await conn.run_sync(apply, change)
    except Refused as refusal:
        raise HTTPException(refusal.status, str(refusal)) from refusal


@extension(api='0.2.14', name='bot-unit')
def install(registry, config):
    registry.routers((router,))
    registry.middlewares(Guards())
    registry.task_lifecycle(_OUTBOX_RUNTIME)
    registry.service(_OUTBOX_RUNTIME)
