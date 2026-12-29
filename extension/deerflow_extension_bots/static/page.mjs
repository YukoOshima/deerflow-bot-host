/** The Bots page. All state lives inside one mount: the module is imported once per document and outlives a sign-out. */
const ROUTE = '/api/extensions/bots/';
const LIST_EVERY = 3000;
const HISTORY_EVERY = 2000;
const STARTING_EVERY = 500;
const STARTING_FOR = 10000;
const STABLE = 15000;
const RETRY_AT_MOST = 8000;

const TEXT = {
  en: {loading: 'Loading…', none: 'You have no Bots yet.', back: 'All Bots', message: 'Message this Bot…', send: 'Send', waiting: 'Waiting for the reply…',
    empty: 'No messages yet.', partial: 'The start of this reply is no longer available here.', active: 'Active', stopped: 'Sleeping', blocked: 'Blocked', deleting: 'Deleting',
    changed: 'Your session ended or your account changed. Reload the page.', no_access: 'You have no access to Bots here. Ask the operator.',
    unavailable: 'Bot Host is not available. This page tries again by itself.', gone: 'This Bot is no longer available.',
    failed: 'The message may not have arrived. Send it again: it will not be stored twice.', refused: 'Bot Host did not accept this message.', held: 'This Bot is paused because Bot Host cannot verify its owner.'},
  zh: {loading: '加载中…', none: '你还没有 Bot。', back: '全部 Bot', message: '给这个 Bot 发消息…', send: '发送', waiting: '正在等待回复…',
    empty: '还没有消息。', partial: '这条回复的开头已无法在此显示。', active: '运行中', stopped: '休眠', blocked: '已停用', deleting: '正在删除',
    changed: '你的会话已结束或账号已切换，请刷新页面。', no_access: '你无权访问这里的 Bot，请联系管理员。',
    unavailable: 'Bot Host 暂不可用，页面会自动重试。', gone: '这个 Bot 已不可用。',
    failed: '消息可能没有送达。请再次发送，不会重复保存。', refused: 'Bot Host 没有接受这条消息。', held: '这个 Bot 已暂停，因为 Bot Host 无法验证它的所有者。'},
};

const STYLE = `
  :host { color: inherit; font: inherit; }
  * { box-sizing: border-box; }
  button, textarea { font: inherit; color: inherit; background: transparent; border: 1px solid var(--border, #8885); border-radius: 10px; padding: 9px 13px; }
  button { cursor: pointer; }
  button:hover, .bot:hover { background: var(--accent, #8881); }
  button:disabled { opacity: .5; cursor: default; }
  :focus-visible { outline: 2px solid var(--ring, #58f); outline-offset: 1px; }
  .bots { display: grid; grid-template-columns: repeat(auto-fill, minmax(260px, 1fr)); gap: 12px; padding: 0; margin: 0; list-style: none; }
  .bot { width: 100%; text-align: left; padding: 16px; }
  .bot small, .note { color: var(--muted-foreground, #777); font-size: 14px; }
  .bot span, .bot small { display: block; overflow: hidden; text-overflow: ellipsis; white-space: nowrap; }
  .head { display: flex; align-items: center; gap: 12px; margin-bottom: 18px; }
  h2 { font-size: 18px; margin: 0; overflow-wrap: anywhere; }
  .turn p { white-space: pre-wrap; overflow-wrap: anywhere; margin: 0 0 16px; line-height: 1.6; }
  .turn .asked { width: fit-content; max-width: 85%; margin-left: auto; padding: 8px 14px; border-radius: 12px; background: var(--secondary, #8882); }
  form { position: sticky; bottom: 0; display: flex; gap: 8px; align-items: end; padding: 12px 0; background: var(--background, Canvas); }
  textarea { flex: 1; min-height: 44px; max-height: 144px; resize: vertical; }
  [role=alert] { color: var(--destructive, #c22); font-size: 14px; }
  [hidden] { display: none !important; }`;

export class Refused extends Error {
  constructor(kind) {
    super(kind);
    this.kind = kind;
  }
}

/** Why a request failed. Only this extension's own answers carry a code, so a bare 409 is the Gateway's: another account is signed in. */
export async function reasonOf(response) {
  const code = await response.json().then(body => body?.code, () => undefined);
  if (response.status === 401 || code === 'session' || (response.status === 409 && !code)) return 'changed';
  if (response.status === 403) return code === 'no_access' ? 'no_access' : 'changed';
  return code === 'conflict' || code === 'invalid' ? 'gone' : 'unavailable';
}

/** Yield {event, data} of each complete frame. */
export async function* framesOf(body) {
  const reader = body.pipeThrough(new TextDecoderStream()).getReader();
  let rest = '';
  try {
    for (;;) {
      const {value, done} = await reader.read();
      if (done) return;
      const blocks = (rest + value).split('\n\n');
      rest = blocks.pop();
      for (const block of blocks) {
        const field = name => block.split('\n').find(line => line.startsWith(name + ': '))?.slice(name.length + 2);
        if (field('event')) yield {event: field('event'), data: JSON.parse(field('data') ?? 'null')};
      }
    }
  } finally {
    reader.cancel().catch(() => undefined);
  }
}

const node = (tag, properties = {}, ...children) => {
  const element = Object.assign(document.createElement(tag), properties);
  element.append(...children);
  return element;
};
const show = (element, text) => {
  if (element.textContent !== text) element.textContent = text;
  element.hidden = !text;
};

export function mount(root, context) {
  const text = context.locale.startsWith('zh') ? TEXT.zh : TEXT.en;
  const notice = node('p', {role: 'alert', hidden: true});
  const status = node('p', {className: 'note', role: 'status'}, text.loading);
  const view = node('div');
  root.append(node('style', {textContent: STYLE}), notice, status, view);
  let chat = null;
  let bots = null;
  let drawn = null;
  let forgotten = 0;
  const unsent = new Map(); // the message of each Bot whose sending has no known end; the same ID is never stored twice
  let listTimer;

  const post = async (operation, body, signal) => {
    let response;
    try {
      response = await context.requestBackend(ROUTE + operation, {method: 'POST', headers: {'Content-Type': 'application/json'}, body: JSON.stringify(body), signal});
    } catch (error) {
      signal.throwIfAborted();
      throw new Refused(error?.name === 'UnauthorizedError' ? 'changed' : 'unavailable');
    }
    if (!response.ok) throw new Refused(await reasonOf(response));
    return response;
  };
  const ask = async (operation, body, signal) => {
    const response = await post(operation, body, signal);
    try {
      const answer = await response.json();
      signal.throwIfAborted();
      return answer;
    } catch {
      signal.throwIfAborted();
      throw new Refused('unavailable');
    }
  };

  const closeChat = () => {
    chat?.abort.abort();
    chat = null;
  };
  /** Forget everything of the account that this page belonged to. */
  const forget = () => {
    closeChat();
    forgotten += 1;
    bots = null;
    drawn = null;
    unsent.clear();
    view.replaceChildren();
    show(status, '');
  };
  const fail = error => {
    if (context.signal.aborted) return;
    const kind = error instanceof Refused ? error.kind : 'unavailable';
    if (kind === 'changed' || kind === 'no_access') forget();
    show(notice, text[kind]);
    if (kind === 'unavailable' && !bots) show(status, '');
  };

  const phaseOf = bot => bot.deleting ? text.deleting : text[bot.phase] ?? text.active;

  function drawList() {
    show(status, bots.length ? '' : text.none);
    const state = JSON.stringify(bots.map(bot => [bot.bot, bot.route, bot.display_name, phaseOf(bot), !!bot.deleting]));
    if (view.firstChild?.className === 'bots' && drawn === state) return;
    drawn = state;
    const items = bots.map(bot => {
      const button = node('button', {type: 'button', className: 'bot', disabled: !!bot.deleting, onclick: () => openChat(bot)},
        node('span', {}, bot.display_name || bot.bot), node('small', {}, phaseOf(bot)));
      return node('li', {}, button);
    });
    view.replaceChildren(node('ul', {className: 'bots'}, ...items));
  }

  function accept(answer) {
    bots = answer;
    show(notice, '');
    if (!chat) return drawList();
    const latest = bots.find(bot => bot.bot === chat.bot.bot && !bot.deleting);
    if (latest) return chat.describe(latest);
    closeChat();
    drawList();
    show(notice, text.gone);
  }

  async function pollList() {
    const before = forgotten;
    // Another request can be refused while this one is on its way. Its answer then belongs to the account before.
    try {
      const answer = await ask('bots', {}, context.signal);
      if (before === forgotten) accept(answer);
    } catch (error) {
      if (before === forgotten) fail(error);
    }
    if (!context.signal.aborted) listTimer = setTimeout(pollList, LIST_EVERY);
  }

  function openChat(bot) {
    closeChat();
    const abort = new AbortController();
    const signal = AbortSignal.any([context.signal, abort.signal]);
    const identity = {bot: bot.bot, route: bot.route};
    const draft = JSON.stringify([bot.bot, bot.route]);
    const turns = new Map();
    const timeline = node('div', {ariaLive: 'polite'});
    const note = node('p', {className: 'note', role: 'status'}, text.loading);
    const problem = node('p', {role: 'alert', hidden: true});
    const box = node('textarea', {placeholder: text.message, ariaLabel: text.message, maxLength: 1500, rows: 1, value: unsent.get(draft)?.text ?? ''});
    const button = node('button', {type: 'submit'}, text.send);
    const form = node('form', {}, box, button);
    let timer;
    let asked = 0;
    let sentAt = -Infinity;
    show(status, '');
    view.replaceChildren(node('div', {className: 'head'}, node('button', {type: 'button', onclick: () => { closeChat(); drawList(); }}, text.back),
      node('h2', {}, bot.display_name || bot.bot)), timeline, note, problem, form);
    const describe = (latest = chat.bot) => {
      chat.bot = latest;
      show(note, latest.held ? text.held : turns.size ? '' : text.empty);
    };
    chat = {bot, abort, describe};
    if (box.value) show(problem, text.failed);

    /** Join the Run of one turn. A lost connection joins the same Run again; it never sends the message. */
    async function follow(turn, runId) {
      let failures = 0;
      let retry;
      signal.addEventListener('abort', () => clearTimeout(retry), {once: true});
      while (!signal.aborted && turn.run === runId) {
        const joined = Date.now();
        let reply = '';
        let latest;
        try {
          const response = await post('stream', {...identity, seq: turn.seq, run_id: runId}, signal);
          for await (const {event, data} of framesOf(response.body)) {
            if (signal.aborted || turn.run !== runId) return;
            if (event === 'end') {
              turn.ended = true;
              void pollHistory();
              return;
            }
            if (event === 'metadata' && data?.partial) turn.partial.hidden = false;
            if (event !== 'messages' || typeof data?.[0]?.content !== 'string') continue;
            if (data[0].id !== latest) reply = '';
            latest = data[0].id;
            reply += data[0].content;
            if (!turn.partial.hidden || !turn.live.startsWith(reply)) {
              turn.live = reply;
              turn.reply.textContent = reply;
            }
          }
        } catch (error) {
          if (signal.aborted) return;
          if (error instanceof Refused && ['changed', 'no_access'].includes(error.kind)) return fail(error);
          if (error instanceof Refused && error.kind === 'gone') void pollHistory();
        }
        failures = Date.now() - joined > STABLE ? 0 : failures + 1;
        await new Promise(resolve => { retry = setTimeout(resolve, Math.min(500 * 2 ** failures, RETRY_AT_MOST)); });
      }
    }

    function draw(entries) {
      for (const {seq, text: asked, reply, run_id: run} of entries) {
        let turn = turns.get(seq);
        if (!turn) {
          turn = {seq, live: '', reply: node('p', {className: 'reply'}, text.waiting), partial: node('p', {className: 'note', hidden: true}, text.partial)};
          turns.set(seq, turn);
          timeline.append(node('div', {className: 'turn'}, node('p', {className: 'asked'}, asked), turn.partial, turn.reply));
        }
        if (reply !== null) {
          turn.run = null;
          turn.partial.hidden = true;
          if (turn.reply.textContent !== reply) turn.reply.textContent = reply;
        } else if (run && turn.run !== run) {
          Object.assign(turn, {run, live: ''});
          turn.partial.hidden = true;
          turn.reply.textContent = text.waiting;
          void follow(turn, run);
        }
      }
    }

    async function pollHistory() {
      clearTimeout(timer);
      const mine = asked += 1;
      let wait = HISTORY_EVERY;
      try {
        const entries = await ask('history', identity, signal);
        if (mine !== asked) return;
        draw(entries);
        show(notice, '');
        describe();
        if (Date.now() - sentAt < STARTING_FOR && entries.some(turn => turn.reply === null && !turn.run_id)) wait = STARTING_EVERY;
      } catch (error) {
        if (signal.aborted || mine !== asked) return;
        fail(error);
      }
      if (!signal.aborted) timer = setTimeout(pollHistory, wait);
    }

    form.onsubmit = async event => {
      event.preventDefault();
      const words = box.value.trim();
      if (!words || button.disabled) return;
      if (unsent.get(draft)?.text !== words) unsent.set(draft, {id: crypto.randomUUID(), text: words});
      button.disabled = box.readOnly = true;
      show(problem, '');
      try {
        await ask('send', {...identity, ...unsent.get(draft)}, signal);
        unsent.delete(draft);
        box.value = '';
        sentAt = Date.now();
        void pollHistory();
      } catch (error) {
        if (signal.aborted) return;
        if (error instanceof Refused && ['changed', 'no_access'].includes(error.kind)) return fail(error);
        const refused = error instanceof Refused && error.kind === 'gone';
        if (refused) unsent.delete(draft);
        show(problem, refused ? text.refused : text.failed);
      }
      button.disabled = box.readOnly = false;
    };
    box.onkeydown = event => {
      // DeerFlow ignores its shortcuts, except for the search, in a text field. It cannot see that this is one.
      if (event.key.toLowerCase() !== 'k') event.stopPropagation();
      if (event.key === 'Enter' && !event.shiftKey && !event.isComposing) {
        event.preventDefault();
        form.requestSubmit();
      }
    };
    signal.addEventListener('abort', () => clearTimeout(timer), {once: true});
    void pollHistory();
  }

  void pollList();
  return {
    dispose() {
      clearTimeout(listTimer);
      forget();
      root.replaceChildren();
    },
  };
}

export default {
  apiVersion: 1,
  module: 'bots.v1',
  icon: 'users',
  surfaces: [{id: 'home', slot: 'page', title: 'Bots', navigation: {label: 'Bots', labelZh: 'Bots', icon: 'users'}, mount}],
};
