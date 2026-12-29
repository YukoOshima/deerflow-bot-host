/** The conversation with one Bot. */
import {didNothing, framesOf, Refused, turnsOf} from './api.mjs';
import {avatar} from './avatar.mjs';
import {button, focusOn, icon, iconButton, node, show} from './dom.mjs';
import {itemsPanel} from './items.mjs';
import {backButton, keyOf, latestOf, nameOf} from './list.mjs';

const HISTORY_EVERY = 2000;
const STARTING_EVERY = 500;
const STARTING_FOR = 10000;
const HISTORY_LIMIT = 50;
const STABLE = 15000;
const RETRY_AT_MOST = 8000;

/** Let a stopped queue run again. Each token allows one attempt. */
function retryQueue({text, signal, ask, lost, refresh}, bot) {
  let sent = false;
  const element = node('div', {className: 'stack retry'});
  const offer = () => {
    const first = button(text.retryBot, {onclick: confirm});
    element.replaceChildren(first);
    return first;
  };
  const send = async () => {
    if (sent) return;
    sent = true;
    for (const choice of element.querySelectorAll('button')) choice.disabled = true;
    try {
      await ask('retry', {bot: bot.bot, route: bot.route, retry_token: bot.retry_token}, signal, answer => {
        if (answer.retrying !== bot.bot) throw new TypeError('another Bot');
      });
      element.replaceChildren(node('p', {role: 'status'}, text.retryAccepted));
    } catch (error) {
      if (signal.aborted || lost(error)) return;
      if (didNothing(error)) {
        sent = false;
        focusOn(offer());
        element.insertBefore(node('p', {role: 'alert', className: 'problem'}, text.offline), element.firstChild);
      } else element.replaceChildren(node('p', {role: 'alert', className: 'problem'}, text.retryUnknown));
    }
    void refresh();
  };
  function confirm() {
    const cancel = button(text.cancel, {onclick: () => focusOn(offer())});
    element.replaceChildren(node('p', {role: 'alert', className: 'problem'}, text.retryWarning),
      node('div', {className: 'row'}, cancel, button(text.retryConfirm, {className: 'primary', onclick: send})));
    focusOn(cancel);
  }
  offer();
  return element;
}

export function openChat(app, bot) {
  const {text, session, signal, post, ask, lost, report, say, go} = app;
  const identity = {bot: bot.bot, route: bot.route};
  const draft = keyOf(bot);
  const turns = new Map();
  let latest = bot;
  let loaded = false;
  let sending = false;
  let trouble = '';
  let timer;
  let asked = 0;
  let sentAt = -Infinity;
  let token;

  const face = node('span');
  const large = node('div');
  const heading = node('h2', {tabIndex: -1}, nameOf(bot));
  const greeting = node('p', {className: 'greeting'});
  const starters = text.starters.map(starter => button(starter, {onclick() {
    box.value = starter;
    typed();
    focusOn(box);
  }}));
  const welcome = node('div', {className: 'welcome', hidden: true}, large, greeting, node('p', {className: 'note'}, text.empty), node('div', {className: 'starters'}, ...starters));
  const limit = node('p', {className: 'note latest', hidden: true}, text.history);
  const timeline = node('div', {className: 'timeline', ariaLive: 'polite'}, limit);
  const note = node('p', {className: 'note', role: 'status'}, text.loading);
  const stopped = node('p', {role: 'alert', className: 'problem', hidden: true});
  const queue = node('div');
  const problem = node('p', {role: 'alert', className: 'problem', hidden: true});
  const box = node('textarea', {placeholder: text.message, ariaLabel: text.message, maxLength: 1500, rows: 1, value: session.typed.get(draft) ?? '', oninput: () => typed()});
  const send = iconButton('send', text.send, {type: 'submit', className: 'primary square'});
  const form = node('form', {}, box, send);
  const items = itemsPanel(app, bot);
  const end = node('div');
  const element = node('div', {className: 'chat'}, node('div', {className: 'head'}, backButton(app, bot), face, heading, items.toggle,
    iconButton('settings', text.edit, {onclick: () => go.settings(latest)}), items.panel), welcome, timeline,
  node('div', {className: 'composer'}, note, stopped, queue, problem, form), end);

  const isBlocked = () => latest.phase === 'blocked';
  /** Change the messages, and stay at the end if the reader was there. */
  const change = (work, always = false) => {
    const stay = always || end.getBoundingClientRect().top <= innerHeight + 24;
    work();
    if (stay) end.scrollIntoView({block: 'nearest'});
  };

  function typed() {
    session.typed.set(draft, box.value);
    update();
  }
  function update() {
    const blocked = isBlocked();
    box.disabled = blocked;
    box.readOnly = sending;
    send.disabled = blocked || sending || !box.value.trim();
    for (const starter of starters) starter.disabled = blocked || sending;
    show(problem, sending ? '' : text[trouble] ?? '');
  }
  function describe(bots) {
    if (bots) {
      latest = latestOf(bots, bot);
      if (!latest || latest.deleting) return go.gone();
    }
    const look = latest.policy?.avatar;
    if (face.look !== look || !face.firstChild) {
      face.replaceChildren(avatar(look, 36));
      large.replaceChildren(avatar(look, 96));
      face.look = look;
    }
    show(heading, nameOf(latest));
    show(greeting, text.greeting(nameOf(latest)));
    show(note, latest.held && !isBlocked() ? text.held : loaded ? '' : text.loading);
    show(stopped, isBlocked() ? text.blocked : '');
    const offered = isBlocked() && latest.editable_blocked ? latest.retry_token : undefined;
    if (offered !== token) queue.replaceChildren(...offered ? [retryQueue(app, latest)] : []);
    token = offered;
    items.update(latest);
    update();
  }

  /** Join the Run of one turn. A lost connection joins the same Run again; it never sends the message. */
  async function follow(turn, runId) {
    let failures = 0;
    let retry;
    signal.addEventListener('abort', () => clearTimeout(retry), {once: true});
    while (!signal.aborted && turn.run === runId) {
      const joined = Date.now();
      let reply = '';
      let message;
      try {
        const response = await post('stream', {...identity, seq: turn.seq, run_id: runId}, signal);
        for await (const {event, data} of framesOf(response.body)) {
          if (signal.aborted || turn.run !== runId) return;
          if (event === 'end') {
            void pollHistory();
            return;
          }
          if (event === 'metadata' && data?.partial) turn.partial.hidden = false;
          if (event !== 'messages' || typeof data?.[0]?.content !== 'string') continue;
          if (data[0].id !== message) reply = '';
          message = data[0].id;
          reply += data[0].content;
          if (!turn.partial.hidden || !turn.live.startsWith(reply)) {
            turn.live = reply;
            change(() => { turn.reply.textContent = reply; });
          }
        }
      } catch (error) {
        if (signal.aborted) return;
        if (lost(error)) return;
        if (error instanceof Refused && error.kind === 'gone') void pollHistory();
      }
      failures = Date.now() - joined > STABLE ? 0 : failures + 1;
      await new Promise(resolve => { retry = setTimeout(resolve, Math.min(500 * 2 ** failures, RETRY_AT_MOST)); });
    }
  }

  function draw(entries) {
    for (const {seq, text: words, reply, run_id: run} of entries) {
      let turn = turns.get(seq);
      if (!turn) {
        turn = {seq, live: '', reply: node('p', {className: 'reply'}, text.waiting), partial: node('p', {className: 'note', hidden: true}, text.partialReply)};
        turns.set(seq, turn);
        timeline.append(node('div', {className: 'turn'}, node('p', {className: 'asked'}, words), turn.partial, turn.reply));
      }
      if (reply !== null) {
        turn.run = null;
        turn.partial.hidden = true;
        if (turn.reply.textContent !== reply) turn.reply.textContent = reply;
      } else if (isBlocked()) {
        turn.run = null;
      } else if (run && turn.run !== run) {
        Object.assign(turn, {run, live: ''});
        turn.partial.hidden = true;
        turn.reply.textContent = text.waiting;
        void follow(turn, run);
      }
    }
    limit.hidden = entries.length < HISTORY_LIMIT;
    welcome.hidden = turns.size > 0;
    timeline.hidden = !turns.size;
  }

  async function pollHistory(always = false) {
    clearTimeout(timer);
    const mine = asked += 1;
    let wait = HISTORY_EVERY;
    try {
      const entries = await ask('history', identity, signal, turnsOf);
      if (mine !== asked) return;
      change(() => draw(entries), always || !loaded);
      loaded = true;
      say('');
      describe();
      if (Date.now() - sentAt < STARTING_FOR && entries.some(turn => turn.reply === null && !turn.run_id)) wait = STARTING_EVERY;
    } catch (error) {
      if (signal.aborted || mine !== asked) return;
      report(error);
    }
    if (!signal.aborted) timer = setTimeout(pollHistory, wait);
  }

  form.onsubmit = async event => {
    event.preventDefault();
    const words = box.value.trim();
    if (!words || sending || isBlocked()) return;
    session.typed.set(draft, box.value);
    if (session.unsent.get(draft)?.text !== words) session.unsent.set(draft, {id: crypto.randomUUID(), text: words});
    sending = true;
    update();
    try {
      await ask('send', {...identity, ...session.unsent.get(draft)}, signal, answer => answer);
      session.unsent.delete(draft);
      session.typed.delete(draft);
      box.value = '';
      trouble = '';
      sentAt = Date.now();
      void pollHistory(true);
    } catch (error) {
      if (signal.aborted || lost(error)) return;
      const refused = error instanceof Refused && error.kind === 'gone';
      if (refused) session.unsent.delete(draft);
      trouble = refused ? 'sendRefused' : 'sendUnknown';
    }
    sending = false;
    update();
  };
  box.onkeydown = event => {
    if (event.key !== 'Enter' || event.shiftKey || event.isComposing || event.keyCode === 229) return;
    event.preventDefault();
    form.requestSubmit();
  };
  signal.addEventListener('abort', () => clearTimeout(timer), {once: true});
  if (box.value && session.unsent.get(draft)?.text === box.value.trim()) trouble = 'sendUnknown';
  timeline.hidden = true;
  describe();
  return {element, update: describe, start: () => void pollHistory(), focus: () => heading};
}
