/** The conversation with one Bot. */
import {acceptedOf, didNothing, framesOf, Refused, turnsOf} from './api.mjs';
import {avatar} from './avatar.mjs';
import {button, focused, focusOn, icon, iconButton, node, show} from './dom.mjs';
import {filesPanel} from './files.mjs';
import {setMood} from './face.mjs';
import {itemsPanel} from './items.mjs';
import {backButton, keyOf, latestOf, nameOf} from './list.mjs';
import {markdownView} from './markdown.mjs';

const HISTORY_EVERY = 2000;
const STARTING_EVERY = 500;
const STARTING_FOR = 10000;
const HISTORY_LIMIT = 50;
const STABLE = 15000;
const RETRY_AT_MOST = 8000;
const GLAD_FOR = 1400;

/** Let a stopped queue run again. Each token allows one attempt. */
function retryQueue({text, session, signal, ask, lost, refresh}, bot) {
  const token = bot.retry_token;
  const key = JSON.stringify([keyOf(bot), token]);
  const remember = said => session.retried.set(key, said);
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
    remember('retryUnknown'); // also if the chat is left before the answer
    for (const choice of element.querySelectorAll('button')) choice.disabled = true;
    try {
      await ask('retry', {bot: bot.bot, route: bot.route, retry_token: token}, signal, answer => {
        if (answer.retrying !== bot.bot) throw new TypeError('another Bot');
      });
      remember('retryAccepted');
      element.replaceChildren(node('p', {role: 'status'}, text.retryAccepted));
    } catch (error) {
      if (signal.aborted || lost(error)) return;
      if (didNothing(error)) {
        sent = false;
        session.retried.delete(key);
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
  if (session.retried.has(key)) element.append(node('p', {role: 'status'}, text[session.retried.get(key)]));
  else offer();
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
  let glad;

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
  const files = filesPanel(app, bot);
  const end = node('div');
  const element = node('div', {className: 'chat'}, node('div', {className: 'head'}, backButton(app, bot), face, heading, files.toggle, items.toggle,
    iconButton('settings', text.edit, {onclick: () => go.settings(latest)}), files.panel, items.panel), welcome, timeline,
  node('div', {className: 'composer'}, note, stopped, queue, problem, form), end, files.viewer);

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
      face.replaceChildren(avatar(look, 44));
      large.replaceChildren(avatar(look, 120));
      face.look = look;
    }
    show(heading, nameOf(latest));
    show(greeting, text.greeting(nameOf(latest)));
    show(note, latest.held && !isBlocked() ? session.access === 'needed' ? text.heldAllow : text.held : loaded ? '' : text.loading);
    show(stopped, isBlocked() ? text.blocked : '');
    const offered = isBlocked() && latest.editable_blocked ? latest.retry_token : undefined;
    if (offered !== token) queue.replaceChildren(...offered ? [retryQueue(app, latest)] : []);
    token = offered;
    items.update(latest);
    feel();
    update();
  }
  /** Show on the face what the Bot does. A message that waits wakes a sleeping Bot, so it counts before the sleep. */
  function feel() {
    const waits = !latest.held && [...turns.values()].some(turn => !turn.done);
    const mood = isBlocked() ? '' : waits ? 'think' : glad ? 'happy' : latest.phase === 'stopped' ? 'sleep' : '';
    for (const place of [face, large]) setMood(place.firstChild, mood);
  }
  function cheer() {
    clearTimeout(glad);
    glad = setTimeout(() => {
      glad = undefined;
      feel();
    }, GLAD_FOR);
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
        const response = await post('stream', {...identity, seq: turn.seq, run_id: runId}, AbortSignal.any([signal, turn.left.signal]));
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
            change(() => turn.reply.update(reply));
          }
        }
      } catch (error) {
        if (signal.aborted || turn.left.signal.aborted || lost(error)) return;
        if (error instanceof Refused && error.kind === 'gone') void pollHistory();
      }
      failures = Date.now() - joined > STABLE ? 0 : failures + 1;
      await new Promise(resolve => { retry = setTimeout(resolve, Math.min(500 * 2 ** failures, RETRY_AT_MOST)); });
    }
  }

  function draw(entries) {
    let finished = false;
    // Only the latest turns are read. One that is not among them gets no news any more.
    for (const [seq, turn] of turns) {
      if (entries.some(entry => entry.seq === seq)) continue;
      turn.left.abort();
      turn.element.remove();
      turns.delete(seq);
    }
    for (const {seq, text: words, reply, run_id: run} of entries) {
      let turn = turns.get(seq);
      if (!turn) {
        turn = {seq, live: '', left: new AbortController(), reply: markdownView('reply', files.view), partial: node('p', {className: 'note', hidden: true}, text.partialReply)};
        turn.reply.plain(text.waiting);
        turns.set(seq, turn);
        turn.element = node('div', {className: 'turn'}, node('p', {className: 'asked'}, words), turn.partial, turn.reply.element);
        timeline.append(turn.element);
      }
      if (reply !== null) {
        turn.run = null;
        turn.partial.hidden = true;
        turn.reply.update(reply);
        if (!turn.done) finished = true;
        if (turn.waited) cheer(); // not for the replies of an old chat
        turn.done = true;
        turn.waited = false;
        continue;
      }
      turn.waited = true;
      if (isBlocked()) {
        turn.run = null;
      } else if (run && turn.run !== run) {
        Object.assign(turn, {run, live: ''});
        turn.partial.hidden = true;
        turn.reply.plain(text.waiting);
        void follow(turn, run);
      }
    }
    if (finished) files.refresh(); // a finished turn can have written one
    limit.hidden = entries.length < HISTORY_LIMIT;
    welcome.hidden = turns.size > 0;
    timeline.hidden = !turns.size;
    timeline.ariaBusy = String([...turns.values()].some(turn => turn.run)); // a growing reply is read out once, at its end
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
      say('', 'chat');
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
    if (!session.unsent.has(draft)) session.unsent.set(draft, new Map());
    const unsent = session.unsent.get(draft);
    if (!unsent.has(words)) unsent.set(words, crypto.randomUUID());
    const held = focused(form) === send;
    sending = true;
    update();
    if (held) focusOn(box); // the button is disabled now and lost the focus
    try {
      await ask('send', {...identity, id: unsent.get(words), text: words}, signal, acceptedOf(bot.bot));
      session.unsent.delete(draft);
      session.typed.delete(draft);
      box.value = '';
      trouble = '';
      sentAt = Date.now();
      void pollHistory(true);
    } catch (error) {
      if (signal.aborted || lost(error)) return;
      const refused = error instanceof Refused && error.kind === 'gone';
      if (refused) unsent.delete(words);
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
  signal.addEventListener('abort', () => {
    clearTimeout(timer);
    clearTimeout(glad);
  }, {once: true});
  if (box.value && session.unsent.get(draft)?.has(box.value.trim())) trouble = 'sendUnknown';
  timeline.hidden = true;
  describe();
  return {element, update: describe, start: () => void pollHistory(), focus: () => heading};
}
