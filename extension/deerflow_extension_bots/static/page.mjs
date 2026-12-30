/** The Bots page: session and navigation. All state lives inside one mount: the module is imported once per document and outlives a sign-out. */
import {accessOf, botsOf, client, Refused} from './api.mjs';
import {openChat} from './chat.mjs';
import {openCreate} from './create.mjs';
import {button, focused, node, show} from './dom.mjs';
import {watchPointer} from './face.mjs';
import {keyOf, openList} from './list.mjs';
import {openRemoval, openSettings} from './settings.mjs';
import {STYLE} from './style.mjs';
import {textFor} from './text.mjs';

const LIST_EVERY = 3000;
const ACCESS_AGAIN = 15000;

/** Everything that belongs to the signed-in account. `forget` throws it away as a whole. */
const newSession = () => ({
  ended: new AbortController(),
  bots: null,
  access: null, // see `accessOf`, or `unsupported`; null while nobody knows
  accessAfter: 0, // when to ask again
  creation: null, // the form for a new Bot, also after the page was left
  typed: new Map(), // the text field of each chat
  unsent: new Map(), // for each Bot, the ID of each message whose sending has no known end; the same ID is never stored twice
  changes: new Map(), // the Item change of each Bot that has no sure result
  retried: new Map(), // what became of each queue retry, by Bot and token. A token is offered once
  edits: new Map(), // the unsaved settings of each Bot, with the version that they were opened with
});

export function mount(root, context) {
  const text = textFor(context.locale);
  const {post, ask} = client(context);
  const notice = node('p', {role: 'alert', className: 'problem notice', hidden: true});
  const status = node('p', {className: 'note', role: 'status'}, text.loading);
  const view = node('div', {className: 'view'});
  const allow = button(text.allow, {className: 'primary', onclick: () => void connect()});
  const refused = node('p', {role: 'alert', className: 'problem', hidden: true});
  const gate = node('section', {className: 'gate', ariaLabel: text.allow, hidden: true}, node('p', {}, text.allowWhy), allow, refused);
  root.append(node('style', {textContent: STYLE}), notice, status, gate, view);
  let session = newSession();
  let current = null;
  let first = true;
  const gone = new AbortController();
  let disposed = false;
  let asked = 0;
  let listTimer;

  /** One notice for each source. That of `list` and `chat` goes away with the next good answer of the same kind, that of `page` with a click. */
  const notices = {page: '', list: '', chat: ''};
  const say = (kind, source) => {
    notices[source] = kind;
    const said = notices.page || notices.list || notices.chat;
    show(notice, said ? text[said] : '');
  };
  const close = () => {
    current?.left.abort();
    current = null;
    say('', 'chat');
  };
  /** Forget everything of the account that this page belonged to. */
  const forget = () => {
    close();
    session.ended.abort();
    session = newSession();
    for (const source of Object.keys(notices)) say('', source);
    view.replaceChildren();
    show(status, '');
    show(refused, '');
    drawAccess();
    /^/.test(''); // the browser keeps the text of the last match, here a reply, for `RegExp.input`
  };
  /** Whether this error means that the page lost its account. If so, nothing of the account is left. */
  const lost = (error, stay = false) => {
    if (!(error instanceof Refused) || !['changed', 'no_access'].includes(error.kind)) return false;
    forget();
    say(error.kind, stay ? 'page' : 'list');
    return true;
  };
  const report = error => {
    if (!lost(error)) say(error instanceof Refused && error.kind === 'gone' ? 'gone' : 'unavailable', 'chat');
  };

  function open(build, byUser, ...details) {
    const inside = view.contains(focused(view));
    close();
    const left = new AbortController();
    const signal = AbortSignal.any([context.signal, session.ended.signal, left.signal]);
    const page = build({text, locale: context.locale, session, signal, post, ask, lost, report, say, go, refresh}, ...details);
    current = {...page, build, left};
    show(status, '');
    view.replaceChildren(page.element);
    page.start?.();
    if (byUser || inside || (first && build === openCreate)) page.focus()?.focus();
    first = false;
  }
  const home = (byUser, from) => session.bots.length ? open(openList, byUser, from) : open(openCreate, byUser);
  const byUser = act => (...details) => {
    say('', 'page');
    act(...details);
  };
  const go = {
    home: byUser(from => home(true, from)),
    create: byUser(() => open(openCreate, true)),
    chat: byUser(bot => open(openChat, true, bot)),
    settings: byUser(bot => open(openSettings, true, bot)),
    removal: byUser(bot => open(openRemoval, true, bot)),
    gone() {
      home(false);
      say('gone', 'page');
    },
  };

  /** An account without access and without Bots sees only why. One with Bots keeps them, with the button above. */
  function drawAccess() {
    const {access, bots} = session;
    const outside = !bots?.length && ['needed', 'closed'].includes(access);
    gate.hidden = access !== 'needed';
    view.hidden = outside;
    if (outside) show(status, '');
    say(outside && access === 'closed' ? 'no_access' : '', 'list');
    return outside;
  }
  /** Ask about the access once, when there is no Bot or when one is on hold. A Bot on hold in spite of `ready` is a reason to ask again. */
  async function readAccess(owner) {
    const held = owner.bots.some(bot => bot.held);
    if (owner.bots.length && !held) {
      owner.access = null;
      owner.accessAfter = 0;
    } else if ((!owner.access || (held && owner.access === 'ready')) && Date.now() >= owner.accessAfter) {
      owner.accessAfter = Date.now() + ACCESS_AGAIN;
      try {
        owner.access = await ask('access', {}, AbortSignal.any([context.signal, owner.ended.signal]), accessOf);
      } catch (error) {
        if (!(error instanceof Refused) || ['changed', 'no_access'].includes(error.kind)) throw error;
        if (error.kind === 'unsupported') owner.access = 'unsupported';
      }
    }
  }
  async function connect() {
    const owner = session;
    allow.disabled = true;
    show(refused, '');
    try {
      owner.access = await ask('connect', {}, AbortSignal.any([context.signal, owner.ended.signal]), accessOf);
      if (!drawAccess()) {
        if (owner.bots.length) current?.focus?.()?.focus();
        else home(true);
      }
      void refresh();
    } catch (error) {
      if (owner !== session || context.signal.aborted) return;
      if (!lost(error)) show(refused, text.allowFailed);
    } finally {
      allow.disabled = false;
    }
  }
  function draw(bots) {
    if (drawAccess()) return;
    if (!current || (current.build === openList && !bots.length)) home(false);
    else current.update(bots);
  }

  /** Ask for the list now. An answer to an earlier question is dropped: it does not know what the user did since then. */
  async function refresh() {
    clearTimeout(listTimer);
    const mine = asked += 1;
    const owner = session;
    let found = null;
    try {
      const bots = await ask('bots', {}, AbortSignal.any([context.signal, owner.ended.signal]), botsOf);
      if (mine === asked && owner === session) {
        found = session.bots = bots;
        // The authorization of a held Bot ended. A change from before that is not offered again.
        for (const bot of bots) if (bot.held && session.changes.has(keyOf(bot))) session.changes.get(keyOf(bot)).ended = true;
        // Without a Bot the access decides between the form and the button. A page that just lost its last Bot waits for that.
        if (bots.length || current?.build === openCreate) draw(bots);
        else if (current) {
          const lostBot = current.build !== openList;
          close();
          view.replaceChildren();
          show(status, text.loading);
          if (lostBot) say('gone', 'page');
        }
        await readAccess(owner);
        if (mine === asked && owner === session) draw(bots);
      }
    } catch (error) {
      if (context.signal.aborted) return null;
      if (owner === session && !lost(error) && mine === asked) {
        say('unavailable', 'list');
        if (!session.bots) show(status, '');
      }
    }
    if (mine === asked && !disposed && !context.signal.aborted) listTimer = setTimeout(refresh, LIST_EVERY);
    return found;
  }

  // DeerFlow ignores its shortcuts, except for the search, in a text field. It cannot see one in a shadow root.
  root.onkeydown = event => {
    if (['INPUT', 'TEXTAREA'].includes(event.target.tagName) && event.key?.toLowerCase() !== 'k') event.stopPropagation();
  };
  watchPointer(view, AbortSignal.any([context.signal, gone.signal]));
  void refresh();
  return {
    dispose() {
      disposed = true;
      gone.abort();
      clearTimeout(listTimer);
      forget();
      root.onkeydown = null;
      root.replaceChildren();
    },
  };
}

export default {
  apiVersion: 1,
  module: 'bots.v1',
  icon: 'users',
  surfaces: [{id: 'home', slot: 'page', title: 'Bots', navigation: {label: 'Bots', labelZh: '我的 Bot', icon: 'users'}, mount}],
};
