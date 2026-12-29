/** The Bots page: session and navigation. All state lives inside one mount: the module is imported once per document and outlives a sign-out. */
import {botsOf, client, Refused} from './api.mjs';
import {openChat} from './chat.mjs';
import {openCreate} from './create.mjs';
import {focused, node, show} from './dom.mjs';
import {openList} from './list.mjs';
import {openRemoval, openSettings} from './settings.mjs';
import {STYLE} from './style.mjs';
import {textFor} from './text.mjs';

const LIST_EVERY = 3000;

/** Everything that belongs to the signed-in account. `forget` throws it away as a whole. */
const newSession = () => ({
  ended: new AbortController(),
  bots: null,
  creation: null, // the form for a new Bot, also after the page was left
  typed: new Map(), // the text field of each chat
  unsent: new Map(), // the message of each Bot whose sending has no known end; the same ID is never stored twice
});

export function mount(root, context) {
  const text = textFor(context.locale);
  const {post, ask} = client(context);
  const notice = node('p', {role: 'alert', className: 'problem notice', hidden: true});
  const status = node('p', {className: 'note', role: 'status'}, text.loading);
  const view = node('div', {className: 'view'});
  root.append(node('style', {textContent: STYLE}), notice, status, view);
  let session = newSession();
  let current = null;
  let first = true;
  let stays = false;
  let asked = 0;
  let listTimer;

  /** A notice goes away with the next good answer. One that `stay`s waits for the next click of the user. */
  const say = (kind, stay = false) => {
    show(notice, kind ? text[kind] : '');
    stays = stay;
  };
  const close = () => {
    current?.left.abort();
    current = null;
  };
  /** Forget everything of the account that this page belonged to. */
  const forget = () => {
    close();
    session.ended.abort();
    session = newSession();
    view.replaceChildren();
    show(status, '');
  };
  /** Whether this error means that the page lost its account. If so, nothing of the account is left. */
  const lost = (error, stay = false) => {
    if (!(error instanceof Refused) || !['changed', 'no_access'].includes(error.kind)) return false;
    forget();
    say(error.kind, stay);
    return true;
  };
  const report = error => {
    if (!lost(error)) say(error instanceof Refused && error.kind === 'gone' ? 'gone' : 'unavailable');
  };

  function open(build, byUser, ...details) {
    const inside = view.contains(focused(view));
    close();
    const left = new AbortController();
    const signal = AbortSignal.any([context.signal, session.ended.signal, left.signal]);
    const page = build({text, session, signal, post, ask, lost, report, say, go, refresh}, ...details);
    current = {...page, build, left};
    show(status, '');
    view.replaceChildren(page.element);
    page.start?.();
    if (byUser || inside || (first && build === openCreate)) page.focus()?.focus();
    first = false;
  }
  const home = (byUser, from) => session.bots.length ? open(openList, byUser, from) : open(openCreate, byUser);
  const byUser = act => (...details) => {
    if (stays) say('');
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
      say('gone', true);
    },
  };

  /** Ask for the list now. An answer to an earlier question is dropped: it does not know what the user did since then. */
  async function refresh() {
    clearTimeout(listTimer);
    const mine = asked += 1;
    const owner = session;
    let found = null;
    try {
      const bots = await ask('bots', {}, AbortSignal.any([context.signal, owner.ended.signal]), botsOf);
      if (mine === asked) {
        found = session.bots = bots;
        if (!stays) say('');
        if (!current || (current.build === openList && !bots.length)) home(false);
        else current.update(bots);
      }
    } catch (error) {
      if (context.signal.aborted) return null;
      if (owner === session && !lost(error) && mine === asked) {
        say('unavailable');
        if (!session.bots) show(status, '');
      }
    }
    if (mine === asked && !context.signal.aborted) listTimer = setTimeout(refresh, LIST_EVERY);
    return found;
  }

  // DeerFlow ignores its shortcuts, except for the search, in a text field. It cannot see one in a shadow root.
  root.onkeydown = event => {
    if (['INPUT', 'TEXTAREA'].includes(event.target.tagName) && event.key?.toLowerCase() !== 'k') event.stopPropagation();
  };
  void refresh();
  return {
    dispose() {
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
