/** The Bots page: which page is open, and the list that all of them share. All state lives inside one mount: the module is imported once per document and outlives a sign-out. */
import {openChat} from './chat/chat.mjs';
import {openCreate} from './create.mjs';
import {refusedAs} from './desk/client.mjs';
import {deskOf} from './desk/operations.mjs';
import {endHeldChanges} from './items/changes.mjs';
import {openList} from './list.mjs';
import {openRemoval} from './settings/removal.mjs';
import {openSettings} from './settings/settings.mjs';
import {accessGate} from './shell/access.mjs';
import {noticeLine} from './shell/notices.mjs';
import {newSession} from './shell/session.mjs';
import {STYLE} from './style.mjs';
import {textFor} from './text.mjs';
import {focused, node, show} from './ui/dom.mjs';
import {watchPointer} from './ui/face.mjs';

const LIST_EVERY = 3000;

export function mount(root, context) {
  const text = textFor(context.locale);
  const desk = deskOf(context);
  const {say, ...notices} = noticeLine(text);
  const status = node('p', {className: 'note', role: 'status'}, text.loading);
  const view = node('div', {className: 'view'});
  const gate = accessGate({text, desk, account: () => session, lost, allowed() {
    if (!drawAccess()) {
      if (session.bots.length) current?.focus?.()?.focus();
      else home(true);
    }
    void refresh();
  }});
  root.append(node('style', {textContent: STYLE}), notices.element, status, gate.element, view);
  let session = newSession(context.signal);
  let current = null;
  let first = true;
  const gone = new AbortController();
  let disposed = false;
  let asked = 0;
  let listTimer;

  function close() {
    current?.left.abort();
    current = null;
    say('', 'chat');
  }
  /** Forget everything of the account that this page belonged to. */
  function forget() {
    close();
    session.end();
    session = newSession(context.signal);
    notices.clear();
    view.replaceChildren();
    show(status, '');
    gate.forget();
    drawAccess();
    /^/.test(''); // the browser keeps the text of the last match, here a reply, for `RegExp.input`
  }
  /** Whether this error means that the page lost its account. If so, nothing of the account is left. */
  function lost(error, stay = false) {
    if (!refusedAs(error, 'changed', 'no_access')) return false;
    forget();
    say(error.kind, stay ? 'page' : 'list');
    return true;
  }
  /** What a page tells about the answers to its own questions. */
  const connection = {
    good: () => say('', 'chat'),
    bad(error) {
      if (!lost(error)) say(refusedAs(error, 'gone') ? 'gone' : 'unavailable', 'chat');
    },
  };

  function open(build, byUser, ...details) {
    const inside = view.contains(focused(view));
    close();
    const left = new AbortController();
    const signal = AbortSignal.any([session.signal, left.signal]);
    const page = build({text, locale: context.locale, session, signal, desk, lost, connection, go, refresh}, ...details);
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
    const outside = gate.draw(session);
    view.hidden = outside;
    if (outside) show(status, '');
    say(outside && session.access === 'closed' ? 'no_access' : '', 'list');
    return outside;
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
      const bots = await desk.bots(owner.signal);
      if (mine === asked && owner === session) {
        found = session.bots = bots;
        endHeldChanges(session);
        // Without a Bot the access decides between the form and the button. A page that just lost its last Bot waits for that.
        if (bots.length || current?.build === openCreate) draw(bots);
        else if (current) {
          const lostBot = current.build !== openList;
          close();
          view.replaceChildren();
          show(status, text.loading);
          if (lostBot) say('gone', 'page');
        }
        await gate.read(owner);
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
