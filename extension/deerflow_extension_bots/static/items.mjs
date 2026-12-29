/** The Items of one Bot. Loading or changing them wakes the Bot, so nothing here starts without a click. */
import {itemOf, itemsOf, Refused} from './api.mjs';
import {arrange, button, focused, focusOn, icon, node, show} from './dom.mjs';
import {keyOf} from './list.mjs';

const PATIENCE = 60000;
const TITLE_LIMIT = 200;
const PROMPT_LIMIT = 500;
const MOVES = {
  planned: ['in_progress', 'waiting', 'needs_you', 'canceled'],
  in_progress: ['done', 'waiting', 'needs_you', 'canceled'],
  waiting: ['in_progress', 'needs_you', 'canceled'],
  needs_you: ['in_progress', 'waiting', 'canceled'],
  done: [],
  canceled: [],
};
const isClosed = item => !MOVES[item.state].length;

/** Whether the answer is the Item that this request asked for. */
const answers = (request, item) => request.action === 'create' ? item.title === request.title
  : item.id === request.id && item.state === request.state && item.revision === request.revision + 1;

function merge(items, changed) {
  const known = items.find(({id}) => id === changed.id);
  if (!known) return [...items, changed];
  return known.revision >= changed.revision ? items : items.map(item => item.id === changed.id ? changed : item);
}

/** What the failure of a request says. Without a word from the desk only a 4xx is a sure "nothing changed". */
function failureOf(error) {
  if (!(error instanceof Refused)) return {status: 0, outcome: 'unknown'};
  const {status, detail} = error;
  return {status, code: detail?.error ?? (detail?.code === 'invalid' ? 'invalid' : undefined), reason: typeof detail?.message === 'string' ? detail.message : '',
    outcome: ['unchanged', 'unknown'].includes(detail?.outcome) ? detail.outcome : status >= 400 && status < 500 ? 'unchanged' : 'unknown'};
}

/** One Item. The open choice and its question belong to one revision and are gone with the next. */
function itemRow(text, move) {
  let item;
  let locked;
  let chosen = null;
  const title = node('p', {className: 'title'});
  const badge = node('span', {className: 'badge'});
  const prompt = node('div', {className: 'stack', hidden: true}, node('p', {className: 'question', dir: 'auto'}), node('p', {className: 'note'}, text.itemAnswerHint));
  const actions = node('div');
  const element = node('li', {className: 'item', tabIndex: -1}, node('div', {className: 'between'}, title, badge), prompt, actions);
  let lock = () => undefined;

  function choose(state) {
    chosen = state;
    draw();
    focusOn(actions.querySelector(state === 'needs_you' ? 'textarea' : 'button'));
    element.scrollIntoView({block: 'nearest'}); // the panel scrolls, and the choice can be below its edge
  }
  function draw() {
    const keep = button(chosen === 'needs_you' ? text.cancel : text.itemKeep, {className: 'plain', onclick: () => choose(null)});
    if (chosen === 'needs_you') {
      const question = node('textarea', {maxLength: PROMPT_LIMIT, rows: 2, oninput: () => lock()});
      const save = button(text.itemAsk, {type: 'submit'});
      actions.replaceChildren(node('form', {className: 'stack', onsubmit(event) {
        event.preventDefault();
        if (!locked && question.value.trim()) move(item, 'needs_you', question.value.trim());
      }}, node('label', {className: 'field'}, text.itemPrompt, question), node('div', {className: 'row'}, keep, save)));
      lock = () => {
        question.disabled = keep.disabled = locked;
        save.disabled = locked || !question.value.trim();
      };
    } else if (chosen) {
      const state = chosen;
      const confirm = button(`${text.itemConfirm}: ${text.itemStates[state]}`, {onclick: () => { if (!locked) move(item, state); }});
      actions.replaceChildren(node('div', {className: 'stack'}, node('p', {}, text.itemFinal), node('div', {className: 'row'}, keep, confirm)));
      lock = () => { keep.disabled = confirm.disabled = locked; };
    } else {
      const moves = MOVES[item.state].map(state => button(text.itemMoves[state], {onclick() {
        if (locked) return;
        if (state === 'in_progress' || state === 'waiting') move(item, state);
        else choose(state);
      }}));
      actions.replaceChildren(node('div', {className: 'row'}, ...moves));
      lock = () => { for (const choice of moves) choice.disabled = locked; };
    }
    actions.hidden = isClosed(item);
    lock();
  }
  return {
    element,
    update(latest, isLocked) {
      const same = item && item.revision === latest.revision && item.state === latest.state;
      item = latest;
      locked = isLocked;
      show(title, item.title);
      show(badge, text.itemStates[item.state]);
      element.ariaLabel = item.title;
      prompt.firstChild.textContent = item.prompt ?? '';
      prompt.hidden = item.prompt === null;
      if (same) return lock();
      chosen = null;
      draw();
    },
  };
}

function itemGroup(title) {
  const list = node('ul', {className: 'stack'});
  const element = node('section', {className: 'stack', ariaLabel: title}, node('h3', {className: 'legend'}, title), list);
  return {element, list};
}

export function itemsPanel({text, session, signal, ask, lost, refresh}, opened) {
  const owner = keyOf(opened);
  let bot = opened;
  let scope;
  let holds = 0;
  let items = null;
  let pending = null; // {request, name, uncertain}: a change that is on its way, or that ended without a sure result
  let active = null;
  let notice = null;
  let loadFailed = false;
  let discarded = false; // Items were loaded here, and then the settings, the registration or the authorization changed
  let loaded = false;
  const rows = new Map();

  const panel = node('div', {className: 'panel', hidden: true, id: 'items'});
  const toggle = button(text.items, {className: 'plain', ariaExpanded: 'false', onclick: () => open(panel.hidden)}, icon('items'), text.items);
  const open = shown => {
    panel.hidden = !shown;
    toggle.ariaExpanded = String(shown);
  };
  toggle.setAttribute('aria-controls', panel.id);
  const reload = button(text.itemsLoad, {onclick() {
    loaded = true;
    discarded = false;
    void run(load);
  }});
  const busy = node('p', {role: 'status', className: 'note'}, text.itemsBusy);
  const alarm = node('p', {role: 'alert', className: 'problem', hidden: true});
  const reason = node('p', {className: 'problem', hidden: true});
  const outdated = node('p', {role: 'alert', className: 'problem', hidden: true});
  const what = node('p', {className: 'title'});
  const sure = node('p', {className: 'problem'});
  const again = button(text.itemRetry, {onclick: () => void run(limit => change(pending, limit))});
  const dismiss = button(text.itemDismiss, {className: 'plain', onclick() {
    if (pending.uncertain && pending.request.action === 'create') title.value = '';
    keep(null);
    draw();
    focusOn(items ? title : reload);
  }});
  const question = node('div', {role: 'alert', className: 'pending'}, what, sure, node('div', {className: 'row'}, again, dismiss));
  const title = node('input', {maxLength: TITLE_LIMIT, autocomplete: 'off', oninput: () => draw()});
  const create = button(text.itemCreate, {type: 'submit', className: 'primary'});
  const form = node('form', {className: 'row', onsubmit(event) {
    event.preventDefault();
    const words = title.value.trim();
    if (!isLocked() && words) start({...scope.identity, action: 'create', key: crypto.randomUUID(), title: words}, words);
  }}, node('label', {className: 'field'}, text.itemTitle, title), create);
  const empty = node('p', {className: 'note'}, text.itemsEmpty);
  const groups = {asked: itemGroup(text.itemsAsked), open: itemGroup(text.itemsOpen), closed: itemGroup(text.itemsClosed)};
  const content = node('div', {className: 'work'}, empty, ...Object.values(groups).map(group => group.element));
  const unsupported = node('p', {role: 'status'}, text.itemsVersionMissing);
  const work = node('div', {className: 'work'}, node('div', {className: 'between'}, node('p', {className: 'note'}, text.itemsWake), reload),
    busy, alarm, reason, outdated, question, form, content);
  panel.setAttribute('role', 'region');
  panel.ariaLabel = text.items;
  panel.append(unsupported, work);

  const isBlocked = () => bot.phase === 'blocked';
  const isLocked = () => !!active || isBlocked() || !!pending;
  const move = (item, state, prompt) => start({...scope.identity, action: 'move', key: crypto.randomUUID(), id: item.id, revision: item.revision, state,
    ...(state === 'needs_you' ? {prompt} : {})}, item.title);
  /** The session has the change too, so that it is offered again after the chat was left. */
  const keep = change => {
    pending = change;
    if (change) session.changes.set(owner, change);
    else session.changes.delete(owner);
  };

  function draw() {
    unsupported.hidden = !!scope.identity;
    work.hidden = !scope.identity;
    show(reload, items ? text.itemsReload : text.itemsLoad);
    reload.disabled = !!active || isBlocked();
    busy.hidden = !active;
    show(alarm, active ? '' : notice ? {changed: text.itemsChanged, owner: text.itemsOwner, refused: text.itemRefused}[notice.kind] : discarded ? text.itemsChanged : '');
    show(reason, !active && notice?.reason ? `${text.itemReason}: ${notice.reason}` : '');
    show(outdated, loadFailed ? items ? text.itemsOutdated : text.itemsUnavailable : '');
    question.hidden = !pending || !!active;
    if (pending) {
      const {request, name} = pending;
      show(what, request.action === 'create' ? `${text.itemCreate}: ${name}` : `${name} → ${text.itemStates[request.state]}`);
      show(sure, pending.uncertain ? text.itemUnknown : text.itemUnsent);
    }
    again.disabled = isBlocked();
    form.hidden = content.hidden = !items;
    title.disabled = isLocked();
    create.disabled = isLocked() || !title.value.trim();
    empty.hidden = !!items?.length;
    drawRows();
  }
  function drawRows() {
    const known = items ?? [];
    const lists = {asked: known.filter(item => item.state === 'needs_you'), open: known.filter(item => !isClosed(item) && item.state !== 'needs_you'),
      closed: known.filter(isClosed).sort((one, other) => other.updated_at - one.updated_at)};
    for (const id of rows.keys()) if (!known.some(item => item.id === id)) rows.delete(id);
    for (const [name, list] of Object.entries(lists)) {
      for (const item of list) {
        if (!rows.has(item.id)) rows.set(item.id, itemRow(text, move));
        rows.get(item.id).update(item, isLocked());
      }
      arrange(groups[name].list, list.map(item => rows.get(item.id).element));
      groups[name].element.hidden = !list.length;
    }
  }

  /** One request at a time. `limit` ends with the page, with a new scope, or after a minute without an answer. */
  async function run(work) {
    if (active) return;
    const held = focused(panel);
    const row = [...rows].find(([, {element}]) => element.contains(held))?.[0];
    const current = active = new AbortController();
    notice = null;
    loadFailed = false;
    draw();
    await work(AbortSignal.any([signal, current.signal]));
    if (active !== current) return;
    active = null;
    if (signal.aborted) return;
    draw();
    // A disabled field loses the focus. Give it back, or go to the Item, which may have moved.
    if (!panel.hidden && held && !focused(panel)) {
      const usable = held.isConnected && !held.disabled && held.checkVisibility();
      focusOn(usable ? held : pending ? again : row && rows.get(row)?.element || (items ? title : reload));
    }
  }
  async function request(operation, body, ended, read) {
    const patience = new AbortController();
    const timer = setTimeout(() => patience.abort(), PATIENCE);
    try {
      return await ask(operation, body, AbortSignal.any([ended, patience.signal]), read);
    } finally {
      clearTimeout(timer);
    }
  }

  /** Whether this failure ends the whole panel: another version of the Bot, an owner that nobody can verify, or a lost account. */
  function endedBy(error) {
    const {code} = failureOf(error);
    const changed = code === 'stale_selection' || code === 'unknown_bot';
    if (!changed && code !== 'owner') return lost(error);
    clear();
    notice = {kind: changed ? 'changed' : 'owner'};
    void refresh();
    return true;
  }
  async function load(ended) {
    try {
      const found = await request('items', scope.identity, ended, itemsOf);
      if (!ended.aborted) items = found;
    } catch (error) {
      if (!ended.aborted && !endedBy(error)) loadFailed = true;
    }
  }
  async function change({request: body, name, uncertain}, ended) {
    keep({request: body, name, uncertain: true}); // what the session has if the chat is left before the answer
    draw();
    try {
      const changed = await request('item', body, ended, answer => {
        const item = itemOf(answer.item);
        if (!answers(body, item)) throw new TypeError('another Item');
        return item;
      });
      if (ended.aborted) return;
      keep(null);
      items = items && merge(items, changed);
      if (body.action === 'create') title.value = '';
      if (uncertain) await load(ended);
    } catch (error) {
      if (ended.aborted || endedBy(error)) return;
      const failure = failureOf(error);
      if (failure.code === 'refused' || (failure.code === 'invalid' && !uncertain)) {
        keep(null);
        notice = {kind: 'refused', reason: failure.reason};
        if (failure.status === 404 || failure.status === 409) await load(ended);
        return;
      }
      keep({request: body, name, uncertain: uncertain || failure.outcome !== 'unchanged'});
    }
  }
  function start(body, name) {
    if (!pending) void run(ended => change({request: Object.freeze(body), name, uncertain: false}, ended));
  }
  function clear() {
    items = null;
    keep(null);
    title.value = '';
    rows.clear();
  }

  const scopeOf = key => ({key, identity: bot.config_version ? {bot: bot.bot, route: bot.route, config_version: bot.config_version} : null});
  function update(latest) {
    if (latest.held && !bot.held) holds += 1;
    bot = latest;
    const key = JSON.stringify([bot.config_version, holds]);
    const left = scope ? null : session.changes.get(owner);
    if (left && !left.ended && left.request.config_version === bot.config_version) {
      pending = left;
      loaded = true;
      scope = scopeOf(key);
      open(true);
    }
    if (scope?.key !== key) {
      if (left) open(discarded = true);
      active?.abort();
      active = null;
      clear();
      notice = null;
      loadFailed = false;
      discarded ||= loaded;
      loaded = false;
      scope = scopeOf(key);
    }
    draw();
  }
  return {toggle, panel, update};
}
