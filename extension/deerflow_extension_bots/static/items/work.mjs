/** The Items of one Bot and the requests that read and change them, without anything to see. */
import {identityOf} from '../desk/bots.mjs';
import {Refused} from '../desk/client.mjs';
import {keptChange} from './changes.mjs';

const PATIENCE = 60000;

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

/** `draw` runs when something changed during a request, `untitle` when the typed title is used up or belongs to nobody. */
export function itemWork({session, signal, desk, lost, refresh}, opened, {draw, untitle}) {
  const kept = keptChange(session, opened);
  let bot = opened;
  let scope; // the version of the Bot, and the authorization, that everything here belongs to
  let holds = 0;
  let active = null;
  let loaded = false;
  const state = {
    identity: null, // what a request needs to name the Bot; null if its version is unknown
    items: null,
    pending: null, // {request, name, uncertain}: a change that is on its way, or that ended without a sure result
    notice: null,
    loadFailed: false,
    discarded: false, // Items were loaded here, and then the settings, the registration or the authorization changed
  };
  const isBlocked = () => bot.phase === 'blocked';
  const isActive = () => !!active;
  const isLocked = () => isActive() || isBlocked() || !!state.pending;

  function keep(change) {
    state.pending = change;
    kept.write(change);
  }
  function clear() {
    state.items = null;
    keep(null);
    untitle();
  }

  /** One request at a time. `limit` ends with the page, with a new scope, or after a minute without an answer. The answer is whether it came to its own end. */
  async function run(work) {
    if (active) return false;
    const current = active = new AbortController();
    state.notice = null;
    state.loadFailed = false;
    draw();
    await work(AbortSignal.any([signal, current.signal]));
    if (active !== current) return false;
    active = null;
    return !signal.aborted;
  }
  async function patiently(ask, ended) {
    const patience = new AbortController();
    const timer = setTimeout(() => patience.abort(), PATIENCE);
    try {
      return await ask(AbortSignal.any([ended, patience.signal]));
    } finally {
      clearTimeout(timer);
    }
  }
  /** Whether this failure ends everything here: another version of the Bot, an owner that nobody can verify, or a lost account. */
  function endedBy(error) {
    const {code} = failureOf(error);
    const changed = code === 'stale_selection' || code === 'unknown_bot';
    if (!changed && code !== 'owner') return lost(error);
    clear();
    state.notice = {kind: changed ? 'changed' : 'owner'};
    void refresh();
    return true;
  }
  async function load(ended) {
    try {
      const found = await patiently(limit => desk.items(state.identity, limit), ended);
      if (!ended.aborted) state.items = found;
    } catch (error) {
      if (!ended.aborted && !endedBy(error)) state.loadFailed = true;
    }
  }
  async function change({request, name, uncertain}, ended) {
    keep({request, name, uncertain: true}); // what the session has if the chat is left before the answer
    draw();
    try {
      const changed = await patiently(limit => desk.changeItem(request, limit), ended);
      if (ended.aborted) return;
      keep(null);
      state.items = state.items && merge(state.items, changed);
      if (request.action === 'create') untitle();
      if (uncertain) await load(ended);
    } catch (error) {
      if (ended.aborted || endedBy(error)) return;
      const failure = failureOf(error);
      if (failure.code === 'refused' || (failure.code === 'invalid' && !uncertain)) {
        keep(null);
        state.notice = {kind: 'refused', reason: failure.reason};
        if (failure.status === 404 || failure.status === 409) await load(ended);
        return;
      }
      keep({request, name, uncertain: uncertain || failure.outcome !== 'unchanged'});
    }
  }
  const start = (action, details, name) => state.pending ? false
    : run(ended => change({request: Object.freeze({...state.identity, action, key: crypto.randomUUID(), ...details}), name, uncertain: false}, ended));

  return {
    state, isActive, isBlocked, isLocked,
    load() {
      loaded = true;
      state.discarded = false;
      return run(load);
    },
    create: title => start('create', {title}, title),
    move: (item, to, prompt) => start('move', {id: item.id, revision: item.revision, state: to, ...(to === 'needs_you' ? {prompt} : {})}, item.title),
    repeat: () => run(ended => change(state.pending, ended)),
    dismiss() {
      if (state.pending.uncertain && state.pending.request.action === 'create') untitle();
      keep(null);
    },
    /** The Bot as the list shows it now. The answer is whether there is something that its owner has to see. */
    update(latest) {
      if (latest.held && !bot.held) holds += 1;
      bot = latest;
      const now = JSON.stringify([bot.config_version, holds]);
      const left = scope ? null : kept.read(); // from before the chat was opened
      if (left && !left.ended && left.request.config_version === bot.config_version) {
        state.pending = left;
        loaded = true;
      } else if (scope !== now) {
        active?.abort();
        active = null;
        clear();
        Object.assign(state, {notice: null, loadFailed: false, discarded: state.discarded || loaded || !!left});
        loaded = false;
      }
      scope = now;
      state.identity = bot.config_version ? {...identityOf(bot), config_version: bot.config_version} : null;
      return !!left;
    },
  };
}
