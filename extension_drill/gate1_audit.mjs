/**
 * The rules of native_browser_audit.mjs for the extension. There, a Bot call goes to another origin. Here it goes to
 * /api/extensions/bots/ of the same origin, with the session cookies. So each Bot call is judged as a call to an invented
 * origin, and every other /api call stays a classic one. No query of the page has a key of that origin, so any Bot
 * data in the client cache is a crossing.
 */
import {audit, ownersOf, reconcile} from '../drills/native_browser_audit.mjs';

export const ROUTE = '/api/extensions/bots/';
export const OPERATIONS = ['bots', 'history', 'send', 'stream'];
const DESK = 'http://bots.invalid';
const UUID = /[0-9a-f]{8}(-[0-9a-f]{4}){3}-[0-9a-f]{12}/i;

/** Every rule that can fail here. The negative control needs one fault for each. */
export const RULES = ['bot-call-from-another-page', 'bot-call-from-other-view', 'bot-data-to-classic', 'cache-foreign-data', 'cache-key-mixed', 'cache-key-shared',
  'classic-call-from-bot-view', 'classic-data-to-bot-host', 'classic-thread-call-from-bot-view', 'desk-call-from-classic-view', 'desk-path', 'foreign-text-on-screen',
  'mixed-bot-identity', 'request-without-page-call', 'storage-bot-data', 'third-origin', 'unattributed-bot-call'];

export const operationOf = (request, origin) => request.url.startsWith(origin + ROUTE) ? request.url.slice((origin + ROUTE).length) : undefined;

const plain = text => {
  try {
    return `${text} ${decodeURIComponent(text)}`;
  } catch {
    return text;
  }
};
const decoded = body => body === undefined ? undefined : plain(body);

function asDeskCall(request, origin) {
  const operation = operationOf(request, origin);
  if (operation === undefined) return {...request, body: decoded(request.body)};
  const known = OPERATIONS.includes(operation) && request.method === 'POST';
  return {...request, url: `${DESK}/${known ? '' : 'unknown/'}${operation}`, headers: {}, body: decoded(request.body)};
}

/**
 * The only two calls that a Bot view may make for a classic chat. DeerFlow's client starts these reads without an abort
 * signal, so one can leave its queue after the chat was left. They are counted beside the violations.
 */
const isKnownRead = ({method, url, body}, {threads, origin}) => {
  if (method !== 'POST') return false;
  if (threads.some(thread => url === `${origin}/api/langgraph/threads/${thread}/history`)) return true;
  const named = plain(body ?? '').match(new RegExp(UUID, 'gi')) ?? [];
  return url === `${origin}/api/langgraph/threads/search` && named.every(id => threads.includes(id));
};
const fromBotView = (calls, {bots, origin}) => calls.filter(call => !call.unsent && (call.view === 'bots' || call.view in bots)
  && call.url.startsWith(origin + '/api/') && operationOf(call, origin) === undefined);
export const exemptReads = (calls, context) => fromBotView(calls, context).filter(call => isKnownRead(call, context));

const LIST_FIELDS = {archived: value => typeof value === 'boolean', limit: Number.isSafeInteger, offset: Number.isSafeInteger};
function isPlainList(body) {
  try {
    const fields = JSON.parse(body);
    return !!fields && Object.getPrototypeOf(fields) === Object.prototype && Object.entries(fields).every(([name, value]) => Object.hasOwn(LIST_FIELDS, name) && LIST_FIELDS[name](value));
  } catch {
    return false;
  }
}
/**
 * The only calls that DeerFlow's own frame may make while a Bot view is on screen: the sidebar's list of chats and its feed.
 * Each entry says what the call may carry. The cursor of the feed holds the ID of a Run and never one of a chat.
 */
const FRAME_READS = {
  'POST /api/threads/search': ({search}, body) => search === '' && isPlainList(body),
  'GET /api/thread-activity': ({searchParams}, body) => body === '' && [...searchParams].every(([name, value]) => name === 'limit' ? /^\d+$/.test(value)
    : name === 'cursor' && /^\d+:[^\s:]{0,64}$/.test(value)),
};
/** Reads of the frame that name no chat, and carry nothing of a Bot in the address, the body or a header. They are counted beside the violations. */
export function frameReads(calls, network, context) {
  const {scopes, bots, threads} = context;
  const namesNobody = text => !ownersOf(plain(text), scopes).length;
  return fromBotView(calls, context).filter(({method, url, body}) => {
    const address = new URL(url);
    const sent = network.filter(request => request.method === method && request.url === url && request.body === body);
    return FRAME_READS[`${method} ${address.pathname}`]?.(address, body ?? '') && namesNobody(body ?? '')
      && !threads.some(thread => plain(url).includes(thread)) && !ownersOf(plain(url), scopes).some(name => name in bots)
      && sent.length > 0 && sent.every(({headers}) => Object.entries(headers ?? {}).every(([name, value]) => name === 'referer' || namesNobody(`${name} ${value}`)));
  });
}

/** Page code cannot set `Referer`, so it is left out. A finding has the name of the header and never its value. */
function auditHeaders(network, {scopes, bots, origin}) {
  return network.filter(({url}) => url.startsWith(origin + '/api/')).flatMap(({headers, method, url, body, step}) => {
    const toBots = operationOf({url}, origin) !== undefined;
    const own = ownersOf(body ?? '', scopes);
    return Object.entries(headers ?? {}).filter(([name]) => name !== 'referer').flatMap(([header, value]) => {
      const owners = ownersOf(plain(`${header} ${value}`), scopes);
      const named = owners.filter(name => name in bots);
      const rules = toBots ? [owners.includes('classic') && 'classic-data-to-bot-host', named.some(name => !own.includes(name)) && 'mixed-bot-identity']
        : [named.length > 0 && 'bot-data-to-classic'];
      return rules.filter(Boolean).map(rule => ({rule, method, url, step, header}));
    });
  });
}

/** Whose text each place may show. The sidebar lists chats in every view. The list of Bots shows their names and nothing else of them. */
function mayShow({view, place = 'main'}, bots) {
  if (place === 'outside') return ['classic'];
  if (view === 'bots') return [];
  return [view in bots ? view : 'classic'];
}
function auditScreens(screens, {scopes, bots}) {
  const withoutNames = Object.fromEntries(Object.entries(scopes).map(([name, marks]) => [name, marks.filter(mark => mark !== name)]));
  return screens.filter(screen => {
    const isList = screen.view === 'bots' && (screen.place ?? 'main') === 'main';
    return ownersOf(screen.text, isList ? withoutNames : scopes).some(name => !mayShow(screen, bots).includes(name));
  }).map(screen => ({rule: 'foreign-text-on-screen', ...screen}));
}

/** The page calls only `fetch`, which the observer sees. The browser itself loads the modules of a plugin. */
const isModule = ({kind, method, url}, origin) => kind === 'script' && method === 'GET'
  && /^\/api\/plugins\/[^/]+\/assets\/[0-9a-f]{64}\/[\w./-]+$/.test(url.slice(origin.length));

const ownView = (entry, bots) => entry.view === undefined || entry.view === 'classic' || entry.view.startsWith('/') || entry.view in bots ? entry : {...entry, view: 'bots'};

/** `calls` come from the page and carry a view. `network` is the browser's own list and has none. */
export function judge({calls: observed, cache, storage, screens}, network, {scopes, bots, origin, threads}) {
  const names = Object.keys(bots);
  const context = {scopes, bots, origin, threads};
  // A page of the plugin that is no chat, for example the form for a new Bot, may do no more than the list.
  const calls = names.length ? observed.map(call => ownView(call, bots)) : observed;
  const exempt = new Set([...exemptReads(calls, context), ...frameReads(calls, network, context)]);
  // Without the plugin, the address of the Bots page shows a page of DeerFlow itself.
  const others = (names.length ? fromBotView(calls, context) : []).filter(call => !exempt.has(call)).map(({view, method, url, step}) => ({rule: 'classic-call-from-bot-view', view, method, url, step}));
  const unseen = network.filter(request => request.url.startsWith(origin + '/api/') && request.kind !== 'fetch' && !isModule(request, origin))
    .map(({method, url, kind, step}) => ({rule: 'request-without-page-call', method, url, kind, step}));
  const cookies = storage.filter(({store, key, value}) => store === 'cookie' && ownersOf(plain(`${key} ${value}`), scopes).includes('classic'))
    .map(({view, key, step}) => ({rule: 'classic-data-to-bot-host', view, key, step}));
  const away = calls.filter(call => !call.unsent && operationOf(call, origin) !== undefined && !['classic', 'bots', ...names].includes(call.view))
    .map(({view, method, url, step}) => ({rule: 'bot-call-from-another-page', view, method, url, step}));
  const known = audit({requests: [...network, ...calls.map(call => exempt.has(call) ? {...call, view: undefined} : call)].map(request => asDeskCall(request, origin)), cache,
    storage: storage.map(entry => ({...entry, value: plain(String(entry.value))})), screens: []}, {scopes, bots: names, identities: bots, origin, desk: DESK});
  return [...away, ...others, ...unseen, ...cookies, ...auditHeaders(network, context), ...auditScreens(names.length ? screens.map(screen => ownView(screen, bots)) : screens, context), ...known];
}

/** What a report may say about a finding: names and places, never the value of a header, a cookie or an entry. */
export const described = ({rule, view, step, method, url, kind, header, store, key, place, text, since_switch}, general) => ({rule, view, step,
  ...(url ? {method, path: general(url), kind, since_switch} : {}), header, store, key, place, ...(text ? {text: text.slice(-200)} : {})});

/** Every read of the classic client for its own chat that starts after the chat was left, on a page of a Bot or of DeerFlow. */
export function lateClassicCalls(calls, {scopes, origin}) {
  return calls.filter(call => !call.unsent && call.view !== 'classic' && call.url.startsWith(origin + '/api/') && operationOf(call, origin) === undefined
    && new URL(call.url).pathname !== '/api/thread-activity' && ownersOf(`${decodeURIComponent(call.url)} ${call.body ?? ''}`, scopes).includes('classic'));
}

/** Match the calls of the page with the network list. A module or a picture under /api is no call of `fetch`. */
export function pair(calls, network, loads, origin) {
  const isApi = ({url}) => url.startsWith(origin + '/api/');
  return reconcile(calls.filter(call => isApi(call) && !call.unsent), network.filter(request => isApi(request) && ['fetch', 'xhr'].includes(request.kind)), loads);
}
