/**
 * The rules of native_browser_audit.mjs for the extension. There, a Bot call goes to another origin. Here it goes to
 * /api/extensions/bots/ of the same origin, with the session cookies. So each Bot call is judged as a call to an invented
 * origin, and every other /api call stays a classic one. No query of the page has a key of that origin, so any Bot
 * data in the client cache is a crossing.
 */
import {audit, ownersOf, reconcile} from '../native_browser_audit.mjs';

export const ROUTE = '/api/extensions/bots/';
export const OPERATIONS = ['bots', 'history', 'send', 'stream'];
const DESK = 'http://bots.invalid';

/** Every rule that can fail here. The negative control needs one fault for each. */
export const RULES = ['bot-call-from-another-page', 'bot-call-from-other-view', 'bot-data-to-classic', 'cache-foreign-data', 'cache-key-mixed', 'cache-key-shared',
  'classic-data-to-bot-host', 'classic-thread-call-from-bot-view', 'desk-call-from-classic-view', 'desk-path', 'foreign-text-on-screen',
  'mixed-bot-identity', 'storage-bot-data', 'third-origin', 'unattributed-bot-call'];

export const operationOf = (request, origin) => request.url.startsWith(origin + ROUTE) ? request.url.slice((origin + ROUTE).length) : undefined;

function asDeskCall(request, origin) {
  const operation = operationOf(request, origin);
  if (operation === undefined) return request;
  const known = OPERATIONS.includes(operation) && request.method === 'POST';
  return {...request, url: `${DESK}/${known ? '' : 'unknown/'}${operation}`, headers: {}};
}

/** `calls` come from the page and carry a view. `network` is the browser's own list and has none. */
export function judge({calls, cache, storage, screens}, network, {scopes, bots, origin}) {
  const names = Object.keys(bots);
  const away = calls.filter(call => !call.unsent && operationOf(call, origin) !== undefined && !['classic', 'bots', ...names].includes(call.view))
    .map(({view, method, url, step}) => ({rule: 'bot-call-from-another-page', view, method, url, step}));
  return [...away, ...audit({requests: [...network, ...calls].map(request => asDeskCall(request, origin)), cache, storage, screens},
    {scopes, bots: names, identities: bots, origin, desk: DESK})];
}

/**
 * Reads of the classic client for its own chat that start after the chat was left, on a page of a Bot or of DeerFlow.
 * They carry nothing of a Bot and go where they belong, so they are counted beside the violations and not among them.
 */
export const LATE = 'classic-thread-call-from-bot-view';
export function lateClassicCalls(calls, {scopes, origin}) {
  return calls.filter(call => !call.unsent && call.view !== 'classic' && call.url.startsWith(origin + '/api/') && operationOf(call, origin) === undefined
    && new URL(call.url).pathname !== '/api/thread-activity' && ownersOf(`${decodeURIComponent(call.url)} ${call.body ?? ''}`, scopes).includes('classic'));
}

/** Match the calls of the page with the network list. A module or a picture under /api is no call of `fetch`. */
export function pair(calls, network, loads, origin) {
  const isApi = ({url}) => url.startsWith(origin + '/api/');
  return reconcile(calls.filter(call => isApi(call) && !call.unsent), network.filter(request => isApi(request) && ['fetch', 'xhr'].includes(request.kind)), loads);
}
