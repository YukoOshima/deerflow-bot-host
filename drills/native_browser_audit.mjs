/**
 * Rules for the native browser drill. Each function reads recordings only, so the unit test can feed it a crossing.
 *
 * `scopes` maps a scope name to the identifiers and texts that only this scope may carry: Classic Threads, Run ids and
 * messages, or the Bot id, route, Run ids and messages of one Bot. `bots` names the scopes that are Bots, and
 * `identities` has the registered id and route of each.
 */
const DESK_SCOPED = ['/history', '/send', '/stream', '/update', '/delete', '/retry', '/handoff', '/items', '/item'];
const SHELL_FEED = '/api/thread-activity';
const DESK_SHARED = ['/bots', '/options', '/create'];
const CREDENTIALS = ['cookie', 'authorization', 'x-csrf-token', 'x-api-key'];

export function ownersOf(text, scopes) {
  return Object.keys(scopes).filter(name => scopes[name].some(marker => text.includes(marker)));
}

export function auditRequests(requests, {scopes, bots, origin, desk}) {
  const found = [];
  for (const request of requests) {
    if (request.unsent) continue;
    const url = new URL(request.url);
    const flag = rule => found.push({rule, view: request.view, method: request.method, url: request.url, body: request.body,
      since_switch: request.since_switch, step: request.step});
    const owners = ownersOf(decodeURIComponent(request.url) + ' ' + (request.body ?? ''), scopes);
    if (url.origin === origin) {
      if (!url.pathname.startsWith('/api/')) continue;
      if (owners.some(name => bots.includes(name)) || /\/bot-[^/]*/.test(url.pathname)) flag('bot-data-to-classic');
      const shell = url.pathname === SHELL_FEED && request.method === 'GET';
      if ([...bots, 'bots'].includes(request.view) && owners.includes('classic') && !shell) flag('classic-thread-call-from-bot-view');
    } else if (url.origin === desk) {
      if (![...DESK_SCOPED, ...DESK_SHARED].includes(url.pathname)) flag('desk-path');
      if (request.view === 'classic') flag('desk-call-from-classic-view');
      if (owners.includes('classic')) flag('classic-data-to-bot-host');
      if (owners.length > 1) flag('mixed-bot-identity');
      if (CREDENTIALS.some(name => name in (request.headers ?? {}))) flag('credentials-to-bot-host');
      if (DESK_SCOPED.includes(url.pathname) && request.method === 'POST') {
        if (owners.length === 0) flag('unattributed-bot-call');
        else if (request.view !== undefined && owners[0] !== request.view) flag('bot-call-from-other-view');
      }
    } else if (!['data:', 'blob:'].includes(url.protocol)) {
      flag('third-origin');
    }
  }
  return found;
}

export function auditCache(writes, {scopes, bots, desk, identities}) {
  const found = [];
  const seen = new Map();
  for (const write of writes) {
    const [kind] = JSON.parse(write.key);
    const named = ownersOf(write.key, scopes).filter(name => bots.includes(name));
    if (write.key === JSON.stringify(['bots', desk])) {
      if (ownersOf(write.data, scopes).includes('classic')) found.push({rule: 'cache-foreign-data', ...write});
      continue;
    }
    const owners = ownersOf(write.data, scopes);
    let allowed = ['classic'];
    if (kind === 'bot-history') {
      allowed = bots.filter(name => write.key === JSON.stringify([kind, desk, identities[name].bot, identities[name].route]));
      if (!allowed.length) found.push({rule: 'cache-key-mixed', ...write});
    } else if (named.length) {
      found.push({rule: 'cache-key-mixed', ...write});
    }
    if (owners.some(name => !allowed.includes(name))) found.push({rule: 'cache-foreign-data', ...write});
    const earlier = seen.get(write.key) ?? new Set();
    owners.forEach(name => earlier.add(name));
    seen.set(write.key, earlier);
  }
  for (const [key, owners] of seen) {
    if (owners.size > 1) found.push({rule: 'cache-key-shared', key, owners: [...owners]});
  }
  return found;
}

export function auditStorage(writes, {scopes, bots}) {
  return writes
    .filter(({key, value}) => ownersOf(`${key} ${value}`, scopes).some(name => bots.includes(name)) || /bot-/.test(key ?? ''))
    .map(write => ({rule: 'storage-bot-data', ...write}));
}

export function auditScreens(screens, {scopes}) {
  return screens
    .filter(({view, text}) => view in scopes && ownersOf(text, scopes).some(name => name !== view))
    .map(screen => ({rule: 'foreign-text-on-screen', ...screen}));
}

/**
 * Compare the Item requests of the page with the clicks of the drill, in order. An Item request can wake a Bot, so one
 * that nobody asked for is a violation. Both lists hold {view, action}, where `action` is items, create or move.
 */
export function compareItemCalls(calls, clicks) {
  const found = [];
  const open = [...clicks];
  for (const {view, action} of calls) {
    if (open[0]?.view === view && open[0].action === action) open.shift();
    else found.push({rule: 'item-call-without-click', view, action});
  }
  return [...found, ...open.map(({view, action}) => ({rule: 'click-without-item-call', view, action}))];
}

export function auditItems(requests, clicks, {desk}) {
  const calls = requests
    .filter(({view, unsent, url}) => view !== undefined && !unsent && [desk + '/items', desk + '/item'].includes(url))
    .map(({view, url, body}) => ({view, action: url === desk + '/items' ? 'items' : JSON.parse(body).action}));
  return compareItemCalls(calls, clicks);
}

export function audit(recording, context) {
  return [...auditRequests(recording.requests, context), ...auditCache(recording.cache, context),
    ...auditStorage(recording.storage, context), ...auditScreens(recording.screens, context),
    ...auditItems(recording.requests, recording.clicks ?? [], context)];
}

/** A request is listed within milliseconds of its call. This is shorter than the fastest poll of the page, 500 ms. */
export const PAIRING_LIMIT = 250;

/**
 * Pair the calls of the page with the requests of the network list: same method, address and body, closest in time.
 *
 * While the drill opens a page, the old document can still issue a call that the browser drops. Only such a call may lack
 * a request: it belongs to a document older than the load, falls into the load and never got an answer.
 */
export function reconcile(calls, network, loads) {
  const key = entry => JSON.stringify([entry.method, entry.url, entry.body]);
  const waiting = Map.groupBy(calls, key);
  const extra = [];
  let gap = 0;
  for (const request of network.toSorted((one, other) => one.seen - other.seen)) {
    const same = waiting.get(key(request)) ?? [];
    const distance = call => Math.abs(call.at - request.seen);
    const closest = same.reduce((best, call) => best && distance(best) <= distance(call) ? best : call, undefined);
    if (!closest || distance(closest) > PAIRING_LIMIT) {
      extra.push(request);
      continue;
    }
    gap = Math.max(gap, distance(closest));
    same.splice(same.indexOf(closest), 1);
  }
  const during = call => loads.find(({from, to}) => call.document < from && call.at >= from && call.at <= to);
  const left = [...waiting.values()].flat();
  const dropped = call => call.outcome === undefined && during(call) !== undefined;
  return {missing: left.filter(call => !dropped(call)), replaced: left.filter(dropped).map(call => ({...call, load: during(call)})), extra, gap};
}
