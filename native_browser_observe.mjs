/** Observers for the page under test. They record and pass every call through unchanged. */
export function observe() {
  const recording = {cache: [], storage: [], screens: []};
  const once = new Set();
  const view = () => {
    const {pathname, search} = window.location;
    if (pathname === '/workspace/bots') return new URLSearchParams(search).get('bot') ?? 'bots';
    return pathname.startsWith('/workspace/chats/') ? 'classic' : pathname;
  };
  let entered = {view: undefined, at: 0};
  const sinceSwitch = () => {
    const current = view();
    if (current !== entered.view) entered = {view: current, at: performance.now()};
    return Math.round(performance.now() - entered.at);
  };
  const keep = (list, entry) => {
    const text = JSON.stringify(entry);
    if (once.has(text)) return;
    once.add(text);
    list.push(entry);
  };
  const nativeFetch = window.fetch;
  window.fetch = function(input, init) {
    const url = new URL(typeof input === 'string' || input instanceof URL ? input : input.url, window.location.href).href;
    const body = typeof init?.body === 'string' ? init.body : undefined;
    window.nativeBrowserCall({view: view(), url, method: init?.method ?? input.method ?? 'GET', body, since_switch: sinceSwitch(),
      unsent: (init?.signal ?? input.signal)?.aborted === true});
    return nativeFetch.apply(this, arguments);
  };
  for (const method of ['setItem', 'removeItem', 'clear']) {
    const original = Storage.prototype[method];
    Storage.prototype[method] = function(key, value) {
      recording.storage.push({view: view(), store: this === window.localStorage ? 'local' : 'session', method, key, value});
      return original.apply(this, arguments);
    };
  }
  const findClient = () => {
    const property = Object.keys(document).find(name => name.startsWith('__reactContainer$'));
    const pending = property ? [document[property]] : [];
    while (pending.length) {
      const fiber = pending.pop();
      const client = fiber.memoizedProps?.client;
      if (typeof client?.getQueryCache === 'function') return client;
      if (fiber.sibling) pending.push(fiber.sibling);
      if (fiber.child) pending.push(fiber.child);
    }
  };
  const remember = query => {
    if (query.state.data === undefined) return;
    keep(recording.cache, {view: view(), key: query.queryHash, data: JSON.stringify(query.state.data)});
  };
  const watch = () => {
    sinceSwitch();
    const client = findClient();
    if (client && client !== window.nativeBrowser.client) {
      window.nativeBrowser.client = client;
      client.getQueryCache().getAll().forEach(remember);
      client.getQueryCache().subscribe(event => {
        if (event.type === 'added' || event.type === 'updated') remember(event.query);
      });
    }
    const main = document.querySelector('main');
    if (main) keep(recording.screens, {view: view(), text: main.textContent});
    window.requestAnimationFrame(watch);
  };
  window.nativeBrowser = {recording, client: undefined};
  window.requestAnimationFrame(watch);
}
