/**
 * Runs in the page right after `observe` of native_browser_observe.mjs. That observer takes the view from the address and
 * reads only the light DOM. The Bots page has one address and lives in a shadow root, so this part corrects the view of
 * every record at the moment it is made, and records the visible text of the shadow root too.
 *
 * The view is what the page shows: the name in the heading of the open chat, `bots` for the list, or `classic`. The
 * address decides only when neither the Bots page nor a classic chat is on screen: with Back and Forward it changes first.
 */
export function watchBots(home) {
  const surface = () => [...document.querySelectorAll('main section > div')].find(element => element.shadowRoot && element.checkVisibility())?.shadowRoot;
  const view = () => {
    const root = surface();
    if (root) return root.querySelector('h2')?.textContent ?? 'bots';
    const {pathname} = window.location;
    if (pathname === home) return document.querySelector('main textarea') ? 'classic' : 'bots';
    return pathname.startsWith('/workspace/chats/') ? 'classic' : pathname;
  };
  let entered = {view: undefined, at: 0};
  const sinceSwitch = () => {
    const current = view();
    if (current !== entered.view) entered = {view: current, at: performance.now()};
    return Math.round(performance.now() - entered.at);
  };
  const {recording} = window.nativeBrowser;
  for (const list of [recording.cache, recording.storage, recording.screens]) {
    list.push = entry => Array.prototype.push.call(list, {...entry, view: view()});
  }
  window.nativeBrowserCall = entry => window.gateCall({...entry, view: view(), address: window.location.pathname, since_switch: sinceSwitch()});
  let last;
  const watch = () => {
    sinceSwitch();
    const root = surface();
    if (root) {
      const text = [...root.children].map(child => {
        const copy = child.cloneNode(true);
        copy.querySelectorAll('style').forEach(style => style.remove());
        return copy.textContent;
      }).concat([...root.querySelectorAll('textarea, input')].map(field => field.value)).join('\n');
      const key = JSON.stringify([view(), text]);
      if (key !== last) recording.screens.push({text, shadow: true});
      last = key;
    } else {
      last = undefined;
    }
    window.requestAnimationFrame(watch);
  };
  window.gate = {view};
  window.requestAnimationFrame(watch);
}

/**
 * Runs after `watchBots` and records what the other two do not see: storage that is written by assignment, cookies, the
 * mutation cache, queries without data, and the text outside <main>, in its fields and in the title. Once per frame it
 * compares with the frame before.
 */
export function watchRest() {
  if (window.origin === 'null') return; // the empty document before the first page has no storage
  const {recording} = window.nativeBrowser;
  const {view} = window.gate;
  const seen = new Set();
  const once = (list, entry) => {
    const key = JSON.stringify([list, view(), entry]);
    if (!seen.has(key)) recording[list].push(entry);
    seen.add(key);
  };

  const cookie = Object.getOwnPropertyDescriptor(Document.prototype, 'cookie');
  const pairOf = text => [text.split('=', 1)[0].trim(), text.slice(text.indexOf('=') + 1).trim()];
  Object.defineProperty(document, 'cookie', {configurable: true, get: () => cookie.get.call(document), set(text) {
    const [key, value] = pairOf(text.split(';', 1)[0]);
    recording.storage.push({store: 'cookie', method: 'set', key, value});
    cookie.set.call(document, text);
  }});
  const stores = {
    local: () => Object.entries(window.localStorage), session: () => Object.entries(window.sessionStorage),
    cookie: () => document.cookie.split('; ').filter(Boolean).map(pairOf),
  };
  const kept = {local: new Map(), session: new Map(), cookie: new Map()};
  const compareStores = () => {
    for (const [store, read] of Object.entries(stores)) {
      const now = new Map(read());
      for (const [key, value] of now) if (kept[store].get(key) !== value) recording.storage.push({store, method: 'found', key, value});
      kept[store] = now;
    }
  };

  const written = value => {
    const parents = [];
    return JSON.stringify(value, function(key, item) {
      if (typeof item === 'bigint' || item instanceof Error) return String(item);
      if (!item || typeof item !== 'object') return item;
      while (parents.length && parents.at(-1) !== this) parents.pop();
      if (parents.includes(item)) return 'again';
      parents.push(item);
      return item;
    });
  };
  const rememberQuery = ({queryHash, state}) => {
    if (state.data === undefined) once('cache', {key: queryHash, data: written({error: state.error ?? null}), state: 'query'});
  };
  const rememberMutation = ({options, state}) => once('cache', {key: JSON.stringify(['mutation', written(options.mutationKey ?? null)]),
    data: written([state.variables, state.data, state.context, state.error, options.meta]), state: 'mutation'});
  let client;
  const watchClient = () => {
    if (client === window.nativeBrowser.client) return;
    client = window.nativeBrowser.client;
    for (const [cache, name, remember] of [[client.getQueryCache(), 'query', rememberQuery], [client.getMutationCache(), 'mutation', rememberMutation]]) {
      cache.getAll().forEach(remember);
      cache.subscribe(event => { if (event[name]) remember(event[name]); });
    }
  };

  const fieldsOf = root => [...root.querySelectorAll('textarea, input:not([type=password])')].map(field => field.value).join('\n');
  const textOf = (node, skipped) => {
    if (node.nodeType === Node.TEXT_NODE) return node.data;
    if (node === skipped || !(node instanceof Element || node instanceof ShadowRoot) || (node instanceof Element && node.matches('script, style, template, noscript'))) return '';
    const names = node instanceof Element ? ['aria-label', 'title', 'alt', 'placeholder'].filter(name => node.hasAttribute(name)).map(name => `\n${node.getAttribute(name)}\n`) : [];
    const field = node instanceof Element && node.matches('textarea, input:not([type=password])') ? `\n${node.value}\n` : '';
    return names.join('') + field + (node.shadowRoot ? textOf(node.shadowRoot, skipped) : '') + [...node.childNodes].map(child => textOf(child, skipped)).join('');
  };
  // Each change is recorded, also back to a text that was there before.
  const shown = {};
  const screen = (place, text) => {
    const key = JSON.stringify([view(), text]);
    if (shown[place] !== key) recording.screens.push({place, text});
    shown[place] = key;
  };
  const watch = () => {
    compareStores();
    watchClient();
    const main = document.querySelector('main');
    if (main) screen('main', `${main.textContent}\n${fieldsOf(main)}`);
    if (document.body) screen('outside', textOf(document.body, main));
    screen('title', document.title);
    window.requestAnimationFrame(watch);
  };
  window.requestAnimationFrame(watch);
}
