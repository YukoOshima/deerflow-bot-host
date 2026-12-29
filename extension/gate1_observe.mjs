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
  const seen = new Set();
  const watch = () => {
    sinceSwitch();
    const root = surface();
    if (root) {
      const text = [...root.children].map(child => {
        const copy = child.cloneNode(true);
        copy.querySelectorAll('style').forEach(style => style.remove());
        return copy.textContent;
      }).concat([...root.querySelectorAll('textarea')].map(field => field.value)).join('\n');
      const key = JSON.stringify([view(), text]);
      if (!seen.has(key)) recording.screens.push({text, shadow: true});
      seen.add(key);
    }
    window.requestAnimationFrame(watch);
  };
  window.gate = {view};
  window.requestAnimationFrame(watch);
}
