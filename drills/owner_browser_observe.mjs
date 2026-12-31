/** Observers for the page under test. They only read the page, and report each change of the visible text at once. */
export function observe() {
  let dirty = true;
  let last;
  const typed = () => [...document.querySelectorAll('textarea, input:not([type=password]):not([type=email])')].map(field => field.value).join('\n');
  const report = text => {
    if (text === last) return;
    last = text;
    window.ownerBrowserFrame({at: Date.now(), text});
  };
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
  let values = '';
  let visible = '';
  const watch = () => {
    if (document.body) {
      const current = typed();
      if (dirty || current !== values) {
        if (dirty) visible = document.body.innerText;
        dirty = false;
        values = current;
        report(visible + '\n' + values);
      }
    }
    window.requestAnimationFrame(watch);
  };
  window.ownerBrowser = {
    document: crypto.randomUUID(),
    client: findClient,
    residue() {
      const copy = document.body.cloneNode(true);
      copy.querySelectorAll('script, style, template').forEach(node => node.remove());
      const cache = findClient()?.getQueryCache().getAll().map(query => [query.queryKey, query.state.data]) ?? [];
      return {text: copy.textContent + '\n' + typed(), cache: JSON.stringify(cache), queries: cache.length,
        storage: JSON.stringify([{...window.localStorage}, {...window.sessionStorage}])};
    },
  };
  report('');
  new MutationObserver(() => { dirty = true; }).observe(document, {subtree: true, childList: true, characterData: true, attributes: true});
  window.requestAnimationFrame(watch);
}
