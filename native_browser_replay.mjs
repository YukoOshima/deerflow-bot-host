// Run the audit and the matching rule again on saved recordings: node native_browser_replay.mjs browser-recording.json …
import {readFileSync} from 'node:fs';
import {audit, reconcile} from './native_browser_audit.mjs';
for (const file of process.argv.slice(2)) {
  const {recording, network, replacements, scopes, bots, origin, desk} = JSON.parse(readFileSync(file));
  const names = Object.fromEntries(Object.entries(bots).map(([name, {bot}]) => [bot, name]));
  const named = list => list.map(entry => ({...entry, view: names[entry.view] ?? entry.view}));
  const found = audit({requests: [...network, ...named(recording.calls)], cache: named(recording.cache), storage: named(recording.storage),
    screens: named(recording.screens), clicks: recording.clicks}, {scopes, bots: Object.keys(bots), identities: bots, origin, desk: desk ?? 'http://disabled.invalid'});
  const known = entry => entry.url.startsWith(origin + '/api/') || (desk && entry.url.startsWith(desk + '/'));
  const {missing, replaced, extra, gap} = reconcile(recording.calls.filter(entry => !entry.unsent && known(entry)), network.filter(known), replacements);
  console.log(file.split('/').at(-1), Object.entries(Object.groupBy(found, item => item.rule)).map(([rule, list]) => `${rule} ${list.length}`).join(', ') || 'no violation',
    `| calls ${recording.calls.length} cache ${recording.cache.length} | missing ${missing.length} replaced ${replaced.length} extra ${extra.length} gap ${Math.round(gap)}`);
}
