import assert from 'node:assert/strict';
import {test} from 'node:test';

import {judge, lateClassicCalls, pair, ROUTE, RULES} from '../gate1_audit.mjs';

const origin = 'http://localhost:3000';
const alder = {bot: 'bot-alder-1', route: 'desk-a'};
const birch = {bot: 'bot-birch-2', route: 'desk-b'};
const context = {origin, bots: {Alder: alder, Birch: birch},
  scopes: {classic: ['thread-1', 'classic-'], Alder: ['bot-alder-1', 'desk-a', 'Alder', 'alder-'], Birch: ['bot-birch-2', 'desk-b', 'Birch', 'birch-']}};
const call = (view, path, body, method = 'POST') => ({view, method, url: path.startsWith('http') ? path : origin + path, body: body && JSON.stringify(body)});
const cache = (key, data) => ({view: 'classic', key: JSON.stringify(key), data: JSON.stringify(data)});
const clean = () => ({
  calls: [call('bots', ROUTE + 'bots', {}), call('Alder', ROUTE + 'history', alder), call('Birch', ROUTE + 'send', {...birch, id: '1', text: 'birch-first'}),
    call('classic', '/api/threads/thread-1/runs', undefined, 'GET'), call('Alder', '/api/thread-activity?cursor=thread-1', undefined, 'GET'),
    {...call('classic', ROUTE + 'history', alder), unsent: true}],
  cache: [cache(['thread', 'thread-1'], 'classic-text'), cache(['frontend-extensions', 'user'], [{namespace: 'bots', title: 'Bots'}])],
  storage: [{view: 'classic', key: 'lg:stream:thread-1', value: 'run'}],
  screens: [{view: 'Alder', text: 'Alder alder-first'}, {view: 'bots', text: 'Alder Birch'}, {view: 'classic', text: 'classic-text'}],
});
const network = recording => recording.calls.filter(entry => !entry.unsent).map(({view, ...entry}) => ({...entry, headers: {cookie: 'session'}}));
const rules = recording => [...new Set(judge(recording, network(recording), context).map(item => item.rule))].sort();

test('the calls of the page with its cookies, and the plugin list in the client cache, are no crossing', () => assert.deepEqual(rules(clean()), []));

const crossings = {
  'bot-call-from-another-page': ['calls', call('/workspace/chats', ROUTE + 'bots', {})],
  'bot-call-from-other-view': ['calls', call('Birch', ROUTE + 'history', alder)],
  'bot-data-to-classic': ['calls', call('Alder', '/api/threads/search', {run: 'alder-first'})],
  'cache-foreign-data': ['cache', cache(['threads'], 'alder-first')],
  'cache-key-mixed': ['cache', cache(['x', 'desk-b'], 1)],
  'cache-key-shared': ['cache', cache(['thread', 'thread-1'], 'alder-first')],
  'classic-data-to-bot-host': ['calls', call('Alder', ROUTE + 'send', {...alder, text: 'classic-text'})],
  'classic-thread-call-from-bot-view': ['calls', call('bots', '/api/threads/thread-1/runs', undefined, 'GET')],
  'desk-call-from-classic-view': ['calls', call('classic', ROUTE + 'bots', {})],
  'desk-path': ['calls', call('Alder', ROUTE + 'items', alder)],
  'foreign-text-on-screen': ['screens', {view: 'Birch', text: 'Alder:'}],
  'mixed-bot-identity': ['calls', call('Alder', ROUTE + 'history', {bot: alder.bot, route: birch.route})],
  'storage-bot-data': ['storage', {view: 'classic', key: 'draft', value: 'birch-first'}],
  'third-origin': ['calls', call('Alder', 'http://third.invalid/')],
  'unattributed-bot-call': ['calls', call('Alder', ROUTE + 'history', {bot: 'x', route: 'y'})],
};
test('there is a crossing here for each rule', () => assert.deepEqual(Object.keys(crossings).sort(), [...RULES].sort()));
for (const [rule, [list, entry]] of Object.entries(crossings)) {
  test(`${rule} is reported`, () => {
    const recording = clean();
    recording[list].push(entry);
    assert.ok(rules(recording).includes(rule), JSON.stringify(rules(recording)));
  });
}

test('a late read of a classic chat is counted, the shared activity feed is not', () => {
  const late = call('Alder', '/api/langgraph/threads/thread-1/history', {limit: 1});
  assert.deepEqual(lateClassicCalls([...clean().calls, late], context), [late]);
});

test('a module that the browser loads by itself needs no call of fetch, and a fetch without a call is reported', () => {
  const asset = {url: origin + '/api/plugins/bots/assets/x/page.mjs', method: 'GET', kind: 'script', seen: 1};
  assert.deepEqual(pair([], [asset], [], origin).extra, []);
  assert.equal(pair([], [{...asset, kind: 'fetch'}], [], origin).extra.length, 1);
});
