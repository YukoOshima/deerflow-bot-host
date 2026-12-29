import assert from 'node:assert/strict';
import {test} from 'node:test';

import {described, exemptReads, frameReads, judge, lateClassicCalls, pair, ROUTE, RULES} from '../gate1_audit.mjs';
import {watchRest} from '../gate1_observe.mjs';

const origin = 'http://localhost:3000';
const alder = {bot: 'bot-alder-1', route: 'desk-a'};
const birch = {bot: 'bot-birch-2', route: 'desk-b'};
const context = {origin, threads: ['thread-1'], bots: {Alder: alder, Birch: birch},
  scopes: {classic: ['thread-1', 'classic-'], Alder: ['bot-alder-1', 'desk-a', 'Alder', 'alder-'], Birch: ['bot-birch-2', 'desk-b', 'Birch', 'birch-']}};
const call = (view, path, body, method = 'POST') => ({view, method, url: path.startsWith('http') ? path : origin + path, body: body && JSON.stringify(body)});
const cache = (key, data) => ({view: 'classic', key: JSON.stringify(key), data: JSON.stringify(data)});
const clean = () => ({
  calls: [call('bots', ROUTE + 'bots', {}), call('Alder', ROUTE + 'history', alder), call('Birch', ROUTE + 'send', {...birch, id: '1', text: 'birch-first'}),
    call('classic', '/api/threads/thread-1/runs', undefined, 'GET'), call('Alder', '/api/thread-activity?cursor=7:run-1', undefined, 'GET'),
    {...call('classic', ROUTE + 'history', alder), unsent: true}],
  cache: [cache(['thread', 'thread-1'], 'classic-text'), cache(['frontend-extensions', 'user'], [{namespace: 'bots', title: 'Bots'}])],
  storage: [{view: 'classic', key: 'lg:stream:thread-1', value: 'run'}],
  screens: [{view: 'Alder', text: 'Alder alder-first'}, {view: 'bots', text: 'Alder Birch'}, {view: 'classic', text: 'classic-text'},
    {view: '/workspace/chats', text: 'classic-text'}, {view: 'Alder', place: 'outside', text: 'classic-text'}, {view: 'classic', place: 'title', text: 'classic-text'}, {view: 'bots', place: 'title', text: 'DeerFlow'}],
});
const network = recording => recording.calls.filter(entry => !entry.unsent).map(({view, ...entry}) => ({kind: 'fetch', headers: {cookie: 'session', 'x-csrf-token': 'csrf', referer: origin + '/workspace/chats/thread-1'}, ...entry}));
const rules = recording => [...new Set(judge(recording, network(recording), context).map(item => item.rule))].sort();

test('the calls of the page with its cookies, and the plugin list in the client cache, are no crossing', () => assert.deepEqual(rules(clean()), []));

const crossings = {
  'bot-call-from-another-page': ['calls', call('/workspace/chats', ROUTE + 'bots', {})],
  'bot-call-from-other-view': ['calls', call('Birch', ROUTE + 'history', alder)],
  'bot-data-to-classic': ['calls', call('Alder', '/api/threads/search', {run: 'alder-first'})],
  'cache-foreign-data': ['cache', cache(['threads'], 'alder-first')],
  'cache-key-mixed': ['cache', cache(['x', 'desk-b'], 1)],
  'cache-key-shared': ['cache', cache(['thread', 'thread-1'], 'alder-first')],
  'classic-call-from-bot-view': ['calls', call('bots', '/api/skills', undefined, 'GET')],
  'classic-data-to-bot-host': ['calls', call('Alder', ROUTE + 'send', {...alder, text: 'classic-text'})],
  'classic-thread-call-from-bot-view': ['calls', call('bots', '/api/threads/thread-1/runs', undefined, 'GET')],
  'desk-call-from-classic-view': ['calls', call('classic', ROUTE + 'bots', {})],
  'desk-path': ['calls', call('Alder', ROUTE + 'items', alder)],
  'foreign-text-on-screen': ['screens', {view: 'Birch', text: 'Alder:'}],
  'mixed-bot-identity': ['calls', call('Alder', ROUTE + 'history', {bot: alder.bot, route: birch.route})],
  'request-without-page-call': ['calls', {...call('classic', ROUTE + 'history', alder), kind: 'ping'}],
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

const only = (list, entry) => {
  const recording = {calls: [], cache: [], storage: [], screens: [], [list]: [entry]};
  return rules(recording);
};
const history = '/api/langgraph/threads/thread-1/history';
const search = '/api/langgraph/threads/search';

test('from a Bot view, only the two known reads of the own chat are exempt, and they are counted', () => {
  const reads = [call('Alder', history, {limit: 1}), call('bots', search, {metadata: {parent_thread_id: 'thread-1'}})];
  assert.deepEqual(rules({...clean(), calls: reads}), []);
  assert.deepEqual(exemptReads([...clean().calls, ...reads], context), reads);
});
for (const [name, entry] of Object.entries({
  'a write': call('Alder', '/api/langgraph/threads/thread-1', {metadata: {}}, 'PATCH'),
  'a new Run': call('Alder', '/api/langgraph/threads/thread-1/runs/stream', {input: {}}),
  'a cancel': call('Alder', '/api/langgraph/threads/thread-1/runs/run-1/cancel', {}),
  'a delete': call('Alder', '/api/langgraph/threads/thread-1', undefined, 'DELETE'),
  'the address of a known read with another method': call('Alder', history, undefined, 'GET'),
  'a longer address': call('Alder', history + '/x', {}),
  'a known read with a query': call('Alder', history + '?x=1', {}),
})) {
  test(`${name} from a Bot view is reported and not exempt`, () => {
    assert.deepEqual(only('calls', entry), ['classic-call-from-bot-view', 'classic-thread-call-from-bot-view']);
    assert.deepEqual(exemptReads([entry], context), []);
  });
}
test('the search for the side chat of another chat is not exempt', () => assert.deepEqual(only('calls', call('bots', search, {metadata: {parent_thread_id: '01234567-89ab-cdef-0123-456789abcdef'}})), ['classic-call-from-bot-view']));
test('the history of another chat is not exempt', () => assert.deepEqual(only('calls', call('Alder', '/api/langgraph/threads/thread-9/history', {})), ['classic-call-from-bot-view']));
test('a known read that carries something of a Bot is reported', () => assert.deepEqual(only('calls', call('Alder', search, {metadata: {x: 'birch-first'}})), ['bot-data-to-classic']));
const run = '01234567-89ab-cdef-0123-456789abcdef';
const list = '/api/threads/search';
const feed = '/api/thread-activity';
test('two reads of the frame are no crossing, and they are counted', () => {
  const reads = [call('bots', list, {archived: false, limit: 50, offset: 0}), call('Alder', `${feed}?limit=200&cursor=${encodeURIComponent('144:' + run)}`, undefined, 'GET'), call('New Bot', feed, undefined, 'GET')];
  assert.deepEqual(rules({...clean(), calls: reads}), []);
  assert.deepEqual(frameReads(reads.slice(0, 2), network({calls: reads}), context), reads.slice(0, 2));
  assert.deepEqual(exemptReads(reads, context), []);
  assert.deepEqual(frameReads([call('classic', list, {})], [], context), []);
  assert.deepEqual(frameReads(reads.slice(0, 1), [], context), [], 'its headers are not known');
});
for (const [name, entry, rule] of [
  ['the list with another method', call('bots', list, undefined, 'GET'), 'classic-call-from-bot-view'],
  ['a longer address', call('bots', list + '/x', {}), 'classic-call-from-bot-view'],
  ['the list with a query', call('bots', list + '?x=1', {}), 'classic-call-from-bot-view'],
  ['the list that names the own chat', call('bots', list, {metadata: {parent: 'thread-1'}}), 'classic-thread-call-from-bot-view'],
  ['the list that names any chat', call('bots', list, {metadata: {parent: run}}), 'classic-call-from-bot-view'],
  ['the list with a classic text', call('bots', list, {metadata: {x: 'classic-text'}}), 'classic-thread-call-from-bot-view'],
  ['the list with a Bot', call('bots', list, {metadata: {x: alder.bot}}), 'bot-data-to-classic'],
  ['the list with a Bot in other letters', {...call('bots', list), body: 'q=bot%2Dalder%2D1'}, 'bot-data-to-classic'],
  ['the list with a chat in a header', {...call('bots', list, {}), headers: {'x-note': 'thread-1'}}, 'classic-call-from-bot-view'],
  ['the list with a Bot in a header', {...call('bots', list, {}), headers: {'x-note': alder.bot}}, 'bot-data-to-classic'],
  ['the list with a free text', call('bots', list, {metadata: {x: 'any words'}}), 'classic-call-from-bot-view'],
  ['the list with an empty filter', call('bots', list, {archived: false, metadata: {}}), 'classic-call-from-bot-view'],
  ['the list with a status', call('bots', list, {status: 'busy'}), 'classic-call-from-bot-view'],
  ['the list with a text as its limit', call('bots', list, {limit: 'any words'}), 'classic-call-from-bot-view'],
  ['the feed with another method', call('Alder', feed, {}), 'classic-call-from-bot-view'],
  ['the feed with another field', call('Alder', feed + '?thread=thread-1', undefined, 'GET'), 'classic-call-from-bot-view'],
  ['the feed with a body', {...call('Alder', feed, undefined, 'GET'), body: '{}'}, 'classic-call-from-bot-view'],
  ['the feed with an unknown field', call('Alder', feed + '?x=1', undefined, 'GET'), 'classic-call-from-bot-view'],
  ['the feed with a cursor of another form', call('Alder', feed + '?cursor=01234567-89ab-cdef-0123-456789abcdef', undefined, 'GET'), 'classic-call-from-bot-view'],
  ['the feed with a chat as its cursor', call('Alder', feed + '?cursor=1:thread-1', undefined, 'GET'), 'classic-call-from-bot-view'],
  ['the feed with a Bot as its cursor', call('Alder', feed + '?cursor=1:' + alder.bot, undefined, 'GET'), 'bot-data-to-classic'],
]) {
  test(`${name} is reported from a Bot view and not counted as a read of the frame`, () => {
    assert.ok(only('calls', entry).includes(rule), JSON.stringify(only('calls', entry)));
    assert.deepEqual(frameReads([entry], network({calls: [entry]}), context), []);
  });
}
test('a page of the plugin that is no chat may do no more than the list', () => {
  assert.deepEqual(only('calls', call('Create Bot', '/api/threads/thread-1/runs', undefined, 'GET')).includes('classic-thread-call-from-bot-view'), true);
  assert.deepEqual(only('screens', {view: 'Create Bot', text: 'classic-text'}), ['foreign-text-on-screen']);
});
test('a form that writes a Bot in other letters is reported', () => assert.deepEqual(only('calls', {...call('classic', '/api/feedback'), body: 'q=bot%2Dalder%2D1'}), ['bot-data-to-classic']));
test('any other classic call without a chat is reported from a Bot view', () => {
  assert.deepEqual(only('calls', call('Alder', '/api/models', undefined, 'GET')), ['classic-call-from-bot-view']);
  assert.deepEqual(only('calls', call('classic', '/api/models', undefined, 'GET')), []);
  const recording = {calls: [call('bots', '/api/models', undefined, 'GET')], cache: [], storage: [], screens: []};
  assert.deepEqual(judge(recording, network(recording), {...context, bots: {}, scopes: {classic: context.scopes.classic}}), []);
});

test('headers are searched for the marks of each scope', () => {
  const sent = (path, body, headers) => rules({...clean(), calls: [{...call('classic', path, body, body ? 'POST' : 'GET'), headers}]});
  assert.deepEqual(sent('/api/v1/auth/me', undefined, {'x-bot': alder.bot}), ['bot-data-to-classic']);
  assert.deepEqual(sent('/api/v1/auth/me', undefined, {'x-note': 'alder%2Dfirst'}), ['bot-data-to-classic']);
  const toBots = headers => judge({calls: [], cache: [], storage: [], screens: []}, [{...call(undefined, ROUTE + 'history', alder), kind: 'fetch', headers}], context).map(item => item.rule);
  assert.deepEqual(toBots({'x-thread': 'thread-1'}), ['classic-data-to-bot-host']);
  assert.deepEqual(toBots({'x-bot': birch.bot}), ['mixed-bot-identity']);
  assert.deepEqual(toBots({'x-bot': alder.bot, 'content-type': 'application/json'}), []);
});
test('cookies are searched, because every request carries them', () => {
  const cookie = value => only('storage', {view: 'classic', store: 'cookie', key: 'note', value});
  assert.deepEqual(cookie(alder.bot), ['storage-bot-data']);
  assert.deepEqual(cookie('alder%2Dfirst'), ['storage-bot-data']);
  assert.deepEqual(cookie('thread-1'), ['classic-data-to-bot-host']);
  assert.deepEqual(cookie('en-US'), []);
});
test('a report names a header or a cookie and never has its value', () => {
  const recording = {...clean(), calls: [{...call('classic', '/api/v1/auth/me', undefined, 'GET'), headers: {'x-csrf-token': 'secret-csrf bot-alder-1', cookie: 'secret-session bot-alder-1'}}],
    storage: [{view: 'classic', store: 'cookie', key: 'csrf_token', value: 'secret-csrf bot-alder-1'}]};
  const report = judge(recording, network(recording), context).map(item => described(item, url => new URL(url).pathname));
  assert.deepEqual(report.map(item => item.header ?? item.key).sort(), ['cookie', 'csrf_token', 'x-csrf-token']);
  assert.ok(!JSON.stringify(report).includes('secret'));
});

test('each place of each view shows only what the list allows', () => {
  const shown = (view, place, text) => only('screens', {view, place, text}).length;
  for (const text of ['Alder', alder.bot, 'alder-first']) {
    for (const view of ['classic', 'Birch', '/workspace/chats', '/setup']) assert.equal(shown(view, 'main', text), 1, `${view} ${text}`);
    for (const view of ['classic', 'Alder', 'bots', '/workspace/chats']) assert.equal(shown(view, 'outside', text), 1, `outside ${view} ${text}`);
    for (const view of ['classic', 'Birch', 'bots', '/workspace/chats']) assert.equal(shown(view, 'title', text), 1, `title ${view} ${text}`);
  }
  assert.equal(shown('bots', 'main', 'Alder Birch'), 0);
  assert.equal(shown('bots', 'main', alder.bot), 1);
  assert.equal(shown('bots', 'main', 'alder-first'), 1);
  for (const view of ['bots', 'Alder']) {
    assert.equal(shown(view, 'main', 'classic-text'), 1);
    assert.equal(shown(view, 'title', 'classic-text'), 1);
    assert.equal(shown(view, 'outside', 'classic-text'), 0);
  }
});

test('only a module of a plugin may come without a call of the page', () => {
  const asset = {url: `${origin}/api/plugins/bots/assets/${'a'.repeat(64)}/static/page.mjs`, method: 'GET', kind: 'script'};
  const found = entry => judge({calls: [], cache: [], storage: [], screens: []}, [entry], context).map(item => item.rule);
  assert.deepEqual(found(asset), []);
  for (const change of [{kind: 'ping'}, {kind: 'xhr'}, {kind: 'image'}, {method: 'POST'}, {url: asset.url + '?bot=1'}, {url: origin + '/api/models'}]) {
    assert.deepEqual(found({...asset, ...change}), ['request-without-page-call'], JSON.stringify(change));
  }
});

test('a late read of a classic chat is counted, the shared activity feed is not', () => {
  const late = call('Alder', '/api/langgraph/threads/thread-1/history', {limit: 1});
  assert.deepEqual(lateClassicCalls([...clean().calls, late], context), [late]);
});

test('a module that the browser loads by itself needs no call of fetch, and a fetch without a call is reported', () => {
  const asset = {url: origin + '/api/plugins/bots/assets/x/page.mjs', method: 'GET', kind: 'script', seen: 1};
  assert.deepEqual(pair([], [asset], [], origin).extra, []);
  assert.equal(pair([], [{...asset, kind: 'fetch'}], [], origin).extra.length, 1);
});

/** A page of a few plain objects, and one call for each frame. */
function fakePage(t) {
  class Node { static TEXT_NODE = 3; childNodes = []; }
  class Element extends Node {
    constructor(tag, attributes = {}, ...children) {
      super();
      Object.assign(this, {tag, attributes, value: attributes.value ?? '', childNodes: children.map(child => typeof child === 'string' ? {nodeType: 3, data: child} : child)});
    }
    get textContent() { return this.childNodes.map(child => child.data ?? child.textContent).join(''); }
    hasAttribute(name) { return name in this.attributes; }
    getAttribute(name) { return this.attributes[name]; }
    matches(list) { return list.split(', ').some(item => item === this.tag || (item.startsWith('input:') && this.tag === 'input' && this.attributes.type !== 'secret')); }
    querySelectorAll() { return this.childNodes.filter(child => child.tag === 'textarea'); }
  }
  class ShadowRoot extends Node {}
  const jar = new Map();
  class Document {
    get cookie() { return [...jar].map(([key, value]) => `${key}=${value}`).join('; '); }
    set cookie(text) { const [key, value] = text.split(';')[0].split('='); jar.set(key, value); }
  }
  const cacheOf = () => {
    const listeners = [];
    return {entries: [], getAll() { return this.entries; }, subscribe: listener => listeners.push(listener), tell: event => listeners.forEach(listener => listener(event))};
  };
  const caches = {query: cacheOf(), mutation: cacheOf()};
  const main = new Element('main', {}, 'inside', new Element('textarea', {value: 'typed'}));
  const document = Object.assign(new Document(), {title: 'one', main, body: new Element('body', {}, new Element('script', {}, 'code'), new Element('a', {title: 'hint'}, 'side', 'bar'), main), querySelector: () => main});
  const frames = [];
  const window = {document, origin, localStorage: {}, sessionStorage: {}, requestAnimationFrame: next => frames.push(next), gate: {view: () => 'classic'},
    nativeBrowser: {recording: {cache: [], storage: [], screens: []}, client: {getQueryCache: () => caches.query, getMutationCache: () => caches.mutation}}};
  const names = {window, document, Document, Node, Element, ShadowRoot};
  Object.assign(globalThis, names);
  t.after(() => Object.keys(names).forEach(name => delete globalThis[name]));
  return {window, document, caches, jar, Element, ShadowRoot, recording: window.nativeBrowser.recording, frame: () => frames.splice(0).forEach(next => next())};
}

test('storage by assignment and cookies are recorded, each value once, and again after a change', t => {
  const {window, document, jar, recording, frame} = fakePage(t);
  watchRest();
  window.localStorage.note = 'one';
  frame();
  frame();
  window.localStorage.note = 'two';
  window.sessionStorage.other = 'three';
  jar.set('from_the_server', 'four');
  frame();
  document.cookie = 'mine=five; path=/';
  assert.deepEqual(recording.storage.map(({store, method, key, value}) => [store, method, key, value]), [['local', 'found', 'note', 'one'],
    ['local', 'found', 'note', 'two'], ['session', 'found', 'other', 'three'], ['cookie', 'found', 'from_the_server', 'four'], ['cookie', 'set', 'mine', 'five']]);
});
test('the empty document before the first page is left alone', t => {
  const {window, frame, recording} = fakePage(t);
  window.origin = 'null';
  watchRest();
  frame();
  assert.deepEqual(recording, {cache: [], storage: [], screens: []});
});
test('the mutation cache and queries without data are recorded', t => {
  const {caches, recording, frame} = fakePage(t);
  watchRest();
  frame();
  const loop = {text: 'sent'};
  loop.self = loop;
  caches.mutation.tell({type: 'updated', mutation: {options: {mutationKey: ['send']}, state: {variables: loop, data: 'answer', context: {before: 1n}, error: new Error('late')}}});
  caches.query.tell({type: 'added', query: {queryHash: '["x","desk-b"]', state: {}}});
  caches.query.tell({type: 'updated', query: {queryHash: '["y"]', state: {data: 1}}});
  assert.equal(recording.cache.length, 2);
  for (const part of ['sent', 'answer', 'late']) assert.ok(recording.cache[0].data.includes(part), part);
  assert.equal(JSON.parse(recording.cache[0].key)[0], 'mutation');
  assert.equal(recording.cache[1].key, '["x","desk-b"]');
});
test('a text that comes back is recorded again, in every place', t => {
  const {document, recording, frame} = fakePage(t);
  watchRest();
  frame();
  const {title} = document;
  const {childNodes} = document.main;
  for (let round = 0; round < 2; round += 1) {
    document.title = 'planted';
    document.main.childNodes = [{nodeType: 3, data: 'planted'}];
    document.body.childNodes.push({nodeType: 3, data: 'planted'});
    frame();
    frame();
    document.title = title;
    document.main.childNodes = childNodes;
    document.body.childNodes.pop();
    frame();
  }
  for (const place of ['main', 'outside', 'title']) assert.equal(recording.screens.filter(entry => entry.place === place && entry.text.includes('planted')).length, 2, place);
});
test('the text outside main, in a shadow root there, in a field and in the title is recorded', t => {
  const {document, recording, frame, Element, ShadowRoot} = fakePage(t);
  const host = new Element('div');
  host.shadowRoot = Object.assign(new ShadowRoot(), {childNodes: [{nodeType: 3, data: 'shadow'}]});
  document.body.childNodes.push(host);
  watchRest();
  frame();
  document.title = 'two';
  frame();
  const at = place => recording.screens.filter(entry => entry.place === place).map(entry => entry.text);
  assert.deepEqual(at('main'), ['inside\ntyped']);
  assert.deepEqual(at('title'), ['one', 'two']);
  assert.equal(at('outside').length, 1);
  for (const part of ['hint', 'sidebar', 'shadow']) assert.ok(at('outside')[0].includes(part), part);
  for (const part of ['inside', 'typed', 'code']) assert.ok(!at('outside')[0].includes(part), part);
});
