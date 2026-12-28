import assert from 'node:assert/strict';
import test from 'node:test';

import {audit, compareItemCalls} from './native_browser_audit.mjs';

const context = {
  origin: 'http://localhost:3000',
  desk: 'http://127.0.0.1:8787',
  bots: ['Alder', 'Birch'],
  scopes: {classic: ['thread-1', 'classic-text'], Alder: ['bot-aa', 'desk-aa', 'alder-text'], Birch: ['bot-bb', 'desk-bb', 'birch-text']},
};
const history = (bot, route) => JSON.stringify(['bot-history', context.desk, bot, route]);
const clean = () => ({
  requests: [
    {view: 'classic', method: 'POST', url: context.origin + '/api/langgraph/threads/thread-1/runs/stream', body: 'classic-text'},
    {view: 'Alder', method: 'GET', url: context.origin + '/api/models'},
    {view: 'bots', method: 'POST', url: context.desk + '/bots', body: '{}'},
    {view: 'Alder', method: 'POST', url: context.desk + '/history', body: '{"bot":"bot-aa","route":"desk-aa"}'},
  ],
  cache: [
    {key: JSON.stringify(['bots', context.desk]), data: 'bot-aa bot-bb'},
    {key: history('bot-aa', 'desk-aa'), data: 'alder-text'},
    {key: history('bot-bb', 'desk-bb'), data: 'birch-text'},
    {key: '["threads","search"]', data: 'thread-1'},
  ],
  storage: [{method: 'setItem', key: 'lg:stream:thread-1', value: 'run'}],
  screens: [{view: 'Alder', text: 'alder-text'}, {view: 'classic', text: 'classic-text'}, {view: 'bots', text: 'bot-aa bot-bb'}],
});
const rules = recording => audit(recording, context).map(item => item.rule).sort();

test('separate scopes pass', () => assert.deepEqual(rules(clean()), []));

const crossings = {
  'a Bot call from the view of the other Bot': ['bot-call-from-other-view', 'requests',
    {view: 'Birch', method: 'POST', url: context.desk + '/history', body: '{"bot":"bot-aa","route":"desk-aa"}'}],
  'a Bot id with the route of the other Bot': ['mixed-bot-identity', 'requests',
    {view: 'Alder', method: 'POST', url: context.desk + '/history', body: '{"bot":"bot-aa","route":"desk-bb"}'}],
  'a Bot Thread on the Classic Gateway': ['bot-data-to-classic', 'requests',
    {view: 'classic', method: 'GET', url: context.origin + '/api/threads/bot-bot-aa/state'}],
  'a Classic Thread call from a Bot view': ['classic-thread-call-from-bot-view', 'requests',
    {view: 'Alder', method: 'GET', url: context.origin + '/api/threads/thread-1/runs'}],
  'a desk call from Classic': ['desk-call-from-classic-view', 'requests',
    {view: 'classic', method: 'POST', url: context.desk + '/bots', body: '{}'}],
  'a cookie for the desk': ['credentials-to-bot-host', 'requests',
    {view: 'bots', method: 'POST', url: context.desk + '/bots', body: '{}', headers: {cookie: 'session'}}],
  'another origin': ['third-origin', 'requests', {view: 'classic', method: 'GET', url: 'https://example.com/'}],
  'data of the other Bot under a scoped key': ['cache-foreign-data', 'cache',
    {key: history('bot-aa', 'desk-aa'), data: 'birch-text'}],
  'Bot data under a Classic key': ['cache-foreign-data', 'cache', {key: '["threads","search"]', data: 'birch-text'}],
  'a Bot stream pointer': ['storage-bot-data', 'storage', {method: 'setItem', key: 'lg:stream:bot-bot-aa', value: 'run'}],
  'text of the other Bot on screen': ['foreign-text-on-screen', 'screens', {view: 'Alder', text: 'birch-text'}],
};
for (const [name, [rule, list, entry]] of Object.entries(crossings)) {
  test(name, () => {
    const recording = clean();
    recording[list].push(entry);
    assert.ok(rules(recording).includes(rule), JSON.stringify(rules(recording)));
  });
}

test('a call whose signal was already aborted never left the browser', () => {
  const recording = clean();
  const url = context.origin + '/api/threads/thread-1/state';
  recording.requests.push({view: 'Alder', method: 'GET', url, unsent: true});
  assert.deepEqual(rules(recording), []);
});

test('only the sidebar activity feed may name a Classic Thread from a Bot view', () => {
  const feed = context.origin + '/api/thread-activity?limit=200&cursor=66%3Athread-1';
  const allowed = clean();
  allowed.requests.push({view: 'Alder', method: 'GET', url: feed});
  assert.deepEqual(rules(allowed), []);
  for (const [method, url] of [['POST', feed], ['GET', context.origin + '/api/thread-activity/thread-1'], ['GET', feed + 'bot-aa']]) {
    const recording = clean();
    recording.requests.push({view: 'Alder', method, url});
    assert.equal(rules(recording).length, 1, url);
  }
});

const itemCall = (view, path, body) => ({view, method: 'POST', url: context.desk + path, body: JSON.stringify(body)});
const alder = {bot: 'bot-aa', route: 'desk-aa'};

test('Item requests that follow a click pass, with the copy of the network list', () => {
  const recording = clean();
  const calls = [itemCall('Alder', '/items', alder), itemCall('Alder', '/item', {...alder, action: 'create', title: 'alder-text'})];
  recording.requests.push(...calls, ...calls.map(({view, ...entry}) => entry));
  recording.clicks = [{view: 'Alder', action: 'items'}, {view: 'Alder', action: 'create'}];
  assert.deepEqual(rules(recording), []);
});

test('an Item request without a click is reported, because it can wake the Bot', () => {
  const recording = clean();
  recording.requests.push(itemCall('Alder', '/items', alder));
  assert.deepEqual(rules(recording), ['item-call-without-click']);
  recording.requests.at(-1).unsent = true;
  assert.deepEqual(rules(recording), []);
});

test('an Item request for the other Bot is reported even after a click', () => {
  const recording = clean();
  recording.requests.push(itemCall('Birch', '/items', alder));
  recording.clicks = [{view: 'Birch', action: 'items'}];
  assert.deepEqual(rules(recording), ['bot-call-from-other-view']);
});

test('an Item of the other Bot on screen is reported', () => {
  const recording = clean();
  recording.screens.push({view: 'Birch', text: 'Items alder-text Planned'});
  assert.deepEqual(rules(recording), ['foreign-text-on-screen']);
});

test('Item requests are compared in order, and a click without a request is reported', () => {
  const load = {view: 'Alder', action: 'items'};
  const move = {view: 'Alder', action: 'move'};
  assert.deepEqual(compareItemCalls([load, move], [load, move]), []);
  assert.deepEqual(compareItemCalls([load, load, move], [load, move]), [{rule: 'item-call-without-click', ...load}]);
  assert.deepEqual(compareItemCalls([load], [load, move]), [{rule: 'click-without-item-call', ...move}]);
});

test('one key for two Bots', () => {
  const recording = clean();
  const key = JSON.stringify(['bot-history', context.desk]);
  recording.cache.push({key, data: 'alder-text'}, {key, data: 'birch-text'});
  assert.ok(rules(recording).includes('cache-key-shared'));
});
