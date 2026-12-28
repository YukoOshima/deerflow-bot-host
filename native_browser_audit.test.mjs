import assert from 'node:assert/strict';
import test from 'node:test';

import {audit} from './native_browser_audit.mjs';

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

test('one key for two Bots', () => {
  const recording = clean();
  const key = JSON.stringify(['bot-history', context.desk]);
  recording.cache.push({key, data: 'alder-text'}, {key, data: 'birch-text'});
  assert.ok(rules(recording).includes('cache-key-shared'));
});
