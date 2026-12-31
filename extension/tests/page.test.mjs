import assert from 'node:assert/strict';
import {readdirSync, readFileSync} from 'node:fs';
import {test} from 'node:test';

import {framesOf, kindOf} from '../deerflow_extension_bots/static/desk/client.mjs';
import {textFor} from '../deerflow_extension_bots/static/text.mjs';
import {ALDER, start, stop} from './harness.mjs';

test('a refusal without a code is the Gateway\'s and means another account', () => {
  assert.equal(kindOf(409, {detail: 'Account changed; reload this extension view.'}), 'changed');
  assert.equal(kindOf(409, {code: 'conflict'}), 'gone');
  assert.equal(kindOf(412, {code: 'stale'}), 'stale');
  assert.equal(kindOf(403, {code: 'session'}), 'changed');
  assert.equal(kindOf(403, {code: 'no_access'}), 'no_access');
  assert.equal(kindOf(403, {detail: 'CSRF token missing'}), 'changed');
  assert.equal(kindOf(401, {}), 'changed');
  assert.equal(kindOf(503, {code: 'unavailable'}), 'unavailable');
  assert.equal(kindOf(504, {code: 'no_answer'}), 'unavailable');
  assert.equal(kindOf(500, undefined), 'unavailable');
});

test('frames survive any split of the bytes, heartbeats are skipped, a cut frame is dropped', async () => {
  const wire = new TextEncoder().encode(': heartbeat\n\nevent: messages\ndata: [{"content":"可见 text"}]\n\nevent: end\ndata: null\n\nevent: mess');
  for (const size of [1, 2, 7, wire.length]) {
    const body = new ReadableStream({start(controller) {
      for (let at = 0; at < wire.length; at += size) controller.enqueue(wire.slice(at, at + size));
      controller.close();
    }});
    const found = [];
    for await (const item of framesOf(body)) found.push(item);
    assert.deepEqual(found, [{event: 'messages', data: [{content: '可见 text'}]}, {event: 'end', data: null}]);
  }
});

test('an account that is gone leaves no reply in the last match of the browser', async () => {
  const page = start();
  try {
    await page.openBot(ALDER, {seq: 1, text: 'a', reply: 'private **reply**', run_id: 'run-1'});
    /private/.test('private');
    page.close();
    assert.equal(RegExp.input, '');
  } finally {
    stop(page);
  }
});

test('both languages have the same texts, and every text that the page names exists', () => {
  const [en, zh] = [textFor('en-US'), textFor('zh-CN')];
  const keys = (value, path = '') => Object.entries(value).flatMap(([name, entry]) => typeof entry === 'object' ? keys(entry, `${path}${name}.`) : [path + name]).sort();
  assert.deepEqual(keys(en), keys(zh));
  const folder = new URL('../deerflow_extension_bots/static/', import.meta.url);
  const used = new Set();
  for (const file of readdirSync(folder, {recursive: true}).filter(name => name.endsWith('.mjs'))) for (const [, name] of readFileSync(new URL(file, folder), 'utf8').matchAll(/\btext\.(?!mjs)([a-zA-Z_]+)/g)) used.add(name);
  assert.deepEqual([...used].filter(name => !(name in en)), []);
});
