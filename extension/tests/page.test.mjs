import assert from 'node:assert/strict';
import {test} from 'node:test';

import {framesOf, reasonOf} from '../deerflow_extension_bots/static/page.mjs';

const answer = (status, body) => new Response(typeof body === 'string' ? body : JSON.stringify(body), {status});

test('a refusal without a code is the Gateway\'s and means another account', async () => {
  assert.equal(await reasonOf(answer(409, {detail: 'Account changed; reload this extension view.'})), 'changed');
  assert.equal(await reasonOf(answer(409, {code: 'conflict'})), 'gone');
  assert.equal(await reasonOf(answer(403, {code: 'session'})), 'changed');
  assert.equal(await reasonOf(answer(403, {code: 'no_access'})), 'no_access');
  assert.equal(await reasonOf(answer(403, {detail: 'CSRF token missing'})), 'changed');
  assert.equal(await reasonOf(answer(401, {})), 'changed');
  assert.equal(await reasonOf(answer(503, {code: 'unavailable'})), 'unavailable');
  assert.equal(await reasonOf(answer(500, 'Internal Server Error')), 'unavailable');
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
