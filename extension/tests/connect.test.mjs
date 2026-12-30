import assert from 'node:assert/strict';
import {afterEach, beforeEach, test} from 'node:test';

import {ALDER, OPTIONS, settle, start, stop} from './harness.mjs';

let page;
beforeEach(() => { page = start({access: null}); });
afterEach(() => stop(page));

test('only an explicit click grants access, then the first Bot can be created', async () => {
  await page.poll([]);
  assert.equal(page.hasButton('Get started'), false);
  assert.equal(page.calls('options'), 0);
  const check = await page.reply('access', {state: 'needed'});
  assert.deepEqual(check.body, {});
  assert.match(page.text(), /90/);
  assert.equal(page.hasButton('Get started'), false);
  assert.equal(page.calls('connect'), 0);
  await page.press('Allow Bots');
  const grant = await page.reply('connect', {state: 'ready'});
  assert.deepEqual(grant.body, {});
  await page.reply('bots', []);
  assert.equal(page.hasButton('Allow Bots'), false);
  await page.reply('options', OPTIONS);
  await page.press('Get started');
  assert.equal(page.calls('create'), 1);
});

for (const [view, open] of [
  ['list', () => page.poll([ALDER])],
  ['chat', () => page.openBot()],
  ['settings', () => page.openSettings()],
]) {
  test(`removing the last Bot elsewhere does not flash a form from the ${view} while access is pending`, async () => {
    await open();
    const before = page.calls('options');
    await page.poll([]);
    assert.equal(page.hasButton('Get started'), false);
    assert.equal(page.calls('options'), before);
    await page.reply('access', {state: 'needed'});
    assert.equal(page.hasButton('Allow Bots'), true);
    if (view !== 'list') assert.match(page.text(), /This Bot is no longer available/);
  });
}

test('a list decoded as history loses the session cannot put the old Bots back', async () => {
  await page.openBot();
  await page.pass(3000);
  const finish = page.slowly('bots', [ALDER]);
  await settle();
  page.next('history').reject({name: 'UnauthorizedError'});
  await Promise.resolve(); // let the list finish decoding in the same turn as the sign-out
  await finish();
  assert.equal(page.bots().length, 0);
  assert.match(page.text(), /account changed/);
  assert.doesNotMatch(page.text(), /Alder/);
});

test('an account change clears the gate even if the old grant arrives late', async () => {
  await page.poll([{...ALDER, held: true}]);
  await page.reply('access', {state: 'needed'});
  await page.press('Allow Bots');
  const finish = page.slowly('connect', {state: 'ready'});
  await page.poll({}, 409);
  assert.match(page.text(), /account changed/);
  assert.equal(page.hasButton('Allow Bots'), false);
  assert.equal(page.bots().length, 0);
  await page.poll([]);
  await page.reply('access', {state: 'closed'});
  await finish();
  assert.match(page.text(), /no access to Bots/);
  assert.equal(page.hasButton('Get started'), false);
  assert.equal(page.calls('options'), 0);
});

test('a paused chat stays open and the renewal notice disappears when it resumes', async () => {
  await page.openBot();
  await page.poll([{...ALDER, held: true}]);
  await page.reply('access', {state: 'needed'});
  assert.match(page.text(), /paused until you allow it again/);
  await page.press('Allow Bots');
  await page.reply('connect', {state: 'ready'});
  await page.reply('bots', [ALDER]);
  assert.equal(page.hasButton('Allow Bots'), false);
  assert.doesNotMatch(page.text(), /paused/);
  assert.ok(page.composer());
});

test('a chat still on hold after a grant checks again after 15 seconds and offers renewal', async () => {
  const held = [{...ALDER, held: true}];
  await page.openBot();
  await page.poll(held);
  await page.reply('access', {state: 'needed'});
  await page.press('Allow Bots');
  await page.reply('connect', {state: 'ready'});
  await page.reply('bots', held);
  assert.equal(page.hasButton('Allow Bots'), false);
  assert.doesNotMatch(page.text(), /paused until you allow it again/);
  for (let tick = 0; tick < 4; tick++) await page.poll(held);
  assert.equal(page.calls('access'), 1);
  await page.poll(held);
  await page.reply('access', {state: 'needed'});
  assert.equal(page.hasButton('Allow Bots'), true);
  assert.match(page.text(), /paused until you allow it again/);
  assert.equal(page.calls('connect'), 1);
});

test('a new hold checks access immediately even if the previous check was recent', async () => {
  const held = [{...ALDER, held: true}];
  await page.poll(held);
  await page.reply('access', {state: 'ready'});
  await page.poll([ALDER]);
  await page.poll(held);
  await page.reply('access', {state: 'needed'});
  assert.equal(page.hasButton('Allow Bots'), true);
});

test('leaving the page cancels the pending grant and never opens the form', async () => {
  await page.poll([]);
  await page.reply('access', {state: 'needed'});
  await page.press('Allow Bots');
  const grant = page.next('connect');
  page.close();
  assert.equal(grant.signal.aborted, true);
  assert.equal(page.calls('options'), 0);
});

test('a closed Host tells the owner before they fill in a form', async () => {
  await page.poll([]);
  await page.reply('access', {state: 'closed'});
  assert.match(page.text(), /no access to Bots/);
  assert.equal(page.hasButton('Allow Bots'), false);
  assert.equal(page.hasButton('Get started'), false);
  assert.equal(page.calls('connect'), 0);
});

for (const [status, code] of [[501, 'unsupported'], [503, 'unavailable']]) {
  test(`keep the original form when the access check is ${code}`, async () => {
    await page.poll([]);
    await page.reply('access', {code}, status);
    await page.reply('options', OPTIONS);
    assert.equal(page.hasButton('Allow Bots'), false);
    assert.equal(page.hasButton('Get started'), true);
    assert.equal(page.calls('connect'), 0);
  });
}

test('a transient failure backs off without creating a token and can recover', async () => {
  const held = [{...ALDER, held: true}];
  await page.poll(held);
  await page.reply('access', {code: 'unavailable'}, 503);
  for (let tick = 0; tick < 4; tick++) await page.poll(held);
  assert.equal(page.calls('access'), 1);
  assert.equal(page.hasButton('Allow Bots'), false);
  await page.poll(held);
  await page.reply('access', {state: 'ready'});
  assert.equal(page.calls('access'), 2);
  assert.equal(page.hasButton('Allow Bots'), false);
  assert.equal(page.calls('connect'), 0);
});

test('check once when an active Bot is held, not every time the list refreshes', async () => {
  await page.poll([ALDER]);
  assert.equal(page.calls('access'), 0);
  const held = [{...ALDER, held: true}];
  await page.poll(held);
  await page.reply('access', {state: 'needed'});
  await page.poll(held);
  await page.poll(held);
  assert.equal(page.calls('access'), 1);
  await page.press('Allow Bots');
  await page.reply('connect', {state: 'ready'});
  await page.poll([ALDER]);
  assert.equal(page.hasButton('Allow Bots'), false);
  assert.equal(page.bots().length, 1);
});
