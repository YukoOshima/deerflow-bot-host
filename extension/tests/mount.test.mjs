/** The session of the page, the list, and what an account change leaves behind. */
import assert from 'node:assert/strict';
import {afterEach, beforeEach, mock, test} from 'node:test';

import {ALDER, answer, BIRCH, LOST, OPTIONS, settle, start, stop} from './harness.mjs';

const PRIVATE = /Alder|Birch|private/;
let page;
beforeEach(() => { page = start(); });
afterEach(() => stop(page));

test('a list that was asked for before a refusal does not come back', async () => {
  await page.openBot(ALDER, {seq: 1, text: 'private question', reply: 'private answer', run_id: 'run-1'});
  assert.match(page.text(), /private answer/);
  await page.pass(3000);
  const late = page.next('bots');
  await page.reply('history', {detail: 'Account changed'}, 409);
  assert.match(page.text(), /your account changed/);
  late.resolve(answer([ALDER]));
  await settle();
  assert.doesNotMatch(page.text(), PRIVATE);
  assert.match(page.text(), /your account changed/);
  await page.poll([ALDER]);
  assert.match(page.text(), /Alder/, 'the page recovers when its account is back');
  assert.equal(page.alerts().length, 0);
});

test('a Bot that looks like the one before it opens its own chat', async () => {
  await page.poll([ALDER]);
  await page.poll([{...ALDER, bot: 'other', route: 'r2'}]);
  page.bots()[0].press();
  assert.deepEqual(page.next('history').body, {bot: 'other', route: 'r2'});
});

test('the list keeps its cards and the focus, whatever comes, goes or changes', async () => {
  await page.poll([BIRCH]);
  const [card] = page.bots();
  card.focus();
  await page.poll([ALDER, {...BIRCH, phase: 'stopped', display_name: 'Birch 2'}]);
  assert.equal(page.bots()[1], card);
  assert.equal(page.focused(), card);
  assert.match(card.seen, /Birch 2\s+Sleeping/);
  await page.poll([{...BIRCH, phase: 'blocked'}]);
  assert.equal(page.focused(), card);
  await page.poll([{...BIRCH, bot: 'zelkova', display_name: 'Zelkova'}, BIRCH]);
  assert.equal(page.focused(), card);
  assert.equal(page.page.blurs, undefined, 'a card that stays is never taken out');
  await page.poll([BIRCH, {...BIRCH, bot: 'zelkova', display_name: 'Zelkova'}]);
  assert.equal(page.focused(), card, 'also when the order changes');
  assert.equal(page.bots().length, 2);
});

test('the same face wakes and sleeps in place when the list refreshes', async () => {
  await page.poll([ALDER, BIRCH]);
  const faces = () => page.bots().map(card => card.querySelector('svg.avatar'));
  const [alder, birch] = faces();
  assert.equal(alder.attributes['data-mood'], 'sleep');
  assert.equal(birch.attributes['data-mood'] ?? '', '');
  await page.poll([{...ALDER, phase: 'active'}, {...BIRCH, phase: 'stopped'}]);
  assert.equal(faces()[0], alder);
  assert.equal(faces()[1], birch);
  assert.equal(alder.attributes['data-mood'] ?? '', '');
  assert.equal(birch.attributes['data-mood'], 'sleep');
  await page.poll([{...ALDER, phase: 'busy'}, {...BIRCH, phase: 'busy', held: true}]);
  assert.equal(alder.attributes['data-mood'], 'think');
  assert.equal(birch.attributes['data-mood'], '');
  await page.poll([{...ALDER, phase: 'busy', deleting: true}, {...BIRCH, phase: 'blocked'}]);
  assert.equal(alder.attributes['data-mood'], '');
  assert.equal(birch.attributes['data-mood'], '');
});

test('eyes follow the last mouse position per frame until disposal, ignoring touch and small picker choices', async () => {
  await page.openCreate();
  const picker = page.root.querySelector('.picker');
  const move = (pointerType, clientX, clientY) => document.dispatchEvent(Object.assign(new Event('pointermove'), {pointerType, clientX, clientY}));
  move('touch', 10, 20);
  assert.equal(page.page.frames.size, 0);
  move('mouse', 10, 500);
  move('mouse', 500, 10);
  assert.equal(page.page.frames.size, 1);
  page.page.paint();
  const live = page.root.querySelectorAll('svg.face:not(.still)');
  assert.ok(live.length > 1);
  for (const face of live) {
    assert.ok(parseFloat(face.style['--lx']) > 0);
    assert.ok(parseFloat(face.style['--ly']) < 0);
  }
  for (const small of picker.querySelectorAll('.still')) assert.equal(small.style['--lx'], undefined);
  move('mouse', 10, 500);
  assert.equal(page.page.frames.size, 1);
  page.controller.dispose();
  assert.equal(page.page.frames.size, 0);
  move('mouse', 10, 500);
  assert.equal(page.page.frames.size, 0);
});

test('going back to the list puts the focus on the Bot that was open', async () => {
  await page.openBot(BIRCH);
  assert.equal(page.focused().textContent, 'Birch', 'the heading of the new page has the focus');
  await page.press('All Bots');
  assert.match(page.focused().seen, /Birch/);
  assert.equal(page.focused().className, 'bot');
});

test('a Bot that is being deleted cannot be opened, and one whose cleanup stopped can only be deleted again', async () => {
  await page.poll([{...ALDER, deleting: true, phase: 'deleting'}, BIRCH]);
  assert.equal(page.bots()[0].press(), false);
  await page.poll([{...ALDER, deleting: true, phase: 'blocked'}, BIRCH]);
  assert.match(page.bots()[0].seen, /Deletion incomplete/);
  page.bots()[0].press();
  assert.equal(page.calls('history'), 0);
  assert.match(page.text(), /The deletion did not finish\. Try it again/);
  await page.press('Delete Bot');
  await page.press('Permanently delete');
  assert.deepEqual(page.next('delete').body, {bot: 'alder', route: 'r1'});
  await page.poll([BIRCH]);
  assert.equal(page.bots().length, 1);
});

test('a Bot that is gone closes its chat, and the notice stays until the next click', async () => {
  await page.openBot(ALDER, {seq: 1, text: 'first', reply: 'done', run_id: 'run-1'});
  await page.poll([BIRCH]);
  assert.match(page.text(), /no longer available/);
  assert.doesNotMatch(page.text(), /Alder|done/);
  await page.poll([BIRCH]);
  assert.match(page.text(), /no longer available/);
  page.bots()[0].press();
  assert.doesNotMatch(page.text(), /no longer available/);
});

test('a Bot that was registered again under the same ID is another one', async () => {
  await page.openBot(ALDER, {seq: 1, text: 'first', reply: 'done', run_id: 'run-1'});
  await page.poll([{...ALDER, route: 'new'}]);
  assert.match(page.text(), /no longer available/);
  assert.doesNotMatch(page.text(), /done/);
});

test('an answer that is no list of Bots counts as no answer', async () => {
  for (const odd of [{}, [{}], [{...ALDER, route: ''}], [{...ALDER, policy: {avatar: 'x'}}], [{...ALDER, policy: {...ALDER.policy, tools: [7]}}]]) {
    await page.poll(odd);
    assert.match(page.text(), /not available/);
    assert.equal(page.bots().length, 0);
  }
  await page.poll([ALDER]);
  assert.equal(page.alerts().length, 0);
});

test('a closed page leaves no timer and sends nothing more', async () => {
  const timers = new Set();
  const {setTimeout: begin, clearTimeout: end} = globalThis;
  mock.method(globalThis, 'setTimeout', (run, ...rest) => {
    const timer = begin(() => { timers.delete(timer); run(); }, ...rest);
    timers.add(timer);
    return timer;
  });
  mock.method(globalThis, 'clearTimeout', timer => { timers.delete(timer); end(timer); });
  await page.openBot(ALDER, {seq: 1, text: 'first', reply: null, run_id: 'run-1'}, {seq: 2, text: 'second', reply: null, run_id: 'run-2'});
  await page.reply('stream', {code: 'unavailable'}, 503);
  await page.reply('stream', {code: 'unavailable'}, 503);
  await page.press('Items');
  await page.press('Wake Bot and load Items');
  assert.equal(timers.size, 5, 'the list, the history, two turns and the limit of the Items');
  page.close();
  await settle();
  assert.equal(timers.size, 0);
  const before = page.sent.length;
  await page.pass(120000);
  assert.equal(page.sent.length, before);
  assert.equal(page.root.children.length, 0);
  mock.restoreAll();
});

test('the shortcuts of DeerFlow stay out of every text field, except for the search', async () => {
  await page.openCreate();
  const stopped = (target, key) => {
    let calls = 0;
    page.root.onkeydown({target, key, metaKey: true, stopPropagation() { calls += 1; }});
    return calls;
  };
  const name = page.field('Bot name');
  assert.deepEqual(['n', ',', '/', 'k'].map(key => stopped(name, key)), [1, 1, 1, 0]);
  await page.press('Add what it should do (optional)');
  assert.equal(stopped(page.field('Instructions'), 'n'), 1);
  assert.equal(stopped(page.button('Get started'), 'n'), 0);
});

/** Every place that can hold data of the account, how to get there, and the operation that then learns of the change. */
const ITEM = {id: 'i1', title: 'private item', state: 'planned', prompt: null, revision: 1, created_at: 1, updated_at: 1};
const PLACES = {
  'the list': {operations: ['bots'], enter: () => page.poll([ALDER, BIRCH])},
  'a chat with a reply and a draft': {operations: ['bots', 'history', 'stream', 'send'], async enter(operation) {
    await page.openBot(ALDER, {seq: 1, text: 'private question', reply: null, run_id: 'run-1'});
    page.composer().enter('private draft');
    if (operation === 'send') await page.press('Send');
  }},
  'a message without a known end': {operations: ['bots', 'history'], async enter() {
    await page.openBot(ALDER);
    await page.say('private draft');
    await page.reply('send', {code: 'unavailable'}, 503);
    await page.pass(2000);
  }},
  'the form for a new Bot': {operations: ['bots', 'options', 'create'], async enter(operation) {
    await page.poll([ALDER]);
    await page.press('Create Bot');
    if (operation !== 'options') await page.reply('options', OPTIONS);
    page.field('Bot name').enter('private name');
    await page.press('Add what it should do (optional)');
    page.field('Instructions').enter('private task');
    if (operation === 'create') await page.press('Get started');
  }},
  'a creation without a known end': {operations: ['bots', 'create'], async enter(operation) {
    await page.openCreate([ALDER]);
    page.field('Bot name').enter('private name');
    await page.press('Get started');
    await page.reply('create', {code: 'no_answer'}, 504);
    if (operation === 'create') await page.press('Retry');
  }},
  'the settings': {operations: ['bots', 'update', 'delete'], async enter(operation) {
    await page.openSettings();
    page.field('Bot name').enter('private name');
    if (operation === 'update') await page.press('Save changes');
    if (operation !== 'delete') return;
    await page.press('Delete Bot');
    await page.press('Permanently delete');
  }},
  'the Items': {operations: ['bots', 'history', 'items', 'item'], async enter(operation) {
    await page.openBot(ALDER);
    await page.press('Items');
    await page.press('Wake Bot and load Items');
    await page.reply('items', {items: [ITEM]});
    page.field('New Item').enter('private title');
    if (operation === 'items') await page.press('Reload Items');
    if (operation === 'item') await page.press('Create Item');
    await page.pass(2000);
  }},
};
for (const [place, {operations, enter}] of Object.entries(PLACES)) {
  for (const operation of operations) {
    for (const [name, status, body] of LOST) {
      test(`${name}, answered to ${operation}, clears ${place}`, async () => {
        await enter(operation);
        if (!page.count(operation)) await page.pass(3000);
        const late = page.waiting.filter(request => request.operation !== operation);
        await page.reply(operation, body, status);
        assert.doesNotMatch(page.text(), PRIVATE);
        assert.match(page.alerts()[0].seen, name === 'no access' ? /no access/ : /account changed/);
        assert.equal(page.all('input').length + page.all('textarea').length, 0);
        for (const request of late) request.resolve(answer(request.operation === 'items' ? {items: [ITEM]} : [ALDER]));
        await settle();
        assert.doesNotMatch(page.text(), PRIVATE, 'a late answer of the account before');
        // The account is back. Nothing that it typed before may be there.
        await page.poll([ALDER, BIRCH]);
        await page.press('Create Bot');
        assert.equal(page.field('Bot name').value, '');
        assert.ok(!page.hasButton('Stop retrying') && page.hasButton('Add what it should do (optional)'));
        await page.press('All Bots');
        page.bots()[0].press();
        await settle();
        assert.equal(page.composer().value, '');
        assert.equal(page.alerts().length, 0);
        await page.press('Items');
        assert.ok(page.hasButton('Wake Bot and load Items'));
        assert.doesNotMatch(page.text(), /private/);
      });
    }
  }
}

for (const operation of ['create', 'send', 'update', 'delete', 'item', 'items']) {
  test(`a refusal of ${operation} that is read only after the account came back clears nothing of the new session`, async () => {
    const place = Object.values(PLACES).find(({operations}) => operations.includes(operation));
    await place.enter(operation);
    const finish = page.slowly(operation, {code: 'no_access'}, 403);
    await settle();
    if (!page.count('bots')) await page.pass(3000);
    await page.reply('bots', {}, 409);
    await page.poll([ALDER, BIRCH]);
    await page.press('Create Bot');
    page.field('Bot name').enter('new draft');
    await finish();
    assert.equal(page.all('input', element => element.ariaLabel === 'Bot name')[0]?.value, 'new draft');
    assert.equal(page.alerts().length, 0);
  });
}

test('dispose alone ends the page, also while the list is asked for', async () => {
  page.controller.dispose();
  await settle();
  await page.pass(60000);
  assert.equal(page.calls('bots'), 1);
});

test('a good list does not hide that the chat cannot be read, and the other way round', async () => {
  await page.openBot(ALDER);
  await page.pass(2000);
  await page.reply('history', {code: 'unavailable'}, 503);
  await page.poll([ALDER, BIRCH]);
  assert.match(page.text(), /not available/);
  await page.pass(2000);
  await page.reply('history', []);
  assert.equal(page.alerts().length, 0);
  await page.poll({code: 'unavailable'}, 503);
  await page.pass(2000);
  await page.reply('history', []);
  assert.match(page.text(), /not available/);
  await page.poll([ALDER, BIRCH]);
  assert.equal(page.alerts().length, 0);
});

test('a chat that could not be read leaves no notice on the next page', async () => {
  await page.openBot(ALDER);
  await page.pass(2000);
  await page.reply('history', {code: 'unavailable'}, 503);
  await page.press('All Bots');
  assert.equal(page.alerts().length, 0);
});

test('a notice about a Bot of an earlier account does not hide the loss of the account, nor stay for the next one', async () => {
  await page.openBot(ALDER);
  await page.poll([BIRCH]);
  assert.match(page.text(), /no longer available/);
  await page.poll({code: 'no_access'}, 403);
  assert.match(page.text(), /no access to Bots/);
  assert.doesNotMatch(page.text(), /no longer available/);
  await page.poll([BIRCH]);
  assert.equal(page.alerts().length, 0);
});
