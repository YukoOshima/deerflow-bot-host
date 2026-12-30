import assert from 'node:assert/strict';
import {afterEach, beforeEach, test} from 'node:test';

import {ALDER, answer, BIRCH, settle, start, stop} from './harness.mjs';

const OPEN = {seq: 1, text: 'first', reply: null, run_id: 'run-1'};
const DONE = {...OPEN, reply: 'done'};
const part = (content, id = 'm1') => [{id, content}];
let page;
beforeEach(() => { page = start(); });
afterEach(() => stop(page));
const bottom = () => page.root.all(element => element.scrolled !== undefined || element.top !== undefined)[0];

const headFace = () => page.root.querySelector('.head').querySelector('svg.avatar');
const mood = () => headFace().getAttribute('data-mood') ?? '';

test('only a previously pending reply earns a jump, once, not the opening history or a refresh', async () => {
  await page.openBot(BIRCH, DONE);
  const face = headFace();
  assert.equal(mood(), '');
  const next = {...OPEN, seq: 2, text: 'second', run_id: 'run-2'};
  await page.pass(2000);
  await page.reply('history', [DONE, {...next, run_id: null}]);
  assert.equal(mood(), 'think', 'queued without a Run');
  await page.pass(2000);
  await page.reply('history', [DONE, next]);
  const {write} = await page.join();
  await write('messages', part('still growing'));
  await write('end', null);
  assert.equal(mood(), 'think', 'the stream ended but no stored reply yet');
  const complete = [DONE, {...next, reply: 'final'}];
  await page.reply('history', complete);
  assert.equal(mood(), 'happy');
  await page.pass(2000);
  assert.equal(mood(), '');
  await page.reply('history', complete);
  assert.equal(mood(), '');
  assert.equal(headFace(), face);
});

test('a queued message wakes a sleeping Bot and interrupts a celebration immediately', async () => {
  await page.openBot(ALDER, OPEN);
  assert.equal(mood(), 'think');
  await page.pass(2000);
  await page.reply('history', [DONE]);
  assert.equal(mood(), 'happy');
  await page.say('again');
  await page.reply('send', {bot: 'alder', seq: 2}, 202);
  await page.reply('history', [DONE, {seq: 2, text: 'again', reply: null}]);
  assert.equal(mood(), 'think');
  await page.pass(2000);
  assert.equal(mood(), 'think');
});

test('leaving the chat cancels the timer that would reset its happy face', async () => {
  await page.openBot(BIRCH, OPEN);
  await page.pass(2000);
  await page.reply('history', [DONE]);
  const face = headFace();
  assert.equal(mood(), 'happy');
  await page.press('All Bots');
  await page.pass(3000);
  assert.equal(face.getAttribute('data-mood'), 'happy', 'no late change to the detached face');
});

test('pending turns respect queue holds and blocking; losing a turn is not completing it', async () => {
  await page.openBot(BIRCH, OPEN);
  assert.equal(mood(), 'think');
  await page.poll([{...BIRCH, held: true}]);
  assert.notEqual(mood(), 'think');
  await page.poll([BIRCH]);
  assert.equal(mood(), 'think');
  await page.poll([{...BIRCH, phase: 'blocked'}]);
  assert.notEqual(mood(), 'think');
  await page.poll([{...BIRCH, policy: {...BIRCH.policy, avatar: 'circle:blue'}}]);
  assert.equal(mood(), 'think');
  await page.reply('history', [{...DONE, seq: 2}]);
  assert.equal(mood(), '');
});

test('the header and welcome face wake in place when the Bot wakes', async () => {
  await page.openBot(ALDER);
  const welcome = () => page.root.querySelector('.welcome').querySelector('svg.avatar');
  const large = welcome();
  const small = headFace();
  assert.ok(large.checkVisibility() && small.checkVisibility());
  assert.equal(mood(), 'sleep');
  assert.equal(large.getAttribute('data-mood'), 'sleep');
  await page.poll([{...ALDER, phase: 'active'}]);
  assert.equal(headFace(), small);
  assert.equal(welcome(), large);
  assert.equal(mood(), '');
  assert.equal(large.getAttribute('data-mood') ?? '', '');
});

test('an older history cannot replace a newer one', async () => {
  await page.openBot(ALDER, {...DONE});
  await page.pass(2000);
  const older = page.next('history');
  await page.say('second');
  await page.reply('send', {bot: 'alder', seq: 2}, 202);
  await page.reply('history', [{seq: 2, text: 'second', reply: 'final answer', run_id: 'run-2'}]);
  older.resolve(answer([{seq: 2, text: 'second', reply: null, run_id: 'run-2'}]));
  await settle();
  assert.match(page.text(), /final answer/);
  assert.equal(page.count('stream'), 0);
  await page.pass(2000);
  assert.equal(page.count('history'), 1);
});

test('a live reply grows, survives a new join without going back, and ends with the stored text', async () => {
  await page.openBot(ALDER, OPEN);
  const first = await page.join();
  assert.deepEqual(first.request.body, {bot: 'alder', route: 'r1', seq: 1, run_id: 'run-1'});
  await first.write('messages', part('one '));
  assert.match(page.text(), /one/);
  await first.write('messages', part('two'));
  assert.match(page.text(), /one two/);
  await page.pass(2000);
  await page.reply('history', [OPEN]);
  assert.equal(page.count('stream'), 0, 'the same Run is joined once');
  await first.write('end', null);
  await page.reply('history', [{...OPEN, reply: 'one two three'}]);
  assert.match(page.text(), /one two three/);
});

test('a stored reply is final, also when the stream still sends', async () => {
  await page.openBot(ALDER, OPEN);
  const {write} = await page.join();
  await write('messages', part('draft '));
  await page.pass(2000);
  await page.reply('history', [{...OPEN, reply: 'final'}]);
  await write('messages', part('draft and more'));
  assert.match(page.text(), /final/);
  assert.doesNotMatch(page.text(), /draft/);
});

test('a lost stream is joined again after a pause, and a replay does not shorten the text', async () => {
  await page.openBot(ALDER, OPEN);
  page.next('stream').resolve(new Response('event: messages\ndata: [{"id":"m1","content":"one two"}]\n\n'));
  await settle();
  await page.pass(900);
  assert.equal(page.count('stream'), 0);
  await page.pass(100);
  const again = await page.join();
  await again.write('messages', part('one '));
  assert.match(page.text(), /one two/);
  assert.doesNotMatch(page.text(), /latest part/);
  await again.write('metadata', {partial: true});
  assert.match(page.text(), /latest part/);
});

test('leaving a chat ends its requests, and its late frames change nothing', async () => {
  await page.openBot(ALDER, OPEN);
  const {request, write} = await page.join();
  await page.pass(2000);
  const history = page.next('history');
  await page.press('All Bots');
  assert.ok(request.signal.aborted && history.signal.aborted);
  await write('messages', part('belated'));
  assert.doesNotMatch(page.text(), /belated/);
  await page.pass(2000);
  assert.equal(page.count('history'), 0);
});

test('a message is sent once, and again with the same ID after an unknown end, also from a chat that was opened again', async () => {
  await page.openBot();
  await page.say('hello');
  assert.equal(await page.press('Send'), false);
  void page.composer().form().requestSubmit();
  assert.equal(page.count('send'), 1, 'a second click or Enter sends nothing');
  const {id} = page.next('send').body;
  await page.press('All Bots');
  page.bots()[0].press();
  await page.reply('history', []);
  assert.equal(page.composer().value, 'hello');
  assert.match(page.text(), /will not be stored twice/);
  await page.press('Send');
  assert.equal(page.waiting.at(-1).body.id, id);
  await page.reply('send', {code: 'unavailable'}, 503);
  assert.equal(page.composer().value, 'hello');
  await page.press('Send');
  assert.equal((await page.reply('send', {bot: 'alder', seq: 1}, 202)).body.id, id);
  assert.equal(page.composer().value, '');
  assert.equal(page.alerts().length, 0);
  await page.press('All Bots');
  page.bots()[0].press();
  assert.equal(page.composer().value, '', 'a sent text does not come back');
  await page.say('hello');
  assert.notEqual(page.next('send').body.id, id, 'the same words are a new message after a success');
});

test('other words after an unknown end are another message', async () => {
  await page.openBot();
  await page.say('hello');
  const {id} = (await page.reply('send', {code: 'unavailable'}, 503)).body;
  await page.say('hello again');
  assert.notEqual(page.next('send').body.id, id);
});

test('a message that is refused is not offered as safe to repeat', async () => {
  await page.openBot();
  await page.say('hello');
  const {id} = (await page.reply('send', {code: 'conflict'}, 409)).body;
  assert.match(page.text(), /did not accept/);
  await page.press('All Bots');
  page.bots()[0].press();
  assert.equal(page.composer().value, 'hello');
  assert.doesNotMatch(page.text(), /will not be stored twice/);
  await page.press('Send');
  assert.notEqual(page.next('send').body.id, id);
});

test('each Bot keeps its own unsent text, also through its settings', async () => {
  await page.openBot(ALDER);
  page.composer().enter('for Alder');
  await page.press('Bot settings');
  await page.press('All Bots');
  page.bots()[1].press();
  assert.equal(page.composer().value, '');
  page.composer().enter('for Birch');
  await page.press('All Bots');
  page.bots()[0].press();
  assert.equal(page.composer().value, 'for Alder');
});

test('Enter sends, Shift+Enter and the Enter of an input method do not', async () => {
  await page.openBot();
  const press = async event => {
    let kept = true;
    page.composer().enter('hello');
    page.composer().onkeydown({key: 'Enter', preventDefault() { kept = false; }, ...event});
    await settle();
    return [kept, page.calls('send')];
  };
  assert.deepEqual(await press({shiftKey: true}), [true, 0]);
  assert.deepEqual(await press({isComposing: true}), [true, 0]);
  assert.deepEqual(await press({keyCode: 229}), [true, 0]);
  assert.deepEqual(await press({key: 'a'}), [true, 0]);
  assert.deepEqual(await press({}), [false, 1]);
});

test('a desk that is away is announced and asked again, and the chat stays', async () => {
  await page.openBot(ALDER, DONE);
  await page.pass(2000);
  await page.reply('history', {code: 'unavailable'}, 503);
  assert.match(page.text(), /not available[^]*done/);
  await page.pass(2000);
  await page.reply('history', [DONE]);
  assert.equal(page.alerts().length, 0);
});

test('a message without a Run is asked for quickly for a short time only', async () => {
  await page.openBot();
  await page.say('hello');
  await page.reply('send', {bot: 'alder', seq: 1}, 202);
  let asked = 0;
  for (let passed = 0; passed < 60000; passed += 500) {
    if (page.count('history')) {
      asked += 1;
      await page.reply('history', [{seq: 1, text: 'hello', reply: null, run_id: null}]);
    }
    await page.pass(500);
  }
  assert.ok(asked > 35 && asked < 55, String(asked));
});

test('an empty chat greets with three starters, which fill the field and send nothing', async () => {
  await page.openBot(ALDER);
  assert.match(page.text(), /Hi, I am Alder/);
  await page.press('Help me plan my week');
  assert.equal(page.composer().value, 'Help me plan my week');
  assert.equal(page.focused(), page.composer());
  assert.equal(page.calls('send'), 0);
  await page.pass(2000);
  await page.reply('history', [DONE]);
  assert.doesNotMatch(page.text(), /Hi, I am Alder/);
});

test('the chat follows a reply only while the reader is at the end', async () => {
  await page.openBot(ALDER, OPEN);
  const end = bottom();
  const {write} = await page.join();
  const before = end.scrolled;
  await write('messages', part('one '));
  assert.equal(end.scrolled, before + 1);
  end.top = 5000;
  await write('messages', part('two'));
  assert.equal(end.scrolled, before + 1, 'someone who reads above stays there');
});

test('a held Bot says so and takes messages, a blocked one does not', async () => {
  await page.openBot(ALDER);
  await page.poll([{...ALDER, held: true}, BIRCH]);
  assert.match(page.text(), /cannot verify its owner/);
  assert.equal(page.composer().enter('waits'), true);
  await page.poll([{...ALDER, phase: 'blocked'}, BIRCH]);
  assert.match(page.text(), /paused by an error/);
  assert.equal(page.composer().enter('x'), false);
  void page.composer().form().requestSubmit();
  await settle();
  assert.equal(page.calls('send'), 0);
  assert.equal(page.hasButton('Retry queue'), false, 'only a Bot that the Host offers to retry');
});

test('a retry of the queue warns first, is sent once, and is offered again only with a new token', async () => {
  const stopped = {...ALDER, phase: 'blocked', editable_blocked: true, retry_token: 't1'};
  await page.openBot(ALDER);
  await page.poll([stopped, BIRCH]);
  await page.press('Retry queue');
  assert.match(page.text(), /may run tools twice/);
  assert.equal(page.calls('retry'), 0);
  await page.press('Cancel');
  await page.press('Retry queue');
  const confirm = page.button('Confirm retry');
  confirm.press();
  confirm.onclick();
  await settle();
  assert.equal(page.calls('retry'), 1);
  assert.deepEqual((await page.reply('retry', {code: 'no_answer'}, 504)).body, {bot: 'alder', route: 'r1', retry_token: 't1'});
  assert.match(page.text(), /Could not confirm the retry/);
  assert.equal(page.hasButton('Retry queue'), false);
  await page.poll([stopped, BIRCH]);
  assert.equal(page.hasButton('Retry queue'), false);
  await page.poll([{...stopped, retry_token: 't2'}, BIRCH]);
  await page.press('Retry queue');
  await page.press('Confirm retry');
  assert.equal((await page.reply('retry', {retrying: 'alder'})).body.retry_token, 't2');
  assert.match(page.text(), /accepted the retry/);
});

test('a blocked Bot is not joined, and is joined again when it runs', async () => {
  await page.poll([{...ALDER, phase: 'blocked'}]);
  page.bots()[0].press();
  await page.reply('history', [OPEN]);
  assert.equal(page.calls('stream'), 0);
  await page.poll([{...ALDER, phase: 'active'}]);
  await page.pass(2000);
  await page.reply('history', [OPEN]);
  assert.equal(page.calls('stream'), 1);
});

test('a retry that the Host could not take is offered again with the same token, and a proxy that fails is not', async () => {
  const stopped = {...ALDER, phase: 'blocked', editable_blocked: true, retry_token: 't1'};
  await page.openBot(ALDER);
  await page.poll([stopped, BIRCH]);
  await page.press('Retry queue');
  await page.press('Confirm retry');
  await page.reply('retry', {code: 'unavailable'}, 503);
  assert.match(page.text(), /Bot Host is not available\./);
  await page.press('Retry queue');
  assert.equal(page.calls('retry'), 1, 'the warning comes again first');
  await page.press('Confirm retry');
  assert.equal((await page.reply('retry', undefined, 503)).body.retry_token, 't1');
  assert.match(page.text(), /Could not confirm the retry/);
  assert.equal(page.hasButton('Retry queue'), false);
});

for (const odd of [{odd: true}, {bot: 'birch', seq: 1}, {bot: 'alder', seq: 0}, {bot: 'alder', seq: '1'}]) {
  test(`${JSON.stringify(odd)} does not confirm a message`, async () => {
    await page.openBot();
    await page.say('hello');
    const {id} = (await page.reply('send', odd)).body;
    assert.equal(page.composer().value, 'hello');
    assert.match(page.text(), /will not be stored twice/);
    await page.press('Send');
    assert.equal(page.next('send').body.id, id);
  });
}

test('an earlier message without a known end keeps its ID, also after other words', async () => {
  await page.openBot();
  await page.say('one');
  const {id} = (await page.reply('send', undefined, 500)).body;
  await page.say('two');
  await page.reply('send', undefined, 500);
  await page.say('one');
  assert.equal(page.next('send').body.id, id);
});

test('while a message is sent its text cannot change, and the field has the focus', async () => {
  await page.openBot();
  await page.say('hello');
  assert.equal(page.composer().enter('hello and more'), false);
  assert.equal(page.focused(), page.composer());
});

test('a turn that left the history is removed and no longer joined', async () => {
  const later = {seq: 2, text: 'second', reply: 'done', run_id: 'run-2'};
  await page.openBot(ALDER, OPEN, later);
  const {signal} = page.next('stream');
  await page.pass(2000);
  await page.reply('history', [later]);
  assert.equal(signal.aborted, true);
  assert.doesNotMatch(page.text(), /first/);
  assert.match(page.text(), /second/);
  const joins = page.calls('stream');
  for (let turn = 0; turn < 10; turn += 1) {
    await page.pass(2000);
    if (page.count('history')) await page.reply('history', [later]);
  }
  assert.equal(page.calls('stream'), joins);
});

test('replies are announced, and one that still grows is marked busy', async () => {
  await page.openBot(ALDER, OPEN);
  const [timeline] = page.all('div', element => element.className === 'timeline');
  assert.deepEqual([timeline.ariaLive, timeline.ariaBusy], ['polite', 'true']);
  await page.pass(2000);
  await page.reply('history', [DONE]);
  assert.equal(timeline.ariaBusy, 'false');
});

for (const [name, before, said] of [['has no answer yet', async () => undefined, /Could not confirm the retry/], ['was accepted', () => page.reply('retry', {retrying: 'alder'}), /accepted the retry/]]) {
  test(`a retry of the queue that ${name} is not offered again after the chat was left`, async () => {
    const stopped = {...ALDER, phase: 'blocked', editable_blocked: true, retry_token: 't1'};
    const open = async bot => {
      await page.poll([bot, BIRCH]);
      page.bots()[0].press();
      await page.reply('history', []);
    };
    await open(stopped);
    await page.press('Retry queue');
    await page.press('Confirm retry');
    await before();
    await page.press('All Bots');
    await open(stopped);
    assert.equal(page.hasButton('Retry queue'), false);
    assert.match(page.text(), said);
    await page.press('All Bots');
    await open({...stopped, retry_token: 't2'});
    assert.equal(page.hasButton('Retry queue'), true);
  });
}

test('a late answer to an older retry does not free the newer one', async () => {
  const stopped = token => ({...ALDER, phase: 'blocked', editable_blocked: true, retry_token: token});
  await page.openBot(ALDER);
  await page.poll([stopped('t1'), BIRCH]);
  await page.press('Retry queue');
  await page.press('Confirm retry');
  const first = page.next('retry');
  await page.poll([stopped('t2'), BIRCH]);
  await page.press('Retry queue');
  await page.press('Confirm retry');
  await page.reply('retry', undefined, 504);
  first.resolve(answer({retrying: 'alder'}));
  await settle();
  await page.press('All Bots');
  await page.poll([stopped('t2'), BIRCH]);
  page.bots()[0].press();
  await page.reply('history', []);
  assert.equal(page.hasButton('Retry queue'), false);
});
