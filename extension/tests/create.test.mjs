import assert from 'node:assert/strict';
import {afterEach, beforeEach, test} from 'node:test';

import {ALDER, answer, BIRCH, OPTIONS, settle, start, stop, UNKNOWN} from './harness.mjs';

const MADE = {bot: 'bot-new', route: 'desk-new'};
let page;
beforeEach(() => { page = start(); });
afterEach(() => stop(page));

test('without a Bot the form is the first page, and everything that it does not ask has a default', async () => {
  await page.openCreate();
  assert.equal(page.focused(), page.field('Bot name'));
  assert.equal(page.hasButton('All Bots'), false, 'there is no list to go back to');
  await page.press('Purple');
  await page.press('Cloud');
  assert.equal(page.button('Cloud').ariaPressed, 'true');
  await page.press('Get started');
  const {body} = page.next('create');
  assert.match(body.id, /^[0-9a-f]{8}(-[0-9a-f]{4}){3}-[0-9a-f]{12}$/);
  assert.deepEqual({...body, id: ''}, {id: '', display_name: 'New Bot', instructions: '', policy: {avatar: 'cloud:purple', model: 'default', skills: [], tools: ['read_file', 'write_file']}});
});

test('creation offers six still shapes and nine colors, with a live preview and live suggestions', async () => {
  await page.openCreate();
  const picker = page.root.querySelector('.picker');
  assert.equal(picker.querySelectorAll('svg.face.still').length, 6);
  assert.equal(picker.querySelector('.colors').querySelectorAll('button').length, 9);
  assert.equal(picker.querySelectorAll('svg.face:not(.still)').length, 1);
  const suggestions = page.root.querySelectorAll('.suggestion');
  assert.ok(suggestions.length && suggestions.every(card => card.querySelector('svg.face:not(.still)')));
});

test('a suggestion fills the form and sends nothing', async () => {
  await page.openCreate();
  page.all('button', element => element.className === 'suggestion')[3].press();
  await settle();
  assert.equal(page.calls('create'), 0);
  assert.equal(page.field('Bot name').value, 'Study coach');
  assert.match(page.field('Instructions').value, /You help me learn/);
  await page.press('Get started');
  const {body} = page.next('create');
  assert.deepEqual([body.display_name, body.policy.avatar], ['Study coach', 'drop:teal']);
});

test('nothing can be created before the tools of the Host are known, and a failed list can be asked again', async () => {
  await page.poll([]);
  assert.equal(await page.press('Get started'), false);
  await page.reply('options', {code: 'unavailable'}, 503);
  assert.match(page.text(), /Bot Host is not available/);
  void page.field('Bot name').form().requestSubmit();
  await settle();
  assert.equal(page.calls('create'), 0);
  await page.press('Retry');
  await page.reply('options', OPTIONS);
  assert.equal(page.alerts().length, 0);
  await page.press('Get started');
  assert.equal(page.calls('create'), 1);
});

test('a second click, or Enter while the first is on its way, sends nothing', async () => {
  await page.openCreate();
  await page.press('Get started');
  assert.equal(await page.press('Creating…'), false);
  void page.button('Creating…').form().requestSubmit();
  await settle();
  assert.equal(page.calls('create'), 1);
  assert.equal(page.all('button', element => element.className === 'suggestion')[0].press(), false);
});

for (const [name, status, body] of UNKNOWN.map(([title, ...rest]) => rest.length === 1 ? [title, rest[0]] : [title, ...rest])) {
  test(`after ${name} the retry repeats the same request with the same ID`, async () => {
    await page.openCreate();
    page.field('Bot name').enter('Reader');
    await page.press('Get started');
    const first = await page.reply('create', body, status);
    assert.match(page.text(), /does not make a second Bot/);
    assert.equal(page.field('Bot name').enter('Other'), false, 'the request stays as it was sent');
    await page.press('Retry');
    const second = await page.reply('create', MADE);
    assert.deepEqual(second.body, first.body);
    await page.reply('history', []);
    assert.match(page.text(), /Hi, I am Reader/);
  });
}

test('a creation without a known end survives leaving the page', async () => {
  await page.openCreate([ALDER]);
  page.field('Bot name').enter('Reader');
  await page.press('Get started');
  const {body, signal} = page.next('create');
  await page.press('All Bots');
  assert.ok(signal.aborted);
  await page.press('Create Bot');
  assert.equal(page.field('Bot name').value, 'Reader');
  assert.match(page.text(), /does not make a second Bot/);
  await page.press('Retry');
  assert.deepEqual(page.next('create').body, body);
});

test('only the user gives up a creation without a known end, and the next one is another Bot', async () => {
  await page.openCreate();
  await page.press('Get started');
  const {body} = await page.reply('create', {code: 'no_answer'}, 504);
  await page.press('Stop retrying');
  assert.match(page.text(), /Check your Bots before trying again/);
  await page.press('Get started');
  assert.notEqual(page.next('create').body.id, body.id);
});

test('a creation that the Host refused can be changed and gets a new ID', async () => {
  await page.openCreate();
  await page.press('Get started');
  const {body} = await page.reply('create', {code: 'conflict'}, 409);
  assert.match(page.text(), /did not accept this Bot/);
  assert.equal(page.hasButton('Stop retrying'), false);
  await page.reply('options', {...OPTIONS, tools: ['read_file']});
  page.field('Bot name').enter('Changed');
  await page.press('Get started');
  const again = page.next('create').body;
  assert.notEqual(again.id, body.id);
  assert.deepEqual([again.display_name, again.policy.tools], ['Changed', ['read_file']]);
});

test('at the limit the form keeps its entries, says why, and the next try is a new creation', async () => {
  await page.openCreate();
  page.field('Bot name').enter('Reader');
  await page.press('Get started');
  const {body} = await page.reply('create', {code: 'limit'}, 422);
  assert.match(page.text(), /20 Bots, the most an account can have\. Delete one, wait until it is gone/);
  assert.equal(page.hasButton('Stop retrying'), false);
  assert.equal(page.field('Bot name').value, 'Reader');
  await page.reply('options', OPTIONS);
  await page.press('Get started');
  const again = page.next('create').body;
  assert.notEqual(again.id, body.id);
  assert.equal(again.display_name, 'Reader');
});

test('a Bot that appears meanwhile, or the list of Bots, does not take the draft away', async () => {
  await page.openCreate();
  page.field('Bot name').enter('Reader');
  await page.press('Teal');
  await page.poll([ALDER]);
  assert.equal(page.field('Bot name').value, 'Reader');
  assert.equal(page.focused(), page.button('Teal'));
  await page.press('All Bots');
  await page.press('Create Bot');
  assert.equal(page.field('Bot name').value, 'Reader');
  assert.equal(page.button('Teal').ariaPressed, 'true');
});

test('after a success the chat opens, and a list from before the creation does not close it', async () => {
  await page.openCreate();
  await page.pass(3000);
  const older = page.next('bots');
  page.field('Bot name').enter('Reader');
  await page.press('Get started');
  await page.reply('create', MADE);
  assert.deepEqual((await page.reply('history', [])).body, MADE);
  assert.match(page.text(), /Hi, I am Reader/);
  older.resolve(answer([]));
  await settle();
  assert.match(page.text(), /Hi, I am Reader/);
  await page.poll([{...ALDER, ...MADE, display_name: 'Reader'}]);
  assert.match(page.text(), /Hi, I am Reader/);
  await page.press('All Bots');
  await page.press('Create Bot');
  assert.equal(page.field('Bot name').value, '', 'the next form is empty');
});

test('an account that is not enrolled is told so, and the notice survives the next list', async () => {
  await page.openCreate();
  await page.press('Get started');
  await page.reply('create', {code: 'no_access'}, 403);
  await page.poll([]);
  assert.match(page.alerts()[0].seen, /no access to Bots/);
  assert.ok(page.hasButton('Get started'));
});

/** Choose a file, and decide later when the browser has read it. */
async function choose(file = {size: 10, type: 'image/png'}) {
  let decoded;
  globalThis.createImageBitmap = () => new Promise(resolve => { decoded = () => resolve({width: 10, height: 20, close() {}}); });
  const field = page.root.all(element => element.type === 'file')[0];
  field.files = [file];
  void field.onchange();
  await settle();
  return async () => {
    decoded();
    await settle();
  };
}

test('a picture becomes the avatar, and nothing can be sent while it is read', async () => {
  await page.openCreate();
  const read = await choose();
  assert.equal(await page.press('Get started'), false);
  await read();
  await page.press('Get started');
  assert.match(page.next('create').body.policy.avatar, /^data:image\/jpeg;base64,/);
});

test('a file that is no picture, or a large one, is refused and keeps the avatar', async () => {
  await page.openCreate();
  await page.press('Pill');
  await page.press('Gray');
  for (const file of [{size: 10, type: 'text/html'}, {size: 6 * 1024 * 1024, type: 'image/png'}]) {
    await choose(file);
    assert.match(page.text(), /up to 5 MB/);
  }
  await page.press('Get started');
  assert.equal(page.next('create').body.policy.avatar, 'pill:gray');
});

test('a picture of an account that is gone does not reach the form of the next one', async () => {
  await page.openCreate();
  const read = await choose();
  await page.poll({}, 409);
  await page.poll([]);
  await read();
  assert.equal(page.all('img').length, 0);
  await page.reply('options', OPTIONS);
  await page.press('Get started');
  assert.doesNotMatch(page.next('create').body.policy.avatar, /^data/);
});

test('the form keeps the focus while the list is asked again', async () => {
  await page.openCreate([BIRCH]);
  await page.press('Red');
  const swatch = page.focused();
  await page.poll([BIRCH, ALDER]);
  assert.equal(page.focused(), swatch);
});

test('lists without a Bot do not disturb a creation that is on its way', async () => {
  await page.openCreate();
  page.field('Bot name').enter('Reader');
  await page.press('Get started');
  await page.poll([]);
  await page.poll([]);
  assert.equal(page.count('create'), 1, 'the request was not ended');
  await page.reply('create', MADE);
  assert.equal(page.count('history'), 1);
});

test('an answer that arrives after the page was left opens no chat', async () => {
  await page.openCreate([ALDER]);
  await page.press('Get started');
  const finish = page.slowly('create', MADE);
  await settle();
  await page.press('All Bots');
  await finish();
  assert.equal(page.calls('history'), 0);
  assert.equal(page.bots().length, 1);
});

test('a picture that is read after the form was left does not change what the form shows', async () => {
  await page.openCreate([ALDER]);
  await page.press('Pill');
  await page.press('Gray');
  const read = await choose();
  await page.press('All Bots');
  await page.press('Create Bot');
  await page.reply('options', OPTIONS);
  await read();
  await page.press('Get started');
  assert.equal(page.next('create').body.policy.avatar, 'pill:gray');
});
