import assert from 'node:assert/strict';
import {afterEach, beforeEach, test} from 'node:test';

import {ALDER, answer, BIRCH, settle, start, stop} from './harness.mjs';

const SCOPE = {bot: 'alder', route: 'r1', config_version: 'v1'};
const item = (id, state = 'planned', more = {}) => ({id, title: 'Item ' + id, state, prompt: state === 'needs_you' ? 'Why?' : null, revision: 1, created_at: 1, updated_at: 1, ...more});
const LOAD = 'Wake Bot and load Items';
let page;
beforeEach(async () => {
  page = start();
  await page.openBot(ALDER);
});
afterEach(() => stop(page));

const row = title => page.all('li', element => element.ariaLabel === title)[0];
const inRow = async (title, label) => {
  const pressed = row(title).all(element => element.tagName === 'BUTTON' && element.textContent === label)[0].press();
  await settle();
  return pressed;
};
async function load(...items) {
  await page.press('Items');
  await page.press(LOAD);
  await page.reply('items', {items});
}

test('nothing loads without a click', async () => {
  await page.press('Items');
  await page.pass(60000);
  await page.press('Items');
  await page.press('Items');
  assert.equal(page.calls('items') + page.calls('item'), 0);
  const button = page.button(LOAD);
  button.onclick();
  button.onclick();
  await settle();
  assert.equal(page.calls('items'), 1);
  assert.deepEqual(page.next('items').body, SCOPE);
});

test('Items stand in three groups, and closed ones have no actions', async () => {
  await load(item('a', 'needs_you'), item('b'), item('c', 'done', {updated_at: 1}), item('d', 'canceled', {updated_at: 2}));
  assert.deepEqual(page.all('section').map(section => section.all(element => element.tagName === 'LI').map(element => element.ariaLabel)), [['Item a'], ['Item b'], ['Item d', 'Item c']]);
  assert.match(row('Item a').seen, /Why\?/);
  assert.equal(row('Item c').all(element => element.tagName === 'BUTTON').length, 0);
});

test('a new Item is sent once with its own key, and appears', async () => {
  await load();
  page.field('New Item').enter(' Write ');
  await page.press('Create Item');
  void page.field('New Item').form().requestSubmit();
  await page.press('Reload Items');
  assert.equal(page.calls('item'), 1, 'one request at a time');
  assert.equal(page.calls('items'), 1);
  const {body} = await page.reply('item', {item: item('n', 'planned', {title: 'Write'})});
  assert.deepEqual({...body, key: ''}, {...SCOPE, action: 'create', key: '', title: 'Write'});
  assert.ok(row('Write'));
  assert.equal(page.field('New Item').value, '');
  page.field('New Item').enter('Write');
  await page.press('Create Item');
  assert.notEqual(page.next('item').body.key, body.key);
});

test('a move names the revision that is shown', async () => {
  await load(item('a', 'planned', {revision: 4}));
  await inRow('Item a', 'Start or resume');
  const {body} = await page.reply('item', {item: item('a', 'in_progress', {revision: 5})});
  assert.deepEqual({...body, key: ''}, {...SCOPE, action: 'move', key: '', id: 'a', revision: 4, state: 'in_progress'});
  assert.match(row('Item a').seen, /In progress/);
});

test('closing asks first, and the question belongs to the revision that was shown', async () => {
  await load(item('a', 'in_progress'));
  await inRow('Item a', 'Mark done…');
  assert.match(row('Item a').seen, /cannot be opened again/);
  assert.equal(page.calls('item'), 0);
  assert.ok(row('Item a').scrolled, 'the question is not left below the edge of the panel');
  await inRow('Item a', 'Keep open');
  await inRow('Item a', 'Mark done…');
  await page.press('Reload Items');
  await page.reply('items', {items: [item('a', 'in_progress', {revision: 2})]});
  assert.doesNotMatch(row('Item a').seen, /cannot be opened again/);
  await inRow('Item a', 'Mark done…');
  await inRow('Item a', 'Confirm: Done');
  assert.equal(page.next('item').body.revision, 2);
});

test('a question for the owner is sent with its text, and never empty', async () => {
  await load(item('a'));
  await inRow('Item a', 'Needs me…');
  const question = page.field('Question for you');
  assert.equal(page.focused(), question);
  question.enter('  ');
  assert.equal(await inRow('Item a', 'Save question'), false);
  question.enter(' Which one? ');
  await inRow('Item a', 'Save question');
  const {body} = await page.reply('item', {item: item('a', 'needs_you', {prompt: 'Which one?', revision: 2})});
  assert.deepEqual([body.state, body.prompt], ['needs_you', 'Which one?']);
  assert.match(row('Item a').seen, /Which one\?/);
});

for (const [name, status, body] of [['a desk that hangs', 504, {code: 'no_answer', error: 'no_answer', outcome: 'unknown'}], ['the limit of a proxy', 500, undefined], ['a network that broke', 'broken'],
  ['an answer that nobody can read', 200, {}], ['an answer about another Item', 200, {item: item('x', 'planned', {title: 'Other'})}], ['a session check that failed', 503, {code: 'unavailable', error: 'session', outcome: 'unknown'}]]) {
  test(`after ${name} only a click repeats the same request, and then the list is read again`, async () => {
    await load();
    page.field('New Item').enter('Write');
    await page.press('Create Item');
    const first = await page.reply('item', body, status);
    assert.match(page.text(), /was not confirmed and may already be saved/);
    assert.equal(page.focused(), page.button('Retry this change'));
    await page.pass(120000);
    assert.equal(page.calls('item'), 1);
    assert.equal(page.field('New Item').enter('x'), false, 'nothing else can be changed before that');
    await page.press('Retry this change');
    const second = await page.reply('item', {item: item('n', 'planned', {title: 'Write'})});
    assert.deepEqual(second.body, first.body);
    await page.reply('items', {items: [item('n', 'planned', {title: 'Write'})]});
    assert.ok(row('Write'));
  });
}

test('a request without an answer ends after a minute and counts as unknown', async () => {
  await load();
  page.field('New Item').enter('Write');
  await page.press('Create Item');
  await page.pass(59000);
  assert.match(page.text(), /Waiting for the Bot/);
  await page.pass(1000);
  assert.match(page.text(), /was not confirmed/);
});

test('a change that surely was not stored says so, and an uncertain one stays uncertain', async () => {
  const away = {code: 'unavailable', error: 'unavailable', outcome: 'unchanged'};
  await load();
  page.field('New Item').enter('Write');
  await page.press('Create Item');
  await page.reply('item', away, 503);
  assert.match(page.text(), /nothing was saved/);
  await page.press('Retry this change');
  await page.reply('item', undefined, 500);
  await page.press('Retry this change');
  await page.reply('item', away, 503);
  assert.match(page.text(), /may already be saved/);
  await page.press('Retry this change');
  await page.reply('item', {code: 'invalid', error: 'invalid', outcome: 'unchanged'}, 400);
  assert.match(page.text(), /may already be saved/);
});

test('giving up a change frees the panel, and an uncertain title does not stay to be sent twice', async () => {
  await load();
  page.field('New Item').enter('Write');
  await page.press('Create Item');
  await page.reply('item', undefined, 500);
  await page.press('Stop retrying');
  assert.equal(page.field('New Item').value, '');
  assert.equal(page.field('New Item').enter('Another'), true);
});

test('a change that the Bot refused shows the reason and the current Items', async () => {
  await load(item('a'));
  await inRow('Item a', 'Start or resume');
  await page.reply('item', {code: 'conflict', error: 'refused', outcome: 'unchanged', message: 'revision is 7'}, 409);
  await page.reply('items', {items: [item('a', 'waiting', {revision: 7})]});
  assert.match(page.text(), /refused this change[^]*Reason: revision is 7/);
  assert.match(row('Item a').seen, /Waiting/);
  assert.equal(page.hasButton('Retry this change'), false);
});

const CHANGED = /its Items were closed here/;
for (const [name, bot] of [['its settings', {config_version: 'v2'}], ['its authorization', {held: true}]]) {
  test(`Items close when the Bot changed ${name}, and a late answer does not bring them back`, async () => {
    await load(item('a'));
    page.field('New Item').enter('Write');
    await page.press('Create Item');
    const late = page.next('item');
    await page.poll([{...ALDER, ...bot}, BIRCH]);
    assert.ok(late.signal.aborted);
    late.resolve(answer({item: item('n', 'planned', {title: 'Write'})}));
    await settle();
    assert.match(page.text(), CHANGED);
    assert.doesNotMatch(page.text(), /Item a|Write/);
    assert.equal(page.hasButton('Retry this change'), false);
    await page.press(LOAD);
    assert.equal(page.next('items').body.config_version, bot.config_version ?? 'v1');
    assert.doesNotMatch(page.text(), CHANGED);
  });
}

test('a poll that changes nothing keeps the Items, an open question and the focus', async () => {
  await load(item('a'));
  await inRow('Item a', 'Needs me…');
  page.field('Question for you').enter('Which');
  await page.poll([{...ALDER, phase: 'active'}, BIRCH]);
  assert.equal(page.field('Question for you').value, 'Which');
  assert.equal(page.focused(), page.field('Question for you'));
});

test('a stale selection closes the Items and asks for the Bot again', async () => {
  await load(item('a'));
  await inRow('Item a', 'Start or resume');
  await page.reply('item', {code: 'stale', error: 'stale_selection', outcome: 'unchanged'}, 412);
  assert.match(page.text(), CHANGED);
  assert.doesNotMatch(page.text(), /Item a/);
  await page.reply('bots', [{...ALDER, config_version: 'v2'}, BIRCH]);
  assert.match(page.text(), CHANGED);
});

test('an owner that the Host cannot verify hides the Items and not the page', async () => {
  await load(item('a'));
  await page.press('Reload Items');
  await page.reply('items', {code: 'no_access', error: 'owner', outcome: 'unchanged'}, 403);
  assert.match(page.text(), /could not verify the owner/);
  assert.doesNotMatch(page.text(), /Item a/);
  assert.ok(page.composer());
});

test('a list that cannot be read again stays and says that it is old', async () => {
  await load(item('a'));
  await page.press('Reload Items');
  await page.reply('items', {code: 'unavailable', error: 'unavailable', outcome: 'unchanged'}, 503);
  assert.match(page.text(), /may be out of date/);
  assert.ok(row('Item a'));
});

test('a blocked Bot cannot be asked', async () => {
  await load(item('a'));
  await page.poll([{...ALDER, phase: 'blocked'}, BIRCH]);
  assert.equal(await page.press('Reload Items'), false);
  assert.equal(await inRow('Item a', 'Start or resume'), false);
  void page.field('New Item').form().requestSubmit();
  await settle();
  assert.equal(page.calls('item'), 0);
});

const reopen = async (bots = [ALDER, BIRCH]) => {
  await page.press('All Bots');
  await page.poll(bots);
  page.bots()[0].press();
  await page.reply('history', []);
};
for (const [name, before] of [['has no answer yet', async () => undefined], ['has no sure result', () => page.reply('item', undefined, 500)]]) {
  test(`a change that ${name} is offered again with its key after the chat was left`, async () => {
    await load();
    page.field('New Item').enter('Write');
    await page.press('Create Item');
    const {body} = page.sent.findLast(({operation}) => operation === 'item');
    await before();
    await reopen();
    assert.match(page.text(), /Create Item: Write/);
    assert.match(page.text(), /may already be saved/);
    assert.equal(page.calls('item'), 1, 'only a click sends it again');
    assert.equal(page.calls('items'), 1);
    await page.press('Retry this change');
    assert.deepEqual((await page.reply('item', {item: item('n', 'planned', {title: 'Write'})})).body, body);
    await page.reply('items', {items: [item('n', 'planned', {title: 'Write'})]});
    assert.ok(row('Write'));
    await reopen();
    assert.doesNotMatch(page.text(), /may already be saved/);
  });
}

test('a change that was left names its Item, and can be given up', async () => {
  await load(item('a'));
  await inRow('Item a', 'Start or resume');
  await reopen();
  assert.match(page.text(), /Item a → /);
  await page.press('Stop retrying');
  assert.equal(page.focused(), page.button(LOAD));
  await reopen();
  assert.doesNotMatch(page.text(), /may already be saved/);
});

test('a change that was left is not sent to another version of the Bot', async () => {
  await load();
  page.field('New Item').enter('Write');
  await page.press('Create Item');
  await reopen([{...ALDER, config_version: 'v2'}, BIRCH]);
  assert.equal(page.hasButton('Retry this change'), false);
  assert.match(page.text(), /not confirmed may already be saved/);
  await reopen([{...ALDER, config_version: 'v2'}, BIRCH]);
  assert.doesNotMatch(page.text(), /may already be saved/);
});

test('the button of the Items tells whether they are open', async () => {
  assert.equal(page.button('Items').ariaExpanded, 'false');
  await page.press('Items');
  assert.equal(page.button('Items').ariaExpanded, 'true');
});

test('an older answer to a repeated change does not replace a newer Item', async () => {
  await load(item('a'));
  await inRow('Item a', 'Start or resume');
  await page.reply('item', undefined, 500);
  await page.press('Reload Items');
  await page.reply('items', {items: [item('a', 'done', {revision: 3})]});
  await page.press('Retry this change');
  await page.reply('item', {item: item('a', 'in_progress', {revision: 2})});
  assert.equal(row('Item a').all(element => element.className === 'badge')[0].textContent, 'Done');
});

test('a change is not offered again if the authorization of the Bot ended after the chat was left', async () => {
  await load();
  page.field('New Item').enter('Write');
  await page.press('Create Item');
  await page.press('All Bots');
  await page.poll([{...ALDER, held: true}, BIRCH]);
  await page.poll([ALDER, BIRCH]);
  page.bots()[0].press();
  await page.reply('history', []);
  assert.equal(page.hasButton('Retry this change'), false);
  assert.match(page.text(), /not confirmed may already be saved/);
});
