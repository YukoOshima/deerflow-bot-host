import assert from 'node:assert/strict';
import {afterEach, beforeEach, test} from 'node:test';

import {ALDER, answer, BIRCH, OPTIONS, settle, start, stop} from './harness.mjs';

let page;
beforeEach(() => { page = start(); });
afterEach(() => stop(page));
const advanced = () => page.all('details')[0].open === true;
const save = () => page.press('Save changes');

test('a save sends the version that was opened and the whole profile, once, and opens the chat', async () => {
  await page.openSettings();
  page.field('Bot name').enter(' Reader ');
  page.field('Instructions').enter('new rules');
  await page.press('Pink');
  page.all('details')[0].open = true;
  await page.check('Write files', true);
  await page.check('Translation', true);
  await page.check('Skill One', true);
  await page.check('Tool A', true);
  const model = page.field('Model');
  model.value = 'deerflow:m2';
  model.onchange();
  await save();
  void page.button('Saving…').form().requestSubmit();
  await settle();
  assert.equal(page.calls('update'), 1);
  assert.deepEqual((await page.reply('update', {bot: 'alder', route: 'r1'})).body, {bot: 'alder', route: 'r1', config_version: 'v1', display_name: 'Reader', instructions: 'new rules',
    policy: {avatar: 'drop:pink', model: 'deerflow:m2', skills: ['translate', 'skill:s1'], tools: ['read_file', 'write_file'], mcp: ['mcp_a']}});
  await page.reply('history', []);
  assert.match(page.text(), /Hi, I am Reader/);
});

test('only a stopped Bot, or a blocked one that the Host lets go, can be saved', async () => {
  await page.openSettings({...ALDER, phase: 'active'});
  assert.match(page.text(), /goes to sleep/);
  assert.equal(await save(), false);
  void page.button('Save changes').form().requestSubmit();
  await settle();
  assert.equal(page.calls('update'), 0);
  await page.poll([{...ALDER, phase: 'blocked'}, BIRCH]);
  assert.match(page.text(), /paused by an error/);
  assert.equal(await save(), false);
  await page.poll([{...ALDER, phase: 'blocked', editable_blocked: true}, BIRCH]);
  assert.match(page.text(), /stopped after an error/);
  await page.poll([ALDER, BIRCH]);
  assert.doesNotMatch(page.text(), /goes to sleep/);
  assert.equal(await save(), true);
});

test('a poll keeps the draft, the focus and the open part', async () => {
  await page.openSettings();
  const picker = page.root.querySelector('.picker');
  assert.equal(picker.querySelectorAll('svg.face.still').length, 6);
  const preview = picker.querySelector('svg.face:not(.still)');
  assert.ok(preview);
  const name = page.field('Bot name');
  name.focus();
  name.enter('Draft');
  page.all('details')[0].open = true;
  await page.poll([{...ALDER, phase: 'active'}, BIRCH]);
  assert.equal(page.root.querySelector('svg.face:not(.still)'), preview);
  assert.equal(name.value, 'Draft');
  assert.equal(page.focused(), name);
  assert.ok(advanced());
});

test('a stale version keeps the draft, blocks saving and offers the current settings', async () => {
  await page.openSettings();
  page.field('Instructions').enter('my draft');
  await save();
  await page.reply('update', {code: 'stale'}, 412);
  assert.match(page.text(), /changed after you opened them/);
  assert.equal(page.field('Instructions').value, 'my draft');
  assert.equal(await save(), false);
  const changed = {...ALDER, instructions: 'their rules', config_version: 'v2'};
  await page.press('Discard draft and load current settings');
  await page.reply('bots', [ALDER, BIRCH]); // asked for right after the refusal, before the click
  await page.reply('bots', [changed, BIRCH]);
  await page.reply('options', OPTIONS);
  assert.equal(page.field('Instructions').value, 'their rules');
  await save();
  assert.equal(page.next('update').body.config_version, 'v2');
});

test('a change by another editor is noticed before saving, and a reload that fails keeps the draft', async () => {
  await page.openSettings();
  page.field('Instructions').enter('my draft');
  await page.poll([{...ALDER, config_version: 'v2'}, BIRCH]);
  assert.match(page.text(), /changed after you opened them/);
  assert.equal(await save(), false);
  await page.press('Discard draft and load current settings');
  await page.reply('bots', {code: 'unavailable'}, 503);
  assert.equal(page.field('Instructions').value, 'my draft');
  assert.ok(page.button('Discard draft and load current settings').press());
});

test('a save without a known end says so, keeps the draft and checks the list', async () => {
  await page.openSettings();
  page.field('Instructions').enter('my draft');
  await save();
  await page.reply('update', {code: 'no_answer'}, 504);
  assert.match(page.text(), /Could not confirm changes/);
  assert.equal(page.field('Instructions').value, 'my draft');
  assert.equal(page.count('bots'), 1);
});

test('a Bot without a version cannot be saved', async () => {
  const {config_version: _, ...old} = ALDER;
  await page.openSettings(old);
  assert.match(page.text(), /cannot detect changes/);
  assert.equal(await save(), false);
});

test('choices that the Host no longer offers block saving, open the advanced part once, and can be removed together', async () => {
  const policy = {...ALDER.policy, skills: ['plan', 'skill:gone'], tools: ['read_file', 'old_tool'], mcp: ['mcp_gone', 'mcp_a']};
  await page.openSettings({...ALDER, policy});
  assert.ok(advanced());
  assert.match(page.text(), /skill:gone, old_tool, mcp_gone/);
  assert.equal(await save(), false);
  page.all('details')[0].open = false;
  await page.poll([{...ALDER, policy, phase: 'active'}, BIRCH]);
  await page.poll([{...ALDER, policy}, BIRCH]);
  assert.equal(advanced(), false, 'the user closed it');
  await page.press('Remove unavailable selections');
  await save();
  assert.deepEqual(page.next('update').body.policy, {...policy, skills: ['plan'], tools: ['read_file'], mcp: ['mcp_a']});
});

test('a model that is gone blocks saving until another one is chosen', async () => {
  await page.openSettings({...ALDER, policy: {...ALDER.policy, model: 'deerflow:gone'}});
  assert.match(page.text(), /Unavailable · deerflow:gone/);
  assert.equal(await save(), false);
  const model = page.field('Model');
  model.value = 'default';
  model.onchange();
  await save();
  assert.equal(page.next('update').body.policy.model, 'default');
});

test('choices from a catalog that did not load are unverified: they stay, block saving, and leave one by one or after a retry', async () => {
  const policy = {...ALDER.policy, model: 'deerflow:m1', skills: ['skill:s1'], mcp: ['mcp_a']};
  const down = {...OPTIONS, models: [], marketplace: [], mcp: [], unavailable: ['models', 'marketplace', 'mcp']};
  await page.openSettings({...ALDER, policy}, down);
  assert.match(page.text(), /unverified selections before saving: deerflow:m1, skill:s1, mcp_a/);
  assert.match(page.text(), /DeerFlow models, DeerFlow skills, MCP tools/);
  assert.equal(page.hasButton('Remove unavailable selections'), false);
  assert.equal(await save(), false);
  await page.press('Remove unverified selection: mcp_a');
  assert.doesNotMatch(page.text(), /mcp_a/);
  page.field('Instructions').enter('my draft');
  await page.press('Retry');
  await page.reply('options', OPTIONS);
  assert.equal(page.field('Instructions').value, 'my draft');
  await save();
  assert.deepEqual(page.next('update').body.policy, {...policy, mcp: []});
});

test('options that cannot be read again leave the draft and block saving', async () => {
  await page.openSettings(ALDER, {...OPTIONS, unavailable: ['mcp']});
  page.field('Instructions').enter('my draft');
  await page.press('Retry');
  await page.reply('options', {code: 'unavailable'}, 503);
  assert.equal(page.field('Instructions').value, 'my draft');
  assert.equal(await save(), false);
});

test('more than 64 choices of a kind cannot be saved', async () => {
  const marketplace = Array.from({length: 65}, (_, index) => ({id: 's' + index, label: 'Skill ' + index, description: ''}));
  await page.openSettings({...ALDER, policy: {...ALDER.policy, skills: marketplace.map(({id}) => 'skill:' + id)}}, {...OPTIONS, marketplace});
  assert.match(page.text(), /up to 64/);
  assert.equal(await save(), false);
  await page.check('Skill 7', false);
  assert.equal(await save(), true);
});

test('a search shows the matches, keeps every choice, and Enter in it saves nothing', async () => {
  await page.openSettings({...ALDER, policy: {...ALDER.policy, mcp: ['mcp_a']}}, {...OPTIONS, mcp: [...OPTIONS.mcp, {id: 'mcp_b', label: 'Tool B', server: 'Other'}]});
  page.all('details')[0].open = true;
  const search = page.field('Search servers or tools…');
  search.enter('other');
  assert.doesNotMatch(page.text(), /Tool A/);
  let stopped = false;
  search.onkeydown({key: 'Enter', preventDefault() { stopped = true; }});
  assert.ok(stopped);
  await page.check('Tool B', true);
  search.enter('nothing');
  assert.match(page.text(), /No matches found/);
  await save();
  assert.deepEqual(page.next('update').body.policy.mcp, ['mcp_a', 'mcp_b']);
});

test('a deletion needs a confirmation, is sent once, and leads to the list', async () => {
  await page.openSettings();
  await page.press('Delete Bot');
  assert.match(page.text(), /cannot be undone/);
  assert.equal(page.focused(), page.button('Cancel'));
  await page.press('Cancel');
  assert.equal(page.calls('delete'), 0);
  await page.press('Delete Bot');
  const confirm = page.button('Permanently delete');
  confirm.press();
  void confirm.onclick();
  await settle();
  assert.equal(page.calls('delete'), 1);
  await page.reply('delete', {deleting: 'alder'});
  assert.match(page.bots()[0].seen, /Deleting/);
  assert.equal(page.bots()[0].press(), false);
  await page.poll([BIRCH]);
  assert.equal(page.bots().length, 1);
  assert.equal(page.alerts().length, 0);
});

test('a deletion without a known end keeps the draft and says so', async () => {
  await page.openSettings();
  page.field('Instructions').enter('my draft');
  await page.press('Delete Bot');
  await page.press('Permanently delete');
  await page.reply('delete', {code: 'no_answer'}, 504);
  assert.match(page.text(), /Deletion not confirmed/);
  assert.equal(page.field('Instructions').value, 'my draft');
});

test('settings that were left take no late answer', async () => {
  await page.openSettings();
  await save();
  const late = page.next('update');
  await page.press('All Bots');
  late.resolve(answer({bot: 'alder', route: 'r1'}));
  await settle();
  assert.equal(page.bots().length, 2);
});

test('a Bot that another page deletes closes its settings', async () => {
  await page.openSettings();
  await page.poll([BIRCH]);
  assert.match(page.text(), /no longer available/);
  assert.equal(page.hasButton('Save changes'), false);
});

test('a save or a deletion that the Host could not take says so, keeps the draft and can be repeated', async () => {
  await page.openSettings();
  page.field('Instructions').enter('my draft');
  await save();
  const first = await page.reply('update', {code: 'unavailable'}, 503);
  assert.match(page.text(), /Bot Host is not available\./);
  assert.doesNotMatch(page.text(), /Could not confirm changes/);
  await save();
  const second = await page.reply('update', undefined, 503);
  assert.deepEqual(second.body, first.body);
  assert.match(page.text(), /Could not confirm changes/, 'a proxy knows nothing about the change');
  await page.press('Delete Bot');
  await page.press('Permanently delete');
  await page.reply('delete', {code: 'unavailable'}, 503);
  assert.match(page.text(), /Bot Host is not available\./);
  assert.doesNotMatch(page.text(), /Deletion not confirmed/);
  await page.press('Permanently delete');
  assert.equal(page.calls('delete'), 2);
  assert.equal(page.field('Instructions').value, 'my draft');
});

test('a save whose answer was lost shows the stored version as a change, so the old draft cannot overwrite it', async () => {
  await page.openSettings();
  await save();
  await page.reply('update', {code: 'no_answer'}, 504);
  await page.reply('bots', [{...ALDER, config_version: 'v2'}, BIRCH]);
  assert.match(page.text(), /changed after you opened them/);
  assert.equal(await save(), false);
});

const reopen = async (bot = ALDER) => {
  await page.press('All Bots');
  await page.poll([bot, BIRCH]);
  page.bots()[0].press();
  await page.reply('history', []);
  await page.press('Bot settings');
  await page.reply('options', OPTIONS);
};

test('a draft comes back after the settings were left, and is gone after it was saved or discarded', async () => {
  await page.openSettings();
  assert.equal(page.hasButton('Discard changes'), false);
  page.field('Instructions').enter('my draft');
  await page.press('Teal');
  await reopen();
  assert.equal(page.field('Instructions').value, 'my draft');
  assert.match(page.text(), /unsaved changes/);
  await page.press('Discard changes');
  await page.reply('options', OPTIONS);
  assert.equal(page.field('Instructions').value, 'private rules');
  page.field('Instructions').enter('second');
  await save();
  await page.reply('update', {bot: 'alder', route: 'r1'});
  await reopen({...ALDER, instructions: 'second', config_version: 'v2'});
  assert.equal(page.hasButton('Discard changes'), false);
  assert.equal(page.field('Instructions').value, 'second');
  assert.doesNotMatch(page.text(), /changed after you opened them/);
});

test('a draft of an older version comes back and cannot be saved over the newer settings', async () => {
  await page.openSettings();
  page.field('Instructions').enter('my draft');
  await reopen({...ALDER, instructions: 'their rules', config_version: 'v2'});
  assert.equal(page.field('Instructions').value, 'my draft');
  assert.match(page.text(), /changed after you opened them/);
  assert.equal(await save(), false);
  assert.equal(page.calls('update'), 0);
});

test('a draft of an account that is gone does not come back', async () => {
  await page.openSettings();
  page.field('Instructions').enter('my draft');
  await page.poll({code: 'session'}, 403);
  await page.poll([ALDER, BIRCH]);
  page.bots()[0].press();
  await page.reply('history', []);
  await page.press('Bot settings');
  await page.reply('options', OPTIONS);
  assert.equal(page.field('Instructions').value, 'private rules');
});

test('a Bot is not deleted while its settings are saved, and not saved while it is deleted', async () => {
  await page.openSettings();
  await page.press('Delete Bot');
  const remove = page.button('Permanently delete');
  await save();
  assert.equal(remove.press(), false);
  void remove.onclick();
  await settle();
  assert.equal(page.calls('delete'), 0);
  await page.reply('update', {code: 'unavailable'}, 503);
  await page.press('Permanently delete');
  assert.equal(await save(), false);
  await page.root.all(element => element.tagName === 'FORM' && element.checkVisibility())[0].requestSubmit();
  assert.equal(page.calls('update'), 1);
  assert.equal(page.calls('delete'), 1);
});

test('a save that failed gives the focus back', async () => {
  await page.openSettings();
  await save();
  await page.reply('update', undefined, 500);
  assert.equal(page.focused(), page.button('Save changes'));
});

test('the tools of a server are one named group', async () => {
  await page.openSettings();
  await page.all('summary')[0].parentNode && Object.assign(page.all('details')[0], {open: true});
  const [group] = page.root.all(element => element.role === 'group');
  assert.equal(group.ariaLabel, 'Server');
  assert.equal(group.all(element => element.tagName === 'INPUT').length, 1);
});
