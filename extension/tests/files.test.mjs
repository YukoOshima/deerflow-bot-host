import assert from 'node:assert/strict';
import {resolveObjectURL} from 'node:buffer';
import {afterEach, beforeEach, test} from 'node:test';

import {downloads} from './dom.mjs';
import {ALDER, answer, BIRCH, LOST, settle, start, stop} from './harness.mjs';

const REPORT = {path: 'outputs/report.md', size: 2048, modified: 1798500000};
const NOTE = {path: 'workspace/deep/note.txt', size: 12, modified: 1798400000};
const TURN = {seq: 1, text: 'write it', reply: 'See /mnt/user-data/outputs/report.md', run_id: 'run-1'};
const file = (path, content) => ({path, content: Buffer.from(content).toString('base64')});
let page;
beforeEach(() => {
  page = start();
  downloads.length = 0;
});
afterEach(() => stop(page));
const viewer = () => page.root.all(element => element.tagName === 'DIALOG')[0];
const inside = tag => viewer().all(element => element.tagName === tag);
const openReport = async () => {
  await page.openBot(ALDER, TURN);
  await page.press('/mnt/user-data/outputs/report.md');
};

test('the list loads when it is opened, and again when a turn ends', async () => {
  const waiting = {...TURN, reply: null};
  await page.openBot(ALDER, waiting);
  assert.equal(page.calls('files'), 0);
  await page.press('Files');
  assert.deepEqual((await page.reply('files', {files: [REPORT, NOTE], more: true})).body, {bot: 'alder', route: 'r1'});
  assert.match(page.text(), /report\.md[^]*outputs · 2 KB[^]*note\.txt[^]*workspace\/deep · 12 B/);
  assert.match(page.text(), /Only the newest/);
  await page.pass(2000);
  await page.reply('history', [waiting]);
  assert.equal(page.calls('files'), 1);
  await page.pass(2000);
  await page.reply('history', [TURN]);
  await page.reply('files', {files: [], more: false});
  assert.match(page.text(), /No files yet/);
  await page.pass(2000);
  await page.reply('history', [TURN]);
  assert.equal(page.calls('files'), 2);
  await page.press('Files');
  assert.doesNotMatch(page.text(), /No files yet/);
});

test('a file of a reply opens on top of the chat, with its Markdown and links to other files', async () => {
  await openReport();
  assert.ok(viewer().open);
  assert.equal(page.focused().textContent, 'report.md');
  assert.deepEqual((await page.reply('file', file('outputs/report.md', '# Title\n\n/mnt/user-data/workspace/note.txt'))).body, {bot: 'alder', route: 'r1', path: 'outputs/report.md'});
  assert.equal(inside('H3')[0].textContent, 'Title');
  await page.press('/mnt/user-data/workspace/note.txt');
  await page.reply('file', file('workspace/note.txt', '# plain <b>'));
  assert.equal(inside('PRE')[0].textContent, '# plain <b>');
  await page.press('Close');
  assert.ok(!viewer().open && !inside('PRE').length);
});

test('a download has the exact bytes and never opens as a page', async () => {
  await page.openBot(ALDER, {...TURN, reply: '/mnt/user-data/outputs/a.html'});
  await page.press('/mnt/user-data/outputs/a.html');
  assert.ok(!page.hasButton('Download'));
  await page.reply('file', file('outputs/a.html', '<script>x</script>'));
  assert.equal(inside('PRE')[0].textContent, '<script>x</script>');
  await page.press('Download');
  const [{name, address}] = downloads;
  assert.equal(name, 'a.html');
  const blob = resolveObjectURL(address);
  assert.equal(blob.type, 'application/octet-stream');
  assert.equal(await blob.text(), '<script>x</script>');
  await page.pass(60000);
  assert.equal(resolveObjectURL(address), undefined);
});

test('leaving the chat takes back a download address at once', async () => {
  await openReport();
  await page.reply('file', file('outputs/report.md', 'private'));
  await page.press('Download');
  assert.ok(resolveObjectURL(downloads[0].address));
  page.close();
  assert.equal(resolveObjectURL(downloads[0].address), undefined);
});

test('a picture is shown, other bytes are only offered, and a long text is cut', async () => {
  await page.openBot(ALDER);
  await page.press('Files');
  await page.reply('files', {files: ['a.PNG', 'b.svg', 'c.bin', 'd.txt'].map(name => ({...NOTE, path: 'outputs/' + name})), more: false});
  const open = async (name, content) => {
    page.all('button', element => element.textContent.startsWith(name))[0].press();
    await page.reply('file', {path: 'outputs/' + name, content: Buffer.from(content).toString('base64')});
  };
  await open('a.PNG', [1, 2]);
  assert.match(inside('IMG')[0].src, /^blob:/);
  inside('IMG')[0].onerror();
  assert.match(viewer().seen, /no preview/);
  viewer().close();
  await open('b.svg', '<svg onload="x"/>');
  assert.ok(!inside('IMG').length && inside('PRE').length);
  viewer().close();
  for (const bytes of [[0xff, 0xfe, 1], [65, 0, 66]]) {
    await open('c.bin', bytes);
    assert.ok(/no preview/.test(viewer().seen) && page.hasButton('Download') && !inside('PRE').length);
    viewer().close();
  }
  await open('d.txt', 'x'.repeat(200001));
  assert.equal(inside('PRE')[0].textContent.length, 200000);
  assert.match(viewer().seen, /Showing the beginning/);
});

for (const [status, body, said] of [[404, {code: 'missing'}, /not there any more/], [413, {code: 'large'}, /larger than 5 MB/], [501, {code: 'unsupported'}, /cannot show files/],
  [503, {code: 'unavailable'}, /Could not load this file/], [200, {path: 'outputs/other.md', content: ''}, /Could not load this file/], [200, {path: 'outputs/report.md', content: '*'}, /Could not load this file/]]) {
  test(`a file that does not come says why: ${status} ${JSON.stringify(body)}`, async () => {
    await openReport();
    await page.reply('file', body, status);
    assert.match(viewer().seen, said);
    assert.ok(!page.hasButton('Download') && page.composer());
  });
}

test('a Host without files, or one that fails, says so in the list and the chat goes on', async () => {
  await page.openBot();
  await page.press('Files');
  await page.reply('files', {code: 'unavailable'}, 503);
  assert.match(page.text(), /Could not load the files/);
  await page.press('Reload files');
  await page.reply('files', {code: 'unsupported'}, 404);
  assert.match(page.text(), /cannot show files here/);
  await page.press('Reload files');
  await page.reply('files', {files: [NOTE], more: false});
  assert.doesNotMatch(page.text(), /cannot show files here/);
  assert.match(page.text(), /note\.txt/);
});

test('a late file never replaces the one that was asked for last, and none comes after closing', async () => {
  await page.openBot(ALDER, {...TURN, reply: '/mnt/user-data/outputs/one.txt /mnt/user-data/outputs/two.txt'});
  await page.press('/mnt/user-data/outputs/one.txt');
  const one = page.next('file');
  await page.press('/mnt/user-data/outputs/two.txt');
  await page.reply('file', file('outputs/two.txt', 'second'));
  one.resolve(answer(file('outputs/one.txt', 'first')));
  await settle();
  assert.equal(inside('PRE')[0].textContent, 'second');
  await page.press('Close');
  await page.press('/mnt/user-data/outputs/one.txt');
  const late = page.next('file');
  await page.press('Close');
  late.resolve(answer(file('outputs/one.txt', 'first')));
  await settle();
  assert.ok(!viewer().open && !inside('PRE').length);
});

test('an older list cannot replace a newer one', async () => {
  await page.openBot();
  await page.press('Files');
  const older = page.next('files');
  await page.press('Reload files');
  await page.reply('files', {files: [REPORT], more: false});
  older.resolve(answer({files: [NOTE], more: false}));
  await settle();
  assert.match(page.text(), /report\.md/);
  assert.doesNotMatch(page.text(), /note\.txt/);
});

test('the reply takes the place of the waiting text', async () => {
  await page.openBot(ALDER, {...TURN, reply: null});
  assert.match(page.text(), /Waiting for a reply/);
  await page.pass(2000);
  await page.reply('history', [TURN]);
  assert.doesNotMatch(page.text(), /Waiting for a reply/);
});

test('leaving the chat ends its file requests and shows nothing of it in the next one', async () => {
  await openReport();
  const {signal} = page.next('file');
  await page.press('All Bots');
  assert.ok(signal.aborted);
  page.bots().find(button => button.seen.includes(BIRCH.display_name)).press();
  await page.reply('history', []);
  assert.doesNotMatch(page.text(), /report/);
  await page.press('Files');
  assert.deepEqual((await page.reply('files', {files: [], more: false})).body, {bot: 'birch', route: 'r2'});
});

for (const [name, status, body] of LOST) {
  test(`${name} takes the open file away`, async () => {
    await openReport();
    await page.reply('file', body, status);
    assert.equal(viewer(), undefined);
    assert.doesNotMatch(page.text(), /report/);
  });
}
