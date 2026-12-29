import assert from 'node:assert/strict';
import {afterEach, beforeEach, mock, test} from 'node:test';
import {setImmediate} from 'node:timers/promises';

import {mount} from '../deerflow_extension_bots/static/page.mjs';

/** As much of the DOM as the page uses. */
class Element {
  children = [];
  hidden = false;
  get firstChild() { return this.children[0]; }
  get textContent() { return this.children.map(child => typeof child === 'string' ? child : child.textContent).join(''); }
  set textContent(value) { this.children = value ? [value] : []; }
  append(...children) { this.children.push(...children); }
  replaceChildren(...children) { this.children = children; }
  all(found = () => true) {
    const elements = this.children.filter(child => typeof child !== 'string');
    return elements.flatMap(child => [...found(child) ? [child] : [], ...child.all(found)]);
  }
  requestSubmit() { return this.onsubmit({preventDefault() {}}); }
}

const ALDER = {bot: 'alder', route: 'r1', display_name: 'Alder', phase: 'active'};
const answer = (body, status = 200) => new Response(JSON.stringify(body), {status});
const settle = async () => { for (let turn = 0; turn < 5; turn += 1) await setImmediate(); };
let page;

/** Mount the page. Each request waits in `waiting` until the test answers it. */
function open() {
  const root = new Element();
  const abort = new AbortController();
  const waiting = [];
  const context = {locale: 'en', signal: abort.signal, requestBackend: (path, {body, signal}) => new Promise((resolve, reject) => {
    signal.addEventListener('abort', () => reject(signal.reason), {once: true});
    waiting.push({operation: path.split('/').pop(), body: JSON.parse(body), signal, resolve});
  })};
  const surface = mount(root, context);
  return {
    root, waiting,
    close() { abort.abort(); surface.dispose(); },
    next(operation) {
      const at = waiting.findIndex(request => request.operation === operation);
      assert.notEqual(at, -1, 'no request for ' + operation);
      return waiting.splice(at, 1)[0];
    },
    async reply(operation, body, status) {
      this.next(operation).resolve(answer(body, status));
      await settle();
    },
    bots: () => root.all(element => element.className === 'bot'),
    async openBot(...turns) {
      await this.reply('bots', [ALDER]);
      this.bots()[0].onclick();
      await this.reply('history', turns);
    },
  };
}

beforeEach(() => {
  mock.timers.enable({apis: ['setTimeout']});
  globalThis.document = {createElement: () => new Element()};
  page = open();
});
afterEach(() => {
  page.close();
  mock.timers.reset();
  delete globalThis.document;
});

test('a list that was asked for before a refusal does not come back', async () => {
  await page.openBot({seq: 1, text: 'private question', reply: 'private answer', run_id: 'run-1'});
  assert.match(page.root.textContent, /private answer/);
  mock.timers.tick(3000);
  const late = page.next('bots');
  await page.reply('history', {detail: 'Account changed'}, 409);
  assert.match(page.root.textContent, /your account changed/);
  late.resolve(answer([ALDER]));
  await settle();
  assert.doesNotMatch(page.root.textContent, /Alder|private/);
  assert.match(page.root.textContent, /your account changed/);

  mock.timers.tick(3000);
  await page.reply('bots', [ALDER]);
  assert.match(page.root.textContent, /Alder/, 'the page recovers when its account is back');
});

test('an older history cannot replace a newer one', async () => {
  await page.openBot({seq: 1, text: 'first', reply: 'done', run_id: 'run-1'});
  mock.timers.tick(2000);
  const older = page.next('history');
  const form = page.root.all(element => element.onsubmit)[0];
  form.children[0].value = 'second';
  void form.requestSubmit();
  await settle();
  await page.reply('send', {bot: 'alder', seq: 2}, 202);
  await page.reply('history', [{seq: 2, text: 'second', reply: 'final answer', run_id: 'run-2'}]);
  older.resolve(answer([{seq: 2, text: 'second', reply: null, run_id: 'run-2'}]));
  await settle();
  assert.match(page.root.textContent, /final answer/);
  assert.ok(!page.waiting.some(request => request.operation === 'stream'));
  mock.timers.tick(2000);
  assert.equal(page.waiting.filter(request => request.operation === 'history').length, 1);
});

test('a Bot that looks like the one before it opens its own chat', async () => {
  await page.reply('bots', [ALDER]);
  const [before] = page.bots();
  mock.timers.tick(3000);
  await page.reply('bots', [ALDER]);
  assert.equal(page.bots()[0], before, 'an unchanged list keeps its elements and the focus');
  mock.timers.tick(3000);
  await page.reply('bots', [{...ALDER, bot: 'other', route: 'r2'}]);
  page.bots()[0].onclick();
  assert.deepEqual(page.next('history').body, {bot: 'other', route: 'r2'});
});

test('a closed page leaves no timer, also while two turns wait to join again', async () => {
  const timers = new Set();
  const {setTimeout: start, clearTimeout: stop} = globalThis;
  mock.method(globalThis, 'setTimeout', (run, ...rest) => {
    const timer = start(() => { timers.delete(timer); run(); }, ...rest);
    timers.add(timer);
    return timer;
  });
  mock.method(globalThis, 'clearTimeout', timer => { timers.delete(timer); stop(timer); });
  await page.openBot({seq: 1, text: 'first', reply: null, run_id: 'run-1'}, {seq: 2, text: 'second', reply: null, run_id: 'run-2'});
  await page.reply('stream', {code: 'unavailable'}, 503);
  await page.reply('stream', {code: 'unavailable'}, 503);
  assert.equal(timers.size, 4, 'the list, the history and two turns');
  page.close();
  assert.equal(timers.size, 0);
  mock.restoreAll();
});
