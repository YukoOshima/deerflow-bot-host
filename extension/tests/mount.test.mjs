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
    form: () => root.all(element => element.onsubmit)[0],
    count: operation => waiting.filter(request => request.operation === operation).length,
    async submit(words) {
      this.form().children[0].value = words;
      void this.form().requestSubmit();
      await settle();
    },
    async back() {
      root.all(element => element.textContent === 'All Bots')[0].onclick();
      await settle();
    },
    /** Answer the waiting join with a stream that the test writes frame by frame. */
    async join() {
      let writer;
      const request = this.next('stream');
      request.resolve(new Response(new ReadableStream({start(controller) { writer = controller; }})));
      await settle();
      return {request, async write(event, data) {
        writer.enqueue(new TextEncoder().encode(`event: ${event}\ndata: ${JSON.stringify(data)}\n\n`));
        await settle();
      }};
    },
    async openBot(...turns) {
      await this.reply('bots', [ALDER]);
      this.bots()[0].onclick();
      await this.reply('history', turns);
    },
  };
}

beforeEach(() => {
  mock.timers.enable({apis: ['setTimeout', 'Date']});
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
  await page.submit('second');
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

const OPEN = {seq: 1, text: 'first', reply: null, run_id: 'run-1'};
const part = (content, id = 'm1') => [{id, content}];

test('a live reply grows, survives a new join without going back, and ends with the stored text', async () => {
  await page.openBot(OPEN);
  const first = await page.join();
  assert.deepEqual(first.request.body, {bot: 'alder', route: 'r1', seq: 1, run_id: 'run-1'});
  await first.write('messages', part('one '));
  assert.match(page.root.textContent, /one $|one /);
  await first.write('messages', part('two'));
  assert.match(page.root.textContent, /one two/);
  mock.timers.tick(2000);
  await page.reply('history', [OPEN]);
  assert.equal(page.count('stream'), 0, 'the same Run is joined once');
  await first.write('end', null);
  await page.reply('history', [{...OPEN, reply: 'one two three'}]);
  assert.match(page.root.textContent, /one two three/);
});

test('a stored reply is final, also when the stream still sends', async () => {
  await page.openBot(OPEN);
  const {write} = await page.join();
  await write('messages', part('draft '));
  mock.timers.tick(2000);
  await page.reply('history', [{...OPEN, reply: 'final'}]);
  await write('messages', part('draft and more'));
  assert.match(page.root.textContent, /final/);
  assert.doesNotMatch(page.root.textContent, /draft/);
});

test('a lost stream is joined again after a pause, and a replay does not shorten the text', async () => {
  await page.openBot(OPEN);
  page.next('stream').resolve(new Response('event: messages\ndata: [{"id":"m1","content":"one two"}]\n\n'));
  await settle();
  mock.timers.tick(900);
  await settle();
  assert.equal(page.count('stream'), 0);
  mock.timers.tick(100);
  await settle();
  const again = await page.join();
  await again.write('messages', part('one '));
  assert.match(page.root.textContent, /one two/);
  await again.write('metadata', {partial: true});
  assert.equal(page.root.all(element => element.textContent.startsWith('The start of this reply') && !element.hidden).length, 1);
});

test('leaving a chat ends its requests, and its late frames change nothing', async () => {
  await page.openBot(OPEN);
  const {request, write} = await page.join();
  mock.timers.tick(2000);
  const history = page.next('history');
  await page.back();
  assert.ok(request.signal.aborted && history.signal.aborted);
  await write('messages', part('belated'));
  assert.doesNotMatch(page.root.textContent, /belated/);
  mock.timers.tick(2000);
  assert.equal(page.count('history'), 0);
});

test('a message is sent once, and again with the same ID after an unknown end, also from a chat that was opened again', async () => {
  await page.openBot();
  await page.submit('hello');
  void page.form().requestSubmit();
  assert.equal(page.count('send'), 1, 'a second click sends nothing');
  const {id} = page.next('send').body;
  await page.back();
  page.bots()[0].onclick();
  await page.reply('history', []);
  assert.equal(page.form().children[0].value, 'hello');
  assert.match(page.root.textContent, /will not be stored twice/);
  void page.form().requestSubmit();
  await settle();
  assert.equal(page.waiting.find(request => request.operation === 'send').body.id, id);
  await page.reply('send', {code: 'unavailable'}, 503);
  assert.equal(page.form().children[0].value, 'hello');
  void page.form().requestSubmit();
  await settle();
  assert.equal(page.waiting.find(request => request.operation === 'send').body.id, id);
  await page.reply('send', {bot: 'alder', seq: 1}, 202);
  assert.equal(page.form().children[0].value, '');
  await page.submit('hello');
  assert.notEqual(page.next('send').body.id, id, 'the same words are a new message after a success');
});

test('a message that is refused is not offered as safe to repeat', async () => {
  await page.openBot();
  await page.submit('hello');
  await page.reply('send', {code: 'conflict'}, 409);
  assert.match(page.root.textContent, /did not accept/);
  await page.back();
  page.bots()[0].onclick();
  assert.equal(page.form().children[0].value, '');
});

for (const [name, status, body] of [['another account', 409, {}], ['an ended session', 403, {code: 'session'}], ['no access', 403, {code: 'no_access'}]]) {
  for (const operation of ['bots', 'history', 'stream', 'send']) {
    test(`${name}, answered to ${operation}, clears the page and the unsent message`, async () => {
      await page.openBot({...OPEN, text: 'private question'});
      await page.submit('private draft');
      if (operation === 'send') await page.reply('send', body, status);
      else {
        await page.reply('send', {code: 'unavailable'}, 503);
        mock.timers.tick(3000);
        await page.reply(operation, body, status);
      }
      assert.doesNotMatch(page.root.textContent, /Alder|private/);
      assert.equal(page.form(), undefined);
      // The first answer can be one that was asked for before the refusal.
      for (let polls = 0; polls < 2 && !page.bots().length; polls += 1) {
        if (!page.count('bots')) mock.timers.tick(3000);
        await page.reply('bots', [ALDER]);
      }
      page.bots()[0].onclick();
      assert.equal(page.form().children[0].value, '');
    });
  }
}

test('a desk that is away is announced and asked again, and the chat stays', async () => {
  await page.openBot({...OPEN, reply: 'done'});
  mock.timers.tick(2000);
  await page.reply('history', {code: 'unavailable'}, 503);
  assert.match(page.root.textContent, /not available.*done/s);
  mock.timers.tick(2000);
  await page.reply('history', [{...OPEN, reply: 'done'}]);
  assert.equal(page.root.all(element => element.role === 'alert' && !element.hidden).length, 0);
});

test('a Bot that is gone closes its chat', async () => {
  await page.openBot({...OPEN, reply: 'done'});
  mock.timers.tick(3000);
  await page.reply('bots', []);
  assert.equal(page.form(), undefined);
  assert.match(page.root.textContent, /no longer available/);
});

test('a message without a Run is asked for quickly for a short time only', async () => {
  await page.openBot();
  await page.submit('hello');
  await page.reply('send', {bot: 'alder', seq: 1}, 202);
  let asked = 0;
  for (let passed = 0; passed < 60000; passed += 500) {
    if (page.count('history')) {
      asked += 1;
      await page.reply('history', [{seq: 1, text: 'hello', reply: null, run_id: null}]);
    }
    mock.timers.tick(500);
  }
  assert.ok(asked > 35 && asked < 55, String(asked));
});

test('the shortcuts of DeerFlow stay out of the text field, except for the search', async () => {
  await page.openBot();
  const stopped = key => {
    let calls = 0;
    page.form().children[0].onkeydown({key, metaKey: true, preventDefault() {}, stopPropagation() { calls += 1; }});
    return calls;
  };
  assert.deepEqual(['n', ',', '/', 'k'].map(stopped), [1, 1, 1, 0]);
});
