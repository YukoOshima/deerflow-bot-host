/** Mount the page on the test DOM. Each request waits in `waiting` until the test answers it. */
import assert from 'node:assert/strict';
import {mock} from 'node:test';
import {setImmediate} from 'node:timers/promises';

import surface from '../deerflow_extension_bots/static/page.mjs';
import {closePage, newPage} from './dom.mjs';

const POLICY = {avatar: 'drop:teal', model: 'default', skills: [], tools: ['read_file']};
export const ALDER = {bot: 'alder', route: 'r1', display_name: 'Alder', instructions: 'private rules', phase: 'stopped', config_version: 'v1', policy: POLICY};
export const BIRCH = {bot: 'birch', route: 'r2', display_name: 'Birch', instructions: '', phase: 'active', config_version: 'w1', policy: POLICY};
export const OPTIONS = {model: 'host-model', tools: ['read_file', 'write_file', 'external_write', 'bash'], models: [{id: 'm1', label: 'Model One'}, {id: 'm2', label: 'Model Two'}],
  marketplace: [{id: 's1', label: 'Skill One', description: 'first'}], mcp: [{id: 'mcp_a', label: 'Tool A', server: 'Server'}], unavailable: []};
export const LOST = [['another account', 409, {}], ['an ended session', 403, {code: 'session'}], ['no access', 403, {code: 'no_access'}]];
export const UNKNOWN = [['a desk that hangs', 504, {code: 'no_answer'}], ['the limit of a proxy', 500, undefined], ['a network that broke', 'broken'], ['an answer that nobody can read', 200, {odd: true}]];

export const answer = (body, status = 200) => new Response(JSON.stringify(body), {status});
export const settle = async () => { for (let turn = 0; turn < 8; turn += 1) await setImmediate(); };

export function start({access = 'ready'} = {}) {
  mock.timers.enable({apis: ['setTimeout', 'Date']});
  const {page, root} = newPage();
  const abort = new AbortController();
  const waiting = [];
  const sent = [];
  const context = {locale: 'en-US', signal: abort.signal, requestBackend: (path, {body, signal}) => new Promise((resolve, reject) => {
    signal.addEventListener('abort', () => reject(signal.reason), {once: true});
    const request = {operation: path.split('/').pop(), body: JSON.parse(body), signal, resolve, reject};
    sent.push(request);
    if (request.operation === 'access' && access) resolve(answer({state: access}));
    else waiting.push(request);
  })};
  const controller = surface.surfaces[0].mount(root, context);
  const visible = element => element.checkVisibility();
  const found = {
    page, root, waiting, sent, controller,
    close() {
      abort.abort();
      controller.dispose();
    },
    /** Take the oldest request of this kind that the page still waits for. */
    next(operation) {
      const at = waiting.findIndex(request => request.operation === operation && !request.signal.aborted);
      assert.notEqual(at, -1, 'no request for ' + operation);
      return waiting.splice(at, 1)[0];
    },
    async reply(operation, body, status) {
      const request = found.next(operation);
      if (status === 'broken') request.reject(new TypeError('Failed to fetch'));
      else request.resolve(answer(body, status));
      await settle();
      return request;
    },
    /** Give the status now, and the body when the test says so. */
    slowly(operation, body, status = 200) {
      let finish;
      const read = new Promise(resolve => { finish = () => resolve(body); });
      found.next(operation).resolve({ok: status < 400, status, json: () => read});
      return async () => {
        finish();
        await settle();
      };
    },
    count: operation => waiting.filter(request => request.operation === operation && !request.signal.aborted).length,
    calls: operation => sent.filter(request => request.operation === operation).length,
    async pass(milliseconds) {
      mock.timers.tick(milliseconds);
      await settle();
    },
    /** Let the list ask again, and answer it. */
    async poll(bots, status) {
      if (!found.count('bots')) await found.pass(3000);
      return found.reply('bots', bots, status);
    },
    text: () => root.seen,
    all: (tag, test = () => true) => root.all(element => element.tagName === tag.toUpperCase() && visible(element) && test(element)),
    button(label) {
      const [button] = found.all('button', element => element.ariaLabel === label || element.textContent === label);
      assert.ok(button, 'no button ' + label);
      return button;
    },
    hasButton: label => found.all('button', element => element.ariaLabel === label || element.textContent === label).length > 0,
    async press(label) {
      const pressed = found.button(label).press();
      await settle();
      return pressed;
    },
    field(label) {
      const [field] = found.all('input', element => element.ariaLabel === label).concat(found.all('textarea', element => element.ariaLabel === label),
        found.all('select', element => element.ariaLabel === label), found.all('label', element => element.content[0] === label).map(element => element.children[0]),
        found.all('label', element => element.all(child => child.ariaLabel === label).length > 0).map(element => element.children[0]));
      assert.ok(field, 'no field ' + label);
      return field;
    },
    async check(label, on) {
      const box = found.field(label);
      box.checked = on;
      box.onchange();
      await settle();
    },
    bots: () => found.all('button', element => element.className === 'bot'),
    alerts: () => root.all(element => element.role === 'alert' && visible(element) && element.seen.trim()),
    focused: () => page.activeElement,
    composer: () => found.field('Message this Bot…'),
    async say(words) {
      found.composer().enter(words);
      return found.press('Send');
    },
    async openBot(bot = ALDER, ...turns) {
      await found.poll([ALDER, BIRCH]);
      found.bots().find(button => button.seen.includes(bot.display_name)).press();
      await found.reply('history', turns);
    },
    async openSettings(bot = ALDER, options = OPTIONS) {
      await found.poll([bot, BIRCH]);
      found.bots()[0].press();
      await found.reply('history', []);
      await found.press('Bot settings');
      await found.reply('options', options);
    },
    async openCreate(bots = [], options = OPTIONS) {
      await found.poll(bots);
      if (bots.length) await found.press('Create Bot');
      await found.reply('options', options);
    },
    /** Answer the waiting join with a stream that the test writes frame by frame. */
    async join() {
      let writer;
      const request = found.next('stream');
      request.resolve(new Response(new ReadableStream({start(controller) { writer = controller; }})));
      await settle();
      return {request, async write(event, data) {
        writer.enqueue(new TextEncoder().encode(`event: ${event}\ndata: ${JSON.stringify(data)}\n\n`));
        await settle();
      }};
    },
  };
  return found;
}

export function stop(page) {
  page.close();
  mock.timers.reset();
  closePage();
}
