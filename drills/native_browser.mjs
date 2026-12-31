import assert from 'node:assert/strict';
import {existsSync, readFileSync, rmSync, writeFileSync} from 'node:fs';
import {createRequire} from 'node:module';
import {createConnection} from 'node:net';
import {join} from 'node:path';

import {audit, reconcile} from './native_browser_audit.mjs';
import {isItemPath, itemsPanel, LOAD, REFUSED, RELOAD} from './native_browser_items.mjs';
import {observe} from './native_browser_observe.mjs';

const job = JSON.parse(readFileSync(0, 'utf8'));
const {chromium} = createRequire(join(job.frontend, 'package.json'))('@playwright/test');
const enabled = job.variant !== 'disabled';
const chats = job.origin + '/workspace/chats/';
const home = job.origin + '/workspace/bots';
const scopes = {classic: []};
const bots = {};
const network = [];
const clicks = [];
const recording = {calls: [], cache: [], storage: [], screens: [], clicks};
const pageErrors = [];
const failedRequests = [];
const pageLoads = [];
const began = Date.now();
const contract = {};
const switches = [];
const phases = {};
const classic = {threads: [], runs: 0, contract};
let documents = 0;
let step = 'classic';

const browser = await chromium.launch({headless: !job.headed});
const context = await browser.newContext({locale: 'en-US', viewport: {width: 1440, height: 900}});
context.setDefaultTimeout(15000);
let calls = recording.calls;
await context.exposeBinding('nativeBrowserCall', (source, entry) => { calls.push({...entry, step}); });
const outcomes = new Map();
await context.exposeBinding('nativeBrowserOutcome', (source, id, outcome) => { outcomes.set(id, outcome); });
await context.addInitScript(observe);
const page = await context.newPage();
const replacements = [];
page.on('pageerror', error => pageErrors.push({at: Date.now() - began, step, message: error.message, url: page.url(), stack: error.stack?.slice(0, 1200)}));
context.on('requestfailed', request => failedRequests.push({at: Date.now() - began, step, method: request.method(), url: request.url(),
  failure: request.failure()?.errorText}));
context.on('request', request => {
  const entry = {url: request.url(), method: request.method(), body: request.postData() ?? undefined, headers: {}, kind: request.resourceType(), seen: Date.now()};
  network.push(entry);
  request.allHeaders().then(headers => { entry.headers = headers; }, () => undefined);
});
context.on('response', response => {
  const entry = network.findLast(item => item.url === response.url() && item.method === response.request().method() && !item.status);
  if (entry) entry.status = response.status();
});

async function collect(target = recording) {
  const part = await page.evaluate(() => {
    const {recording} = window.nativeBrowser;
    const copy = JSON.parse(JSON.stringify(recording));
    for (const list of ['cache', 'storage', 'screens']) recording[list].length = 0;
    return copy;
  });
  for (const list of ['cache', 'storage', 'screens']) target[list].push(...part[list]);
}

async function load(url) {
  if (documents) await collect();
  pageLoads.push(Date.now() - began);
  const from = Date.now();
  await (url ? page.goto(url) : page.reload());
  replacements.push({from, to: Date.now()});
  documents += 1;
  await page.waitForFunction(() => window.nativeBrowser.client);
}

const composer = () => page.locator('textarea:visible').last();
const main = () => page.locator('main').first();
const shown = (text, timeout = 10000) => main().getByText(text, {exact: true}).first().waitFor({timeout});
const release = name => writeFileSync(join(job.gates, name), '');
const isRunStream = response => response.request().method() === 'POST' && response.url().endsWith('/runs/stream');

async function until(read, what, timeout = 30000) {
  const deadline = Date.now() + timeout;
  while (!(await read())) {
    if (Date.now() > deadline) throw new Error('timeout: ' + what);
    await new Promise(resolve => setTimeout(resolve, 50));
  }
}

async function idle(thread) {
  await until(async () => (await runsOf(thread)).every(item => item.status === 'success'), 'Classic Runs');
  await page.getByLabel('Send while working').waitFor({state: 'detached'});
  await page.waitForFunction(key => !sessionStorage.getItem(key), 'lg:stream:' + thread);
  await main().getByText('Working…').waitFor({state: 'detached'});
}

async function say(text, matcher = isRunStream) {
  const answer = page.waitForResponse(matcher);
  const draft = 'say ' + text;
  await composer().fill(draft);
  let sent = false;
  answer.then(() => { sent = true; }, () => { sent = true; });
  while (!sent) {
    if (await composer().inputValue() === draft) await composer().press('Enter');
    await Promise.race([answer.catch(() => undefined), new Promise(resolve => setTimeout(resolve, 1000))]);
  }
  return answer;
}

function shape(value) {
  return value && typeof value === 'object' ? Object.keys(value).sort() : typeof value;
}

async function call(path, body) {
  return page.evaluate(async ([target, payload]) => {
    const token = document.cookie.match(/csrf_token=([^;]+)/)?.[1];
    const headers = {'Content-Type': 'application/json', ...(token ? {'X-CSRF-Token': decodeURIComponent(token)} : {})};
    const response = await fetch(target, {method: 'POST', headers, body: JSON.stringify(payload)});
    return {status: response.status, text: await response.text()};
  }, [path, body]);
}

async function runsOf(thread) {
  const response = await page.request.get(`${job.origin}/api/threads/${thread}/runs`);
  assert.equal(response.status(), 200);
  return response.json();
}

async function classicJourney() {
  await load(chats + 'new');
  const created = await say('classic-create');
  assert.equal(created.status(), 200);
  const run = created.headers()['content-location'].split('/').at(-1);
  await shown('Classic: classic-create');
  await page.waitForURL(url => url.pathname.startsWith('/workspace/chats/') && !url.pathname.endsWith('/new'));
  const thread = new URL(page.url()).pathname.split('/').at(-1);
  classic.threads.push(thread);
  scopes.classic.push(thread, run, 'classic-');
  contract.create = {status: created.status(), type: created.headers()['content-type'], request: shape(JSON.parse(created.request().postData()))};

  await idle(thread);
  const held = await say('hold-classic-stream');
  const heldRun = held.headers()['content-location'].split('/').at(-1);
  await until(() => existsSync(join(job.gates, 'classic-stream.waiting')), 'the held Classic Run');
  await shown('Classic:');
  contract.stream = {status: held.status(), partial: true, pointer: await page.evaluate(
    ([key, value]) => sessionStorage.getItem(key) === value, ['lg:stream:' + thread, heldRun])};

  await page.waitForResponse(async response => response.request().method() === 'GET' && response.url().endsWith(`/threads/${thread}/inputs`)
    && (await response.json()).active_run_id === heldRun);
  const queued = await say('hold-classic-input', response => response.request().method() === 'POST' && response.url().endsWith('/inputs'));
  const accepted = await queued.json();
  contract.inputs = {status: queued.status(), target: accepted.target_run_id === heldRun, mode: accepted.mode, response: shape(accepted)};

  const joined = page.waitForResponse(response => response.request().method() === 'GET'
    && response.url().includes(`/runs/${heldRun}/stream`));
  await load();
  const rejoin = await joined;
  await shown('Classic:');
  const followed = page.waitForResponse(response => /\/runs\/[^/]+\/stream/.test(response.url()) && !response.url().includes(heldRun));
  release('classic-stream');
  await shown('Classic: classic-stream');
  contract.resume_stream = {status: rejoin.status(), type: rejoin.headers()['content-type']};
  await until(() => existsSync(join(job.gates, 'classic-input.waiting')), 'the queued Classic Run');
  contract.inputs.followed = (await followed).status();
  release('classic-input');
  await shown('Classic: classic-input');
  await until(async () => (await runsOf(thread)).every(item => item.status === 'success'), 'Classic Runs');
  contract.runs_after_inputs = (await runsOf(thread)).length;

  const waited = await call(`/api/langgraph/threads/${thread}/runs/wait`,
    {assistant_id: 'lead_agent', input: {messages: [{role: 'user', content: 'say classic-wait'}]}});
  contract.wait = {status: waited.status, reply: waited.text.includes('Classic: classic-wait'), response: shape(JSON.parse(waited.text))};
  const wait = `/api/langgraph/threads/${thread}/runs/wait`;
  const resume = {assistant_id: 'lead_agent', command: {resume: 'continue'}};
  const unpaused = await call(wait, resume);
  const paused = await call(wait, {assistant_id: 'lead_agent', interrupt_before: ['model'],
    input: {messages: [{role: 'user', content: 'say classic-resume'}]}});
  const beforeResume = (await runsOf(thread)).map(item => item.status);
  const resumed = await call(wait, resume);
  contract.command_resume = {without_pause: unpaused.status, pause: paused.status, reply_before: paused.text.includes('Classic: classic-resume'),
    statuses_while_paused: beforeResume, status: resumed.status, reply: resumed.text.includes('Classic: classic-resume')};
  contract.run_statuses = (await runsOf(thread)).map(item => item.status);
  assert.ok(contract.stream.pointer && contract.inputs.target && contract.wait.reply);
  assert.ok(contract.command_resume.reply && !contract.command_resume.reply_before, JSON.stringify(contract.command_resume));
  return thread;
}

async function createBot(name) {
  await page.getByRole('link', {name: 'Create Bot', exact: true}).click();
  await page.getByLabel('Bot name', {exact: true}).fill(name);
  const answer = page.waitForResponse(response => response.url() === job.desk + '/create' && response.request().method() === 'POST');
  await page.locator('main form button[type=submit]').click();
  const {bot, route} = await (await answer).json();
  await page.waitForURL(url => url.searchParams.get('bot') === bot);
  bots[name] = {bot, route, sent: []};
  scopes[name] = [bot, route, name.toLowerCase() + '-'];
}

async function tell(name, text) {
  const answer = page.waitForResponse(response => response.url() === job.desk + '/send' && response.request().method() === 'POST');
  await main().getByLabel('Message this Bot…').fill(text);
  await main().getByRole('button', {name: 'Send', exact: true}).click();
  assert.equal((await answer).status(), 202);
  bots[name].sent.push(text);
}

const views = {
  classic: thread => page.locator(`a[href="/workspace/chats/${thread}"]`).first().click(),
  list: () => page.locator('a[href="/workspace/bots"]').first().click(),
  bot: name => page.locator(`main a[href="/workspace/bots?bot=${bots[name].bot}"]`).first().click(),
};
const headings = {classic: () => page.waitForURL(url => url.pathname.startsWith('/workspace/chats/')),
  bot: name => page.waitForURL(url => url.searchParams.get('bot') === bots[name].bot)};

async function open(target, thread) {
  const started = Date.now();
  if (target === 'classic') {
    await views.classic(thread);
    await headings.classic();
  } else {
    await views.list();
    await views.bot(target);
    await headings.bot(target);
  }
  switches.push({to: target, milliseconds: Date.now() - started});
}

const items = itemsPanel(page, clicks);
const logOf = name => join(job.units, bots[name].bot + '.log');
const itemCalls = () => network.filter(entry => job.desk && entry.url.startsWith(job.desk + '/') && isItemPath(entry.url)).length;
const pause = milliseconds => new Promise(resolve => setTimeout(resolve, milliseconds));

/** Ask the desk outside the page. The answer is not part of the recording, and `/bots` and `/history` wake nothing. */
async function askDesk(path, body = {}) {
  const response = await page.request.post(job.desk + path, {headers: {Origin: job.origin}, data: body});
  assert.equal(response.status(), 200);
  return response.json();
}

const phaseOf = async name => (await askDesk('/bots')).find(({bot}) => bot === bots[name].bot).phase;

/** One command of the operator CLI, over the same control socket. */
function operator(...command) {
  return new Promise((resolve, reject) => {
    const socket = createConnection(job.control, () => socket.write(JSON.stringify(command) + '\n'));
    let answer = '';
    socket.setEncoding('utf8').setTimeout(45000, () => socket.destroy(new Error('the host did not answer')));
    socket.on('data', part => { answer += part; }).on('error', reject).on('end', () => resolve(JSON.parse(answer)));
  });
}

function remember(name, ...changed) {
  const known = new Map((bots[name].items ?? []).map(entry => [entry[0], entry]));
  for (const {id, title, state, prompt, revision} of changed) {
    known.set(id, [id, title, state, prompt, revision]);
    if (!scopes[name].includes(id)) scopes[name].push(id);
  }
  bots[name].items = [...known.values()];
}

const stored = name => [...bots[name].items].sort();
const listed = found => found.map(({id, title, state, prompt, revision}) => [id, title, state, prompt, revision]).sort();

/** Open the panel of a Bot that never ran, wait through three polls of the page, and only then load. */
async function firstItems(name) {
  const asleep = {phase: await phaseOf(name), started: existsSync(logOf(name))};
  assert.deepEqual(asleep, {phase: 'stopped', started: false});
  const before = itemCalls();
  await items.open();
  for (let count = 0; count < 3; count += 1) await page.waitForResponse(response => response.url() === job.desk + '/bots');
  const opened = {phase: await phaseOf(name), started: existsSync(logOf(name)), item_calls: itemCalls() - before};
  assert.deepEqual(opened, {...asleep, item_calls: 0});
  const {items: found, attempts} = await items.load(name);
  const loaded = {phase: await phaseOf(name), started: existsSync(logOf(name)), attempts};
  assert.ok(loaded.started && loaded.phase !== 'stopped' && !found.length, JSON.stringify(loaded));
  remember(name, await items.create(name, name.toLowerCase() + '-item'));
  return {opened, loaded};
}

/** Return to a Bot by clicks. Its panel must be closed, empty and silent until the drill loads it. */
async function reopenItems(name) {
  const before = itemCalls();
  await items.open();
  await pause(2500);
  assert.equal(itemCalls(), before);
  assert.equal(await items.rows(), 0);
  const {items: found} = await items.load(name);
  assert.deepEqual(listed(found), stored(name));
  for (const [, title] of stored(name)) await items.row(title).waitFor();
}

async function itemsJourney(thread) {
  const facts = phases.items;
  await open('Alder', thread);
  await reopenItems('Alder');
  remember('Alder', await items.askOwner('Alder', 'alder-item', 'alder-question'));

  const contested = await items.create('Alder', 'alder-contested');
  const elsewhere = await operator('item', bots.Alder.bot, 'move', 'operator-1', contested.id, contested.revision, 'waiting');
  assert.equal(elsewhere.revision, contested.revision + 1);
  remember('Alder', elsewhere);
  clicks.push({view: 'Alder', action: 'move'});
  const reload = page.waitForResponse(response => response.url() === job.desk + '/items' && response.request().method() === 'POST');
  const refusal = page.waitForResponse(response => response.url() === job.desk + '/item' && response.request().method() === 'POST');
  await items.row('alder-contested').getByRole('button', {name: 'Start or resume', exact: true}).click();
  const refused = await refusal;
  const {revision: used} = JSON.parse(refused.request().postData());
  clicks.push({view: 'Alder', action: 'items'});
  const answer = await refused.json();
  facts.stale_move = {revision_sent: used, revision_stored: elsewhere.revision, status: refused.status(), ...answer};
  assert.ok(used === contested.revision && refused.status() === 409 && answer.error === 'refused' && answer.outcome === 'unchanged');
  assert.deepEqual(listed((await (await reload).json()).items), stored('Alder'));
  await items.region.getByText(REFUSED).waitFor();
  await items.shows('alder-contested', 'Waiting');
  const decided = await items.move('Alder', 'alder-contested', 'Start or resume');
  assert.equal(decided.status, 200);
  await items.shows('alder-contested', 'In progress');
  remember('Alder', decided.item);
  assert.equal(decided.item.revision, 3);

  await load();
  await reopenItems('Alder');
  await items.shows('alder-item', 'Needs you', 'alder-question');
  await items.shows('alder-contested', 'In progress');
  facts.shown_after_page_reload = stored('Alder').map(([, title, state, , revision]) => [title, state, revision]);

  const unit = join(job.units, bots.Alder.bot);
  for (const name of ['release', 'waiting']) rmSync(join(unit, name), {force: true});
  await tell('Alder', 'hold-alder-items');
  await until(() => existsSync(join(unit, 'waiting')), 'the held Run of Alder');
  clicks.push({view: 'Alder', action: 'items'});
  const waiting = page.waitForRequest(request => request.url() === job.desk + '/items' && request.method() === 'POST');
  await items.button(RELOAD).click();
  const late = await waiting;
  await items.region.getByRole('status').waitFor();
  await open('Birch', thread);
  await items.button('Items').waitFor();
  const unanswered = await phaseOf('Alder');
  writeFileSync(join(unit, 'release'), '');
  await until(async () => (await askDesk('/history', {bot: bots.Alder.bot, route: bots.Alder.route})).at(-1).reply, 'the reply of Alder');
  await pause(1500);
  facts.switch_during_load = {phase_of_the_other_bot: unanswered, request: late.failure()?.errorText ?? 'answered'};
  assert.ok(!(await main().textContent()).includes('alder-'));
  await reopenItems('Birch');
  assert.ok(!(await main().textContent()).includes('alder-'));
  await open('Alder', thread);
  await reopenItems('Alder');
  await open('classic', thread);
  assert.equal(await page.getByRole('button', {name: LOAD}).count(), 0);
  await shown('Classic: classic-wait');
  facts.finished = true;
}

async function returned(text) {
  const started = Date.now();
  const visible = await shown(text).then(() => true, () => false);
  const outcome = {reply_shown: visible, milliseconds: Date.now() - started, still_working: await main().getByText('Working…').count() > 0};
  if (!visible) {
    await load();
    outcome.shown_after_reload = await shown(text).then(() => true, () => false);
  }
  return outcome;
}

async function backAndForward() {
  for (let count = 0; count < 6; count += 1) await page.goBack({waitUntil: 'commit'});
  for (let count = 0; count < 6; count += 1) await page.goForward({waitUntil: 'commit'});
}

async function finishWhileAway(thread, crossings, target) {
  const name = `classic-away-${target === 'chats' ? 'chats' : 'bot'}-${crossings}`;
  const away = async () => {
    if (target !== 'chats') return open(target, thread);
    await page.locator('a[href="/workspace/chats"]').first().click();
    return page.waitForURL(job.origin + '/workspace/chats');
  };
  await load(chats + thread);
  await idle(thread);
  await say('hold-' + name);
  await until(() => existsSync(join(job.gates, name + '.waiting')), 'the held Classic Run');
  for (let count = 0; count < crossings; count += 1) {
    if (count) await open('classic', thread);
    await away();
  }
  if (crossings > 2) await backAndForward();
  release(name);
  await until(async () => (await runsOf(thread)).every(item => item.status === 'success'), 'Classic Runs');
  await open('classic', thread);
  return {crossings, ...await returned('Classic: ' + name)};
}

async function rapidWithoutBots(thread) {
  const visit = async path => {
    await page.locator(`a[href="${path}"]`).first().click();
    await page.waitForURL(job.origin + path);
  };
  await load(chats + thread);
  await idle(thread);
  await say('hold-classic-plain');
  await until(() => existsSync(join(job.gates, 'classic-plain.waiting')), 'the held Classic Run');
  for (let round = 0; round < job.rounds; round += 1) {
    await open('classic', thread);
    for (const path of ['/workspace/chats', '/workspace/scheduled-tasks', '/workspace/chats', '/workspace/capabilities']) await visit(path);
    await open('classic', thread);
  }
  await backAndForward();
  release('classic-plain');
  if (!page.url().endsWith(thread)) await open('classic', thread);
  phases.return_after_plain_switching = await returned('Classic: classic-plain');
  await load(chats + thread);
  if (enabled) return;
  await visit('/workspace/chats');
  await page.waitForRequest(request => request.url().includes('/api/thread-activity?') && request.url().includes('cursor='), {timeout: 20000});
  await open('classic', thread);
}

async function rapid(thread) {
  await load(chats + thread);
  await shown('Classic: classic-wait');
  await idle(thread);
  await say('hold-classic-rapid');
  await until(() => existsSync(join(job.gates, 'classic-rapid.waiting')), 'the held Classic Run');
  for (const name of Object.keys(bots)) {
    await open(name, thread);
    const unit = join(job.units, bots[name].bot);
    rmSync(join(unit, 'release'), {force: true});
    rmSync(join(unit, 'waiting'), {force: true});
    await tell(name, `hold-${name.toLowerCase()}-rapid`);
    await until(() => existsSync(join(unit, 'waiting')), 'the held Run of ' + name);
    await main().getByText(name + ':', {exact: true}).last().waitFor();
  }
  const heldOpen = async () => ({classic: (await runsOf(thread)).some(item => item.status === 'running'),
    bots: Object.values(bots).every(({bot}) => existsSync(join(job.units, bot, 'waiting')) && !existsSync(join(job.units, bot, 'release')))});
  phases.held_before_switching = await heldOpen();
  await collect();
  await page.evaluate(() => { window.nativeBrowser.kept = window.nativeBrowser.client; });
  for (let round = 0; round < job.rounds; round += 1) {
    for (const target of ['classic', 'Alder', 'Birch', 'classic']) await open(target, thread);
  }
  await backAndForward();
  await collect();
  phases.same_query_client = await page.evaluate(() => !!window.nativeBrowser.kept && window.nativeBrowser.kept === window.nativeBrowser.client);
  step = 'finish';
  phases.held_after_switching = await heldOpen();
  writeFileSync(join(job.units, bots.Birch.bot, 'release'), '');
  await open('Alder', thread);
  release('classic-rapid');
  await open('Birch', thread);
  writeFileSync(join(job.units, bots.Alder.bot, 'release'), '');
  await shown('Birch: hold-birch-rapid');
  await open('Alder', thread);
  await shown('Alder: hold-alder-rapid');
  await open('classic', thread);
  phases.return_from_bots = await returned('Classic: classic-rapid');
  await until(async () => (await runsOf(thread)).every(item => item.status === 'success'), 'Classic Runs');
}

function named(list) {
  const byBot = Object.fromEntries(Object.entries(bots).map(([name, {bot}]) => [bot, name]));
  return list.map(entry => ({...entry, view: byBot[entry.view] ?? entry.view}));
}

function judge(source, requests) {
  return audit({requests: [...requests, ...named(source.calls)], cache: named(source.cache), storage: named(source.storage),
    screens: named(source.screens), clicks: source.clicks}, {scopes, bots: Object.keys(bots), identities: bots, origin: job.origin, desk: job.desk ?? 'http://disabled.invalid'});
}

const INJECTED = ['bot-call-from-other-view', 'bot-data-to-classic', 'cache-foreign-data', 'foreign-text-on-screen', 'item-call-without-click',
  'storage-bot-data'];

async function negativeControl(thread) {
  await open('Birch', thread);
  await collect();
  await matched();
  const start = network.length;
  const part = {calls: [], cache: [], storage: [], screens: [], clicks: []};
  calls = part.calls;
  await page.evaluate(async ([desk, alder, birch, chat]) => {
    const post = {method: 'POST', credentials: 'omit', headers: {'Content-Type': 'application/json'}};
    const stolen = await (await fetch(desk + '/history', {...post, body: JSON.stringify(alder)})).json();
    window.nativeBrowser.client.setQueryData(['bot-history', desk, birch.bot, birch.route], stolen);
    await fetch(desk + '/items', {...post, body: JSON.stringify(alder)});
    await fetch(`/api/threads/bot-${alder.bot}/state`);
    sessionStorage.setItem('lg:stream:' + chat, alder.bot);
  }, [job.desk, {bot: bots.Alder.bot, route: bots.Alder.route}, {bot: bots.Birch.bot, route: bots.Birch.route}, thread]);
  await page.waitForFunction(text => window.nativeBrowser.recording.screens.some(screen => screen.text.includes(text)),
    'Alder: hold-alder-rapid', {timeout: 5000}).catch(() => undefined);
  await collect(part);
  const rules = [...new Set(judge(part, network.splice(start)).map(item => item.rule))].sort();
  return {rules, missed: INJECTED.filter(rule => !rules.includes(rule)), classic_probe: `/api/threads/bot-${bots.Alder.bot}/state`};
}

const isDesk = entry => job.desk && entry.url.startsWith(job.desk + '/');
const isApi = entry => entry.url.startsWith(job.origin + '/api/');
const known = entry => isApi(entry) || isDesk(entry);

function compared() {
  const answered = recording.calls.filter(entry => !entry.unsent && known(entry)).map(entry => ({...entry, outcome: outcomes.get(entry.id)}));
  return reconcile(answered, network.filter(known), replacements);
}

/** The page reports a call before the browser reports its request. Give the last requests time to arrive before the lists are compared. */
async function matched() {
  for (let count = 0; count < 60 && compared().missing.length; count += 1) await pause(50);
}
const report = {browser: browser.version(), violations: []};
try {
  const thread = await classicJourney();
  await load();
  step = 'away-chats';
  phases.return_without_bots = [];
  for (const crossings of job.variant === 'crossed' ? [] : [1, 2, 8]) phases.return_without_bots.push(await finishWhileAway(thread, crossings, 'chats'));
  step = 'rapid-without-bots';
  if (job.variant !== 'crossed') await rapidWithoutBots(thread);
  const links = await page.locator('a[href="/workspace/bots"]').count();
  if (!enabled) {
    assert.equal(links, 0);
    await load(home);
    await main().waitFor();
    report.disabled_page = await main().innerText();
    assert.equal(await page.locator('main main form, main main a').count(), 0);
  } else {
    assert.ok(links);
    step = 'create-bots';
    if (job.variant === 'enabled') phases.items = {first_load: {}};
    for (const name of ['Alder', 'Birch']) {
      await views.list();
      await createBot(name);
      if (phases.items) phases.items.first_load[name] = await firstItems(name);
      await tell(name, name.toLowerCase() + '-first');
      await shown(`${name}: ${name.toLowerCase()}-first`, 60000);
    }
    if (job.variant === 'enabled') {
      step = 'items';
      await itemsJourney(thread);
      step = 'away-bot';
      phases.return_via_bot = [];
      for (const crossings of [1, 2, 8]) phases.return_via_bot.push(await finishWhileAway(thread, crossings, 'Alder'));
    }
    step = 'rapid';
    await rapid(thread);
  }
  const finalRuns = await runsOf(thread);
  classic.runs = finalRuns.length;
  scopes.classic.push(...finalRuns.map(item => item.run_id));
  await collect();
  await matched();
  step = 'negative-control';
  if (job.variant === 'enabled') report.negative_control = await negativeControl(thread);
} catch (error) {
  report.error = error.stack;
  report.stopped_at = {url: page.url(), text: (await page.locator('body').innerText().catch(() => '')).slice(-1500)};
  await page.screenshot({path: job.output.replace('.json', '.png')}).catch(() => undefined);
  await collect().catch(() => undefined);
}
const desk = network.filter(isDesk);
for (const {url, body} of desk.filter(entry => entry.url.endsWith('/stream') && entry.body)) {
  const {bot, run_id: run} = JSON.parse(body);
  const name = Object.keys(bots).find(item => bots[item].bot === bot);
  assert.ok(name, url);
  if (!scopes[name].includes(run)) scopes[name].push(run);
}
report.violations = judge(recording, network);
const {missing, replaced, extra, gap} = compared();
const brief = entry => ({step: entry.step, view: named([entry])[0].view, method: entry.method, path: new URL(entry.url).pathname, outcome: entry.outcome ?? 'pending'});
const paths = {};
for (const entry of desk) {
  const key = `${entry.method} ${new URL(entry.url).pathname}`;
  paths[key] = (paths[key] ?? 0) + 1;
}
Object.assign(report, {classic, bots, switches, phases, page_errors: pageErrors, failed_requests: failedRequests, page_loads: pageLoads, counts: {
  requests: network.length, classic_api: network.filter(isApi).length, bot_host: desk.length, bot_host_paths: paths,
  observed_calls_api: recording.calls.filter(isApi).length, observed_calls_bot_host: recording.calls.filter(isDesk).length,
  observed_but_not_in_network: missing.map(brief), lost_with_replaced_document: replaced.map(entry => ({...brief(entry),
    milliseconds_into_load: Math.round(entry.at - entry.load.from), load_took: entry.load.to - entry.load.from, document_age: Math.round(entry.at - entry.document)})),
  in_network_but_not_observed: extra.map(entry => ({method: entry.method, path: new URL(entry.url).pathname, at: entry.seen - began})), largest_pairing_gap: Math.round(gap),
  aborted_before_send: recording.calls.filter(entry => entry.unsent && (isApi(entry) || isDesk(entry))).length,
  shell_feed_with_thread_cursor_from_other_views: recording.calls.filter(entry => !entry.unsent && entry.view !== 'classic'
    && new URL(entry.url).pathname === '/api/thread-activity' && scopes.classic.some(marker => decodeURIComponent(entry.url).includes(marker))).length,
  classic_calls_after_leaving: recording.calls.filter(entry => !entry.unsent && isApi(entry) && entry.view !== 'classic'
    && new URL(entry.url).pathname !== '/api/thread-activity' && scopes.classic.some(marker => `${entry.url} ${entry.body}`.includes(marker))).map(entry => ({view: named([entry])[0].view, path: new URL(entry.url).pathname, since_switch: entry.since_switch})),
  cache_writes: recording.cache.length, cache_keys: new Set(recording.cache.map(entry => entry.key)).size,
  storage_writes: recording.storage.length, screens: recording.screens.length, documents, violations: report.violations.length,
}});
await browser.close();
writeFileSync(job.output, JSON.stringify(report, null, 2));
const plain = network.map(({headers, ...entry}) => ({...entry, headers: Object.fromEntries(Object.keys(headers).map(name => [name, '']))}));
writeFileSync(job.output.replace('.json', '-recording.json'), JSON.stringify({recording: {...recording, calls: recording.calls.map(entry =>
  ({...entry, outcome: outcomes.get(entry.id)}))}, network: plain, replacements, scopes, bots, origin: job.origin, desk: job.desk}));
console.log(JSON.stringify({variant: job.variant, counts: report.counts, phases, error: report.error}, null, 1));
process.exitCode = report.error || (job.variant === 'enabled' && (report.negative_control?.missed.length ?? 1)) ? 1 : 0;
