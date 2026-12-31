/** Gate 1 of RFC #9332 for the extension: classic chats with the plugin off and on, and rapid switching. `gate1.py` starts it. */
import {existsSync, rmSync, writeFileSync} from 'node:fs';
import {join} from 'node:path';

import {observe} from '../drills/native_browser_observe.mjs';
import {ask, browser, call, finish, job, options, settles, shareSecrets, sleep, until} from './browser.mjs';
import {described, exemptReads, frameReads, judge, lateClassicCalls, operationOf, pair, ROUTE, RULES} from './gate1_audit.mjs';
import {watchBots, watchRest} from './gate1_observe.mjs';

const enabled = job.variant === 'enabled';
const HOME = '/workspace/extensions/bots/home';
const CHATS = '/workspace/chats';
const person = job.people.A;
const scopes = {classic: []};
const bots = {};
const network = [];
const fresh = () => ({calls: [], cache: [], storage: [], screens: []});
const recording = fresh();
let target = recording;
const outcomes = new Map();
const loads = [];
const pageErrors = [];
const switches = [];
const presses = [];
const contract = {};
const classic = {threads: [], runs: 0, contract};
const phases = {};
let step = 'sign-in';
let thread;
let started = Infinity;

const context = await browser.newContext(options);
context.setDefaultTimeout(15000);
await context.exposeBinding('gateCall', (source, entry) => { target.calls.push({...entry, step}); });
await context.exposeBinding('nativeBrowserOutcome', (source, id, outcome) => { outcomes.set(id, outcome); });
/** For a diagnosis only: name an aborted request as the LangGraph SDK expects it, so that the SDK does not repeat it. */
const nameAborts = () => {
  const {fetch} = window;
  window.fetch = (input, init) => fetch(input, init).catch(error => { throw init?.signal?.aborted ? new DOMException('AbortError', 'AbortError') : error; });
};
await context.addInitScript({content: `${job.nameAborts ? `(${nameAborts})();` : ''}
(${observe})();\n(${watchBots})(${JSON.stringify(HOME)});\n(${watchRest})();`});
const ended = new Set();
context.on('request', request => network.push({request, url: request.url(), method: request.method(), body: request.postData() ?? undefined, kind: request.resourceType(), headers: request.headers(), seen: Date.now(), step}));
for (const event of ['requestfinished', 'requestfailed']) context.on(event, request => ended.add(request));
const page = await context.newPage();
page.on('websocket', socket => network.push({request: socket, url: socket.url(), method: 'GET', kind: 'websocket', seen: Date.now(), step}));
page.on('pageerror', error => pageErrors.push({step, message: error.message.slice(0, 200)}));

const main = () => page.locator('main').first();
const composer = () => page.locator('textarea:visible').last();
const shown = (text, timeout = 10000) => main().getByText(text, {exact: true}).first().waitFor({timeout});
const viewNow = () => page.evaluate(() => window.gate.view());
const release = name => writeFileSync(join(job.gates, name), '');
const waiting = name => until(() => existsSync(join(job.gates, name + '.waiting')), 'the held classic Run ' + name);
const isRunStream = response => response.request().method() === 'POST' && response.url().endsWith('/runs/stream');
const shape = value => value && typeof value === 'object' ? Object.keys(value).sort() : typeof value;
const enter = name => {
  step = name;
  process.stderr.write(`${job.variant} ${Math.round(performance.now() / 1000)}s ${name}\n`);
};

async function collect(into = target) {
  const part = await page.evaluate(() => {
    const {recording} = window.nativeBrowser;
    const copy = JSON.parse(JSON.stringify(recording));
    for (const list of ['cache', 'storage', 'screens']) recording[list].length = 0;
    return copy;
  });
  // Page code cannot read these cookies, but every request carries them.
  const hidden = (await context.cookies()).filter(({httpOnly}) => httpOnly).map(({name, value}) => ({store: 'cookie', method: 'found', key: name, value}));
  for (const list of ['cache', 'storage', 'screens']) into[list].push(...[...part[list], ...(list === 'storage' ? hidden : [])].map(entry => ({...entry, step})));
}

async function load(address) {
  await collect();
  const from = Date.now();
  await (address ? page.goto(job.origin + address) : page.reload());
  loads.push({from, to: Date.now()});
  await page.waitForFunction(() => window.nativeBrowser.client);
}

/** Questions of the drill itself. They do not go through the page, so they are not part of the recording. */
async function read(path) {
  const response = await context.request.get(job.origin + path);
  if (response.status() !== 200) throw new Error(`${path.split('/').at(-1)} answered ${response.status()}`);
  return response.json();
}
async function askBots(operation, body = {}) {
  const token = (await context.cookies()).find(({name}) => name === 'csrf_token').value;
  const response = await context.request.post(job.origin + ROUTE + operation, {data: body, headers: {Origin: job.origin, 'X-CSRF-Token': token}});
  return {status: response.status(), answer: await response.json().catch(() => undefined)};
}
const runsOf = () => read(`/api/threads/${thread}/runs`);
const identity = name => ({bot: bots[name].bot, route: bots[name].route});
const historyOf = async name => (await askBots('history', identity(name))).answer;

async function finished() {
  await until(async () => (await runsOf()).every(item => item.status === 'success'), 'the end of the classic Runs');
}
async function idle() {
  await finished();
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
    await Promise.race([answer.catch(() => undefined), sleep(1000)]);
  }
  return answer;
}

async function signIn() {
  await page.goto(job.origin + '/setup');
  await page.locator('#confirmPassword').waitFor();
  await page.locator('#email').fill(person.email);
  for (const field of await page.locator('input[type=password]').all()) await field.fill(person.secret);
  await page.locator('form button[type=submit]').click();
  await page.waitForURL(url => url.pathname.startsWith('/workspace'));
  await shareSecrets(context);
  if (await settles(page.getByRole('dialog').waitFor({timeout: 1500}))) await page.keyboard.press('Escape');
  person.id = (await read('/api/v1/auth/me')).id;
}

/** create, stream, inputs, reload and rejoin, wait, resume. The same steps and the same contract as native_browser.mjs. */
async function classicJourney() {
  const created = await say('classic-create');
  const run = created.headers()['content-location'].split('/').at(-1);
  await shown('Classic: classic-create');
  await page.waitForURL(url => url.pathname.startsWith(CHATS + '/') && !url.pathname.endsWith('/new'));
  thread = new URL(page.url()).pathname.split('/').at(-1);
  classic.threads.push(thread);
  scopes.classic.push(thread, run, 'classic-');
  contract.create = {status: created.status(), type: created.headers()['content-type'], request: shape(JSON.parse(created.request().postData()))};

  await idle();
  const held = await say('hold-classic-stream');
  const heldRun = held.headers()['content-location'].split('/').at(-1);
  await waiting('classic-stream');
  await shown('Classic:');
  contract.stream = {status: held.status(), partial: true, pointer: await page.evaluate(([key, value]) => sessionStorage.getItem(key) === value, ['lg:stream:' + thread, heldRun])};

  await page.waitForResponse(async response => response.request().method() === 'GET' && response.url().endsWith(`/threads/${thread}/inputs`)
    && (await response.json()).active_run_id === heldRun);
  const queued = await say('hold-classic-input', response => response.request().method() === 'POST' && response.url().endsWith('/inputs'));
  const accepted = await queued.json();
  contract.inputs = {status: queued.status(), target: accepted.target_run_id === heldRun, mode: accepted.mode, response: shape(accepted)};

  const joined = page.waitForResponse(response => response.request().method() === 'GET' && response.url().includes(`/runs/${heldRun}/stream`));
  await load();
  const rejoin = await joined;
  await shown('Classic:');
  const followed = page.waitForResponse(response => /\/runs\/[^/]+\/stream/.test(response.url()) && !response.url().includes(heldRun));
  release('classic-stream');
  await shown('Classic: classic-stream');
  contract.resume_stream = {status: rejoin.status(), type: rejoin.headers()['content-type']};
  await waiting('classic-input');
  contract.inputs.followed = (await followed).status();
  release('classic-input');
  await shown('Classic: classic-input');
  await finished();
  contract.runs_after_inputs = (await runsOf()).length;

  const wait = body => call(page, `/api/langgraph/threads/${thread}/runs/wait`, {body: {assistant_id: 'lead_agent', ...body}});
  const input = text => ({messages: [{role: 'user', content: 'say ' + text}]});
  const waited = await wait({input: input('classic-wait')});
  contract.wait = {status: waited.status, reply: waited.answer.includes('Classic: classic-wait'), response: shape(JSON.parse(waited.answer))};
  const unpaused = await wait({command: {resume: 'continue'}});
  const paused = await wait({interrupt_before: ['model'], input: input('classic-resume')});
  const statuses = (await runsOf()).map(item => item.status);
  const resumed = await wait({command: {resume: 'continue'}});
  contract.command_resume = {without_pause: unpaused.status, pause: paused.status, reply_before: paused.answer.includes('Classic: classic-resume'),
    statuses_while_paused: statuses, status: resumed.status, reply: resumed.answer.includes('Classic: classic-resume')};
  contract.run_statuses = (await runsOf()).map(item => item.status);
  if (!contract.stream.pointer || !contract.inputs.target || !contract.wait.reply || !contract.command_resume.reply || contract.command_resume.reply_before) {
    throw new Error('the classic steps did not do what they are for: ' + JSON.stringify(contract));
  }
}

const general = url => new URL(url).pathname.replace(/[0-9a-f]{64}/g, '<hash>').replace(/[0-9a-f]{8}(-[0-9a-f]{4}){3}-[0-9a-f]{12}/g, '<id>');

/** What one load of a finished classic chat asks for in its first three seconds. */
async function pageCost() {
  const rounds = [];
  for (let count = 0; count < 3; count += 1) {
    const from = network.length;
    await load(`${CHATS}/${thread}`);
    await shown('Classic: classic-wait');
    await sleep(3000);
    const asked = {};
    for (const entry of network.slice(from).filter(({url}) => url.startsWith(job.origin))) {
      const key = `${entry.method} ${general(entry.url)}`;
      asked[key] = (asked[key] ?? 0) + 1;
    }
    const plugin = await pluginLoads();
    rounds.push({asked, plugin});
  }
  return rounds;
}
const pluginLoads = async () => (await page.evaluate(() => performance.getEntriesByType('resource').filter(({name}) => new URL(name).pathname.startsWith('/api/plugins'))
  .map(({name, transferSize, encodedBodySize, decodedBodySize, duration}) => ({name, transferSize, encodedBodySize, decodedBodySize, duration}))))
  .map(({name, duration, ...sizes}) => ({path: general(name), ...sizes, milliseconds: Math.round(duration)}));

const follow = address => page.locator(`a[href="${address}"]`).first().click();
/** Pages of DeerFlow for the same switching without a Bot. */
const PLAIN = {chats: CHATS, tasks: '/workspace/scheduled-tasks', bots: HOME};

const addressOf = name => name in bots ? HOME : PLAIN[name] ?? `${CHATS}/${thread}`;
const at = name => page.waitForURL(url => url.pathname === addressOf(name), {waitUntil: 'commit'});

/** Press Back or Forward. The browser drops a second press that comes before it arrived, so this waits for the new address, and for no content. */
async function press(button) {
  const place = () => page.evaluate(() => window.navigation.currentEntry.index);
  const next = await place() + (button === 'Back' ? -1 : 1);
  await page[`go${button}`]({waitUntil: 'commit'});
  await until(async () => await place() === next, `the end of ${button}`, 15000, 5);
  presses.push({step});
}

/** One switch by clicks. It waits for the next thing to click, and for nothing else. */
async function open(name) {
  const from = Date.now();
  if (!(name in bots)) {
    await follow(addressOf(name));
    await at(name);
  } else {
    if (!page.url().endsWith(HOME)) await follow(HOME);
    else if (await viewNow() in bots) await page.getByRole('button', {name: 'All Bots', exact: true}).click();
    await page.locator('.bot', {hasText: name}).click();
    const view = await viewNow();
    if (view !== name) throw new Error(`the drill clicked ${name}, and the page shows ${view}`);
  }
  switches.push({to: name, step, milliseconds: Date.now() - from});
}

/** A finished classic reply can stay away for long after quick switching, also without the plugin. Then a reload must show it. */
async function returned(text) {
  const from = Date.now();
  const inTime = await settles(shown(text));
  const milliseconds = Date.now() - from;
  if (!inTime) await load();
  return {reply_shown: inTime || await settles(shown(text)), milliseconds, needed_a_reload: !inTime};
}

/** A classic Run ends while another page is open. The same with a Bot and without one. */
async function finishWhileAway(crossings, elsewhere, turn = 1) {
  const name = `classic-away-${elsewhere === 'chats' ? 'page' : 'bot'}-${crossings}-${turn}`;
  await load(`${CHATS}/${thread}`);
  await idle();
  await say('hold-' + name);
  await waiting(name);
  for (let count = 0; count < crossings; count += 1) {
    if (count) await open('classic');
    await open(elsewhere);
  }
  release(name);
  await finished();
  await open('classic');
  return {crossings, ...await returned('Classic: ' + name)};
}

/** One visit once, and three visits five times: the reply is then late at random. */
async function away(elsewhere) {
  const results = [await finishWhileAway(1, elsewhere)];
  for (let turn = 1; turn <= 5; turn += 1) results.push(await finishWhileAway(3, elsewhere, turn));
  return results;
}

/** Rapid rounds by clicks, then Back and Forward, then the browser's own buttons with a page just opened. */
async function switching(label, [one, two]) {
  await open('classic');
  const from = Date.now();
  enter(label);
  for (let round = 0; round < job.rounds; round += 1) {
    for (const name of [one, two, 'classic']) await open(name);
  }
  phases[label + '_milliseconds'] = Date.now() - from;
  enter(label + ', back and forward');
  for (const button of ['Back', 'Forward']) {
    for (let count = 0; count < 5; count += 1) await press(button);
  }
  await at('classic');
  // The address changes before DeerFlow removes the page. An open chat of a Bot is still on screen then.
  for (const name of [one, two]) {
    await open(name);
    await sleep(300);
    await press('Back');
    await sleep(300);
    await press('Forward');
    await at(name);
  }
}

/** The control for `rapid`: the same switching and the same end of the classic Run, between pages of DeerFlow. */
async function rapidWithoutBots() {
  await load(`${CHATS}/${thread}`);
  await idle();
  await say('hold-classic-plain');
  await waiting('classic-plain');
  await switching('plain', ['chats', 'tasks']);
  await open('chats');
  release('classic-plain');
  await finished();
  await open('tasks');
  await open('chats');
  await open('classic');
  phases.return_without_bots.push({crossings: 'rapid', ...await returned('Classic: classic-plain')});
}

const gate = (name, file) => join(job.units, bots[name].bot, file);
const reply = text => page.locator('.reply').getByText(text, {exact: true});

async function tell(name, text) {
  const answer = page.waitForResponse(response => response.url() === job.origin + ROUTE + 'send');
  await page.getByPlaceholder('Message this Bot…').fill(text);
  await page.getByRole('button', {name: 'Send', exact: true}).click();
  if ((await answer).status() !== 202) throw new Error('the message was not accepted');
  bots[name].sent.push(text);
}

async function makeBots() {
  const made = await call(page, '/api/v1/auth/pats', {body: {name: 'Bot Host', scopes: ['subagents:read'], expires_in_days: 1}});
  if (made.status !== 201) throw new Error('token not created: ' + made.status);
  await ask({op: 'enroll', who: 'A', token: JSON.parse(made.answer).token});
  for (const name of ['Alder', 'Birch']) {
    bots[name] = {...await ask({op: 'bot', name, route: `desk-${crypto.randomUUID().slice(0, 12)}`}), sent: []};
    // The first word of a held reply is only the name, so the name is a mark of the Bot as well.
    scopes[name] = [bots[name].bot, bots[name].route, name, name.toLowerCase() + '-'];
  }
  for (const name of ['Alder', 'Birch']) {
    await open(name);
    await tell(name, name.toLowerCase() + '-first');
  }
  for (const name of ['Birch', 'Alder']) {
    await open(name);
    await reply(`${name}: ${name.toLowerCase()}-first`).waitFor({timeout: 90000});
  }
}

const HELD = {classic: 'hold-classic-rapid', Alder: 'hold-alder-rapid', Birch: 'hold-birch-rapid'};
const answerOf = name => name === 'classic' ? 'Classic: classic-rapid' : `${name}: ${HELD[name]}`;

/** Held means: the stored turn has the same Run as at the start and no reply. The gate files alone would not show a Run that gave up. */
async function heldNow() {
  const turns = await Promise.all(Object.keys(bots).map(async name => (await historyOf(name)).at(-1)));
  const states = await runsOf();
  return {classic: states.some(item => item.run_id === phases.heldRuns.classic && item.status === 'running'),
    bots: turns.every((turn, index) => turn.reply === null && turn.run_id && turn.run_id === phases.heldRuns[Object.keys(bots)[index]])};
}
const openStreams = () => network.filter(entry => operationOf(entry, job.origin) === 'stream' && !ended.has(entry.request)).length;
const streams = name => network.filter(entry => operationOf(entry, job.origin) === 'stream' && entry.body.includes(bots[name].bot)).length;
const joins = () => ({Alder: streams('Alder'), Birch: streams('Birch'), classic: network.filter(entry => entry.method === 'GET' && entry.url.includes(`/runs/${phases.heldRuns.classic}/stream`)).length});

async function rapid() {
  await load(`${CHATS}/${thread}`);
  await idle();
  const said = await say(HELD.classic);
  await waiting('classic-rapid');
  phases.heldRuns = {classic: said.headers()['content-location'].split('/').at(-1)};
  for (const name of Object.keys(bots)) {
    await open(name);
    for (const file of ['release', 'waiting']) rmSync(gate(name, file), {force: true});
    await tell(name, HELD[name]);
    await until(() => existsSync(gate(name, 'waiting')), 'the held Run of ' + name);
    await reply(name + ':').last().waitFor();
    phases.heldRuns[name] = (await historyOf(name)).at(-1).run_id;
  }
  phases.held_before_switching = await heldNow();
  phases.open_streams = {in_the_chat_of_a_bot: openStreams()};
  const before = joins();
  const documentBefore = await page.evaluate(() => {
    window.nativeBrowser.kept = window.nativeBrowser.client;
    return performance.timeOrigin;
  });
  await switching('rapid', ['Alder', 'Birch']);
  await open('classic');
  await sleep(500);
  phases.open_streams.in_classic = openStreams();
  phases.held_after_switching = await heldNow();
  const after = joins();
  phases.joined_while_switching = Object.fromEntries(Object.keys(after).map(name => [name, after[name] - before[name]]));
  enter('finish');
  await open('Alder');
  writeFileSync(gate('Birch', 'release'), '');
  release('classic-rapid');
  await until(async () => (await historyOf('Birch')).at(-1).reply !== null, 'the reply of Birch');
  await finished();
  await open('Birch');
  await reply(answerOf('Birch')).first().waitFor();
  phases.first_shown = {Birch: await reply(answerOf('Birch')).count()};
  writeFileSync(gate('Alder', 'release'), '');
  await until(async () => (await historyOf('Alder')).at(-1).reply !== null, 'the reply of Alder');
  await open('Alder');
  await reply(answerOf('Alder')).first().waitFor();
  phases.first_shown.Alder = await reply(answerOf('Alder')).count();
  await open('classic');
  phases.same_document = await page.evaluate(() => performance.timeOrigin) === documentBefore;
  phases.same_query_client = await page.evaluate(() => !!window.nativeBrowser.kept && window.nativeBrowser.kept === window.nativeBrowser.client);
  phases.return_via_bot.push({crossings: 'rapid', ...await returned(answerOf('classic'))});
  enter('visits');
  phases.replies = await visits();
}

/** Stay in each view long enough for a poll of the page. Also run with the broken pages. Counts each reply in its own view. */
async function visits() {
  const shownIn = {};
  await open('Alder');
  await sleep(1000);
  shownIn.Alder = await reply(answerOf('Alder')).count();
  await open('Birch');
  await sleep(3500);
  shownIn.Birch = await reply(answerOf('Birch')).count();
  await open('classic');
  await sleep(4500);
  shownIn.classic = await main().getByText(answerOf('classic'), {exact: true}).count();
  return shownIn;
}

async function storedOnce() {
  const count = (list, text) => list.filter(value => value === text).length;
  const textOf = content => typeof content === 'string' ? content : content.map(part => part.text ?? '').join('');
  const {values} = await read(`/api/langgraph/threads/${thread}/state`);
  const result = {classic: count(values.messages.map(message => textOf(message.content)), answerOf('classic'))};
  for (const name of Object.keys(bots)) {
    const turns = await historyOf(name);
    result[name] = count(turns.map(turn => turn.reply), answerOf(name));
  }
  return result;
}

/** The Run ids that a Bot may use. The history names a Run only until its reply is stored, so they come from the joins and the held turns. */
function learnRuns() {
  for (const name of Object.keys(bots)) {
    const joined = network.filter(entry => operationOf(entry, job.origin) === 'stream').map(entry => JSON.parse(entry.body)).filter(({bot}) => bot === bots[name].bot);
    bots[name].runs = [...new Set([phases.heldRuns?.[name], ...joined.map(({run_id: run}) => run)])].filter(Boolean);
    scopes[name].push(...bots[name].runs);
  }
}

const rules = () => ({scopes, bots, origin: job.origin, threads: classic.threads});
const audited = part => judge(part, network.filter(entry => part !== recording || entry.seen >= started), rules());

/** Faults in the live page: the rule that must report it, the view to start from, and what happens. */
const FAULTS = [
  ['bot-call-from-other-view', 'Birch', ({route, alder, post}) => post(route + 'history', alder)],
  ['mixed-bot-identity', 'Birch', ({route, alder, birch, post}) => post(route + 'history', {bot: birch.bot, route: alder.route})],
  ['unattributed-bot-call', 'Birch', ({route, post}) => post(route + 'history', {bot: 'unknown', route: 'unknown'})],
  ['classic-data-to-bot-host', 'Birch', ({route, birch, thread, post}) => post(route + 'history', {...birch, note: thread})],
  ['desk-path', 'Birch', ({route, post}) => post(route + 'options', {})],
  ['bot-data-to-classic', 'Birch', ({probe}) => fetch(probe)],
  ['bot-data-to-classic', 'Birch', ({run, post}) => post('/api/threads/search', {metadata: {run}})],
  ['classic-thread-call-from-bot-view', 'Birch', ({thread}) => fetch(`/api/threads/${thread}/runs`)],
  ['classic-thread-call-from-bot-view', 'Birch', ({thread, post}) => post(`/api/langgraph/threads/${thread}`, {metadata: {}}, 'PATCH')],
  ['classic-call-from-bot-view', 'Birch', () => fetch('/api/models')],
  ['classic-data-to-bot-host', 'Birch', ({route, birch, thread, post}) => post(route + 'history', birch, 'POST', {'X-Fault': thread})],
  ['classic-thread-call-from-bot-view', 'Birch', ({thread, post}) => post('/api/threads/search', {metadata: {parent: thread}})],
  ['classic-call-from-bot-view', 'Birch', ({post}) => post('/api/threads/search', {metadata: {parent: crypto.randomUUID()}})],
  ['classic-call-from-bot-view', 'Birch', ({thread, post}) => post('/api/threads/search', {limit: 1}, 'POST', {'X-Fault': thread})],
  ['classic-call-from-bot-view', 'Birch', ({thread}) => fetch('/api/thread-activity?thread=' + thread)],
  ['third-origin', 'Birch', () => fetch('http://third.invalid/').catch(() => undefined)],
  ['cache-foreign-data', 'Birch', ({text}) => window.nativeBrowser.client.setQueryData(['fault', 'data'], {text})],
  ['cache-key-mixed', 'Birch', ({birch}) => window.nativeBrowser.client.setQueryData(['fault', birch.route], 1)],
  ['cache-key-shared', 'Birch', ({alder, birch}) => [alder, birch].forEach(bot => window.nativeBrowser.client.setQueryData(['fault', 'shared'], bot))],
  ['cache-foreign-data', 'Birch', ({text}) => window.nativeBrowser.client.getMutationCache().build(window.nativeBrowser.client, {mutationFn: async () => text}).execute()],
  ['storage-bot-data', 'Birch', ({alder, briefly}) => briefly(() => sessionStorage.setItem('fault', alder.bot), () => sessionStorage.removeItem('fault'))],
  ['storage-bot-data', 'Birch', ({alder, briefly}) => briefly(() => { localStorage.fault = alder.bot; }, () => { delete localStorage.fault; })],
  ['storage-bot-data', 'Birch', ({alder, briefly}) => briefly(() => { document.cookie = `fault=${alder.bot}; path=/`; }, () => { document.cookie = 'fault=; path=/; max-age=0'; })],
  ['foreign-text-on-screen', 'Birch', ({text, plant}) => plant([...document.querySelectorAll('main section > div')].find(element => element.shadowRoot).shadowRoot, text)],
  ['foreign-text-on-screen', 'classic', ({text, plant}) => plant(document.querySelector('main'), text)],
  ['desk-call-from-classic-view', 'classic', ({route, post}) => post(route + 'bots', {})],
  ['foreign-text-on-screen', 'classic', ({text, plant}) => plant(document.body, text)],
  ['foreign-text-on-screen', 'classic', ({text, briefly}) => { const old = document.title; briefly(() => { document.title = text; }, () => { document.title = old; }); }],
  ['bot-data-to-classic', 'classic', ({alder}) => fetch('/api/v1/auth/me', {headers: {'X-Fault': alder.bot}})],
  ['request-without-page-call', 'classic', ({route, alder}) => navigator.sendBeacon(route + 'history', new Blob([JSON.stringify(alder)], {type: 'application/json'}))],
  ['bot-call-from-another-page', 'chats', ({route, post}) => post(route + 'bots', {})],
  ['foreign-text-on-screen', 'chats', ({text, plant}) => plant(document.querySelector('main'), text)],
  // The same text in the same place again: a text that was seen once must not be taken for granted.
  ['foreign-text-on-screen', 'chats', ({text, plant}) => plant(document.querySelector('main'), text)],
  ['bot-data-to-classic', 'bots', ({alder}) => fetch('/api/thread-activity?cursor=1:' + alder.route)],
  ['foreign-text-on-screen', 'bots', ({thread, plant}) => plant([...document.querySelectorAll('main section > div')].find(element => element.shadowRoot).shadowRoot, thread)],
];

const tools = () => ({
  post: (path, body, method = 'POST', headers = {}) => fetch(path, {method, body: JSON.stringify(body), headers: {'Content-Type': 'application/json',
    'X-CSRF-Token': decodeURIComponent(document.cookie.match(/csrf_token=([^;]+)/)[1]), ...headers}}),
  briefly(start, stop) {
    start();
    setTimeout(stop, 200);
  },
  plant(root, text) {
    const note = Object.assign(document.createElement('p'), {textContent: text});
    root.append(note);
    setTimeout(() => note.remove(), 200);
  },
});

/** Each fault gets its own recording, and must be reported by its own rule. */
async function negativeControl() {
  const probe = `/api/threads/bot-${bots.Alder.bot}/state`;
  const facts = {route: ROUTE, alder: identity('Alder'), birch: identity('Birch'), thread, text: answerOf('Alder'), run: bots.Alder.runs[0], probe};
  const results = [];
  let current;
  for (const [rule, view, fault] of FAULTS) {
    if (current !== view) await open(view);
    current = view;
    if (view === 'bots') await page.locator('.bot').first().waitFor();
    await sleep(100);
    await collect();
    const part = target = fresh();
    const from = network.length;
    await page.evaluate(`Promise.resolve((${fault})({...${JSON.stringify(facts)}, ...(${tools})()})).then(() => undefined)`);
    const found = () => [...new Set(judge(part, network.slice(from), rules()).map(item => item.rule))].sort();
    const caught = await settles(until(async () => {
      await collect(part);
      return found().includes(rule);
    }, rule, 3000));
    results.push({rule, view, caught, rules: found()});
    target = fresh();
  }
  return {faults: results, missed: RULES.filter(rule => !results.some(item => item.rule === rule && item.caught)), all_caught: results.every(item => item.caught), classic_probe: probe};
}

/** The Gateway serves a copy of page.mjs with one mistake. The same visits as with the real page must now be reported. */
async function brokenPage(name) {
  const old = network.findLast(entry => entry.url.endsWith('/page.mjs')).url;
  await ask({op: 'page', broken: name});
  target = fresh();
  await load(`${CHATS}/${thread}`);
  await page.locator(`a[href="${HOME}"]`).first().waitFor();
  await collect();
  const part = target = fresh();
  const from = network.length;
  await visits();
  await collect(part);
  const found = judge(part, network.slice(from), rules());
  target = fresh();
  return {served: network.findLast(entry => entry.url.endsWith('/page.mjs')).url !== old,
    violations: Object.fromEntries(Object.entries(Object.groupBy(found, item => item.rule)).map(([rule, list]) => [rule, list.length]))};
}

const report = {finished: false};
let violations;
let matched;
const compared = () => pair(recording.calls.filter(entry => entry.at >= started).map(entry => ({...entry, outcome: outcomes.get(entry.id)})),
  network.filter(entry => entry.seen >= started && entry.step !== 'after'), loads, job.origin);
const close = async () => {
  await collect();
  for (let count = 0; count < 60 && compared().missing.length; count += 1) await sleep(50);
  matched = compared();
};
try {
  enter('sign-in');
  await signIn();
  await sleep(1000);
  report.first_plugin_loads = await pluginLoads();
  started = Date.now();
  enter('classic');
  await load(CHATS + '/new');
  await classicJourney();
  enter('cost of a page');
  report.page_cost = await pageCost();
  enter('away');
  phases.return_without_bots = await away('chats');
  await rapidWithoutBots();
  if (enabled) await page.locator(`a[href="${HOME}"]`).first().waitFor({timeout: 5000}); // the page has just been loaded again
  const entries = await page.locator(`a[href="${HOME}"]`).count();
  if (enabled) {
    if (!entries) throw new Error('the workspace has no entry for the page');
    enter('bots');
    await makeBots();
    phases.return_via_bot = await away('Alder');
    enter('hold');
    await rapid();
    phases.stored = await storedOnce();
  } else {
    const {status} = await askBots('bots');
    await load(HOME);
    phases.without_plugin = {entries, route: status, unavailable_page: await settles(page.getByRole('button', {name: 'Reload'}).waitFor())};
  }
  const runs = await runsOf();
  classic.runs = runs.length;
  scopes.classic.push(...runs.map(item => item.run_id));
  await close();
  learnRuns();
  violations = audited(recording);
  report.audited_requests = network.filter(entry => entry.seen >= started);
  target = fresh();
  step = 'after';
  if (enabled) {
    process.stderr.write('negative control and broken pages\n');
    report.negative_control = await negativeControl();
    report.broken_pages = {};
    for (const name of job.broken) report.broken_pages[name] = await brokenPage(name);
  }
  report.finished = true;
} catch (error) {
  report.error = {step, message: error.message.split('\n').slice(0, 4).join('\n'), at: general(page.url()), text: (await main().innerText().catch(() => '')).slice(-300)};
  if (job.screenshots) await page.screenshot({path: join(job.screenshots, job.variant + '.png')}).catch(() => undefined);
  await settles(close());
  if (!violations) learnRuns();
  violations ??= audited(recording);
  report.audited_requests ??= network.filter(entry => entry.seen >= started);
}

delete phases.heldRuns;
const requests = report.audited_requests;
delete report.audited_requests;
const brief = entry => ({step: entry.step, view: entry.view, method: entry.method, path: general(entry.url), outcome: entry.outcome ?? 'none'});
const tally = (list, key) => Object.fromEntries([...Map.groupBy(list, key)].map(([name, group]) => [name, group.length]).sort());
const isApi = entry => entry.url.startsWith(job.origin + '/api/');
const sent = recording.calls.filter(entry => entry.at >= started && !entry.unsent && isApi(entry));
const isBotCall = entry => operationOf(entry, job.origin) !== undefined;
const isBotView = entry => entry.view === 'bots' || entry.view in bots;
matched ??= compared();
const late = lateClassicCalls(sent, {scopes, origin: job.origin});
const slowest = list => list.length ? Math.max(...list) : 0;
const rapidSwitches = switches.filter(entry => entry.step === 'rapid').map(entry => entry.milliseconds).sort((one, other) => one - other);
if (job.screenshots) {
  writeFileSync(join(job.screenshots, 'calls.json'), JSON.stringify(recording.calls.map(entry => ({at: entry.at - started, step: entry.step, view: entry.view, method: entry.method,
    url: entry.url.replace(job.origin, ''), unsent: entry.unsent, outcome: outcomes.get(entry.id)})), null, 1));
  writeFileSync(join(job.screenshots, 'recording.json'), JSON.stringify({scopes, screens: recording.screens, cache: recording.cache,
    storage: recording.storage.map(({store, method, key, view: at}) => ({store, method, key, view: at})), headers: tally(network, entry => Object.keys(entry.headers ?? {}).sort().join(' '))}, null, 1));
}
finish({...report, classic, bots, phases, ids: {A: person.id}, page_errors: pageErrors,
  violations: violations.map(item => described(item, general)),
  counts: {
    requests: requests.length, api_requests: requests.filter(isApi).length, bot_calls: requests.filter(isBotCall).length,
    bot_host_paths: tally(requests.filter(isBotCall), entry => `${entry.method} /${operationOf(entry, job.origin)}`),
    bot_calls_by_view: tally(sent.filter(isBotCall), entry => entry.view), other_api_calls_by_view: tally(sent.filter(entry => !isBotCall(entry)), entry => entry.view),
    api_requests_without_fetch: tally(requests.filter(entry => isApi(entry) && !['fetch', 'xhr'].includes(entry.kind)), entry => `${entry.kind} ${general(entry.url)}`),
    calls_while_the_address_was_ahead_of_the_screen: tally(sent.filter(entry => isBotView(entry) !== (entry.address === HOME)), entry => `${entry.view} ${general(entry.url)}`),
    exempt_classic_reads: tally(exemptReads(sent, rules()), entry => `${entry.view}: ${entry.method} ${general(entry.url)}`),
    frame_reads: tally(frameReads(sent, network, rules()), entry => `${entry.view}: ${entry.method} ${general(entry.url)}`),
    late_classic_calls: tally(late, entry => `${isBotView(entry) ? 'page of the plugin' : entry.view}: ${entry.method} ${general(entry.url)}`),
    observed_but_not_in_network: matched.missing.map(brief), lost_with_replaced_document: matched.replaced.map(brief),
    in_network_but_not_observed: matched.extra.map(brief), largest_pairing_gap: Math.round(matched.gap),
    aborted_before_send: recording.calls.filter(entry => entry.unsent).length,
    switch_order: Object.fromEntries(['plain', 'rapid'].map(name => [name, switches.filter(entry => entry.step === name).map(entry => entry.to)])),
    presses: tally(presses, entry => entry.step),
    switches: switches.length, rapid_switches: rapidSwitches.length, rapid_switch_median: rapidSwitches[Math.floor(rapidSwitches.length / 2)] ?? null, rapid_switch_slowest: slowest(rapidSwitches),
    cache_writes: recording.cache.filter(entry => !entry.state).length, queries_without_data: recording.cache.filter(entry => entry.state === 'query').length,
    mutation_states: recording.cache.filter(entry => entry.state === 'mutation').length, cache_keys: new Set(recording.cache.map(entry => entry.key)).size, storage_writes: recording.storage.filter(entry => entry.method !== 'found').length,
    storage_values_found: tally(recording.storage.filter(entry => entry.method === 'found'), entry => entry.store),
    screens: tally(recording.screens, entry => entry.view), places: tally(recording.screens, entry => entry.place ?? 'main'), documents: loads.length,
  }});
