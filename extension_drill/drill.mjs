/** The signed-in scenario of the trial. `drill.py run` starts it. */
import {existsSync, mkdirSync, readFileSync, rmSync, writeFileSync} from 'node:fs';
import {join} from 'node:path';

import {itemsPanel} from '../drills/native_browser_items.mjs';
import {auditResidue, ownersOf} from '../drills/owner_browser_audit.mjs';
import {ask, browser, call, check, checks, classicLatency, finish, job, options, settles, shareSecrets, sleep, until} from './browser.mjs';

const {people} = job;
const HOME = '/workspace/extensions/bots/home';
const ROUTE = '/api/extensions/bots/';
const NAMES = {A: 'Alder', B: 'Birch'};
const CHANGED = 'Your session ended or your account changed. Reload the page.';
const FAILED = 'The message may not have arrived. Send it again: it will not be stored twice.';
const DOWN = 'Bot Host is not available. This page tries again by itself.';
const scopes = {A: {bot: ['Alder', 'alder-'], classic: []}, B: {bot: ['Birch', 'birch-'], classic: []}, operator: {}};
const bots = {};
const runs = {A: [], B: []};
const timings = {};
const network = [];
const frames = [];
const probes = new Set();
const absences = [];
const pageErrors = [];
const names = new Map();
let step = 'start';

/** Report every change of the visible text, also inside open shadow roots, where an extension page lives. */
function observe() {
  const roots = () => [document.body, ...[...document.querySelectorAll('*')].flatMap(element => element.shadowRoot ? [...element.shadowRoot.children] : [])];
  const fields = root => [...root.querySelectorAll('textarea, input:not([type=password]):not([type=email])')].map(field => field.value).join('\n');
  let last;
  const watch = () => {
    if (document.body) {
      const text = roots().map(root => root.innerText + '\n' + fields(root)).join('\n');
      if (text !== last) window.drillFrame({at: Date.now(), text});
      last = text;
    }
    requestAnimationFrame(watch);
  };
  requestAnimationFrame(watch);
  const client = () => {
    const property = Object.keys(document).find(name => name.startsWith('__reactContainer$'));
    const pending = property ? [document[property]] : [];
    while (pending.length) {
      const fiber = pending.pop();
      if (typeof fiber.memoizedProps?.client?.getQueryCache === 'function') return fiber.memoizedProps.client;
      if (fiber.sibling) pending.push(fiber.sibling);
      if (fiber.child) pending.push(fiber.child);
    }
  };
  window.drill = {
    document: crypto.randomUUID(),
    residue() {
      const text = roots().map(root => {
        const copy = root.cloneNode(true);
        copy.querySelectorAll('script, style, template').forEach(element => element.remove());
        return copy.textContent + '\n' + fields(root);
      }).join('\n');
      const cache = client()?.getQueryCache().getAll().map(query => [query.queryKey, query.state.data]) ?? [];
      return {text, cache_found: Boolean(client()), cache: JSON.stringify(cache), storage: JSON.stringify([{...localStorage}, {...sessionStorage}])};
    },
  };
}

const subject = cookie => {
  const token = cookie?.split('; ').find(pair => pair.startsWith('access_token='))?.slice(13);
  try {
    return token && JSON.parse(Buffer.from(token.split('.')[1], 'base64url')).sub;
  } catch {
    return 'unreadable';
  }
};

async function profile(storageState) {
  const context = await browser.newContext({...options, storageState});
  context.setDefaultTimeout(20000);
  const entries = new Map();
  context.on('request', request => {
    const path = new URL(request.url()).pathname;
    const entry = {at: Date.now(), step, path, page: names.get(request.frame().page()), body: path.startsWith('/api/v1/auth/') ? '' : request.postData() ?? ''};
    entries.set(request, entry);
    network.push(entry);
    entry.identified = request.allHeaders().then(headers => { entry.subject = subject(headers.cookie); }, () => undefined);
  });
  context.on('response', response => {
    const entry = entries.get(response.request());
    if (!entry) return;
    Object.assign(entry, {status: response.status(), ended: Date.now()});
    if (entry.path.startsWith('/api/') && !entry.path.startsWith('/api/v1/')) entry.read = response.text().then(text => { entry.text = text; }, () => undefined);
  });
  await context.exposeBinding('drillFrame', ({page}, frame) => { frames.push({page: names.get(page), ...frame}); });
  await context.addInitScript(observe);
  return context;
}

async function open(context, name, address = '/login') {
  const page = await context.newPage();
  names.set(page, name);
  page.on('pageerror', error => pageErrors.push({step, page: name, message: error.message.slice(0, 200)}));
  await page.goto(job.origin + address);
  return page;
}

async function submit(page, who, secret = people[who].secret) {
  await page.locator('#email').fill(people[who].email);
  for (const field of await page.locator('input[type=password]').all()) await field.fill(secret);
  await page.locator('form button[type=submit]').click();
  await page.waitForURL(url => url.pathname.startsWith('/workspace'));
  await shareSecrets(page.context());
  if (await settles(page.getByRole('dialog').waitFor({timeout: 1500}))) await page.keyboard.press('Escape');
  scopes[who].id ??= JSON.parse((await call(page, '/api/v1/auth/me', {method: 'GET'})).answer).id;
}

async function signUp(page, who) {
  await page.getByRole('button', {name: "Don't have an account? Sign up"}).click({timeout: 70000});
  await submit(page, who);
}

async function signOut(page) {
  await page.getByText('Settings and more').click();
  await page.getByRole('menuitem', {name: 'Settings', exact: true}).click();
  await page.getByRole('dialog').getByRole('button', {name: 'Account', exact: true}).click();
  await page.getByRole('button', {name: 'Sign Out', exact: true}).click();
  await page.waitForURL(job.origin + '/');
}

async function toLogin(page) {
  await page.locator('a[href="/workspace"]:visible').first().click();
  await page.waitForURL(url => url.pathname === '/login');
}

/** Change the account of a whole browser profile by one request, without a moment in which nobody is signed in. */
async function flip(page, who, secret = people[who].secret) {
  const status = await page.evaluate(async ([email, value]) => (await fetch('/api/v1/auth/login/local', {method: 'POST',
    body: new URLSearchParams({username: email, password: value})})).status, [people[who].email, secret]);
  if (status !== 200) throw new Error('sign-in answered ' + status);
  await shareSecrets(page.context());
  return Date.now();
}

async function enroll(page, who) {
  const made = await call(page, '/api/v1/auth/pats', {body: {name: 'Bot Host', scopes: ['subagents:read'], expires_in_days: 1}});
  if (made.status !== 201) throw new Error('token not created: ' + made.status);
  const {account} = await ask({op: 'enroll', who, token: JSON.parse(made.answer).token});
  if (account !== scopes[who].id) throw new Error('the host enrolled another account');
}

const press = (page, name) => page.getByRole('button', {name, exact: true}).click();
const nameField = page => page.getByLabel('Bot name', {exact: true});
const rulesField = page => page.getByLabel('Instructions', {exact: true});
const greeted = (page, name) => page.getByText('Hi, I am ' + name, {exact: true}).waitFor();
/** The next request of this operation reaches the services, and its answer gets lost on the way back. */
const loseAnswer = (page, operation) => page.route('**' + ROUTE + operation, async route => {
  await route.fetch();
  await route.abort();
}, {times: 1});
const listOf = async page => JSON.parse((await call(page, ROUTE + 'bots', {body: {}})).answer);
const madeBy = (page, act) => Promise.all([page.waitForResponse(response => new URL(response.url()).pathname === ROUTE + 'create'), act()]).then(([response]) => response.json());

/** Create a Bot to delete it again, then create the Bot of the scenario, change its settings and use its Items. All through the page. */
async function setUpBot(page, who) {
  const mark = NAMES[who].toLowerCase();
  const began = Date.now();
  await page.locator('input[type=file]').setInputFiles({name: 'face.png', mimeType: 'image/png', buffer: await page.screenshot()});
  await page.locator('.picker img').waitFor();
  await nameField(page).fill(NAMES[who] + ' spare');
  const spare = await madeBy(page, () => press(page, 'Get started'));
  scopes[who].bot.push(spare.bot, spare.route);
  await greeted(page, NAMES[who] + ' spare');
  const [{policy: {avatar, tools}}] = await listOf(page);
  await press(page, 'Bot settings');
  await press(page, 'Delete Bot');
  await press(page, 'Permanently delete');
  await page.getByRole('button', {name: 'Get started'}).waitFor({timeout: 60000});
  check(`${who} creates a Bot with a picture and deletes it, and the form for a first Bot returns empty`, avatar.startsWith('data:image/jpeg;base64,') && !tools.includes('external_write')
    && !(await listOf(page)).length && await nameField(page).inputValue() === '', {tools, picture_bytes: avatar.length});

  await nameField(page).fill(NAMES[who] + ' first');
  await press(page, 'Add what it should do (optional)');
  await rulesField(page).fill(mark + '-first-rules');
  await loseAnswer(page, 'create');
  await press(page, 'Get started');
  await page.getByText('Creation not confirmed. Try again: this does not make a second Bot.').waitFor();
  const stored = (await listOf(page)).length;
  const made = await madeBy(page, () => press(page, 'Retry'));
  bots[who] = {...made, sent: [], interrupted: [], deleted: [spare.bot]};
  scopes[who].bot.push(made.bot, made.route);
  await greeted(page, NAMES[who] + ' first');
  const listed = await listOf(page);
  check(`${who} creates a Bot whose answer gets lost, and the retry makes no second one`, stored === 1 && listed.length === 1 && listed[0].bot === made.bot, {stored_before_the_retry: stored, listed: listed.length});

  await page.waitForResponse(response => new URL(response.url()).pathname === ROUTE + 'bots');
  await press(page, 'Bot settings');
  await nameField(page).fill(NAMES[who]);
  await press(page, 'Cloud');
  await page.locator('summary').click();
  await page.getByLabel('Translation', {exact: true}).check();
  await press(page, 'Save changes');
  await greeted(page, NAMES[who]);
  const [saved] = await listOf(page);
  check(`${who} saves other settings`, saved.display_name === NAMES[who] && saved.instructions === mark + '-first-rules' && saved.policy.avatar.startsWith('cloud:') && saved.policy.skills.join() === 'translate');
  await page.waitForResponse(response => new URL(response.url()).pathname === ROUTE + 'bots');
  await press(page, 'Bot settings');
  await rulesField(page).fill(mark + '-draft-rules');
  const {bot, route, config_version, policy} = saved;
  const elsewhere = await call(page, ROUTE + 'update', {body: {bot, route, config_version, policy, display_name: NAMES[who], instructions: mark + '-rules'}});
  await page.getByText('These settings changed after you opened them', {exact: false}).waitFor();
  const kept = await rulesField(page).inputValue() === mark + '-draft-rules' && await page.getByRole('button', {name: 'Save changes'}).isDisabled();
  await press(page, 'Discard draft and load current settings');
  await until(async () => await rulesField(page).inputValue().catch(() => '') === mark + '-rules', 'the settings of the other editor');
  bots[who].profile = [NAMES[who], mark + '-rules'];
  check(`${who} cannot save over a change made elsewhere, and keeps the draft until it is given up`, elsewhere.status === 200 && kept);

  await press(page, 'All Bots');
  await card(page, who).click();
  await box(page).waitFor();
  await sleep(2500);
  const unasked = answersTo(names.get(page), 'items', began).length;
  const panel = itemsPanel(page, []);
  await press(page, 'Items');
  await panel.load(who);
  await panel.create(who, mark + '-item');
  await panel.askOwner(who, mark + '-item', mark + '-question');
  await panel.region.getByLabel('New Item', {exact: true}).fill(mark + '-lost-item');
  await loseAnswer(page, 'item');
  await panel.button('Create Item').click();
  await panel.region.getByText('This change was not confirmed and may already be saved.', {exact: false}).waitFor();
  await panel.button('Retry this change').click();
  await panel.shows(mark + '-lost-item', 'Planned');
  await panel.row(mark + '-lost-item').getByRole('button', {name: 'Mark done…'}).count().then(count => { if (count) throw new Error('a planned Item can be closed as done'); });
  await panel.move(who, mark + '-lost-item', 'Start or resume');
  await panel.shows(mark + '-lost-item', 'In progress');
  await panel.row(mark + '-lost-item').getByRole('button', {name: 'Mark done…'}).click();
  await panel.move(who, mark + '-lost-item', 'Confirm: Done');
  await panel.shows(mark + '-lost-item', 'Done');
  bots[who].items = [[mark + '-item', 'needs_you', mark + '-question'], [mark + '-lost-item', 'done', null]];
  check(`${who} uses Items: nothing loads without a click, and a lost answer and its retry make one Item`, !unasked && await panel.rows() === 2);
  await until(async () => (await listOf(page))[0].phase !== 'stopped', 'the awake Bot');
  await press(page, 'Bot settings');
  await page.getByText('Settings can be saved once the Bot finishes its queue and goes to sleep.').waitFor();
  check(`the settings of the awake Bot of ${who} cannot be saved`, await page.getByRole('button', {name: 'Save changes'}).isDisabled());
  await press(page, 'All Bots');
  await card(page, who).waitFor();
}

/** Put a draft into the form for a new Bot. The page keeps it while its account stays. */
async function draftBot(page, text) {
  await press(page, 'Create Bot');
  await nameField(page).fill(text + '-name');
  await press(page, 'Add what it should do (optional)');
  await rulesField(page).fill(text + '-task');
}
/** Open the Items of the Bot on screen, and type a title that is not sent. */
async function draftItem(page, who) {
  await press(page, 'Items');
  await itemsPanel(page, []).load(who);
  await page.getByLabel('New Item', {exact: true}).fill(NAMES[who].toLowerCase() + '-draft-title');
}

const entryOf = page => page.locator(`a[href="${HOME}"]`).first();
const card = (page, who) => page.getByRole('button', {name: NAMES[who]});
const box = page => page.getByPlaceholder('Message this Bot…');
const lastReply = page => page.locator('.reply').last();
const shown = (page, text, timeout = 60000) => page.locator('.reply').getByText(text, {exact: true}).last().waitFor({timeout});
const documentOf = page => page.evaluate(() => window.drill.document);
const answersTo = (page, operation, since = 0) => network.filter(entry => entry.page === page && entry.path === ROUTE + operation && entry.at >= since);

async function openBot(page, who) {
  await entryOf(page).click();
  await card(page, who).click();
  await box(page).waitFor();
}

async function tell(page, who, text) {
  await box(page).fill(text);
  await page.getByRole('button', {name: 'Send', exact: true}).click();
  bots[who].sent.push(text);
}

/** Files as the Bot leaves them on its volume. The offline model writes to one fixed path only, so the drill writes them. */
async function filesOfBot(page, who) {
  const mark = NAMES[who].toLowerCase();
  const {user} = await ask({op: 'unit-user', bot: bots[who].bot});
  const thread = join(job.units, bots[who].bot, 'home/users', user, 'threads', 'bot-' + bots[who].bot, 'user-data');
  mkdirSync(join(thread, 'outputs'), {recursive: true});
  const report = `# ${NAMES[who]} report\n\n| a | b |\n| - | - |\n| **${mark}-cell** | 2 |\n\n<img src=x onerror="document.title='run'">\n`;
  writeFileSync(join(thread, 'outputs', mark + '-report.md'), report);
  await tell(page, who, `see /mnt/user-data/outputs/${mark}-report.md and **${mark}-strong**`);
  await page.locator('.reply strong').getByText(mark + '-strong', {exact: true}).waitFor({timeout: 60000});
  await page.locator('.reply .file').last().click();
  const viewer = page.locator('dialog.viewer');
  await viewer.locator('td strong').getByText(mark + '-cell', {exact: true}).waitFor();
  const inert = await viewer.locator('img').count() === 0 && await page.title() !== 'run';
  const [download] = await Promise.all([page.waitForEvent('download'), viewer.getByRole('button', {name: 'Download', exact: true}).click()]);
  const exact = download.suggestedFilename() === mark + '-report.md' && readFileSync(await download.path(), 'utf8') === report;
  if (job.screenshots) await page.screenshot({path: join(job.screenshots, 'file.png')});
  await page.keyboard.press('Escape');
  await viewer.waitFor({state: 'hidden'});
  await press(page, 'Files');
  const listed = await settles(page.locator('.files').getByText(mark + '-report.md', {exact: true}).waitFor());
  await press(page, 'Files');
  check(`${who} reads formatted replies, and opens and downloads a file of the Bot, whose HTML stays text`, inert && exact && listed, {inert, exact, listed});
}

const identity = who => ({bot: bots[who].bot, route: bots[who].route});
const gate = (who, name) => join(job.units, bots[who].bot, name);
const release = who => writeFileSync(gate(who, 'release'), '');
const isHeld = who => existsSync(gate(who, 'waiting')) && !existsSync(gate(who, 'release'));

/** Start a turn whose model stops after its first word. It gives up by itself after 45 s. */
async function hold(page, who, text) {
  for (const name of ['release', 'waiting']) rmSync(gate(who, name), {force: true});
  await tell(page, who, text);
  await until(() => existsSync(gate(who, 'waiting')), 'the held turn', 90000);
  const turn = JSON.parse((await call(page, ROUTE + 'history', {body: identity(who)})).answer).at(-1);
  runs[who].push(turn.run_id);
  scopes[who].bot.push(turn.run_id);
  return {seq: turn.seq, run_id: turn.run_id};
}
const firstWord = (page, who) => until(async () => (await lastReply(page).textContent())?.trim() === NAMES[who] + ':', 'the first word');

const clean = async (name, page, viewer, kinds = ['bot', 'id']) => {
  const held = await page.evaluate(() => window.drill.residue());
  const left = auditResidue(held, viewer, scopes, kinds);
  // DeerFlow has a query cache in the workspace only.
  const {pathname} = new URL(page.url());
  check(name, !left.length && (held.cache_found || !pathname.startsWith('/workspace')), {query_cache_searched: held.cache_found, ...(left.length ? {left} : {})});
};

/** Strings with this text in the JavaScript heap of the page, after a garbage collection. */
async function heapHolds(page, text) {
  const session = await page.context().newCDPSession(page);
  const chunks = [];
  session.on('HeapProfiler.addHeapSnapshotChunk', ({chunk}) => chunks.push(chunk));
  await session.send('HeapProfiler.collectGarbage');
  await session.send('HeapProfiler.takeHeapSnapshot', {reportProgress: false});
  await session.detach();
  return JSON.parse(chunks.join('')).strings.filter(value => value.includes(text)).length;
}

/** An address of the same origin without the workspace, which would leave the page when a session ends. */
const NEUTRAL = '/api/v1/auth/setup-status';
/** Read one stream outside the extension page, so only the services can end it. */
const tail = (page, body) => page.evaluate(async ([target, payload]) => {
  const token = decodeURIComponent(document.cookie.match(/csrf_token=([^;]+)/)[1]);
  const started = Date.now();
  const response = await fetch(target, {method: 'POST', body: payload, headers: {'Content-Type': 'application/json', 'X-CSRF-Token': token}});
  let text = '';
  let error;
  try {
    const reader = response.body.pipeThrough(new TextDecoderStream()).getReader();
    for (let part = await reader.read(); !part.done; part = await reader.read()) text += part.value;
  } catch (failure) {
    error = failure.name;
  }
  return {status: response.status, seconds: (Date.now() - started) / 1000, reached_the_end: text.includes('event: end'), first_word: text.includes('event: messages'),
    heartbeats: text.split(': heartbeat').length - 1, ...(error ? {error} : {})};
}, [ROUTE + 'stream', JSON.stringify(body)]).catch(error => ({error: error.message.split('\n')[0]}));

async function suspend(operator, disabled) {
  const token = (await operator.context().cookies()).find(item => item.name === 'csrf_token').value;
  const answer = await operator.request.patch(`${job.origin}/api/v1/admin/users/${scopes.A.id}`, {data: {disabled}, headers: {'X-CSRF-Token': token}});
  if (!answer.ok()) throw new Error('the operator could not change the account: ' + answer.status());
  return Date.now();
}

/** The bodies of all answers so far. A stream that a page left never completes. */
const answersRead = (limit = 2000) => Promise.race([Promise.all(network.flatMap(entry => [entry.identified, entry.read])), sleep(limit)]);

const report = {finished: false};
let first;
try {
  step = 'accounts';
  const user = await profile();
  const operator = await open(await profile(), 'operator', '/setup');
  await operator.locator('#confirmPassword').waitFor();
  await submit(operator, 'operator');
  first = await open(user, 'first');
  const document = await documentOf(first);
  await signUp(first, 'A');
  check('the workspace has an entry for the page', await settles(entryOf(first).waitFor()));
  await entryOf(first).click();
  await first.getByText('You have no access to Bots here. Ask the operator.').waitFor();
  check('an account that the operator did not enroll sees neither the form nor a button to allow itself',
    !await first.getByRole('button', {name: 'Get started'}).isVisible() && !await first.getByRole('button', {name: 'Allow Bots'}).isVisible());
  await enroll(first, 'A');
  await first.reload();
  await first.getByRole('button', {name: 'Get started'}).waitFor();
  step = 'set up A';
  await setUpBot(first, 'A');

  step = 'live';
  await card(first, 'A').click();
  await box(first).waitFor();
  await tell(first, 'A', 'alder-first');
  await shown(first, 'Alder: alder-first', 90000);
  const turn = await hold(first, 'A', 'hold-alder-live');
  await firstWord(first, 'A');
  check('a live reply shows its first word while the model is held', isHeld('A'));
  if (job.screenshots) await first.screenshot({path: join(job.screenshots, 'live.png')});
  timings.classic_me_ms_beside_a_live_reply = await classicLatency(first);
  await first.locator('a[href="/workspace/chats/new"]').first().click();
  await first.waitForURL(url => url.pathname === '/workspace/chats/new');
  await openBot(first, 'A');
  await firstWord(first, 'A');
  check('leaving the page and coming back joins the held reply again', isHeld('A'));
  await first.reload();
  await card(first, 'A').click();
  await firstWord(first, 'A');
  check('a reload joins the held reply again, after one click on the Bot', isHeld('A'));
  release('A');
  await shown(first, 'Alder: hold-alder-live');
  const joins = answersTo('first', 'stream').filter(entry => entry.body.includes(turn.run_id));
  const sends = answersTo('first', 'send').filter(entry => entry.body.includes('hold-alder-live'));
  check('one message was sent, and the same Run was joined three times', sends.length === 1 && joins.length === 3 && answersTo('first', 'stream').every(entry => joins.includes(entry) || !entry.body.includes('hold')),
    {sends: sends.length, joins: joins.length});
  const words = frames.filter(frame => frame.page === 'first').map(frame => frame.text).filter(text => /Alder:\s*(\n|$)/.test(text)).length;
  check('the partial reply was visible text, not only a request', words > 0, {frames: words});

  step = 'files';
  await filesOfBot(first, 'A');

  step = 'unavailable';
  const sameDocument = await documentOf(first);
  await hold(first, 'A', 'hold-alder-desk');
  await firstWord(first, 'A');
  await ask({op: 'desk-stop'});
  const noticed = await settles(first.getByText(DOWN).waitFor());
  const kept = await lastReply(first).textContent();
  timings.classic_me_ms_without_a_desk = await classicLatency(first);
  await ask({op: 'desk-start'});
  const back = await settles(first.getByText(DOWN).waitFor({state: 'hidden'}));
  release('A');
  await shown(first, 'Alder: hold-alder-desk');
  check('a stopped desk is announced, and the page recovers by itself with the live reply', noticed && back && kept.trim() === 'Alder:' && await documentOf(first) === sameDocument);
  const frozen = Date.now();
  await ask({op: 'desk-freeze'});
  await tell(first, 'A', 'alder-once');
  const waited = await settles(first.getByText(DOWN).waitFor({timeout: 30000}));
  timings.frozen_desk_to_notice = Date.now() - frozen;
  timings.classic_me_ms_beside_a_frozen_desk = await classicLatency(first);
  const unsure = await settles(first.getByText(FAILED).waitFor());
  await ask({op: 'desk-thaw'});
  const thawed = await settles(first.getByText(DOWN).waitFor({state: 'hidden', timeout: 30000}));
  check('a desk that hangs is announced, and the page recovers by itself', waited && thawed && await documentOf(first) === sameDocument);
  const typed = await box(first).inputValue();
  await first.getByRole('button', {name: 'All Bots'}).click();
  await card(first, 'A').click();
  const kept_after_reopening = await box(first).inputValue();
  await first.getByRole('button', {name: 'Send', exact: true}).click();
  await shown(first, 'Alder: alder-once');
  await sleep(2500);
  const copies = await first.locator('.asked').getByText('alder-once', {exact: true}).count();
  check('a message with an unknown outcome stays in the field, also after the chat was opened again, and sending it again stores it once',
    unsure && typed === 'alder-once' && kept_after_reopening === 'alder-once' && copies === 1, {copies});
  await box(first).fill('alder-enter');
  await box(first).press('Enter');
  bots.A.sent.push('alder-enter');
  await shown(first, 'Alder: alder-enter');
  check('the text field keeps the focus after sending with Enter', await box(first).evaluate(field => field.getRootNode().activeElement === field));
  await box(first).fill('alder-typing');
  for (const keys of ['Control+Slash', 'Control+Shift+KeyN']) await box(first).press(keys);
  await sleep(500);
  const undisturbed = await box(first).inputValue() === 'alder-typing' && !await first.getByRole('dialog').count() && await documentOf(first) === sameDocument;
  await box(first).fill('');
  await first.getByRole('button', {name: 'All Bots'}).press('Control+Slash');
  const opened = await settles(first.getByRole('dialog').waitFor({timeout: 5000}));
  await first.keyboard.press('Escape');
  await first.getByRole('dialog').waitFor({state: 'hidden'});
  check('the shortcuts of DeerFlow do not interrupt typing, and work beside the field', undisturbed && opened, {in_the_field: !undisturbed, beside_it: opened});
  check('classic requests stay fast in all of these states', [timings.classic_me_ms_beside_a_live_reply, timings.classic_me_ms_without_a_desk, timings.classic_me_ms_beside_a_frozen_desk].every(({max}) => max < 500));

  step = 'switch A to B';
  const alive = await documentOf(first);
  await first.getByRole('button', {name: 'All Bots'}).click();
  await draftBot(first, 'alder-draft-bot');
  await first.getByRole('button', {name: 'All Bots'}).click();
  await card(first, 'A').click();
  await draftItem(first, 'A');
  const live = await hold(first, 'A', 'hold-alder-switch');
  await firstWord(first, 'A');
  await box(first).fill('alder-draft');
  const before = await first.evaluate(() => window.drill.residue());
  const heapBefore = await heapHolds(first, 'alder-first');
  const heapDraft = await heapHolds(first, 'alder-draft-bot-task');
  check('control: the Bot, a live reply, a draft, the Items and a title of A are on the page, and the draft of a new Bot is in its memory',
    heapDraft > 0 && ['Alder', 'alder-first', 'alder-draft', 'alder-item', 'alder-question', 'alder-draft-title'].every(text => before.text.includes(text)) && heapBefore > 0, {heap: heapBefore});
  await signOut(first);
  const signedOut = network.findLast(entry => entry.page === 'first' && entry.path === '/api/v1/auth/logout').ended;
  await clean('nothing of A remains after the sign-out', first, null);
  await toLogin(first);
  const switched = Date.now();
  await signUp(first, 'B');
  await enroll(first, 'B');
  await entryOf(first).click();
  const refused = await first.waitForResponse(response => new URL(response.url()).pathname === ROUTE + 'bots');
  await first.getByRole('button', {name: 'Get started'}).waitFor();
  check('B opens the page and sees no Bot, and an empty form', refused.status() === 200 && await nameField(first).inputValue() === '' && await first.getByRole('button', {name: 'Add what it should do (optional)'}).isVisible());
  await clean('nothing of A remains in the form of B', first, 'B');
  step = 'set up B';
  await setUpBot(first, 'B');
  step = 'switch A to B';
  check('B sees its own Bot only', await first.locator('.bot').count() === 1);
  await card(first, 'B').click();
  await tell(first, 'B', 'birch-first');
  await shown(first, 'Birch: birch-first', 90000);
  await clean('nothing of A remains in the session of B', first, 'B');
  const heapAfter = await heapHolds(first, 'alder-');
  check('the memory of the page holds no text of A', heapAfter === 0, {heap: heapAfter});
  check('the switch stayed in one document', await documentOf(first) === alive);
  const intrusion = {};
  const duringTurn = isHeld('A');
  const profileOfA = {config_version: 'x', display_name: 'intruder', instructions: '', policy: {avatar: 'pill:gray', model: 'default', skills: [], tools: []}};
  const targets = {history: identity('A'), send: {...identity('A'), id: 'intruder', text: 'intruder'}, stream: {...identity('A'), ...live}, items: {...identity('A'), config_version: 'x'},
    files: identity('A'), file: {...identity('A'), path: 'outputs/alder-report.md'}, item: {...identity('A'), config_version: 'x', action: 'create', key: crypto.randomUUID(), title: 'intruder'}, update: {...identity('A'), ...profileOfA}, delete: identity('A'), retry: {...identity('A'), retry_token: 'x'}};
  let empty = true;
  for (const [operation, body] of Object.entries(targets)) {
    for (const [name, bot] of [['the Bot of A', bots.A.bot], ['its own Bot and the route of A', bots.B.bot]]) {
      const attempt = {...body, bot};
      probes.add(JSON.stringify(attempt));
      const {status, answer} = await call(first, ROUTE + operation, {body: attempt});
      intrusion[`${operation} on ${name}`] = status;
      // The desk answers this pair with an empty history instead of a refusal.
      if (status === 200) empty &&= operation === 'history' && answer === '[]';
    }
  }
  intrusion['own list with the viewer header of A'] = (await call(first, ROUTE + 'bots', {body: {}, viewer: scopes.A.id})).status;
  const probed = Date.now();
  release('A');
  const own = {};
  for (const [operation, body] of Object.entries({bots: {}, history: identity('B')})) own[operation] = (await call(first, ROUTE + operation, {body, viewer: scopes.B.id})).status;
  await answersRead();
  const readable = network.filter(entry => entry.at >= switched && entry.at <= probed && entry.path.startsWith(ROUTE) && entry.status === 200 && ownersOf(entry.text ?? '', scopes, ['bot']).includes('A'));
  check('B cannot reach the Bot of A with its own session', empty && Object.values(intrusion).every(status => status === 200 || status >= 400 && status < 500) && !readable.length && Object.values(own).every(status => status === 200),
    {during_a_live_turn: duringTurn, ...intrusion, every_200_is_an_empty_list: empty, control_own: own});

  step = 'stale tab';
  await signOut(first);
  await toLogin(first);
  absences.push({name: 'A, in the same tab, from 250 ms after its sign-out until it signs in again', owner: 'A', from: signedOut + 250, to: Date.now()});
  await submit(first, 'A');
  await openBot(first, 'A');
  await shown(first, 'Alder: alder-first');
  await shown(first, 'Alder: hold-alder-switch');
  await draftItem(first, 'A');
  await box(first).fill('alder-draft');
  const second = await open(user, 'second', '/workspace/chats/new');
  const stale = await documentOf(first);
  const held = async () => ({name: await heapHolds(first, 'Alder'), id: await heapHolds(first, bots.A.bot)});
  const heldBefore = await held();
  const flipped = await flip(second, 'B');
  const hidden = await settles(first.getByText(CHANGED).waitFor({timeout: 12000}));
  await sleep(1200);
  const refusal = network.find(entry => entry.page === 'first' && entry.path.startsWith(ROUTE) && entry.ended >= flipped && [401, 403, 409].includes(entry.status));
  const cleaned = frames.find((frame, index) => frame.page === 'first' && frame.at >= flipped && !ownersOf(frame.text, scopes, ['bot']).includes('A') && index);
  timings.stale_tab = {status: refusal?.status, change_to_refusal: refusal && refusal.ended - flipped, refusal_to_clean: cleaned && refusal && cleaned.at - refusal.ended, change_to_clean: cleaned && cleaned.at - flipped};
  check('the open tab of A hides everything after another tab signs in as B', hidden && timings.stale_tab.refusal_to_clean < 1000 && timings.stale_tab.change_to_clean < 10000, timings.stale_tab);
  await clean('nothing of the Bots of A remains in its open tab, the draft and the Items included', first, 'B', ['bot']);
  const heldAfter = await held();
  check('the memory of the open tab holds neither the name nor the ID of the Bot of A', heldBefore.name > 0 && heldBefore.id > 0 && !heldAfter.name && !heldAfter.id,
    {before: heldBefore, after: heldAfter});
  report.host_cache_keeps_the_account_id_in_a_stale_tab = (await first.evaluate(() => window.drill.residue().cache)).includes(scopes.A.id);
  await sleep(6000);
  check('the open tab of A never shows a Bot of B', !(await first.evaluate(() => window.drill.residue().text)).includes('Birch'));
  absences.push({name: 'A, in its open tab, from 1 s after the first refusal until A is back', owner: 'A', from: refusal.ended + 1000, to: Date.now()},
    {name: 'B, in the open tab of A, while B is signed in', owner: 'B', from: flipped, to: Date.now()});
  await flip(second, 'A');
  check('the Bots return to that tab when A is back, without a reload', await settles(card(first, 'A').waitFor({timeout: 10000})) && await documentOf(first) === stale);
  const places = {
    'its settings with a draft': {async enter() {
      await card(first, 'A').click();
      await press(first, 'Bot settings');
      await rulesField(first).fill('alder-draft-settings');
    }, async isEmpty() {
      await card(first, 'A').click();
      await press(first, 'Bot settings');
      return await rulesField(first).inputValue() === 'alder-rules';
    }},
    'the form for a new Bot with a draft': {enter: () => draftBot(first, 'alder-draft-form'), async isEmpty() {
      await press(first, 'Create Bot');
      return await nameField(first).inputValue() === '' && await first.getByRole('button', {name: 'Add what it should do (optional)'}).isVisible();
    }},
  };
  for (const [place, {enter, isEmpty}] of Object.entries(places)) {
    await enter();
    const there = (await first.evaluate(() => window.drill.residue().text)).includes('alder-draft-');
    const from = await flip(second, 'B');
    const gone = await settles(first.getByText(CHANGED).waitFor({timeout: 12000}));
    const told = network.find(entry => entry.page === 'first' && entry.path.startsWith(ROUTE) && entry.ended >= from && [401, 403, 409].includes(entry.status))?.ended ?? from;
    await sleep(1200);
    await clean(`nothing of the Bots of A remains in its open tab after ${place}`, first, 'B', ['bot']);
    const drafts = await heapHolds(first, 'alder-draft-');
    absences.push({name: `A, in its open tab after ${place}`, owner: 'A', from: told + 1000, to: Date.now()});
    await flip(second, 'A');
    await card(first, 'A').waitFor({timeout: 10000});
    const empty = await isEmpty();
    await first.getByRole('button', {name: 'All Bots'}).click();
    check(`an account change on ${place} hides it, and the draft does not return with A`, there && gone && empty && !drafts, {milliseconds: told - from, strings_in_memory: drafts});
  }
  await card(first, 'A').click();
  await shown(first, 'Alder: alder-first');
  // The worst case: only the list asks, one request has just passed the Gateway, and the next one waits for its end.
  await first.getByRole('button', {name: 'All Bots'}).click();
  await card(first, 'A').waitFor();
  await ask({op: 'desk-freeze'});
  await first.waitForRequest(request => new URL(request.url()).pathname === ROUTE + 'bots');
  await sleep(200);
  const beside = await flip(second, 'B');
  const hung = await settles(first.getByText(CHANGED).waitFor({timeout: 20000}));
  timings.stale_tab_beside_a_frozen_desk = Date.now() - beside;
  await ask({op: 'desk-thaw'});
  check('the open tab of A is clean within 10 s, also while the desk hangs', hung && timings.stale_tab_beside_a_frozen_desk < 10000, {milliseconds: timings.stale_tab_beside_a_frozen_desk});
  await flip(second, 'A');
  await card(first, 'A').click();
  await shown(first, 'Alder: alder-first');
  await signOut(second);
  const left = Date.now();
  const emptied = await settles(until(async () => {
    const text = await first.evaluate(() => window.drill.residue().text).catch(() => undefined);
    return text !== undefined && !ownersOf(text, scopes, ['bot']).includes('A');
  }, 'the end of the Bots', 12000));
  timings.sign_out_in_another_tab_to_clean = Date.now() - left;
  check('the open tab of A hides everything after a sign-out in another tab', emptied && timings.sign_out_in_another_tab_to_clean < 10000,
    {milliseconds: timings.sign_out_in_another_tab_to_clean, first_answer: network.find(entry => entry.page === 'first' && entry.path.startsWith(ROUTE) && entry.at >= left - 100 && entry.status >= 400)?.status});
  const sentAway = await settles(first.waitForURL(url => url.pathname === '/login', {timeout: 40000}));
  timings.sign_out_in_another_tab_to_login_page = sentAway ? Date.now() - left : null;
  await clean('nothing of the Bots of A remains in that tab', first, null, ['bot']);

  step = 'open streams';
  const state = await (async () => { await flip(second, 'A'); return user.storageState(); })();
  const steady = await open(await profile(state), 'steady', NEUTRAL);
  const leaver = await open(await profile(state), 'leaver', NEUTRAL);
  await second.goto(job.origin + HOME);
  await card(second, 'A').click();
  let running = await hold(second, 'A', 'hold-alder-signout');
  let followers = [tail(steady, {...identity('A'), ...running}), tail(leaver, {...identity('A'), ...running})];
  await sleep(1000);
  const gone = await call(leaver, '/api/v1/auth/logout', {body: {}});
  const locked = (await call(leaver, ROUTE + 'bots', {body: {}})).status;
  await sleep(37000);
  release('A');
  let [control, probe] = await Promise.all(followers);
  timings.stream_after_sign_out = {control, signed_out: probe};
  check('control: the stream of a live session outlasts the 30 s check', control.seconds > 36, control);
  check('a sign-out blocks new requests of that profile', gone.status === 200 && locked >= 400, {status: locked});
  report.sign_out_ends_open_stream = probe.seconds < 36;

  await shown(second, 'Alder: hold-alder-signout');
  running = await hold(second, 'A', 'hold-alder-revoked');
  followers = [tail(steady, {...identity('A'), ...running})];
  await sleep(1000);
  const change = await call(second, '/api/v1/auth/change-password', {body: {current_password: people.A.secret, new_password: people.A.next}});
  if (change.status !== 200) throw new Error('the change was refused: ' + change.status);
  await shareSecrets(user);
  const renewed = await open(await profile(await user.storageState()), 'renewed', NEUTRAL);
  followers.push(tail(renewed, {...identity('A'), ...running}));
  await sleep(37000);
  release('A');
  [probe, control] = await Promise.all(followers);
  timings.stream_of_a_revoked_session = {revoked: probe, renewed_session: control};
  check("a revoked session loses its open stream within the desk's 30 s check", probe.first_word && probe.seconds < 33 && control.seconds > 36, timings.stream_of_a_revoked_session);
  await shown(second, 'Alder: hold-alder-revoked');

  running = await hold(second, 'A', 'hold-alder-disabled');
  bots.A.interrupted.push('hold-alder-disabled');
  const ending = tail(await open(await profile(await user.storageState()), 'suspended', NEUTRAL), {...identity('A'), ...running});
  await firstWord(second, 'A');
  await sleep(500);
  const suspended = await suspend(operator, true);
  const away = await settles(second.waitForURL(url => url.pathname === '/login', {timeout: 12000}));
  timings.suspension_to_login_page = Date.now() - suspended;
  await clean('nothing of A remains in its tab after the suspension', second, null);
  const cut = await ending;
  timings.stream_after_suspension = cut;
  check('a suspended account leaves the page at once and loses its open stream within 33 s', away && timings.suspension_to_login_page < 10000 && cut.first_word && !cut.reached_the_end && cut.seconds < 33,
    {login_page_after: timings.suspension_to_login_page, ...cut});
  await until(async () => (await ask({op: 'status'})).bots.A.held, 'the pause of the Bot', 45000);
  await suspend(operator, false);
  release('A');
  await user.clearCookies();
  await first.goto(job.origin + '/login');
  await submit(first, 'A', people.A.next);
  await openBot(first, 'A');
  check('the interrupted turn finishes after the suspension ends', await settles(shown(first, 'Alder: hold-alder-disabled', 90000)));

  step = 'negative control';
  const planted = await first.evaluate(() => {
    const host = [...document.querySelectorAll('*')].find(element => element.shadowRoot);
    const note = document.createElement('p');
    note.textContent = 'Birch birch-first';
    host.shadowRoot.append(note);
    return new Promise(resolve => setTimeout(() => resolve(window.drill.residue()), 300));
  });
  check('a leak planted in the shadow root is detected on the page and in the frames', auditResidue(planted, 'A', scopes).some(item => item.rule === 'residue-on-page')
    && frames.at(-1).text.includes('birch-first'));

  step = 'plugin';
  await first.reload();
  check('control: the entry is there before the plugin is disabled', await settles(entryOf(first).waitFor()));
  for (const change of ['disabled', 'removed']) {
    await ask({op: 'plugin', state: change});
    await first.goto(job.origin + '/workspace/chats/new');
    await first.waitForResponse(response => new URL(response.url()).pathname === '/api/plugins').catch(() => undefined);
    await sleep(1500);
    const entries = await entryOf(first).count();
    const status = (await call(first, ROUTE + 'bots', {body: {}})).status;
    await first.goto(job.origin + HOME);
    const page = await settles(first.getByRole('button', {name: 'Reload'}).waitFor());
    check(`a ${change} plugin leaves no entry, no page and no route`, !entries && status === 404 && page, {entries, route: status, unavailable_page: page});
  }
  await ask({op: 'plugin', state: 'enabled'});
  await first.goto(job.origin + '/workspace/chats/new');
  check('the entry returns with the plugin', await settles(entryOf(first).waitFor()));
  const views = frames.filter(frame => frame.page === 'first');
  const seen = (owner, from, to) => views.filter((frame, index) => frame.at < to && (views[index + 1]?.at ?? Infinity) > from && ownersOf(frame.text, scopes, ['bot']).includes(owner)).length;
  const scan = absences.map(({name, owner, from, to}) => ({name, seconds: Math.round((to - from) / 1000), frames_with_it: seen(owner, from, to), frames_with_it_in_the_10_s_before: seen(owner, from - 10000, from)}));
  check('no recorded change of the visible text showed the other account at any time', scan.length === 5 && scan.every(item => !item.frames_with_it)
    && scan.filter(item => item.name.startsWith('A')).every(item => item.frames_with_it_in_the_10_s_before), scan);
  report.finished = true;
} catch (error) {
  report.error = {step, message: error.message.split('\n').slice(0, 6).join('\n')};
  for (const context of browser.contexts()) {
    for (const page of context.pages()) {
      report.error[names.get(page)] = await page.evaluate(() => `${location.pathname} ${window.drill.residue().text.slice(-300)}`).catch(() => '');
      if (job.screenshots) await page.screenshot({path: join(job.screenshots, `${names.get(page)}.png`)}).catch(() => undefined);
    }
  }
}

await answersRead(5000);
const labels = Object.fromEntries(Object.entries(scopes).filter(([, scope]) => scope.id).map(([label, scope]) => [scope.id, label]));
const violations = [];
for (const entry of network) {
  const viewer = labels[entry.subject];
  const owners = text => ownersOf(text, scopes, ['id', 'bot']).filter(label => label !== viewer);
  if (viewer && !probes.has(entry.body) && entry.path.startsWith(ROUTE) && owners(entry.body).length) violations.push({rule: 'request-with-foreign-data', step: entry.step, page: entry.page, viewer, path: entry.path, status: entry.status});
  if (entry.status === 200 && owners(entry.text ?? '').length) violations.push({rule: 'answer-with-foreign-data', step: entry.step, page: entry.page, viewer, path: entry.path});
}
const calls = network.filter(entry => entry.path.startsWith(ROUTE));
const counts = Object.fromEntries([...Map.groupBy(calls, entry => `${entry.path.split('/').at(-1)} ${entry.status ?? 'cancelled'}`)].map(([key, list]) => [key, list.length]).sort());
finish({...report, timings, violations, counts, page_errors: pageErrors, bots: Object.fromEntries(Object.entries(bots)), runs, ids: Object.fromEntries(Object.entries(scopes).map(([label, scope]) => [label, scope.id]))});
