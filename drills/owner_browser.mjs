/** The signed-in scenario of the owner-mode browser drill. `owner_browser.py` starts it. See OWNER_BROWSER.md. */
import {existsSync, rmSync, writeFileSync} from 'node:fs';
import {createRequire} from 'node:module';
import {join} from 'node:path';
import {createInterface} from 'node:readline';

import {compareItemCalls} from './native_browser_audit.mjs';
import {isItemPath, itemsPanel, RELOAD} from './native_browser_items.mjs';
import {auditFrames, auditRequests, auditResidue, refusedAt} from './owner_browser_audit.mjs';
import {observe} from './owner_browser_observe.mjs';

const lines = createInterface({input: process.stdin})[Symbol.asyncIterator]();
const receive = async () => JSON.parse((await lines.next()).value);
const emit = message => process.stdout.write(JSON.stringify(message) + '\n');
let turn = Promise.resolve();
function ask(message) {
  const answer = turn.then(async () => {
    emit(message);
    const reply = await receive();
    if (reply.error) throw new Error(`${message.op}: ${reply.error}`);
    return reply;
  });
  turn = answer.catch(() => undefined);
  return answer;
}

const job = await receive();
const {people} = job;
const {chromium} = createRequire(join(job.frontend, 'package.json'))('@playwright/test');
const home = job.origin + '/workspace/bots';
const scopes = {A: {bot: ['Alder', 'alder-'], classic: ['classic-a-']}, B: {bot: ['Birch', 'birch-'], classic: ['classic-b-']}, operator: {}};
const botNames = {A: 'Alder', B: 'Birch'};
const bots = {A: {sent: [], items: []}, B: {sent: [], items: []}};
const clicks = [];
const threads = {};
const tokens = {};
const checks = {};
const timings = {};
const network = [];
const frames = [];
const sessions = [];
const probes = new Set();
const pageErrors = [];
const reopened = [];
const began = Date.now();
let expected = null;
let step = 'start';

function check(name, passed, detail) {
  checks[name] = {passed: !!passed, ...(detail === undefined ? {} : {detail})};
  process.stderr.write(`${Math.round((Date.now() - began) / 1000)}s ${passed ? 'pass' : 'FAIL'} ${name}\n`);
}

const sleep = milliseconds => new Promise(resolve => setTimeout(resolve, milliseconds));

async function until(read, what, timeout = 30000) {
  const deadline = Date.now() + timeout;
  for (;;) {
    const value = await read();
    if (value) return value;
    if (Date.now() > deadline) throw new Error(`timeout in ${step}: ${what}`);
    await sleep(100);
  }
}

const isDesk = entry => new URL(entry.url).pathname.startsWith('/bot-desk/');
const tally = (entries, name) => Object.fromEntries([...Map.groupBy(entries, name)].map(([key, list]) => [key, list.length]).sort());
const kindOf = entry => {
  const {pathname, searchParams} = new URL(entry.url);
  if (isDesk(entry)) return 'desk ' + pathname.split('/').at(-1);
  if (searchParams.has('_rsc')) return 'page data';
  return pathname.replace(/[0-9a-f-]{36}/g, ':id');
};

const settles = promise => promise.then(() => true, () => false);

const browser = await chromium.launch({headless: !job.headed,
  args: ['--host-resolver-rules=MAP * ~NOTFOUND, EXCLUDE localhost, EXCLUDE 127.0.0.1', '--disable-background-networking']});
const options = {locale: 'en-US', viewport: {width: 1440, height: 900}};
const user = await browser.newContext(options);
const operatorContext = await browser.newContext(options);
for (const context of [user, operatorContext]) context.setDefaultTimeout(20000);

const names = new Map();
const nameOf = page => names.get(page) ?? 'unnamed';
const subject = cookie => {
  const token = cookie?.match(/(?:^|; )access_token=([^;]+)/)?.[1];
  if (!token) return undefined;
  try {
    return JSON.parse(Buffer.from(token.split('.')[1], 'base64url')).sub;
  } catch {
    return 'unreadable';
  }
};

function record(context) {
  const entries = new Map();
  context.on('request', request => {
    const url = new URL(request.url());
    const secret = url.pathname.startsWith('/api/v1/auth/');
    const body = secret ? undefined : request.postData() ?? undefined;
    const entry = {at: Date.now(), step, url: request.url(), method: request.method(), body, secret,
      page: request.serviceWorker() ? 'worker' : nameOf(request.frame().page()), probe: probes.has(`${request.method()} ${request.url()} ${body ?? ''}`)};
    entries.set(request, entry);
    network.push(entry);
    entry.identified = request.allHeaders().then(headers => { entry.subject = subject(headers.cookie); }, () => { entry.unidentified = true; });
  });
  context.on('response', response => {
    const entry = entries.get(response.request());
    if (!entry) return;
    entry.status = response.status();
    entry.ended = Date.now();
    const path = new URL(entry.url).pathname;
    if (context === user && response.ok()) {
      if (path === '/api/v1/auth/logout') sessions.push({at: Date.now(), viewer: null, by: entry.page});
      if (['/api/v1/auth/login/local', '/api/v1/auth/register'].includes(path)) sessions.push({at: Date.now(), viewer: expected, by: entry.page});
    }
    if ((entry.secret && path !== '/api/v1/auth/me') || path.startsWith('/_next/static/')) return;
    entry.read = response.text().then(text => { entry.text = text; }, () => { entry.unread = true; });
  });
}
record(user);
record(operatorContext);
await user.exposeBinding('ownerBrowserFrame', ({page}, frame) => { frames.push({page: nameOf(page), ...frame}); });
await user.addInitScript(observe);

async function open(context, name) {
  const page = await context.newPage();
  names.set(page, name);
  page.on('pageerror', error => {
    const recent = network.filter(entry => entry.page === name && entry.ended > Date.now() - 3000 && !entry.url.includes('/_next/static/'))
      .map(entry => `${entry.method} ${kindOf(entry)} ${entry.status}`);
    pageErrors.push({step, page: name, milliseconds_after_session_change: Date.now() - (sessions.at(-1)?.at ?? began),
      message: error.message.slice(0, 200), stack: error.stack?.split('\n').slice(1, 9).map(line => line.trim()), requests_before: recent});
  });
  return page;
}

const main = page => page.locator('main').first();
const shown = (page, text, timeout = 20000) => main(page).getByText(text, {exact: true}).first().waitFor({timeout});
const documentOf = page => page.evaluate(() => window.ownerBrowser.document);
const DENIED = 'Your session ended or your account changed. Reload the page and sign in again.';
const HELD = 'This Bot is paused because Bot Host cannot verify its owner. Your messages stay queued. Ask the operator to renew the authorization.';

async function call(page, path, {method = 'POST', body, csrf = true, probe = false} = {}) {
  const text = body === undefined ? undefined : JSON.stringify(body);
  const mark = `${method} ${job.origin}${path} ${text ?? ''}`;
  if (probe) probes.add(mark);
  const answer = page.evaluate(async ([target, verb, payload, protect]) => {
    const token = document.cookie.match(/csrf_token=([^;]+)/)?.[1];
    const response = await fetch(target, {method: verb, body: payload, headers: {
      ...(payload === undefined ? {} : {'Content-Type': 'application/json'}), ...(protect && token ? {'X-CSRF-Token': decodeURIComponent(token)} : {})}});
    return {status: response.status, answer: await response.text()};
  }, [path, method, text, csrf]);
  return answer.finally(() => probes.delete(mark));
}

async function shareSecrets(context) {
  const cookies = await context.cookies();
  await ask({op: 'secrets', values: cookies.filter(cookie => ['access_token', 'csrf_token'].includes(cookie.name)).map(cookie => cookie.value)});
}

async function submit(page, who, context) {
  expected = who;
  await page.locator('#email').fill(people[who].email);
  for (const field of await page.locator('input[type=password]').all()) await field.fill(people[who].secret);
  await page.locator('form button[type=submit]').click();
  await page.waitForURL(url => url.pathname.startsWith('/workspace'));
  await shareSecrets(context);
  if (await settles(page.getByRole('dialog').waitFor({timeout: 1500}))) {
    reopened.push({step, viewer: who});
    await page.keyboard.press('Escape');
    await page.getByRole('dialog').waitFor({state: 'detached'});
  }
}

async function signUp(page, who) {
  await page.getByRole('button', {name: "Don't have an account? Sign up"}).click({timeout: 70000});
  await submit(page, who, user);
  scopes[who].id = JSON.parse((await call(page, '/api/v1/auth/me', {method: 'GET'})).answer).id;
}

const signIn = (page, who) => submit(page, who, user);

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

async function enroll(page, who) {
  const made = await call(page, '/api/v1/auth/pats', {body: {name: 'Bot Host', scopes: ['subagents:read'], expires_in_days: 1}});
  if (made.status !== 201) throw new Error('token not created: ' + made.status);
  const {id, token} = JSON.parse(made.answer);
  tokens[who] = id;
  const {account} = await ask({op: 'enroll', who, token});
  if (account !== scopes[who].id) throw new Error('the host enrolled another account');
}

async function classic(page, who) {
  const text = `classic-${who.toLowerCase()}-first`;
  await page.locator('a[href="/workspace/chats/new"]').first().click();
  await page.waitForURL(url => url.pathname === '/workspace/chats/new');
  const answer = page.waitForResponse(response => response.request().method() === 'POST' && response.url().endsWith('/runs/stream'));
  let sent = false;
  answer.then(() => { sent = true; }, () => { sent = true; });
  const composer = page.locator('textarea:visible').last();
  await composer.fill('say ' + text);
  while (!sent) {
    if (await composer.inputValue() === 'say ' + text) await composer.press('Enter');
    await Promise.race([answer.catch(() => undefined), sleep(1000)]);
  }
  await answer;
  await shown(page, 'Classic: ' + text, 60000);
  await page.waitForURL(url => /^\/workspace\/chats\/[0-9a-f-]{36}$/.test(url.pathname));
  threads[who] = new URL(page.url()).pathname.split('/').at(-1);
  scopes[who].classic.push(threads[who]);
}

async function createForm(page, who) {
  await page.locator('a[href="/workspace/bots"]').first().click();
  await page.getByRole('link', {name: 'Create Bot', exact: true}).click();
  await page.getByLabel('Bot name', {exact: true}).fill(botNames[who]);
  const answer = page.waitForResponse(response => new URL(response.url()).pathname.endsWith('/create'));
  await main(page).locator('form button[type=submit]').click();
  return answer;
}

async function createBot(page, who) {
  const answer = await createForm(page, who);
  Object.assign(bots[who], await answer.json());
  scopes[who].bot.push(bots[who].bot, bots[who].route);
  await page.waitForURL(url => url.searchParams.get('bot') === bots[who].bot);
}

const openBot = async (page, who) => {
  await page.locator('a[href="/workspace/bots"]').first().click();
  await main(page).locator(`a[href="/workspace/bots?bot=${bots[who].bot}"]`).click();
  await main(page).getByLabel('Message this Bot…').waitFor();
};

async function tell(page, who, text) {
  const answer = page.waitForResponse(response => new URL(response.url()).pathname.endsWith('/send'));
  await main(page).getByLabel('Message this Bot…').fill(text);
  await main(page).getByRole('button', {name: 'Send', exact: true}).click();
  const status = (await answer).status();
  if (status !== 202) throw new Error(`the desk answered ${status} to a message`);
  bots[who].sent.push(text);
}

const gate = (who, name) => join(job.units, bots[who].bot, name);

/** Start a turn whose model stops after its first word, and wait until that word is on screen. */
async function hold(page, who, text) {
  for (const name of ['release', 'waiting']) rmSync(gate(who, name), {force: true});
  await tell(page, who, text);
  await until(() => existsSync(gate(who, 'waiting')), 'the held turn', 90000);
  await main(page).getByText(botNames[who] + ':', {exact: true}).last().waitFor();
  const turns = JSON.parse((await call(page, `/bot-desk/${scopes[who].id}/history`, {body: {bot: bots[who].bot, route: bots[who].route}})).answer);
  const {seq, run_id: run} = turns.at(-1);
  scopes[who].bot.push(run);
  return {seq, run_id: run};
}

const release = who => writeFileSync(gate(who, 'release'), '');
const statusOf = async who => (await ask({op: 'status'})).bots[who];

async function residue(page, viewer, kinds) {
  const held = await page.evaluate(() => window.ownerBrowser.residue());
  return auditResidue(held, viewer, scopes, kinds);
}

const clean = async (name, page, viewer, kinds) => {
  const left = await residue(page, viewer, kinds);
  check(name, !left.length, left.length ? left : undefined);
};

/** Every desk operation on the Bot of `target`, sent by the page of `caller` with its own real session. */
async function intrude(page, caller, target, live) {
  const victim = {bot: bots[target].bot, route: bots[target].route};
  const text = `intruder-${caller}`;
  const selection = {...victim, config_version: bots[target].version};
  const bodies = {bots: {}, options: {}, history: victim, send: {...victim, id: text, text}, delete: victim,
    update: {...victim, display_name: text, instructions: '', policy: {avatar: 'bot', model: 'default', skills: [], tools: []}},
    handoff: {...victim, id: text + '-handoff', text, display_name: botNames[target]}, retry: {...victim, retry_token: 'x'},
    stream: {...victim, ...(live ?? {seq: 1, run_id: 'unknown'})}, create: {display_name: text}, items: selection,
    'item create': {...selection, action: 'create', key: text, title: text},
    'item move': {...selection, action: 'move', key: text + '-move', id: bots[target].items[0][0], revision: 2, state: 'canceled'}};
  const results = {};
  for (const [operation, body] of Object.entries(bodies)) {
    const path = operation.split(' ')[0];
    const answer = await call(page, `/bot-desk/${scopes[target].id}/${path}`, {body, probe: true});
    results[`${operation} at the address of ${target}`] = answer.status;
    if (['bots', 'options', 'create'].includes(operation)) continue;
    results[`${operation} on the Bot of ${target}`] = (await call(page, `/bot-desk/${scopes[caller].id}/${path}`, {body, probe: true})).status;
  }
  for (const operation of ['history', 'send']) {
    const {bot, ...unnamed} = bodies[operation];
    results[`${operation} by route only`] = (await call(page, `/bot-desk/${scopes[caller].id}/${operation}`, {body: unnamed, probe: true})).status;
  }
  results['own list without the CSRF header'] = (await call(page, `/bot-desk/${scopes[caller].id}/bots`, {body: {}, csrf: false, probe: true})).status;
  return results;
}

const saved = ({id, title, state, prompt, revision}) => [id, title, state, prompt, revision];

/** Open the panel in the session of `who`, load it by a click, and compare it with what this user saved. */
async function showItems(page, who) {
  const panel = itemsPanel(page, clicks);
  await panel.open();
  const {items} = await panel.load(who);
  for (const [, title] of bots[who].items) await panel.row(title).waitFor();
  return {panel, same: JSON.stringify(items.map(saved)) === JSON.stringify(bots[who].items)};
}

const refusedAll = results => Object.values(results).every(status => status >= 400 && status < 500);

async function classicReads(page, target) {
  const results = {};
  for (const [name, path, method, body] of [
    ['thread', `/api/threads/${threads[target]}`, 'GET'], ['state', `/api/threads/${threads[target]}/state`, 'GET'],
    ['runs', `/api/threads/${threads[target]}/runs`, 'GET'], ['history', `/api/threads/${threads[target]}/history`, 'POST', {limit: 1}]]) {
    const {status, answer} = await call(page, path, {method, body, probe: true});
    results[name] = {status, leaks: scopes[target].classic.some(marker => answer.replaceAll(threads[target], '').includes(marker))};
  }
  const listed = await call(page, '/api/threads/search', {body: {limit: 100}, probe: true});
  results.search = {status: listed.status, leaks: listed.answer.includes(threads[target])};
  return results;
}

const unreadable = results => Object.entries(results).every(([name, {status, leaks}]) => !leaks && (name === 'search' ? status === 200 : status >= 400 && status < 500));

const ALL = ['bot', 'classic'];

const lastSession = () => sessions.at(-1).at;
const deskAnswers = (page, since, wanted) => network.filter(entry => entry.page === page && !entry.probe && entry.ended > since
  && new URL(entry.url).pathname.startsWith('/bot-desk/') && wanted.includes(entry.status)).length;

async function suspend(disabled) {
  const cookie = (await operatorContext.cookies()).find(item => item.name === 'csrf_token').value;
  const answer = await operatorContext.request.patch(`${job.origin}/api/v1/admin/users/${scopes.A.id}`, {data: {disabled}, headers: {'X-CSRF-Token': cookie}});
  if (!answer.ok()) throw new Error('the operator could not change the account: ' + answer.status());
}

const report = {browser: browser.version()};
let first;
let second;
try {
  step = 'accounts';
  const operator = await open(operatorContext, 'operator');
  await operator.goto(job.origin + '/setup');
  await operator.locator('#confirmPassword').waitFor();
  await submit(operator, 'operator', operatorContext);
  scopes.operator.id = JSON.parse((await call(operator, '/api/v1/auth/me', {method: 'GET'})).answer).id;

  first = await open(user, 'first');
  await first.goto(job.origin + '/login');
  const document = await documentOf(first);
  await signUp(first, 'A');
  await enroll(first, 'A');
  await classic(first, 'A');
  await createBot(first, 'A');
  await tell(first, 'A', 'alder-first');
  await shown(first, 'Alder: alder-first', 90000);
  check('A gets a private Bot reply and a Classic reply', true);
  const alder = (await showItems(first, 'A')).panel;
  await alder.create('A', 'alder-private-item');
  bots.A.items = [saved(await alder.askOwner('A', 'alder-private-item', 'alder-private-question'))];
  const own = JSON.parse((await call(first, `/bot-desk/${scopes.A.id}/bots`, {body: {}})).answer);
  bots.A.version = own.find(({bot}) => bot === bots.A.bot).config_version;
  const live = await hold(first, 'A', 'hold-alder-switch');
  clicks.push({view: 'A', action: 'items'});
  const loading = first.waitForRequest(request => isItemPath(request.url()));
  await alder.button(RELOAD).click();
  await loading;
  check('A signs out with its Items on screen and another load in progress',
    await alder.row('alder-private-item').isVisible() && await alder.region.getByRole('status').isVisible());

  step = 'switch A to B';
  await signOut(first);
  await clean('nothing of A remains after the sign-out', first, null, ALL);
  await toLogin(first);
  await signUp(first, 'B');
  const refused = await createForm(first, 'B');
  const explained = await settles(first.getByText('ask the operator to enroll it on Bot Host.', {exact: false}).waitFor());
  check('an account that is not enrolled cannot create a Bot', refused.status() === 403 && explained, {status: refused.status(), explained});
  await enroll(first, 'B');
  const duringTurn = existsSync(gate('A', 'waiting')) && !existsSync(gate('A', 'release'));
  const intrusion = await intrude(first, 'B', 'A', live);
  check('B cannot reach the Bot of A during a live turn', duringTurn && refusedAll(intrusion), {live_turn: duringTurn, ...intrusion});
  release('A');
  const reads = await classicReads(first, 'A');
  check('B cannot read the Classic chat of A', unreadable(reads), reads);
  await classic(first, 'B');
  await createBot(first, 'B');
  await tell(first, 'B', 'birch-first');
  await shown(first, 'Birch: birch-first', 90000);
  await first.locator('a[href="/workspace/bots"]').first().click();
  await main(first).getByText('Birch', {exact: true}).waitFor();
  await openBot(first, 'B');
  const birch = await showItems(first, 'B');
  check('B starts with no Item', birch.same && await birch.panel.rows() === 0);
  bots.B.items = [saved(await birch.panel.create('B', 'birch-private-item'))];
  await clean('the Items panel of B holds nothing of A', first, 'B', ALL);
  await first.locator('a[href="/workspace/bots"]').first().click();
  await main(first).locator(`a[href="/workspace/bots?bot=${bots.B.bot}"]`).waitFor();
  const listed = await main(first).innerText();
  check('B sees its own Bot only', !listed.includes('Alder') && await main(first).locator('a[href*="?bot="]').count() === 1);
  await clean('nothing of A remains in the session of B', first, 'B', ALL);
  const sameDocument = await documentOf(first) === document;

  step = 'operator';
  const byOperator = await intrude(operator, 'operator', 'A', live);
  check('an administrator cannot reach the Bot of A', refusedAll(byOperator), byOperator);

  step = 'switch B to A';
  await signOut(first);
  await clean('nothing of B remains after the sign-out', first, null, ALL);
  await toLogin(first);
  await signIn(first, 'A');
  await openBot(first, 'A');
  await shown(first, 'Alder: alder-first');
  const finished = await settles(shown(first, 'Alder: hold-alder-switch', 60000));
  const kept = await showItems(first, 'A');
  check('A finds its own Item unchanged after the session of B', kept.same && await kept.panel.rows() === 1);
  check('A returns to its own conversation, and the turn finished while B was signed in', finished);
  await clean('nothing of B remains in the session of A', first, 'A', ALL);
  const back = await classicReads(first, 'B');
  check('A cannot read the Classic chat of B', unreadable(back), back);
  check('the switches A to B to A stayed in one document', sameDocument && await documentOf(first) === document);
  await first.goto(`${home}?bot=${bots.B.bot}`);
  const missing = await settles(first.getByText('This Bot is no longer available.').waitFor());
  check('the address of a Bot of B shows nothing to A', missing);

  step = 'stale tab';
  await openBot(first, 'A');
  await shown(first, 'Alder: alder-first');
  await showItems(first, 'A');
  await main(first).getByLabel('Message this Bot…').fill('alder-draft');
  second = await open(user, 'second');
  await second.goto(home);
  await main(second).getByText('Alder', {exact: true}).waitFor();
  await signOut(second);
  await toLogin(second);
  await signIn(second, 'B');
  await second.locator('a[href="/workspace/bots"]').first().click();
  await main(second).getByText('Birch', {exact: true}).waitFor();
  const hidden = await settles(first.getByText(DENIED).waitFor());
  check('the open tab of A hides its Bots after the switch in another tab', hidden);
  await clean('nothing of A remains in its open tab, the draft included', first, 'B');
  await sleep(6000);
  check('the open tab of A never shows a Bot of B', !(await first.evaluate(() => window.ownerBrowser.residue().text)).includes('Birch'));
  await signOut(second);
  await toLogin(second);
  await signIn(second, 'A');
  const returned = await settles(shown(first, 'Alder: alder-first'));
  const draft = returned ? await main(first).getByLabel('Message this Bot…').inputValue() : undefined;
  check('the Bot returns to that tab once A is verified again, without the draft', returned && draft === '', {returned});
  const empty = returned && !(await first.evaluate(() => window.ownerBrowser.residue().text)).includes('alder-private');
  check('the Items do not return with the Bot, until A loads them again', empty && (await showItems(first, 'A')).same);
  await second.close();

  step = 'suspend';
  await hold(first, 'A', 'hold-alder-live');
  const birchBefore = await statusOf('B');
  await first.waitForResponse(response => new URL(response.url()).pathname === '/api/thread-activity', {timeout: 45000});
  await suspend(true);
  sessions.push({at: Date.now(), viewer: null, by: 'operator'});
  const suspended = lastSession();
  check('the open conversation disappears after the suspension', await settles(first.getByText(DENIED).waitFor()));
  await clean('nothing of A remains after the suspension', first, null);
  second = await open(user, 'second');
  await second.goto(job.origin + '/login');
  const told = await settles(second.getByText('This account has been disabled. Contact your administrator.').waitFor({timeout: 5000}));
  check('the login page tells a suspended user why, and lets another user sign in', told && await second.locator('#email').isVisible(),
    {page: (await second.locator('body').innerText()).slice(0, 200)});
  if (!told) {
    await user.clearCookies();
    report.workaround = 'cookies cleared, because the login page did not open with the session of a suspended account';
    await second.goto(job.origin + '/login');
  }
  await signIn(second, 'B');
  const stopped = await until(async () => {
    const status = await statusOf('A');
    return status.held && status.phase === 'stopped' && status;
  }, 'the stop of the suspended Bot', 75000);
  timings.suspension_to_stopped_bot = Date.now() - suspended;
  const birchAfter = await statusOf('B');
  check('the host stops the Bot of A only', !birchBefore.held && !birchAfter.held && birchAfter.phase !== 'stopped', {a: stopped, b: birchAfter});
  await openBot(second, 'B');
  await shown(second, 'Birch: birch-first');

  step = 'outage';
  const outage = Date.now();
  await ask({op: 'gateway-stop'});
  const third = await open(user, 'third');
  await third.goto(`${home}?bot=${bots.A.bot}`);
  for (let count = 0; count < 2; count += 1) {
    await first.getByRole('button', {name: 'Retry', exact: true}).click();
    await sleep(500);
  }
  await until(() => deskAnswers('first', outage, [503]) >= 3, 'three desk answers during the outage', 40000);
  await clean('nothing of A returns to its open tab during the Gateway outage', first, 'B');
  await clean('nothing of A appears in a tab opened during the outage', third, 'B');
  const birchPaused = await until(async () => {
    const status = await statusOf('B');
    return status.held && status.phase === 'stopped' && status;
  }, 'the pause of the Bot of B', 75000);
  timings.outage_to_paused_bot = Date.now() - outage;
  check('the outage pauses the Bot of B too', true, birchPaused);
  await clean('the outage shows nothing of A to B', second, 'B');

  step = 'recovery';
  const recovery = Date.now();
  await ask({op: 'gateway-start'});
  await until(() => deskAnswers('first', recovery, [401, 403]) >= 1, 'a refusal after the outage', 30000);
  await clean('nothing of A returns to its open tab after the outage', first, 'B');
  const recovered = await settles(third.getByText('This Bot is no longer available.').waitFor({timeout: 30000}));
  check('the tab opened during the outage recovers for B, without the Bot of A', recovered);
  await clean('nothing of A appears in that tab after the outage', third, 'B');
  await third.close();
  await tell(second, 'B', 'birch-after-outage');
  check('B continues after the outage', await settles(shown(second, 'Birch: birch-after-outage', 90000)));
  release('A');
  await suspend(false);
  await signOut(second);
  await toLogin(second);
  await signIn(second, 'A');
  check('the interrupted turn of A runs again after the suspension ends', await settles(shown(first, 'Alder: hold-alder-live', 60000)));
  await second.close();

  step = 'token';
  await hold(first, 'A', 'hold-alder-token');
  const revoked = Date.now();
  const removal = await call(first, `/api/v1/auth/pats/${tokens.A}`, {method: 'DELETE'});
  const paused = await settles(first.getByText(HELD).waitFor({timeout: 75000}));
  timings.token_revocation_to_notice = Date.now() - revoked;
  const heldState = await until(async () => {
    const status = await statusOf('A');
    return status.held && status.phase === 'stopped' && status;
  }, 'the stop after the token revocation', 30000);
  check('a revoked token pauses the Bot and the page of its owner says so', removal.status === 200 && paused, heldState);
  release('A');
  await enroll(first, 'A');
  check('the queued turn runs after a new token', await settles(shown(first, 'Alder: hold-alder-token', 120000)));

  step = 'negative control';
  const planted = Date.now();
  const recorded = frames.length;
  await first.evaluate(([key, text]) => {
    window.ownerBrowser.client().setQueryData(['bots', key], [{display_name: text}]);
    window.sessionStorage.setItem('planted', text);
    const note = document.createElement('p');
    note.textContent = text;
    document.body.append(note);
  }, ['planted', 'Birch birch-first']);
  await until(() => frames.length > recorded, 'the planted frame');
  await sleep(500);
  const rules = new Set((await residue(first, 'A')).map(item => item.rule));
  const control = frames.splice(recorded);
  for (const item of auditFrames([...control, {page: 'first', at: Date.now() + 1000, text: ''}], {scopes, sessions, requests: network})) rules.add(item.rule);
  const wanted = ['residue-on-page', 'residue-in-cache', 'bot-data-in-storage', 'foreign-text-on-screen'];
  frames.push({page: 'first', at: planted, text: ''});
  check('planted leaks are detected', wanted.every(rule => rules.has(rule)), [...rules].sort());
  report.finished = true;
} catch (error) {
  report.error = {step, message: error.message.split('\n').slice(0, 4).join('\n')};
  const page = second && !second.isClosed() ? second : first;
  for (const [name, item] of [['first', first], ['second', second]]) {
    if (item && !item.isClosed()) report.error[name] = (await item.locator('body').innerText().catch(() => '')).slice(-600);
  }
  if (page && job.screenshot) await page.screenshot({path: job.screenshot}).catch(() => undefined);
}

const settled = Date.now();
await shareSecrets(user).catch(() => undefined);
await browser.close();
await Promise.race([Promise.all(network.flatMap(entry => [entry.identified, entry.read])), sleep(5000)]);
frames.push(...['first', 'second', 'third'].map(page => ({page, at: settled, text: ''})));
const labels = Object.fromEntries(Object.entries(scopes).filter(([, scope]) => scope.id).map(([label, scope]) => [scope.id, label]));
for (const entry of network) entry.viewer = labels[entry.subject];
const context = {scopes, sessions, requests: network};
const itemCalls = network.filter(entry => isDesk(entry) && isItemPath(entry.url) && !entry.probe)
  .map(entry => ({view: labels[new URL(entry.url).pathname.split('/')[2]], action: entry.url.endsWith('/items') ? 'items' : JSON.parse(entry.body).action}));
const classicText = auditFrames(frames, context, ['classic']);
const readable = network.filter(entry => entry.status >= 200 && entry.status < 300 && entry.text !== undefined);
const seen = label => readable.filter(entry => entry.viewer === label && scopes[label].bot.some(marker => entry.text.includes(marker))).length;
const delays = sessions.flatMap((change, index) => {
  if (change.viewer || change.by === 'first') return [];
  const refusal = refusedAt('first', {start: change.at, end: sessions[index + 1]?.viewer === 'A' ? sessions[index + 1].at : Infinity}, network);
  return refusal ? [{after: change.by, milliseconds: refusal - change.at}] : [];
});
Object.assign(report, {
  checks, timings,
  violations: [...auditRequests(network, {scopes, origin: job.origin}), ...auditFrames(frames, context), ...classicText.filter(item => item.same_tab),
    ...compareItemCalls(itemCalls, clicks)],
  classic_text_after_switch: classicText.filter(item => !item.same_tab),
  counts: {requests: network.length, desk: tally(network.filter(isDesk), entry => `${kindOf(entry).slice(5)} ${entry.status ?? 'cancelled'}${entry.probe ? ' probe' : ''}`), frames: frames.length, session_changes: sessions.length,
    responses_with_own_bot_data: {A: seen('A'), B: seen('B')}, first_refusal_in_the_open_tab: delays,
    unread_responses: tally(network.filter(entry => entry.unread), entry => `${kindOf(entry)} ${entry.status}`), unidentified_requests: network.filter(entry => entry.unidentified).length},
  page_errors: pageErrors, settings_dialog_reopened: reopened, bots, threads, ids: Object.fromEntries(Object.entries(scopes).map(([label, scope]) => [label, scope.id])),
  runs: Object.fromEntries(['A', 'B'].map(label => [label, scopes[label].bot.slice(4)])),
});
emit({op: 'report', report});
process.exit(0);
