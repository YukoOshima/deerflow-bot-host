import assert from 'node:assert/strict';
import {readFileSync, writeFileSync, rmSync, mkdirSync} from 'node:fs';
import {createServer, request} from 'node:http';
import {createRequire} from 'node:module';

const require = createRequire(new URL('../.runtime/frontend/package.json', import.meta.url));
const {chromium} = require('@playwright/test');
const esbuild = require('./node_modules/.pnpm/esbuild@0.27.7/node_modules/esbuild');
const bundle = esbuild.buildSync({entryPoints: ['drills/hosted.js'], nodePaths: ['.runtime/frontend/node_modules'],
  bundle: true, write: false, format: 'esm'}).outputFiles[0].text;
const {targets, port, receipt} = JSON.parse(readFileSync(0, 'utf8'));
const servers = [];

async function ingress(name, target) {
  const server = createServer((incoming, outgoing) => {
    if (incoming.headers.host !== new URL(target.origin).host) return outgoing.writeHead(403).end();
    const path = incoming.url;
    if (name === 'unit' && ['/viewer', '/viewer.js', '/receipt'].includes(path)) {
      const [type, value] = {
        '/viewer': ['text/html', readFileSync('drills/hosted.html')],
        '/viewer.js': ['text/javascript', bundle],
        '/receipt': ['application/json', JSON.stringify(receipt)],
      }[path];
      return outgoing.writeHead(200, {'content-type': type, 'cache-control': 'no-store'}).end(value);
    }
    const api = path.startsWith('/api/');
    const url = (api ? target.api : `http://127.0.0.1:${port}`) + path.replace(/^\/api\/langgraph\//, '/api/');
    const upstream = request(url, {method: incoming.method, headers: incoming.headers}, response => {
      outgoing.writeHead(response.statusCode, response.headers);
      response.pipe(outgoing);
    });
    upstream.on('error', () => outgoing.destroy());
    outgoing.on('close', () => upstream.destroy());
    incoming.pipe(upstream);
  });
  await new Promise(resolve => server.listen(0, '127.0.0.1', resolve));
  servers.push(server);
  target.origin = `http://${name === 'unit' ? 'localhost' : '127.0.0.1'}:${server.address().port}`;
}

const browser = await chromium.launch();
const context = await browser.newContext();
const page = await context.newPage();
const visits = [];
const requests = new Map();
let current;
function endpointOf(url) {
  const {origin} = new URL(url);
  return Object.keys(targets).find(name => targets[name].origin === origin) ?? origin;
}
page.on('request', req => {
  const url = new URL(req.url());
  const endpoint = endpointOf(url);
  const source = req.isNavigationRequest() ? current.name : endpointOf(req.headers().referer || req.frame().url());
  const record = {source, endpoint, method: req.method(), path: url.pathname, last: req.headers()['last-event-id']};
  current.requests.push(record);
  requests.set(req, record);
});
page.on('response', res => { requests.get(res.request()).status = res.status(); });
page.on('requestfailed', req => { requests.get(req).failure = req.failure().errorText; });
page.on('pageerror', error => console.log('page error:', error.message));
await page.addInitScript(() => {
  window.writes = [];
  for (const method of ['setItem', 'removeItem', 'clear']) {
    const original = Storage.prototype[method];
    Storage.prototype[method] = function(key, value) {
      const result = original.apply(this, arguments);
      const ids = `${key} ${value}`.match(/[0-9a-f]{8}(?:-[0-9a-f]{4}){3}-[0-9a-f]{12}/gi);
      window.writes.push({store: this === localStorage ? 'local' : 'session', method, key, ids,
        run: key?.startsWith('lg:stream:') ? value : undefined});
      return result;
    };
  }
});

async function snapshot(includeWrites = false) {
  return page.evaluate(async include => ({local: Object.keys(localStorage), session: Object.keys(sessionStorage),
    caches: await caches.keys(), indexedDB: (await indexedDB.databases()).map(db => db.name),
    pointer: sessionStorage.getItem('lg:stream:same'), writes: include ? window.writes : undefined}), includeWrites);
}

async function hosted() {
  const target = targets.unit;
  current = {name: 'unit', requests: []};
  await page.goto(target.origin + '/viewer');
  await page.waitForFunction(() => document.querySelector('output').textContent === 'Heron: ');
  current.partial = await page.locator('output').textContent();
  const saved = await page.evaluate(key => JSON.parse(sessionStorage.getItem(key)), `bot:${receipt.thread_id}:${receipt.run_id}`);
  assert.ok(saved.id && saved.id !== '-1');
  const resumed = page.waitForRequest(req => req.headers()['last-event-id'] === saved.id);
  await page.reload();
  await resumed;
  writeFileSync(target.root + '/release', '');
  await page.waitForFunction(() => document.querySelector('p').textContent === 'Complete');
  current.final = await page.locator('output').textContent();
  assert.equal(current.final, 'Heron: hold-hosted');
  const joins = current.requests.filter(row => row.path.endsWith('/stream'));
  assert.equal(joins.length, 2);
  assert.ok(joins.every(row => row.path === `/api/threads/${receipt.thread_id}/runs/${receipt.run_id}/stream`));
  assert.deepEqual(joins.map(row => row.last), ['-1', saved.id]);
  console.log('hosted', current.partial, '->', current.final, 'cursor', saved.id);
  writeFileSync('evidence/hosted.json', JSON.stringify(current, null, 2) + '\n');
}

async function native(name, index) {
  const target = targets[name];
  rmSync(target.root + '/release', {force: true});
  current = {name, owner: target.owner, requests: []};
  visits.push(current);
  await page.goto(target.origin + '/workspace/chats/same');
  const input = page.locator('textarea:visible').last();
  await input.waitFor();
  current.before = await snapshot();
  const command = `hold-${name}-${index}`;
  await input.fill('IM: ' + command);
  const response = page.waitForResponse(res => res.url().endsWith('/runs/stream'));
  await input.press('Enter');
  const stream = await response;
  assert.equal(stream.status(), 200);
  current.run = stream.headers()['content-location'].split('/').at(-1);
  await page.waitForFunction(() => sessionStorage.getItem('lg:stream:same'));
  current.during = await snapshot();
  writeFileSync(target.root + '/release', '');
  await stream.finished();
  await page.waitForFunction(() => !sessionStorage.getItem('lg:stream:same'));
  await page.getByText(`Heron: ${command}`, {exact: true}).first().waitFor();
  current.after = await snapshot(true);
  console.log(name, current.run, current.requests.length, current.during.pointer);
}

try {
  mkdirSync('evidence', {recursive: true});
  console.log('Chromium', browser.version());
  for (const [name, target] of Object.entries(targets)) {
    await ingress(name, target);
    await context.addCookies(Object.entries(target.cookies).map(([key, value]) =>
      ({name: key, value, url: target.origin, httpOnly: key !== 'csrf_token'})));
  }
  await hosted();
  for (const [index, name] of ['classic', 'unit', 'classic'].entries()) await native(name, index);
  await page.close();
  const overlap = visits.flatMap(visit => visit.requests.filter(row => row.endpoint !== visit.name));
  const cross = visits.flatMap(visit => visit.requests.filter(row => row.endpoint !== row.source));
  const wrongWrites = visits.flatMap(visit => {
    const foreign = visits.filter(other => other.name !== visit.name).flatMap(other => [other.run, other.owner]);
    if (visit.name !== 'unit') foreign.push(receipt.run_id);
    return visit.after.writes.filter(row => (row.run && row.run !== visit.run) || row.ids?.some(id => foreign.includes(id)));
  });
  assert.ok(visits.every(visit => !visit.before.pointer && visit.run === visit.during.pointer && !visit.after.pointer));
  const counts = visits.map(visit => ({name: visit.name, requests: visit.requests.length,
    api: visit.requests.filter(row => row.path.startsWith('/api/')).length, writes: visit.after.writes.length}));
  console.log({counts, overlap: overlap.length, cross, wrongWrites});
  const log = visits.flatMap(visit => visit.requests.map(row => JSON.stringify({visit: visit.name, run: visit.run, ...row})));
  writeFileSync('evidence/requests.jsonl', log.join('\n') + '\n');
  const storage = visits.map(({requests, ...visit}) => visit);
  writeFileSync('evidence/native.json', JSON.stringify({counts, overlap, cross, wrongWrites, storage}, null, 2) + '\n');
} catch (error) {
  if (!page.isClosed() && current) console.log((await page.locator('body').innerText()).slice(-500), current.requests.slice(-10));
  throw error;
} finally {
  await browser.close();
  for (const server of servers) server.close();
}
