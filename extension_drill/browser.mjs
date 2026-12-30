/** Shared parts of the browser scripts: the pipe to drill.py, waiting, checks, and requests with the real session of a page. */
import {createRequire} from 'node:module';
import {join} from 'node:path';
import {createInterface} from 'node:readline';

const lines = createInterface({input: process.stdin})[Symbol.asyncIterator]();
const receive = async () => JSON.parse((await lines.next()).value);
const emit = message => process.stdout.write(JSON.stringify(message) + '\n');
let turn = Promise.resolve();

export function ask(message) {
  const answer = turn.then(async () => {
    emit(message);
    const reply = await receive();
    if (reply.error) throw new Error(`${message.op}: ${reply.error}`);
    return reply;
  });
  turn = answer.catch(() => undefined);
  return answer;
}

export const job = await receive();
const {chromium} = createRequire(join(job.frontend, 'package.json'))('@playwright/test');
export const browser = await chromium.launch({headless: !job.headed,
  args: ['--host-resolver-rules=MAP * ~NOTFOUND, EXCLUDE localhost, EXCLUDE 127.0.0.1', '--disable-background-networking']});
export const options = {locale: 'en-US', viewport: {width: 1440, height: 900}};

export const checks = {};
const began = Date.now();
export function check(name, passed, detail) {
  checks[name] = {passed: !!passed, ...(detail === undefined ? {} : {detail})};
  process.stderr.write(`${Math.round((Date.now() - began) / 1000)}s ${passed ? 'pass' : 'FAIL'} ${name}${detail === undefined ? '' : ' ' + JSON.stringify(detail).slice(0, 400)}\n`);
}

export const sleep = milliseconds => new Promise(resolve => setTimeout(resolve, milliseconds));
export async function until(read, what, timeout = 30000, every = 50) {
  const deadline = Date.now() + timeout;
  for (;;) {
    const value = await read();
    if (value) return value;
    if (Date.now() > deadline) throw new Error('timeout: ' + what);
    await sleep(every);
  }
}
export const settles = promise => promise.then(() => true, () => false);

/** One request in the page, as the workspace itself sends it: same origin, session cookies, CSRF header. */
export const call = (page, path, {method = 'POST', body, viewer} = {}) => page.evaluate(async ([target, verb, payload, account]) => {
  const token = document.cookie.match(/csrf_token=([^;]+)/)?.[1];
  const response = await fetch(target, {method: verb, body: payload, headers: {...(payload === undefined ? {} : {'Content-Type': 'application/json'}),
    ...(token ? {'X-CSRF-Token': decodeURIComponent(token)} : {}), ...(account ? {'X-Deerflow-Plugin-Viewer': account} : {})}});
  return {status: response.status, answer: await response.text()};
}, [path, method, body === undefined ? undefined : JSON.stringify(body), viewer]);

export async function shareSecrets(context) {
  const cookies = await context.cookies();
  await ask({op: 'secrets', values: cookies.filter(cookie => ['access_token', 'csrf_token'].includes(cookie.name)).map(cookie => cookie.value)});
}

export const median = values => [...values].sort((a, b) => a - b)[Math.floor(values.length / 2)];
export const spread = values => ({count: values.length, median: Math.round(median(values)), max: Math.round(Math.max(...values))});

/** Time of N classic requests, one after the other, in milliseconds. */
export const classicLatency = async (page, count = 20) => spread(await page.evaluate(async total => {
  const times = [];
  for (let index = 0; index < total; index += 1) {
    const started = performance.now();
    const response = await fetch('/api/v1/auth/me', {cache: 'no-store'});
    await response.arrayBuffer();
    if (response.status !== 200) throw new Error('me answered ' + response.status);
    times.push(performance.now() - started);
  }
  return times;
}, count));

export function finish(report) {
  emit({op: 'report', report: {browser: browser.version(), checks, ...report}});
  process.exit(0);
}
