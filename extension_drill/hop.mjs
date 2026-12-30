/** The transport alone: browser <- ingress <- contributed route <- fake desk. `drill.py hop` starts it. */
import {ask, browser, call, check, classicLatency, finish, job, options, settles, shareSecrets, sleep, spread, until} from './browser.mjs';

const ROUTE = '/api/extensions/bots/stream';
const HELD = 5; // Chromium opens at most six HTTP/1.1 connections to one origin per profile.
const ids = {};
const measured = {};

async function signedUp(who, origin) {
  const context = await browser.newContext(options);
  const page = await context.newPage();
  await page.goto(origin + '/login');
  const made = await call(page, '/api/v1/auth/register', {body: {email: job.people[who].email, password: job.people[who].secret}});
  if (made.status !== 201) throw new Error('not registered: ' + made.status);
  await shareSecrets(context);
  ids[who] = JSON.parse((await call(page, '/api/v1/auth/me', {method: 'GET'})).answer).id;
  return page;
}

/** Read one stream in the page. `stop` aborts it after the first bytes. */
const read = (page, bot, {path = ROUTE, stop = false} = {}) => page.evaluate(async ([target, mode, leave]) => {
  const abort = new AbortController();
  const token = decodeURIComponent(document.cookie.match(/csrf_token=([^;]+)/)[1]);
  const started = Date.now();
  const result = {parts: [], bytes: 0};
  try {
    const response = await fetch(target, {method: 'POST', signal: abort.signal, headers: {'Content-Type': 'application/json', 'X-CSRF-Token': token},
      body: JSON.stringify({bot: mode, route: 'r', seq: 1, run_id: 'run-1'})});
    Object.assign(result, {status: response.status, encoding: response.headers.get('content-encoding'), answered: Date.now() - started});
    const reader = response.body.pipeThrough(new TextDecoderStream()).getReader();
    let text = '';
    for (;;) {
      const {value, done} = await reader.read();
      if (done) break;
      result.first ??= Date.now() - started;
      if (leave) {
        abort.abort();
        break;
      }
      text += value;
      result.bytes += value.length;
      const blocks = text.split('\n\n');
      text = blocks.pop();
      for (const block of blocks) {
        const data = block.split('\n').find(line => line.startsWith('data: '));
        const message = data && JSON.parse(data.slice(6));
        if (message?.[0]?.sent) result.parts.push({content: message[0].content, late: Date.now() - message[0].sent, at: Date.now() - started});
        if (block.startsWith('event: end')) result.ended = true;
      }
    }
  } catch (error) {
    result.error = error.name;
  }
  result.lasted = Date.now() - started;
  return result;
}, [path, bot, stop]);

const timing = ({parts, ...result}) => ({...result, parts: parts.length, latest_part_ms: Math.round(Math.max(...parts.map(part => part.late))), arrivals_ms: parts.map(part => part.at)});
const open = async () => (await ask({op: 'desk'})).open;

async function drained(limit = 20000) {
  const started = Date.now();
  const done = await settles(until(async () => await open() === 0, 'closed desk connections', limit, 20));
  return {done, left: await open(), milliseconds: Date.now() - started};
}

async function piecewise(name, page) {
  const paced = await read(page, 'paced');
  measured[name].paced = timing(paced);
  check(`${name}: six pieces arrive one by one`, paced.ended && paced.parts.length === 6 && Math.max(...paced.parts.map(part => part.late)) < 250
    && paced.parts.at(-1).at - paced.parts[0].at > 2000 && !paced.encoding, measured[name].paced);
  await ask({op: 'hold'});
  const held = read(page, 'held');
  await until(async () => await open() === 1, 'the held stream');
  await sleep(1000);
  await ask({op: 'release'});
  const result = await held;
  measured[name].held = {first_byte_ms: result.first, ended_after_ms: result.lasted};
  check(`${name}: the first byte is there while the reply is held`, result.first < 500 && result.lasted > 1000, measured[name].held);
  const control = await read(page, 'paced', {path: '/api/extensions/drill-control/compressible'});
  measured[name].without_no_transform = timing(control);
}

async function aborts(name, page) {
  await ask({op: 'hold'});
  const seen = [];
  for (let index = 0; index < 20; index += 1) {
    const result = await read(page, 'held', {stop: true});
    if (result.status !== 200) throw new Error('stream answered ' + result.status);
    seen.push(await open());
  }
  const streams = await drained();
  measured[name].aborted_streams = {count: 20, open_right_after_each: spread(seen), ...streams};
  check(`${name}: twenty aborted streams leave no desk connection`, streams.done && Math.max(...seen) <= 3, measured[name].aborted_streams);
  const control = read(page, 'held');
  await until(async () => await open() === 1, 'a stream that stays');
  await sleep(500);
  check(`${name}: a stream that nobody aborts stays open`, await open() === 1);
  await ask({op: 'release'});
  await control;
  await page.evaluate(path => {
    const token = decodeURIComponent(document.cookie.match(/csrf_token=([^;]+)/)[1]);
    for (let index = 0; index < 5; index += 1) {
      const abort = new AbortController();
      fetch(path, {method: 'POST', signal: abort.signal, headers: {'Content-Type': 'application/json', 'X-CSRF-Token': token},
        body: JSON.stringify({bot: 'hang', route: 'r', seq: 1, run_id: 'run-1'})}).catch(() => undefined);
      setTimeout(() => abort.abort(), 500);
    }
  }, ROUTE);
  await until(async () => await open() === 5, 'five requests that the desk does not answer');
  await sleep(600);
  const hanging = await drained();
  measured[name].aborted_before_an_answer = {count: 5, ...hanging};
  check(`${name}: requests aborted before the desk answers are closed at the latest by the route's limit`, hanging.done && hanging.milliseconds < 16000, measured[name].aborted_before_an_answer);
}

async function load(name, page, others) {
  const result = {idle: await classicLatency(page)};
  await ask({op: 'hold'});
  const streams = others.flatMap(other => Array.from({length: HELD}, () => read(other, 'held')));
  await until(async () => await open() === streams.length, 'the held streams');
  result.held_streams = {open: await open(), ...await classicLatency(page)};
  await ask({op: 'release'});
  await Promise.all(streams);
  const hanging = others.flatMap(other => Array.from({length: HELD}, () => read(other, 'hang')));
  await until(async () => await open() === hanging.length, 'the requests that hang');
  result.hanging_desk = {open: await open(), ...await classicLatency(page)};
  const answers = await Promise.all(hanging);
  result.hanging_desk.answered = [...new Set(answers.map(answer => answer.status))];
  const blocked = call(others[0], '/api/extensions/drill-control/blocking', {body: {}});
  await sleep(200);
  result.blocking_control = await classicLatency(page, 3);
  await blocked;
  measured[name].classic_me_ms = result;
  check(`${name}: classic requests stay fast beside held streams and a hanging desk`,
    result.held_streams.max < 300 && result.hanging_desk.max < 300 && result.hanging_desk.answered.join() === '503', result);
  check(`${name}: the measurement notices a route that blocks`, result.blocking_control.max > 1000, result.blocking_control);
}

const report = {};
try {
  const a = await signedUp('A', job.origins.next);
  const b = await signedUp('B', job.origins.next);
  const pages = {next: a};
  pages.nginx = await a.context().newPage();
  await pages.nginx.goto(job.origins.nginx + '/login');
  const second = await b.context().newPage();
  await second.goto(job.origins.nginx + '/login');
  const third = await browser.newContext({...options, storageState: await a.context().storageState()});
  for (const name of ['next', 'nginx']) {
    measured[name] = {};
    await piecewise(name, pages[name]);
    await aborts(name, pages[name]);
    const extra = await third.newPage();
    await extra.goto(job.origins[name] + '/login');
    await load(name, pages[name], [name === 'next' ? b : second, extra]);
  }
  check('control: the Next.js proxy holds back a stream without no-transform', measured.next.without_no_transform.latest_part_ms > 1000, measured.next.without_no_transform);

  const slow = Promise.all([read(pages.next, 'silent'), read(pages.nginx, 'silent'), read(pages.next, 'beating'), read(pages.nginx, 'beating'), read(b, 'beating')]);
  await sleep(1500);
  const changed = await call(second, '/api/v1/auth/change-password', {body: {current_password: job.people.B.secret, new_password: job.people.B.next}});
  if (changed.status !== 200) throw new Error('the change was refused: ' + changed.status);
  await shareSecrets(b.context());
  const [silentNext, silentNginx, beatingNext, beatingNginx, revoked] = await slow;
  measured.idle = {next_without_heartbeat: silentNext, nginx_without_heartbeat: silentNginx, next_with_heartbeat_every_17_5_s: beatingNext, nginx_with_heartbeat_every_17_5_s: beatingNginx};
  check('a stream with heartbeats survives 35 s without text, through both', beatingNext.ended && beatingNginx.ended, measured.idle);
  measured.revoked_session = revoked;
  check('the Gateway alone does not end an open stream of a revoked session', revoked.ended && revoked.lasted > 34000, revoked);
  report.finished = true;
} catch (error) {
  report.error = error.message.split('\n').slice(0, 4).join('\n');
}
finish({...report, measured, ids});
