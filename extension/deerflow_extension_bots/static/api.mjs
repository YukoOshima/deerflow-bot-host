/** The requests of the page, and the shape of every answer that it accepts. No state. */
export const ROUTE = '/api/extensions/bots/';

export class Refused extends Error {
  constructor(kind, status = 0, detail = undefined) {
    super(kind);
    Object.assign(this, {kind, status, detail});
  }
}

/** Why a request failed. Only this extension's own answers carry a code, so a bare 409 is the Gateway's: another account is signed in. */
export function kindOf(status, body) {
  const code = body?.code;
  if (status === 401 || code === 'session' || (status === 409 && !code)) return 'changed';
  if (status === 403) return code === 'no_access' ? 'no_access' : 'changed';
  if (['stale', 'limit', 'missing', 'large', 'unsupported'].includes(code)) return code;
  return code === 'conflict' || code === 'invalid' ? 'gone' : 'unavailable';
}

/** The route's own 503: the desk or the host did nothing. A bare 503, for example of a proxy, says nothing about that. */
export const didNothing = error => error instanceof Refused && error.detail?.code === 'unavailable';

export function client(context) {
  async function post(operation, body, signal) {
    signal.throwIfAborted();
    let response;
    try {
      response = await context.requestBackend(ROUTE + operation, {method: 'POST', headers: {'Content-Type': 'application/json'}, body: JSON.stringify(body), signal});
    } catch (error) {
      signal.throwIfAborted();
      throw new Refused(error?.name === 'UnauthorizedError' ? 'changed' : 'unavailable');
    }
    if (response.ok) return response;
    const detail = await response.json().catch(() => undefined);
    signal.throwIfAborted();
    throw new Refused(kindOf(response.status, detail), response.status, detail);
  }
  /** `read` checks the answer. One that it does not accept is no answer: the change can be stored. */
  async function ask(operation, body, signal, read) {
    const response = await post(operation, body, signal);
    try {
      const answer = read(await response.json());
      signal.throwIfAborted();
      return answer;
    } catch {
      signal.throwIfAborted();
      throw new Refused('unavailable');
    }
  }
  return {post, ask};
}

/** Yield {event, data} of each complete frame. */
export async function* framesOf(body) {
  const reader = body.pipeThrough(new TextDecoderStream()).getReader();
  let rest = '';
  try {
    for (;;) {
      const {value, done} = await reader.read();
      if (done) return;
      const blocks = (rest + value).split('\n\n');
      rest = blocks.pop();
      for (const block of blocks) {
        const field = name => block.split('\n').find(line => line.startsWith(name + ': '))?.slice(name.length + 2);
        if (field('event')) yield {event: field('event'), data: JSON.parse(field('data') ?? 'null')};
      }
    }
  } finally {
    reader.cancel().catch(() => undefined);
  }
}

const need = (met, value) => {
  if (!met) throw new TypeError('unexpected answer');
  return value;
};
const isText = value => typeof value === 'string';
const isName = value => isText(value) && value !== '';
const isObject = value => typeof value === 'object' && value !== null && !Array.isArray(value);
const list = (value, read) => need(Array.isArray(value), value).map(read);
const names = value => list(value, entry => need(isName(entry), entry));

const policyOf = value => need(isObject(value) && isName(value.avatar) && isName(value.model), {
  avatar: value.avatar, model: value.model, skills: names(value.skills), tools: names(value.tools), ...(value.mcp === undefined ? {} : {mcp: names(value.mcp)})});

export const botsOf = answer => list(answer, bot => need(isObject(bot) && isName(bot.bot) && isName(bot.route) && isText(bot.phase), {
  bot: bot.bot, route: bot.route, phase: bot.phase, display_name: isText(bot.display_name) ? bot.display_name : '', instructions: isText(bot.instructions) ? bot.instructions : '',
  deleting: bot.deleting === true, held: bot.held === true, editable_blocked: bot.editable_blocked === true,
  policy: bot.policy ? policyOf(bot.policy) : null,
  ...(isName(bot.retry_token) ? {retry_token: bot.retry_token} : {}), ...(isName(bot.config_version) ? {config_version: bot.config_version} : {})}));

export const turnsOf = answer => list(answer, turn => need(isObject(turn) && Number.isInteger(turn.seq) && isText(turn.text) && (turn.reply === null || isText(turn.reply))
  && (turn.run_id === undefined || turn.run_id === null || isName(turn.run_id)), turn));

const entriesOf = value => list(value ?? [], entry => need(isObject(entry) && isName(entry.id) && isName(entry.label),
  {id: entry.id, label: entry.label, description: isText(entry.description) ? entry.description : '', server: isText(entry.server) ? entry.server : ''}));
export const optionsOf = answer => need(isObject(answer) && (answer.model === null || isText(answer.model)), {
  model: answer.model, tools: names(answer.tools), unavailable: names(answer.unavailable ?? []),
  models: entriesOf(answer.models), marketplace: entriesOf(answer.marketplace), mcp: entriesOf(answer.mcp)});

/** Whether this account may have Bots: `needed` if its user can allow it here, `closed` if only the operator can. */
export const accessOf = answer => need(isObject(answer) && ['ready', 'needed', 'closed'].includes(answer.state), answer.state);

export const registeredOf = answer => need(isObject(answer) && isName(answer.bot) && isName(answer.route), {bot: answer.bot, route: answer.route});

export const acceptedOf = bot => answer => need(isObject(answer) && answer.bot === bot && Number.isInteger(answer.seq) && answer.seq > 0, answer);

export const filesOf = answer => need(isObject(answer) && typeof answer.more === 'boolean', {more: answer.more, files: list(answer.files, file => need(isObject(file)
  && isName(file.path) && Number.isInteger(file.size) && typeof file.modified === 'number', {path: file.path, size: file.size, modified: file.modified}))});
/** The bytes of one file. */
export const contentOf = path => answer => need(isObject(answer) && answer.path === path && isText(answer.content), Uint8Array.from(atob(answer.content), byte => byte.charCodeAt(0)));

const STATES = ['planned', 'in_progress', 'waiting', 'needs_you', 'done', 'canceled'];
export const itemOf = value => need(isObject(value) && isName(value.id) && isText(value.title) && STATES.includes(value.state) && (value.prompt === null || isText(value.prompt))
  && Number.isInteger(value.revision) && value.revision > 0 && typeof value.created_at === 'number' && typeof value.updated_at === 'number', value);
export const itemsOf = answer => list(need(isObject(answer), answer).items, itemOf);
