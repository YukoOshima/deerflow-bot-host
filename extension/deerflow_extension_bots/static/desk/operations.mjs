/** What the page can ask the desk: the request of each operation, and the answer that it accepts. No state. */
import {identityOf} from './bots.mjs';
import {client, framesOf} from './client.mjs';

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

const botsOf = answer => list(answer, bot => need(isObject(bot) && isName(bot.bot) && isName(bot.route) && isText(bot.phase), {
  bot: bot.bot, route: bot.route, phase: bot.phase, display_name: isText(bot.display_name) ? bot.display_name : '', instructions: isText(bot.instructions) ? bot.instructions : '',
  deleting: bot.deleting === true, held: bot.held === true, editable_blocked: bot.editable_blocked === true,
  policy: bot.policy ? policyOf(bot.policy) : null,
  ...(isName(bot.retry_token) ? {retry_token: bot.retry_token} : {}), ...(isName(bot.config_version) ? {config_version: bot.config_version} : {})}));

const turnsOf = answer => list(answer, turn => need(isObject(turn) && Number.isInteger(turn.seq) && isText(turn.text) && (turn.reply === null || isText(turn.reply))
  && (turn.run_id === undefined || turn.run_id === null || isName(turn.run_id)), turn));

const entriesOf = value => list(value ?? [], entry => need(isObject(entry) && isName(entry.id) && isName(entry.label),
  {id: entry.id, label: entry.label, description: isText(entry.description) ? entry.description : '', server: isText(entry.server) ? entry.server : ''}));
const optionsOf = answer => need(isObject(answer) && (answer.model === null || isText(answer.model)), {
  model: answer.model, tools: names(answer.tools), unavailable: names(answer.unavailable ?? []),
  models: entriesOf(answer.models), marketplace: entriesOf(answer.marketplace), mcp: entriesOf(answer.mcp)});

/** Whether this account may have Bots: `needed` if its user can allow it here, `closed` if only the operator can. */
const accessOf = answer => need(isObject(answer) && ['ready', 'needed', 'closed'].includes(answer.state), answer.state);

const registeredOf = answer => need(isObject(answer) && isName(answer.bot) && isName(answer.route), {bot: answer.bot, route: answer.route});

const acceptedOf = bot => answer => need(isObject(answer) && answer.bot === bot && Number.isInteger(answer.seq) && answer.seq > 0, answer);

const filesOf = answer => need(isObject(answer) && typeof answer.more === 'boolean', {more: answer.more, files: list(answer.files, file => need(isObject(file)
  && isName(file.path) && Number.isInteger(file.size) && typeof file.modified === 'number', {path: file.path, size: file.size, modified: file.modified}))});
/** The bytes of one file. */
const contentOf = path => answer => need(isObject(answer) && answer.path === path && isText(answer.content), Uint8Array.from(atob(answer.content), byte => byte.charCodeAt(0)));

const STATES = ['planned', 'in_progress', 'waiting', 'needs_you', 'done', 'canceled'];
const itemOf = value => need(isObject(value) && isName(value.id) && isText(value.title) && STATES.includes(value.state) && (value.prompt === null || isText(value.prompt))
  && Number.isInteger(value.revision) && value.revision > 0 && typeof value.created_at === 'number' && typeof value.updated_at === 'number', value);
const itemsOf = answer => list(need(isObject(answer), answer).items, itemOf);
/** The Item that this request asked for. */
const changedOf = request => answer => {
  const item = itemOf(answer.item);
  return need(request.action === 'create' ? item.title === request.title
    : item.id === request.id && item.state === request.state && item.revision === request.revision + 1, item);
};
/** An answer that names this Bot in `field`. */
const namesBot = (field, {bot}) => answer => need(answer[field] === bot);

export function deskOf(context) {
  const {post, ask} = client(context);
  return {
    access: signal => ask('access', {}, signal, accessOf),
    connect: signal => ask('connect', {}, signal, accessOf),
    options: signal => ask('options', {}, signal, optionsOf),
    bots: signal => ask('bots', {}, signal, botsOf),
    create: (wanted, signal) => ask('create', wanted, signal, registeredOf),
    update: (bot, wanted, signal) => ask('update', {...identityOf(bot), config_version: bot.config_version, ...wanted}, signal, registeredOf),
    remove: (bot, signal) => ask('delete', identityOf(bot), signal, namesBot('deleting', bot)),
    retry: (bot, signal) => ask('retry', {...identityOf(bot), retry_token: bot.retry_token}, signal, namesBot('retrying', bot)),
    history: (bot, signal) => ask('history', identityOf(bot), signal, turnsOf),
    send: (bot, id, text, signal) => ask('send', {...identityOf(bot), id, text}, signal, acceptedOf(bot.bot)),
    /** The frames of one Run. */
    stream: async (bot, seq, run, signal) => framesOf((await post('stream', {...identityOf(bot), seq, run_id: run}, signal)).body),
    files: (bot, signal) => ask('files', identityOf(bot), signal, filesOf),
    file: (bot, path, signal) => ask('file', {...identityOf(bot), path}, signal, contentOf(path)),
    items: (selection, signal) => ask('items', selection, signal, itemsOf),
    changeItem: (request, signal) => ask('item', request, signal, changedOf(request)),
  };
}
