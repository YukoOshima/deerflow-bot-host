/** The form with the settings of one Bot. */
import {keyOf, latestOf, nameOf} from '../desk/bots.mjs';
import {didNothing, refusedAs} from '../desk/client.mjs';
import {avatarPicker} from '../ui/avatar.mjs';
import {button, focused, focusOn, icon, node, show} from '../ui/dom.mjs';
import {catalogPicker, choices, modelPicker, SKILLS, unavailable} from './catalog.mjs';
import {editsOf} from './shared.mjs';

const LIMIT = 64;

/**
 * `latest` gives the Bot as the list shows it now; `bot` is the version that the form was opened with.
 * Unsaved changes stay in the session with that version, so an old draft can never be saved over newer settings.
 */
export function profile(app, opened, latest, options, work) {
  const {text, session, signal, desk, lost, go, refresh} = app;
  const edits = editsOf(session);
  const key = keyOf(opened);
  const kept = edits.get(key);
  const bot = kept?.bot ?? opened;
  let stale = false;
  let policy = kept?.policy ?? bot.policy ?? {avatar: 'bot', model: 'default', skills: [], tools: options.tools};
  let reading = false;
  let saving = false;
  let reloading = false;
  let rejected = false;
  let failed = '';
  let warned = false;
  let pickers = [];
  const read = () => policy;

  const face = avatarPicker(app, {choose: avatar => change({avatar}), reading(value) { reading = value; update(); }});
  const name = node('input', {required: true, maxLength: 64, value: kept?.name ?? nameOf(bot), placeholder: text.example, autocomplete: 'off', oninput: () => edited()});
  const instructions = node('textarea', {maxLength: 1500, value: kept?.instructions ?? bot.instructions, placeholder: text.hint, oninput: () => edited()});
  const inside = node('div', {className: 'advanced'});
  const advanced = node('details', {}, node('summary', {}, icon('open'), text.advanced, node('span', {className: 'note'}, text.advancedHint)), inside);
  const unverified = node('p', {role: 'alert', className: 'problem', hidden: true});
  const missingText = node('p', {hidden: true});
  const discard = button(text.discardMissing, {onclick() {
    const missing = unavailable(policy, options);
    const keep = key => policy[key].filter(id => !missing[key].includes(id));
    change({skills: keep('skills'), tools: keep('tools'), ...(policy.mcp ? {mcp: keep('mcp')} : {})}, true);
    focusOn(save.disabled ? name : save);
  }});
  const missing = node('div', {role: 'alert', className: 'stack problem retry'}, node('p', {}, text.missingChoice), missingText, discard);
  const tooMany = node('p', {role: 'alert', className: 'problem'}, text.tooMany);
  const blocked = node('p', {role: 'alert', className: 'problem', hidden: true});
  const awake = node('p', {role: 'status', className: 'note'}, text.sleepFirst);
  const problem = node('p', {role: 'alert', className: 'problem', hidden: true});
  const reload = button(text.reloadProfile, {async onclick() {
    reloading = true;
    work.set(true);
    const bots = await refresh();
    if (signal.aborted) return;
    work.set(false);
    const current = bots && latestOf(bots, bot);
    if (current) return startAgain(current);
    reloading = false;
    unreachable.hidden = false;
    update();
  }});
  const unreachable = node('p', {hidden: true}, text.offline);
  const conflict = node('div', {role: 'alert', className: 'stack problem retry'}, node('p', {}, text.profileChanged), reload, unreachable);
  const startAgain = current => {
    edits.delete(key);
    go.settings(current);
  };
  const unsaved = node('div', {className: 'row'}, node('p', {className: 'note'}, text.unsaved), button(text.discardEdits, {className: 'plain', onclick: () => startAgain(latest())}));
  const save = button(text.save, {type: 'submit', className: 'primary save'});
  const fields = node('fieldset', {}, face.element, node('label', {className: 'field'}, text.name, name), node('label', {className: 'field'}, text.instructions, instructions),
    node('p', {className: 'note'}, text.privacy), advanced, unverified, missing, tooMany, blocked, awake, problem, conflict, unsaved, save);
  const form = node('form', {}, fields);

  function edited() {
    edits.set(key, {bot, name: name.value, instructions: instructions.value, policy});
    update();
  }
  function change(part, redraw = false) {
    policy = {...policy, ...part};
    if (redraw) for (const picker of pickers) picker.draw();
    edited();
  }
  function offer(offered) {
    options = offered;
    pickers = [
      modelPicker(text, options, read, part => change(part, true)),
      choices(text, {title: text.skills, hint: text.skillHint, ids: SKILLS, key: 'skills'}, read, change),
      catalogPicker(text, {title: text.marketplace, hint: text.marketHint, link: text.marketLink, address: '/workspace/capabilities?tab=skills', find: text.searchSkills, key: 'skills',
        items: options.marketplace.map(skill => ({...skill, id: 'skill:' + skill.id})), down: options.unavailable.includes('marketplace'), unverified: () => unavailable(policy, options).unverifiedSkills}, read, change),
      choices(text, {title: text.tools, hint: text.toolHint, ids: options.tools, key: 'tools'}, read, change),
      catalogPicker(text, {title: text.mcp, hint: text.mcpHint, link: text.mcpLink, address: '/workspace/capabilities?tab=plugins', find: text.searchMcp, key: 'mcp',
        items: options.mcp, down: options.unavailable.includes('mcp'), unverified: () => unavailable(policy, options).unverifiedMcp}, read, change),
    ];
    inside.replaceChildren(...pickers.map(picker => picker.element));
    for (const picker of pickers) picker.draw();
    update();
  }
  function update() {
    const now = latest();
    const found = unavailable(policy, options);
    const removed = [...found.skills, ...found.tools, ...found.mcp];
    const many = policy.skills.length > LIMIT || (policy.mcp?.length ?? 0) > LIMIT;
    const isBlocked = now.phase === 'blocked';
    const locked = now.phase !== 'stopped' && !(isBlocked && now.editable_blocked);
    const changed = rejected || (!saving && now.config_version !== bot.config_version);
    const wrong = many || found.model || found.unverified.length > 0 || removed.length > 0;
    if (wrong && !warned) advanced.open = true;
    warned = wrong;
    show(unverified, found.unverified.length ? `${text.unverifiedChoices}: ${found.unverified.join(', ')}` : '');
    missing.hidden = !found.model && !removed.length;
    show(missingText, removed.join(', '));
    discard.hidden = !removed.length;
    tooMany.hidden = !many;
    show(blocked, isBlocked ? now.editable_blocked ? text.blockedEditable : text.blocked : '');
    awake.hidden = isBlocked || !locked;
    show(problem, failed && !rejected ? failed : !bot.config_version && !changed ? text.versionMissing : '');
    conflict.hidden = !changed;
    unsaved.hidden = changed || !edits.has(key);
    reload.disabled = reloading;
    fields.disabled = work.busy;
    save.disabled = work.busy || reading || stale || wrong || locked || changed || reloading || !bot.config_version || !name.value.trim();
    show(save, saving ? text.saving : text.save);
  }
  form.onsubmit = async event => {
    event.preventDefault();
    if (save.disabled || work.busy) return;
    const held = !!focused(save);
    const wanted = {display_name: name.value.trim(), instructions: instructions.value.trim(), policy};
    saving = true;
    failed = '';
    work.set(true);
    try {
      await desk.update(bot, wanted, signal);
      edits.delete(key);
      go.chat({...latest(), ...wanted});
      void refresh();
      return;
    } catch (error) {
      if (signal.aborted || lost(error)) return;
      rejected = refusedAs(error, 'stale');
      failed = didNothing(error) ? text.offline : text.saveFailed;
    }
    saving = false;
    work.set(false);
    if (held && !focused(form)) focusOn(save.disabled ? name : save);
    void refresh();
  };
  work.watch(update);
  face.draw(policy.avatar);
  offer(options);
  return {element: form, update, offer(offered) {
    stale = false;
    offer(offered);
  }, expire() {
    stale = true;
    update();
  }};
}
