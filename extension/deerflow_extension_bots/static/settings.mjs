/** The settings of one Bot, and its deletion. */
import {didNothing, optionsOf, Refused, registeredOf} from './api.mjs';
import {avatarPicker} from './avatar.mjs';
import {catalogPicker, choices, modelPicker, SKILLS, unavailable} from './catalog.mjs';
import {button, focused, focusOn, icon, node, show} from './dom.mjs';
import {keyOf, latestOf, nameOf, topBar} from './list.mjs';

const LIMIT = 64;

/** Saving and deleting exclude each other. `watch` is told when either starts or ends. */
function oneAtATime() {
  const watchers = [];
  return {
    busy: false,
    watch: watcher => watchers.push(watcher),
    set(busy) {
      this.busy = busy;
      for (const watcher of watchers) watcher();
    },
  };
}

function removal({text, session, signal, ask, lost, go, refresh}, bot, work = oneAtATime()) {
  const problem = node('p', {role: 'alert', className: 'problem', hidden: true});
  const choice = node('div', {className: 'stack'});
  const offer = () => {
    const first = button(text.remove, {className: 'danger', onclick: confirm});
    choice.replaceChildren(first);
    return first;
  };
  function confirm() {
    const cancel = button(text.cancel, {onclick: () => focusOn(offer())});
    const sure = button(text.confirm, {className: 'primary danger', async onclick() {
      if (work.busy) return;
      work.set(true);
      show(problem, '');
      try {
        await ask('delete', {bot: bot.bot, route: bot.route}, signal, answer => {
          if (answer.deleting !== bot.bot) throw new TypeError('another Bot');
        });
        session.edits.delete(keyOf(bot));
        session.bots = session.bots.map(entry => keyOf(entry) === keyOf(bot) ? {...entry, deleting: true} : entry);
        go.home();
      } catch (error) {
        if (signal.aborted || lost(error)) return;
        work.set(false);
        show(problem, didNothing(error) ? text.offline : text.deleteFailed);
        focusOn(cancel);
      }
      void refresh();
    }});
    choice.replaceChildren(node('p', {className: 'legend'}, `${text.remove}: ${nameOf(bot)}`), node('p', {className: 'note'}, text.warning), node('div', {className: 'row'}, cancel, sure));
    focusOn(cancel);
  }
  work.watch(() => { for (const choose of choice.querySelectorAll('button')) choose.disabled = work.busy; });
  offer();
  return node('div', {className: 'remove'}, choice, problem);
}

/**
 * The form. `latest` gives the Bot as the list shows it now; `bot` is the version that the form was opened with.
 * Unsaved changes stay in the session with that version, so an old draft can never be saved over newer settings.
 */
function profile(app, opened, latest, options, work) {
  const {text, session, signal, ask, lost, go, refresh} = app;
  const key = keyOf(opened);
  const kept = session.edits.get(key);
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
    session.edits.delete(key);
    go.settings(current);
  };
  const unsaved = node('div', {className: 'row'}, node('p', {className: 'note'}, text.unsaved), button(text.discardEdits, {className: 'plain', onclick: () => startAgain(latest())}));
  const save = button(text.save, {type: 'submit', className: 'primary save'});
  const fields = node('fieldset', {}, face.element, node('label', {className: 'field'}, text.name, name), node('label', {className: 'field'}, text.instructions, instructions),
    node('p', {className: 'note'}, text.privacy), advanced, unverified, missing, tooMany, blocked, awake, problem, conflict, unsaved, save);
  const form = node('form', {}, fields);

  function edited() {
    session.edits.set(key, {bot, name: name.value, instructions: instructions.value, policy});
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
    unsaved.hidden = changed || !session.edits.has(key);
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
      await ask('update', {bot: bot.bot, route: bot.route, config_version: bot.config_version, ...wanted}, signal, registeredOf);
      session.edits.delete(key);
      go.chat({...latest(), ...wanted});
      void refresh();
      return;
    } catch (error) {
      if (signal.aborted || lost(error)) return;
      rejected = error instanceof Refused && error.kind === 'stale';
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

export function openSettings(app, bot) {
  const {text, signal, ask, lost, go} = app;
  let latest = bot;
  let form = null;
  const work = oneAtATime();
  const heading = node('h2', {tabIndex: -1}, text.edit);
  const trouble = node('p');
  const again = button(text.retry, {onclick: () => void load()});
  const down = node('div', {role: 'alert', className: 'stack retry', hidden: true}, trouble, again);
  const waiting = node('p', {role: 'status', className: 'note'}, text.loading);
  const place = node('div');

  async function load() {
    again.disabled = true;
    waiting.hidden = !!form;
    try {
      const options = await ask('options', {}, signal, optionsOf);
      const missing = options.unavailable.map(name => name === 'models' ? text.deerflowModels : text[name] ?? name);
      show(trouble, missing.length ? `${text.catalogUnavailable}: ${missing.join(', ')}` : '');
      if (form) form.offer(options);
      else {
        form = profile(app, bot, () => latest, options, work);
        place.replaceChildren(form.element);
      }
    } catch (error) {
      if (signal.aborted || lost(error)) return;
      show(trouble, text.offline);
      form?.expire();
    }
    waiting.hidden = true;
    down.hidden = !trouble.textContent;
    again.disabled = false;
  }
  return {
    element: node('div', {}, topBar(app, bot).element, node('div', {className: 'settings'}, heading, down, waiting, place, removal(app, bot, work))),
    start: () => void load(),
    focus: () => heading,
    update(bots) {
      const found = latestOf(bots, bot);
      if (!found || found.deleting) return go.gone();
      latest = found;
      form?.update();
    },
  };
}

/** A Bot whose deletion stopped half-way. Only a new deletion can finish it. */
export function openRemoval(app, bot) {
  const {text, go} = app;
  const heading = node('h2', {tabIndex: -1}, nameOf(bot));
  const state = node('p', {role: 'status'});
  const remove = removal(app, bot);
  function update(bots) {
    const found = bots ? latestOf(bots, bot) : bot;
    if (!found?.deleting) return go.home();
    remove.hidden = found.phase !== 'blocked';
    show(state, remove.hidden ? text.deleting : text.cleanupFailed);
  }
  update();
  return {element: node('div', {}, topBar(app, bot).element, node('div', {className: 'settings'}, heading, state, remove)), update, focus: () => heading};
}
