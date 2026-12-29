/** The form for a new Bot. It asks for a face and a name; the rest starts with the defaults of the Host. */
import {optionsOf, Refused, registeredOf} from './api.mjs';
import {avatar, avatarPicker, randomAvatar} from './avatar.mjs';
import {button, focused, focusOn, node, show} from './dom.mjs';
import {topBar} from './list.mjs';

const FACES = {research: 'hexagon:blue', writing: 'cloud:pink', notes: 'square:orange', learning: 'drop:teal'};
/** These two reach outside the Bot. They stay off until the owner turns them on. */
const OFF = ['bash', 'external_write'];

export function openCreate(app) {
  const {text, session, signal, ask, lost, go, refresh} = app;
  // `sent` is a request without a known end. It is repeated as it was, with its ID, so it never makes a second Bot.
  const draft = session.creation ??= {avatar: randomAvatar(), name: '', instructions: null, sent: null};
  let options = null;
  let offline = false;
  let creating = false;
  let reading = false;
  let trouble = draft.sent ? 'createUnknown' : '';

  const bar = topBar(app);
  const heading = node('h2', {className: 'hidden'}, text.create);
  const picker = avatarPicker(app, {choose(value) { draft.avatar = value; }, reading(value) { reading = value; update(); }});
  const name = node('input', {ariaLabel: text.name, placeholder: text.newBot, maxLength: 64, autocomplete: 'off', oninput() { draft.name = name.value; }});
  const instructions = node('textarea', {ariaLabel: text.instructions, placeholder: text.hint, maxLength: 1500, oninput() { draft.instructions = instructions.value; }});
  const more = button(text.addInstructions, {className: 'link', onclick() {
    draft.instructions = '';
    fill();
    focusOn(instructions);
  }});
  const problem = node('p', {role: 'alert', className: 'problem', hidden: true});
  const again = button(text.retry, {onclick: () => void load()});
  const down = node('div', {role: 'alert', className: 'stack'}, node('p', {}, text.offline), again);
  const start = button(text.start, {type: 'submit', className: 'primary start'});
  const drop = button(text.stopRetrying, {className: 'plain', onclick() {
    draft.sent = null;
    trouble = 'createDropped';
    update();
    focusOn(name);
  }});
  const fields = node('fieldset', {className: 'form'}, heading, picker.element, name, more, instructions);
  const suggestions = Object.keys(FACES).map(key => {
    const {name: label, description, instructions: words} = text.suggested[key];
    return button('', {className: 'suggestion', onclick() {
      Object.assign(draft, {avatar: FACES[key], name: label, instructions: words});
      fill();
    }}, avatar(FACES[key], 44), node('span', {className: 'words'}, node('span', {className: 'name'}, label), node('span', {className: 'note'}, description)));
  });
  const form = node('form', {className: 'create'}, node('div', {className: 'stack'}, fields,
    node('div', {className: 'form'}, problem, down, start, drop, node('p', {className: 'note small'}, text.defaults))),
  node('section', {ariaLabel: text.suggestions}, node('p', {className: 'note'}, text.suggestions), node('div', {className: 'suggestions'}, ...suggestions)));

  function fill() {
    picker.draw(draft.avatar);
    name.value = draft.name;
    instructions.value = draft.instructions ?? '';
    more.hidden = draft.instructions !== null;
    instructions.hidden = !more.hidden;
  }
  function update() {
    bar.back.hidden = !session.bots.length;
    const fixed = creating || !!draft.sent;
    fields.disabled = fixed;
    for (const suggestion of suggestions) suggestion.disabled = fixed || reading;
    start.disabled = creating || reading || (!draft.sent && !options);
    show(start, creating ? text.creating : draft.sent ? text.retry : text.start);
    drop.hidden = creating || !draft.sent;
    down.hidden = !offline || !!draft.sent;
    show(problem, creating ? '' : text[trouble] ?? '');
  }
  async function load() {
    again.disabled = true;
    try {
      options = await ask('options', {}, signal, optionsOf);
      offline = false;
    } catch (error) {
      if (signal.aborted || lost(error)) return;
      options = null;
      offline = true;
    }
    again.disabled = false;
    update();
  }
  form.onsubmit = async event => {
    event.preventDefault();
    if (start.disabled) return;
    const held = !!focused(start);
    draft.sent ??= {id: crypto.randomUUID(), display_name: draft.name.trim() || text.newBot, instructions: (draft.instructions ?? '').trim(),
      policy: {avatar: draft.avatar, model: 'default', skills: [], tools: options.tools.filter(tool => !OFF.includes(tool))}};
    creating = true;
    trouble = '';
    update();
    try {
      const made = await ask('create', draft.sent, signal, registeredOf);
      const {display_name, instructions: words, policy} = draft.sent;
      session.creation = null;
      go.chat({...made, display_name, instructions: words, policy, phase: 'stopped'});
      void refresh();
      return;
    } catch (error) {
      if (signal.aborted || lost(error, true)) return;
      const full = error instanceof Refused && error.kind === 'limit';
      const refused = full || error instanceof Refused && error.kind === 'gone';
      trouble = full ? 'createLimit' : refused ? 'createRefused' : 'createUnknown';
      if (refused) {
        draft.sent = null;
        void load(); // a tool can be gone since the options were read
      }
    }
    creating = false;
    update();
    if (held && !focused(start)) focusOn(start);
  };
  fill();
  update();
  return {element: node('div', {}, bar.element, form), update, start: load, focus: () => draft.sent ? start : name};
}
