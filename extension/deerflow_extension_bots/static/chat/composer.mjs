/** The field for a new message. What was typed, and what has no known end, stays when the chat is left. */
import {keyOf} from '../desk/bots.mjs';
import {refusedAs} from '../desk/client.mjs';
import {button, focused, focusOn, iconButton, node, show} from '../ui/dom.mjs';

/** `sent` runs after the desk accepted a message. */
export function composerOf({text, session, signal, desk, lost}, bot, {isBlocked, sent}) {
  const kept = session.own('messages', () => ({
    typed: new Map(), // the text field of each chat
    unsent: new Map(), // for each Bot, the ID of each message whose sending has no known end; the same ID is never stored twice
  }));
  const key = keyOf(bot);
  let sending = false;
  let trouble = '';

  const problem = node('p', {role: 'alert', className: 'problem', hidden: true});
  const box = node('textarea', {placeholder: text.message, ariaLabel: text.message, maxLength: 1500, rows: 1, value: kept.typed.get(key) ?? '', oninput: () => typed()});
  const send = iconButton('send', text.send, {type: 'submit', className: 'primary square'});
  const form = node('form', {}, box, send);
  const starters = text.starters.map(starter => button(starter, {onclick() {
    box.value = starter;
    typed();
    focusOn(box);
  }}));

  function typed() {
    kept.typed.set(key, box.value);
    update();
  }
  function update() {
    const blocked = isBlocked();
    box.disabled = blocked;
    box.readOnly = sending;
    send.disabled = blocked || sending || !box.value.trim();
    for (const starter of starters) starter.disabled = blocked || sending;
    show(problem, sending ? '' : text[trouble] ?? '');
  }
  form.onsubmit = async event => {
    event.preventDefault();
    const words = box.value.trim();
    if (!words || sending || isBlocked()) return;
    kept.typed.set(key, box.value);
    if (!kept.unsent.has(key)) kept.unsent.set(key, new Map());
    const unsent = kept.unsent.get(key);
    if (!unsent.has(words)) unsent.set(words, crypto.randomUUID());
    const held = focused(form) === send;
    sending = true;
    update();
    if (held) focusOn(box); // the button is disabled now and lost the focus
    try {
      await desk.send(bot, unsent.get(words), words, signal);
      kept.unsent.delete(key);
      kept.typed.delete(key);
      box.value = '';
      trouble = '';
      sent();
    } catch (error) {
      if (signal.aborted || lost(error)) return;
      const refused = refusedAs(error, 'gone');
      if (refused) unsent.delete(words);
      trouble = refused ? 'sendRefused' : 'sendUnknown';
    }
    sending = false;
    update();
  };
  box.onkeydown = event => {
    if (event.key !== 'Enter' || event.shiftKey || event.isComposing || event.keyCode === 229) return;
    event.preventDefault();
    form.requestSubmit();
  };
  if (box.value && kept.unsent.get(key)?.has(box.value.trim())) trouble = 'sendUnknown';
  return {form, problem, starters, update};
}
