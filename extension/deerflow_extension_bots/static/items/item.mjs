/** One Item, and a titled group of them. */
import {button, focusOn, node, show} from '../ui/dom.mjs';

const PROMPT_LIMIT = 500;
const MOVES = {
  planned: ['in_progress', 'waiting', 'needs_you', 'canceled'],
  in_progress: ['done', 'waiting', 'needs_you', 'canceled'],
  waiting: ['in_progress', 'needs_you', 'canceled'],
  needs_you: ['in_progress', 'waiting', 'canceled'],
  done: [],
  canceled: [],
};
export const isClosed = item => !MOVES[item.state].length;

/** One Item. The open choice and its question belong to one revision and are gone with the next. */
export function itemRow(text, move) {
  let item;
  let locked;
  let chosen = null;
  const title = node('p', {className: 'title'});
  const badge = node('span', {className: 'badge'});
  const prompt = node('div', {className: 'stack', hidden: true}, node('p', {className: 'question', dir: 'auto'}), node('p', {className: 'note'}, text.itemAnswerHint));
  const actions = node('div');
  const element = node('li', {className: 'item', tabIndex: -1}, node('div', {className: 'between'}, title, badge), prompt, actions);
  let lock = () => undefined;

  function choose(state) {
    chosen = state;
    draw();
    focusOn(actions.querySelector(state === 'needs_you' ? 'textarea' : 'button'));
    element.scrollIntoView({block: 'nearest'}); // the panel scrolls, and the choice can be below its edge
  }
  function draw() {
    const keep = button(chosen === 'needs_you' ? text.cancel : text.itemKeep, {className: 'plain', onclick: () => choose(null)});
    if (chosen === 'needs_you') {
      const question = node('textarea', {maxLength: PROMPT_LIMIT, rows: 2, oninput: () => lock()});
      const save = button(text.itemAsk, {type: 'submit'});
      actions.replaceChildren(node('form', {className: 'stack', onsubmit(event) {
        event.preventDefault();
        if (!locked && question.value.trim()) move(item, 'needs_you', question.value.trim());
      }}, node('label', {className: 'field'}, text.itemPrompt, question), node('div', {className: 'row'}, keep, save)));
      lock = () => {
        question.disabled = keep.disabled = locked;
        save.disabled = locked || !question.value.trim();
      };
    } else if (chosen) {
      const state = chosen;
      const confirm = button(`${text.itemConfirm}: ${text.itemStates[state]}`, {onclick: () => { if (!locked) move(item, state); }});
      actions.replaceChildren(node('div', {className: 'stack'}, node('p', {}, text.itemFinal), node('div', {className: 'row'}, keep, confirm)));
      lock = () => { keep.disabled = confirm.disabled = locked; };
    } else {
      const moves = MOVES[item.state].map(state => button(text.itemMoves[state], {onclick() {
        if (locked) return;
        if (state === 'in_progress' || state === 'waiting') move(item, state);
        else choose(state);
      }}));
      actions.replaceChildren(node('div', {className: 'row'}, ...moves));
      lock = () => { for (const choice of moves) choice.disabled = locked; };
    }
    actions.hidden = isClosed(item);
    lock();
  }
  return {
    element,
    update(latest, isLocked) {
      const same = item && item.revision === latest.revision && item.state === latest.state;
      item = latest;
      locked = isLocked;
      show(title, item.title);
      show(badge, text.itemStates[item.state]);
      element.ariaLabel = item.title;
      prompt.firstChild.textContent = item.prompt ?? '';
      prompt.hidden = item.prompt === null;
      if (same) return lock();
      chosen = null;
      draw();
    },
  };
}

export function itemGroup(title) {
  const list = node('ul', {className: 'stack'});
  const element = node('section', {className: 'stack', ariaLabel: title}, node('h3', {className: 'legend'}, title), list);
  return {element, list};
}
