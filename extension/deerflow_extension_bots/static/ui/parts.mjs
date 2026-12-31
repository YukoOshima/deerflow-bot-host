/** Parts that more than one page has. */
import {button, icon, iconButton, node} from './dom.mjs';

/** The row above a page: the way back, and whose Bots these are. `from` is the Bot whose page this is. */
export function topBar({text, go}, from) {
  const back = button(text.back, {className: 'plain', onclick: () => go.home(from)}, icon('back'), text.back);
  return {back, element: node('div', {className: 'between bar'}, back, node('p', {className: 'note'}, text.ownerDesk))};
}
export const backButton = ({text, go}, from) => iconButton('back', text.back, {onclick: () => go.home(from)});

/** A region of the page with the button that shows and hides it. `opened` runs when the user opens it. */
export function foldout({id, label, symbol, opened}, ...content) {
  const panel = node('div', {className: 'panel', hidden: true, id, ariaLabel: label}, ...content);
  panel.setAttribute('role', 'region');
  const open = shown => {
    panel.hidden = !shown;
    toggle.ariaExpanded = String(shown);
  };
  const toggle = button(label, {className: 'plain', ariaExpanded: 'false', onclick() {
    open(panel.hidden);
    if (!panel.hidden) opened?.();
  }}, icon(symbol), label);
  toggle.setAttribute('aria-controls', id);
  return {panel, toggle, open};
}
