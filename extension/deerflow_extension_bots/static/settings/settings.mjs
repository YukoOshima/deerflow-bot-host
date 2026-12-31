/** The page with the settings of one Bot, and its deletion. */
import {latestOf} from '../desk/bots.mjs';
import {button, node, show} from '../ui/dom.mjs';
import {topBar} from '../ui/parts.mjs';
import {profile} from './profile.mjs';
import {removal} from './removal.mjs';
import {oneAtATime} from './shared.mjs';

export function openSettings(app, bot) {
  const {text, signal, desk, lost, go} = app;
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
      const options = await desk.options(signal);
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
