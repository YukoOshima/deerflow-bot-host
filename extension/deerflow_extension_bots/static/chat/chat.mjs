/** The page of one Bot: its conversation, with its files and its Items. */
import {latestOf, nameOf} from '../desk/bots.mjs';
import {filesPanel} from '../files/panel.mjs';
import {itemsPanel} from '../items/panel.mjs';
import {avatar} from '../ui/avatar.mjs';
import {iconButton, node, show} from '../ui/dom.mjs';
import {setMood} from '../ui/face.mjs';
import {backButton} from '../ui/parts.mjs';
import {composerOf} from './composer.mjs';
import {retryQueue} from './retry.mjs';
import {timelineOf} from './timeline.mjs';

const GLAD_FOR = 1400;

export function openChat(app, bot) {
  const {text, session, signal, go} = app;
  let latest = bot;
  let look;
  let token;
  let glad;
  const isBlocked = () => latest.phase === 'blocked';

  const items = itemsPanel(app, bot);
  const files = filesPanel(app, bot);
  const composer = composerOf(app, bot, {isBlocked, sent: () => timeline.sent()});
  const face = node('span');
  const large = node('div');
  const heading = node('h2', {tabIndex: -1}, nameOf(bot));
  const greeting = node('p', {className: 'greeting'});
  const welcome = node('div', {className: 'welcome', hidden: true}, large, greeting, node('p', {className: 'note'}, text.empty), node('div', {className: 'starters'}, ...composer.starters));
  const timeline = timelineOf(app, bot, {welcome, isBlocked, view: files.view, replied: cheer, ended: files.refresh, drawn: () => update()});
  const note = node('p', {className: 'note', role: 'status'}, text.loading);
  const stopped = node('p', {role: 'alert', className: 'problem', hidden: true});
  const queue = node('div');
  const element = node('div', {className: 'chat'}, node('div', {className: 'head'}, backButton(app, bot), face, heading, files.toggle, items.toggle,
    iconButton('settings', text.edit, {onclick: () => go.settings(latest)}), files.panel, items.panel), welcome, timeline.element,
  node('div', {className: 'composer'}, note, stopped, queue, composer.problem, composer.form), timeline.end, files.viewer);

  function update(bots) {
    if (bots) {
      latest = latestOf(bots, bot);
      if (!latest || latest.deleting) return go.gone();
    }
    const chosen = latest.policy?.avatar;
    if (look !== chosen || !face.firstChild) {
      face.replaceChildren(avatar(chosen, 44));
      large.replaceChildren(avatar(chosen, 120));
      look = chosen;
    }
    show(heading, nameOf(latest));
    show(greeting, text.greeting(nameOf(latest)));
    show(note, latest.held && !isBlocked() ? session.access === 'needed' ? text.heldAllow : text.held : timeline.isLoaded() ? '' : text.loading);
    show(stopped, isBlocked() ? text.blocked : '');
    const offered = isBlocked() && latest.editable_blocked ? latest.retry_token : undefined;
    if (offered !== token) queue.replaceChildren(...offered ? [retryQueue(app, latest)] : []);
    token = offered;
    items.update(latest);
    feel();
    composer.update();
  }
  /** Show on the face what the Bot does. A message that waits wakes a sleeping Bot, so it counts before the sleep. */
  function feel() {
    const waits = !latest.held && timeline.isWaiting();
    const mood = isBlocked() ? '' : waits ? 'think' : glad ? 'happy' : latest.phase === 'stopped' ? 'sleep' : '';
    for (const place of [face, large]) setMood(place.firstChild, mood);
  }
  function cheer() {
    clearTimeout(glad);
    glad = setTimeout(() => {
      glad = undefined;
      feel();
    }, GLAD_FOR);
  }

  signal.addEventListener('abort', () => clearTimeout(glad), {once: true});
  update();
  return {element, update, start: timeline.read, focus: () => heading};
}
