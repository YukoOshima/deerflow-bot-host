/** The list of Bots. */
import {keyOf, nameOf} from './desk/bots.mjs';
import {avatar} from './ui/avatar.mjs';
import {arrange, button, icon, node, show} from './ui/dom.mjs';
import {setMood} from './ui/face.mjs';

function stateOf(bot, text) {
  if (bot.deleting) return bot.phase === 'blocked' ? ['blocked', text.cleanupShort] : ['deleting', text.deleting];
  if (bot.phase === 'stopped') return ['stopped', text.sleeping];
  return bot.phase === 'blocked' ? ['blocked', text.blocked] : ['active', text.active];
}

const moodOf = bot => bot.deleting ? '' : bot.phase === 'stopped' ? 'sleep' : bot.phase === 'busy' && !bot.held ? 'think' : '';

function card({text, go}) {
  let bot;
  let look;
  const face = node('span');
  const name = node('span', {className: 'name'});
  const dot = node('span', {ariaHidden: 'true'});
  const state = node('span', {className: 'phase'});
  const open = button('', {className: 'bot', onclick: () => bot.deleting ? go.removal(bot) : go.chat(bot)}, face,
    node('span', {className: 'words'}, name, node('span', {className: 'state note'}, dot, state)));
  return {
    open,
    element: node('li', {}, open),
    update(latest) {
      bot = latest;
      const [kind, label] = stateOf(bot, text);
      const {avatar: chosen = 'bot'} = bot.policy ?? {};
      if (look !== chosen) face.replaceChildren(avatar(chosen, 60));
      setMood(face.firstChild, moodOf(bot));
      look = chosen;
      show(name, nameOf(bot));
      show(state, label);
      dot.className = 'dot ' + kind;
      open.disabled = kind === 'deleting';
    },
  };
}

/** `from` is the Bot whose page was just left. Its card gets the focus. */
export function openList(app, from) {
  const {text, session, go} = app;
  const cards = new Map();
  const grid = node('ul', {className: 'bots'});
  const intro = node('p', {className: 'note', tabIndex: -1}, text.intro);
  const element = node('div', {}, node('div', {className: 'between'}, intro,
    button(text.create, {className: 'primary', onclick: go.create}, icon('plus'), text.create)), grid, node('p', {className: 'note small owner'}, text.ownerDesk));

  function update(bots) {
    const wanted = bots.map(bot => {
      const key = keyOf(bot);
      if (!cards.has(key)) cards.set(key, card(app));
      cards.get(key).update(bot);
      return key;
    });
    for (const key of cards.keys()) if (!wanted.includes(key)) cards.delete(key);
    arrange(grid, wanted.map(key => cards.get(key).element));
  }
  update(session.bots);
  return {element, update, focus: () => (from && cards.get(keyOf(from))?.open) ?? intro};
}
