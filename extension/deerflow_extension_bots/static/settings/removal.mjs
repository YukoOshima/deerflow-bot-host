/** The deletion of one Bot. */
import {keyOf, latestOf, nameOf} from '../desk/bots.mjs';
import {didNothing} from '../desk/client.mjs';
import {button, focusOn, node, show} from '../ui/dom.mjs';
import {topBar} from '../ui/parts.mjs';
import {editsOf, oneAtATime} from './shared.mjs';

export function removal({text, session, signal, desk, lost, go, refresh}, bot, work = oneAtATime()) {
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
        await desk.remove(bot, signal);
        editsOf(session).delete(keyOf(bot));
        session.deleting(bot);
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
