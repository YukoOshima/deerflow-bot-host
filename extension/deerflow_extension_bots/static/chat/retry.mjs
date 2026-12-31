/** The offer to let a stopped queue run again. */
import {keyOf} from '../desk/bots.mjs';
import {didNothing} from '../desk/client.mjs';
import {button, focusOn, node} from '../ui/dom.mjs';

/** Each token allows one attempt. */
export function retryQueue({text, session, signal, desk, lost, refresh}, bot) {
  const retried = session.own('retries', () => new Map()); // what became of each retry, by Bot and token
  const key = JSON.stringify([keyOf(bot), bot.retry_token]);
  const remember = said => retried.set(key, said);
  let sent = false;
  const element = node('div', {className: 'stack retry'});
  const offer = () => {
    const first = button(text.retryBot, {onclick: confirm});
    element.replaceChildren(first);
    return first;
  };
  const send = async () => {
    if (sent) return;
    sent = true;
    remember('retryUnknown'); // also if the chat is left before the answer
    for (const choice of element.querySelectorAll('button')) choice.disabled = true;
    try {
      await desk.retry(bot, signal);
      remember('retryAccepted');
      element.replaceChildren(node('p', {role: 'status'}, text.retryAccepted));
    } catch (error) {
      if (signal.aborted || lost(error)) return;
      if (didNothing(error)) {
        sent = false;
        retried.delete(key);
        focusOn(offer());
        element.insertBefore(node('p', {role: 'alert', className: 'problem'}, text.offline), element.firstChild);
      } else element.replaceChildren(node('p', {role: 'alert', className: 'problem'}, text.retryUnknown));
    }
    void refresh();
  };
  function confirm() {
    const cancel = button(text.cancel, {onclick: () => focusOn(offer())});
    element.replaceChildren(node('p', {role: 'alert', className: 'problem'}, text.retryWarning),
      node('div', {className: 'row'}, cancel, button(text.retryConfirm, {className: 'primary', onclick: send})));
    focusOn(cancel);
  }
  if (retried.has(key)) element.append(node('p', {role: 'status'}, text[retried.get(key)]));
  else offer();
  return element;
}
