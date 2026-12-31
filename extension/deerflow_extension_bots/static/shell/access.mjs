/** Whether the account may have Bots, and the button with which its user allows it. */
import {Refused, refusedAs} from '../desk/client.mjs';
import {button, node, show} from '../ui/dom.mjs';

const AGAIN = 15000;

/** `account` gives the session of now. `allowed` runs after the user allowed Bots. */
export function accessGate({text, desk, account, lost, allowed}) {
  const allow = button(text.allow, {className: 'primary', onclick: () => void connect()});
  const refused = node('p', {role: 'alert', className: 'problem', hidden: true});
  const element = node('section', {className: 'gate', ariaLabel: text.allow, hidden: true}, node('p', {}, text.allowWhy), allow, refused);

  async function connect() {
    const session = account();
    allow.disabled = true;
    show(refused, '');
    try {
      session.access = await desk.connect(session.signal);
      allowed();
    } catch (error) {
      if (!session.signal.aborted && !lost(error)) show(refused, text.allowFailed);
    } finally {
      allow.disabled = false;
    }
  }
  return {
    element,
    forget: () => show(refused, ''),
    /** Show the button if it helps. Without access and without Bots there is nothing else to see: the answer is true. */
    draw({access, bots}) {
      element.hidden = access !== 'needed';
      return !bots?.length && ['needed', 'closed'].includes(access);
    },
    /** Ask about the access once, when there is no Bot or when one is on hold. A Bot on hold in spite of `ready` is a reason to ask again. */
    async read(session) {
      const next = session.own('access', () => ({after: 0}));
      const held = session.bots.some(bot => bot.held);
      if (session.bots.length && !held) {
        session.access = null;
        next.after = 0;
      } else if ((!session.access || (held && session.access === 'ready')) && Date.now() >= next.after) {
        next.after = Date.now() + AGAIN;
        try {
          session.access = await desk.access(session.signal);
        } catch (error) {
          if (!(error instanceof Refused) || refusedAs(error, 'changed', 'no_access')) throw error;
          if (error.kind === 'unsupported') session.access = 'unsupported';
        }
      }
    },
  };
}
