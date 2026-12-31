/** The Item change of each Bot that has no sure result. It stays in the session, so that it is offered again after the chat was left. */
import {keyOf} from '../desk/bots.mjs';

const changesOf = session => session.own('changes', () => new Map());

export function keptChange(session, bot) {
  const changes = changesOf(session);
  const key = keyOf(bot);
  return {
    read: () => changes.get(key) ?? null,
    write(change) {
      if (change) changes.set(key, change);
      else changes.delete(key);
    },
  };
}
/** The authorization of a held Bot ended. A change from before that is not offered again, also if nobody looks at the Bot now. */
export function endHeldChanges(session) {
  const changes = changesOf(session);
  for (const bot of session.bots) if (bot.held && changes.has(keyOf(bot))) changes.get(keyOf(bot)).ended = true;
}
