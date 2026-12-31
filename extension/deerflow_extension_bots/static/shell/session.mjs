import {keyOf} from '../desk/bots.mjs';

/** Everything that belongs to the signed-in account. `end` throws it away as a whole. */
export function newSession(page) {
  const ended = new AbortController();
  const kept = new Map();
  const session = {
    signal: AbortSignal.any([page, ended.signal]),
    bots: null, // as the desk listed them last
    access: null, // see `accessOf`, or `unsupported`; null while nobody knows
    /** What one part of the page remembers after it was left. Only that part knows its form. */
    own(part, create) {
      if (!kept.has(part)) kept.set(part, create());
      return kept.get(part);
    },
    /** The desk deletes this Bot. The list says so before the desk is asked again. */
    deleting(bot) {
      session.bots = session.bots.map(entry => keyOf(entry) === keyOf(bot) ? {...entry, deleting: true} : entry);
    },
    end: () => ended.abort(),
  };
  return session;
}
