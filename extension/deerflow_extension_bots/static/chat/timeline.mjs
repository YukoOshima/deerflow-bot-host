/** The messages of one chat: reads them again and again, and follows the Runs that answer them. */
import {refusedAs} from '../desk/client.mjs';
import {markdownView} from '../markdown/view.mjs';
import {node} from '../ui/dom.mjs';

const HISTORY_EVERY = 2000;
const STARTING_EVERY = 500;
const STARTING_FOR = 10000;
const HISTORY_LIMIT = 50;
const STABLE = 15000;
const RETRY_AT_MOST = 8000;

/**
 * `welcome` stands here while there is no message. `view` opens a file of a reply.
 * `replied` runs when a turn that was waited for gets its reply, `ended` when a turn is over, `drawn` after each good answer.
 */
export function timelineOf({text, signal, desk, lost, connection}, bot, {welcome, isBlocked, view, replied, ended, drawn}) {
  const turns = new Map();
  let loaded = false;
  let timer;
  let asked = 0;
  let sentAt = -Infinity;
  const limit = node('p', {className: 'note latest', hidden: true}, text.history);
  const timeline = node('div', {className: 'timeline', ariaLive: 'polite', hidden: true}, limit);
  const end = node('div');

  /** Change the messages, and stay at the end if the reader was there. */
  const change = (work, always = false) => {
    const stay = always || end.getBoundingClientRect().top <= innerHeight + 24;
    work();
    if (stay) end.scrollIntoView({block: 'nearest'});
  };

  /** Join the Run of one turn. A lost connection joins the same Run again; it never sends the message. */
  async function follow(turn, runId) {
    let failures = 0;
    let retry;
    signal.addEventListener('abort', () => clearTimeout(retry), {once: true});
    while (!signal.aborted && turn.run === runId) {
      const joined = Date.now();
      let reply = '';
      let message;
      try {
        for await (const {event, data} of await desk.stream(bot, turn.seq, runId, AbortSignal.any([signal, turn.left.signal]))) {
          if (signal.aborted || turn.run !== runId) return;
          if (event === 'end') {
            void read();
            return;
          }
          if (event === 'metadata' && data?.partial) turn.partial.hidden = false;
          if (event !== 'messages' || typeof data?.[0]?.content !== 'string') continue;
          if (data[0].id !== message) reply = '';
          message = data[0].id;
          reply += data[0].content;
          if (!turn.partial.hidden || !turn.live.startsWith(reply)) {
            turn.live = reply;
            change(() => turn.reply.update(reply));
          }
        }
      } catch (error) {
        if (signal.aborted || turn.left.signal.aborted || lost(error)) return;
        if (refusedAs(error, 'gone')) void read();
      }
      failures = Date.now() - joined > STABLE ? 0 : failures + 1;
      await new Promise(resolve => { retry = setTimeout(resolve, Math.min(500 * 2 ** failures, RETRY_AT_MOST)); });
    }
  }

  function draw(entries) {
    let finished = false;
    // Only the latest turns are read. One that is not among them gets no news any more.
    for (const [seq, turn] of turns) {
      if (entries.some(entry => entry.seq === seq)) continue;
      turn.left.abort();
      turn.element.remove();
      turns.delete(seq);
    }
    for (const {seq, text: words, reply, run_id: run} of entries) {
      let turn = turns.get(seq);
      if (!turn) {
        turn = {seq, live: '', left: new AbortController(), reply: markdownView('reply', view), partial: node('p', {className: 'note', hidden: true}, text.partialReply)};
        turn.reply.plain(text.waiting);
        turns.set(seq, turn);
        turn.element = node('div', {className: 'turn'}, node('p', {className: 'asked'}, words), turn.partial, turn.reply.element);
        timeline.append(turn.element);
      }
      if (reply !== null) {
        turn.run = null;
        turn.partial.hidden = true;
        turn.reply.update(reply);
        if (!turn.done) finished = true;
        if (turn.waited) replied(); // not for the replies of an old chat
        turn.done = true;
        turn.waited = false;
        continue;
      }
      turn.waited = true;
      if (isBlocked()) {
        turn.run = null;
      } else if (run && turn.run !== run) {
        Object.assign(turn, {run, live: ''});
        turn.partial.hidden = true;
        turn.reply.plain(text.waiting);
        void follow(turn, run);
      }
    }
    if (finished) ended();
    limit.hidden = entries.length < HISTORY_LIMIT;
    welcome.hidden = turns.size > 0;
    timeline.hidden = !turns.size;
    timeline.ariaBusy = String([...turns.values()].some(turn => turn.run)); // a growing reply is read out once, at its end
  }

  async function read(always = false) {
    clearTimeout(timer);
    const mine = asked += 1;
    let wait = HISTORY_EVERY;
    try {
      const entries = await desk.history(bot, signal);
      if (mine !== asked) return;
      change(() => draw(entries), always || !loaded);
      loaded = true;
      connection.good();
      drawn();
      if (Date.now() - sentAt < STARTING_FOR && entries.some(turn => turn.reply === null && !turn.run_id)) wait = STARTING_EVERY;
    } catch (error) {
      if (signal.aborted || mine !== asked) return;
      connection.bad(error);
    }
    if (!signal.aborted) timer = setTimeout(read, wait);
  }

  signal.addEventListener('abort', () => clearTimeout(timer), {once: true});
  return {
    element: timeline,
    end, // the last element of the page
    read: () => void read(),
    /** A message was accepted. Its Run starts soon. */
    sent() {
      sentAt = Date.now();
      void read(true);
    },
    isLoaded: () => loaded,
    isWaiting: () => [...turns.values()].some(turn => !turn.done),
  };
}
