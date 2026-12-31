/** One request to the route of this extension, and why it failed. No state. */
const ROUTE = '/api/extensions/bots/';

export class Refused extends Error {
  constructor(kind, status = 0, detail = undefined) {
    super(kind);
    Object.assign(this, {kind, status, detail});
  }
}

/** Why a request failed. Only this extension's own answers carry a code, so a bare 409 is the Gateway's: another account is signed in. */
export function kindOf(status, body) {
  const code = body?.code;
  if (status === 401 || code === 'session' || (status === 409 && !code)) return 'changed';
  if (status === 403) return code === 'no_access' ? 'no_access' : 'changed';
  if (['stale', 'limit', 'missing', 'large', 'unsupported'].includes(code)) return code;
  return code === 'conflict' || code === 'invalid' ? 'gone' : 'unavailable';
}

/** Whether the request was refused in one of these ways, see `kindOf`. */
export const refusedAs = (error, ...kinds) => error instanceof Refused && kinds.includes(error.kind);

/** The route's own 503: the desk or the host did nothing. A bare 503, for example of a proxy, says nothing about that. */
export const didNothing = error => error instanceof Refused && error.detail?.code === 'unavailable';

export function client(context) {
  async function post(operation, body, signal) {
    signal.throwIfAborted();
    let response;
    try {
      response = await context.requestBackend(ROUTE + operation, {method: 'POST', headers: {'Content-Type': 'application/json'}, body: JSON.stringify(body), signal});
    } catch (error) {
      signal.throwIfAborted();
      throw new Refused(error?.name === 'UnauthorizedError' ? 'changed' : 'unavailable');
    }
    if (response.ok) return response;
    const detail = await response.json().catch(() => undefined);
    signal.throwIfAborted();
    throw new Refused(kindOf(response.status, detail), response.status, detail);
  }
  /** `read` checks the answer. One that it does not accept is no answer: the change can be stored. */
  async function ask(operation, body, signal, read) {
    const response = await post(operation, body, signal);
    try {
      const answer = read(await response.json());
      signal.throwIfAborted();
      return answer;
    } catch {
      signal.throwIfAborted();
      throw new Refused('unavailable');
    }
  }
  return {post, ask};
}

/** Yield {event, data} of each complete frame. */
export async function* framesOf(body) {
  const reader = body.pipeThrough(new TextDecoderStream()).getReader();
  let rest = '';
  try {
    for (;;) {
      const {value, done} = await reader.read();
      if (done) return;
      const blocks = (rest + value).split('\n\n');
      rest = blocks.pop();
      for (const block of blocks) {
        const field = name => block.split('\n').find(line => line.startsWith(name + ': '))?.slice(name.length + 2);
        if (field('event')) yield {event: field('event'), data: JSON.parse(field('data') ?? 'null')};
      }
    }
  } finally {
    reader.cancel().catch(() => undefined);
  }
}
