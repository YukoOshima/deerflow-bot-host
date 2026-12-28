/**
 * Rules for the owner-mode browser drill. Each function reads recordings only, so the unit test can feed it a leak.
 *
 * `scopes` maps an account label to {id, bot, classic}: its account ID, and the identifiers and texts that only its Bots
 * or only its Classic chats carry. `sessions` lists who the browser is signed in as over time: {at, viewer, by}, where
 * `by` names the page that made the change.
 */
const SETTLE = 250;
const RENDER = 1000;
const HIDE_LIMIT = 10000;
const ADMIN = '/api/v1/admin/';

const accepted = entry => entry.status >= 200 && entry.status < 300;
const carries = (text, markers) => markers.some(marker => text.includes(marker));

export function ownersOf(text, scopes, kinds) {
  return Object.keys(scopes).filter(label => kinds.some(kind => carries(text, [scopes[label][kind] ?? []].flat())));
}

/** A page repeats its own address. An identifier that the caller put there itself is not a read of foreign data. */
function withoutEcho(address, scopes) {
  return Object.fromEntries(Object.entries(scopes).map(([label, scope]) => [label,
    Object.fromEntries(Object.entries(scope).map(([kind, markers]) => [kind, [markers ?? []].flat().filter(marker => !address.includes(marker))]))]));
}

export function auditRequests(entries, {scopes, origin}) {
  const found = [];
  for (const entry of entries) {
    const url = new URL(entry.url);
    if (['data:', 'blob:', 'about:'].includes(url.protocol)) continue;
    const flag = (rule, extra = {}) => found.push({rule, page: entry.page, viewer: entry.viewer, method: entry.method,
      path: url.pathname, status: entry.status, ...extra});
    if (url.origin !== origin) {
      flag('third-origin', {origin: url.origin});
      continue;
    }
    const sent = decodeURIComponent(entry.url) + ' ' + (entry.body ?? '');
    const desk = url.pathname.match(/^\/bot-desk\/([^/]+)\//);
    if (desk && accepted(entry) && (!entry.viewer || scopes[entry.viewer]?.id !== desk[1])) flag('desk-accepted-another-account');
    if (!entry.probe && desk && ownersOf(sent, scopes, ['classic']).length) flag('classic-data-to-desk');
    if (!entry.probe && url.pathname.startsWith('/api/') && ownersOf(sent, scopes, ['bot']).length) flag('bot-data-to-classic');
    if (accepted(entry) && !url.pathname.startsWith(ADMIN)) {
      const owners = ownersOf(entry.text ?? '', withoutEcho(decodeURIComponent(entry.url), scopes), ['id', 'bot', 'classic'])
        .filter(label => label !== entry.viewer);
      if (owners.length) flag('foreign-data-in-response', {owners});
    }
  }
  return found;
}

/** Periods in which `label` is not signed in, with the page that ended the session. */
function absences(label, sessions) {
  const periods = [];
  for (const change of sessions) {
    const open = periods.at(-1);
    if (change.viewer === label) {
      if (open && open.end === Infinity) open.end = change.at;
    } else if (!open || open.end !== Infinity) {
      periods.push({start: change.at, end: Infinity, by: change.by});
    }
  }
  return periods;
}

export function refusedAt(page, period, requests) {
  const refusal = requests.find(entry => entry.page === page && entry.ended >= period.start && entry.ended < period.end
    && [401, 403].includes(entry.status) && !entry.probe && new URL(entry.url).pathname.startsWith('/bot-desk/'));
  return refusal?.ended;
}

/**
 * Text of an account that is no longer signed in. The page that signed out must be clean at once. Another page learns
 * of the change from its next refused desk request, and must be clean right after it.
 */
export function auditFrames(frames, {scopes, sessions, requests}, kinds = ['bot']) {
  const found = [];
  const pages = Map.groupBy(frames, frame => frame.page);
  for (const [page, list] of pages) {
    list.forEach((frame, index) => {
      const until = list[index + 1]?.at ?? frame.at + 1;
      for (const label of ownersOf(frame.text, scopes, kinds)) {
        for (const period of absences(label, sessions)) {
          const refusal = refusedAt(page, period, requests);
          const deadline = period.by === page ? period.start + SETTLE
            : Math.min((refusal ?? Infinity) + RENDER, period.start + HIDE_LIMIT);
          if (Math.max(frame.at, deadline) < Math.min(until, period.end)) {
            found.push({rule: 'foreign-text-on-screen', page, owner: label, kinds, same_tab: period.by === page, late_by: Math.min(until, period.end) - deadline});
          }
        }
      }
    });
  }
  return found;
}

/** What one page holds at a moment when only `viewer` may be visible. Bot data never belongs in browser storage. */
export function auditResidue({text, cache, storage}, viewer, scopes, kinds = ['bot']) {
  const others = (value, kinds) => ownersOf(value, scopes, kinds).filter(label => label !== viewer);
  return [
    ...others(text, kinds).map(owner => ({rule: 'residue-on-page', owner})),
    ...others(cache, kinds).map(owner => ({rule: 'residue-in-cache', owner})),
    ...ownersOf(storage, scopes, ['bot']).map(owner => ({rule: 'bot-data-in-storage', owner})),
  ];
}
