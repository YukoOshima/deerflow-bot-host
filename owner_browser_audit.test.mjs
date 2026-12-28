import assert from 'node:assert/strict';
import {test} from 'node:test';

import {auditFrames, auditRequests, auditResidue} from './owner_browser_audit.mjs';

const origin = 'http://localhost:1';
const scopes = {A: {id: 'account-a', bot: ['alder-'], classic: ['classic-a-']}, B: {id: 'account-b', bot: ['birch-'], classic: ['classic-b-']}};
const rules = list => list.map(item => item.rule);
const requests = entry => rules(auditRequests([{page: 'one', method: 'POST', status: 200, viewer: 'A', ...entry}], {scopes, origin}));
const desk = `${origin}/bot-desk/account-a/history`;

test('own traffic is clean', () => {
  assert.deepEqual(requests({url: desk, body: 'alder-1', text: 'alder-1 account-a'}), []);
  assert.deepEqual(requests({url: `${origin}/api/threads`, body: 'classic-a-1', text: 'classic-a-1'}), []);
  assert.deepEqual(requests({url: desk, viewer: 'B', status: 403}), []);
});

test('a desk that accepts another account, or no account, is reported', () => {
  assert.deepEqual(requests({url: desk, viewer: 'B'}), ['desk-accepted-another-account']);
  assert.deepEqual(requests({url: desk, viewer: undefined}), ['desk-accepted-another-account']);
});

test('foreign response data and crossed destinations are reported', () => {
  assert.deepEqual(requests({url: `${origin}/api/threads`, text: 'classic-b-1'}), ['foreign-data-in-response']);
  assert.deepEqual(requests({url: desk, text: 'birch-1'}), ['foreign-data-in-response']);
  assert.deepEqual(requests({url: desk, body: 'classic-a-1'}), ['classic-data-to-desk']);
  assert.deepEqual(requests({url: `${origin}/api/threads/alder-1`}), ['bot-data-to-classic']);
  assert.deepEqual(requests({url: 'https://example.com/'}), ['third-origin']);
});

test('an identifier from the own address is not a leak, but other text still is', () => {
  const known = {...scopes, B: {...scopes.B, bot: ['birch-', 'id-of-birch']}};
  const answer = text => rules(auditRequests([{method: 'GET', status: 200, viewer: 'A', url: `${origin}/workspace/bots?bot=id-of-birch`, text}],
    {scopes: known, origin}));
  assert.deepEqual(answer('id-of-birch'), []);
  assert.deepEqual(answer('id-of-birch birch-1'), ['foreign-data-in-response']);
});

const frames = (list, sessions, refused = []) => rules(auditFrames(list.map(([page, at, text]) => ({page, at, text})), {scopes, sessions,
  requests: refused.map(([page, ended]) => ({page, ended, status: 403, url: desk}))}));
const switched = [{at: 0, viewer: 'A', by: 'one'}, {at: 1000, viewer: null, by: 'one'}, {at: 5000, viewer: 'B', by: 'one'}];

test('the page that signed out must be clean at once', () => {
  assert.deepEqual(frames([['one', 500, 'alder-1'], ['one', 1100, '']], switched), []);
  assert.deepEqual(frames([['one', 500, 'alder-1'], ['one', 1900, '']], switched), ['foreign-text-on-screen']);
  assert.deepEqual(frames([['one', 500, ''], ['one', 6000, 'alder-1'], ['one', 6100, '']], switched), ['foreign-text-on-screen']);
});

test('another page must be clean right after its first refusal, and within the limit without one', () => {
  assert.deepEqual(frames([['two', 500, 'alder-1'], ['two', 4500, '']], switched, [['two', 4000]]), []);
  assert.deepEqual(frames([['two', 500, 'alder-1'], ['two', 7000, '']], switched, [['two', 4000]]), ['foreign-text-on-screen']);
  assert.deepEqual(frames([['two', 500, 'alder-1'], ['two', 12000, '']], switched), ['foreign-text-on-screen']);
});

test('text may return with its account', () => {
  const back = [...switched, {at: 9000, viewer: 'A', by: 'one'}];
  assert.deepEqual(frames([['one', 500, 'alder-1'], ['one', 1001, ''], ['one', 9500, 'alder-1'], ['one', 20000, '']], back), []);
});

test('Classic text counts where the caller asks for it', () => {
  const held = {text: 'classic-a-1', cache: 'classic-a-1', storage: ''};
  assert.deepEqual(auditResidue(held, 'B', scopes), []);
  assert.deepEqual(rules(auditResidue(held, 'B', scopes, ['bot', 'classic'])), ['residue-on-page', 'residue-in-cache']);
  const list = [{page: 'one', at: 500, text: 'classic-a-1'}, {page: 'one', at: 3000, text: ''}];
  assert.equal(auditFrames(list, {scopes, sessions: switched, requests: []}, ['classic'])[0].same_tab, true);
});

test('residue is reported by place', () => {
  assert.deepEqual(auditResidue({text: 'birch-1', cache: 'birch-1', storage: ''}, 'B', scopes), []);
  assert.deepEqual(rules(auditResidue({text: 'alder-1', cache: 'alder-1', storage: 'birch-1'}, 'B', scopes)),
    ['residue-on-page', 'residue-in-cache', 'bot-data-in-storage']);
});
