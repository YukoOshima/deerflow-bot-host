/** The panel with the Items of one Bot. Loading or changing them wakes the Bot, so nothing here starts without a click. */
import {arrange, button, focused, focusOn, node, show} from '../ui/dom.mjs';
import {foldout} from '../ui/parts.mjs';
import {isClosed, itemGroup, itemRow} from './item.mjs';
import {itemWork} from './work.mjs';

const TITLE_LIMIT = 200;

export function itemsPanel(app, bot) {
  const {text} = app;
  const work = itemWork(app, bot, {draw: () => draw(), untitle() { title.value = ''; }});
  const rows = new Map();

  const reload = button(text.itemsLoad, {onclick: () => void run(work.load)});
  const busy = node('p', {role: 'status', className: 'note'}, text.itemsBusy);
  const alarm = node('p', {role: 'alert', className: 'problem', hidden: true});
  const reason = node('p', {className: 'problem', hidden: true});
  const outdated = node('p', {role: 'alert', className: 'problem', hidden: true});
  const what = node('p', {className: 'title'});
  const sure = node('p', {className: 'problem'});
  const again = button(text.itemRetry, {onclick: () => void run(work.repeat)});
  const dismiss = button(text.itemDismiss, {className: 'plain', onclick() {
    work.dismiss();
    draw();
    focusOn(work.state.items ? title : reload);
  }});
  const question = node('div', {role: 'alert', className: 'pending'}, what, sure, node('div', {className: 'row'}, again, dismiss));
  const title = node('input', {maxLength: TITLE_LIMIT, autocomplete: 'off', oninput: () => draw()});
  const create = button(text.itemCreate, {type: 'submit', className: 'primary'});
  const form = node('form', {className: 'row', onsubmit(event) {
    event.preventDefault();
    const words = title.value.trim();
    if (!work.isLocked() && words) void run(() => work.create(words));
  }}, node('label', {className: 'field'}, text.itemTitle, title), create);
  const empty = node('p', {className: 'note'}, text.itemsEmpty);
  const groups = {asked: itemGroup(text.itemsAsked), open: itemGroup(text.itemsOpen), closed: itemGroup(text.itemsClosed)};
  const content = node('div', {className: 'work'}, empty, ...Object.values(groups).map(group => group.element));
  const unsupported = node('p', {role: 'status'}, text.itemsVersionMissing);
  const supported = node('div', {className: 'work'}, node('div', {className: 'between'}, node('p', {className: 'note'}, text.itemsWake), reload),
    busy, alarm, reason, outdated, question, form, content);
  const {panel, toggle, open} = foldout({id: 'items', label: text.items, symbol: 'items'}, unsupported, supported);

  function draw() {
    const {identity, items, pending, notice, loadFailed, discarded} = work.state;
    const active = work.isActive();
    unsupported.hidden = !!identity;
    supported.hidden = !identity;
    show(reload, items ? text.itemsReload : text.itemsLoad);
    reload.disabled = active || work.isBlocked();
    busy.hidden = !active;
    show(alarm, active ? '' : notice ? {changed: text.itemsChanged, owner: text.itemsOwner, refused: text.itemRefused}[notice.kind] : discarded ? text.itemsChanged : '');
    show(reason, !active && notice?.reason ? `${text.itemReason}: ${notice.reason}` : '');
    show(outdated, loadFailed ? items ? text.itemsOutdated : text.itemsUnavailable : '');
    question.hidden = !pending || active;
    if (pending) {
      const {request, name} = pending;
      show(what, request.action === 'create' ? `${text.itemCreate}: ${name}` : `${name} → ${text.itemStates[request.state]}`);
      show(sure, pending.uncertain ? text.itemUnknown : text.itemUnsent);
    }
    again.disabled = work.isBlocked();
    form.hidden = content.hidden = !items;
    title.disabled = work.isLocked();
    create.disabled = work.isLocked() || !title.value.trim();
    empty.hidden = !!items?.length;
    drawRows();
  }
  function drawRows() {
    const known = work.state.items ?? [];
    const lists = {asked: known.filter(item => item.state === 'needs_you'), open: known.filter(item => !isClosed(item) && item.state !== 'needs_you'),
      closed: known.filter(isClosed).sort((one, other) => other.updated_at - one.updated_at)};
    for (const id of rows.keys()) if (!known.some(item => item.id === id)) rows.delete(id);
    for (const [name, list] of Object.entries(lists)) {
      for (const item of list) {
        if (!rows.has(item.id)) rows.set(item.id, itemRow(text, (...details) => void run(() => work.move(...details))));
        rows.get(item.id).update(item, work.isLocked());
      }
      arrange(groups[name].list, list.map(item => rows.get(item.id).element));
      groups[name].element.hidden = !list.length;
    }
  }

  /** A disabled field loses the focus. Give it back after the request, or go to the Item, which may have moved. */
  async function run(request) {
    const held = focused(panel);
    const row = [...rows].find(([, {element}]) => element.contains(held))?.[0];
    if (!await request() || app.signal.aborted) return;
    draw();
    if (!panel.hidden && held && !focused(panel)) {
      const usable = held.isConnected && !held.disabled && held.checkVisibility();
      focusOn(usable ? held : work.state.pending ? again : row && rows.get(row)?.element || (work.state.items ? title : reload));
    }
  }

  return {toggle, panel, update(latest) {
    if (work.update(latest)) open(true);
    draw();
  }};
}
