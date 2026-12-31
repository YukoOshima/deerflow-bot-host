/** The files that a Bot wrote. The Host reads them from its disk, so nothing here wakes the Bot. */
import {refusedAs} from '../desk/client.mjs';
import {button, icon, node, show} from '../ui/dom.mjs';
import {foldout} from '../ui/parts.mjs';
import {fileName, fileViewer} from './viewer.mjs';

const sizeOf = bytes => bytes < 1024 ? `${bytes} B` : bytes < 1024 * 1024 ? `${Math.round(bytes / 1024)} KB` : `${(bytes / 1024 / 1024).toFixed(1)} MB`;

export function filesPanel(app, bot) {
  const {text, locale, signal, desk, lost} = app;
  let asked = 0;
  let files = null;
  const viewer = fileViewer(app, bot);
  const list = node('ul', {className: 'files'});
  const problem = node('p', {role: 'alert', className: 'problem', hidden: true});
  const note = node('p', {role: 'status', className: 'note', hidden: true});
  const reload = button(text.filesReload, {onclick: () => void load()});
  const {panel, toggle} = foldout({id: 'files', label: text.files, symbol: 'files', opened: () => void load()}, node('div', {className: 'work'},
    node('div', {className: 'between'}, node('p', {className: 'note'}, text.filesHint), reload), problem, note, list));

  async function load() {
    const mine = asked += 1;
    if (!files) show(note, text.loading);
    try {
      const found = await desk.files(bot, signal);
      if (mine !== asked) return;
      show(problem, '');
      draw(found);
    } catch (error) {
      if (signal.aborted || lost(error) || mine !== asked) return;
      show(note, '');
      show(problem, refusedAs(error, 'unsupported') ? text.filesUnsupported : text.filesUnavailable);
    }
  }
  function draw(found) {
    show(note, !found.files.length ? text.filesEmpty : found.more ? text.filesMore : '');
    const looks = JSON.stringify(found.files);
    if (looks === files) return;
    files = looks;
    list.replaceChildren(...found.files.map(({path, size, modified}) => node('li', {}, button('', {className: 'plain', onclick: () => viewer.view(path)}, icon('files'),
      node('span', {className: 'words'}, node('span', {}, fileName(path)),
        node('span', {className: 'note small'}, [path.slice(0, path.lastIndexOf('/')), sizeOf(size), new Date(modified * 1000).toLocaleString(locale, {dateStyle: 'medium', timeStyle: 'short'})].join(' · ')))))));
  }

  return {
    toggle, panel, viewer: viewer.element, view: viewer.view,
    /** A finished turn can have written a file. */
    refresh() { if (!panel.hidden) void load(); },
  };
}
