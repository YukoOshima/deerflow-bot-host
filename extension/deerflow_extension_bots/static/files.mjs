/** The files that a Bot wrote. The Host reads them from its disk, so nothing here wakes the Bot. */
import {contentOf, filesOf, Refused} from './api.mjs';
import {button, focusOn, icon, iconButton, node, show} from './dom.mjs';
import {markdownView} from './markdown.mjs';

const PREVIEW = 200000;
const PICTURES = {png: 'image/png', jpg: 'image/jpeg', jpeg: 'image/jpeg', gif: 'image/gif', webp: 'image/webp'};
const DOWNLOAD_FOR = 60000;

/** Free the address of a download later, or when the chat is left. The timer is outside of the panel: it must not keep the chat. */
function freeLater(address, signal) {
  const free = () => URL.revokeObjectURL(address);
  setTimeout(free, DOWNLOAD_FOR);
  signal.addEventListener('abort', free, {once: true});
}

const nameOf = path => path.slice(path.lastIndexOf('/') + 1);
const endingOf = path => nameOf(path).includes('.') ? path.slice(path.lastIndexOf('.') + 1).toLowerCase() : '';
const sizeOf = bytes => bytes < 1024 ? `${bytes} B` : bytes < 1024 * 1024 ? `${Math.round(bytes / 1024)} KB` : `${(bytes / 1024 / 1024).toFixed(1)} MB`;

/** The text of a file, or null if it is something else. */
function textOf(content) {
  try {
    const words = new TextDecoder('utf-8', {fatal: true}).decode(content);
    return words.includes('\0') ? null : words;
  } catch {
    return null;
  }
}

export function filesPanel({text, locale, signal, ask, lost}, bot) {
  const identity = {bot: bot.bot, route: bot.route};
  let asked = 0;
  let files = null;
  const list = node('ul', {className: 'files'});
  const problem = node('p', {role: 'alert', className: 'problem', hidden: true});
  const note = node('p', {role: 'status', className: 'note', hidden: true});
  const reload = button(text.filesReload, {onclick: () => void load()});
  const panel = node('div', {className: 'panel', hidden: true, id: 'files', ariaLabel: text.files}, node('div', {className: 'work'},
    node('div', {className: 'between'}, node('p', {className: 'note'}, text.filesHint), reload), problem, note, list));
  panel.setAttribute('role', 'region');
  const toggle = button(text.files, {className: 'plain', ariaExpanded: 'false', onclick() {
    panel.hidden = !panel.hidden;
    toggle.ariaExpanded = String(!panel.hidden);
    if (!panel.hidden) void load();
  }}, icon('files'), text.files);
  toggle.setAttribute('aria-controls', panel.id);

  async function load() {
    const mine = asked += 1;
    if (!files) show(note, text.loading);
    try {
      const found = await ask('files', identity, signal, filesOf);
      if (mine !== asked) return;
      show(problem, '');
      draw(found);
    } catch (error) {
      if (signal.aborted || lost(error) || mine !== asked) return;
      show(note, '');
      show(problem, error instanceof Refused && error.kind === 'unsupported' ? text.filesUnsupported : text.filesUnavailable);
    }
  }
  function draw(found) {
    show(note, !found.files.length ? text.filesEmpty : found.more ? text.filesMore : '');
    const looks = JSON.stringify(found.files);
    if (looks === files) return;
    files = looks;
    list.replaceChildren(...found.files.map(({path, size, modified}) => node('li', {}, button('', {className: 'plain', onclick: () => view(path)}, icon('files'),
      node('span', {className: 'words'}, node('span', {}, nameOf(path)),
        node('span', {className: 'note small'}, [path.slice(0, path.lastIndexOf('/')), sizeOf(size), new Date(modified * 1000).toLocaleString(locale, {dateStyle: 'medium', timeStyle: 'short'})].join(' · ')))))));
  }

  // One file on top of the chat. The conversation stays where it is.
  let shown = 0;
  let content = null;
  let path = '';
  let picture = null;
  const title = node('h2', {tabIndex: -1});
  const save = button(text.download, {onclick: download, hidden: true}, icon('download'), text.download);
  const failed = node('p', {role: 'alert', className: 'problem', hidden: true});
  const hint = node('p', {role: 'status', className: 'note', hidden: true});
  const page = node('div', {className: 'document'});
  const body = node('div', {className: 'content'}, failed, hint, page);
  const viewer = node('dialog', {className: 'viewer', onclose: clear, onclick(event) {
    if (event.target === viewer) viewer.close(); // beside the file
  }}, node('div', {className: 'between'}, title, node('div', {className: 'row'}, save, iconButton('close', text.close, {onclick: () => viewer.close()}))), body);
  viewer.ariaLabel = text.files;
  signal.addEventListener('abort', clear, {once: true});

  function clear() {
    shown += 1;
    content = null;
    if (picture) URL.revokeObjectURL(picture);
    picture = null;
    page.replaceChildren();
    save.hidden = true;
  }
  async function view(wanted) {
    clear();
    const mine = shown;
    path = wanted;
    show(title, nameOf(path));
    show(failed, '');
    show(hint, text.loading);
    if (!viewer.open) viewer.showModal();
    focusOn(title);
    try {
      const found = await ask('file', {...identity, path: wanted}, signal, contentOf(wanted));
      if (mine !== shown) return;
      content = found;
      save.hidden = false;
      preview();
    } catch (error) {
      if (signal.aborted || lost(error) || mine !== shown) return;
      show(hint, '');
      show(failed, {missing: text.fileMissing, large: text.fileLarge, unsupported: text.filesUnsupported}[error.kind] ?? text.fileUnavailable);
    }
  }
  function preview() {
    const type = PICTURES[endingOf(path)];
    if (type) {
      picture = URL.createObjectURL(new Blob([content], {type}));
      page.replaceChildren(node('img', {src: picture, alt: nameOf(path), onerror() {
        page.replaceChildren();
        show(hint, text.fileNoPreview);
      }}));
      return show(hint, '');
    }
    const words = textOf(content);
    show(hint, words === null ? text.fileNoPreview : words.length > PREVIEW ? text.fileShortened : '');
    if (words === null) return;
    const part = words.slice(0, PREVIEW);
    if (!['md', 'markdown'].includes(endingOf(path))) return page.replaceChildren(node('pre', {}, part));
    const drawn = markdownView('', view);
    drawn.update(part);
    page.replaceChildren(drawn.element);
  }
  /** The type keeps the browser from opening a file of the Bot as a page of DeerFlow. */
  function download() {
    const address = URL.createObjectURL(new Blob([content], {type: 'application/octet-stream'}));
    node('a', {href: address, download: nameOf(path)}).click();
    freeLater(address, signal);
  }

  return {toggle, panel, viewer, view, refresh() { if (!panel.hidden) void load(); }};
}
