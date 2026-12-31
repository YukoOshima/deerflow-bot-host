/** One file on top of the chat. The conversation stays where it is. */
import {markdownView} from '../markdown/view.mjs';
import {button, focusOn, icon, iconButton, node, show} from '../ui/dom.mjs';

const PREVIEW = 200000;
const PICTURES = {png: 'image/png', jpg: 'image/jpeg', jpeg: 'image/jpeg', gif: 'image/gif', webp: 'image/webp'};
const DOWNLOAD_FOR = 60000;

/** Free the address of a download later, or when the chat is left. The timer is outside of the panel: it must not keep the chat. */
function freeLater(address, signal) {
  const free = () => URL.revokeObjectURL(address);
  setTimeout(free, DOWNLOAD_FOR);
  signal.addEventListener('abort', free, {once: true});
}

export const fileName = path => path.slice(path.lastIndexOf('/') + 1);
const endingOf = path => fileName(path).includes('.') ? path.slice(path.lastIndexOf('.') + 1).toLowerCase() : '';

/** The text of a file, or null if it is something else. */
function textOf(content) {
  try {
    const words = new TextDecoder('utf-8', {fatal: true}).decode(content);
    return words.includes('\0') ? null : words;
  } catch {
    return null;
  }
}

export function fileViewer({text, signal, desk, lost}, bot) {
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
    show(title, fileName(path));
    show(failed, '');
    show(hint, text.loading);
    if (!viewer.open) viewer.showModal();
    focusOn(title);
    try {
      const found = await desk.file(bot, wanted, signal);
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
      page.replaceChildren(node('img', {src: picture, alt: fileName(path), onerror() {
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
    node('a', {href: address, download: fileName(path)}).click();
    freeLater(address, signal);
  }

  return {element: viewer, view};
}
