/** Show the Markdown of a Bot. The text is not trusted: it only becomes elements that are built here, never HTML. */
import {node} from '../ui/dom.mjs';
import {blocksOf, fileOf, linesOf, partsOf} from './parse.mjs';

/** Not all at once: a function takes only so many arguments. */
const fill = (element, children) => {
  for (let at = 0; at < children.length; at += 1000) element.append(...children.slice(at, at + 1000));
  return element;
};

/** `view` opens a file. */
function drawer(view) {
  const fileButton = (file, children) => fill(node('button', {type: 'button', className: 'file', onclick: () => view(file)}), children);
  /** Inside a link nothing else can be pressed. */
  const drawParts = (parts, linked = false) => parts.map(part => {
    if (typeof part === 'string') return part;
    if (part.code !== undefined) {
      const file = linked ? null : fileOf(part.code);
      const code = node('code', {}, part.code);
      return file ? fileButton(file, [code]) : code;
    }
    if (part.tag) return fill(node(part.tag), drawParts(part.children, linked));
    const children = drawParts(part.children, true);
    if (linked) return fill(node('span'), children);
    return part.file ? fileButton(part.file, children) : fill(node('a', {href: part.link, target: '_blank', rel: 'noopener noreferrer'}), children);
  });
  const words = (tag, raw) => fill(node(tag), drawParts(partsOf(raw)));

  function draw(block, depth) {
    const inside = lines => blocksOf(lines, depth + 1).map(inner => draw(inner, depth + 1));
    switch (block.kind) {
      case 'code': return node('pre', {}, node('code', {}, block.words));
      case 'heading': return words('h' + Math.min(6, block.level + 2), block.words); // the Bot's name is an h2
      case 'rule': return node('hr');
      case 'quote': return fill(node('blockquote'), inside(block.inner));
      case 'list': return fill(node(block.start === null ? 'ul' : 'ol', block.start === null ? {} : {start: block.start}), block.items.map(item => fill(node('li'), inside(item))));
      case 'table': {
        const [head, ...rows] = block.rows.map((row, index) => fill(node('tr'), row.slice(0, block.align.length).map((cell, column) => {
          const element = words(index ? 'td' : 'th', cell);
          if (block.align[column]) element.style.textAlign = block.align[column];
          return element;
        })));
        return node('div', {className: 'wide'}, node('table', {}, node('thead', {}, head), fill(node('tbody'), rows)));
      }
      default: return words('p', block.words);
    }
  }
  return draw;
}

/** A text that can grow. Blocks that stay the same keep their elements, and with them the focus and a selection. */
export function markdownView(className, view) {
  const element = node('div', {className: className + ' markdown'});
  const draw = drawer(view);
  let source = null;
  let drawn = [];
  return {
    element,
    update(raw) {
      if (raw === source) return;
      source = raw;
      const blocks = blocksOf(linesOf(raw));
      let same = 0;
      while (same < blocks.length && same < drawn.length && drawn[same].kind === blocks[same].kind && drawn[same].source === blocks[same].source) same += 1;
      if (!drawn.length) element.replaceChildren(); // also a text of the page
      for (const {part} of drawn.splice(same)) part.remove();
      for (const block of blocks.slice(same)) {
        const part = draw(block, 0);
        drawn.push({kind: block.kind, source: block.source, part});
        element.append(part);
      }
    },
    /** A text of the page itself. */
    plain(raw) {
      source = null;
      drawn = [];
      element.replaceChildren(node('p', {}, raw));
    },
  };
}
