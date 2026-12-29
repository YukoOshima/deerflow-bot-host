/** Show the Markdown of a Bot. The text is not trusted: it only becomes elements that are built here, never HTML.
 *
 * It covers what models write: headings, lists, quotes, tables, code, emphasis and links. It is not all of CommonMark.
 * Every step is bounded, so that a long or hostile text costs time in proportion to its length.
 */
import {node} from './dom.mjs';

const NESTED = 8; // lists and quotes inside each other
const OPEN = 32; // emphasis and brackets that wait for their end
const ADDRESS = 2048;
const FILE = /^\/mnt\/user-data\/((?:outputs|workspace)\/.*[^/])$/;
const FILE_START = /\/mnt\/user-data\/(?:outputs|workspace)\//y;
const FILE_END = /[\s`'"<>|*()[\]，。；：！？、（）【】《》「」“”‘’]/;
const PLAIN = /[^\\`*_~[\]!<h/]+/y;
const PUNCTUATION = /[!-/:-@[-`{-~]/;
const WORD = /[\p{L}\p{N}]/u;
const TRAILING = '.,;:!?\'"*_~';

const indentOf = line => {
  let width = 0;
  while (line[width] === ' ') width += 1;
  return width;
};
const runOf = (raw, at) => {
  let end = at;
  while (raw[end] === raw[at]) end += 1;
  return end - at;
};
const isRule = line => /^(?:-{3,}|\*{3,}|_{3,})$/.test(line.replaceAll(' ', ''));

/** The opening line of a code block: its character and length. */
function fenceOf(line) {
  const at = indentOf(line);
  if (line[at] !== '`' && line[at] !== '~') return null;
  const size = runOf(line, at);
  return size >= 3 && !(line[at] === '`' && line.includes('`', at + size)) ? {character: line[at], size, at} : null;
}
const closes = (line, fence) => {
  const words = line.trim();
  return words[0] === fence.character && runOf(words, 0) === words.length && words.length >= fence.size;
};
/** The marker of a list item: its indent, the width up to its text, and its number. */
function markerOf(line) {
  const at = indentOf(line);
  const found = /^(?:([-*+])|(\d{1,9})[.)])(?: +|$)/.exec(line.slice(at, at + 24));
  return found && !isRule(line) ? {at, width: at + found[0].length, number: found[2] === undefined ? null : Number(found[2])} : null;
}
const headingOf = line => /^ {0,3}(#{1,6}) (.*)$/.exec(line);

function cellsOf(line) {
  const cells = [''];
  const words = line.trim();
  for (let at = words[0] === '|' ? 1 : 0; at < words.length; at += 1) {
    if (words[at] === '\\' && words[at + 1] === '|') cells[cells.length - 1] += words[at += 1];
    else if (words[at] === '|') cells.push('');
    else cells[cells.length - 1] += words[at];
  }
  if (cells.length > 1 && !cells.at(-1).trim()) cells.pop();
  return cells.map(cell => cell.trim());
}
/** The alignment of each column, if a table starts here. */
function tableAt(lines, at) {
  const next = lines[at + 1];
  if (!lines[at].includes('|') || !next?.includes('-') || !/^[ |:-]+$/.test(next)) return null;
  const rules = cellsOf(next);
  if (rules.length !== cellsOf(lines[at]).length || !rules.every(rule => /^:?-+:?$/.test(rule))) return null;
  return rules.map(rule => rule.endsWith(':') ? rule[0] === ':' ? 'center' : 'right' : '');
}

/** Cut a text into its outer blocks. `source` identifies a block, so an unchanged one is not drawn again. */
function blocksOf(lines, depth = 0) {
  const blocks = [];
  let at = 0;
  const take = (kind, end, details) => {
    blocks.push({kind, source: lines.slice(at, end).join('\n'), ...details});
    at = end;
  };
  while (at < lines.length) {
    const line = lines[at];
    if (!line.trim()) {
      at += 1;
      continue;
    }
    const fence = fenceOf(line);
    if (fence) {
      let end = at + 1;
      while (end < lines.length && !closes(lines[end], fence)) end += 1;
      take('code', Math.min(end + 1, lines.length), {words: lines.slice(at + 1, end).map(inner => inner.slice(Math.min(indentOf(inner), fence.at))).join('\n')});
      continue;
    }
    const heading = headingOf(line);
    if (heading) {
      take('heading', at + 1, {level: heading[1].length, words: heading[2].trim()});
      continue;
    }
    if (isRule(line)) {
      take('rule', at + 1);
      continue;
    }
    const align = tableAt(lines, at);
    if (align) {
      let end = at + 2;
      while (end < lines.length && lines[end].includes('|')) end += 1;
      take('table', end, {align, rows: [lines[at], ...lines.slice(at + 2, end)].map(cellsOf)});
      continue;
    }
    if (depth < NESTED && line.trimStart()[0] === '>') {
      let end = at + 1;
      while (end < lines.length && lines[end].trimStart()[0] === '>') end += 1;
      take('quote', end, {inner: lines.slice(at, end).map(inner => inner.trimStart().slice(1).replace(/^ /, ''))});
      continue;
    }
    const first = depth < NESTED && markerOf(line);
    if (first) {
      const items = [];
      let end = at;
      let {width} = first;
      let gap = false;
      for (; end < lines.length; end += 1) {
        const words = lines[end];
        if (!words.trim()) {
          gap = true;
          items.at(-1).push('');
          continue;
        }
        const indent = indentOf(words);
        const marker = indent < first.at + 2 ? markerOf(words) : null;
        if (marker) {
          if ((marker.number === null) !== (first.number === null)) break;
          ({width} = marker);
          items.push([words.slice(width)]);
        } else if (indent >= first.at + 2) items.at(-1).push(words.slice(Math.min(indent, width)));
        else if (gap || startsBlock(lines, end)) break;
        else items.at(-1).push(words);
        gap = false;
      }
      take('list', end, {start: first.number, items});
      continue;
    }
    let end = at + 1;
    while (end < lines.length && lines[end].trim() && !startsBlock(lines, end)) end += 1;
    take('words', end, {words: lines.slice(at, end).map(inner => inner.trim()).join('\n')});
  }
  return blocks;
}
/** Whether this line ends the paragraph before it. A number in the middle of a text is no list. */
function startsBlock(lines, at) {
  const line = lines[at];
  const marker = markerOf(line);
  return !!(fenceOf(line) || headingOf(line) || isRule(line) || line.trimStart()[0] === '>' || (marker && (marker.number === null || marker.number === 1)) || tableAt(lines, at));
}

/** An address that a link may open, or null. */
function addressOf(target) {
  try {
    const {protocol, href} = new URL(target);
    return ['http:', 'https:', 'mailto:'].includes(protocol) ? href : null;
  } catch {
    return null;
  }
}
const fileOf = target => {
  if (target.length > ADDRESS) return null;
  const found = FILE.exec(target);
  return found && !found[1].split('/').some(name => !name || name[0] === '.') ? found[1] : null; // the Host shows no others
};
/** The target of a link is an address, so a space in it is `%20`. */
const decoded = target => {
  try {
    return decodeURIComponent(target);
  } catch {
    return target;
  }
};
/** The target after `](`, and where the text goes on. */
function targetAt(raw, start) {
  const limit = Math.min(raw.length, start + ADDRESS);
  let at = start;
  let target = '';
  if (raw[at] === '<') {
    while (at < limit && raw[at] !== '>') at += 1;
    target = raw.slice(start + 1, at);
    at += 1;
  } else {
    for (let deep = 0; at < limit && !/\s/.test(raw[at]); at += 1) {
      if (raw[at] === '(') deep += 1;
      else if (raw[at] === ')' && (deep -= 1) < 0) break;
    }
    target = raw.slice(start, at);
  }
  while (at < limit && raw[at] === ' ') at += 1;
  if (raw[at] === '"' || raw[at] === '\'') {
    const quote = raw[at];
    do at += 1; while (at < limit && raw[at] !== quote);
    at += 1;
    while (at < limit && raw[at] === ' ') at += 1;
  }
  return at < limit && raw[at] === ')' ? {target, end: at + 1} : null;
}

/** The parts of one line of text: strings, and {tag, children}, {code}, {link, children}, {file, words}. */
export function partsOf(raw) {
  const out = [];
  const opened = []; // {character, count, at}: a mark that can still find its end. It stands in `out` as text
  let fences = null; // where each length of backticks occurs
  const add = part => {
    if (typeof part === 'string' && typeof out.at(-1) === 'string' && opened.at(-1)?.at !== out.length - 1) out[out.length - 1] += part;
    else out.push(part);
  };
  const open = (character, count, words) => {
    if (opened.length === OPEN) opened.shift();
    out.push(words);
    opened.push({character, count, at: out.length - 1});
  };
  const closingOf = (length, after) => {
    if (!fences) {
      fences = new Map();
      for (let at = raw.indexOf('`'); at !== -1;) {
        const size = runOf(raw, at);
        if (!fences.has(size)) fences.set(size, {places: [], next: 0});
        fences.get(size).places.push(at);
        at = raw.indexOf('`', at + size);
      }
    }
    const known = fences.get(length);
    if (!known) return undefined; // the rest of a run whose first backtick was escaped
    while (known.places[known.next] < after) known.next += 1;
    return known.places[known.next];
  };

  function emphasis(character, start) {
    const count = runOf(raw, start);
    const [before, after] = [raw[start - 1] ?? ' ', raw[start + count] ?? ' '];
    const inWord = character === '_';
    let left = count;
    if (count > 3 || (character === '~' && count !== 2)) add(raw.slice(start, start + count));
    else {
      if (!/\s/.test(before) && !(inWord && WORD.test(after))) {
        for (let index = opened.length - 1; left && index >= 0; index -= 1) {
          const mark = opened[index];
          if (mark.character !== character) continue;
          while (left && mark.count) {
            const used = left >= 2 && mark.count >= 2 ? 2 : 1;
            const children = out.splice(mark.at + 1);
            opened.length = index + 1;
            left -= used;
            mark.count -= used;
            const part = {tag: character === '~' ? 'del' : used === 2 ? 'strong' : 'em', children};
            if (mark.count) {
              out[mark.at] = character.repeat(mark.count);
              out.push(part);
            } else out[mark.at] = part;
          }
          if (!mark.count) opened.length = index;
        }
      }
      if (left && !/\s/.test(after) && !(inWord && WORD.test(before))) open(character, left, character.repeat(left));
      else if (left) add(character.repeat(left));
    }
    return start + count;
  }
  function bracket(start) {
    let index = opened.length - 1;
    while (index >= 0 && opened[index].character !== '[') index -= 1;
    const found = index >= 0 && raw[start + 1] === '(' ? targetAt(raw, start + 2) : null;
    const file = found && fileOf(decoded(found.target));
    const link = found && !file ? addressOf(found.target) : null;
    if (!file && !link) {
      if (index >= 0) opened.splice(index, 1);
      add(']');
      return start + 1;
    }
    const {at} = opened[index];
    const children = out.splice(at + 1);
    out[at] = {...file ? {file} : {link}, children: children.length ? children : [found.target]};
    opened.length = index;
    return found.end;
  }
  /** An address or a file that stands in the text as it is. */
  function bare(start) {
    let end = start;
    const isFile = raw[start] === '/';
    const limit = Math.min(raw.length, start + ADDRESS);
    while (end < limit && !(isFile ? FILE_END.test(raw[end]) : /[^!-~]|[<>"`|\\^{}]/.test(raw[end]))) end += 1;
    let extra = 0; // closing parentheses without an opening one belong to the sentence
    for (let place = start; place < end; place += 1) extra += raw[place] === ')' ? 1 : raw[place] === '(' ? -1 : 0;
    for (; end > start; end -= 1) {
      if (raw[end - 1] === ')' && extra > 0) extra -= 1;
      else if (!TRAILING.includes(raw[end - 1])) break;
    }
    const words = raw.slice(start, end);
    const file = isFile ? fileOf(words) : null;
    const link = isFile ? null : addressOf(words);
    if (!file && !link) return null;
    out.push(file ? {file, children: [words]} : {link, children: [words]});
    return end;
  }

  let at = 0;
  while (at < raw.length) {
    PLAIN.lastIndex = at;
    const plain = PLAIN.exec(raw);
    if (plain) {
      add(plain[0]);
      at = PLAIN.lastIndex;
      continue;
    }
    const character = raw[at];
    let next = null;
    if (character === '\\' && PUNCTUATION.test(raw[at + 1] ?? '')) {
      add(raw[at + 1]);
      next = at + 2;
    } else if (character === '`') {
      const size = runOf(raw, at);
      const end = closingOf(size, at + size);
      const words = end === undefined ? raw.slice(at, at + size) : raw.slice(at + size, end);
      if (end === undefined) add(words);
      else out.push({code: words.startsWith(' ') && words.endsWith(' ') && words.trim() ? words.slice(1, -1) : words});
      next = end === undefined ? at + size : end + size;
    } else if (character === '*' || character === '_' || character === '~') next = emphasis(character, at);
    else if (character === '[') {
      open('[', 1, '[');
      next = at + 1;
    } else if (character === '!' && raw[at + 1] === '[') {
      open('[', 1, '['); // a picture is offered as a link: loading it would tell its server that somebody reads this
      next = at + 2;
    } else if (character === ']') next = bracket(at);
    else if (character === '<') {
      const line = /<br ?\/?>/iy;
      line.lastIndex = at;
      if (line.test(raw)) {
        out.push({tag: 'br', children: []});
        next = line.lastIndex;
      }
    } else if (character === '/' || (character === 'h' && (raw.startsWith('http://', at) || raw.startsWith('https://', at)) && !/[A-Za-z0-9]/.test(raw[at - 1] ?? ''))) {
      FILE_START.lastIndex = at;
      if (character === 'h' || FILE_START.test(raw)) next = bare(at);
    }
    if (next === null) {
      add(character);
      next = at + 1;
    }
    at = next;
  }
  return out;
}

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
      const blocks = blocksOf(raw.replace(/\r\n?/g, '\n').replaceAll('\t', '    ').split('\n'));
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
