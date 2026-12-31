import assert from 'node:assert/strict';
import {afterEach, beforeEach, test} from 'node:test';

import {markdownView} from '../deerflow_extension_bots/static/markdown/view.mjs';
import {closePage, newPage} from './dom.mjs';

let opened;
let view;
beforeEach(() => {
  newPage();
  opened = [];
  view = markdownView('reply', file => opened.push(file));
});
afterEach(closePage);

const htmlOf = part => typeof part === 'string' ? part.replaceAll('<', '&lt;')
  : `<${part.tagName.toLowerCase()}${part.href ? ` ${part.href}` : ''}${part.start > 1 ? ` ${part.start}` : ''}>${part.content.map(htmlOf).join('')}</${part.tagName.toLowerCase()}>`;
const shown = text => {
  view.update(text);
  return view.element.content.map(htmlOf).join('');
};
const buttons = () => view.element.all(element => element.tagName === 'BUTTON');

for (const [name, text, wanted] of [
  ['headings below the name of the Bot', '# A\n###### B', '<h3>A</h3><h6>B</h6>'],
  ['paragraphs with their line breaks', 'a\nb\n\nc', '<p>a\nb</p><p>c</p>'],
  ['emphasis', '**a** *b* ***c*** ~~d~~ __e__ _f_', '<p><strong>a</strong> <em>b</em> <em><strong>c</strong></em> <del>d</del> <strong>e</strong> <em>f</em></p>'],
  ['emphasis beside Chinese text', '先**看重量：**再试**“手感”**。', '<p>先<strong>看重量：</strong>再试<strong>“手感”</strong>。</p>'],
  ['names and sums that are no emphasis', 'a_b_c 2 * 3 * 4 ** x', '<p>a_b_c 2 * 3 * 4 ** x</p>'],
  ['a mark that a growing reply did not close yet', 'a **b', '<p>a **b</p>'],
  ['escaped marks', '\\*a\\* \\`b\\`', '<p>*a* `b`</p>'],
  ['an escaped backtick before code', '\\``a`', '<p>`<code>a</code></p>'],
  ['code, in which nothing else counts', '`**a** <b>` ``c`d`` ` e `', '<p><code>**a** &lt;b></code> <code>c`d</code> <code>e</code></p>'],
  ['a code block', '```js\nif (a < b) {\n  c\n}\n\n# d\n```\ne', '<pre><code>if (a &lt; b) {\n  c\n}\n\n# d</code></pre><p>e</p>'],
  ['a code block that still grows', '```\na', '<pre><code>a</code></pre>'],
  ['nested lists', '- a\n  - b\n- c', '<ul><li><p>a</p><ul><li><p>b</p></li></ul></li><li><p>c</p></li></ul>'],
  ['a list after a sentence, and its own numbers', 'x\n- a\n\n3. b\n4. c', '<p>x</p><ul><li><p>a</p></li></ul><ol 3><li><p>b</p></li><li><p>c</p></li></ol>'],
  ['an item with two paragraphs', '1. a\n\n   b\n2. c', '<ol><li><p>a</p><p>b</p></li><li><p>c</p></li></ol>'],
  ['a year at the start of a line, which is no list', 'since\n2024. Then', '<p>since\n2024. Then</p>'],
  ['a quote and a rule', '> a\n> - b\n\n---\nc', '<blockquote><p>a</p><ul><li><p>b</p></li></ul></blockquote><hr></hr><p>c</p>'],
  ['a table, with a missing cell, an extra one and a bar in a cell', '| a | b |\n| --- | :-: |\n| **1** | 2 \\| 3 | 4 |\n| 5 |\n\nc',
    '<div><table><thead><tr><th>a</th><th>b</th></tr></thead><tbody><tr><td><strong>1</strong></td><td>2 | 3</td></tr><tr><td>5</td></tr></tbody></table></div><p>c</p>'],
  ['bars without a rule below, which are no table', 'a | b\nc | d', '<p>a | b\nc | d</p>'],
  ['links', '[a **b**](https://x.y/c_(d) "t") <br> https://x.y/e_f。(http://x.y/g).', '<p><a https://x.y/c_(d)>a <strong>b</strong></a> <br></br> <a https://x.y/e_f>https://x.y/e_f</a>。(<a http://x.y/g>http://x.y/g</a>).</p>'],
  ['a link inside a link as text', '[a [b](https://x.y/) c](https://z.y/)', '<p><a https://z.y/>a <span>b</span> c</a></p>'],
]) test('it shows ' + name, () => assert.equal(shown(text), wanted));

test('nothing in a reply becomes HTML, runs or loads by itself', () => {
  const hostile = '<script>alert(1)</script> <img src=x onerror=alert(1)> [a](javascript:alert(1)) [b](data:text/html,x) [c](//evil.example) [d](JaVaScRiPt:x) ![p](https://x.y/p.png)';
  assert.equal(shown(hostile), `<p>${hostile.replace(' ![p](https://x.y/p.png)', '').replaceAll('<', '&lt;')} <a https://x.y/p.png>p</a></p>`);
  const [link] = view.element.all(element => element.tagName === 'A');
  assert.deepEqual([link.target, link.rel], ['_blank', 'noopener noreferrer']);
});

test('a path of a file is a button, also in code and as the target of a link', () => {
  shown('存在 `/mnt/user-data/outputs/a b.md`，见 /mnt/user-data/workspace/报告.pdf。以及 [这个](/mnt/user-data/outputs/x%20y.md)');
  for (const button of buttons()) button.onclick({});
  assert.deepEqual(opened, ['outputs/a b.md', 'workspace/报告.pdf', 'outputs/x y.md']);
  assert.deepEqual(buttons().map(button => button.textContent), ['/mnt/user-data/outputs/a b.md', '/mnt/user-data/workspace/报告.pdf', '这个']);
});

test('no button for a path that the Host never shows', () => {
  for (const path of ['/mnt/user-data/outputs/../x', '/mnt/user-data/outputs/.x', '/mnt/user-data/uploads/x', '/mnt/user-data/outputs/', '/etc/passwd', '/mnt/user-data/outputs//x']) shown(`\`${path}\` ${path}`);
  shown('[x](/mnt/user-data/outputs/%2E%2E/y)');
  assert.ok(!view.element.all(element => element.tagName === 'BUTTON' && element.textContent === 'x').length);
  for (const path of ['/mnt/user-data/outputs/../x', '/mnt/user-data/outputs/.x', '/mnt/user-data/uploads/x', '/mnt/user-data/outputs/', '/etc/passwd', '/mnt/user-data/outputs//x']) {
    shown(`\`${path}\` ${path}`);
    assert.deepEqual(buttons(), [], path);
  }
});

test('a growing reply keeps the blocks that did not change', () => {
  shown('# a\n\nb /mnt/user-data/outputs/x.md\n\nc');
  const [heading, words, last] = view.element.children;
  shown('# a\n\nb /mnt/user-data/outputs/x.md\n\nc **d**\n\ne');
  assert.ok(view.element.children[0] === heading && view.element.children[1] === words && view.element.children[2] !== last);
  assert.equal(view.element.children.length, 4);
  assert.equal(shown('f'), '<p>f</p>');
  view.plain('**g**');
  assert.equal(view.element.textContent, '**g**');
  assert.equal(shown('f'), '<p>f</p>');
});

test('a long hostile text takes no long time and breaks nothing', () => {
  const size = 40000;
  const started = performance.now();
  for (const piece of ['*a', '**a **', '[', '[a](', '![', '_a_', '~~a', '> ', '|', '|a\n', 'a\n', ' ', '`', 'http://a ', 'a)', '/mnt/user-data/outputs/', '<', '- ', '1. ']) {
    const text = piece.repeat(size / piece.length);
    for (const whole of [text, text + 'x', 'http://' + text, '` ' + text + '`', `|a|\n|-|\n${text}`]) shown(whole);
  }
  shown(Array.from({length: 1000}, (_, depth) => ' '.repeat(2 * depth) + '- a').join('\n'));
  shown(Array.from({length: 400}, (_, count) => '`'.repeat(count + 1) + 'x').join(''));
  assert.ok(performance.now() - started < 15000);
  // One quadratic step would need minutes here.
  const single = performance.now();
  shown('` ' + 'x'.repeat(150000) + '`');
  shown('['.repeat(150000));
  assert.ok(performance.now() - single < 2000);
});
