import assert from 'node:assert/strict';
import {getEventListeners} from 'node:events';
import {afterEach, beforeEach, test} from 'node:test';

import {avatar} from '../deerflow_extension_bots/static/ui/avatar.mjs';
import {setMood, watchPointer} from '../deerflow_extension_bots/static/ui/face.mjs';
import {closePage, newPage} from './dom.mjs';

let page;
beforeEach(() => { page = newPage(); });
afterEach(closePage);

test('aborting pointer tracking cancels pending work and unregisters the listener', () => {
  const controller = new AbortController();
  const {root, page: {frames}} = page;
  root.append(avatar('drop:teal'));
  const move = () => document.dispatchEvent(Object.assign(new Event('pointermove'), {pointerType: 'mouse', clientX: 200, clientY: 50}));
  watchPointer(root, controller.signal);
  move();
  assert.equal(frames.size, 1);
  controller.abort();
  assert.equal(frames.size, 0);
  // A stale frame ID can suppress the next request even when the listener leaked.
  assert.equal(getEventListeners(document, 'pointermove').length, 0);
  move();
  assert.equal(frames.size, 0);
});

test('every saved shape and color draws a decorative face that can change mood in place', () => {
  for (const shape of ['circle', 'square', 'hexagon', 'drop', 'cloud', 'pill']) {
    for (const color of ['red', 'orange', 'yellow', 'green', 'teal', 'blue', 'purple', 'pink', 'gray']) {
      const value = `${shape}:${color}`;
      const face = avatar(value, 52, 'sleep');
      assert.equal(face.tagName, 'svg', value);
      assert.equal(face.attributes['aria-hidden'], 'true');
      assert.equal(face.attributes['data-mood'], 'sleep');
      const parts = face.all();
      assert.ok(parts.length);
      for (const mood of ['think', 'happy', '']) {
        setMood(face, mood);
        assert.equal(face.attributes['data-mood'] ?? '', mood);
      }
      const after = face.all();
      assert.equal(after.length, parts.length);
      assert.ok(parts.every((node, index) => node === after[index]));
    }
  }
});

test('repeating a mood during a poll does not rewrite the SVG attribute', t => {
  const face = avatar('circle:orange', 44, 'happy');
  const write = t.mock.method(face, 'setAttribute');
  setMood(face, 'happy');
  assert.equal(write.mock.callCount(), 0);
  setMood(face, 'sleep');
  assert.equal(face.getAttribute('data-mood'), 'sleep');
});

test('two copies of the same face have distinct IDs and resolve references within their own SVG', () => {
  const seen = new Set();
  for (const size of [52, 52, 96]) {
    const face = avatar('circle:orange', size);
    const nodes = [face, ...face.all()];
    const local = nodes.map(node => node.attributes.id).filter(Boolean);
    for (const id of local) {
      assert.ok(!seen.has(id), `duplicate id ${id}`);
      seen.add(id);
    }
    for (const node of nodes) {
      for (const attr of Object.values(node.attributes)) {
        for (const [, id] of attr.matchAll(/url\(#([^)]+)\)/g)) assert.ok(local.includes(id), `missing ${id}`);
      }
    }
  }
});

test('old emoji and pictures stay static and unknown values fall back to the robot', () => {
  for (const [name, glyph] of Object.entries({bot: '🤖', fox: '🦊', cat: '🐱', panda: '🐼', owl: '🦉', rocket: '🚀', star: '⭐', leaf: '🌿',
    'drop:teal:extra': '🤖', 'circle:unknown': '🤖', 'data:image/png;base64,AAAA': '🤖', constructor: '🤖'})) {
    const face = avatar(name, 40, 'sleep');
    setMood(face, 'think');
    assert.equal(face.textContent, glyph, name);
    assert.equal(face.ariaHidden, 'true');
    assert.equal(face.attributes['data-mood'], undefined);
  }
  const src = 'data:image/jpeg;base64,cGljdHVyZQ==';
  const picture = avatar(src, 52, 'think');
  setMood(picture, 'happy');
  assert.deepEqual([picture.tagName, picture.src, picture.alt, picture.attributes['data-mood']], ['IMG', src, '', undefined]);
});
