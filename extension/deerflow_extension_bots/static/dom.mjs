/** Small helpers for elements. No state: the browser keeps this module after a sign-out. */
const SVG = 'http://www.w3.org/2000/svg';

export const node = (tag, properties = {}, ...children) => {
  const element = Object.assign(document.createElement(tag), properties);
  element.append(...children);
  return element;
};

/** An SVG element. Its properties are read-only, so everything is an attribute. */
export const shape = (tag, attributes = {}, ...children) => {
  const element = document.createElementNS(SVG, tag);
  for (const [name, value] of Object.entries(attributes)) element.setAttribute(name, value);
  element.append(...children);
  return element;
};

/** Icons of Lucide (ISC license), the set that DeerFlow uses. */
const ICONS = {
  back: ['m12 19-7-7 7-7', 'M19 12H5'],
  send: ['m5 12 7-7 7 7', 'M12 19V5'],
  items: ['M13 5h8', 'M13 12h8', 'M13 19h8', 'm3 17 2 2 4-4', 'M4 4h4a1 1 0 0 1 1 1v4a1 1 0 0 1-1 1H4a1 1 0 0 1-1-1V5a1 1 0 0 1 1-1z'],
  settings: ['M14 17H5', 'M19 7h-9', 'M14 17a3 3 0 1 0 6 0a3 3 0 1 0-6 0', 'M4 7a3 3 0 1 0 6 0a3 3 0 1 0-6 0'],
  plus: ['M5 12h14', 'M12 5v14'],
  upload: ['M10.3 21H5a2 2 0 0 1-2-2V5a2 2 0 0 1 2-2h14a2 2 0 0 1 2 2v10l-3.1-3.1a2 2 0 0 0-2.814.014L6 21', 'm14 19.5 3-3 3 3', 'M17 22v-5.5', 'M7 9a2 2 0 1 0 4 0a2 2 0 1 0-4 0'],
  open: ['m9 18 6-6-6-6'],
  files: ['M6 22a2 2 0 0 1-2-2V4a2 2 0 0 1 2-2h8a2.4 2.4 0 0 1 1.704.706l3.588 3.588A2.4 2.4 0 0 1 20 8v12a2 2 0 0 1-2 2z', 'M14 2v5a1 1 0 0 0 1 1h5', 'M10 9H8', 'M16 13H8', 'M16 17H8'],
  download: ['M12 15V3', 'M21 15v4a2 2 0 0 1-2 2H5a2 2 0 0 1-2-2v-4', 'm7 10 5 5 5-5'],
  close: ['M18 6 6 18', 'm6 6 12 12'],
  external: ['M15 3h6v6', 'M10 14 21 3', 'M18 13v6a2 2 0 0 1-2 2H5a2 2 0 0 1-2-2V8a2 2 0 0 1 2-2h6'],
};
export const icon = name => shape('svg', {'aria-hidden': 'true', class: 'icon', viewBox: '0 0 24 24', fill: 'none', stroke: 'currentColor', 'stroke-width': 2, 'stroke-linecap': 'round', 'stroke-linejoin': 'round'},
  ...ICONS[name].map(d => shape('path', {d})));

export const button = (label, properties, ...children) => node('button', {type: 'button', ...properties}, ...children.length ? children : [label]);
/** A button that shows only an icon. */
export const iconButton = (name, label, properties) => button(label, {ariaLabel: label, title: label, className: 'plain square', ...properties}, icon(name));

/** Set a text and hide the element if there is none. An unchanged text is not announced again. */
export const show = (element, text) => {
  if (element.textContent !== text) element.textContent = text;
  element.hidden = !text;
};

export const focusOn = element => element?.focus({preventScroll: true});
/** The focused element of the page, also inside its shadow root. */
export const focused = element => element.getRootNode().activeElement ?? null;

/** Make `wanted` the children of `parent`. Children that stay in order are not touched, so they keep the focus. */
export function arrange(parent, wanted) {
  const held = focused(parent);
  for (const child of [...parent.children]) if (!wanted.includes(child)) child.remove();
  wanted.forEach((child, index) => {
    if (parent.children[index] !== child) parent.insertBefore(child, parent.children[index] ?? null);
  });
  if (held && focused(parent) !== held && parent.contains(held)) focusOn(held);
}
