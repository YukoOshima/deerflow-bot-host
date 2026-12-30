/** The face of a Bot: a small deer that breathes, blinks and shows what the Bot does. `style.mjs` moves it.
 *
 * No state: the browser keeps this module after a sign-out.
 */
import {shape} from './dom.mjs';

/** The light, the main and the dark tone of each color. */
export const COLORS = {
  red: ['#ff8f7f', '#ee4a42', '#b92c33'],
  orange: ['#ffbe73', '#f98328', '#cf5a10'],
  yellow: ['#ffe27a', '#f4b820', '#c98608'],
  green: ['#8fe39a', '#3dbb67', '#1f8a4c'],
  teal: ['#79e6da', '#22b3aa', '#0d7f80'],
  blue: ['#8cc2ff', '#3d85f6', '#2359c9'],
  purple: ['#c3a8ff', '#8a62f3', '#603bc6'],
  pink: ['#ffaed3', '#f0609f', '#c23a78'],
  gray: ['#b9c0cb', '#7d8694', '#555d6a'],
};
/** Bodies in a box of 100 by 100. The antlers use the space above. */
export const BODIES = {
  circle: 'M83 56C83 58.8 82.6 61.6 81.9 64.3C81.1 66.9 80 69.6 78.6 72C77.2 74.4 75.3 76.7 73.3 78.6C71.3 80.6 69 82.3 66.5 83.7C64 85.1 61.3 86.2 58.5 86.9C55.8 87.6 52.8 88 50 88C47.2 88 44.2 87.6 41.5 86.9C38.7 86.2 36 85.1 33.5 83.7C31 82.3 28.7 80.6 26.7 78.6C24.7 76.7 22.8 74.4 21.4 72C20 69.6 18.9 66.9 18.1 64.3C17.4 61.6 17 58.8 17 56C17 53.2 17.4 50.4 18.1 47.7C18.9 45.1 20 42.4 21.4 40C22.8 37.6 24.7 35.3 26.7 33.4C28.7 31.4 31 29.7 33.5 28.3C36 26.9 38.7 25.8 41.5 25.1C44.2 24.4 47.2 24 50 24C52.8 24 55.8 24.4 58.5 25.1C61.3 25.8 64 26.9 66.5 28.3C69 29.7 71.3 31.4 73.3 33.4C75.3 35.3 77.2 37.6 78.6 40C80 42.4 81.1 45.1 81.9 47.7C82.6 50.4 83 53.2 83 56z',
  square: 'M82 56C82 61.4 81.8 68.6 81.5 72.3C81.1 76 80.6 76.6 79.9 78.3C79.2 80 78.3 81.2 77.1 82.3C76 83.4 74.7 84.2 73 84.9C71.3 85.6 70.6 86.2 66.8 86.5C63 86.8 55.6 87 50 87C44.4 87 37 86.8 33.2 86.5C29.4 86.2 28.7 85.6 27 84.9C25.3 84.2 24 83.4 22.9 82.3C21.7 81.2 20.8 80 20.1 78.3C19.4 76.6 18.9 76 18.5 72.3C18.2 68.6 18 61.4 18 56C18 50.6 18.2 43.4 18.5 39.7C18.9 36 19.4 35.4 20.1 33.7C20.8 32 21.7 30.8 22.9 29.7C24 28.6 25.3 27.8 27 27.1C28.7 26.4 29.4 25.8 33.2 25.5C37 25.2 44.4 25 50 25C55.6 25 63 25.2 66.8 25.5C70.6 25.8 71.3 26.4 73 27.1C74.7 27.8 76 28.6 77.1 29.7C78.3 30.8 79.2 32 79.9 33.7C80.6 35.4 81.1 36 81.5 39.7C81.8 43.4 82 50.6 82 56z',
  hexagon: 'M50 21.6C51.9 21.6 54 22.3 55.8 23.1C57.6 23.9 59.2 25.3 60.8 26.4C62.4 27.4 63.7 28.6 65.3 29.5C66.9 30.4 68.6 31 70.3 31.8C72 32.7 74 33.3 75.6 34.5C77.2 35.7 78.8 37.1 79.8 38.8C80.8 40.5 81.2 42.6 81.4 44.6C81.6 46.5 81.2 48.6 81.1 50.5C80.9 52.4 80.6 54.2 80.6 56C80.6 57.8 80.9 59.6 81.1 61.5C81.2 63.4 81.6 65.5 81.4 67.4C81.2 69.4 80.8 71.5 79.8 73.2C78.8 74.9 77.2 76.3 75.6 77.5C74 78.7 72 79.3 70.3 80.2C68.6 81 66.9 81.6 65.3 82.5C63.7 83.4 62.4 84.6 60.8 85.6C59.2 86.7 57.6 88.1 55.8 88.9C54 89.7 51.9 90.4 50 90.4C48.1 90.4 46 89.7 44.2 88.9C42.4 88.1 40.8 86.7 39.2 85.6C37.6 84.6 36.3 83.4 34.7 82.5C33.1 81.6 31.4 81 29.7 80.2C28 79.3 26 78.7 24.4 77.5C22.8 76.3 21.2 74.9 20.2 73.2C19.2 71.5 18.8 69.4 18.6 67.4C18.4 65.5 18.8 63.4 18.9 61.5C19.1 59.6 19.4 57.8 19.4 56C19.4 54.2 19.1 52.4 18.9 50.5C18.8 48.6 18.4 46.5 18.6 44.6C18.8 42.6 19.2 40.5 20.2 38.8C21.2 37.1 22.8 35.7 24.4 34.5C26 33.3 28 32.7 29.7 31.8C31.4 31 33.1 30.4 34.7 29.5C36.3 28.6 37.6 27.4 39.2 26.4C40.8 25.3 42.4 23.9 44.2 23.1C46 22.3 48.1 21.6 50 21.6z',
  drop: 'M50 19C50.2 19.3 50.4 19.6 51.4 20.7C52.4 21.8 54 23.5 55.8 25.6C57.6 27.7 60.1 30.3 62.4 33.2C64.7 36.1 67.4 39.5 69.6 42.8C71.8 46.2 74.1 49.9 75.5 53.5C77 57.1 78.1 60.8 78.3 64.2C78.6 67.5 78.1 70.9 76.9 73.8C75.7 76.7 73.6 79.3 71.1 81.4C68.5 83.5 65.1 85.2 61.6 86.3C58.1 87.4 53.9 88 50 88C46.1 88 41.9 87.4 38.4 86.3C34.9 85.2 31.5 83.5 28.9 81.4C26.4 79.3 24.3 76.7 23.1 73.8C21.9 70.9 21.4 67.5 21.7 64.2C21.9 60.8 23 57.1 24.5 53.5C25.9 49.9 28.2 46.2 30.4 42.8C32.6 39.5 35.3 36.1 37.6 33.2C39.9 30.3 42.4 27.7 44.2 25.6C46 23.5 47.6 21.8 48.6 20.7C49.6 19.6 49.8 19.3 50 19z',
  cloud: 'M37.6 30.7A13.8 13.8 0 0 1 62.4 30.7A13.8 13.8 0 0 1 77.9 50.1A13.8 13.8 0 0 1 72.4 74.3A13.8 13.8 0 0 1 50 85.1A13.8 13.8 0 0 1 27.6 74.3A13.8 13.8 0 0 1 22.1 50.1A13.8 13.8 0 0 1 37.6 30.7z',
  pill: 'M91 59C91 62.2 90.7 66 90 68.6C89.3 71.1 88.2 72.8 86.9 74.6C85.5 76.3 83.8 77.8 81.7 79.1C79.7 80.4 77.3 81.5 74.5 82.4C71.8 83.2 69.2 83.9 65.1 84.3C61 84.8 55 85 50 85C45 85 39 84.8 34.9 84.3C30.8 83.9 28.2 83.2 25.5 82.4C22.7 81.5 20.3 80.4 18.3 79.1C16.2 77.8 14.5 76.3 13.1 74.6C11.8 72.8 10.7 71.1 10 68.6C9.3 66 9 62.2 9 59C9 55.8 9.3 52 10 49.4C10.7 46.9 11.8 45.2 13.1 43.4C14.5 41.7 16.2 40.2 18.3 38.9C20.3 37.6 22.7 36.5 25.5 35.6C28.2 34.8 30.8 34.1 34.9 33.7C39 33.2 45 33 50 33C55 33 61 33.2 65.1 33.7C69.2 34.1 71.8 34.8 74.5 35.6C77.3 36.5 79.7 37.6 81.7 38.9C83.8 40.2 85.5 41.7 86.9 43.4C88.2 45.2 89.3 46.9 90 49.4C90.7 52 91 55.8 91 59z',
};
/** How much lower the face sits on a body that is flat or narrow at its top. */
const LOW = {pill: 5, drop: 7};
const INK = '#241c24';
const LINE = {fill: 'none', 'stroke-linecap': 'round', 'stroke-linejoin': 'round'};
const FOLLOW = 5; // how far the eyes go to the side
const NEAR = 60;

const path = (d, attributes) => shape('path', {d, ...attributes});
const ellipse = (cx, cy, rx, ry, attributes) => shape('ellipse', {cx, cy, rx, ry, ...attributes});
const both = draw => [38, 62].map(draw);

/** A face that is `still` does not move and does not look at the pointer. */
export function face({body, color}, size, {still = false} = {}) {
  const [light, main, dark] = COLORS[color];
  const low = LOW[body] ?? 0;
  const y = 54 + low;
  const top = 30 + low * .7;
  const narrow = body === 'drop';
  const [one, two] = crypto.getRandomValues(new Uint32Array(2)); // each face has IDs and a rhythm of its own
  const id = `face-${one}-${two}`;
  const eyes = shape('g', {class: 'eyes'}, ...both(x => shape('g', {}, ellipse(x, y, 6.2, 7.6, {fill: INK}),
    shape('circle', {cx: x + 2.1, cy: y - 3, r: 2.3, fill: '#fff'}), shape('circle', {cx: x - 2.2, cy: y + 3, r: 1.2, fill: '#fff', opacity: .75}))));
  const element = shape('svg', {'aria-hidden': 'true', class: still ? 'avatar face still' : 'avatar face', viewBox: '0 0 100 100', width: size, height: size},
    shape('defs', {},
      shape('radialGradient', {id, gradientUnits: 'userSpaceOnUse', cx: 37, cy: 33, r: 62},
        shape('stop', {offset: 0, 'stop-color': light}), shape('stop', {offset: .55, 'stop-color': main}), shape('stop', {offset: 1, 'stop-color': dark})),
      shape('clipPath', {id: id + '-body'}, path(BODIES[body]))),
    shape('g', {class: 'all'},
      shape('g', {...LINE, stroke: dark, 'stroke-width': 5.4},
        path(`M39 ${top}C37 21 32 19 31 9M35.4 19.5C31 20 27.5 18.5 25.5 14.5`, {class: 'left'}),
        path(`M61 ${top}C63 21 68 19 69 9M64.6 19.5C69 20 72.5 18.5 74.5 14.5`, {class: 'right'})),
      path(BODIES[body], {fill: `url(#${id})`}),
      shape('g', {'clip-path': `url(#${id}-body)`},
        ellipse(36, narrow ? 46 : 33 + low, narrow ? 7 : 13, 6, {transform: 'rotate(-24 36 34)', fill: '#fff', opacity: .38}),
        ellipse(50, 94, 34, 12, {fill: dark, opacity: .3})),
      shape('g', {'clip-path': `url(#${id}-body)`}, shape('g', {class: 'look'}, shape('g', {class: 'glance'},
        eyes,
        shape('g', {class: 'shut', ...LINE, stroke: INK, 'stroke-width': 2.8}, ...both(x => path(`M${x - 5} ${y - 1}Q${x} ${y + 6} ${x + 5} ${y - 1}`))),
        shape('g', {class: 'glad', ...LINE, stroke: INK, 'stroke-width': 3}, ...both(x => path(`M${x - 5} ${y + 2}Q${x} ${y - 6} ${x + 5} ${y + 2}`))),
        path(`M46.5 ${y + 9}Q50 ${y + 12.6} 53.5 ${y + 9}`, {...LINE, stroke: INK, 'stroke-width': 2.3}),
        shape('g', {fill: '#ff6f8f', opacity: .42}, ellipse(28.5, y + 9, 4.6, 2.9), ellipse(71.5, y + 9, 4.6, 2.9)))))),
    shape('g', {class: 'dream', ...LINE, stroke: main, 'stroke-width': 2.4}, ...[[74, 27], [78, 25]].map(([x, z]) => path(`M${x} ${z}h7l-7 8h7`))),
    shape('g', {class: 'dots', fill: main}, ...[89, 97, 105].map(cx => shape('circle', {cx, cy: 20, r: 2.8}))));
  element.style.setProperty('--d', `${-(one % 7000) / 1000}s`);
  return element;
}

/** Show what the Bot does: `think`, `sleep`, `happy`, or nothing special. A mood that stays does not start again. */
export function setMood(element, mood) {
  if (element?.tagName === 'svg' && element.getAttribute('data-mood') !== mood) element.setAttribute('data-mood', mood);
}

/** Let the faces below `root` look at the pointer until `signal` ends. */
export function watchPointer(root, signal) {
  let at = null;
  let frame = 0;
  const look = () => {
    frame = 0;
    // Read every place first: writing in between would make the browser lay out the page again for each face.
    const faces = [...root.querySelectorAll('svg.face:not(.still)')].map(element => [element, element.getBoundingClientRect()]);
    for (const [element, box] of faces) {
      const x = at.x - box.left - box.width / 2;
      const y = at.y - box.top - box.height / 2;
      const far = Math.hypot(x, y) || 1;
      const reach = Math.min(1, far / NEAR) * FOLLOW / far;
      element.style.setProperty('--lx', `${(x * reach).toFixed(1)}px`);
      element.style.setProperty('--ly', `${(y * reach * .8).toFixed(1)}px`);
    }
  };
  document.addEventListener('pointermove', event => {
    if (event.pointerType === 'touch') return;
    at = {x: event.clientX, y: event.clientY};
    frame ||= requestAnimationFrame(look);
  }, {passive: true, signal});
  signal.addEventListener('abort', () => cancelAnimationFrame(frame), {once: true});
}
