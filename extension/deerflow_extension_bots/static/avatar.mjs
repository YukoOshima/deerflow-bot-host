/** The face of a Bot, and the field to choose one. */
import {button, icon, node, shape, show} from './dom.mjs';

const EMOJI = {bot: '🤖', fox: '🦊', cat: '🐱', panda: '🐼', owl: '🦉', rocket: '🚀', star: '⭐', leaf: '🌿'}; // of Bots from earlier versions
const COLORS = {red: '#e5594f', orange: '#ee7f3a', yellow: '#e8b12f', green: '#52b36b', teal: '#3aada4', blue: '#4a8df0', purple: '#8a6cf0', pink: '#e667a3', gray: '#7b8089'};
/** Bodies in a 64 by 64 box. The antlers leave the top 16 units free. */
const BODIES = {
  circle: 'M32 16a22 22 0 1 0 0 44a22 22 0 1 0 0-44z',
  square: 'M22 17h20a11 11 0 0 1 11 11v20a11 11 0 0 1-11 11H22a11 11 0 0 1-11-11V28a11 11 0 0 1 11-11z',
  hexagon: 'M29 16.7a6 6 0 0 1 6 0l14 8.1a6 6 0 0 1 3 5.2v16a6 6 0 0 1-3 5.2l-14 8.1a6 6 0 0 1-6 0l-14-8.1a6 6 0 0 1-3-5.2V30a6 6 0 0 1 3-5.2z',
  drop: 'M35.5 17.5C44 25 52 32 52 41a20 20 0 0 1-40 0c0-9 8-16 16.5-23.5a5.2 5.2 0 0 1 7 0z',
  cloud: 'M32 17a12 12 0 0 1 11.4 8.2A11 11 0 0 1 52 45a11 11 0 0 1-12.5 12.5a13 13 0 0 1-15 0A11 11 0 0 1 12 45a11 11 0 0 1 8.6-19.8A12 12 0 0 1 32 17z',
  pill: 'M20 20h24a18 18 0 0 1 0 36H20a18 18 0 0 1 0-36z',
};
const PHOTO = /^data:image\/jpeg;base64,[A-Za-z0-9+/]+=*$/;
const PHOTO_LIMIT = 16407;

const pick = entries => entries[Math.floor(Math.random() * entries.length)];
export const randomAvatar = () => `${pick(Object.keys(BODIES))}:${pick(Object.keys(COLORS))}`;

function figureOf(value) {
  const [body, color, ...rest] = value.split(':');
  return Object.hasOwn(BODIES, body) && Object.hasOwn(COLORS, color) && !rest.length ? {body, color} : null;
}

function figure({body, color}, size) {
  const fill = COLORS[color];
  return shape('svg', {'aria-hidden': 'true', class: 'avatar', viewBox: '0 0 64 64', width: size, height: size, fill},
    shape('g', {fill: 'none', stroke: fill, 'stroke-width': 3.4, 'stroke-linecap': 'round', 'stroke-linejoin': 'round'},
      shape('path', {d: 'M25 21C23 15 19 14 17.5 6M20.3 13.5C17 14 14.5 13 12.5 10.5'}), shape('path', {d: 'M39 21C41 15 45 14 46.5 6M43.7 13.5C47 14 49.5 13 51.5 10.5'})),
    shape('path', {d: BODIES[body]}),
    shape('g', {fill: 'white'}, shape('circle', {cx: 25, cy: 37, r: 3.6}), shape('circle', {cx: 39, cy: 37, r: 3.6}), shape('ellipse', {cx: 32, cy: 45.5, rx: 3, ry: 2})));
}

export function avatar(value = 'bot', size = 40) {
  const drawn = figureOf(value);
  if (drawn) return figure(drawn, size);
  if (PHOTO.test(value)) return node('img', {className: 'avatar', src: value, alt: '', width: size, height: size});
  const face = node('span', {className: 'avatar', ariaHidden: 'true'}, EMOJI[value] ?? EMOJI.bot);
  Object.assign(face.style, {width: size + 'px', height: size + 'px', fontSize: size * .64 + 'px'});
  return face;
}

/** The middle of a picture as a JPEG of 96 by 96 pixels. */
async function thumbnail(file) {
  if (file.size > 5 * 1024 * 1024 || !['image/png', 'image/jpeg', 'image/webp'].includes(file.type)) throw new Error('not a picture');
  const bitmap = await createImageBitmap(file);
  try {
    const canvas = node('canvas', {width: 96, height: 96});
    const context = canvas.getContext('2d');
    const size = Math.min(bitmap.width, bitmap.height);
    context.fillStyle = 'white';
    context.fillRect(0, 0, 96, 96);
    context.drawImage(bitmap, (bitmap.width - size) / 2, (bitmap.height - size) / 2, size, size, 0, 0, 96, 96);
    const result = canvas.toDataURL('image/jpeg', .8);
    if (!PHOTO.test(result) || result.length > PHOTO_LIMIT) throw new Error('too large');
    return result;
  } finally {
    bitmap.close();
  }
}

/** `choose` gets each new face, `reading` whether a picture is being read. After `signal` ended, neither is called. */
export function avatarPicker({text, signal}, {choose, reading}) {
  let value;
  const large = node('div');
  const problem = node('p', {role: 'alert', className: 'problem', hidden: true});
  const file = node('input', {type: 'file', hidden: true, ariaLabel: text.upload, accept: 'image/jpeg,image/png,image/webp'});
  const own = button(text.upload, {ariaLabel: text.upload, title: text.upload, className: 'plain', onclick: () => file.click()}, icon('upload'));
  const current = () => figureOf(value) ?? {body: 'circle', color: 'blue'};
  const pickOne = next => {
    show(problem, '');
    draw(next);
    choose(next);
  };
  const colors = Object.keys(COLORS).map(color => {
    const swatch = button('', {ariaLabel: text.avatarColors[color], onclick: () => pickOne(`${current().body}:${color}`)}, '');
    swatch.style.backgroundColor = COLORS[color];
    return [color, swatch];
  });
  const shapes = Object.keys(BODIES).map(body => [body, button('', {ariaLabel: text.avatarShapes[body], onclick: () => pickOne(`${body}:${current().color}`)}, '')]);
  const element = node('fieldset', {className: 'picker'}, node('legend', {className: 'hidden'}, text.avatar), large,
    node('div', {className: 'colors'}, ...colors.map(([, swatch]) => swatch)), node('div', {className: 'shapes'}, ...shapes.map(([, choice]) => choice), own), file, problem);

  function draw(next) {
    value = next;
    const chosen = figureOf(value);
    large.replaceChildren(avatar(value, 104));
    for (const [color, swatch] of colors) swatch.ariaPressed = String(chosen?.color === color);
    for (const [body, choice] of shapes) {
      choice.ariaPressed = String(chosen?.body === body);
      choice.replaceChildren(figure({body, color: current().color}, 30));
    }
    own.className = chosen ? 'plain' : 'plain own';
  }
  file.onchange = async () => {
    const chosen = file.files[0];
    file.value = '';
    if (!chosen) return;
    show(problem, '');
    element.disabled = true;
    reading(true);
    const picture = await thumbnail(chosen).catch(() => null);
    if (signal.aborted) return;
    element.disabled = false;
    if (picture) pickOne(picture);
    else show(problem, text.avatarError);
    reading(false);
    own.focus({preventScroll: true});
  };
  return {element, draw};
}
