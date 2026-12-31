/** The face of a Bot, and the field to choose one. */
import {button, icon, node, show} from './dom.mjs';
import {BODIES, COLORS, face, setMood} from './face.mjs';

const EMOJI = {bot: '🤖', fox: '🦊', cat: '🐱', panda: '🐼', owl: '🦉', rocket: '🚀', star: '⭐', leaf: '🌿'}; // of Bots from earlier versions
const PHOTO = /^data:image\/jpeg;base64,[A-Za-z0-9+/]+=*$/;
const PHOTO_LIMIT = 16407;

const pick = entries => entries[Math.floor(Math.random() * entries.length)];
export const randomAvatar = () => `${pick(Object.keys(BODIES))}:${pick(Object.keys(COLORS))}`;

function figureOf(value) {
  const [body, color, ...rest] = value.split(':');
  return Object.hasOwn(BODIES, body) && Object.hasOwn(COLORS, color) && !rest.length ? {body, color} : null;
}

/** Only a drawn face shows a mood. A picture and an emoji stay as they are. */
export function avatar(value = 'bot', size = 40, mood = '') {
  const drawn = figureOf(value);
  if (drawn) {
    const element = face(drawn, size);
    setMood(element, mood);
    return element;
  }
  if (PHOTO.test(value)) return node('img', {className: 'avatar', src: value, alt: '', width: size, height: size});
  const emoji = node('span', {className: 'avatar', ariaHidden: 'true'}, EMOJI[Object.hasOwn(EMOJI, value) ? value : 'bot']);
  Object.assign(emoji.style, {width: size + 'px', height: size + 'px', fontSize: size * .64 + 'px'});
  return emoji;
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
    swatch.style.backgroundColor = COLORS[color][1];
    return [color, swatch];
  });
  const shapes = Object.keys(BODIES).map(body => [body, button('', {ariaLabel: text.avatarShapes[body], onclick: () => pickOne(`${body}:${current().color}`)}, '')]);
  const element = node('fieldset', {className: 'picker'}, node('legend', {className: 'hidden'}, text.avatar), large,
    node('div', {className: 'colors'}, ...colors.map(([, swatch]) => swatch)), node('div', {className: 'shapes'}, ...shapes.map(([, choice]) => choice), own), file, problem);

  function draw(next) {
    value = next;
    const chosen = figureOf(value);
    large.replaceChildren(avatar(value, 128));
    for (const [color, swatch] of colors) swatch.ariaPressed = String(chosen?.color === color);
    for (const [body, choice] of shapes) {
      choice.ariaPressed = String(chosen?.body === body);
      choice.replaceChildren(face({body, color: current().color}, 34, {still: true}));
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
