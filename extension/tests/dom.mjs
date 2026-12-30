/** As much of the DOM as the page uses, with the parts of a real browser that can surprise it. */
export const downloads = [];
const FIELDS = ['INPUT', 'TEXTAREA', 'SELECT', 'BUTTON'];

class Element {
  children = [];
  parentNode = null;
  attributes = {};
  style = {setProperty(key, value) { this[key] = String(value); }};
  hidden = false;
  value = '';
  constructor(tagName, svg = false) {
    this.tagName = tagName;
    // className of an SVG element has no setter that takes a string.
    if (svg) Object.defineProperty(this, 'className', {get: () => ({}), set() { throw new TypeError('className of SVG is read-only'); }});
    else this.className = '';
  }
  content = []; // the children with the texts between them
  get firstChild() { return this.content[0]; }
  get textContent() { return this.content.map(child => typeof child === 'string' ? child : child.textContent).join(''); }
  set textContent(value) { this.replaceChildren(...value ? [value] : []); }
  /** The text that a user sees, with the values of the fields. */
  get seen() {
    if (this.tagName === 'DIALOG' && !this.open) return '';
    if (this.hidden || this.tagName === 'STYLE' || (this.tagName === 'DETAILS' && !this.open)) return this.tagName === 'DETAILS' && !this.hidden ? this.children[0].seen : '';
    const value = ['INPUT', 'TEXTAREA', 'SELECT'].includes(this.tagName) && this.type !== 'checkbox' ? [this.value] : [];
    return [...value, ...this.content.map(child => typeof child === 'string' ? child : child.seen)].join('\n');
  }
  get isConnected() { return this.root().isRoot === true; }
  get disabled() { return !!this.off; }
  set disabled(value) {
    this.off = value;
    const page = this.root();
    if (value && page.activeElement && this.contains(page.activeElement)) page.activeElement = null; // the browser takes the focus away
  }
  /** Also true inside a disabled fieldset. */
  get inert() { return this.disabled || !!this.parentNode?.inert; }
  root() { return this.parentNode ? this.parentNode.root() : this; }
  getRootNode() { return this.root(); }
  take(child) {
    if (typeof child === 'string') return child;
    child.remove();
    child.parentNode = this;
    return child;
  }
  sync() { this.children = this.content.filter(child => typeof child !== 'string'); }
  append(...children) {
    this.content.push(...children.map(child => this.take(child)));
    this.sync();
  }
  insertBefore(child, before) {
    this.take(child);
    this.content.splice(before ? this.content.indexOf(before) : this.content.length, 0, child);
    this.sync();
  }
  replaceChildren(...children) {
    for (const child of [...this.children]) child.remove();
    this.content = [];
    this.append(...children);
  }
  remove() {
    if (!this.parentNode) return;
    const page = this.root();
    if (page.activeElement && this.contains(page.activeElement)) {
      page.activeElement = null;
      page.blurs = (page.blurs ?? 0) + 1;
    }
    const {parentNode} = this;
    parentNode.content = parentNode.content.filter(child => child !== this);
    parentNode.sync();
    this.parentNode = null;
  }
  contains(other) { return !!other && (other === this || this.contains(other.parentNode)); }
  all(found = () => true) { return this.children.flatMap(child => [...found(child) ? [child] : [], ...child.all(found)]); }
  querySelectorAll(selector) {
    const [positive, exclude] = selector.split(':not(.');
    const [tag, ...classes] = positive.split('.');
    return this.all(element => {
      if (tag && element.tagName.toLowerCase() !== tag.toLowerCase()) return false;
      const names = String(element.attributes.class ?? element.className).split(' ');
      return classes.every(name => names.includes(name)) && !(exclude && names.includes(exclude.slice(0, -1)));
    });
  }
  querySelector(tag) { return this.querySelectorAll(tag)[0] ?? null; }
  getAttribute(name) { return this.attributes[name] ?? null; }
  setAttribute(name, value) { this.attributes[name] = String(value); }
  removeAttribute(name) { delete this.attributes[name]; }
  checkVisibility() { return this.isConnected && !this.hidden && !(this.tagName === 'DIALOG' && !this.open) && (!this.parentNode || this.parentNode.isRoot || this.parentNode.checkVisibility()); }
  focus() {
    const able = FIELDS.includes(this.tagName) || this.tabIndex !== undefined;
    if (able && !this.inert && this.checkVisibility()) this.root().activeElement = this;
  }
  /** A click of the user, or Enter on a button. A disabled or hidden button does nothing. */
  press() {
    if (this.inert || !this.checkVisibility()) return false;
    this.focus();
    if (this.type === 'submit') this.form().requestSubmit();
    else void this.onclick?.({});
    return true;
  }
  /** The user types. A disabled or read-only field takes nothing. */
  enter(value) {
    if (this.inert || this.readOnly) return false;
    this.value = value;
    this.oninput?.({});
    return true;
  }
  form() { return this.tagName === 'FORM' ? this : this.parentNode.form(); }
  requestSubmit() { return this.onsubmit({preventDefault() {}}); }
  getBoundingClientRect() {
    const width = this.checkVisibility() ? Number(this.attributes.width ?? 0) : 0;
    const height = this.checkVisibility() ? Number(this.attributes.height ?? 0) : 0;
    const top = this.top ?? 0;
    return {top, left: 0, bottom: top + height, right: width, width, height};
  }
  scrollIntoView() { this.scrolled = (this.scrolled ?? 0) + 1; }
  showModal() {
    if (this.open || !this.isConnected) throw new Error('InvalidStateError');
    this.open = true;
  }
  close() {
    if (!this.open) return;
    this.open = false;
    this.onclose?.({});
  }
  /** The page starts a download. */
  click() { downloads.push({name: this.download, address: this.href}); }
  getContext() { return {fillRect() {}, drawImage() {}}; }
  toDataURL() { return 'data:image/jpeg;base64,cGljdHVyZQ=='; }
}

/** An empty page with one element for the extension, as the host gives it. */
export function newPage() {
  const page = Object.assign(new Element('ROOT'), {isRoot: true, activeElement: null});
  globalThis.document = Object.assign(new EventTarget(), {
    createElement: tag => new Element(tag.toUpperCase()),
    createElementNS: (_, tag) => new Element(tag, true),
  });
  const frames = page.frames = new Map();
  let id = 0;
  globalThis.requestAnimationFrame = callback => { frames.set(++id, callback); return id; };
  globalThis.cancelAnimationFrame = key => frames.delete(key);
  page.paint = () => {
    const callbacks = [...frames.values()];
    frames.clear();
    for (const callback of callbacks) callback(Date.now());
  };
  globalThis.innerWidth = 1200;
  globalThis.innerHeight = 900;
  const root = new Element('DIV');
  page.append(root);
  return {page, root};
}
export function closePage() {
  delete globalThis.document;
  delete globalThis.requestAnimationFrame;
  delete globalThis.cancelAnimationFrame;
  delete globalThis.innerWidth;
  delete globalThis.innerHeight;
}
