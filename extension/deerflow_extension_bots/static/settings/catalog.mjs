/** The choices of a Bot: model, skills, tools and MCP tools. */
import {button, focusOn, icon, node, show} from '../ui/dom.mjs';

export const SKILLS = ['summarize', 'translate', 'plan'];

/** What the policy names and the Host does not offer. An entry of a catalog that did not load is only unverified. */
export function unavailable(policy, options) {
  const models = ['default', 'fixture', ...options.model ? ['host'] : [], ...options.models.map(({id}) => 'deerflow:' + id)];
  const skills = [...SKILLS, ...options.marketplace.map(({id}) => 'skill:' + id)];
  const missingModel = !models.includes(policy.model);
  const missingSkills = policy.skills.filter(id => !skills.includes(id));
  const missingMcp = (policy.mcp ?? []).filter(id => !options.mcp.some(entry => entry.id === id));
  const down = name => options.unavailable.includes(name);
  const unverifiedModel = missingModel && policy.model.startsWith('deerflow:') && down('models');
  const unverifiedSkills = down('marketplace') ? missingSkills : [];
  const unverifiedMcp = down('mcp') ? missingMcp : [];
  return {
    unverifiedSkills, unverifiedMcp,
    model: missingModel && !unverifiedModel,
    skills: down('marketplace') ? [] : missingSkills,
    mcp: down('mcp') ? [] : missingMcp,
    tools: policy.tools.filter(id => !options.tools.includes(id)),
    unverified: [...unverifiedModel ? [policy.model] : [], ...unverifiedSkills, ...unverifiedMcp],
  };
}

const searchField = (label, oninput) => node('input', {type: 'search', ariaLabel: label, placeholder: label, oninput,
  onkeydown(event) { if (event.key === 'Enter') event.preventDefault(); }});
const toggled = (ids, id, on) => on ? [...ids, id] : ids.filter(entry => entry !== id);

function checkbox({id, label, description}, selected, change) {
  const box = node('input', {type: 'checkbox', ariaLabel: label, checked: selected.includes(id), onchange: () => change(id, box.checked)});
  return node('label', {className: 'choice'}, box, node('span', {}, label, ...description ? [node('span', {className: 'note'}, node('br'), description)] : []));
}

export function modelPicker(text, options, policy, change) {
  const search = searchField(text.searchModels, () => draw());
  const select = node('select', {ariaLabel: text.model, onchange() {
    search.value = '';
    change({model: select.value});
  }});
  const none = node('p', {role: 'status', className: 'note'}, text.noResults);
  search.hidden = !options.models.length;
  function draw() {
    const needle = search.value.trim().toLowerCase();
    const {model} = policy();
    const matches = options.models.filter(({id, label}) => [id, label].some(words => words.toLowerCase().includes(needle)));
    const current = options.models.find(({id}) => model === 'deerflow:' + id);
    const option = (value, label, disabled = false) => node('option', {value, disabled}, label);
    const missing = unavailable(policy(), options);
    select.replaceChildren(option('default', `${text.automatic} · ${options.model ?? text.fixture}`), option('fixture', text.fixture),
      ...options.model ? [option('host', options.model)] : [],
      ...missing.model || missing.unverified.includes(model) ? [option(model, `${text.notAvailable} · ${model}`, true)] : [],
      ...current && !matches.includes(current) ? [option(model, current.label)] : [],
      ...matches.length ? [node('optgroup', {label: text.deerflowModels}, ...matches.map(({id, label}) => option('deerflow:' + id, label === id ? label : `${label} · ${id}`)))] : []);
    select.value = model;
    none.hidden = !needle || matches.length > 0;
  }
  return {draw, element: node('div', {className: 'stack'}, node('p', {className: 'legend'}, text.model), search, select, none)};
}

/** Checkboxes for a short, fixed list. `key` is the field of the policy. */
export function choices(text, {title, hint, ids, key}, policy, change) {
  const grid = node('div', {className: 'choices'});
  return {
    draw: () => grid.replaceChildren(...ids.map(id => checkbox({id, label: text[id] ?? id}, policy()[key], (name, on) => change({[key]: toggled(policy()[key], name, on)})))),
    element: node('fieldset', {}, node('legend', {}, title), node('p', {className: 'note'}, hint), grid),
  };
}

/** A long list with a search field: the skills of DeerFlow, or the MCP tools by server. `down` means that the list did not load. */
export function catalogPicker(text, {title, hint, link, address, find, items, key, down, unverified}, policy, change) {
  const legend = node('legend');
  const search = searchField(find, () => draw());
  const doubtful = node('div', {className: 'stack'});
  const none = node('p', {role: 'status', className: 'note'});
  const list = node('div', {className: 'catalog'});
  const chosen = () => policy()[key] ?? [];
  search.hidden = !items.length;
  const count = () => show(legend, `${title} · ${items.filter(({id}) => chosen().includes(id)).length}/${items.length}`);
  function draw() {
    const needle = search.value.trim().toLowerCase();
    const matches = items.filter(item => [item.id, item.label, item.description, item.server].some(words => words.toLowerCase().includes(needle)));
    const groups = Map.groupBy(matches, item => item.server);
    count();
    doubtful.replaceChildren(...unverified().map(id => button(`${text.removeUnverified}: ${id}`, {onclick() {
      change({[key]: toggled(chosen(), id, false)}, true);
      focusOn(doubtful.querySelector('button') ?? (search.hidden ? null : search));
    }})));
    list.replaceChildren(...[...groups].flatMap(([server, entries]) => {
      const boxes = entries.map(entry => checkbox(entry, chosen(), (id, on) => {
        change({[key]: toggled(chosen(), id, on)});
        count();
      }));
      return server ? [node('div', {role: 'group', ariaLabel: server}, node('p', {className: 'server'}, server), ...boxes)] : boxes;
    }));
    list.hidden = !matches.length;
    show(none, matches.length ? '' : items.length ? text.noResults : down ? text.notAvailable : text.notOffered);
  }
  return {draw, element: node('fieldset', {}, legend, node('p', {className: 'note'}, hint),
    node('p', {}, node('a', {className: 'link', href: address, target: '_blank', rel: 'noopener noreferrer'}, link, icon('external'))), doubtful, search, none, list)};
}
