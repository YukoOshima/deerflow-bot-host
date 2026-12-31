/** The line above every page. */
import {node, show} from '../ui/dom.mjs';

/** One notice for each source. That of `list` and `chat` goes away with the next good answer of the same kind, that of `page` with a click. */
export function noticeLine(text) {
  const element = node('p', {role: 'alert', className: 'problem notice', hidden: true});
  const notices = {page: '', list: '', chat: ''};
  const say = (kind, source) => {
    notices[source] = kind;
    const said = notices.page || notices.list || notices.chat;
    show(element, said ? text[said] : '');
  };
  return {element, say, clear() { for (const source of Object.keys(notices)) say('', source); }};
}
