/** The Items panel of one page, operated only through what its owner can see and click. Both browser drills use it. */
const ANSWER_LIMIT = 45000;

export const LOAD = 'Wake Bot and load Items';
export const RELOAD = 'Reload Items';
export const EMPTY = 'No Items yet. Enter a title to create one.';
export const REFUSED = 'The Bot refused this change and saved nothing. Check the Items, then decide again.';

export const isItemPath = url => ['items', 'item'].includes(new URL(url).pathname.split('/').at(-1));

/** `clicks` receives each request that the drill causes, so that the audit can find the ones that nobody asked for. */
export function itemsPanel(page, clicks) {
  const region = page.locator('main').first().getByRole('region', {name: 'Items', exact: true});
  const button = name => region.getByRole('button', {name, exact: true});
  const row = title => region.getByRole('listitem', {name: title, exact: true});
  const nextAnswer = path => page.waitForResponse(response => response.request().method() === 'POST'
    && new URL(response.url()).pathname.split('/').at(-1) === path, {timeout: ANSWER_LIMIT});

  async function act(view, action, click) {
    clicks.push({view, action});
    const answer = nextAnswer(action === 'items' ? 'items' : 'item');
    answer.catch(() => undefined);
    await click();
    const response = await answer;
    return {status: response.status(), ...await response.json()};
  }

  const panel = {
    region, button, row,
    rows: () => region.getByRole('listitem').count(),

    async open() {
      const toggle = button('Items');
      if (await toggle.getAttribute('aria-expanded') !== 'false') throw new Error('the Items panel was already open');
      await toggle.click();
      await button(LOAD).waitFor();
      if (await panel.rows()) throw new Error('the Items panel showed Items before anyone loaded them');
    },

    /** The desk withdraws a request that waited 20 seconds for a cold unit. Only an owner's new click repeats it. */
    async load(view, name = LOAD) {
      for (let attempts = 1; ; attempts += 1) {
        const answer = await act(view, 'items', () => button(name).click());
        if (answer.status === 200) {
          await button(RELOAD).waitFor();
          return {items: answer.items, attempts};
        }
        if (answer.status !== 503 || attempts === 3) throw new Error(`the Items did not load: ${answer.status} ${answer.error}`);
        await region.getByRole('alert').waitFor();
      }
    },

    async create(view, title) {
      await region.getByLabel('New Item', {exact: true}).fill(title);
      const answer = await act(view, 'create', () => button('Create Item').click());
      if (answer.status !== 200) throw new Error(`the Item was not created: ${answer.status} ${answer.error}`);
      await panel.shows(title, 'Planned');
      return answer.item;
    },

    move: (view, title, name) => act(view, 'move', () => row(title).getByRole('button', {name, exact: true}).click()),

    async askOwner(view, title, question) {
      await row(title).getByRole('button', {name: 'Needs me…', exact: true}).click();
      await row(title).getByLabel('Question for you', {exact: true}).fill(question);
      const answer = await panel.move(view, title, 'Save question');
      if (answer.status !== 200) throw new Error(`the question was not saved: ${answer.status} ${answer.error}`);
      await panel.shows(title, 'Needs you', question);
      return answer.item;
    },

    async shows(title, state, question) {
      await row(title).getByText(state, {exact: true}).waitFor();
      if (question) await row(title).getByText(question, {exact: true}).waitFor();
    },
  };
  return panel;
}
