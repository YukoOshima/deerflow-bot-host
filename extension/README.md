# Bots page as a DeerFlow extension (trial)

This is a trial for [RFC #9332](https://github.com/bytedance/deer-flow/issues/9332). It answers one question: can the Bots page be an extension, with no change to DeerFlow? It is not a product. It has the Bot list, one open Bot with its history, sending, the live reply, and joining a reply again. It has no form to create or edit a Bot, no Items, no handoff, no avatars and no settings.

**Answer: yes for these functions.** The results below are from an unmodified DeerFlow `0995c4653` with an unmodified `desk.py` and `host.py`. After those runs, the route got more operations and the desk got the `id` for `create`; the drills were not repeated since then. The limits are in the look and in navigation, not in the data path. See [Limits](#limits-compared-with-the-core-draft).

## How it works

```
browser page --> Next.js proxy or nginx --> Gateway, /api/extensions/bots/<operation> --> desk.py --> host.py
```

- `router.py` forwards a fixed list of operations: `bots`, `history`, `send`, `stream`, `options`, `create`, `update`, `delete`, `retry`, `items` and `item`. The page uses only the first four so far. The route builds the request for the desk from nothing: the account from `resolve_principal`, the browser's `Origin`, the two session cookies, the CSRF header, and a JSON body with exactly the known fields and types. A body has at most 8 KiB, or 32 KiB for `create` and `update` because of the picture.
- `create` needs an `id`, a UUID that the page makes once for each form. The same request sent twice makes one Bot. See [the desk](../README.md#native-deerflow-workspace).
- The desk decides about access, as before. It asks the Gateway about the session on every request and every 30 seconds of an open stream.
- `static/page.mjs` is one plain module without a build step. All state is inside `mount`, because the browser imports the module once per document and keeps it after a sign-out.

| Answer of the route | Meaning | What the page does |
| --- | --- | --- |
| 409 without a `code` | The Gateway: another account is signed in | Forgets everything and says so |
| 403 without a `code` | The Gateway: no CSRF cookie, so the user signed out | The same |
| 401 | The Gateway: the session ended | DeerFlow itself opens `/login` |
| 403 `session` | The desk did not accept the session. It is not passed on as 401, which would send a signed-in user to `/login`. | Forgets everything and says so |
| 403 `no_access` | The desk refused | Forgets everything and says so |
| 409 `conflict`, 400 `invalid` | The desk or the route: unknown Bot, the turn is over, or a message or change that is not accepted | Asks for the history again. After sending, says that the message was not accepted |
| 503 `unavailable` | No usable answer of the desk | Keeps the chat and says so. It repeats reads and joins by itself, and never a message: the user sends that again |
| 412 `stale` | The settings or the Bot changed since the page read them | Not used yet. Read `bots` again |
| 504 `no_answer` | Only for `create`, `update`, `delete`, `retry`, `items` and `item`: the desk got the request, and no answer came back. The change may be stored. | Not used yet. `create` and `item` are safe to repeat with the same body |

**Items.** A refusal of `items` or `item` by the desk also has `outcome`: `unchanged` or `unknown`. It has `error` with the reason from the [Item API](../README.md#item-api-of-the-desk), if the desk gave a known one. If the Bot refused the change, `message` says why: 409, 422, or 404 with the code `refused`. Nothing else from the answer of the desk is passed on.

**Waiting times.** The route waits 6 seconds for the list and the history, 15 for `send`, `stream`, `delete` and `retry`, 25 for `options`, `create` and `update`, and 55 for Items, which can wait behind a running turn. The page's own limit for Items is 60 seconds. The Next.js proxy ends a silent request after 30 seconds, so behind it a slow Item request ends with a 500 of the proxy, and its outcome is unknown. If the browser leaves early, the connection to the desk stays until the limit of the route.

## Run

Install the package in the environment of the Gateway, then add this to `config.yaml` and restart the Gateway. The desk must run in [owner mode](../OWNER.md) with `--workspace-origin` equal to the address in the browser.

```yaml
plugins:
  - name: bots
    package: deerflow-extension-bots
    use: deerflow_extension_bots:install
    config: {desk_url: 'http://127.0.0.1:8787'}   # no other host is accepted
```

The drill installs nothing. It copies the package to an import path of its own Gateway only.

```sh
PYTEST_DISABLE_PLUGIN_AUTOLOAD=1 ../.venv/bin/python -m pytest -q tests          # in this directory
../.venv/bin/python -I drill.py prepare --source /path/to/deer-flow              # build the frontend once
../.venv/bin/python -I drill.py hop --source /path/to/deer-flow                  # transport only, fake desk
../.venv/bin/python -I drill.py run --source /path/to/deer-flow                  # real accounts, Next.js proxy
../.venv/bin/python -I drill.py run --ingress nginx --source /path/to/deer-flow  # the same through nginx
```

`hop` and `--ingress nginx` need Docker. They use DeerFlow's own `docker/nginx/nginx.conf` with the pinned image `nginx:1.31.2-alpine`. Only its two upstream addresses are changed, because the services run outside Docker. The drill reuses the parts of [OWNER_BROWSER.md](../OWNER_BROWSER.md): private snapshots, real sign-ups, the fixture model, and the search for credentials before the evidence is written.

## Results

macOS arm64, Chromium, one Gateway worker. Evidence: [hop.json](evidence/hop.json) (17 checks), [browser_next.json](evidence/browser_next.json) and [browser_nginx.json](evidence/browser_nginx.json) (40 checks each). All passed.

| Question | Next.js proxy | nginx |
| --- | --- | --- |
| Six pieces sent every 0.5 s: latest arrival after sending | 7 ms | 2 ms |
| First byte while the reply is held | 11 ms | 8 ms |
| The same stream without `no-transform` | held back 3.0 s, gzip | not held back |
| A stream with no byte for 35 s | cut after 30.0 s | survives |
| A stream with a heartbeat every 17.5 s | survives | survives |
| Desk connections right after each of 20 aborted streams, and at the end | at most 1, then 0 | at most 1, then 0 |
| `/api/v1/auth/me` idle, median / max | 11 / 16 ms | 4 / 8 ms |
| beside 10 held streams | 4 / 17 ms | 4 / 6 ms |
| beside 10 requests to a desk that hangs | 3 / 12 ms | 4 / 7 ms |
| Control: a route that blocks for 2 s | max 1826 ms | max 1809 ms |

- **Streams can end without an `end` event.** `host.py` leaves its loop once the turn is over, so it can drop the last frame. The page then reads the reply from the history. The evidence shows this as `reached_the_end: false` beside a normal duration.
- **Heartbeats matter.** The Next.js proxy ends a connection after 30 seconds without a byte. The real unit sends a heartbeat about every 15 seconds, and the desk passes it on. The held streams of the browser drill lasted 38 seconds through both.
- **Aborted before an answer.** If the browser leaves while the desk hangs, the connection to the desk stays until the route's own limit: 6 seconds for the list and the history, 15 seconds for sending and joining. It was measured for joining: 5 connections, closed 14.4 seconds after the measurement began.

| Scenario with real accounts | Next.js proxy | nginx |
| --- | --- | --- |
| Leave the page, come back, reload: messages sent / times the same Run was joined | 1 / 3 | 1 / 3 |
| A signs out and B signs in, same tab: text of A on the page, in the query cache, in storage, in the JavaScript heap | none | none |
| Another tab signs in as B: change to clean / refusal to clean | 0.4 s / 3 ms | 0.5 s / 2 ms |
| The same while the desk hangs, at the worst moment | 8.8 s | 8.8 s |
| Another tab signs out: change to clean | 0.1 s | 0.1 s |
| Desk hangs: time to the notice | 6.3 s | 6.3 s |
| Open stream of a revoked session (new password): ends after | 30.0 s | 30.0 s |
| Open stream of a disabled account: ends after it was opened | 14.7 s | 22.3 s |

- **Storage.** Each message has one reply. Each ran once, except the turn that the suspension interrupted on purpose. The Classic Gateway stored no Run.
- **Every frame.** The table's "none" comes from checks at fixed moments. In addition, the drill records each change of the visible text, once per animation frame and also inside the shadow root. No frame showed A from 250 ms after its sign-out until it signed in again, or in its old tab from 1 second after the first refusal until it was back. That old tab never showed B. It was not hidden and shown again, which would let the host mount the page for B.
- **A hanging desk leaves little margin.** The 8.8 seconds are the 6-second limit of the route plus the 3-second pause of the list. The limit in OWNER_BROWSER.md is 10 seconds.
- **Unknown outcome.** A message sent while the desk hung kept its text in the field, also after the chat was closed and opened again. Sending it again stored it once. A reload forgets the text and its ID, so the same words then count as a new message.
- **B and the Bot of A.** B used the real IDs of A with its own session during a live turn. The desk answered 409. One pair, B's own Bot with the route of A, gets 200 with an empty list from the desk.
- **Disabled or removed plugin.** The entry is gone, the address shows DeerFlow's "Extension page unavailable", and the route answers 404. This needs a restart of the Gateway. A tab that is already open was not tested.

### Open streams and sessions

- `resolve_principal` does not check anything again. It reads the user that the middleware stored at the start of the request (`backend/app/gateway/app.py:1296`). With a fake desk that never checks, a stream of a revoked session stayed open for 35 seconds. So the check of the desk is needed.
- **The desk's check works through the extension route.** The revoked session lost its stream after 30.0 seconds. The Bot's own token was still valid, so this was the desk and not the host. A renewed session kept its stream of the same turn.
- The disabled account lost its stream 15 to 22 seconds after it was opened, which is before the desk's check at 30 seconds. The host reported the Bot as held afterwards. So `host.py`, which checks the owner on its own schedule, was probably first. The desk's check is therefore proven for the revoked session, not separately for a disabled account.
- **A sign-out does not end a stream that is already open elsewhere.** DeerFlow's sign-out deletes the cookies and does not revoke the session (`backend/app/gateway/routers/auth.py:517`). The desk asks with the old cookie and gets a yes. The stream ran on until its turn ended. The page itself ends its streams at once, so only another client that copied the session is affected. This is not special to an extension.

## Gate 1: classic chats and quick switching

Gate 1 of the RFC asks that classic chats behave the same with Bots off and on, and that quick switching gives no call and no cache write in the wrong scope. [BROWSER.md](../BROWSER.md) proves this for the older version inside DeerFlow's core. `gate1.py` proves it for this extension.

```sh
../.venv/bin/python -I gate1.py --repeat 3 --source /path/to/deer-flow      # after `drill.py prepare`; no Docker
../.venv/bin/python -I gate1.py --name-aborts --source /path/to/deer-flow   # diagnosis, see "Late classic replies"
```

**What it does.** Two variants use the same frontend build, each with new data and one new user. Only `plugins:` in the Gateway's `config.yaml` differs: the entry is removed, or it is there.

1. **Classic, both variants:** create, a stream that is held open, a message queued during the Run, a reload in the middle and joining again, `wait`, and `resume` with and without a paused Run. `wait` and `resume` are HTTP calls from the page. Status, response fields and outcome must be equal.
2. **Switching, plugin on:** one held Run each in Classic, Alder and Birch. Then six rounds Classic → Alder → Birch → Classic by clicks in one document. The drill waits for the next thing to click, never for content. Then Back and Forward, also out of an open Bot. The Runs end while another view is open.
3. **Control for step 2, both variants:** the same switching between Classic and two other pages of DeerFlow.
4. **Negative control:** 17 faults in the live page, at least one for each of the 15 rules, each in its own recording. Then the Gateway serves two broken copies of `page.mjs`: one keeps asking after it was left, one asks with the Bot that was opened first.

**How the view is known.** The page has one address for the list and for all Bots. So the view of each call is read from the shadow root at the moment of the call: the name in the heading, or the list. After each click on a Bot, the drill checks that this is the Bot it clicked.

**What fails a run:**

- a classic Thread, Run or text in a Bot call, or a Bot ID, route, Run or text in any other `/api` call;
- a Bot call for another Bot than the one on screen, or from any page that is not the Bots page;
- any Bot ID, route or text in DeerFlow's client cache or in browser storage, or on screen in another view;
- a Bot stream that is still open 0.5 seconds after the change to Classic;
- a reply that is missing, shown twice or stored twice, or stored data that differs from what was sent;
- a scenario that did not happen: a Run that was not held through the switching, another document or query client, fewer than six rounds, or fewer than two joins of a Bot;
- a fault or a broken copy that is not reported.

### Gate 1 results

**Three runs in a row passed** on 2026-12-29, about three minutes each: [gate1.json](evidence/gate1.json). `page.mjs` and `router.py` needed no change.

| Question | Run 1 / 2 / 3 |
| --- | --- |
| Calls in the wrong scope | 0 / 0 / 0, of 115 / 111 / 111 Bot calls |
| Bot data in the client cache | 0 / 0 / 0, of 1093 / 1098 / 1084 recorded writes |
| Bot data in storage, or text in another view | 0 / 0 / 0 |
| Six rapid rounds, 18 switches | 1.2 / 1.4 / 1.2 s in all, median 33 ms |
| Joins of the held Run while switching: Alder, Birch | 7, 7 in each run |
| Bot streams still open in Classic | 0 / 0 / 0; control in the chat of a Bot: 1 |
| Each of the three replies: shown in its view / stored | once / once |
| Differences in the classic steps, plugin off and on | none |
| Faults found | 17 of 17, for all 15 rules |
| Broken copies found | both, by the expected rule |
| Classic reply late after 1 visit, plugin off / on / on and after a Bot | 0 of 3 / 0 of 3 / 0 of 3 |
| after 3 visits | 1 of 15 / 0 of 15 / 0 of 15 |
| after rapid switching | 3 of 3 / 3 of 3 / 3 of 3 |

- **What the plugin adds to a classic page:** three requests for each load, 112 instead of 109. One is the module: 5.6 KB on the wire the first time, then from the browser cache. Two are Next.js requests for the address of the Bots page, because the sidebar has a link to it. The list `/api/plugins` is requested in both variants, with 2 or 854 bytes. A classic page sends no request to `/api/extensions/bots/`.
- **Earlier series failed because of the drill.** The first series of three had one failed run, and all three runs of the second failed. Both times the drill lost its place: Chromium drops a second press of Back or Forward that comes too early. The drill now waits for each new address. None of these runs reported a crossing.

### Late classic replies

This comes from DeerFlow and happens **without the plugin** too. After quick switching, a finished classic reply can stay away for a long time. In one measurement it took 57 seconds with the plugin removed. The drill waits 10 seconds, then reloads once, and the reply must be there.

- **Cause.** When a chat is left, DeerFlow aborts its reads. The LangGraph SDK 1.6.0 stops only for errors whose text starts with `AbortError` (`dist/utils/async_caller.js:84`), and the browser's text is another one. So it repeats each aborted read up to four times with growing pauses, and each one keeps one of four places in the queue (`dist/client.js:92-93`). DeerFlow creates its clients without a correction for this (`frontend/src/core/api/api-client.ts:512` and `:523`).
- **Check of the cause.** With `--name-aborts`, the drill gives these errors the expected text inside the browser. DeerFlow's files stay as they are. Then no reply was late, with the plugin off (0 of 7), on (0 of 7) and on after a Bot (0 of 7), and the held classic Run was joined 5 times while switching instead of at most once: [gate1_named_aborts.json](evidence/gate1_named_aborts.json), one run.
- **A related effect.** History reads have no abort signal (`frontend/src/core/threads/hooks.ts:2326`), so one can leave the queue after the chat was left. The read goes to the classic API, for its own chat, and carries nothing of a Bot. The drill counts these calls (`late_classic_calls`) and does not fail on them. The three runs had three, all on other pages of DeerFlow and one of them without the plugin. The run with `--name-aborts` had 6 on the Bots page, 3 on other pages, and 8 without the plugin. The older drill in BROWSER.md does fail on them.
- Commit `903680a1e` on a feature branch of DeerFlow changes both. It is not in the tested `0995c4653`.

### Limits of this drill

- The comparison of classic chats covers status, fields and outcome after at most one reload. Time is not compared, except for how often a reply is late.
- One tab, one user, Chromium, the Next.js proxy and one Gateway worker. Several browser tabs were not tested.
- Back and Forward move between Classic and the list, because an open Bot has no address of its own.
- "Client cache" means DeerFlow's query client. The LangGraph SDK keeps a private map of clients that a page cannot read. It is covered only through its requests.
- DeerFlow's `requestBackend` already refuses calls of a page that was left. So the first broken copy had to use its own `fetch`.

## Limits compared with the core draft

Confirmed in DeerFlow `0995c4653`:

- **Frame and title.** The host draws a breadcrumb, a fixed title and a padded column of at most `max-w-6xl` inside its own scroll area (`frontend/src/components/workspace/plugin-page.tsx:37-43`). The page cannot name the open Bot there. The surface gets no height, so the text field follows the messages instead of staying at the bottom of a short chat.
- **No address for one Bot.** A surface has one address (`frontend/src/core/extensions/pages.ts:5`), and `SurfaceContext` has no address parameters (`frontend/src/core/extensions/contracts.ts:16`). After a reload the user clicks the Bot again. The page could keep the Bot in the hash of the address by itself; this was not tried.
- **Own components.** The page is in a shadow root (`frontend/src/core/extensions/surfaces.ts:14`). It inherits the CSS variables, so colors fit, but it cannot use DeerFlow's components, Markdown view or translations. This trial shows replies as plain text.
- **Sidebar.** The entry is in the group "Extensions" below the navigation (`frontend/src/components/workspace/plugin-navigation.tsx:28`), not beside Chats.
- **No handover of a selected passage.** The only slot is `page` (`contracts.ts:11`). An action in a chat gets the thread and its messages (`contracts.ts:58`), not a selection, and it cannot open the page.
- **A late notice of an account change.** The host reads the user again when a tab becomes visible, at most once a minute (`frontend/src/core/auth/AuthProvider.tsx:215-243`), and then mounts the page for the new user. Until then the page has to ask. This trial asks every 2 to 3 seconds, and every half second for at most 10 seconds after a message was accepted, while its Run has not started.
- **Shortcuts.** DeerFlow ignores most of its shortcuts while the user types in a text field. It cannot see a field in a shadow root (`frontend/src/hooks/use-global-shortcuts.ts:38-46`), so Ctrl+Shift+N in the middle of a message would open a new chat. The page keeps these keys to itself. Each new field needs the same.
- **Size of the files.** At most 4 MiB for each file, 16 MiB and 256 files for a package, and only listed file types (`backend/packages/harness/deerflow/extensions/browser_assets.py:15-36`).
- **Plain HTTP only.** The host refuses WebSocket routes (`backend/packages/harness/deerflow/extensions/gateway.py:283`). Streams are enough here.

Work that the complete Bots page would add inside the extension, not tested here:

- **Create and edit form, delete, retry and Items.** The route has these operations now. The page does not use them yet.
- **Language change.** The host mounts the surface again when the language changes (`frontend/src/components/workspace/plugin-surfaces.tsx`, the effect of `Surface`). The open Bot and an unsent text are lost.
- **Keyboard focus.** The list is drawn again when a Bot changes, and a focused Bot loses the focus. An unchanged list keeps it.

What would need a core change: a supported address parameter for a surface, a full-height surface that sets its own title, a selection in the context of a chat action, and a place beside Chats. Nothing in the data path needs one.

## Also seen

- After a suspension, DeerFlow's login page failed with React error 130 in both runs. It is recorded as `page_errors` in the evidence. A likely cause is `frontend/src/app/(auth)/layout.tsx:47`, which renders the provider of a client context in a server layout: [OWNER_BROWSER.md](../OWNER_BROWSER.md#signed-in-browser-result) describes that error for another commit. This trial did not test the cause.
- `httpx` writes one INFO line for each forwarded request to the Gateway log. The page asks often, so the log grows.
- After another tab changes the account, DeerFlow's own query cache in the old tab keeps the account ID of A, but no Bot data.

## Not tested

HTTPS, a second Gateway worker, Safari and Firefox, a desk on another machine, real models, long replies, many Bots, and an installation with `make extension-install`. `scripts/check_extension.py` of DeerFlow passed for the package.
