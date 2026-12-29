# Bots page as a DeerFlow extension (trial)

This is a trial for [RFC #9332](https://github.com/bytedance/deer-flow/issues/9332). It answers one question: can the Bots page be an extension, with no change to DeerFlow? It is not a product. It has the Bot list, one open Bot with its history, sending, the live reply, and joining a reply again. It has no form to create or edit a Bot, no Items, no handoff, no avatars and no settings.

**Answer: yes for these functions.** Everything below ran on an unmodified DeerFlow `0995c4653` and an unmodified `desk.py` and `host.py`. The limits are in the look and in navigation, not in the data path. See [Limits](#limits-compared-with-the-core-draft).

## How it works

```
browser page --> Next.js proxy or nginx --> Gateway, /api/extensions/bots/<operation> --> desk.py --> host.py
```

- `router.py` forwards four operations: `bots`, `history`, `send` and `stream`. It builds the request for the desk from nothing: the account from `resolve_principal`, the browser's `Origin`, the two session cookies, the CSRF header, and a JSON body with exactly the known fields and at most 8 KiB.
- The desk decides about access, as before. It asks the Gateway about the session on every request and every 30 seconds of an open stream.
- `static/page.mjs` is one plain module without a build step. All state is inside `mount`, because the browser imports the module once per document and keeps it after a sign-out.

| Answer of the route | Meaning | What the page does |
| --- | --- | --- |
| 409 without a `code` | The Gateway: another account is signed in | Forgets everything and says so |
| 403 without a `code` | The Gateway: no CSRF cookie, so the user signed out | The same |
| 401 | The Gateway: the session ended | DeerFlow itself opens `/login` |
| 403 `session` | The desk did not accept the session. It is not passed on as 401, which would send a signed-in user to `/login`. | Forgets everything and says so |
| 403 `no_access` | The desk refused | Forgets everything and says so |
| 409 `conflict`, 400 `invalid` | The desk or the route: unknown Bot, the turn is over, or a message that is not accepted | Asks for the history again. After sending, says that the message was not accepted |
| 503 `unavailable` | No usable answer of the desk | Keeps the chat and says so. It repeats reads and joins by itself, and never a message: the user sends that again |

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

- **Create and edit form.** The desk takes up to 32 KiB for these two operations, because of the picture. The route's 8 KiB limit must become a limit per operation.
- **Items.** The desk answers 412 for a stale selection and 504 for an unknown outcome. The route does not offer these operations yet, and it would turn both answers into 503, so the page could not tell them apart.
- **Language change.** The host mounts the surface again when the language changes (`frontend/src/components/workspace/plugin-surfaces.tsx`, the effect of `Surface`). The open Bot and an unsent text are lost.
- **Keyboard focus.** The list is drawn again when a Bot changes, and a focused Bot loses the focus. An unchanged list keeps it.

What would need a core change: a supported address parameter for a surface, a full-height surface that sets its own title, a selection in the context of a chat action, and a place beside Chats. Nothing in the data path needs one.

## Also seen

- After a suspension, DeerFlow's login page failed with React error 130 in both runs. It is recorded as `page_errors` in the evidence. A likely cause is `frontend/src/app/(auth)/layout.tsx:47`, which renders the provider of a client context in a server layout: [OWNER_BROWSER.md](../OWNER_BROWSER.md#signed-in-browser-result) describes that error for another commit. This trial did not test the cause.
- `httpx` writes one INFO line for each forwarded request to the Gateway log. The page asks often, so the log grows.
- After another tab changes the account, DeerFlow's own query cache in the old tab keeps the account ID of A, but no Bot data.

## Not tested

HTTPS, a second Gateway worker, Safari and Firefox, a desk on another machine, real models, long replies, many Bots, and an installation with `make extension-install`. `scripts/check_extension.py` of DeerFlow passed for the package.
