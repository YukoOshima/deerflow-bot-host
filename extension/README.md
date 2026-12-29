# Bots page as a DeerFlow extension (trial)

This is a trial for [RFC #9332](https://github.com/bytedance/deer-flow/issues/9332). It answers one question: can the Bots page be an extension, with no change to DeerFlow? It is not a product.

**Answer: yes for these functions.** The results below are from an unmodified DeerFlow `0995c4653` and from the Host and page of commit `437cc50`. The limits are in the look and in navigation, not in the data path. See [Limits](#limits-compared-with-the-core-draft).

| Page | What it does |
| --- | --- |
| Create | A face (color, shape or a picture), an optional name and task, four suggestions. The rest has defaults: the Host's model, no skills, every offered tool except `bash` and `external_write`. It is the first page of an account without a Bot. |
| List | One card for each Bot with its state |
| Chat | History, sending, the live reply, joining a reply again, three starters in an empty chat, blocked and paused Bots, retry of a stopped queue |
| Settings | Face, name, instructions, model, skills, tools, MCP tools, deletion. Only a stopped Bot can be saved, and never over a change made elsewhere. |
| Items | Load, create, move, ask, close. Nothing loads without a click, because loading wakes the Bot. |

Not in the extension: the handoff of a passage from a classic chat.

## How it works

```
browser page --> Next.js proxy or nginx --> Gateway, /api/extensions/bots/<operation> --> desk.py --> host.py
```

- `router.py` forwards a fixed list of operations: `bots`, `history`, `send`, `stream`, `options`, `create`, `update`, `delete`, `retry`, `items` and `item`. The page uses all of them. The route builds the request for the desk from nothing: the account from `resolve_principal`, the browser's `Origin`, the two session cookies, the CSRF header, and a JSON body with exactly the known fields and types. A body has at most 8 KiB, or 32 KiB for `create` and `update` because of the picture.
- `create` needs an `id`, a UUID. After an unknown end the page repeats the same request with the same `id`, also after the form was left and opened again, so it never makes a second Bot. A reload of the browser forgets it. See [the desk](../README.md#native-deerflow-workspace).
- The desk decides about access, as before. It asks the Gateway about the session on every request and every 30 seconds of an open stream.
- `static/` has 12 plain modules without a build step or a framework; `page.mjs` is the entry. All state is inside `mount`, because the browser imports the module once per document and keeps it after a sign-out.

| Answer of the route | Meaning | What the page does |
| --- | --- | --- |
| 409 without a `code` | The Gateway: another account is signed in | Forgets everything and says so |
| 403 without a `code` | The Gateway: no CSRF cookie, so the user signed out | The same |
| 401 | The Gateway: the session ended | DeerFlow itself opens `/login` |
| 403 `session` | The desk did not accept the session. It is not passed on as 401, which would send a signed-in user to `/login`. | Forgets everything and says so |
| 403 `no_access` | The desk refused | Forgets everything and says so |
| 409 `conflict`, 400 `invalid` | The desk or the route: unknown Bot, the turn is over, or a message or change that is not accepted | Asks for the history again. After sending, says that the message was not accepted |
| 422 `limit` | Only for `create`: the account has 20 Bots, and nothing was stored | Keeps the entries and asks the user to delete a Bot first |
| 503 `unavailable` | No usable answer of the desk | Keeps the page and says so. It repeats reads and joins by itself, and never a message or a change. For `update`, `delete` and `retry` this code means that nothing was done, and the page offers the same action again |
| 412 `stale` | The settings or the Bot changed since the page read them | Settings: keeps the draft, blocks saving, and offers to load the current settings. Items: closes them |
| 504 `no_answer` | Only for `create`, `update`, `delete`, `retry`, `items` and `item`: the desk got the request, and no answer came back. The change may be stored. | Says that the end is unknown. `create` and `item` are repeated with the same body, and only by a click. `update` and `delete` read the list again. `retry` is not offered again before the Host gives a new token |

**Items.** A refusal of `items` or `item` by the desk also has `outcome`: `unchanged` or `unknown`. It has `error` with the reason from the [Item API](../README.md#item-api-of-the-desk), if the desk gave a known one. If the Bot refused the change, `message` says why: 409, 422, or 404 with the code `refused`. Nothing else from the answer of the desk is passed on.

**Waiting times.** The route waits 6 seconds for the list and the history, 15 for `send`, `stream`, `delete` and `retry`, 25 for `options`, `create` and `update`, and 55 for Items, which can wait behind a running turn. The page's own limit for Items is 60 seconds. The Next.js proxy ends a silent request after 30 seconds, so behind it a slow Item request ends with a 500 of the proxy, and its outcome is unknown. If the browser leaves early, the route ends its request to the desk, except for `stream`. This was tested with the fake desk only.

## Run

**DeerFlow version.** The page needs `requestBackend`, which came after the 2.2.0 release. DeerFlow 2.2.0 has `deerflow-extension-api` 0.2.9, so the package asks for 0.2.10 and that Gateway refuses it. Tested is `main` at `0995c4653` (0.2.16) only.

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

macOS arm64, Chromium, one Gateway worker. Evidence: [hop.json](evidence/hop.json) (17 checks), [browser_next.json](evidence/browser_next.json) and [browser_nginx.json](evidence/browser_nginx.json) (58 checks each), all from `437cc50`. All passed, each in one run.

| Question | Next.js proxy | nginx |
| --- | --- | --- |
| Six pieces sent every 0.5 s: latest arrival after sending | 9 ms | 2 ms |
| First byte while the reply is held | 13 ms | 9 ms |
| The same stream without `no-transform` | held back 3.0 s, gzip | not held back |
| A stream with no byte for 35 s | cut after 30.0 s | survives |
| A stream with a heartbeat every 17.5 s | survives | survives |
| Desk connections right after each of 20 aborted streams, and at the end | at most 1, then 0 | at most 1, then 0 |
| `/api/v1/auth/me` idle, median / max | 14 / 21 ms | 5 / 12 ms |
| beside 10 held streams | 5 / 23 ms | 5 / 6 ms |
| beside 10 requests to a desk that hangs | 5 / 22 ms | 6 / 9 ms |
| Control: a route that blocks for 2 s | max 1802 ms | max 1818 ms |

- **Streams can end without an `end` event.** `host.py` leaves its loop once the turn is over, so it can drop the last frame. The page then reads the reply from the history. The evidence shows this as `reached_the_end: false` beside a normal duration.
- **Heartbeats matter.** The Next.js proxy ends a connection after 30 seconds without a byte. The real unit sends a heartbeat about every 15 seconds, and the desk passes it on. The held streams of the browser drill lasted 38 seconds through both.
- **Aborted before an answer.** If the browser leaves a join while the desk hangs, the connection to the desk stays until the route's own limit of 15 seconds: 5 connections, closed 14.4 seconds after the measurement began. The route ends its other requests at once; that was tested in `tests/test_extension.py`, not in this drill.

| Scenario with real accounts | Next.js proxy | nginx |
| --- | --- | --- |
| Leave the page, come back, reload: messages sent / times the same Run was joined | 1 / 3 | 1 / 3 |
| A signs out and B signs in, same tab: text of A on the page, in the query cache, in storage, in the JavaScript heap | none | none |
| Another tab signs in as B: change to clean / refusal to clean | 0.5 s / 2 ms | 0.2 s / 4 ms |
| The same while the desk hangs, at the worst moment | 8.8 s | 8.8 s |
| Another tab signs out: change to clean | 0.1 s | 0.1 s |
| Desk hangs: time to the notice | 7.9 s | 6.9 s |
| Open stream of a revoked session (new password): ends after | 30.0 s | 30.0 s |
| Open stream of a disabled account: ends after it was opened | 1.1 s | 19.2 s |

- **Set up through the page.** A and B each create a Bot with a picture and delete it, create a second one, change its settings and use its Items. The answers of one creation and of one new Item are lost on purpose: the retry made one Bot and one Item. A change made elsewhere is not saved over. Afterwards the ledger has exactly the two Bots that were kept, with the saved settings and Items, and the units of the deleted Bots are gone.
- **Drafts, settings and Items.** The account changes above also happen on a chat with open Items and an unsent title, on the settings with a draft, and beside a draft for a new Bot. None of it stays on the page, in the cache or in storage. The memory of the page was searched for text of A after the sign-out, and for the drafts of the settings and of the new Bot after a change in another tab: nothing. They do not return when A is back.
- **Storage.** Each message has one reply. Each ran once, except the turn that the suspension interrupted on purpose. The Classic Gateway stored no Run.
- **Every frame.** The table's "none" comes from checks at fixed moments. In addition, the drill records each change of the visible text, once per animation frame and also inside the shadow root. No frame showed A from 250 ms after its sign-out until it signed in again, or in its old tab from 1 second after the first refusal until it was back. That old tab never showed B. It was not hidden and shown again, which would let the host mount the page for B.
- **A hanging desk leaves little margin.** The 8.8 seconds are the 6-second limit of the route plus the 3-second pause of the list. The limit in OWNER_BROWSER.md is 10 seconds.
- **Unknown outcome.** A message sent while the desk hung kept its text in the field, also after the chat was closed and opened again. Sending it again stored it once. A reload forgets the text and its ID, so the same words then count as a new message.
- **Replies and files.** A opens the report that a reply names, sees its table, and downloads the exact bytes. An image tag with a script in it stays text. The drill puts the report on the volume of the Bot, because the offline model writes to one fixed path only.
- **B and the Bot of A.** B used the real IDs of A with its own session during a live turn, for the history, sending, joining, files, Items, settings, deletion and retry. The desk answered 409. One pair, B's own Bot with the route of A, gets 200 with an empty list from the desk.
- **Disabled or removed plugin.** The entry is gone, the address shows DeerFlow's "Extension page unavailable", and the route answers 404. This needs a restart of the Gateway. A tab that is already open was not tested.

### Open streams and sessions

- `resolve_principal` does not check anything again. It reads the user that the middleware stored at the start of the request (`backend/app/gateway/app.py:1296`). With a fake desk that never checks, a stream of a revoked session stayed open for 35 seconds. So the check of the desk is needed.
- **The desk's check works through the extension route.** The revoked session lost its stream after 30.0 seconds. The Bot's own token was still valid, so this was the desk and not the host. A renewed session kept its stream of the same turn.
- The disabled account lost its stream 1 to 24 seconds after it was opened, depending on when the next check of the host fell due. That is before the desk's check at 30 seconds. The host reported the Bot as held afterwards. So `host.py`, which checks the owner on its own schedule, was probably first. The desk's check is therefore proven for the revoked session, not separately for a disabled account.
- **A sign-out does not end a stream that is already open elsewhere.** DeerFlow's sign-out deletes the cookies and does not revoke the session (`backend/app/gateway/routers/auth.py:517`). The desk asks with the old cookie and gets a yes. The stream ran on until its turn ended. The page itself ends its streams at once, so only another client that copied the session is affected. This is not special to an extension.

## Gate 1: classic chats and quick switching

Gate 1 of the RFC asks that classic chats behave the same with Bots off and on, and that quick switching gives no call and no cache write in the wrong scope. [BROWSER.md](../BROWSER.md) proves this for the older version inside DeerFlow's core. `gate1.py` tests it for this extension.

```sh
../.venv/bin/python -I gate1.py --repeat 3 --source /path/to/deer-flow      # after `drill.py prepare`; no Docker
../.venv/bin/python -I gate1.py --name-aborts --source /path/to/deer-flow   # diagnosis, see "Late classic replies"
```

**What it does.** Two variants use the same frontend build, each with new data and one new user. Only `plugins:` in the Gateway's `config.yaml` differs: the entry is removed, or it is there.

1. **Classic, both variants:** create, a stream that is held open, a message queued during the Run, a reload in the middle and joining again, `wait`, and `resume` with and without a paused Run. `wait` and `resume` are HTTP calls from the page. Status, response fields and outcome must be equal.
2. **Switching, plugin on:** one held Run each in Classic, Alder and Birch. Then six rounds Classic → Alder → Birch → Classic by clicks in one document. The drill waits for the next thing to click, never for content. Then Back and Forward, also out of an open Bot. The Runs end while another view is open.
3. **Control for step 2, both variants:** the same switching between Classic and two other pages of DeerFlow.
4. **Negative control:** 35 faults in the live page, at least one for each of the 17 rules, each in its own recording. The faults and the real scenario go through the same function, with the same exemption. Then the Gateway serves two broken copies of the page: one keeps asking after it was left, one asks with the Bot that was opened first.

**How the view is known.** The page has one address for the list and for all Bots. So the view of each call is read from the shadow root at the moment of the call: the name in the heading, or the list. After each click on a Bot, the drill checks that this is the Bot it clicked.

**What fails a run:**

- Calls:
  - a classic Thread, Run or text in a Bot call, or a Bot ID, route, Run or text in any other `/api` call. The address, the body, the headers and the cookies are searched. `Referer` is left out: the browser fills it with the address of the page;
  - a Bot call for another Bot than the one on screen, or from any page that is not the Bots page;
  - any classic call from the list of Bots or from an open Bot, except for the calls in the next paragraph;
  - an `/api` request that did not come from `fetch`, for example `sendBeacon` or `XMLHttpRequest`, or that has no matching call of the page. Only the module files of a plugin may do that;
  - a Bot stream that is still open 0.5 seconds after the change to Classic.
- Data in the wrong place:
  - a Bot ID, route or text in DeerFlow's query cache or mutation cache, in `localStorage`, in `sessionStorage` or in a cookie, or classic data in a cookie;
  - text of another scope on screen. The main area of a classic chat and of every other page of DeerFlow may show classic text, an open Bot only its own text, and the list of Bots only their names. Outside the main area, only classic text may appear in any view, because the sidebar lists the chats. The title follows the main area, but on the list of Bots it may show no text of a scope at all.
- A classic chat that differs with the plugin:
  - another status, field or outcome in a classic step;
  - a request that is missing, is new, or comes another number of times when a finished chat is loaded. New are allowed only each module of the page once, and at most two requests for the address of the Bots page;
  - a median wait for the reply after a visit that is more than 0.5 seconds longer. A reply that is late counts as 10 seconds;
  - an uncaught page error that did not come without the plugin.
- A scenario that did not happen, checked in both variants: each classic step with its known outcome, 7 visits for each way with the reply shown after each, six whole rounds in the right order, 14 presses of Back and Forward, and three measured loads. With the plugin also: the three Runs held through the switching, one document, one query client, and two joins of each Bot.
- A reply that is missing, shown twice or stored twice, or stored data that differs from what was sent.
- A fault or a broken copy that is not reported.

**Which classic calls a Bot view may make.** There are four, each by method and exact path. They are counted beside the 0, in two groups. Every other classic call fails the run, also one that names no chat.

- `exempt_classic_reads`: late reads of the own chat, `POST /api/langgraph/threads/<own chat>/history` and `POST /api/langgraph/threads/search`. DeerFlow starts them without an abort signal, so they can leave its queue after the chat was left ([below](#late-classic-replies)). A search that names another chat fails.
- `frame_reads`: reads that DeerFlow's own frame makes on every page, `POST /api/threads/search` (the sidebar's list of chats) and `GET /api/thread-activity` (its feed). They pass only if the address, the body and the headers have no ID of a chat and no mark of a Bot. The list may have no query. The feed may have only `limit` and a `cursor` of its known form. That cursor contains the ID of a Run, not of a chat.

This is a decision for this drill: a read that the frame makes by itself, and that names no chat and carries nothing of a Bot, does not cross a scope.

The report names the header, cookie or storage key of a finding and never its value.

### Gate 1 results

**Three runs in a row passed** on 2026-12-29 with commit `437cc50`: [gate1.json](evidence/gate1.json). Numbers with slashes are the three runs.

All other full runs with the new page, also the failed ones:

- Two trial runs failed because of the drill itself. In the first, a new fault was placed before the click that its view needs. In the second, a fault put the ID of a Bot into a classic address, and the later check of the Gateway's log rightly found it. Both faults were corrected; no rule was loosened.
- Five series of three runs passed, with commits `b644738`, `1f7f559`, `580cd4b`, `0677617` and `831ce1e`. The Host and the page changed after them, so they are not the evidence.

| Question | Result |
| --- | --- |
| Calls in the wrong scope | 0 / 0 / 0, of 109 / 111 / 111 Bot calls |
| Late classic reads from a Bot view, not in that 0 | 1 / 0 / 1: 2 × history |
| Reads of DeerFlow's frame from a Bot view, not in that 0 | 0 / 0 / 0 |
| Bot data in the client cache | 0, of 1087 / 1074 / 1068 recorded query writes. DeerFlow made no mutation |
| Bot data in storage or cookies, or text in the wrong view | 0 |
| Six rapid rounds, 18 switches | 1.3 / 1.3 / 1.3 s in all, median 33 / 32 / 33 ms |
| Joins of the held Run while switching: Alder, Birch | 6, 7 / 7, 7 / 7, 7 |
| **Joins of the held classic Run while switching** | **3 / 1 / 1** |
| Bot streams still open in Classic | 0; control in the chat of a Bot: 1 |
| Each of the three replies: shown in its view / stored | once / once |
| Differences in the classic steps, plugin off and on | none |
| Requests for one load of a classic chat, plugin off / on | 109 / 125, the same in each of nine loads |
| Median wait for the classic reply, off | 161 / 116 / 114 ms |
| on | 116 / 118 / 160 ms |
| on, after a Bot | 214 / 214 / 133 ms |
| Classic reply late after 1 visit, off / on / on and after a Bot | 0 of 3 / 0 of 3 / 0 of 3 |
| after 3 visits | 0 of 15 / 0 of 15 / 0 of 15 |
| after rapid switching | 3 of 3 / 3 of 3 / 3 of 3 |
| Page errors | none |
| Faults found | 35 of 35 in each run, for all 17 rules |
| Broken copies found | both in each run, by the expected rule |

- **The held classic Run is hardly joined while switching.** The switches are so fast that DeerFlow often leaves the chat before it joins. So this run shows that the classic Run survives and that its reply is there afterwards, after a reload. It does not show repeated joining of a classic Run under rapid switching. The drill does not require a join.
- **The waits come in two groups,** near 110 and near 210 ms, in both variants. The medians move between runs by more than the plugin changes them.
- **What the plugin adds to a classic page:** 16 requests for each load. Fourteen are the modules of the page: 50.5 KB on the wire the first time, then from the browser cache. DeerFlow imports them on every page, not only on the Bots page. Two are Next.js requests for the address of the Bots page, because the sidebar has a link to it. A classic page sends no request to `/api/extensions/bots/`.
- **A gap that was closed.** The observer kept each text only once for each view and place. A leftover text that had been seen before, and appeared again, was not recorded. A check of the older drill showed it: one of its 29 faults was missed because the same text had been put there before. Now each change is recorded, also back to an earlier text, and one fault plants the same text twice.

### Late classic replies

This comes from DeerFlow and happens **without the plugin** too. After quick switching, a finished classic reply can stay away for a long time. In one measurement it took 57 seconds with the plugin removed. The drill waits 10 seconds, then reloads once, and the reply must be there.

- **Cause.** When a chat is left, DeerFlow aborts its reads. The LangGraph SDK 1.6.0 stops only for errors whose text starts with `AbortError` (`dist/utils/async_caller.js:84`), and the browser's text is another one. So it repeats each aborted read up to four times with growing pauses, and each one keeps one of four places in the queue (`dist/client.js:92-93`). DeerFlow creates its clients without a correction for this (`frontend/src/core/api/api-client.ts:512` and `:523`).
- **Check of the cause.** With `--name-aborts`, the drill gives these errors the expected text inside the browser. DeerFlow's files stay as they are. Then no reply was late, with the plugin off (0 of 7), on (0 of 7) and on after a Bot (0 of 7), and the held classic Run was joined 5 times while switching instead of at most once: [gate1_named_aborts.json](evidence/gate1_named_aborts.json), one run.
- **A related effect.** Two reads have no abort signal: the history (`frontend/src/core/threads/hooks.ts:2326`) and the search for the side chat of a chat (`frontend/src/core/sidecar/api.ts:82`, from `frontend/src/components/workspace/sidecar/context.tsx:142`). One can leave the queue after the chat was left, also on the Bots page. It goes to the classic API, for its own chat, and carries nothing of a Bot. These are the `exempt_classic_reads`. They happen without `--name-aborts` too: the three runs above had 2 on the Bots page. `late_classic_calls` counts them on all pages, also without the plugin. The run with `--name-aborts` had 6 on the Bots page, 3 on other pages, and 8 without the plugin. That run is older than the present rules. The older drill in BROWSER.md does fail on such reads.
- Commit `903680a1e` on a feature branch of DeerFlow changes both. It is not in the tested `0995c4653`.

### Limits of this drill

- **Not decided: whether replies are late more often with the plugin after rapid switching.** There the reply is late every time in all variants, so no number of runs can show a difference. For one visit, three runs are too few as well. `lateness_not_decided` in the evidence names these cases. Only the case of three visits can fail for lateness, with a test over all runs. The median wait covers one and three visits together, and it leaves out the visit after rapid switching.
- The comparison of times has a limit of 0.5 seconds. A smaller delay is recorded and does not fail.
- DeerFlow sometimes reports an uncaught `Unable to connect to LangGraph server` when a request is cancelled ([BROWSER.md](../BROWSER.md#findings-outside-this-repository)). If this happens only in the variant with the plugin, the run fails, although the plugin may not be the cause.
- Storage is compared once per frame. A value that is written by assignment and removed within the same frame is not seen; `setItem` and `document.cookie` are always seen. IndexedDB, the Cache API and a second query client are not watched.
- Automatic titles are switched off in the drill, so the sidebar and the title call the chat "Untitled". A leftover title of a real chat would not be noticed.
- Requests outside `/api` are not judged. Next.js asks for the page of the classic chat (`/workspace/chats/<id>?_rsc=…`) while a Bot is on screen, because the sidebar links to the chat. A trial run had 26 of them: 17 from Alder, 8 from Birch, 1 from the list. This number is not in the evidence.
- A load or reload of the Bots page with the plugin on is not part of the scenario. It would probably fail: with the plugin off, DeerFlow's frame then also asked for `/api/plugins`, `/api/features`, `/api/v1/auth/preferences` and `/api/channels/providers`, and these are not on the list above.
- Only the list and the chats are switched. The create page, the settings and the Items are not part of Gate 1. The drill with real accounts covers them.
- The number of requests for one page load must be equal in all loads. It was in every run so far, but a request that moves out of the three seconds of a load would fail the run by chance.
- [gate1_named_aborts.json](evidence/gate1_named_aborts.json) is from the older page and the older rules. That diagnosis was not repeated.
- One tab, one user, Chromium, the Next.js proxy and one Gateway worker. Several browser tabs were not tested.
- Back and Forward move between Classic and the list, because an open Bot has no address of its own.
- "Client cache" means DeerFlow's query client. The LangGraph SDK keeps a private map of clients that a page cannot read. It is covered only through its requests.
- DeerFlow's `requestBackend` already refuses calls of a page that was left. So the first broken copy had to use its own `fetch`.

## Limits compared with the core draft

Confirmed in DeerFlow `0995c4653`:

- **Frame and title.** The host draws a breadcrumb, a fixed title and a padded column of at most `max-w-6xl` inside its own scroll area (`frontend/src/components/workspace/plugin-page.tsx:37-43`). The page cannot name the open Bot there. The surface gets no height, so the text field follows the messages instead of staying at the bottom of a short chat.
- **No address for one Bot.** A surface has one address (`frontend/src/core/extensions/pages.ts:5`), and `SurfaceContext` has no address parameters (`frontend/src/core/extensions/contracts.ts:16`). After a reload the user clicks the Bot again. The page could keep the Bot in the hash of the address by itself; this was not tried.
- **Own components.** The page is in a shadow root (`frontend/src/core/extensions/surfaces.ts:14`). It inherits the CSS variables, so colors fit, but it cannot use DeerFlow's components, Markdown view or translations. The page has a small Markdown view of its own.
- **Sidebar.** The entry is in the group "Extensions" below the navigation (`frontend/src/components/workspace/plugin-navigation.tsx:28`), not beside Chats.
- **No handover of a selected passage.** The only slot is `page` (`contracts.ts:11`). An action in a chat gets the thread and its messages (`contracts.ts:58`), not a selection, and it cannot open the page.
- **A late notice of an account change.** The host reads the user again when a tab becomes visible, at most once a minute (`frontend/src/core/auth/AuthProvider.tsx:215-243`), and then mounts the page for the new user. Until then the page has to ask. This trial asks every 2 to 3 seconds, and every half second for at most 10 seconds after a message was accepted, while its Run has not started.
- **Shortcuts.** DeerFlow ignores most of its shortcuts while the user types in a text field. It cannot see a field in a shadow root (`frontend/src/hooks/use-global-shortcuts.ts:38-46`), so Ctrl+Shift+N in the middle of a message would open a new chat. The page keeps these keys to itself. Each new field needs the same.
- **Size of the files.** At most 4 MiB for each file, 16 MiB and 256 files for a package, and only listed file types (`backend/packages/harness/deerflow/extensions/browser_assets.py:15-36`).
- **Plain HTTP only.** The host refuses WebSocket routes (`backend/packages/harness/deerflow/extensions/gateway.py:283`). Streams are enough here.

Limits of the page itself:

- **Language change.** The host mounts the surface again when the language changes (`frontend/src/components/workspace/plugin-surfaces.tsx`, the effect of `Surface`). The open Bot and every draft are lost.
- **Drafts.** Unsent messages, the form for a new Bot, unsaved settings and an Item change without a sure result stay while the page is open. Unsaved settings keep the version that they were opened with, so they cannot replace newer ones. A reload, or a change of the account, forgets all of them.
- **Markdown.** `static/markdown.mjs` covers what models usually write: headings, lists, quotes, tables, code, emphasis and links. It is not all of CommonMark, and it has no formulas and no colors in code. HTML stays text. A picture from another server is shown as a link, so that reading a reply tells no server about it.
- **Files.** The page lists and opens what the Bot wrote below `outputs` and `workspace` in the owner's own conversation: the 200 newest files among at most 5,000 entries and 8 levels of folders, and no names that start with a dot. A file of more than 5 MB is listed but cannot be opened or downloaded. Text, Markdown, PNG, JPEG, GIF and WebP have a preview. Any other file can only be downloaded, and nothing opens as a page of DeerFlow. `host.py` reads the files from its disk without waking the Bot. It does not follow links. With the Kubernetes backend, the files are not on that disk, and the page says so.
- **Long chats.** The page shows the latest 50 turns. An older one disappears as soon as a new one arrives.
- **Name in the frame.** The title of DeerFlow stays above every page, so a chat starts lower than in the core draft.

What would need a core change: a supported address parameter for a surface, a full-height surface that sets its own title, a selection in the context of a chat action, and a place beside Chats. Nothing in the data path needs one.

## Also seen

- After a suspension, DeerFlow's login page failed with React error 130 in both runs. It is recorded as `page_errors` in the evidence. A likely cause is `frontend/src/app/(auth)/layout.tsx:47`, which renders the provider of a client context in a server layout: [OWNER_BROWSER.md](../OWNER_BROWSER.md#signed-in-browser-result) describes that error for another commit. This trial did not test the cause.
- `httpx` writes one INFO line for each forwarded request to the Gateway log. The page asks often, so the log grows.
- After another tab changes the account, DeerFlow's own query cache in the old tab keeps the account ID of A, but no Bot data.

## Not tested

HTTPS, a second Gateway worker, Safari and Firefox, a desk on another machine, a real catalog of models, skills and MCP tools, replies longer than about 1,500 characters, a screen reader, and an installation with `make extension-install`. `scripts/check_extension.py` of DeerFlow passed for the package.

One manual run on 2026-12-29 used a real model (DeepSeek V4.1 Flash) through the page, `host.py` and the `process` backend, in Chromium. It is not part of the evidence files. The Bot remembered facts, wrote and read a file, and still knew both after it slept and woke. A second Bot of the same account knew neither. Replies of about 1,500 characters streamed, and one continued after a reload in the middle. A second run showed a reply with a table, and opened and downloaded an article that the Bot had written, while the Bot slept.

## License

MIT, see [LICENSE](LICENSE). It covers this directory.
