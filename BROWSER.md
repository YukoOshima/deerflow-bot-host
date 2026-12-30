# Native browser drill for Gate 1

RFC #9332, Key Verification Gate 1: Classic behaves the same with Bots off and on across `create/stream/wait/resume/inputs`, and rapid `Classic → Bot A → Bot B → Classic` switching gives no call to the wrong scope and no client cache write across scopes.

This drill uses the native DeerFlow frontend in a real Chromium, a real Classic Gateway process, and the real `host.py` and `desk.py` processes with one native Gateway per Bot. Only the model provider is a fixture. No request is intercepted or answered by the test.

For the Bots page as a DeerFlow extension, the same gate has its own drill: [extension_drill/README.md](https://github.com/YukoOshima/deerflow-bot-host/blob/main/extension_drill/README.md#gate-1-classic-chats-and-quick-switching).

The `enabled` variant also drives the native Items panel. Account changes need signed-in users, so [OWNER_BROWSER.md](OWNER_BROWSER.md) covers Items there.

## Run

```sh
.venv/bin/python -u -m drills.native_browser prepare --source /path/to/deer-flow   # snapshots and three builds, a few minutes
.venv/bin/python -u -m drills.native_browser run                                   # three variants side by side, under three minutes
node --test drills/native_browser_audit.test.mjs                                   # the detector rules alone
```

`prepare` needs `setup.sh` to have run, the frontend packages installed in the source checkout, and Playwright's Chromium. It reads both repositories with `git archive` at a fixed commit, so uncommitted edits are not tested. `--revision` selects the frontend and Classic commit. `enabled` needs one with the Items panel, `aa03b842e` or later. Delete `/tmp/native-browser` (or the `--work` directory) before another `prepare`.

Data goes to a new `/tmp/nb-*` directory per variant, with new accounts, databases and loopback ports. The checkout's `.next`, `config.yaml` and user data are not used. The ports are chosen by `prepare` and compiled into the build. A run fails if another process took one.

## Variants

| Variant | Build | Expected |
| --- | --- | --- |
| `disabled` | without `NEXT_PUBLIC_BOT_DESK_PORT` | Classic passes, no Bots entry, no Bot Host request |
| `enabled` | with it | Classic passes with the same contract, no violation |
| `crossed` | the Bot history cache key loses its Bot and route | the audit must report a crossing |

## Scenario

1. **Classic, all variants.** Through the UI: create a Thread, stream a reply that is held open, queue a second message (`/inputs`), reload in the middle of the stream and rejoin it. From the page with `fetch`, because the UI has no caller: `/runs/wait`, and `command.resume` with and without a paused Run.
2. **Switching without Bots, `disabled` and `enabled`.** The same click pattern as step 5 between Classic and other workspace pages, with one held Run. This is the control for step 5.
3. **Bots.** Create Alder and Birch in the native form and get one reply from each. In `enabled`, also let a Classic Run finish while a Bot is open.
4. **Items, `enabled` only.** Everything is a click in the native panel, except the one operator command below.
   - **Opening wakes nothing.** Before its first message, each Bot is `stopped` and has no unit log. The drill opens the panel and waits for three polls of the page. There must be no Item request, and the Bot must still be stopped. Then it clicks "Wake Bot and load Items", which starts the unit.
   - **Changes persist.** It creates Items, moves one to "Needs you" with a question, reloads the page and loads them again.
   - **A stale revision is refused.** The operator command `item … move` changes an Item behind the page. The next click still sends the old revision and gets 409. The page says that nothing was saved, and shows the new state after its documented reload. A new click then moves the Item.
   - **Switching Bots.** While a turn of Alder is held, a reload of its Items waits behind it. The drill opens Birch, and only then lets the turn end. Birch must show nothing of Alder, before and after its own load. On return, the panel of Alder is closed and empty until a click loads it.
   - The Classic parts of the steps below run after this, with both Bots awake.
5. **Rapid switching.** Hold one Run open in Classic, Alder and Birch together. Click through Classic → Alder → Birch → Classic for six rounds with no wait for content, then use Back and Forward six times each. Finish the three Runs while another view is open, and check each reply in its own view. All switches are in-app, and the drill checks that the page kept one QueryClient.
6. **Negative control, `enabled` only.** After the audited recording is closed, inject six faults in the live page, one of them an Item request without a click. The audit must report all six.

## What is checked

- **Requests:** destination, Bot id, route, Run id and message text of each call, the view that issued it, and no cookie or CSRF header to Bot Host. Playwright's network list and an in-page `fetch` observer are compared. The observer also counts calls that were aborted before they were sent. One call is exempt: the sidebar's `GET /api/thread-activity`, an account-wide feed that runs on every page and whose cursor can contain a Classic Thread id. `classic_calls_after_leaving` lists every other call that names a Classic Thread, Run or message from another view.
- **Item requests:** their order must equal the clicks of the drill, plus the one reload after the refusal. Any other Item request is a violation, because it can wake a Bot.
- **Client cache:** the writes of the live QueryClient, found through the React tree. An identical write is recorded once per document and view. Data must belong to the scope in its key, and one key must not hold data of two scopes. The key of a Bot history must be exactly the address of the desk and the registered id and route of one Bot. Apart from the list of Bots, no other key may name a Bot.
- **Storage and screen:** `localStorage` and `sessionStorage` writes, and the text of the main area on each frame, where a repeated text is recorded once per document and view.
- **Server side, after shutdown:** the Runs in each Gateway's own database, the queue in `control.db`, and the access logs. Each Bot has exactly its own messages, one Run per message, and exactly the Items that its page showed last, with their revisions. The Classic Gateway served no Bot path except the negative control's probe.

A run also fails when the network list has a request that the observer missed, or when the scenario did not happen: fewer than four Bot streams, a replaced QueryClient, or a Run that was not held through the switching.

This covers the requests to the Classic API and to the desk. They are taken from the network list in order of time. Each is paired with the closest call of the page that is still free and has the same method, address and body, at most 250 ms away. That is less than the fastest poll of the page. `observed_but_not_in_network` lists calls without a request. They fail the drill, except for calls aborted before sending and one more case. While the drill opens a page, the old document can still issue a call that the browser drops. Such a call is listed in `lost_with_replaced_document` with its timing, and is tolerated only if it belongs to a document older than the load, was issued during the load and never got an answer. It is still audited for its scope. `largest_pairing_gap` is the longest distance in milliseconds between a call and its request.

Each variant also writes `browser-recording.json` to its `/tmp/nb-*` directory. It contains the observed page calls, network requests and storage operations of the audited part, and the distinct cache entries and screen texts per document and view. Network headers retain names only. `node drills/native_browser_replay.mjs <file>…` checks a changed rule against it without a browser.

The verdict `items_and_bot_switching` covers the `enabled` run without the rule on late Classic calls (see Limits). It does not replace `enabled`, which fails on such a call.

## Results

- **Five runs in a row passed every verdict** on 2026-12-28, with DeerFlow `903680a1e` and Bot Host `44fb8ee`. `classic_calls_after_leaving` was empty in every run, so apart from the exempt sidebar feed no Classic call named a Classic Thread after a switch. No data crossed a scope in `disabled` or `enabled`. One call was tolerated as lost, in `disabled` of the fifth run: a read of Classic for its own Run, 13 ms into a page load, from a document that was 105 ms old. It never reached the Gateway: the page made 8 calls to that address, and the network list and the access log both have 7. The largest pairing gap was 53 ms. The rule for the key of the list of Bots became stricter after these runs; a replay of their 15 recordings gave the same result. `evidence/native_browser.json` is the fifth of these runs. The browser files of the drill were newer than `44fb8ee`; the Host, the desk and `unit/` came from that commit. The Gateway in the units is DeerFlow `86e042760`.
- Earlier runs on the same day failed now and then because one call had no request. In a run with extra timing, two such calls came 15 and 11 ms after a page load began and never got an answer. That run did not record which document sent them. The matching rule above was written for them. The runs before it kept too little to show that all their gaps had this cause.
- `evidence/native_browser_items.json` is an older, hand-made excerpt of a run with DeerFlow `aa03b842e` and Bot Host `87fc5e4`. **It is not a pass:** `enabled` failed for two late Classic calls. DeerFlow `903680a1e` aborts these reads when the user leaves the chat.

## Findings outside this repository

All of them also occur with Bots disabled, so the Bots entry does not cause them. The causes are not established. The drill records them and does not fail on them.

- **Classic can still show "Working…" when a finished reply appears.** Start a Classic Run, leave and reopen the chat eight times, and let the Run finish while the chat is closed. On DeerFlow `903680a1e` the reply appears within about 0.2 seconds, but often the label is still there at that moment, with Bots off and on. The drill does not measure how long it stays. In the recorded run on `aa03b842e` the reply was missing for 10 seconds after visits to the Chats page. The drill records both paths (`return_without_bots`, `return_via_bot`). It fails if a reply is missing after visits to a Bot but not after the same visits to the Chats page; it does not compare times or the label.
- **An uncaught `Unable to connect to LangGraph server … Failed to fetch`** appears in some runs when Back and Forward cancel open Classic requests (`page_errors`).
- **A queued Classic message can stay hidden until a reload** when its Run finishes within about 0.2 seconds. The drill holds that Run open until the page follows it.

## Limits

- One tab with in-app switching. Separate browser tabs have separate caches and were not tested.
- `wait` and `command.resume` are HTTP calls from the page, not UI actions. Tool approval was not tested.
- Bots have no UI for `wait`, `resume` or `inputs`. For Bots the drill covers create, send, stream, rejoin after a switch, and history.
- `disabled` and `enabled` are compared by status, response fields and outcome. The number and order of polling calls are not compared. Both builds come from the same commit; a commit without the Bots feature was not compared.
- Local single-user mode only: `DEER_FLOW_AUTH_DISABLED=1`, process backend, loopback. Account changes and signed-in users were not tested.
- The Bot units run the revision in `.runtime/revision`, not the frontend's commit.
- CORS preflight requests are not in Playwright's request list.
- The module-private SDK client map in `api-client.ts` cannot be read from the page. It is covered only through the requests that it sends.
- Items: a wake is tested for a Bot that never ran, not for one that went to sleep again. The operator command stands in for a second page that changes an Item. `disabled` and `crossed` do not use Items.
- **Late Classic calls.** A Classic call for its own Thread that starts from a Bot or from the list of Bots fails the drill with `classic-thread-call-from-bot-view`, although Gate 1 does not say if this counts as a cross-scope call. Such a call from another workspace page does not fail. `classic_calls_after_leaving` lists both kinds for all variants; the five runs above had none. With Back and Forward the browser changes the URL before React removes the chat, so a call in that gap is still possible.
- **What the matching cannot show.** The network list does not say which view sent a request. If the observer missed a request and the browser dropped an identical call within 250 ms, the two would be paired. A tolerated call is only consistent with a dropped one: the drill does not compare it with the access log. For the one call above that was done by hand.
- Cache, storage and screen records are collected before each page load. Writes of the old document after that are lost.
- The negative control checks that six injected faults are found. It does not compare its own calls with its requests, and other violations during it do not fail the run. `crossed` only has to report its cache crossing.
