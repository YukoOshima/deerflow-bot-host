# Native browser drill for Gate 1

RFC #9332, Key Verification Gate 1: Classic behaves the same with Bots off and on across `create/stream/wait/resume/inputs`, and rapid `Classic → Bot A → Bot B → Classic` switching gives no call to the wrong scope and no client cache write across scopes.

This drill uses the native DeerFlow frontend in a real Chromium, a real Classic Gateway process, and the real `host.py` and `desk.py` processes with one native Gateway per Bot. Only the model provider is a fixture. No request is intercepted or answered by the test.

## Run

```sh
.venv/bin/python -u native_browser.py prepare --source /path/to/deer-flow   # snapshots and three builds, a few minutes
.venv/bin/python -u native_browser.py run                                   # three variants side by side, under two minutes
node --test native_browser_audit.test.mjs                                   # the detector rules alone
```

`prepare` needs `setup.sh` to have run, the frontend packages installed in the source checkout, and Playwright's Chromium. It reads both repositories with `git archive` at a fixed commit, so uncommitted edits are not tested. `--revision` selects the frontend and Classic commit. Delete `/tmp/native-browser` (or the `--work` directory) before another `prepare`.

Data goes to a new `/tmp/nb-*` directory per variant, with new accounts, databases and loopback ports. The checkout's `.next`, `config.yaml` and user data are not used. The ports are chosen by `prepare` and compiled into the build. A run fails if another process took one.

## Variants

| Variant | Build | Expected |
| --- | --- | --- |
| `disabled` | without `NEXT_PUBLIC_BOT_DESK_PORT` | Classic passes, no Bots entry, no Bot Host request |
| `enabled` | with it | Classic passes with the same contract, no violation |
| `crossed` | the Bot history cache key loses its Bot and route | the audit must report a crossing |

## Scenario

1. **Classic, all variants.** Through the UI: create a Thread, stream a reply that is held open, queue a second message (`/inputs`), reload in the middle of the stream and rejoin it. From the page with `fetch`, because the UI has no caller: `/runs/wait`, and `command.resume` with and without a paused Run.
2. **Switching without Bots, `disabled` and `enabled`.** The same click pattern as step 4 between Classic and other workspace pages, with one held Run. This is the control for step 4.
3. **Bots.** Create Alder and Birch in the native form and get one reply from each. In `enabled`, also let a Classic Run finish while a Bot is open.
4. **Rapid switching.** Hold one Run open in Classic, Alder and Birch together. Click through Classic → Alder → Birch → Classic for six rounds with no wait for content, then use Back and Forward six times each. Finish the three Runs while another view is open, and check each reply in its own view. All switches are in-app, and the drill checks that the page kept one QueryClient.
5. **Negative control, `enabled` only.** After the audited recording is closed, inject five crossings in the live page. The audit must report all five.

## What is checked

- **Requests:** destination, Bot id, route, Run id and message text of each call, the view that issued it, and no cookie or CSRF header to Bot Host. Playwright's network list and an in-page `fetch` observer are compared. The observer also counts calls that were aborted before they were sent. One call is exempt: the sidebar's `GET /api/thread-activity`, an account-wide feed that runs on every page and whose cursor can contain a Classic Thread id. `classic_calls_after_leaving` lists every other call that names a Classic Thread, Run or message from another view.
- **Client cache:** every write of the live QueryClient, found through the React tree. Data must belong to the scope in its key, and one key must not hold data of two scopes.
- **Storage and screen:** `localStorage` and `sessionStorage` writes, and the text of the main area on each frame.
- **Server side, after shutdown:** the Runs in each Gateway's own database, the queue in `control.db`, and the access logs. Each Bot has exactly its own messages, one Run per message, and the Classic Gateway served no Bot path except the negative control's probe.

A run also fails when the observer missed a request, or when the scenario did not happen: fewer than four Bot streams, a replaced QueryClient, or a Run that was not held through the switching.

Results are in `evidence/native_browser.json`.

## Findings outside this repository

All of them also occur with Bots disabled, so the Bots entry does not cause them. The causes are not established. The drill records them and does not fail on them.

- **Classic can stay on "Working…" after its Run has finished.** Start a Classic Run, leave and reopen the chat eight times, and let the Run finish while the chat is closed. On return the reply does not appear for at least 10 seconds, although the Gateway stored it. A reload shows it. One or two visits do not cause it. The result is the same for visits to the Chats page and to a Bot (`return_without_bots`, `return_via_bot`), and the drill fails if a Bot is worse.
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
- **Open decision: late Classic calls.** Rarely, Classic sends one more call for its own Thread, to its own Gateway, some milliseconds after the click that leaves it. No Bot data is involved. The drill still fails with `classic-thread-call-from-bot-view`, because Gate 1 does not say if this counts as a cross-scope call. Seen so far: a side-panel lookup 16 ms after a switch to a Bot, and a history call 22 ms after a switch to the Chats page. `classic_calls_after_leaving` lists them for all variants.
