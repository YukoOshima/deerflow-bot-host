# Reference

Every command and rule of the Bot Host, and how to repeat its tests. To install it, see the [README](README.md) and [DEPLOY.md](DEPLOY.md).

This is an experiment for [DeerFlow #9332](https://github.com/bytedance/deer-flow/issues/9332). The controller, not the Gateway, stays awake. One managed route is the private conversation of the owner with one Bot. Groups and other people get [routes of their own](#owner-and-external-conversations). The fixture replaces the model provider and IM network only: the native Gateway, `lead_agent`, LangGraph execution, tools, checkpoints, run journal, local auth and DeerMem are real. The demos and tests need no model or IM key. **Use synthetic data on a trusted single-user development machine only.**

## Reproduce

Use a POSIX host with Git, `uv`, Python 3.12 (uv can install it), and optionally a local Docker daemon with bind-mount access to this directory. Run from this repository root. The first install needs network access for Python dependencies and image layers. No running DeerFlow stack or frontend is needed.

```sh
export DEERFLOW_SRC=/path/to/read-only/deer-flow-worktree
sh setup.sh docker                    # omit docker for process only
PYTEST_DISABLE_PLUGIN_AUTOLOAD=1 .venv/bin/python -m pytest -q tests/test_control.py tests/test_host.py tests/test_model_proxy.py tests/test_sentinel.py  # offline
.venv/bin/python -u -m drills.demo process   # A, B, C and three D samples
.venv/bin/python -u -m drills.demo docker    # same assertions, Linux container per boot
.venv/bin/python -u -m drills.crash process  # K0–K3: Gateway SIGKILL and ordered replay
.venv/bin/python -u -m drills.crash docker   # kill container PID 1, not the Docker client
.venv/bin/python -u -m drills.probe          # separate negative control for S1/S3
.venv/bin/python -u -m drills.passive        # S3: pending extraction at TERM vs KILL
.venv/bin/python -u -m drills.shutdown process --drain-first  # T1–3, P1–3, CT, CP, P4
.venv/bin/python -u -m drills.shutdown docker --drain-first      # T1, T2, P1, P2, P4
# Without --drain-first, drills/shutdown.py asserts the old order and needs DEERFLOW_REV=41e7a836c…
.venv/bin/ruff check --isolated *.py bot_host deploy drills tests unit
uv pip install --python .venv/bin/python -r requirements-test.txt  # what CI adds for the whole suite, see .github/workflows/ci.yml
sh setup-browser.sh                  # S4 only: Node >=22, pnpm 10.26.2, Chromium
.venv/bin/python -u -m drills.browser        # real Next UI + receipt viewer; regenerates evidence/
docker pull enterprise-public-cn-beijing.cr.volces.com/vefaas-public/all-in-one-sandbox:1.11.0  # S5, 12 GB
CELL_TESTS=1 PYTEST_DISABLE_PLUGIN_AUTOLOAD=1 .venv/bin/python -m pytest -q tests/test_cells.py  # S5
.venv/bin/python -u -m drills.demo cells     # A-D with the S5 backend
.venv/bin/python -u -m drills.model process  # also docker, cells: a real model client, no provider key in the unit
.venv/bin/python -u -m drills.delete process # also docker, cells: delete a running, stopped and orphaned Bot
.venv/bin/python -u -m drills.outbound process  # also docker: external writes, and a host killed during a request
.venv/bin/python -u -m drills.stale             # process only: a Gateway that outlives its host during a write
.venv/bin/python -u -m drills.cuts process      # also docker: kills before admission and at the first sign-in, wake by alarm
.venv/bin/python -u -m drills.web process       # also docker: IM then Web, close the tab and restart the host
# drills/durable.py and drills/drain.py need another DeerFlow revision; see below
git -C "$DEERFLOW_SRC" status --porcelain=v1
```

`setup.sh` uses `git archive` at `86e0427604daef8e6b55294729a285aa522bf201` (must exist locally), not a working-copy install. This snapshot includes SQLite synchronous configuration. The dated S1-S4, K0-K3 and SIGTERM results were measured on `41e7a836c`; their line numbers refer to that revision. `DEERFLOW_REV=41e7a836c246981df7ebd7d0ee2cc9156f782ae9` restores it. The unchanged `backend` and `contracts` snapshot, uv environment and all runtime writes stay here, ignored by Git. `Dockerfile` uses the same locked backend dependencies and mounts only this repo's `unit/` read-only and one Bot's writable root. No Docker socket inside the unit. Run without Python `-O`: acceptance checks are assertions.

Each demo prints the fresh `.state-demo-*` or `.state-crash-*` directory and leaves it for inspection. The drills use deterministic barriers, not races against arbitrary sleeps. See [local results, pre-fix reproduction and proposed host seams](RESULTS.md).

The drain drill needs the revision of [DeerFlow #9463](https://github.com/bytedance/deer-flow/pull/9463) until that is merged:

```sh
git -C "$DEERFLOW_SRC" fetch https://github.com/bytedance/deer-flow pull/9463/head
DEERFLOW_RUNTIME=.runtime-s3 DEERFLOW_REV=fc42f0ca77c4000c8ae6f9b733b4818e1d16f197 sh setup.sh
DEERFLOW_RUNTIME=.runtime-s3 .venv/bin/python -u -m drills.drain
```

Run the SQLite writer gate and its negative control on the default snapshot:

```sh
.venv/bin/python -u -m drills.durable process   # also docker
```

The extra probes are independent of A–D. S4 was measured on `41e7a836c` and not rerun on the current default. `setup-browser.sh` builds the frontend of the revision that `setup.sh` extracted. For S4 run `setup.sh` first, leave `NEXT_PUBLIC_BACKEND_BASE_URL` and `NEXT_PUBLIC_LANGGRAPH_BASE_URL` unset and allow loopback on `127.0.0.1` and `localhost`. The build uses the pinned frontend lockfile (including Playwright, SDK and esbuild) and archived examples needed for type checking. Browser logs contain synthetic IDs and paths, not cookies, query strings, credentials or response bodies. Keep `.state-*` private. S5 needs non-root Docker access, the `bot-gateway` image from `sh setup.sh docker`, and the AIO sandbox image. Only run the supplied isolation sample; this is not a production sandbox.

- **A**: send `remember <random value>`, let the idle timer expire, wait for process exit, verify the workspace bytes, then send only `recall`. The answer is built from the new Run's `memory_search` and `read_file` tool returns. Also check `GET /api/memory` after restart.
- **B**: a barrier holds the host in `draining` with the Gateway still running. Submit an IM event twice with the same ID. Both receipts must say sequence 3, ACK must still be 2. Release the barrier, actually stop and wake, then require one Run and one human/AI pair for sequence 3.
- **C**: the supervisor sends real `SIGKILL` to the consumer after the Gateway returns a Run ID but **before even the import transaction**. Assert no ID in the envelope and both watermarks still 3. A different PID resubmits the same scoped key. Require the identical ID, a single human/AI pair, and exactly four successful Runs via `GET /api/threads/{thread}/runs`.
- **D**: three additional, fully stopped boots send the same `ping` with distinct IDs. Time from immediately before ingress to the first committed IM reply. Sample Gateway RSS immediately afterwards. The last check requires exactly seven native Runs matching all seven receipts. Idle stop is process termination, not `SIGSTOP` or `docker pause`.
- **K0–K3**: queue `next` behind `remember cedar`. Kill the Gateway before import, during the imported model call, after `memory_add`, or after Run success before reply. Assert the original key still names the original Run, exactly one local reply per sequence, order, Run counts, memory and file bytes. At K2 the replacement calls `memory_add` again; duplicate content is rejected, not a general exactly-once guarantee.
- **SIGTERM**: stop during a native Run, then read its journal and memory without sending another turn. On `41e7a836c`, P4 asserts the **bug**: a second extraction enqueued during flush disappears despite Run success. With `--drain-first`, for the current default, it requires that no successful Run loses its memory. The other cases separate cancellation and timeout from acknowledged writes. See [shutdown results](RESULTS.md#sigterm-during-a-run) for the isolated patch check and timeline format.

## Drive the service manually

```sh
# Terminal 1; use --backend process to avoid Docker. Ctrl-C stops the host.
.venv/bin/python host.py --backend docker --idle 5 serve
```

```sh
# Terminal 2, in the same directory
bot() { .venv/bin/python host.py "$@"; }
bot register heron chat-1
bot send chat-1 msg-1 'remember indigo'
bot status
bot receipt heron 1      # repeat until reply is non-null; wait for phase=stopped
bot send chat-1 msg-2 recall
bot send chat-1 msg-2 recall  # same receipt; different content would be rejected
bot receipt heron 2
bot alarm heron reminder-1 30 recall  # seconds from now; wakes a stopped unit
bot status
bot receipt heron 3
bot cron heron morning '0 9 * * 1-5' recall  # weekdays at 09:00 UTC; quote the expression
bot crons heron           # every rule with its next time
bot cancel-cron heron morning
bot wait heron deploy RULE 'Continue the release'  # once, at the next event of this webhook rule or after 7 days
bot waits heron           # every pending wait with its deadline
bot cancel-wait heron deploy
bot item heron create release-1 'Ship 1.4'  # a durable work record; release-1 is a request key that you choose
bot items heron           # every open Item and the last closed ones; wakes a stopped unit
bot delete heron          # irreversible; repeat until status no longer lists it
```

To use a real model on local backends, set three variables for `serve`. The provider needs an OpenAI-compatible `/chat/completions` endpoint with tool calls. Without `BOT_MODEL_API_KEY` the unit uses the offline fixture model.

```sh
export BOT_MODEL_BASE_URL=https://provider.example/v1 BOT_MODEL=model-name
export BOT_MODEL_API_KEY="$(cat /path/to/key-file)"   # keep the key out of this repository
.venv/bin/python host.py --backend cells serve
```

The host removes the key from its own environment at the first start of a unit. `remember` and `recall` are commands of the fixture model only.

`--root .state-other` selects a different instance; put it before every command including `serve`. Use a short path for Unix sockets. Register only once per root; restart with the same backend. `remember` is a first-write demo command: on existing notes the native read-before-write guard can reject replacement. Other plain text is echoed. The fixture itself uses no chat service; [IM.md](IM.md) describes the optional bridge for real Telegram and Feishu private chats. Stop before removing a disposable state directory, which also contains local access credentials and logs.

### Recurring messages

`bot cron <bot> <name> '<expression>' <text> [--read-only]` queues the text at every match of the expression, with source `cron`, and wakes a stopped unit like an alarm. Only the operator CLI can add, list or cancel a rule; the desk and the IM bridge cannot. A rule grants nothing: its message waits for the same owner check, order and grants as any other. The reply stays in the host. With `--read-only` (also supported on `bot alarm <bot> <event_id> <seconds> <text> --read-only`), the host forces `mode='read_only'` for that proactive turn: any external write proposed during the turn is held out-of-band as `pending_approval` with zero outbound HTTP, even if its grant uses policy `auto`.

An expression has five fields, always in UTC:

| Field | Values |
| --- | --- |
| Minute | 0–59 |
| Hour | 0–23 |
| Day of month | 1–31 |
| Month | 1–12 |
| Day of week | 0–7; 0 and 7 are Sunday |

Each field takes `*`, a number, a range `a-b`, a step `*/n` or `a-b/n`, or a comma-separated list of these. A step must be at least 1 and at most the difference between the ends of its range, so `*/60` and `5/10` are refused. Names such as `MON`, macros such as `@daily`, seconds, `?`, `L`, `W` and `#` are refused too. If neither day field starts with `*`, a day that matches either one counts; otherwise both must match. An expression that matches no date, such as `0 0 31 2 *`, is refused after a search of 40 years.

- **Names.** A name has the form of a Bot ID and is unique per Bot. Repeating the same command changes nothing. To change a rule, cancel it and add it again. A Bot has at most 32 rules.
- **Missed times.** After downtime a rule queues one message, not one per missed time, and continues with the next match after now. While a message of the rule has no reply, further matches are skipped. This also holds for a blocked Bot and for an owner who is not verified.
- **Restart.** One transaction queues the message and sets the next time, so a restart neither repeats nor loses it.
- **Cancel and delete.** Cancelling keeps a message that is already queued. `delete` removes the rules in the transaction that fences the Bot, and a Bot registered again under the same name starts without any.
- **Clock.** Times follow the clock of the host. If it jumps ahead and is then set back, a rule waits for the time that it computed; cancel it and add it again.

### One-shot waits

`bot wait <bot> <name> <rule> <text> [<seconds>]` queues the text once: with the next new event of a [signed webhook](WEBHOOK.md) rule, or at the deadline if none came. Without `<seconds>` the wait is open-ended and its deadline is 7 days from now, so a wait whose event never comes still wakes the Bot once. The longest deadline is 366 days. For a plain reminder without an event, use `bot alarm`.

The message has source `wait`. Its first line is JSON and says which of the two happened, and your text follows:

```text
{"wait": "deploy", "match_confirmed": true, "event_seq": 5}
Continue the release
```

```text
{"wait": "deploy", "match_confirmed": false}
Continue the release
```

`event_seq` is the sequence number of the event. The model sees this text after the prefix `IM: `, like Cron and webhook messages. The event stays a message of its own, directly before those of its waits, so the Bot answers it first and the wait in a second turn.

- **Match.** The first event that the Host newly accepts for the rule ends every wait for it, in order of their names. The Host does not look into the text or ID of the event. Use a separate webhook rule for each thing to wait for. A refused event, a repeat of an earlier one and messages from Web or IM end nothing. An event that arrived before the wait does not count, so add the wait first.
- **Once.** One transaction accepts the event, queues the message of the wait and removes the wait. The deadline does the same without an event. Neither a repeated request, a restart nor both at the same moment gives a second message. An event after the deadline does not match, even if the Host has not yet sent the message of the deadline.
- **Names.** A name has the form of a Bot ID. Repeating the same command while the wait is pending changes nothing and keeps the first deadline; other values are refused. After the wait has sent its message, the name is refused for good, so a late repeat cannot start a second wait. A Bot has at most 32 pending waits.
- **Cancel and delete.** `cancel-wait` ends a pending wait without a message and frees its name. A message that is already queued stays. `delete` removes the waits in the transaction that fences the Bot. A wait is tied to the registration that its webhook rule pins, so a Bot registered again under the same name gets none and needs a new rule.
- **Webhook rule.** The rule must belong to this Bot. After `webhook unbind` its events are refused, so the wait ends at its deadline.
- **Downtime and owner.** A deadline that passes while the Host is down is handled at the next start. As with every message, an owner who is not verified holds the queue. A webhook event is not accepted during that time, so it ends no wait.

**Scope.** This is an operator rule of the Edge, for the one-shot Wait clause of [DeerFlow #9332](https://github.com/bytedance/deer-flow/issues/9332). It lives in `control.db` and needs no running unit. Only the operator CLI can add, list or cancel one; the desk, the IM bridge and the webhook sender cannot. The Bot cannot create a wait in its own turn, suspend a Run or resume one: the message starts a new turn in the same thread. A wait has no link to an [Item](#items) in state `waiting`.

### Items

A unit keeps Items, its durable work records, in its own `db/deerflow.db`. This is the first slice of "Items / `needs-you`" from [DeerFlow #9332](https://github.com/bytedance/deer-flow/issues/9332), sections 1 and 5. The host has no copy: in `control.db` only the message of a [Worker receipt](WEBHOOK.md#worker-receipts) names an Item.

The operator uses them through the host:

```sh
bot item heron create release-1 'Ship 1.4'               # prints the Item with its id, at revision 1
bot item heron move ask-1 <id> 1 needs_you 'Ship now?'   # key, id, current revision, new state, prompt
bot items heron                                          # the question is in `prompt`
bot item heron move answer-1 <id> 2 in_progress
```

You choose the request key, here `release-1`, `ask-1` and `answer-1`. Use a new key for each change, and the same key only to repeat a command. Every answer is JSON. A command that failed prints `error` and exits with 1; a refusal by the unit also has the `status` of the table below, for example 409 for a stale revision.

- **Wake.** A command wakes a stopped unit through the same steps as a message: owner check, boot generation and SQLite check. It creates no message, sequence number or Run. The unit then stays awake for the idle time, stops as usual and gets its opt-in snapshot. A listing boots the unit too, because the host has no copy to read.
- **Order.** One thread per Bot starts the unit, runs the turns, answers Item commands and stops the unit, so an ordinary stop never overlaps a command. A command waits for the turn that runs, and goes before the next message. A revoked owner, `delete` or the end of the host's grace period can still end a command that was sent.
- **Limits.** Up to 8 commands wait per Bot. After 180 seconds, for example behind a long turn, a waiting command is withdrawn and changes nothing. The unit gets at most 30 seconds and 256 KiB for its answer, and one that is still sending then is killed. Other Bots go on meanwhile.
- **Lost answers.** `nothing was sent` means that this command changed nothing. `The outcome is unknown` means that the change may be stored: repeat the same command with the same key. The host does not repeat it for you, and it keeps no waiting command across a restart.
- **Snapshots.** A command does not interrupt a snapshot at an idle stop, as a message does. It waits, and can reach the 180 seconds behind a large one.
- **Failed wakes.** If the unit does not start, the command reports the reason and the Bot goes back to sleep, so it still accepts messages. If the stop after that is not confirmed either, the Bot is `blocked` until `bot confirm-stop`.
- **Owner mode.** The owner is verified before every command, also for a unit that is awake. A refusal has `denied`.

Behind these commands are two routes of the `bot-unit` extension. Like `/admit`, they need the unit's login and the `x-boot` value of the running boot. The host gives neither to the desk, the workspace or an IM bridge. The desk has its own [Item API](#item-api-of-the-desk).

| Request | Effect |
| --- | --- |
| `GET /api/bot-unit/items` | One consistent snapshot: every open Item, oldest first, then the 20 that closed last |
| `POST /api/bot-unit/items` with `{"key", "action": "create", "title"}` | A new Item in state `planned`, revision 1 |
| `POST /api/bot-unit/items` with `{"key", "action": "move", "id", "revision", "state"}` | The Item in the new state, with the next revision. `needs_you` also takes the required `prompt`, the question to the owner. |

The RFC names the six states. The transitions and limits are choices of this repository:

| From | To |
| --- | --- |
| `planned` | `in_progress`, `waiting`, `needs_you`, `canceled` |
| `in_progress` | `waiting`, `needs_you`, `done`, `canceled` |
| `waiting` | `in_progress`, `needs_you`, `canceled` |
| `needs_you` | `in_progress`, `waiting`, `canceled` |
| `done`, `canceled` | nothing |

- **Limits.** A title has at most 200 characters and a prompt 500. A Bot has at most 100 open Items, and at most 3 of them in `needs_you`. Leaving `needs_you` removes the prompt from the Item; the record of the request keeps its text.
- **Retries.** `key` names one request, for creates and moves together. The same key with the same request returns the first result, even after later moves, a restart or a restored snapshot. The same key with another request gets 409. A refused request does not use up its key.
- **Refusals.** 422 is a malformed request and 404 an unknown Item. 409 is a stale `revision`, a transition outside the table or a full limit. 503 is a connection without WAL and `synchronous=FULL`. None of them changes anything.
- **Durability.** Each change runs in one `BEGIN IMMEDIATE` transaction on the application engine, whose level the host checks at every boot. The transaction reads both levels back from its own connection before it writes.
- **Snapshots and delete.** Items are tables in `deerflow.db`, so snapshots, restores and `delete` include them.

#### Item API of the desk

A workspace panel for the owner can use two routes of the desk. They take the same path prefix, session, `Origin`, `X-CSRF-Token` and content type as the other desk routes: `/<account>/items` in [owner mode](OWNER.md), and `/items` in local mode, which has no login. They are `POST` only and run the same commands as the operator CLI, through the same queue of the Bot.

| Request body | Answer with 200 |
| --- | --- |
| `/items` with `{"bot", "route", "config_version"}` | `{"items": [Item, …]}`, in the order of the listing above |
| `/item` with `{"bot", "route", "config_version", "action": "create", "key", "title"}` | `{"item": Item}` |
| `/item` with `{"bot", "route", "config_version", "action": "move", "key", "id", "revision", "state"}`, and `prompt` for `needs_you` only | `{"item": Item}` |

An Item has exactly `id`, `title`, `state`, `prompt` (text or `null`), `revision`, `created_at` and `updated_at` (seconds since 1970). `revision` is a JSON number and every other request field is a string. Other fields are refused. Take `bot`, `route` and `config_version` from the same row of `/bots`. The version also identifies the registration, so a page that was opened before a delete cannot reach a Bot registered again under the same name and route.

Once the login check has passed and the body is a JSON object of at most 8 KiB, every failure of these two routes has the JSON body `{"error": code, "outcome": "unchanged" | "unknown"}`:

| Status | `error` | Meaning |
| --- | --- | --- |
| 400 | `invalid` | Wrong fields or types |
| 401, 403, 503 | `session` | The session ended, belongs to another account, or could not be verified while the request was in progress |
| 403 | `owner` | The owner's token was not verified |
| 404, 409, 422 | `refused` | The unit refused the change, for example a stale `revision` with 409. `message` has its reason as plain text. |
| 409 | `unknown_bot` | No such live Bot for this account and route, or it was deleted during the request |
| 412 | `stale_selection` | The profile or the registration changed. Read `/bots` again. |
| 503 | `unavailable` | The Bot was busy for 20 seconds, 8 requests already wait, the unit did not start or has no usable Item route, or the host is down |
| 504 | `no_answer` | No usable answer came back |

- **Outcome.** `unchanged` means that this request changed nothing. `unknown` means that the change may be stored: repeat the same body with the same `key`. The first result then comes back, and nothing happens twice. Treat a cut connection, and a 5xx without this JSON body, as `unknown` too. A 4xx without it was refused before the host saw it. If such a repeat gets 412, the page cannot tell a changed profile from another Bot of the same name: read `/bots`, list the Items and let the owner decide.
- **Stale revision.** The desk never retries a move with a newer revision. After a 409, list the Items and let the owner decide.
- **Checks.** The host checks the owner's token, the browser session and the registration when a request arrives, before it wakes a unit, right before it sends the request, and before it gives the answer away. An answer that fails the last check is dropped, so a change that was stored then reports `unknown`.
- **Wake.** Both routes wake a stopped Bot, listing included. Call them when the owner opens the panel or acts, and never on a timer. `/bots` and `/history` stay safe to poll and wake nothing.
- **Time.** A request that was not sent within 20 seconds is withdrawn, while the CLI waits 180. A wake that already started goes on, so a repeat soon after finds the Bot awake. The Next.js rewrite cuts a request after 30 seconds by default, which a slow unit can still exceed. The request then goes on in the host, and its outcome is unknown to the browser.

**Not in this slice.** There is no desk page or model tool: the operator CLI and the Item API of the desk can list, create or move an Item. Nothing sends a prompt to the owner, and an answer in the chat does not move the Item. `waiting` sets no alarm or wait. Nothing here starts a Worker. A program that did the work of an Item can send a [Worker receipt](WEBHOOK.md#worker-receipts), which tells the Bot how it ended and does not move the Item. Request records and closed Items stay until the Bot is deleted. Rebuild cloud images to get the routes; an older image answers every Item command with 404 `Not Found`. The commands were tested with `process` units only, not with Docker, cells or Kubernetes.

Run `.venv/bin/python -m pytest -q tests/test_items.py tests/test_object_store.py` for the offline tests of the unit. They start real units on loopback with the fixture model, and one test runs the commands above against a host. The tests of the waiting, waking and stopping are in `tests/test_host.py`, `tests/test_owner.py` and `tests/test_idle_snapshot.py`. The tests of the Item API are in `tests/test_desk.py`; one of them uses a real unit in both modes.

## Local Bot desk

Start the host as above, then run `.venv/bin/python desk.py` in a second terminal with the same working directory and optional `--root`. Open http://127.0.0.1:8787/ on the same trusted machine. This is a single-user development console with no login. Do not publish it, tunnel it or use it on a shared machine. Only use synthetic data.

Enter a lowercase Bot ID such as `heron` and press 创建. Registration creates a private route; the first message wakes the Gateway. Try `remember cedar` and then `recall`. Create another Bot and switch between them in the sidebar. The desk shows each route's last 50 messages and replies, including IM and alarms. It polls the host, not the Gateway, so reading history does not wake a sleeping Bot. The ID is not a custom persona: the offline notebook fixture answers as Heron for Bots created in this standalone desk.

The traditional Thread link opens a separate DeerFlow frontend at localhost:2026; start that stack separately. The desk does not modify the Classic sidebar, share its login or import a Thread. Run `node drills/desk.mjs http://127.0.0.1:8787/` with the Playwright setup below against a disposable host root only: it creates two Bots and sends test messages.

### Native DeerFlow workspace

For the optional local, single-user DeerFlow workspace integration, run the desk with `--workspace-origin http://localhost:2026`. Use the exact local HTTP origin of your frontend and set `NEXT_PUBLIC_BOT_DESK_PORT=8787` before starting the matching DeerFlow frontend in local single-user development mode. Without the flag only the desk's own origin works. All pages at the chosen origin can access this unauthenticated local service. Do not expose it on a shared machine or through a proxy.

`/create` also takes an `id`, a UUID in lower case that the page makes once for each form. It makes creating safe to repeat:

- The same `id` with the same name, instructions and policy returns the same Bot and route, also after a restart of the host or an edit of the Bot. With other content the answer is 409 and the Bot stays as it is.
- After a deletion the `id` answers 409 for good. Use a new one for a new Bot.
- The host makes the Bot ID and the route from the `id`, the account and a secret in `control.db`. Two accounts that send the same `id` get two unrelated Bots, and neither learns about the other.
- A 504 means that the Bot may be stored: the answer was lost, the host failed on the way, or the same request is still running. Send the same body again. A 503 means that this request did nothing: the host was not reached or is stopping, the DeerFlow catalog did not answer, or the session could not be checked. Only a 409 or a 422 is a refusal.
- In owner mode an account has at most 20 Bots. Another one gets 422, and its `id` stays free. A Bot counts until its deletion is complete. An exact repeat of a finished creation still returns its Bot.

Without an `id` each request makes a new Bot with random names, as before.

Open **Bots → Create Bot** in the workspace. A new registration gets a generated ID and route. Its display name (up to 64 characters) and optional instructions (up to 1500 characters) persist in the control database until deletion. The equivalent CLI is `bot register reader room-reader 'Reader' 'Summarize sources in English.'`. Each boot adds the profile to the model prompt. The offline fixture checks the prompt and uses the display name, but does not interpret instructions. Legacy registrations without a profile still use Heron. Rebuild cloud images to include the updated unit plugin.

The native editor uses `/options` to show only the host's model name and supported tools. A policy selects a preset avatar or inline JPEG thumbnail (12 KiB decoded maximum), model (`default` follows host configuration, `fixture` forces offline mode, `host` requires the operator's proxy), built-in prompt skills (`summarize`, `translate`, `plan`) and a tool allowlist. Skills add no permissions. File and memory tools are independent; external writes also need a Sentinel grant. Shell access on cells allows arbitrary sandbox commands, including file access outside the file tools. Kubernetes supports neither the proxy nor external writes. Legacy Bots retain their existing behavior until assigned a policy.

Use **Bot settings** to save a full profile while stopped with an empty queue or when the host confirms a blocked unit has exited. The next boot verifies the active policy before dispatch. Update and delete requests include the original route. Desk updates must also include the configuration version captured when editing began. If another editor or the operator saved changes, the desk returns HTTP 412. Discard the stale draft, reload the current settings and reapply only the intended changes. Upgrade the host, desk and workspace together: an editor without a version cannot save.

Deletion is asynchronous. If cleanup blocks, resolve the host error and retry deletion. The native desk masks profile data while cleanup is pending. The standalone desk remains a basic chat console.

### Live workspace replies

Update both the workspace and desk, and rebuild the cloud image for the new unit. The standalone HTML desk still polls. In the workspace, `/send` and `/handoff` return HTTP 202 with a durable Bot/sequence receipt. The active turn gains a `run_id` in `/history` only after import. The SDK joins through `POST /stream` with the Bot ID, route, sequence and Run ID. The host checks the active queue head and boot, then opens a read-only Gateway stream. Only that Run's visible assistant text is projected to the viewer; credentials, tool arguments, state snapshots and raw error frames stay out of the response. Viewing never wakes a unit or creates a Run. Dropping a stream does not cancel work. The saved reply remains authoritative and a late join or unavailable stream falls back to history. The host allows 16 concurrent streams. As elsewhere in this preview, these checks isolate routes but do not authenticate the user.

If the Gateway has already evicted the start of a Run, the host marks the retained suffix as partial. The workspace retries a dropped subscription up to three times, without sending another turn. The final receipt replaces the preview with the full visible reply, including text from structured content blocks.

The pinned extension host's public start method does not expose stream modes. The unit uses the Gateway's create-run route with extension origin and the same scoped idempotency key. Recheck the route, modes and replay behavior on upgrades. Run `.venv/bin/python -m pytest -q tests/test_stream_events.py tests/test_desk.py tests/test_native_models.py` and `.venv/bin/python -u -m drills.crash process`. For new imports, `bot receipt <bot> <seq>` includes each attempt's Run and persona revision (zero for the default persona); older unlinked Runs are not backfilled. The host pins the revision before sending admission. If a blocked edit changes it before import, replay of the ambiguous attempt stops for reconciliation rather than silently attributing it to the new persona.

Set `BOT_TURN_TIMEOUT` on the host to bound a pending or running turn in seconds (default 1800, range 601–86400). This budget starts after import; it is separate from per-request timeouts. A timeout holds the queue, not an automatic fresh attempt. A transient idle stop failure gets one confirmation retry before the host blocks the unit.

Shutdown uses a separate `BOT_SHUTDOWN_GRACE` (default 15 seconds, range 0–300), shared by all Bots. After that grace period the host interrupts unfinished consumers and stops their units. Runtime cleanup and stop confirmation can take additional time. The queue head keeps its original attempt. Kubernetes Pod deletion retains its normal grace period: ending port-forward does not kill the Gateway.

- For an imported Run the host checks for pending or running status before stopping the unit, retrying a transport failure once. Only a confirmed stop and an active observation authorize recovery of that exact Run.
- If admission was prepared but the Run ID was not imported, a confirmed stop marks the pending admission instead. On restart the same Bot, sequence, attempt and persona revision must replay through the Gateway's idempotent admission. The first import binds the marker only if admission already returned an interrupted Run without a stop reason. Importing a newly running Run discards the marker. A later interruption alone does not qualify.
- In either case the final status must still be interrupted without a reason. An unconfirmed stop or a model timeout alone does not authorize recovery.

For known Runs, a transient transport error on a status or messages GET gets one short retry. If that also fails before the deadline, or the final status GET at the deadline fails, Kubernetes can reconnect port-forward once for this Run, verifying the namespace and original running Pod UID before and after reconnect. The next consumer reads the same imported Run without posting another admission. A replaced Pod is not adopted or removed. Reconnecting reuses the original monotonic deadline for that Run in the same host process, including time spent restoring the tunnel. At the polling deadline the consumer makes one final status GET with a five-second request timeout, also when a transport failure or its retry runs into the deadline. It retrieves a completed reply rather than treating it as a timeout; pending or running work remains held. A messages GET for a completed Run keeps its one retry after the deadline. If shutdown arrives before the tunnel fails or during reconnect, the host checks the active Run through the restored tunnel before stopping the unit. Failed observations leave interrupted work for operator reconciliation.

If both idle stop attempts fail, fix the runtime first. Use `bot status` to obtain the current `stop_token`, then run `bot confirm-stop <bot> <stop_token>`. This retries stop confirmation on the same unit without discarding its lease or issuing a new turn attempt. Mail can queue but cannot run until the stop succeeds. Check status again: each failed confirmation replaces the token. This command cannot retry a failed delivery or delete.

Streaming previews and saved replies preserve the order of strings and visible text blocks in mixed model content. A catalog outage is reported in the `unavailable` list of the options response, distinct from a healthy but empty catalog. Restart the host after restoring an MCP server that failed initial discovery.

### Volume generation guard

Rebuild the cloud image before upgrading. Host-managed launches now require a matching Gateway generation response. With the writer lock held, the launcher checks the registration ID and the last confirmed generation against the volume's `.generation` file, then atomically advances and syncs it before running Uvicorn. The host confirms the issued generation after sign-in. A crash between issue and confirmation can skip numbers. A missing marker is accepted only before the first confirmation (including first upgrade). A confirmed volume that loses its marker or falls behind stays blocked. On local backends the host also checks the unit before it creates a directory or issues a number: the marker must be valid, name the registration in `control.db`, and lie between the last confirmed and the last issued generation. After the first confirmation, `db/deerflow.db` must exist and not be empty, because DeerFlow would silently create a new one. Otherwise the Bot is blocked and the messages wait; see [what to do](SNAPSHOTS.md#put-a-missing-unit-back). The launcher does not rely on this check and repeats its own. Kubernetes has only the check of the launcher. Preserve the control database and volume together; do not reset the marker to bypass a failure. This local guard does not replace online permit redemption, independent storage fencing or manual reconciliation after host loss.

### Optional DeerFlow catalog (trusted local operator only)

Set `BOT_DEERFLOW_ROOT` to the absolute path of the classic checkout containing `config.yaml`. Use the same operator environment and absolute `DEER_FLOW_HOME` as the single-user Gateway. This is not a multi-user API: authorization must be off, and all pages of the configured workspace origin can use these grants. Example:

    BOT_DEERFLOW_ROOT=/path/to/deer-flow BOT_MCP_SERVERS=docs,search .venv/bin/python host.py --backend process serve

The optional catalog extends the local desk with model names, installed skill descriptions and explicitly approved MCP tools. No provider keys, server headers or skill bodies are returned by options. Leave the root unset for the original host-only choices. Kubernetes has no connection to these loopback services.

Catalog lookups run outside the host command lock so other Bots can receive messages and alarms while a lookup waits. The host checks the Bot and draft again before saving. If the model broker times out or exits, the next model request starts a fresh broker. It does not inherit grants: Bots using that broker need a new boot to regain model access.

- `deerflow:<name>` selects a configured or enabled managed model. A separate host process uses the pinned harness's native model factory and the checkout's configuration. Install any provider dependencies there. The Bot receives only a per-boot model grant. The broker supports incremental output when the provider streams; legacy host proxy behavior is unchanged.
- `skill:<name>` loads enabled public, integration or default-user installed SKILL.md instructions, not assets, scripts, secret-dependent or evolution-managed skills. Names must be unique and the combined instructions must fit 60 KiB. Refresh the editor after installation. Review instructions before enabling them: the model can still use separately granted tools.
- `mcp` is an optional array of opaque tool IDs. Set `BOT_MCP_SERVERS` to approved names in `extensions_config.json`, then restart. Only use trusted, read-only endpoints (HTTPS or loopback HTTP, Streamable HTTP or SSE). The tool must explicitly advertise readOnlyHint. This is not independent verification. No stdio, OAuth, task or user identity forwarding. For secret headers use a host environment reference such as `$BOT_MCP_HEADER_DOCS`. The broker rechecks server configuration and tool metadata before each invocation. A changed or unavailable selection is not silently replaced.

The operator CLI `bot personas <bot>` reads the append-only name and instruction revisions. Tool-only edits do not duplicate the persona. Deletion removes revisions as well as the current profile. Run `.venv/bin/python -m pytest -q tests/test_catalog.py tests/test_native_*.py` for local integration coverage with a simulated model provider and real loopback MCP transport.

For a blocked turn inspect `bot status` and `bot receipt <bot> <seq>`. Only `editable_blocked: true` allows repair. Correct the profile if necessary, then explicitly confirm retry in the workspace or run `bot retry <bot> <route> <retry_token>` using the token from status. The old Run is retired and the same queue head gets a new attempt before later messages. Tools may run twice: reconcile any effects first. The host prepares the new worker before it changes the queue. If that fails, for example because of an unreadable profile, the retry reports the error, and the blocked turn keeps its attempt, Run and token for another retry after the repair. Tokens expire on retry or restart; a failed stop, attachment conflict or pending delete requires operator intervention instead.

## Web and IM ordering

`bot web chat-1 msg-2 hello` submits a Web event to the same private route as `bot send`. Both get a sequence number from the same transaction that saves the message. Event IDs are scoped to the Bot and source. Retry a Web submission with the same ID and text to get its original sequence number, even after a restart.

Messages from Telegram and Feishu private chats arrive through the separate bridge in [IM.md](IM.md) and join the same order. Their place is set when the Host accepts them, not when the bridge stores them in its own ledger. A Web message that the Host accepts while an earlier IM message still waits in the bridge therefore runs first.

[Signed webhooks](WEBHOOK.md) let a trusted local sender queue an event in that same order. The adapter is off by default, listens only on loopback and returns HTTP 202 only after the Host commits the message. Retry with the same rule, event ID and text if the answer is lost. The same adapter takes [Worker receipts](WEBHOOK.md#worker-receipts), one for each Item.

`drills/web.py` needs Chromium and Playwright from `setup-browser.sh`. Alternatively set `DEERFLOW_FRONTEND` to an existing DeerFlow frontend directory with Playwright and its Chromium installed. The drill serves a temporary loopback page for one route. Chromium queues a beacon and immediately closes the tab. The drill checks both messages are durable before it restarts the host, retries the Web event and checks dispatch order against the previous acknowledgement. The local HTTP fixture is only active during the drill.

## Owner and external conversations

A Bot has one route for its owner. The operator can add a route for each external conversation, which is a group or a private chat with somebody else:

```sh
bot external heron group-1        # prints the route and its thread; repeating it changes nothing
bot externals heron               # every external route of the Bot
bot send group-1 msg-1 'hello'    # a message from that conversation
```

This is for two clauses of [DeerFlow #9332](https://github.com/bytedance/deer-flow/issues/9332): section 5, "non-Owner / group chats run in isolated threads with memory writes disabled by default", and "isolated non-Owner group threads" of Milestone 2. The Telegram and Feishu bridge still [ignores groups](IM.md#limits). An adapter can use an external route with the same `im-*` commands.

**What people see.** The owner sees nothing of these conversations, but can wait longer for an answer, because all messages share one queue. In an external conversation the Bot answers from that conversation only. It knows its display name and the date. It does not know the owner's memory, chats, files or instructions, and it has no tools. If the Bot cannot answer a message there, the chat gets "Sorry, I could not answer this message.", and the next message follows.

- **Audience.** The route decides it. The Host stores the audience in the `control.db` transaction that assigns the sequence number, and nothing changes it later. Text, a sender's claim and the model have no influence. A stored audience that the Host does not know is never the owner's: such a message runs in an isolated thread of its own, and no conversation gets the reply.
- **Threads.** The owner keeps `bot-<bot>`. Each external route has a thread `ext-` with 128 random bits, which stays the same after a restart, a wake or a retry. Event IDs belong to their route, so two chats can use the same one.
- **Order.** All conversations share one queue, one order and one unit, and external messages use the same model budget. There is no limit per conversation, so a busy group delays the owner.
- **Failures.** An external Run can end without a usable answer: the model refuses the request, answers nothing or only asks for a tool, or the chat outgrows its context window. The Host then stores the fixed text above as the reply, in the transaction that acknowledges the message, and goes on. `bot receipt` shows the reason in `failure`, and the log of the unit has the details under the Run ID. **This is safe only because an external Run has no tools and so no outside effects.** Do not keep it if you ever give one a tool. A failed message of the owner still holds the queue for the operator.
- **What still holds the queue.** The Host settles only a Run that the Gateway reports as ended. If the end is unknown, the message waits as an owner's would: the Gateway does not answer or answers something unusable, it refuses the admission, the Run was interrupted, it exceeds `BOT_TURN_TIMEOUT`, or the Gateway died three times during it. Use `bot retry` with the owner's route or that of the conversation.
- **Replies.** `im-receipt` answers for messages of the asking route only. `history`, the desk and its stream show the owner's conversation only. The operator can read every message with `bot receipt`.
- **Refused.** An external route takes IM messages only. Web, handoff, webhook events, Worker receipts and waits are refused there, and alarms and crons always go to the owner. `webhook bind` refuses an external route. A turn from outside cannot use a grant for [external writes](#external-writes): the Host refuses the write even if the unit asks for it. No conversation can change an [Item](#items), and neither the desk, a participant nor the model can add a route. Whoever can use `control.sock` can, and is trusted with everything.

**In the unit.** Two barriers work independently of the prompt:

1. DeerFlow runs the message as the native Agent `external`, whose definition sets `memory_enabled: false`. It then registers no memory tool, puts no memory into the context, starts no extraction, and skips the memory flush before a summary. The definition allows no tool group, skill, MCP plugin or subagent, and the unit writes it again before every Run. It then reads it back and refuses the Run if this DeerFlow revision dropped a restriction. DeerFlow still offers its built-in tools to such an Agent, among them `update_agent`, which could change this definition. So the second barrier is needed as well.
2. The `Persona` middleware gives the model a short prompt with the display name, the rules above and the date, instead of the prompt of DeerFlow and the owner's instructions. It removes every tool, every system message, and every message with the mark `dynamic_context_reminder`, which DeerFlow puts on a memory block. Other context that DeerFlow adds, such as a summary, comes from the same thread and stays. It keeps only the text of the answer, so no tool step follows, and it refuses a tool call that comes all the same. This holds whatever the policy of the Bot allows.

Extraction and the flush before a summary are stopped by the first barrier alone.

Before both, `AudienceGuard` ends a new Run whose thread and Agent do not fit together. It runs first in the chain, so such a Run neither reads nor writes memory. The Host starts every Run from a message. A client with the credentials of the Gateway can also pause a Run and resume it as another Agent, and the guard does not see that.

**Beyond the RFC.** The RFC names memory writes only. Reading is closed too, because DeerMem and the files belong to one DeerFlow user per unit. A separate thread alone would still inject the owner's memory summary, offer `memory_search`, and let `present_shared_artifact` fetch an output file of the owner's thread. Private instructions can hold secrets and are left out for the same reason. No tools at all is the simplest rule that cannot leak through a tool added later.

**Limits.**

- There is no switch that allows memory or tools for a group. The RFC says "by default" and names no way to change it.
- A chat that outgrew the context window, or whose history the model refuses, gets the failure text for every further message. Nothing resets its thread.
- If a model answers with text and an unasked tool call together, the chat gets the failure text, and the thread keeps that text instead of the answer. In the messages of the thread, a later Run sees each settled answer as the chat got it, not the text of a provider error or a note that DeerFlow added. After a retry, by `bot retry` or after a crash, the thread can also keep the answer of the attempt that was given up, which the chat did not get.
- If the only tool calls in an answer cannot be parsed, none runs, and the chat gets the visible text that came with them.
- A model provider that accepts a request and then stays silent usually reaches `BOT_TURN_TIMEOUT` before the Run ends. That holds the queue, also for the owner, and there is no command that skips an external message.
- An external route is one conversation. The Host cannot tell the members of a group apart, and the adapter must authenticate the chat.
- An external route cannot be removed or turned into the owner's route. `delete` removes all of them with the Bot, and a Bot registered again under the same name inherits none.
- The threads are in the volume of the unit, so snapshots and restores include them. The routes are in `control.db`; keep both together, as for the queue.
- **Upgrade.** At the first start every stored message is marked as the owner's, because a Bot had no other route before. From then on an older release stops at its start with `no such function: ledger_needs_a_newer_bot_host` and changes nothing. **A checkout from before `6106765` does not stop:** it would run a queued external message in the owner's thread, so never open this ledger with one. To go back, [restore the backup](DEPLOY.md#back-up-upgrade-and-roll-back). On Kubernetes `botctl backup` refuses, so there is no supported way back. Rebuild the cloud image first: an older unit answers 404 to an external message, which then blocks the queue.
- Tested with `process` units, not with Docker, cells or Kubernetes.

The tests are in `tests/test_control.py`, `tests/test_host.py`, `tests/test_runtime_policy.py`, `tests/test_sentinel.py`, `tests/test_consumer.py`, `tests/test_im_host.py`, `tests/test_webhook.py`, `tests/test_idle_snapshot.py` and `tests/test_object_store.py`. Those in `tests/test_host.py` use a real Gateway.

## External writes

A unit holds no credential of an external system. It proposes a write with the `external_write` tool, and the host sends it. The token of the target stays in a file on the host.

```sh
bot grant heron tracker https://tracker.example/hook /path/to/token-file   # the token file is optional
bot grant heron tracker https://tracker.example/hook --policy ask          # auto (default), ask, or deny
bot grants heron                                                           # lists grants without token file paths
bot send chat-1 msg-9 'post tracker/issue-7 shipped'   # post is a command of the fixture model only
bot intents heron                                                          # every write with its state
bot approvals heron                                                        # pending_approval writes with content
bot approve-intent heron <intent>                                          # approve & dispatch off the command lock
bot reject-intent heron <intent> --reason 'not needed'                     # reject without sending
bot audit-intents heron                                                    # full audit trail with actor & timestamps
```

A grant pre-authorizes one Bot for one target with a policy of `auto` (default, existing behavior), `ask` (every write is held out-of-band in `pending_approval` until approved by the operator or verified owner), or `deny` (immediately recorded as `rejected` with zero outbound HTTP). The resource of a write is `<grant>/<key>`, and the key separates what can conflict, for example one issue. The target gets a POST with `intent`, `resource` and `content` as JSON, `Authorization: Bearer <token>` and the intent as `Idempotency-Key`. The URL must use https, except on loopback.

On a turn marked `--read-only` (from `cron --read-only` or `alarm --read-only`), the host overrides even `auto` grants and holds every proposed write as `pending_approval` (`decided_by='policy:read_only'`). The Sentinel unit listener exposes only `POST /v1/writes`; approvals and rejections are accepted only out-of-band through the operator CLI (`host.py` / `botctl approvals|approve|reject`) or the authenticated Desk routes (`/approvals`, `/approve`, `/reject`, `/audit`). An approved intent is claimed atomically (`pending_approval -> sending`) inside the command lock, then dispatched asynchronously in a Sentinel daemon thread so a slow target cannot stall other host commands.

Before a request leaves, one `control.db` transaction checks that the request comes from the unit that is admitted now, that the Bot is not being deleted and is in a turn of its [owner](#owner-and-external-conversations), that a grant covers the resource, and that no earlier write to the resource is unsettled. The same transaction marks the write `sending`.

The intent ID is a digest of the immutable registration ID, the sequence number, the resource and the content. A Bot that is deleted and registered again under the same name starts again at sequence 1, so an ID made from the name would repeat. With the registration in it, the target gets a new `Idempotency-Key`, and an answer that arrives late for the deleted Bot settles nothing of its replacement. The registration ID itself goes neither to the unit nor to the target.

A write that an earlier version stored under an ID made from the name keeps that ID. A replayed turn still gets its state and sends no second request, and an `unknown` one still fences its resource. After `rejected` the Bot may propose it again, under a new ID. An earlier version does not find the new IDs: do not go back to one while a turn is open, or its replay can send a write twice.

The host admits a unit at every start and stores a random boot ID for the Bot in `control.db`; `status` shows it as `boot`. The key that the unit gets stands for this ID. A stop ends the key and the ID first and stops the Gateway afterwards. When a host starts, it ends the boot IDs that the previous host process left. So a request of an earlier boot is refused in that transaction, also when it passed the key check before the stop. A request whose body ends before its declared length is refused earlier, before the transaction. The host sends one request without retries and without following redirects:

| Outcome | State | What follows |
| --- | --- | --- |
| The target answered 2xx | `accepted` | The unit gets the `id` of the response, nothing else from its body. |
| No connection, or the target answered 4xx | `rejected` | Nothing was written. The Bot may propose it again. |
| Timeout, broken connection, 3xx, 5xx, or the host stopped during the request | `unknown` | The resource is fenced: every write to it is refused. Other resources, other Bots and chat go on. |
| Grant policy is `ask`, or proactive turn is `read_only` | `pending_approval` | Nothing was sent. Held out-of-band until approved (`approve-intent` / `/approve`) or rejected (`reject-intent` / `/reject`). |

A turn that is replayed after a crash proposes the same write again. It gets the recorded state and no second request. An `unknown` write stays so across restarts until the operator has looked at the target:

```sh
bot status                              # fenced lists the resources that wait
bot intent heron <intent> accepted      # it arrived
bot intent heron <intent> rejected      # it did not arrive; the Bot may propose it again
```

Limits: `auto` grants cover every write to their target without per-write approval or rate limit (use `--policy ask` or `--read-only` proactive turns for per-write approval). The host does not block the network of a unit; the boundary is that the unit has no credential. The same text for the same resource twice in one turn is one write. A target that sends its response very slowly holds that resource for as long. `delete` removes the grants and the stored writes of a Bot; it does not undo what a target already received. A write belongs to the turn that is open when the host handles it, because the request names no Run. On the first attempt of a turn, a Run that proposes a write before the host has recorded its import gets `no turn in progress`. On a replayed turn the turn is already open, so such a write is sent before the import of the new Run is recorded. A Run that a client started on a native route of the Gateway writes under the open turn. There is no single-use ticket per write.

### Host-brokered L7 connectors

For SaaS APIs that need both reads and writes without placing credentials inside a unit, configure a named L7 connector (`bot_host/units/connector_proxy.py`). The unit calls `connector_call` over the per-boot `CONNECTOR_URL` / `CONNECTOR_KEY` loopback listener (`POST /v1/connectors/call`); it never sees `token_file` or the Bearer token, and cannot approve its own held writes.

```sh
bot connector heron github https://api.github.com /path/to/github-token --preset github --policy ask
bot connector heron custom https://api.example.com /path/to/token --read-prefix /v1/items --write-prefix /v1/items --policy auto
bot connectors heron                                                       # lists connectors without token file paths
bot remove-connector heron github
```

- **Presets.** `github` (read `/repos/`, `/search/`, `/user`; write `/repos/`), `feishu` (read `/open-apis/im/v1/`, `/open-apis/docx/v1/`, `/open-apis/calendar/v4/`, `/open-apis/bitable/v1/`; write `/open-apis/im/v1/messages`, `/open-apis/docx/v1/`, `/open-apis/calendar/v4/`), and `webhook` (default when neither `--preset` nor explicit prefixes are given; read/write `/`). Default policy is `ask`.
- **L7 boundary.** Subpaths reject traversal (`..`), multi-pass percent-encoding (`%2e%2e`, `%252e%252e`), encoded slashes/backslashes (`%2f`, `%5c`), empty segments (`//`), authority/query/fragment delimiters (`@`, `:`, `?`, `#`), and control characters. Prefix matching is segment-boundary only (`/repos/acme/app` does not match `/repos/acme/app-evil`). HTTPS is required except on loopback, and redirects (`3xx`) are never followed.
- **Reads vs writes.** `GET` and `HEAD` reads are allowed during `--read-only` proactive turns (`policy != 'deny'`), capped at 256 KiB with raw token scrubbing on `2xx`; non-`2xx` upstream bodies are suppressed. `POST`, `PUT`, `PATCH`, and `DELETE` route through Sentinel's `intents` ledger as `connector:<name>:<METHOD>:<path>`, enforcing `read_only` / `ask` `pending_approval` holds, `deny` audit rows, per-resource fences, and asynchronous `Idempotency-Key` dispatch via `approve-intent` / Desk `/approve`. External (`ext-*`) conversations have no connector access, and Kubernetes units do not expose `connector_call`.

### Desk Approvals & Activity Inbox

The standalone console (`bot_host/desk/desk.html`) includes a header view switcher (**对话** / **待审批 (N)** / **审计动态**):

- **待审批** polls `POST /approvals` with signature-gated DOM updates and per-intent draft preservation so typing a rejection reason is never interrupted. Cards render both `connector:<name>:<METHOD>:<path>` and `<grant>/<key>` intents with policy trigger tags, formatted JSON payloads, and **批准执行** (`/approve`) / **拒绝** (`/reject`) controls.
- **审计动态** fetches `POST /audit` and joins `/history` `seq → source` labels (`cron`, `alarm`, `web`, `im`) alongside state badges, `decided_by` actors, details, and timestamps. All dynamic content is inserted via `textContent` with no HTML injection sinks, preserving the single `<a>` link and existing chat selectors.

## Ownership and recovery

The product code is the package `bot_host/`, with one directory for each area: `edge`, `ledger`, `units`, `snapshots`, `cloud`, `im` and `desk`. An area imports others in one direction only, and `tests/test_areas.py` checks this. A command in the root, such as `host.py`, only starts the module of the same name. `unit/` holds the files that run inside a unit, `drills/` the drills with real processes, and `tests/` the tests.

| Files | Responsibility |
| --- | --- |
| `bot_host/ledger/control.py` | One controller owns `control.db` via advisory lock, one serialized SQLite connection, WAL + FULL checked on open. Catalog, unique route, earliest pending alarm per Bot, [one-shot waits](#one-shot-waits), ingress and reply stub. |
| `bot_host/ledger/schema.py`, `bot_host/ledger/policy.py` | Tables of `control.db` with the migration of an older ledger, and the rules for the policy in a profile. |
| `bot_host/ledger/cron.py` | Parser and next match of the [recurring messages](#recurring-messages). The pending occurrence of a rule is a row in the alarm table. |
| `bot_host/edge/host.py`, `bot_host/edge/server.py` | The Host with its commands and the alarm tick; the private Unix socket of the CLI and the lock around each command. |
| `bot_host/edge/pump.py`, `bot_host/edge/consumer.py` | One serial pump per Bot, one subprocess per delivery attempt. The consumer gets session data on stdin, not argv. No direct unit DB access. |
| `bot_host/edge/failures.py` | The errors of the Host, and what a client learns about each. |
| `bot_host/desk/desk.py`, `bot_host/desk/items.py` | The web console, and its [Item API](#item-api-of-the-desk). |
| `bot_host/cloud/cloud.py`, `bot_host/snapshots/object_store.py` | Optional Kubernetes runtime and verified S3 prefix cleanup. See [cloud setup](#kubernetes-sandbox). |
| `bot_host/cloud/cloud_api.py`, `bot_host/cloud/cloud_volumes.py` | Requests to the Kubernetes API, and the rules for its answers: which one is no evidence, which volume belongs to a claim, and where it is attached. |
| `bot_host/snapshots/unit_snapshot.py` | [Publish a stopped unit or restore it into a new staging directory](SNAPSHOTS.md). |
| `bot_host/snapshots/unit_archive.py` | The archive of a unit: which files it holds, and how it is built, checked and unpacked. It knows no lock, no marker and no bucket. |
| `bot_host/cloud/cloud_snapshot.py`, `bot_host/cloud/cloud_maintenance.py`, `bot_host/snapshots/unit_maintenance.py` | [Snapshot a stopped Kubernetes unit](SNAPSHOTS.md#snapshot-a-stopped-kubernetes-unit) through a maintenance Pod: the host side, and the program in the Pod. That program also [fills the new volume](SNAPSHOTS.md#restore-into-a-fresh-volume-in-the-pod) of a restore. |
| `bot_host/cloud/cloud_restore.py` | [Check the last snapshot against a lost Kubernetes volume](SNAPSHOTS.md#check-a-snapshot-against-a-lost-kubernetes-volume). Read-only; restores nothing. |
| `bot_host/cloud/cloud_replace.py` | [Restore a lost Kubernetes volume](SNAPSHOTS.md#restore-a-lost-kubernetes-volume) from that snapshot into a new one, by hand, and discard a failed restore. |
| `bot_host/snapshots/unit_recovery.py` | [Put the missing unit of a stopped `process` host back](SNAPSHOTS.md#put-a-missing-unit-back) from its last idle snapshot. |
| `bot_host/snapshots/idle_snapshot.py`, `tests/test_idle_snapshot.py` | [Opt-in snapshot at every idle stop](SNAPSHOTS.md#snapshot-at-every-idle-stop) of a `process` or `kubernetes` unit, and its offline tests; those for Kubernetes are in `tests/test_cloud.py`. |
| `bot_host/snapshots/retired.py` | Sweeper that keeps the S3 prefixes of deleted Bots empty. |
| `bot_host/edge/unit_files.py`, `tests/test_unit_files.py` | Read what a Bot wrote for its owner from the directory of a local unit, without waking it and without following a link. The desk offers it as `/files` and `/file`. |
| `bot_host/units/runtime.py`, `unit/launch.py` | `BotSandboxRuntime` with `provision`, `attach_volume`, `resume`, `pause`, `destroy`, `status`; process and Docker backends. One-use boot permit, host attachment lock and inherited writer lock before `exec` of single-worker Uvicorn. |
| `bot_host/units/root_files.py`, `bot_host/units/containers.py` | File access in a unit root without following a link; the Docker command line with confirmed removals. |
| `unit/config.yaml`, `unit/extensions.json`, `unit/bot.py` | Required extension router, trusted lead middleware for persona, deterministic LangChain provider for event rules. Native tool-mode DeerMem plus read/write tools, optional catalog models, skills and approved read-only MCP tools. |
| `unit/items.py`, `tests/test_items.py` | [Items](#items): schema, transitions, limits and request keys in the unit database, and tests against a file and two real units. |
| `drills/demo.py`, `drills/crash.py`, `tests/test_control.py` | A–D, Gateway SIGKILL/replay matrix and offline controller tests including attempt exhaustion. |
| `drills/probe.py`, `drills/passive.py`, `drills/fixtures.py`, `unit/fixture.py` | Admission probes, gated model and passive extraction fixture. |
| `drills/shutdown.py`, `unit/shutdown_model.py` | Native graceful stop and reboot matrix, including overlapping extractions. Each case uses a private plugin copy under `.state-shutdown-*`. |
| `evidence/shutdown.jsonl`, `evidence/shutdown.patch` | Per-trial events and outcomes; proof-of-fix diff, not applied to the live snapshot. |
| `drills/browser.py`, `drills/browser.mjs`, `drills/hosted.html`, `drills/hosted.js` | Production UI on two loopback origins, HTTP ingress, Playwright and a local SDK receipt viewer. |
| `bot_host/units/cells.py`, `tests/test_cells.py` | Cell broker: DeerFlow's provisioner API over one AIO sandbox container per sandbox ID, at most four per unit, with isolation and lifecycle tests. |
| `tests/test_host.py` | Offline tests for hostile or broken units: planted links, slow requests, interrupted deletes. A slow catalog holds up only the command that needs it, and that command is checked again before it commits. |
| `bot_host/units/model_proxy.py`, `tests/test_model_proxy.py` | Host-side proxy that holds the model provider key. |
| `drills/model.py`, `drills/fake_provider.py` | A full turn through that proxy against a local OpenAI-compatible provider. |
| `drills/delete.py` | Delete a running, stopped and orphaned Bot. Check that a second Bot survives and an independent Classic Gateway retains exactly the same Run, messages and events for the same thread ID. |
| `drills/drain.py` | The S3 drain API in the idle path, against a DeerFlow revision that has it. |
| `bot_host/units/sentinel.py`, `tests/test_sentinel.py`, `drills/outbound.py` | Host-side broker for external writes with a per-resource fence, its offline tests and the drill with a real Gateway. |
| `drills/stale.py` | A Gateway that outlives its host in a turn that writes: the volume, the old key and the old boot ID at the next host. |
| `drills/cuts.py` | A consumer killed before admission, a Gateway killed at the first sign-in, one-shot alarms due during downtime or after restart, and on Docker a `docker run` client killed under a running unit. |
| `drills/durable.py` | The journal mode and synchronous level of four writer connections of a unit database (one of each pool, the checkpointer and the Store), with and without the setting. |

```text
.state*/control.db                         host only; mail, local replies, grants and external writes
.state*/units/<bot>.login                  generated local Gateway login, outside mount
.state*/units/<bot>.log                    native startup, run and shutdown diagnostics, outside mount
.state*/units/<bot>.lock                   host attachment lock, outside mount
.state*/units/<bot>.snapshot/              private copies during an opt-in snapshot, outside mount
.state*/units/<bot>/db/deerflow.db         Gateway only, SQLite
.state*/units/<bot>/home/                  DEER_FLOW_HOME including DeerMem and workspace
```

The host returns ingress ACK only **after** `BEGIN IMMEDIATE` commits the new tail and envelope together. `(bot, source, event_id)` deduplicates upstream retries. Expired alarms enter through the same helper in the transaction deleting the due pointer; for a cron, that transaction moves the pointer to the next match instead. The deadline of a [one-shot wait](#one-shot-waits) is an alarm too, and a matching webhook event deletes it in the transaction that accepts the event. An alarm is scheduled work, not a turn until it fires. Each tick gives every registration one worker. A delete can end on the thread of its worker during a tick, so the host reads the registration ID before and after it builds a worker and drops one whose registration has ended. The next tick starts the worker of a replacement, once the earlier worker has ended. Admission uses `require_agent_runs(request).for_plugin('bot-unit')`, stable thread `bot-<bot>` (`ext-…` for an [external conversation](#owner-and-external-conversations)), and key `<bot>/<seq>/<attempt>` starting at 1. Upgraded rows use attempt 0 for the legacy `<bot>/<seq>` key, even if import never committed; it counts as the first attempt. The host registers the first account of a unit, which is its administrator, and registration is off. No auth-disabled mode. Units from before 2026-12-24 have an open administrator claim: delete and register those Bots again. Readiness is polled, not guessed from a fixed delay.

The unit config sets `database.sqlite_synchronous: full`. The pinned Gateway enforces it at connection open. Before dispatch on every boot the host requires a `wal/full` report for application, synchronous agent, checkpointer and Store writers, including every additional reported connection. An absent, malformed, late or weaker report blocks delivery. Inspect `status` → `sqlite` while running. This checks the configuration of cooperating units, not hostile code. The check covers `deerflow.db`, not separate search caches, DeerMem files or the workspace.

The only dispatch candidate is `ack+1`. `imported` means at least one Run ID was durably correlated; `ack` means a successful response and simulated provider receipt committed, or the [failure text](#owner-and-external-conversations) of an external message with its reason. A crash before import replays `start`, after import it polls the stored ID. The consumer reads **Run-specific** messages, not the latest mutable thread state. `send_once` checks success, current Run, original route and immutable reply; it returns `accepted(provider_id)`, `rejected_before_send` or `unknown`. SQLite is the local provider, so reply and ACK are atomic. No external exactly-once claim.

One consumer SIGKILL or transport failure with confirmed Gateway exit gets one replay of the **same** attempt. That includes a consumer that is killed before it has read its job, or after the host stored the import. A successful reconnect to the same Pod does not use up that replay and is itself allowed once, so one queue head gets at most three deliveries of an attempt before the queue is held. A consumer that ends in another way holds the queue. A Gateway that dies while the host signs in for the first time leaves the Bot `blocked`; after a host restart the same account is used or created, and the message is delivered once. An automatic fresh attempt requires either `error/orphan_recovered` or `interrupted` with no stop reason matching the confirmed shutdown record for that Bot, sequence, attempt and Run. In either case, `control.db` archives the old ID in `orphans`, increments `mail.attempt` and clears its current ID atomically. Each such retry consumes one of three attempts and may repeat tool effects. Automatic retry stops at attempt three. Exhaustion, ambiguous failures and other terminal errors hold the queue in `blocked`, except that a Run of an external conversation that ended with `error` (not `orphan_recovered`) or `timeout` is settled with the failure text; restarting does not reset the budget. Inspect `status`, `receipt` and the unit's `.log` before operator reconciliation and service restart. Never infer failure from a timeout alone.

Idle means no more managed work. The host closes its own dispatch path, calls the DeerFlow drain API when the revision has one, stops the unit gracefully, waits for exit, then rechecks the durable queue. On Docker every stop also stops and removes the container of the current boot when Docker still lists it, because the exit of the `docker run` client is not the exit of the container. When a stop is not confirmed, the keys of the unit still end, and the host keeps the lease of the volume. Arrivals during drain are never sent to the closing Gateway. Without the drain API the host cannot assert global quiescence; `status` then shows `drained: null`. The CLI does not expose the browser or cell probes. Snapshots at an idle stop are [opt-in](SNAPSHOTS.md#snapshot-at-every-idle-stop) for the `process` and [Kubernetes](SNAPSHOTS.md#idle-snapshots-on-kubernetes) backends. No HA or autonomous host-loss recovery. The unit gets neither the model key nor the token files of grants. Mail, replies and the text of external writes are retained locally in plaintext. `delete` first fences the Bot in one `control.db` transaction: no ingress, alarm, dispatch or reply follows. It then ends the Gateway, removes the volume and login, checks for leftovers, and removes the catalog row last. An interrupted delete resumes at the next start. It does not cover backups outside the snapshot prefix of the Bot, or data that a model provider keeps. Do not manually replace an unreachable writer.

## Kubernetes sandbox

Experimental alternative to the local backends. Keep the controller and its private state directory on one trusted machine. Use a disposable namespace with enforced default-deny ingress and egress, including access to node metadata. Do not share its administration with tenants. The Gateway listens on Pod loopback only. The controller uses kubectl port-forward; no public Service, host model proxy or external write broker. Leave BOT_MODEL_API_KEY unset. Use synthetic data and the offline model.

After the Docker setup above, install kubectl and use the same stable kubeconfig for kubectl and the Python SDK. In the namespace, grant the controller get/create/delete/patch on Pods, get/create/delete on Secrets and PVCs, and get/create on pods/portforward. Cluster-wide, grant get on that namespace and on CSIDrivers, get/list on PVs, and list on VolumeAttachments. A denied read blocks the boot or the delete. [CLOUD.md](CLOUD.md#permissions) has the full table, the extra rights of the acceptance run and the upgrade note. Use a CSI StorageClass with Immediate binding, ReadWriteOncePod, Delete reclaim, external-provisioner deletion finalizers and filesystem support for fsGroup and SQLite locking. Each registration requests 10 GiB on first wake.

~~~sh
uv pip install --python .venv/bin/python -r requirements-cloud.txt
export BOT_KUBE_CONTEXT=lab BOT_KUBE_NAMESPACE=bot-lab BOT_KUBE_STORAGE_CLASS=exclusive-csi
export BOT_KUBE_IMAGE=registry.example.com/lab/bot-gateway:9332
docker build -f Dockerfile.cloud -t "$BOT_KUBE_IMAGE" .
docker push "$BOT_KUBE_IMAGE"
# Optional: configure before registration, not at delete time.
export BOT_SNAPSHOT_BUCKET=bot-lab-snapshots
.venv/bin/python host.py --root .state/cloud --backend kubernetes serve
~~~

Replace the example settings with your own; build for the cluster architecture. In terminal 2 use `bot() { .venv/bin/python host.py --root .state/cloud "$@"; }` and run the register/send/receipt sequence above. Check that idle removes the Pod and boot Secret but keeps the claim. A second wake should recall the first message. After host loss, an earlier Pod, Secret or open boot record blocks another boot and the delete until the old writer is proven stopped. Stop the host and follow [Recover after host loss](CLOUD.md#recover-after-host-loss). Never force-delete a Pod or strip finalizers to bypass a failed check.

For external snapshots, read `cloud_unit` from status. All epochs of one registration belong under `bots/<cloud_unit>/`, never under the reusable Bot name. Setting the bucket enables cleanup, not automatic backups. `BOT_SNAPSHOT_ON_IDLE=1` adds an [opt-in snapshot at every idle stop](SNAPSHOTS.md#idle-snapshots-on-kubernetes); it needs an image with the DeerFlow drain API, which the default revision lacks. To back up the volume of a stopped Bot, use the [manual snapshot command](SNAPSHOTS.md#snapshot-a-stopped-kubernetes-unit); it needs an image built from the current `Dockerfile.cloud`. To publish or restore a closed archive, see [Epoch snapshots](SNAPSHOTS.md). These operations additionally require s3:PutObject and s3:GetObject on the registration prefix. Stop external writers before requesting deletion and keep that prefix retired. Use host-side AWS credentials and region, optionally BOT_SNAPSHOT_ENDPOINT for an HTTPS S3-compatible service. The bucket must support ListBucket, ListBucketVersions, ListBucketMultipartUploads, AbortMultipartUpload, DeleteObject and DeleteObjectVersion. No bucket configured means no object cleanup.

Deletion waits for Pod, Secret, PVC and recorded PV removal, requires a full PV listing in which no claimRef names the PVC of this registration, aborts multipart uploads, deletes objects including versions and delete markers, then inventories again. Keep the same namespace identity, storage class, bucket and endpoint across restarts. If a claim is unbound, reclamation stalls, retention prevents deletion or an API is unavailable, inspect status and reconcile the provider first. For a PV without its PVC, follow [these steps](CLOUD.md#a-volume-is-left-without-its-claim). Repeat `bot delete heron` or restart the host. The route stays fenced until cleanup succeeds; check that status no longer lists the Bot. This verifies API-visible absence, not physical erasure, provider backups or replication targets.
