# A sleeping DeerFlow Bot, with no core patch

Local experiment for [DeerFlow #9332](https://github.com/bytedance/deer-flow/issues/9332). The controller, not the Gateway, stays awake. One managed route is a private conversation with one Bot. The fixture replaces the model provider and IM network only: the native Gateway, `lead_agent`, LangGraph execution, tools, checkpoints, run journal, local auth and DeerMem are real. No model or IM key required. **Use synthetic data on a trusted single-user development machine only.**

## Reproduce

Use a POSIX host with Git, `uv`, Python 3.12 (uv can install it), and optionally a local Docker daemon with bind-mount access to this directory. Run from this repository root. The first install needs network access for Python dependencies and image layers. No running DeerFlow stack or frontend is needed.

```sh
export DEERFLOW_SRC=/path/to/read-only/deer-flow-worktree
sh setup.sh docker                    # omit docker for process only
PYTEST_DISABLE_PLUGIN_AUTOLOAD=1 .venv/bin/python -m pytest -q test_control.py test_host.py test_model_proxy.py  # offline
.venv/bin/python -u demo.py process   # A, B, C and three D samples
.venv/bin/python -u demo.py docker    # same assertions, Linux container per boot
.venv/bin/python -u crash.py process  # K0–K3: Gateway SIGKILL and ordered replay
.venv/bin/python -u crash.py docker   # kill container PID 1, not the Docker client
.venv/bin/python -u probe.py          # separate negative control for S1/S3
.venv/bin/python -u passive.py        # S3: pending extraction at TERM vs KILL
.venv/bin/python -u shutdown.py process --drain-first  # T1–3, P1–3, CT, CP, P4
.venv/bin/python -u shutdown.py docker --drain-first      # T1, T2, P1, P2, P4
# Without --drain-first, shutdown.py asserts the old order and needs DEERFLOW_REV=41e7a836c…
.venv/bin/ruff check --isolated *.py unit
sh setup-browser.sh                  # S4 only: Node >=22, pnpm 10.26.2, Chromium
.venv/bin/python -u browser.py        # real Next UI + receipt viewer; regenerates evidence/
docker pull enterprise-public-cn-beijing.cr.volces.com/vefaas-public/all-in-one-sandbox:1.11.0  # S5, 12 GB
CELL_TESTS=1 PYTEST_DISABLE_PLUGIN_AUTOLOAD=1 .venv/bin/python -m pytest -q test_cells.py  # S5
.venv/bin/python -u demo.py cells     # A-D with the S5 backend
.venv/bin/python -u model.py process  # also docker, cells: a real model client, no provider key in the unit
.venv/bin/python -u delete.py process # also docker, cells: delete a running, stopped and orphaned Bot
git -C "$DEERFLOW_SRC" status --porcelain=v1
```

`setup.sh` uses `git archive` at `64c63b17dd4e060f3cb8dbc69d5476f9439329d1` (must exist locally), not a working-copy install. The snapshot is current `main` on 2026-12-23. The dated S1-S4, K0-K3 and SIGTERM results were measured on `41e7a836c`; their line numbers refer to that revision. `DEERFLOW_REV=41e7a836c246981df7ebd7d0ee2cc9156f782ae9` restores it. The unchanged `backend` and `contracts` snapshot, uv environment and all runtime writes stay here, ignored by Git. `Dockerfile` uses the same locked backend dependencies and mounts only this repo's `unit/` read-only and one Bot's writable root. No Docker socket inside the unit. Run without Python `-O`: acceptance checks are assertions.

Each demo prints the fresh `.state-demo-*` or `.state-crash-*` directory and leaves it for inspection. The drills use deterministic barriers, not races against arbitrary sleeps. See [local results, pre-fix reproduction and proposed host seams](RESULTS.md).

The drain drill needs the revision of [DeerFlow #9463](https://github.com/bytedance/deer-flow/pull/9463) until that is merged:

```sh
git -C "$DEERFLOW_SRC" fetch https://github.com/bytedance/deer-flow pull/9463/head
DEERFLOW_RUNTIME=.runtime-s3 DEERFLOW_REV=7ea1e916db2381fc8b7692efe7d10b538df2ea95 sh setup.sh
DEERFLOW_RUNTIME=.runtime-s3 .venv/bin/python -u drain.py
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
bot delete heron          # irreversible; repeat until status no longer lists it
```

To use a real model, set three variables for `serve`. The provider needs an OpenAI-compatible `/chat/completions` endpoint with tool calls. Without `BOT_MODEL_API_KEY` the unit uses the offline fixture model.

```sh
export BOT_MODEL_BASE_URL=https://provider.example/v1 BOT_MODEL=model-name
export BOT_MODEL_API_KEY="$(cat /path/to/key-file)"   # keep the key out of this repository
.venv/bin/python host.py --backend cells serve
```

The host removes the key from its own environment at the first start of a unit. `remember` and `recall` are commands of the fixture model only.

`--root .state-other` selects a different instance; put it before every command including `serve`. Use a short path for Unix sockets. Register only once per root; restart with the same backend. `remember` is a first-write demo command: on existing notes the native read-before-write guard can reject replacement. Other plain text is echoed. Feishu is the only chat integration, and it is optional. Stop before removing a disposable state directory, which also contains local access credentials and logs.

## Feishu

The host connects to Feishu; a unit never does. A private chat between one person and the app is one route, `feishu:<chat_id>`. Use an app that serves only this host.

1. In the Feishu developer console create a custom app and enable its bot.
2. Grant the permissions to read private messages sent to the bot (`im:message.p2p_msg:readonly`) and to send messages as the bot (`im:message:send_as_bot`).
3. Under event subscriptions choose the long connection and add `im.message.receive_v1`. The host must be running when you save this.
4. Publish a version of the app.

```sh
export FEISHU_APP_ID=cli_xxx
export FEISHU_APP_SECRET="$(cat /path/to/secret-file)"   # keep the secret out of this repository
.venv/bin/python host.py --backend cells serve
```

Send the bot a private message. Nobody owns that chat yet, so the host drops the message and prints `feishu: dropped om_… on feishu:oc_…: unknown route`. Register a Bot on that route and write again:

```sh
bot register heron feishu:oc_xxx
bot status               # outbound is null when no reply waits
```

`FEISHU_DOMAIN=https://open.larksuite.com` selects Lark. The host removes the secret from its environment at start. Only `serve` reads these variables; the tests and drills never connect to Feishu. The log line does not contain the message text.

**Inbound.** The host acknowledges an event only after `control.db` committed it. If the commit fails or the host is stopping, Feishu sends the event again, and the message ID deduplicates it. Group chats, messages from apps and non-text messages are dropped without an answer.

**Outbound.** A reply is committed first and sent afterwards, one request at a time per Bot in sequence order. An alarm on a Feishu route is answered in the same chat. Every request for one reply carries the same send ID, and Feishu keeps at most one message per send ID for one hour. The host records the start of a send before the request leaves:

- Feishu refused the request, or the connection was never made: the host retries with a delay that grows to 60 seconds. `status` shows the reason.
- The outcome is unknown (timeout, HTTP 5xx, host crash): the host repeats the request for 50 minutes. After that it holds the reply, because a repeat could arrive twice. Later replies of that Bot wait behind it.

```sh
bot outbound heron 3 retry   # send it again; accept a possible duplicate
bot outbound heron 3 sent    # treat it as delivered and continue
```

A reply above 100 KB is cut. `delete` stops replies in the same transaction that fences the Bot; a request already on the wire can still arrive, and messages that Feishu stores are not removed. Tested offline against a stand-in for the Feishu API and with the SDK's event dispatcher. The channel has not run against the real service yet.

## Ownership and recovery

| Files | Responsibility |
| --- | --- |
| `control.py` | One controller owns `control.db` via advisory lock, one serialized SQLite connection, WAL + FULL checked on open. Catalog, unique route, earliest pending alarm per Bot, ingress and reply stub. |
| `host.py`, `consumer.py` | CLI over private Unix socket, alarm tick, one serial pump per Bot, one subprocess per delivery attempt. The consumer gets session data on stdin, not argv. No direct unit DB access. |
| `runtime.py`, `unit/launch.py` | `BotSandboxRuntime` with `provision`, `attach_volume`, `resume`, `pause`, `destroy`, `status`; process and Docker backends. One-use boot permit, host attachment lock and inherited writer lock before `exec` of single-worker Uvicorn. |
| `unit/config.yaml`, `unit/extensions.json`, `unit/bot.py` | Required extension router, trusted lead middleware for persona, deterministic LangChain provider for event rules. Native tool-mode DeerMem plus read/write tools, no configured shell, MCP or external models. |
| `demo.py`, `crash.py`, `test_control.py` | A–D, Gateway SIGKILL/replay matrix and offline controller tests including attempt exhaustion. |
| `probe.py`, `passive.py`, `fixtures.py`, `unit/fixture.py` | Admission probes, gated model and passive extraction fixture. |
| `shutdown.py`, `unit/shutdown_model.py` | Native graceful stop and reboot matrix, including overlapping extractions. Each case uses a private plugin copy under `.state-shutdown-*`. |
| `evidence/shutdown.jsonl`, `evidence/shutdown.patch` | Per-trial events and outcomes; proof-of-fix diff, not applied to the live snapshot. |
| `browser.py`, `browser.mjs`, `hosted.html`, `hosted.js` | Production UI on two loopback origins, HTTP ingress, Playwright and a local SDK receipt viewer. |
| `cells.py`, `test_cells.py` | Cell broker: DeerFlow's provisioner API over one AIO sandbox container per sandbox ID, at most four per unit, with isolation and lifecycle tests. |
| `test_host.py` | Offline tests for hostile or broken units: planted links, slow requests, interrupted deletes. |
| `model_proxy.py`, `test_model_proxy.py` | Host-side proxy that holds the model provider key. |
| `model.py`, `fake_provider.py` | A full turn through that proxy against a local OpenAI-compatible provider. |
| `delete.py` | Deletion of a running, stopped and orphaned Bot next to one that must survive. |
| `drain.py` | The S3 drain API in the idle path, against a DeerFlow revision that has it. |
| `feishu.py`, `test_feishu.py` | Feishu long connection for inbound events and the outbox for replies; the host holds the app secret. |

```text
.state*/control.db                         host only; mail, replies and send receipts
.state*/units/<bot>.login                  generated local Gateway login, outside mount
.state*/units/<bot>.log                    native startup, run and shutdown diagnostics, outside mount
.state*/units/<bot>.lock                   host attachment lock, outside mount
.state*/units/<bot>/db/deerflow.db         Gateway only, SQLite
.state*/units/<bot>/home/                  DEER_FLOW_HOME including DeerMem and workspace
```

The host returns ingress ACK only **after** `BEGIN IMMEDIATE` commits the new tail and envelope together. `(bot, source, event_id)` deduplicates upstream retries. Expired alarms enter through the same helper in the transaction deleting the due pointer. An alarm is scheduled work, not a turn until it fires. Admission uses `require_agent_runs(request).for_plugin('bot-unit')`, stable thread `bot-<bot>`, and key `<bot>/<seq>/<attempt>` starting at 1. Upgraded rows use attempt 0 for the legacy `<bot>/<seq>` key, even if import never committed; it counts as the first attempt. The host registers the first account of a unit, which is its administrator, and registration is off. No auth-disabled mode. Units from before 2026-12-24 have an open administrator claim: delete and register those Bots again. Readiness is polled, not guessed from a fixed delay.

The only dispatch candidate is `ack+1`. `imported` means at least one Run ID was durably correlated; `ack` means a successful response and simulated provider receipt committed. A crash before import replays `start`, after import it polls the stored ID. The consumer reads **Run-specific** messages, not the latest mutable thread state. `send_once` checks success, current Run, original route and immutable reply; it returns `accepted(provider_id)`, `rejected_before_send` or `unknown`. SQLite is the local provider, so reply and ACK are atomic. On a Feishu route the reply then waits in the outbox, and `sent` in the receipt holds the Feishu message ID. No external exactly-once claim.

One consumer SIGKILL or transport failure with confirmed Gateway exit gets one replay of the **same** attempt. Only `error/orphan_recovered` permits a fresh attempt: `control.db` archives the old ID in `orphans`, increments `mail.attempt` and clears its current ID atomically. Three attempts total. Exhaustion, ambiguous failures and other terminal errors hold the queue in `blocked`; restarting does not reset the budget. Inspect `status`, `receipt` and the unit's `.log` before operator reconciliation and service restart. Never infer failure from a timeout alone.

Idle means no more managed work. The host closes its own dispatch path, calls the DeerFlow drain API when the revision has one, stops the unit gracefully, waits for exit, then rechecks the durable queue. Arrivals during drain are never sent to the closing Gateway. Without the drain API the host cannot assert global quiescence; `status` then shows `drained: null`. The CLI does not expose the browser or cell probes. No snapshots, HA or autonomous host-loss recovery. The model key and the Feishu app secret are the only external credentials, and both stay in the host process. Mail and replies are retained locally in plaintext. `delete` first fences the Bot in one `control.db` transaction: no ingress, alarm, dispatch or reply follows. It then ends the Gateway, removes the volume and login, checks for leftovers, and removes the catalog row last. An interrupted delete resumes at the next start. It does not cover backups, or data that a model provider keeps. Do not manually replace an unreachable writer.
