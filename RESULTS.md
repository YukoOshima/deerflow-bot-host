# Local evidence — DeerFlow #9332

2026-12-15, Apple M4 Pro, Darwin 27 arm64, Python 3.12.16 host, Docker Engine 28.3.0 linux/arm64. Unmodified DeerFlow `41e7a836c246981df7ebd7d0ee2cc9156f782ae9`, `deerflow-extension-api` 0.2.14. Commands and layout in [README](README.md). Local synthetic input only.

**Result:** A–D and K0–K3 pass on both backends. One key suffices for a **consumer** crash. After **Gateway** SIGKILL, reusing that key returned the orphan as an error: the old pump stalled, not silently ACKed. A new persisted attempt only for a proven orphan recovered all six interrupted turns; both already-successful turns reused their original Run. One local reply each, not exactly-once tool execution. The host can drain its managed queue, **not all native writers**. The negative control below admitted a second Run during host drain.

## K0–K3: Gateway SIGKILL and replay (2026-12-16)

After README setup, run from this repo. The baseline uses the actual controller, consumer and ledger from `8588ff8`, with the same instrumented fixture and runtime as the new drill. No attempt in its request means the original `<bot>/<seq>` key. The expected transport and terminal-error tracebacks in `--before` are from that old code. No checkout switch or DeerFlow patch.

```sh
old=$(mktemp -d "$PWD/.state-before-XXXXXXXX")
git archive 8588ff8 host.py consumer.py control.py | tar -xf - -C "$old"
cp -R crash.py fixtures.py runtime.py unit "$old"
ln -s "$PWD/.runtime" "$old/.runtime"
.venv/bin/python -u "$old/crash.py" process --before
.venv/bin/python -u "$old/crash.py" docker --before
.venv/bin/python -u crash.py process
.venv/bin/python -u crash.py docker
```

Each row starts empty. Sequence 1 is `remember cedar`; queue sequence 2 (`next`) **before** killing the Gateway. K0 holds the HTTP response *inside* `/admit` after `AgentRuns.start` and gates the first model call; the observer knows the ID from the native list but the consumer never receives it. K1 waits for committed import and the first model call. K2 gates the next model call after one tool result and verifies one fact and no file. K3 holds the import confirmation to the consumer until the Run is `success`, with fact and file present but no reply. Process exit −9; Docker `docker kill --signal=KILL` of the Gateway container, attached client exit 137. No timer decides when to kill.

The old pump first blocked on disconnect (tail/imported/ack `2/0/0` at K0, `2/1/0` elsewhere). Start a fresh pump on that ledger for baseline replay. The fixed pump confirms exit and reboots itself. On **both** paths the observer checks the original Run and effects after login, then explicitly calls the plugin with the same first key and input before normal replay. This extra probe covers even imported messages, where the consumer normally just polls. Every probe returned the **same ID, status and stop reason**, still one Run, **reused, no new worker**. The original ID logged `streaming with modes` exactly once across both boots. The public return does not expose creation flags; see the source path below.

`E` = `error/orphan_recovered`, `S` = `success/null`. Marks are `tail/imported/ack` after replay. Run lists count only sequence 1. Every completed row also has one later successful Run for sequence 2, accepted in order `[1, 2]`; stalled rows have zero replies and no second turn. Effects are fact count / file text after the fix.

| Backend | Cut | Restart & same key | Before: phase, marks, Runs | After: phase, marks, Runs | Effects |
| --- | --- | --- | --- | --- | --- |
| process | K0 | E, reused | blocked 2/1/0 E | idle 2/2/2 E→S | 1 / File entry: cedar |
| process | K1 | E, reused | blocked 2/1/0 E | idle 2/2/2 E→S | 1 / File entry: cedar |
| process | K2 | E, reused | blocked 2/1/0 E | idle 2/2/2 E→S | 1 / File entry: cedar |
| process | K3 | S, reused | idle 2/2/2 S | idle 2/2/2 S | 1 / File entry: cedar |
| docker | K0 | E, reused | blocked 2/1/0 E | idle 2/2/2 E→S | 1 / File entry: cedar |
| docker | K1 | E, reused | blocked 2/1/0 E | idle 2/2/2 E→S | 1 / File entry: cedar |
| docker | K2 | E, reused | blocked 2/1/0 E | idle 2/2/2 E→S | 1 / File entry: cedar |
| docker | K3 | S, reused | idle 2/2/2 S | idle 2/2/2 S | 1 / File entry: cedar |

Raw excerpts (baseline first, then fixed):

```text
RuntimeError: Run 443a6781-b2d4-42b4-92bf-863eff18d9ac stopped: error
process K0 restart=error/orphan_recovered same_key=reused phase=blocked marks=(2, 1, 0) stalled
docker K1 restart=error/orphan_recovered same_key=reused phase=blocked marks=(2, 1, 0) stalled
process K3 restart=success/None same_key=reused phase=idle marks=(2, 2, 2) ack_order= [1, 2] runs= ['success'] facts= 1 file= File entry: cedar reply= Heron: memory_add: {"fact_id": "fact_46168886", "status": "added"} | write_file: OK
process K2 restart=error/orphan_recovered same_key=reused phase=idle marks=(2, 2, 2) ack_order= [1, 2] runs= ['error', 'success'] facts= 1 file= File entry: cedar reply= Heron: memory_add: {"error": "Duplicate fact"} | write_file: OK
docker K2 restart=error/orphan_recovered same_key=reused phase=idle marks=(2, 2, 2) ack_order= [1, 2] runs= ['error', 'success'] facts= 1 file= File entry: cedar reply= Heron: memory_add: {"error": "Duplicate fact"} | write_file: OK
docker K3 restart=success/None same_key=reused phase=idle marks=(2, 2, 2) ack_order= [1, 2] runs= ['success'] facts= 1 file= File entry: cedar reply= Heron: memory_add: {"fact_id": "fact_0589df86", "status": "added"} | write_file: OK
```

**What reproduced from #9332:** kevinisbest's Gateway behavior, yes. A silent drop **only if** the caller ACKs that error, not what this prototype did. At `8588ff8`, `consumer.py:32` raised on the terminal error, `host.py:56` held the sequence and `host.py:73` set `blocked`. No lost or duplicate local reply. Pinned source references below are relative to `.runtime/backend/`:

1. `app/gateway/deps.py:1197` calls startup reconciliation. `packages/harness/deerflow/runtime/runs/manager.py:46` names the reason, `:2959` claims the orphan and `:2975` sets error. `packages/harness/deerflow/persistence/run/sql.py:1082` updates active expired/null-lease rows without clearing the key; `persistence/run/model.py:88` makes it unique. Same-key conflict at `persistence/run/sql.py:1262` maps back to that record at `runtime/runs/manager.py:2596` (short paths under `packages/harness/deerflow/`).
2. `app/gateway/extension_agent_runs.py:387` scopes the plugin key, `routers/thread_runs.py:1378` calls `start_run`, `services.py:2641` calls `start_run_reporting_reuse`. For this ordinary input `services.py:3436` checks reuse, `:3475` returns `RunStart(record, created=False, reused=True)` before worker construction `:3483` and task attachment `:3514` (not `:3441` / `:3240`). Compare `app/gateway/coordination_workers.py:610` for orphan detection and `extension_agent_runs.py:652` for attempt-keyed wakeups, not `coordination_workers.py:313`. Worker log marker: `packages/harness/deerflow/runtime/runs/worker.py:1799`.
3. **Host seam:** `packages/extension-api/deerflow_extension_api/agent_runs.py:54` and `app/gateway/extension_agent_runs.py:47` already expose `stop_reason`; the HTTP response includes it at `app/gateway/routers/thread_runs.py:567`. No need to guess from error text. But `services.py:2653` returns only the record. Reproduce with either `crash.py` command: the same-key probe has to compare IDs. Optional API: expose `AgentRuns.start_reporting_reuse(...) -> {run, created, reused}` forwarding the per-request result, not the shared flag (`services.py:2608`). Keep failed keys immutable; no implicit retry. The host can already recover here without that change.

**Limits:** Only `error/orphan_recovered` rotates a key. The controller stores the old ID and next attempt in one transaction; after three attempts the queue stays blocked across restart. Non-orphan errors, interruptions, a live but unreachable writer and ambiguous results do not authorize a new Run. This is single-worker SQLite with retained storage, not host loss or rollback. K2 performed `memory_add` twice: one persisted `Notebook preference: cedar`, then `Duplicate fact` from normalized-content checking (`packages/harness/deerflow/agents/memory/tools.py:158`). Only the replacement wrote the file. Tool execution is **at least once**, not exactly once. Arbitrary effects need stable logical effect IDs across attempts and atomic sink-side deduplication with the write (or a transactional outbox plus an idempotent receiver). One local ACK does not deduplicate thread history or external providers.

**Regression rerun:** `demo.py process` and `demo.py docker` each passed with 7 successful Runs, including C's identical ID across consumer PIDs. `probe.py` passed (21 Runs, tail 1) in six of six consecutive isolated runs after one correction to the probe itself. Before it, one of two isolated runs failed: the retry was posted as soon as the cancelled Run read `interrupted`, and the Gateway answered HTTP 409 “already has an active run” because the thread's active slot was not yet released. That race was in `probe.py` since `8588ff8`, not introduced here. The probe now repeats the retry while it gets that 409 and still requires exactly one new Run; three of the six runs hit the window once. `passive.py` retained one fact for TERM and none for KILL. `test_control.py` 15 passed offline; with `test_cell.py` 17 passed. `ruff check --isolated *.py unit` passed. Reran `browser.py` because the ledger, runtime and model fixture changed; isolated copy of the existing build, 422 requests, no crossed endpoints or foreign writes, one hosted Run. Earlier S4 evidence below is unchanged.

## Acceptance output

`.venv/bin/python -u demo.py process` (excerpt)

```text
A Heron: memory_add: {"fact_id": "fact_daee6193", "status": "added"} | write_file: OK
A idle -> stopped; db and workspace retained
A awake Heron: memory_search: Notebook preference: ead6b4f11e | read_file: File entry: ead6b4f11e
B draining ingress + redelivery: tail=3 ack=2
B Heron: in flight boots=3 total_runs= 3
C SIGKILL pid=57403 created=13452f29-fca5-486a-8794-b42a63a8ab80 import=ack=3
C restarted pid=57404 same_run=13452f29-fca5-486a-8794-b42a63a8ab80 total_runs=4
C Heron: restart consumer {'bot': 'heron', 'route': 'chat', 'tail': 4, 'imported': 4, 'ack': 4, 'alarm': None}
PASS runs= 7 {'bot': 'heron', 'route': 'chat', 'tail': 7, 'imported': 7, 'ack': 7, 'alarm': None}
```

`.venv/bin/python -u demo.py docker` (excerpt)

```text
A Heron: memory_add: {"fact_id": "fact_bf4d96aa", "status": "added"} | write_file: OK
A idle -> stopped; db and workspace retained
A awake Heron: memory_search: Notebook preference: dd4ad017ac | read_file: File entry: dd4ad017ac
B draining ingress + redelivery: tail=3 ack=2
B Heron: in flight boots=3 total_runs= 3
C SIGKILL pid=58513 created=64930ec7-0db0-4aaf-8738-408b0ef9c9d8 import=ack=3
C restarted pid=58514 same_run=64930ec7-0db0-4aaf-8738-408b0ef9c9d8 total_runs=4
C Heron: restart consumer {'bot': 'heron', 'route': 'chat', 'tail': 4, 'imported': 4, 'ack': 4, 'alarm': None}
PASS runs= 7 {'bot': 'heron', 'route': 'chat', 'tail': 7, 'imported': 7, 'ack': 7, 'alarm': None}
```

The CLI alarm smoke test also woke a stopped process: `alarm bird later 16 recall` returned `Heron: memory_search: Notebook preference: cedar | read_file: File entry: cedar` on the second receipt, final `tail=imported=ack=2`, no remaining alarm. Offline tests: `PYTEST_DISABLE_PLUGIN_AUTOLOAD=1 .venv/bin/python -m pytest -q test_control.py` → `6 passed`. `.venv/bin/ruff check --isolated *.py unit` → `All checks passed!`.

After both runs, `git -C "$DEERFLOW_SRC" status --porcelain=v1 | wc -l` → `0` at the pinned revision. Both Gateway logs recorded six completed shutdown memory flushes. No `bot-unit-*` container remained.

## D: cold response and active memory

| Backend | Three ingress → reply times (s) | Median (s) | Three RSS samples (MiB) | Median (MiB) |
| --- | --- | ---: | --- | ---: |
| Process | 8.182, 7.708, 6.516 | 7.708 | 297.3, 297.1, 297.0 | 297.1 |
| Docker | 11.552, 11.130, 11.783 | 11.552 | 308.5, 308.4, 274.2 | 308.4 |

Each trial starts after confirmed exit with the volume retained. A new `ping` includes durable ingress, wake, Gateway imports/startup, readiness, local login, consumer launch, native Run, reply polling and commit. First **reply**, not token latency; no model network, package install, image pull/build or intentional idle delay. Samples are post-response resident sets (`ps -o rss=` on macOS, `/proc/1/status` VmRSS in Docker), not peak, PSS, VM cost or total container charge. One active Gateway; warm OS caches, no concurrency normalization. Treat as a local baseline, not a capacity prediction.

## Host seams and limits

Paths below are relative to the pinned DeerFlow source unless noted. S2 is a configuration/code finding. S3–S5 use disposable local units, not production traffic. All probe scripts and logs linked here are in the prototype repository.

### S1 — launcher works locally; no exclusive-disk claim

Reproduce: `.venv/bin/python probe.py` prints `S1 second managed attachment refused`; `test_volume_fence_and_destroy` also rejects deletion while a writer holds the lock. `unit/launch.py` consumes a per-boot permit under `flock`, passes the open descriptor through `exec`, then starts the only managed Gateway. Its startup migrations run inside this lifetime: `backend/app/gateway/deps.py:971` → `backend/packages/harness/deerflow/persistence/engine.py:280` → `bootstrap_schema`. No separate migration command or host write to `deerflow.db` is used.

This is cooperation, not fencing. An independent DB client or external migration tool is not forced through the launcher. Docker bind mounts are not exclusive volumes, and host vs guest locks do not establish distributed ownership. A lost controller must not be assumed to imply dead storage writers. Keep exclusive attach and proven detach in the runtime/backend. **No core change required here**; if independent writer entry points must be supported, add one optional fail-closed pre-open lease context shared by bootstrap, migrations and live writers, held to final close.

### S2 — SQLite policy is not uniform

Reproduce from this repo after setup:

```sh
cd .runtime/backend/packages/harness/deerflow
rg -n 'PRAGMA (journal_mode|synchronous|busy_timeout)' persistence/{engine.py,agents/sql.py,migrations/env.py}
rg -n 'from_conn_string|PRAGMA' runtime/{checkpointer,store}/async_provider.py
rg -n 'sqlite_dir|synchronous' config/database_config.py
```

ORM and sync agent writers explicitly use `synchronous=NORMAL`; migration connections set a busy timeout. Saver/store create their own connections. No common enforced and verified FULL policy. Querying another SQLite connection would **not** measure the writers' per-connection setting. Only `control.db` has verified WAL + FULL here. Propose optional `database.sqlite_synchronous` with unchanged default, shared per-writer setup plus read-back of WAL and requested synchronous mode (including migrations and saver/store), fail startup on mismatch. Test actual connections, not a later reader.

### S3 — managed admission and completion visibility

Reproduce: `.venv/bin/python -u probe.py`. One disposable process Bot, one managed turn. Hold B's `before_stop` barrier throughout the matrix, not just until the first HTTP response. A native client has the owner's normal cookies and CSRF token, **not** `x-boot`. `/health/ready` still says `ready`. `T` = `/api/threads/bot-heron/runs`, `R` = an existing Run ID. Every row below is a live POST during `draining`.

| Route / input | Observed | Admission effect |
| --- | --- | --- |
| `T`, `T/stream`, `T/wait` | 200 each | One distinct successful Run each; stream `Content-Location` verified. |
| `T/resume`; `T` with `command.resume` but no pause | 405; 409 | No standalone resume handler; no resumable pause. Neither adds a Run. |
| `T`, `T/stream`, `T/wait` with `command.resume` | 200 each | Each resumes a **fresh** static breakpoint in a new successful Run. Setup Run reports success but checkpoint `next` contains `model` after `interrupt_before: [model]`. |
| `/api/runs/stream`, `/api/runs/wait`, no thread | 200 each | Auto-thread execution; both returned their fixture answer, outside the count for `bot-heron`. |
| Same two routes, `config.configurable.thread_id=bot-heron` | 200 each for ordinary input **and** `command.resume` | Four new successful Runs plus two breakpoint setup Runs. |
| `/api/runs` | 404 | No bare stateless create. |
| `T/R/inputs` during gated model call | 200 for JSON steer, JSON queue, multipart queue with `sample.txt` | All three applied. Steer feeds the running turn; the queues dispatch two new successful Runs after the gate opens. |
| `T/R/inputs/{id}/retry` after cancelling another gated Run with pending queue | 200 twice | First user retry starts one successful Run; second returns that same ID. Cancel itself returned 202, then `interrupted`. A retry sent before the thread slot is released gets 409 and creates nothing. |
| `T/R/stream` (existing Run, no action) | 200 | Joins, **not** a creation path. |

The same-thread list grew from 1 to **21** (3 ordinary + 5 breakpoint pairs + 2 stateless reuse + 2 gated parents + 2 automatic children + 1 retry). The host tail stayed **1**. This scopes the inventory to native thread/stateless Run admission and interactive inputs, not unrelated scheduler, channel, approval-decision or plugin APIs. See `backend/app/gateway/routers/{thread_runs,runs}.py`, `services.py:2827`, `run_inputs.py:277`. Closing just the three thread create variants would leave direct and deferred admissions.

**Passive memory:** `.venv/bin/python -u passive.py` starts a fresh Gateway for each signal. `memory.mode=middleware`, 300 s debounce, default 30 s shutdown budget. A normal successful HTTP turn says “I prefer cedar notebooks”; the deterministic extraction model returns one fact only for a memory prompt containing that preference. No memory tools or direct queue inserts. The test requires the native `queue size: 1` log, no processing yet, `/api/memory` empty and elapsed time <30 s. It compares the **first boot log before reboot**, then checks the same Run and facts after re-login without another turn.

```text
S3 draining runs= 21 tail=1
term pending=1 before=[] flush= True restart= ['User prefers cedar notebooks']
kill pending=1 before=[] flush= False restart= []
```

SIGTERM reached `backend/app/gateway/app.py:314`: `shutdown_flush` processed the pending item early (`1 succeeded, 0 failed`) and logged completion. SIGKILL (exit −9) bypassed lifespan cleanup: no processing or flush line, pending extraction lost on reboot **despite** the persisted Run. This does not rule out re-extraction from history on a later turn. Graceful flush is bounded, not a durability guarantee on timeout or model failure. `AgentRuns.get/wait` is per Run, not a pre-stop certificate for both Runs and background work.

Propose an optional lifecycle handle: atomic `begin_drain()` closing all Run admission paths, `drain_status()` reporting accepting/active Runs/pending memory writes/flush errors, and `wait_drained(deadline)` with explicit timeout. Existing readiness is enough to boot. Separately, `extensions/isolation.py:325` under the harness invokes the original request in observed plugin hooks. A `registry.middlewares` model wrapper calling `handler(request.override(...))` did not inject the persona in this experiment. This is intentional observational isolation; the trusted `extensions.middlewares` configuration works. Do not turn observational hooks into admission gates.

### S4 — real Chromium, two origins and receipt reconnect

Reproduce after setup: `sh setup-browser.sh && .venv/bin/python -u browser.py`. Node 25.9.0, pnpm 10.26.2, Next 16.4.5 production build (Pagefind scanned 137 HTML files), Playwright **1.62.1**, Chromium headless **151.0.7922.34**, LangGraph JS SDK **1.6.0**. Source snapshot under `.runtime`, unmodified. Two independent authenticated process Gateways use the same offline model, different users and identical thread ID `same`. “Classic” is the control endpoint, not a second frontend build.

**Native:** yes with separate ingress origins and full navigation; **not** an in-place Bot selector. Both origins serve the same production frontend, each proxying `/api/*` to one Gateway and rewriting `/api/langgraph/*` to `/api/*`. `127.0.0.1` and `localhost` also separate host cookies (ports alone would not). A single Chromium tab navigates classic → unit → classic, submits a different turn through the real composer each time, checks the in-flight pointer against the SSE response and waits for rendered reply and pointer removal. No mocked API responses or client patch. Instrumentation records Web Storage operations, not values other than synthetic identifiers.

| Visit | Browser requests | Of which API | Web Storage mutations | `sessionStorage['lg:stream:same']` during reply (prefix) |
| --- | ---: | ---: | ---: | --- |
| Classic | 136 | 63 | 15 | `2f7f5f96` |
| Unit | 143 | 69 | 14 | `77df33f3` |
| Classic again | 135 | 63 | 9 | `e3bb2c11` |

[All 414 request events](evidence/requests.jsonl) (method, source, target, pathname, status when observed; 195 API, 3 stream POSTs all 200). **0 cross-endpoint** by initiating origin (Referer or frame; explicit navigations use intended destination). **6 switch-window overlaps**: classic still called classic after navigation to unit was requested, before that page took over. Counting these as wrong-destination traffic would conflate timing with origin. 13 requests have no observed response status at navigation/close. Counts are a sample, not fixed test expectations.

[Storage evidence](evidence/native.json): **0 foreign-identifier writes** in 38 mutations (27 sets, 11 removals). Check keys and values for the other endpoint's known user/Run UUIDs, and `lg:stream:same` for the exact current Run. All three pointers absent before and after. Local keys include `deerflow.features.agents_api` and `deerflow.preferences.<user>`; draft, artifact and pending preference keys also appear in the log. Cache Storage and IndexedDB lists were empty. This is not a scan of transient React objects or a proof about arbitrary cached bytes. `frontend/src/core/config/index.ts:11` and `:21` use environment/origin; `frontend/src/core/api/api-client.ts:480` and `:658` cache only static/mock/default; `frontend/src/core/threads/hooks.ts:522` keys by thread alone. Same-origin live switching would need endpoint-scoped clients, queries and stream pointers. The experiment relies on browser origin isolation and full page loads instead.

**Hosted:** [viewer](hosted.js) and [request log](evidence/hosted.json). The host records an ingress and native create ID in `Control`, projects only thread and Run from the receipt mapping, and serves it at `/receipt`. Creation explicitly requests `messages-tuple` and `on_disconnect=continue`; ordinary plugin `AgentRuns.start` defaults to `values`, so this is a separate native HTTP admission, not a claim of token chunks from the existing IM route. The browser only joins. With the provider blocked after `Heron: `, reload destroys the first connection. The page restores partial text and cursor from session storage and calls SDK `runs.joinStream` again. Two GETs, both 200, same Run `197afc06-f529-422e-959a-87926346255b`, `Last-Event-ID: -1` then `1797341164422-2`. Release only after the second request. Final text exactly `Heron: hold-hosted`; one successful Run, no duplicated prefix. This tests live bridge replay across browser disconnect, not Gateway restart or expired replay recovery.

### S5 — independent Docker exec cells

`PYTEST_DISABLE_PLUGIN_AUTOLOAD=1 .venv/bin/python -m pytest -qs test_cell.py test_control.py` (local non-root Docker host):

```text
Gateway PID 1: /unit/db/deerflow.db open, BOT_SESSION set
own=rw db=ENOENT secrets=absent outbound=ENETUNREACH sibling=ENOENT other_unit=ENOENT
cleanup: removed 2+1 cells and workspaces, other unit survived first deletion
8 passed in 70.90s (0:01:10)
```

Negative control: the normal Docker Gateway mounts writable `/unit`. After a real Bot `remember cedar` turn, `/proc/1/fd` resolves to the readable SQLite file; a process in that container also has `BOT_SESSION`. No credentials or DB contents logged. Dropping capabilities on the Gateway alone does not separate tools from that data.

`DockerRuntime.start_cell` delegates to [cell.py](cell.py) under the attachment lease. Three distinct cell IDs for two threads in one unit and the same thread in another. Each has exactly one bind: `home/users/<owner>/threads/<thread>/user-data/workspace` → `/workspace` (no recursive submounts). `python:3.12-slim-bookworm`, `501:20` here, read-only root, zero effective capabilities, no new privileges, `network=none`, PID/CPU/memory limits. No Docker socket, Gateway environment or unit root passed. [pytest](test_cell.py) runs the Python sample inside the cell: own marker readable, output persisted, foreign paths absent, secrets absent from both child and PID 1 environments, IPv4 route table empty and numeric TCP connect to TEST-NET refused locally. Peer markers are positively readable in their own cells. Destruction removes and rechecks unit-labelled containers before deleting bind sources, even from a fresh runtime object; a different unit remains usable. No `bot-cell-*` or `bot-unit-*` container remained.

Boundary: local serialized, trusted provisioning of real, non-symlink directories. Not proof against hostile host-side mount races, a compromised Gateway, kernel escapes, or workspace content relayed by another actor. The prototype is an explicit host execution API, not a replacement for all native tools; do not fall back to Gateway-local code execution. No core changes.
