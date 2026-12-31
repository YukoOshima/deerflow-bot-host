# Local evidence — DeerFlow #9332

## Queue and stream recovery (2026-12-27)

The process Host restart regression crosses two boundaries (after Gateway creation but before import, and after import) with two stop modes (hard stop and graceful Gateway exit simulating the Pod path). In all four cases the original Run was recovered by ID, the first turn finished on attempt two and the next on attempt one. The hard-stop path reported orphan recovery; the graceful path reported interruption without a reason. Control tests reject a stale marker, a new active admission and explicit cancellation reasons.

The loopback cloud test cuts one or two consecutive status reads with a real consumer and simulated port-forward. Both cases finish the original Run on attempt one. A replacement Pod UID blocks reconnect and eviction. These tests do not exercise actual kubectl networking, scheduling or storage detach. The shutdown tests cover interruption before the consumer starts, shutdown before tunnel failure and shutdown during reconnect. Only observed active Runs recorded a shutdown marker. The reconnect test checks the deadline sent to the replacement consumer. Clock tests verify that the final read retrieves a completed reply but never restarts polling for a running turn. They also cover a status read, or its retry, that fails across the deadline: one final five-second read returns a completed or terminal Run and holds a running one. Combined-failure tests kill a consumer before or after a successful reconnect and finish the original Run without a new admission. Shutdown during that reconnect still records the active Run. A second crash or a second lost tunnel holds the queue.

A separate process Gateway run with a loopback model held for 155 seconds stayed on attempt 1 with no acknowledgement at both 91 and 151 seconds. It completed at 155.19 seconds with one model request, one successful Run and tail = imported = ack = 1. Mixed string/text-block and string-only lists both saved the full reply on the first attempt. The shutdown test holds the provider, gives the host one second of grace, then reopens the ledger to verify the original Run ID, attempt and queue order. This checks durable state, not an exactly-once guarantee for external tool effects.

The process Gateway and a loopback model fixture emitted 600 text chunks before completion. A late JavaScript SDK subscriber through the desk received a partial suffix while the model was still held open. Disconnecting the viewer and releasing the provider left all 600 chunks in the saved reply. The consumer tests separately use a simulated clock and structured blocks to verify a successful reply after 601 seconds through the SQLite receipt.

The process crash drill passed K0–K3 with acknowledgements in order. The separate drain drill on DeerFlow fc42f0ca7 rejected all 13 new admissions, then recovered the stored memory and both ordered deliveries after SIGKILL. This is an opt-in runtime snapshot, not evidence that the default runtime implements drain.


## Local Bot desk (2026-12-27)

Chromium against a process host with a fresh control directory created two Bots and submitted cedar and birch before either replied. Both native Runs succeeded and both ledgers reached tail = imported = ack = 1. Switching back and reloading preserved the first selection and showed only its own turn. The separate Classic link target was checked, not a live Classic session. The six offline suites above now pass 118 tests, including a history limit, route isolation and hiding history as soon as deletion begins.

## Kubernetes and object cleanup (local verification)

With Python 3.12, install requirements-cloud.txt plus `moto[s3]==5.2.7`. Run:

~~~sh
PYTEST_DISABLE_PLUGIN_AUTOLOAD=1 .venv/bin/python -m pytest -q test_control.py test_host.py test_model_proxy.py test_sentinel.py test_object_store.py test_cloud.py
~~~

286 passed on 2026-12-27, run as separate parts of these suites. The Kubernetes SDK talked to a loopback API fixture; port-forward was mocked. Tests cover boot, pause, orphan deletion, ownership mismatch, namespace replacement and a PV that outlives its claim. Moto simulated a versioned bucket with an incomplete upload, a delete marker and a neighbouring prefix. A rejected batch left the route fenced; restarting with the original target cleared the retired prefix and preserved the neighbour.

The cloud image also started locally under UID 10001 with a read-only root, temporary writable mounts, no network and all capabilities dropped. Gateway readiness returned HTTP 200 inside the container. This does not test a real scheduler, port-forward, CSI detach/reclaim or a provider bucket.

### Host-loss fence and manual release (2026-12-27, offline)

~~~sh
PYTEST_DISABLE_PLUGIN_AUTOLOAD=1 .venv/bin/python -m pytest -q test_cloud.py
~~~

142 passed. The tests drive the Kubernetes SDK against a loopback API fixture that plays the scheduler, the kubelet and the attach controller. Port-forward is mocked and Moto simulates the bucket. They cover:

- **Stop evidence:** a Pod that is missing, still running, on a silent node, ended as unknown, or reported with an incomplete, duplicated or malformed status does not count as stopped.
- **Boot record:** a wrong type, a contradiction, an unknown form of evidence or another volume blocks boot, delete, `inspect` and `release`, and leaves the file and the claim in place. Settled records and a Pod from before the upgrade still pass.
- **Release:** it needs the exact boot and node, a Pod that is being deleted and a volume with no attachment. A Pod that appears after a release needs its own evidence.
- **Exclusive attach:** a volume that is missing or malformed on the second read, a driver without an attach step, and a denied or malformed attachment list block the boot.
- **Acceptance script:** a rehearsal against the same fixtures passes all six steps. Unmarked, used or unconfirmed targets are refused.

**Not shown:** nothing here ran against a real cluster, scheduler, kubelet, CSI driver, node failure or provider bucket. The fixture returns the answers that this code expects from Kubernetes, so these tests check the decisions of the host, not the behavior of a cluster. The [acceptance run](CLOUD.md#acceptance-run) is still open, and it does not break a node either.

### Native Gateway through idle snapshot, loss and restore (2026-12-28, offline, opt-in)

DeerFlow `f9eb28dd961fd91c006f0fa269e6cb0d63c55195`, commands in [SNAPSHOTS.md](SNAPSHOTS.md#native-gateway-in-the-cloud-path). 1 passed in 27 seconds, from the `setup.sh` snapshot and from a checkout of that revision. Both runs were in a macOS sandbox that denied every connection except loopback and every write to the checkout.

- **Drain:** all three idle stops ended with `drained`. After each, the Gateway reported that it accepts no work and answered a late admission with 503. On the first stop the memory was empty before the drain and held the extracted fact after it, before any upload and before `SIGTERM`.
- **Snapshot:** every epoch was stored through a maintenance Pod after the Gateway had really exited with 0 or 143.
- **Loss and restore:** with the claim, the volume object and the directory gone, the next message blocked the Bot without using an epoch. The restore of epoch 2 registered a new volume, and epoch 3 answered that message from the restored memory and file.
- **Delivery:** the three events, sent again after the restore, kept their numbers and receipts. The native database held exactly their three successful Runs, each on attempt 1.

Negative controls, not in the repository: a drain that only claims `drained`, a Gateway ended with `SIGKILL` and a second admission of the restored turn each made the test fail.

**Not shown:** a real cluster, CSI driver, image, port-forward or provider bucket, as above. The host was closed in an orderly way before the restore, and the volume was lost while the Bot slept. The default DeerFlow revision still has no drain API, so there the idle snapshot of a `kubernetes` unit is skipped as before.

2026-12-15, Apple M4 Pro, Darwin 27 arm64, Python 3.12.16 host, Docker Engine 28.3.0 linux/arm64. Unmodified DeerFlow `41e7a836c246981df7ebd7d0ee2cc9156f782ae9`, `deerflow-extension-api` 0.2.14. Commands and layout in [README](README.md). Local synthetic input only.

**Result:** A–D and K0–K3 pass on both backends. One key suffices for a **consumer** crash. After **Gateway** SIGKILL, reusing that key returned the orphan as an error: the old pump stalled, not silently ACKed. A new persisted attempt only for a proven orphan recovered all six interrupted turns; both already-successful turns reused their original Run. One local reply each, not exactly-once tool execution. The host can drain its managed queue, **not all native writers**. The negative control below admitted a second Run during host drain. **Graceful SIGTERM can also lose a successful native Run's queued extraction** during another extraction's flush. No successful `memory_add` disappeared.

## SIGTERM during a Run

**Defect (2026-12-16).** The claimed order is real. The decisive case is **P4, during flush, not after close**. The six single-turn cuts and idle controls alone would miss it. The Gateway accepts a passive update, commits Run success, then exits with that update still waiting. No timeout or failed model call is required. DeerFlow's own comment at `app/gateway/app.py:1109–1115` already describes this window as best-effort, so this is a known limitation made reproducible with a tested fix, not a previously unknown bug. The accompanying warning says the flush “did not finish within 30.0s” although it returned in well under a second with a new item pending. This warrants a shutdown fix independent of the S3 admission API. It is not evidence that Run success generally promises extraction, or that a fact already written to disk was deleted.

```sh
.venv/bin/python -u shutdown.py process P4   # minimum; asserts loss on the pin
for trial in 1 2 3 4 5; do
  .venv/bin/python -u shutdown.py process &&
  .venv/bin/python -u shutdown.py docker &&
  .venv/bin/python -u shutdown.py docker T3 P3 CT CP || exit 1
done
```

**Final series:** five consecutive isolated invocations of each command, 45 process and 45 Docker cases. Separate runs of the commands could overlap; no volume, plugin copy or Gateway shared. Each cell below was consistent **5/5**. Times are min–max seconds from stop request to reap, not a performance comparison. All clients saw HTTP 200, no client error. `end` = clean SSE, `pending` = detached JSON, `wait` = completed JSON; no stream on the latter two. `S` = `success/null`, `I` = `interrupted/null`, `E` = `error/orphan_recovered` (status/stop_reason after restart). Process return −15; Docker 0, no forced kill in these trials. Uvicorn re-raises captured signals after lifespan (`server.py:322–339`); the PID 1 log can continue beyond `Finished server process`.

| Cut | Client | Restart process / Docker | `memory_add` recorded / model result | Facts after restart | Process s | Docker s |
| --- | --- | --- | --- | --- | --- | --- |
| T1 | end | S / S | success / added + ID | Notebook preference: cedar | 0.477–0.526 | 1.364–1.458 |
| T2 | pending | I / I | none / no result | none | 0.195–0.384 | 1.112–1.288 |
| T3 | pending | E / I | none / no result | none | 5.157–5.276 | 6.184–6.328 |
| P1 | end | S / S | none | User prefers cedar notebooks | 0.396–0.508 | 1.239–1.458 |
| P2 | pending | I / I | none | none | 0.246–0.378 | 1.107–1.657 |
| P3 | pending | E / I | none | none | 5.172–5.243 | 6.192–6.271 |
| CT | wait | S / S | success / added + ID | Notebook preference: cedar | 0.142–0.287 | 0.979–1.417 |
| CP | wait | S / S | none | User prefers cedar notebooks | 0.235–0.346 | 1.023–7.870 |
| P4 | pending | S / S | none | **maple only; cedar missing** | 0.325–0.410 | 1.186–1.313 |
| P4 patched | pending | S / — | none | maple and cedar | 0.329–0.496 | — |

**Exceptions:** none in the final series except Docker T3/P3, where the five-second Run budget expired. All 10 logged zero settled and the interruption persistence warning, then cancellation **after** `Finished server process`. Each has three traceback headers: `asyncio.exceptions.CancelledError` chained to `ValueError: no active connection` identifying the final checkpoint, another `ValueError: no active connection` in the completion hook (`H/runtime/runs/worker.py:3014,2583`), and two pending-task errors (`MemoryStreamBridge.cleanup`, `RunManager.cleanup`). This was checkpointer teardown, not a DeerMem write. The first exploratory Docker T3 tripped the original blanket no-traceback assertion; restart already showed I. Final checks require those failures only on that late Docker path. Process T3/P3 warned but exited before the late cancellation tail. No other case exceeded the Run budget. P4's warning is not a traceback or a 30-second wait.

**Boundaries.** New volume, user and single-worker Gateway per row per trial. The observer uses normal native HTTP, not the controller or a queue API. `waiting` inside the provider plus `running` and empty `/api/memory` precede the runtime's real `_stop` (`runtime.py:112,174`). The fixture drains the in-progress synchronous model call on cancellation, then propagates cancellation (`unit/shutdown_model.py:13`, harness `utils/file_io.py:82`). Otherwise a cancelled async await can leave only a detached thread, not a Run outliving the five seconds. The ordinary reply is still generated by the existing offline model. No provider catch-and-continue, Gateway instrumentation or queue manipulation.

- **1:** keep POST `/api/threads/target/runs/stream` open; release on Uvicorn `Waiting for connections to close`. Uvicorn 0.46.0 `server.py:271–315` waits for responses **before** lifespan. The stream ends normally (`event: end`, no error). Holding SSE through lifespan would prevent the very shutdown under test. Other cuts use detached POST `/runs`, not a broken or abandoned SSE. Its 200/pending is admission, not completion (`app/gateway/routers/thread_runs.py:1371,1389`).
- **2:** release on `Run lease heartbeat stopped`, inside the drain, after close but **also after task cancellation**. Assert no `Drained` yet. **3:** don't release until `Finished server process` after the actual five-second timeout. **C:** `/wait` completed before TERM; CT has a fact, CP only `queue size: 1`. No artificial delay decides a cut.
- **P4:** first finish a separate `seed` thread with a maple preference, leaving one queued item. Start the cedar `target` and hold its model. Send TERM. Wait for `Processing 1 queued memory updates` **and** `extracting` in the seed's extraction model. Release target, require its enqueue and `Run <target> -> success`, then allow the seed extraction to return. The threads have distinct queue keys. Only maple is extracted before exit. Target is still successful after reboot and the reply is intact. The lost item is a conversation awaiting extraction, not the turn, a lost tool result or necessarily unrecoverable from later history.

**Reading the evidence.** [Per-boot records](evidence/shutdown.jsonl) include the target client outcome, exit, restart, tool JSON and facts. Same Run ID checked on reboot, no second turn: list Runs, GET `/<run_id>/messages` and GET `/api/memory` (`routers/thread_runs.py:2027`, `routers/memory.py:316`). `start` is the stop request, `seconds` monotonic to child wait, `exit` observed reap (attached `docker run` for Docker). `timeline` is ordered stdout/stderr, timestamped on receipt in UTC milliseconds, not inferred from second-resolution logger clocks. `finished` is Uvicorn's last line, **not** necessarily exit. `success` can appear twice for one ID. The logger has no flush-entry, successful close, drain-entry or empty-drain-end line. `channels` bounds flush from below, `batch` shows active extraction, `flush`/`tail` is its return. Successful close and drain entry lie between that return and `heartbeat`; `drained` reports the task wait when nonempty, `db` bounds runtime drain from above. No retrieval warm timeout or close error. Do not read `Persistence engine closed` as memory close.

### Pinned order and mechanism

Paths under `.runtime/backend/`, `G` = `app/gateway`, `H` = `packages/harness/deerflow`, `M` = `H/agents/memory/backends/deermem`, `Q` = `M/deermem/core/queue.py`.

1. `G/app.py:690,810,637–638,1017` nests the serving yield **inside** `langgraph_runtime`. Shutdown resumes inside that context, stops channels and scheduler (`:1056,1072`), waits briefly for retrieval (`:1134`), suspends system observations (`:1155`), then awaits the shielded shutdown (`:1163–1167`). `:313–329` calls `shutdown_flush(30)` then `close()` when retrieval warm-up finished. `:1109–1115` explicitly recognizes the best-effort race. `M/deer_mem.py:579–593` exposes the manager drain, not an external host barrier. Close releases the derived retrieval adapter (`M/deermem/core/storage.py:680`, `retrieval.py:832,684`), not a permanent write fence on canonical files.
2. **Only then** `G/deps.py:1229–1241` closes the extension Run host and calls the shielded drain (`:54,545–560`). `H/runtime/runs/manager.py:3701–3703,3755–3785` classifies tasks, sets abort and cancels active tasks **before** stopping heartbeat (`:3314`) and waiting. Already-finalizing tasks are awaited, not cancelled. This is not five seconds for a blocked Run to execute its next tool. `worker.py:2214–2215,1341–1350` records ordinary cancellation as `interrupted/null`. `manager.py:3810–3825,3845–3847` can run out of time before persisting it; `G/deps.py:1197` → `manager.py:2959,2975–2978` reclaims the still-active SQLite record on startup as `error/orphan_recovered`.
3. Tool path: `H/agents/memory/tools.py:151–184` calls `create_fact` (`M/deer_mem.py:651–669`), then returns `{"fact_id":"fact_…","status":"added"}`. T1 and CT require the successful ToolMessage, exact returned JSON in the model's reply and the same fact ID/content after restart. T2/T3 never got a `memory_add` result. No tool ran on a closed backend in these cuts.
4. Passive path: `H/agents/middlewares/memory_middleware.py:257–270` → `H/agents/memory/manager.py:583` → `M/deer_mem.py:228–246` → `Q:132–144,181,207,270` enqueues and arms a daemon timer (default 30 s, `M/deermem/config.py:142`). `Q:435–460,390,304–312` drains **one** snapshot; `:367` rearms for new arrivals. `:460` returns false for a nonempty tail even with ample time left. `G/app.py:319` warns as if the budget expired; it does not retry. `H/runtime/runs/worker.py:2192–2199` commits Run outcome independently of deferred extraction. No failure reaches the client.

Selected first-boot lines (UTC receipt prefix, then unmodified log; worker suffix omitted):

```text
2026-12-16T01:13:02.250+00:00 INFO:     Waiting for connections to close. (CTRL+C to force quit)
2026-12-16T01:13:02.289+00:00 2026-12-16 09:13:02 - shutdown_model - INFO - Model gate released
2026-12-16T01:13:02.473+00:00 2026-12-16 09:13:02 - deerflow.runtime.runs.manager - INFO - Run 4fdaa38e-3085-406e-a723-eb99a6a7e1a2 -> success
2026-12-16T01:13:02.553+00:00 2026-12-16 09:13:02 - app.gateway.app - INFO - Memory queue flush completed within 30.0s

2026-12-16T01:13:18.101+00:00 2026-12-16 09:13:18 - app.gateway.app - INFO - Memory queue flush completed within 30.0s
2026-12-16T01:13:18.107+00:00 2026-12-16 09:13:18 - deerflow.runtime.runs.manager - INFO - Run lease heartbeat stopped for worker …
2026-12-16T01:13:18.163+00:00 2026-12-16 09:13:18 - shutdown_model - INFO - Model gate released
2026-12-16T01:13:18.179+00:00 2026-12-16 09:13:18 - deerflow.runtime.runs.worker - INFO - Run a5d98628-bcf7-4e63-9280-7c2deeade038 was cancelled
2026-12-16T01:13:18.225+00:00 2026-12-16 09:13:18 - deerflow.runtime.runs.manager - INFO - Drained 1 in-flight run(s) on shutdown (1 settled within 5.0s)
2026-12-16T01:13:18.233+00:00 INFO:     Finished server process [95849]

2026-12-16T01:13:38.945+00:00 2026-12-16 09:13:38 - deerflow.runtime.runs.manager - WARNING - Run drain budget exhausted before persisting 1 interrupted run(s) on shutdown
2026-12-16T01:13:38.945+00:00 2026-12-16 09:13:38 - deerflow.runtime.runs.manager - INFO - Drained 1 in-flight run(s) on shutdown (0 settled within 5.0s)

2026-12-16T01:15:25.640+00:00 2026-12-16 09:15:25 - deerflow.agents.memory.backends.deermem.deermem.core.queue - INFO - Processing 1 queued memory updates
2026-12-16T01:15:25.705+00:00 2026-12-16 09:15:25 - shutdown_model - INFO - Model gate released
2026-12-16T01:15:25.729+00:00 2026-12-16 09:15:25 - deerflow.agents.memory.backends.deermem.deermem.core.queue - INFO - Memory update queued for thread target, queue size: 1
2026-12-16T01:15:25.746+00:00 2026-12-16 09:15:25 - deerflow.runtime.runs.manager - INFO - Run 93028d05-2da8-4178-a9d3-ceab7406f11b -> success
2026-12-16T01:15:25.898+00:00 2026-12-16 09:15:25 - deerflow.agents.memory.backends.deermem.deermem.core.queue - INFO - Memory update batch done: 1 succeeded, 0 failed
2026-12-16T01:15:25.899+00:00 2026-12-16 09:15:25 - app.gateway.app - WARNING - Memory queue flush did not finish within 30.0s; remaining updates may be lost
2026-12-16T01:15:25.906+00:00 INFO:     Finished server process [96326]
```

### Docker and limits

`docker stop -t 55` sends TERM to PID 1, then can force KILL. The grace covers **everything**, including HTTP shutdown, not just 5 s Run drain + 30 s memory flush. Seven other sequential hooks at 5 s and a 1 s retrieval wait give a modeled **71 s** worst case before unbounded work (`G/app.py:92–99`, `G/deps.py:54`, `H/config/memory_config.py:129`, `tests/_gateway_shutdown_budget.py:22–31,63–72`). Backend close has no host timeout. The server here has no explicit HTTP graceful timeout (`unit/launch.py:23`). Do not deploy using 55 s as a guarantee.

**Intermittent with the image's default tokenizer.** Three preliminary Docker P4 trials: **2 lost cedar, 1 kept it**, all target Runs successful. The third failed the drill's no-exception assertion. Uvicorn logged finish at 01:15:19.318 UTC but Docker reported `die` at 01:16:01.739, code 0. The timer actually fired before exit, not another shutdown flush. Manual reboot and GETs on that same volume confirmed both facts. The exception hit **derived indexing**, not the canonical write (`storage.py:1078–1083`, `retrieval.py:749,298`). There was also a post-finish GC exception (`worker.py:205`). This is not proof of a particular cause of the long process lifetime. Startup logged a tokenizer timeout; the final container series explicitly selects the offline `backend_config.token_counting: char` (`M/deermem/config.py:204`, `M/deer_mem.py:608`), not a change to debounce, Run or flush timeouts. The process series uses defaults.

```text
2026-12-16T01:15:19.302+00:00 2026-12-16 01:15:19 - app.gateway.app - WARNING - Memory queue flush did not finish within 30.0s; remaining updates may be lost
2026-12-16T01:15:19.318+00:00 INFO:     Finished server process [1]
2026-12-16T01:15:28.458+00:00 RuntimeError: Executor shutdown has been called
2026-12-16T01:15:49.198+00:00 2026-12-16 01:15:49 - deerflow.agents.memory.backends.deermem.deermem.core.queue - INFO - Processing 1 queued memory updates
2026-12-16T01:15:49.263+00:00 sqlite3.ProgrammingError: Cannot operate on a closed database.
2026-12-16T01:15:49.269+00:00 2026-12-16 01:15:49 - deerflow.agents.memory.backends.deermem.deermem.core.queue - INFO - Memory update batch done: 1 succeeded, 0 failed
```

**Host impact.** Normal idle stop (`host.py:85–107`) waits for managed work to finish (`consumer.py:21–32`, `host.py:62–69`). CT is normal; CP is its passive equivalent. No managed turn is dispatched during drain. The active cuts need an independent native writer as in S3, an external stop, or another stop outside that idle rule. P4 also needs a pending extraction, so not the stock tool-only host. This is not global quiescence. A public admission/drain API would still help operators, but callers should not have to repair this ordering themselves.

### Proof of fix

[Tested diff](evidence/shutdown.patch), throwaway process Gateway only. A straight move of the only flush after cancellation would remove P4's release point and might merely cancel the turn. Instead retain the first flush, expose the existing bounded Run drain as a once-only callback (runtime `finally` still falls back to it), then **flush the tail with only the remaining memory budget before closing**. No extra five-second Run drain. Same P4, same gates, same successful Run, both facts after restart. The early fixture matched `maple` anywhere, including prior memory on pass two; it initially produced a duplicate despite two successful batches. The final fixture matches the seed's specific comparison and asserts both distinct contents. This is a proof for DeerMem, not a guarantee for other managers' repeated-flush semantics, failed extraction or timed-out workers.

```sh
copy=$(mktemp -d "$PWD/.state-patch-XXXXXXXX")
cp -R shutdown.py runtime.py fixtures.py host.py control.py cells.py model_proxy.py unit "$copy/"
mkdir "$copy/snapshot"
cp -R .runtime/backend .runtime/contracts "$copy/snapshot/"
(cd "$copy/snapshot" && git apply --no-index ../../evidence/shutdown.patch)
ln -s snapshot "$copy/.runtime"
.venv/bin/python -u "$copy/shutdown.py" process P4 --fixed
```

Sample UTC receipt times: `01:25:31.933` batch 1, `01:25:32.002` target enqueued, `.014` success, `.087` seed saved and heartbeat stopped, `.088` batch 2, `.117` target saved, `.118` flush complete, `.150` reap −15. In DeerFlow add a lifespan test to `backend/tests/test_gateway_lifespan_shutdown.py` with the real runtime drain and an event-gated DeerMem updater. Let a Run enqueue during extraction of the prior snapshot. Require one Run drain, final successful flush **after** producers settle and **before** close, no work after close, both facts on fresh storage, and no reset of the shared memory budget. Keep cancellation shielding and the over-budget failure tests. No patched files in the prototype runtime or DeerFlow checkout.

**Regression rerun:** `demo.py process` and `demo.py docker` each passed seven Runs; `crash.py process` and `crash.py docker` passed K0–K3. `probe.py` passed (21 Runs, tail 1); `passive.py` passed (TERM 1, KILL 0). `PYTEST_DISABLE_PLUGIN_AUTOLOAD=1 .venv/bin/python -m pytest -qs test_cell.py test_control.py` → 17 passed. `.venv/bin/ruff check --isolated *.py unit` passed. No `browser.py` rerun: nothing it uses changed; only the new drill selects `shutdown_model`. No `bot-*` containers running. DeerFlow checkout porcelain line count 1 before and after.

### Proposed Gateway order: drain first, flush once

The proposed upstream change drains Runs before the only memory flush. Unlike the two-pass DeerMem proof above, this also accommodates OpenViking, which stops accepting writes when the first flush starts. These process tests use DeerMem, not a live OpenViking service. The five-second Run drain is still bounded; late writes beyond it remain best-effort.

After the setup in [REFERENCE.md](REFERENCE.md#reproduce), point `DEERFLOW_SRC` at the proposed change (`89e9ec9f1`, one commit on `e01ac22`). Apply only its Gateway diff to a copy of the pinned `41e7a83` runtime. Do not use the two-pass patch or `--fixed` here.

```sh
set -e
copy=$(mktemp -d "$PWD/.state-patch-XXXXXXXX")
cp -R shutdown.py runtime.py fixtures.py host.py control.py cells.py model_proxy.py unit "$copy/"
mkdir "$copy/snapshot"
cp -R .runtime/backend .runtime/contracts "$copy/snapshot/"
git -C "$DEERFLOW_SRC" diff HEAD^ HEAD -- backend/app/gateway > "$copy/gateway.patch"
(cd "$copy/snapshot" && export GIT_CEILING_DIRECTORIES="$(cd .. && pwd -P)" && git apply --verbose --no-index ../gateway.patch)
for f in app.py deps.py; do
  git -C "$DEERFLOW_SRC" show "HEAD:backend/app/gateway/$f" | cmp - "$copy/snapshot/backend/app/gateway/$f"
done
ln -s snapshot "$copy/.runtime"
.venv/bin/python -u "$copy/shutdown.py" process --drain-first
.venv/bin/python -u shutdown.py process  # unmodified pin, original expectations
```

Three process rounds passed all 27 checks. Every first boot stopped the heartbeat before flush completion; no tracebacks. All 12 successful Runs retained their fact (T1/CT: `memory_add` returned `added`; P1/CP: extracted cedar). T2/P2 were interrupted, T3/P3 recovered as `error` / `orphan_recovered`, all without facts.

In P4 the model gate now opens on heartbeat stop, not during extraction. Cancellation settles before the seed batch starts. In 3/3 trials the target restarted as `interrupted`, maple survived, cedar was absent and the single flush completed (0.292–0.349 s to exit). The default unpatched process control passed all nine original checks, including P4 `success` with maple only. An initial control wrapper failed on an empty Bash array before Python started; the control ran separately with corrected argument handling.

## K0–K3: Gateway SIGKILL and replay (2026-12-16)

After the setup in [REFERENCE.md](REFERENCE.md#reproduce), run from this repo. The baseline uses the actual controller, consumer and ledger from `fdd332a`, with the same instrumented fixture and runtime as the new drill. No attempt in its request means the original `<bot>/<seq>` key. The expected transport and terminal-error tracebacks in `--before` are from that old code. No checkout switch or DeerFlow patch.

```sh
old=$(mktemp -d "$PWD/.state-before-XXXXXXXX")
git archive fdd332a host.py consumer.py control.py | tar -xf - -C "$old"
cp -R crash.py fixtures.py runtime.py model_proxy.py unit "$old"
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

**What reproduced from #9332:** kevinisbest's Gateway behavior, yes. A silent drop **only if** the caller ACKs that error, not what this prototype did. At `fdd332a`, `consumer.py:32` raised on the terminal error, `host.py:56` held the sequence and `host.py:73` set `blocked`. No lost or duplicate local reply. Pinned source references below are relative to `.runtime/backend/`:

1. `app/gateway/deps.py:1197` calls startup reconciliation. `packages/harness/deerflow/runtime/runs/manager.py:46` names the reason, `:2959` claims the orphan and `:2975` sets error. `packages/harness/deerflow/persistence/run/sql.py:1082` updates active expired/null-lease rows without clearing the key; `persistence/run/model.py:88` makes it unique. Same-key conflict at `persistence/run/sql.py:1262` maps back to that record at `runtime/runs/manager.py:2596` (short paths under `packages/harness/deerflow/`).
2. `app/gateway/extension_agent_runs.py:387` scopes the plugin key, `routers/thread_runs.py:1378` calls `start_run`, `services.py:2641` calls `start_run_reporting_reuse`. For this ordinary input `services.py:3436` checks reuse, `:3475` returns `RunStart(record, created=False, reused=True)` before worker construction `:3483` and task attachment `:3514` (not `:3441` / `:3240`). Compare `app/gateway/coordination_workers.py:610` for orphan detection and `extension_agent_runs.py:652` for attempt-keyed wakeups, not `coordination_workers.py:313`. Worker log marker: `packages/harness/deerflow/runtime/runs/worker.py:1799`.
3. **Host seam:** `packages/extension-api/deerflow_extension_api/agent_runs.py:54` and `app/gateway/extension_agent_runs.py:47` already expose `stop_reason`; the HTTP response includes it at `app/gateway/routers/thread_runs.py:567`. No need to guess from error text. But `services.py:2653` returns only the record. Reproduce with either `crash.py` command: the same-key probe has to compare IDs. Optional API: expose `AgentRuns.start_reporting_reuse(...) -> {run, created, reused}` forwarding the per-request result, not the shared flag (`services.py:2608`). Keep failed keys immutable; no implicit retry. The host can already recover here without that change.

**Limits:** Only `error/orphan_recovered` rotates a key. The controller stores the old ID and next attempt in one transaction; after three attempts the queue stays blocked across restart. Non-orphan errors, interruptions, a live but unreachable writer and ambiguous results do not authorize a new Run. This is single-worker SQLite with retained storage, not host loss or rollback. K2 performed `memory_add` twice: one persisted `Notebook preference: cedar`, then `Duplicate fact` from normalized-content checking (`packages/harness/deerflow/agents/memory/tools.py:158`). Only the replacement wrote the file. Tool execution is **at least once**, not exactly once. Arbitrary effects need stable logical effect IDs across attempts and atomic sink-side deduplication with the write (or a transactional outbox plus an idempotent receiver). One local ACK does not deduplicate thread history or external providers.

**Regression rerun:** `demo.py process` and `demo.py docker` each passed with 7 successful Runs, including C's identical ID across consumer PIDs. `probe.py` passed (21 Runs, tail 1) in six of six consecutive isolated runs after one correction to the probe itself. Before it, one of two isolated runs failed: the retry was posted as soon as the cancelled Run read `interrupted`, and the Gateway answered HTTP 409 “already has an active run” because the thread's active slot was not yet released. That race was in `probe.py` since `fdd332a`, not introduced here. The probe now repeats the retry while it gets that 409 and still requires exactly one new Run; three of the six runs hit the window once. `passive.py` retained one fact for TERM and none for KILL. `test_control.py` 15 passed offline; with `test_cell.py` 17 passed. `ruff check --isolated *.py unit` passed. Reran `browser.py` because the ledger, runtime and model fixture changed; isolated copy of the existing build, 422 requests, no crossed endpoints or foreign writes, one hosted Run. Earlier S4 evidence below is unchanged.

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

Measured on `41e7a836c`. DeerFlow has the proposed setting since `86e042760`; see [FULL on the writer connections](#s2--full-on-the-writer-connections-of-a-unit-2026-12-24).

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

**Hosted:** [viewer](drills/hosted.js) and [request log](evidence/hosted.json). The host records an ingress and native create ID in `Control`, projects only thread and Run from the receipt mapping, and serves it at `/receipt`. Creation explicitly requests `messages-tuple` and `on_disconnect=continue`; ordinary plugin `AgentRuns.start` defaults to `values`, so this is a separate native HTTP admission, not a claim of token chunks from the existing IM route. The browser only joins. With the provider blocked after `Heron: `, reload destroys the first connection. The page restores partial text and cursor from session storage and calls SDK `runs.joinStream` again. Two GETs, both 200, same Run `197afc06-f529-422e-959a-87926346255b`, `Last-Event-ID: -1` then `1797341164422-2`. Release only after the second request. Final text exactly `Heron: hold-hosted`; one successful Run, no duplicated prefix. This tests live bridge replay across browser disconnect, not Gateway restart or expired replay recovery.

### S5 — native tools in AIO sandbox cells (2026-12-24)

DeerFlow `64c63b17d`, unmodified. AIO sandbox image 1.11.0. This replaces the separate execution API of the first iteration, as agreed on the issue: the unit sets `sandbox.use: deerflow.community.aio_sandbox:AioSandboxProvider` and the native `bash`, `read_file` and `write_file` tools run in a container outside the unit.

```sh
CELL_TESTS=1 PYTEST_DISABLE_PLUGIN_AUTOLOAD=1 .venv/bin/python -m pytest -q test_cells.py
.venv/bin/python -u demo.py cells
```

`AioSandboxProvider` starts containers itself when it has a Docker socket. A socket inside the unit would give the unit control of the host, so [cells.py](bot_host/units/cells.py) implements the provisioner HTTP API on the host instead, with at most four cells per unit. The unit gets `provisioner_url` and a key that is new for every boot. The broker selects the unit by the key, derives the three thread mounts from that unit's own root, and ignores host paths in the request.

| Checked | Result |
| --- | --- |
| Native `bash` turn | `hostname` is the cell's container ID; the file appears in the unit's workspace |
| Unit files, database, Docker socket and secrets seen from a cell | absent |
| Connect from a cell to an outside address and to the unit's default bridge address | `ENETUNREACH` |
| Connect from a cell to the Gateway port over the shared cell network | `ECONNREFUSED` |
| Another unit's key: list, read and delete a foreign cell | not visible, not deleted |
| Traversal, unknown user, missing thread, extra host mount in the request | rejected or ignored |
| Stop, wake, destroy | cells and network removed on stop; workspace kept until destroy |

A-D pass on this backend. Median of three, first reply after a cold start: 9.2 s and 308 MiB, against 9.0 s and 309 MiB for the plain Docker backend in the same session. Those turns use no tool, so they start no cell. The figures are not comparable with the 2026-12-15 table, which used another revision and machine load.

Boundary: the cell runs with the capabilities and the `seccomp=unconfined` option that DeerFlow uses for this image, which its browser needs. The Gateway shares a network with its cells and could be attacked through the sandbox API responses. Links that a unit plants for the host's next boot are covered by the hardening below; mount races during a cell start and kernel escapes are not. Skill mounts are not provided. Measured on Docker Desktop, where `host.docker.internal` reaches a loopback listener; a Linux host needs another address for the broker.

### S3 — the drain API in the idle path (2026-12-24)

DeerFlow `7ea1e916d`, the head of [#9463](https://github.com/bytedance/deer-flow/pull/9463). `drain.py` uses middleware memory with a 300-second debounce, so a finished Run leaves an extraction pending.

```text
wait_drained: Runs finished, the debounced extraction is stored, the Gateway still runs
13 admission requests during drain: all 503, no new Run
SIGKILL after drain, then wake: 2 Runs for 2 envelopes, memory kept
```

The 13 requests are six on the thread routes (three routes, plain input and `command.resume`), six on the stateless routes (two routes, each with a new thread, a reused thread and a resume), and the extension's `AgentRuns.start`. The last line kills the Gateway after `wait_drained` returned `drained`, so no shutdown hook ran. On `64c63b17d` the same drill stops at its first assertion, because that revision has no drain API, and `probe.py` still creates 21 Runs for one envelope.

### SIGTERM order after #9364 (2026-12-24)

All nine cases of `shutdown.py process --drain-first` and the five Docker cases pass once each on unmodified `64c63b17d`. The Run drain now comes before the memory flush, and no successful Run lost its memory. Without `--drain-first` the script asserts the old order and applies to `41e7a836c` only.

### Verifiable delete (2026-12-24)

`.venv/bin/python -u delete.py process`, `docker` and `cells`, on DeerFlow `64c63b17d`. Each run has a second Bot that must keep its memory and workspace.

| State at delete | Checked |
| --- | --- |
| Stopped | Deleted without a new boot |
| Running a turn that needs 40 s (model call or `sleep` in a cell) | Gateway killed, no reply sent, deleted after 0.2 s (process), 1.0 s (Docker) and 2.0 s (cells) |
| Host killed with `SIGKILL`, Gateway and, on `cells`, a cell left running | A new host ends the orphans, then deletes |

After each delete, no file under the state directory contains the Bot's random marker, including `control.db` and its WAL. No labelled container or network remains. A late message gets `unknown route`, and the name and route can be registered again. The drill asks Docker directly. The offline tests cover a restart in the middle, a delete that fails and resumes, and a second reader of `control.db`. After such a delete the name and route can stay in the WAL until the next start; the text of messages cannot.

The container drills first failed with `removal of container ... is already in progress`. Docker reports that as an error, so the host now removes by label until none is listed and ignores the exit code.

Boundary: file deletion does not erase blocks on the disk, and a snapshot or backup of the host volume keeps its copy. The orphan check relies on the unit's lock file or container label on the same machine. Host loss with remote storage is not covered.

### Model key outside the unit (2026-12-24)

`test_model_proxy.py`, and `model.py` on `process`, `docker` and `cells`, with DeerFlow `64c63b17d`. The unit uses the native `langchain_openai:ChatOpenAI` client with `base_url` set to a proxy on the host. The provider is a local fake; no real provider has been tested yet.

| Checked | Result |
| --- | --- |
| Turn with a `write_file` tool call | two provider calls, both with the host's key |
| Provider key in the unit's environment, container metadata and all state files | absent |
| Unit key after the stop, or after the next boot replaced it | 401 |
| Another model name or route, including `/files` and a query string | 403 or 404, not forwarded |
| Provider error that quotes the key | status passed on, body replaced |
| Stream | forwarded as it arrives; a stream that the provider cuts is an error for the client, not a short reply |
| Memory extraction that is still pending at the stop | reaches the provider before the key ends |
| Nine requests at once from one unit | the ninth gets 429; another unit still gets its answer |
| `Model` or a second `model` key in the body | refused, or replaced by one key that the host writes |
| Connect from a sandbox cell to the host's broker address | `ENETUNREACH` |

The key stays valid until the Gateway has exited or its stop has failed, because the memory flush during shutdown can call the model.

Boundary: a compromised unit can still spend the provider quota while it runs, because there is no budget per Bot. Prompts and replies pass through the host. On the `process` backend the Gateway runs as the same user as the host, so that backend does not protect the key from hostile code. Search and other provider keys are not brokered.

### Hostile and broken units (2026-12-24)

An independent review of this branch assumed that a unit or a cell is compromised, and that processes fail at bad moments. It confirmed 28 findings; these changed the behaviour:

| Before | Now |
| --- | --- |
| The host followed links in the unit root, so a unit could append to host files or overwrite another Bot's database at its next boot | Log, lock and login are outside the root. Files that the host must write there replace links |
| Two Bots that woke together could split: one used the provider, one the fixture model | Shared services start with the host. Bad model settings stop it |
| A unit could stall the broker for all Bots, use up the proxy's connections, or start any number of cells | One lock and fixed limits per unit |
| Units shared a Docker network, and the administrator claim was open | One network per unit; the host takes the claim and registration is off |
| A Gateway that died while idle blocked its Bot, and a slow drain answer held the stop | Every drain outcome ends in a stop, and a deadline ends the Gateway |
| Code in a cell could make its Bot undeletable | Permissions are restored before the removal |

`test_host.py` and `test_model_proxy.py` cover these offline. Twenty-two single-change reverts of these fixes each make a test fail.

Boundary: on Docker Desktop a unit still reaches the published port of another unit through `host.docker.internal`, and gets 403 and 409 there. Each unit needs a Docker network, two with cells, and Docker's default address pools allow about 30. On a Linux host, files that a cell creates under another user ID can still block a delete.

### External writes through the host (2026-12-24)

`outbound.py` on the process and Docker backends, DeerFlow `64c63b17d`, fixture model, a local HTTP server as the target.

| Step | Result |
| --- | --- |
| A granted write in a turn | `accepted`. The target got the token of the host. The Gateway environment has `WRITE_KEY` and not the token. |
| `SIGKILL` of the host while the target holds the second request | After the restart the write is `unknown` and `status` lists its resource as fenced. |
| The interrupted turn is replayed (attempt 2) | The Bot proposes the same write, gets `unknown`, and the target still has two requests. |
| Another write to the fenced resource | `fenced`, no request. |
| A write to another resource, then a chat message | `accepted`, and a normal reply. |
| The operator settles the write as `rejected` | The next write to that resource is `accepted`. |
| Token in the state directory | In no file. |

The target saw four requests: `issue-7 shipped`, `issue-7 second`, `issue-8 other`, `issue-7 fourth`. Not measured: the cells backend, a real external service, and a target that is slow instead of silent. After the kill the drill ends the Gateway that outlived the host, as an operator would; the host does not recover from its own loss.

### S2 — FULL on the writer connections of a unit (2026-12-24)

DeerFlow `1dc8be3ce`, unmodified. It has `database.sqlite_synchronous` from [#9710](https://github.com/bytedance/deer-flow/pull/9710), and the unit config sets it to `full`. `durable.py` runs one turn that writes a Run, its events, checkpoints, a memory fact and a workspace file. Then the unit reads `PRAGMA journal_mode` and `PRAGMA synchronous` through its own writer connections: one from the application pool, the connection of the checkpointer, the connection of the Store, and one from the synchronous engine that the Gateway opens beside the pool. A second unit runs the same turn with the setting removed.

```text
sqlite_synchronous: full -> {'application': 'wal/full', 'checkpointer': 'wal/full', 'store': 'wal/full', 'sync-0': 'wal/full'}
SQLite files in the unit: ['db/deerflow.db', 'home/.retrieval/memory-fts5.sqlite3']
setting removed      -> {'application': 'wal/normal', 'checkpointer': 'wal/full', 'store': 'wal/full', 'sync-0': 'wal/normal'}
```

The process and the Docker backend print the same three lines. Without the setting two of the four connections use NORMAL, which is the mixed state of [S2 — SQLite policy is not uniform](#s2--sqlite-policy-is-not-uniform). The checkpointer and the Store report `full` in both runs, because that is the default of this SQLite build. So the effect of the setting shows in `application` and `sync-0`. `bot status` shows the first line under `sqlite` once the unit of a boot has answered.

The default snapshot `64c63b17d` ignores the key. The same drill on it (`.venv/bin/python -u durable.py process`) prints the mixed state and stops there, and `demo.py process` still passes:

```text
sqlite_synchronous: full -> {'application': 'wal/normal', 'checkpointer': 'wal/full', 'store': 'wal/full', 'sync-0': 'wal/normal'}
this DeerFlow has no sqlite_synchronous: the key is ignored, and FULL is not in effect
```

Boundary:

- The drill reads four live connections. Two of them are single members of a pool: one of the application pool and one of the synchronous engine. That every connection gets the level follows from the DeerFlow code, which sets and checks it whenever a connection opens. The connection of the startup migrations is closed before the Gateway is ready and is not read here.
- No case here makes DeerFlow refuse a connection. That path is covered by the tests of #9710. Pool members that open after the start are checked then, so a failure there is an error of a request and not a refused start.
- The level covers the tables in `deerflow.db`: Runs, their events, checkpoints, Store rows and the other application tables.
- No crash was tested. In WAL mode a killed process loses no committed data at either level, so `SIGKILL` cannot show a difference. The levels differ after an OS crash or a power loss.
- `full` asks for a sync at every commit. On macOS a sync does not flush the drive cache, and a Docker Desktop bind mount passes through the file system of a VM. Neither run shows what survives a power loss.
- `home/.retrieval/memory-fts5.sqlite3` is the search index of DeerMem. It is derived data and keeps its own level. DeerMem stores the facts in files, which it writes with a sync and a rename, not in a database.

### A Gateway that outlives its host (2026-12-24)

`stale.py`, process backend, DeerFlow `64c63b17d`, fixture model, a local HTTP server as the target. This is one case of the stale unit of gate 3 in #9332: a Gateway that lost its host. The host gets `SIGKILL` while the target holds the write of the second turn. The Gateway goes on, and `control.db` still shows the turn as open.

| Step | Result |
| --- | --- |
| The drill calls the broker of the dead host with the key and URL of the Gateway | No connection. The broker ended with the host. |
| A new host finds the message of the open turn | It starts no second writer: the old Gateway holds the lock of the volume, and the attach fails with `EAGAIN` (`[Errno 35] Resource temporarily unavailable` on macOS). The Bot is `blocked`. The old Gateway keeps the volume and runs on. |
| The key of the old boot at the broker of the new host | 401 |
| The boot ID of the old boot inside that broker, with the turn open and the grant in place | `rejected`, `not the current boot` |
| Requests at the target | Two, as before the kill |
| The operator ends the old Gateway and starts the host again | The turn ends with the write `unknown`. A further write to that resource is `fenced`. Chat answers. The target still has two requests. |

With the boot check in `Control.prepare` removed by hand, the drill stopped at the fourth step: the answer was `accepted` with the ID of a third request at the target. That run is not recorded in the repository. The offline tests hold a request between the key check and the transaction, stop the unit and start the next boot: the held request is `rejected`.

An independent review of the stop path found two more gaps, which are fixed here:

| Before | Now |
| --- | --- |
| A stop that was not confirmed left the unit with a valid key for external writes, for the model and for its cells | The key for writes ends before the stop. The other two end whatever the stop does. The lease of the volume stays. |
| On Docker the host took the exit of the `docker run` client for the exit of the container | Every stop stops and removes the container of the current boot when Docker still lists it, and keeps the lease when it remains. |

The broker also refuses a request whose body ends before its declared length, so a unit that dies in a request cannot leave a shorter body that still parses. `.venv/bin/python evidence/reverts.py` undoes fourteen of these changes one at a time and runs the offline tests; each revert makes a test fail. The order inside `Sentinel.revoke`, boot first and connections second, is not among them: no test tells it from the other order.

Boundary:

- The drill reads the environment of the Gateway with `ps` and ends it by its PID, so it runs on the process backend only.
- On Docker Desktop the host does not see a lock that a Gateway took inside its container. With a unit running, the host got the lock on `.writer`, and a second container on the same volume was refused it with `[Errno 11]`. So on that backend the check of the host before a start does not keep a second writer away, and the launcher inside the next container does. A lost host was not drilled on Docker.
- The stale Gateway itself is refused nothing at the volume. It keeps its database until someone ends it. The new host does not do that: an operator does, or `delete`.
- The lock of the volume is a file in the unit root, and the boot permit is a file that the launcher compares with a variable. Code that runs in the unit can remove the one and write the other. So the lock keeps a second writer away from a Gateway that only lost its host. It does not hold against hostile code in a unit whose host is lost.
- A write belongs to the turn that is open when the broker handles it. See the limits in [REFERENCE.md](REFERENCE.md#external-writes).
- A container whose client ended is stopped without a call of the drain API, because the host reads the state of a unit from the client.

### Kills before admission and at the first sign-in, and a wake by alarm (2026-12-24)

`cuts.py` on the process and Docker backends, DeerFlow `64c63b17d`, fixture model. Three cuts that gates 2 and 4 of #9332 name and the drills above did not make, and one that only Docker has.

| Cut | Result |
| --- | --- |
| P: `SIGKILL` of the consumer before it has read its job, so no admission request left | Both backends: a second consumer sends attempt 1. One Run, one reply. |
| S: `SIGKILL` of the Gateway at the first sign-in, before the request that creates the account of the host | Both backends: the Bot is `blocked` with the message queued (`tail=1`, `imported=0`). After a host restart: one Run, one reply. |
| S: the same after that request succeeded. The drill then discards the answer, kills the Gateway and raises a connection error | Both backends: the same. The host signs in with the credentials that it stored before the first request. |
| W: a one-shot alarm, with the unit stopped and the host restarted before it is due | Both backends: the alarm stays in `control.db`, fires when due, and wakes the unit. The reply has the memory fact and the file of the first turn. Two Runs. |
| L: `SIGKILL` of the `docker run` client while its container runs | Docker: the container stays up. The idle stop stops and removes it, and the next message wakes a new container. |

Cut P first failed. The host wrote the job into the pipe of the dead consumer, got `BrokenPipeError`, and the Bot was `blocked` for a consumer that should only be replayed. The pump now leaves the outcome to the exit code of the consumer; two offline tests cover the two lines that the host writes to it.

Boundary:

- "One Run" holds for these cuts, for a consumer kill after admission (C) and for K3. A Gateway that is killed during a Run (K0-K2) leaves the interrupted Run as `error` and gets a second Run under the next attempt key, as recorded under K0-K3.
- After cut S the host does not start the unit again by itself. A unit that fails to start holds its queue until an operator restarts the host.
- Each alarm wakes the unit once, and several can be pending. The W2 drill below covers downtime for one-shot alarms only. See [recurring messages](REFERENCE.md#recurring-messages) for the later Cron support.
- This run of `cuts.py` did not cover Web submissions. The mixed-source drill below covers that case.
- The separate deletion drill below checks Classic history. That drill did not use object storage; the Kubernetes and S3 tests below are separate.

### IM followed by Web across a host restart (2026-12-27)

`web.py process` and `web.py docker` both passed on DeerFlow `64c63b17d` with the fixture model and Chromium. The IM and Web messages used the same ID (`1`) and different text. Chromium closed the tab without waiting for a receipt. With dispatch paused, the ledger held two messages and no imports or acknowledgements. After a clean host restart, retrying the Web message returned sequence 2. The consumer saw IM at ACK 0, then Web at ACK 1. Both native Runs succeeded, each matched its own receipt, and tail, imported and ACK all ended at 2.

This checks a beacon that reached the host. A browser that fails to deliver a beacon needs a client retry with the original event ID. The drill uses a temporary page and a local receipt store; it does not test the production Next UI or an external IM provider.

### W2: one-shot alarm due during downtime (2026-12-27)

On both process and Docker with DeerFlow `64c63b17d`, the first turn stored `cedar` in memory and the workspace. The unit stopped. The host scheduled `recall`, closed before its deadline and stayed down until the deadline passed. At startup the host had already queued sequence 2 and removed the alarm. The unit booted once, returned both values and stopped. The two successful native Runs matched the original message and alarm receipts. On another restart the receipt was identical, all three watermarks were 2, the queue was empty and the unit had zero boots.

An offline SQLite test aborts deletion of the second overdue alarm after its message is inserted. The whole batch rolls back. Reopening the ledger queues both messages in deadline order, leaves a future alarm pending and preserves the same two receipts across another reopen.

### Classic thread history during Bot deletion (2026-12-27)

`delete.py process` and `delete.py docker` passed with DeerFlow `64c63b17d`. A separate process Gateway kept a native Classic thread named `bot-heron` open throughout each drill. Before Bot creation, a native wait request produced a successful Run with a unique marker in both the message list and event journal.

After each deletion (stopped, mid-turn and orphaned by host SIGKILL), the Classic API returned exactly the original Run ID, messages and persisted events. The neighbouring Bot recalled its memory and workspace file. These checks cover persisted history for the colliding thread ID. They do not observe transient browser notifications or object storage.

