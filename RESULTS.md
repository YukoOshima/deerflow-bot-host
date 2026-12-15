# Local evidence — DeerFlow #9332

2026-12-15, Apple M4 Pro, Darwin 27 arm64, Python 3.12.16 host, Docker Engine 28.3.0 linux/arm64. Unmodified DeerFlow `41e7a836c246981df7ebd7d0ee2cc9156f782ae9`, `deerflow-extension-api` 0.2.14. Commands and layout in [README](README.md). Local synthetic input only.

**Result:** A–C pass on both backends. The existing scoped Agent Runs key suffices for this consumer crash. It does not make a Gateway crash mid-tool, storage rollback or arbitrary external effect exactly-once. The host can drain its managed queue, **not all native writers**. The negative control below admitted a second Run during host drain.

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

Paths below are relative to the pinned DeerFlow source unless noted. Only S3 admission was demonstrated as a live missing guarantee. S2 is a direct configuration/code finding. The others describe scope boundaries, not evidence of a production incident.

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

Reproduce: `.venv/bin/python -u probe.py` uses a separate disposable Bot, its authenticated session and the normal HTTP API. It does **not** alter the A–D queue. During the same host drain barrier as B:

```text
S1 second managed attachment refused
S3 draining {'status': 'ready', 'service': 'deer-flow-gateway', 'database': 'ok', 'checkpointer': 'ok', 'stream_bridge': 'not_configured', 'provisioner': 'not_configured'}
S3 native POST during host drain: success runs= 2 tail= 1
```

The host suppresses its own admissions, but `POST /api/threads/{thread}/runs` can still admit another authorized turn. `/health/ready` is a dependency check. `AgentRuns.get/wait` is per Run. Inspect `backend/app/gateway/app.py:314` and the demo's `gateway.log` for bounded shutdown memory flush, then `backend/packages/extension-api/deerflow_extension_api/{contracts,agent_runs}.py` for available capabilities. There is no public pre-stop certificate for both active Runs and background memory writes. The demo uses **tool mode**, not passive extraction; it does not prove passive work is lost or safe.

Propose an optional lifecycle handle: atomic `begin_drain()` closing all Run admission paths, `drain_status()` reporting accepting/active Runs/pending memory writes/flush errors, and `wait_drained(deadline)` with explicit timeout. Existing readiness is enough to boot. Separately, `extensions/isolation.py:325` under the harness invokes the original request in observed plugin hooks. A `registry.middlewares` model wrapper calling `handler(request.override(...))` did not inject the persona in this experiment. This is intentional observational isolation; the trusted `extensions.middlewares` configuration works. Do not turn observational hooks into admission gates.

### S4 — UI deferred

No browser required or tested. Inspect `frontend/src/core/api/api-client.ts:659`: the cache keys are static/mock/default, not Bot endpoints. No cache leak claimed. Keep a hosted UI separate; only if one native UI must switch Gateways, add explicit `(scope, apiUrl, mock)` client and matching stream/query cache scoping, tested with two endpoints.

### S5 — Gateway isolation is not an execution sandbox

During a Docker demo, `docker inspect -f '{{.Config.User}} {{.HostConfig.ReadonlyRootfs}} {{range .Mounts}}{{.Destination}}:rw={{.RW}} {{end}}' <bot-unit-container>` showed `501:20 true /unit:rw=true /plugin:rw=false`. See `unit/config.yaml`: local file provider, no separate execution cell. The Gateway sees both DB and workspace. Process mode shares the host UID; Docker drops capabilities but does not enforce a separate tool identity or deny all outbound networking. No untrusted code was executed. **No core change for this demo**. Before code execution, require a separately scoped provisioner/exec provider keyed by unit and thread, mounting only the workspace with a nonprivileged identity and explicit network policy. Fail closed when unavailable.
