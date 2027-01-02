# `pi-durable` Opt-In Bot Unit Runtime (`pi_sidecar`)

`pi_sidecar` provides an opt-in, switchable `@earendil-works/pi-durable` Bot Unit runtime for `deerflow-bot-host` (`PiDurableRuntime` and `PiDurableCellRuntime`). Python/LangGraph (`ProcessRuntime` / `DockerRuntime` / `CellRuntime`) remains the default runtime.

Both runtimes speak the exact same Bot Unit HTTP wire contract (`/health/ready`, `/api/v1/auth/*`, `/api/lifecycle/*`, `/api/bot-unit/*`, `/api/threads/{thread}/runs/*`, `/api/memory`), obey the same `.writer` / `.permit` / `.generation` volume fencing rules, and route model calls, external writes, and sandbox execution through the exact same Host-owned brokers (`model_proxy.py`, `sentinel.py`, `cells.py`).

## Configuration Switch

Select the unit runtime per `Host` instance, CLI flag, or `BOT_UNIT_RUNTIME` environment variable:

- Default (`python`):
  - `Host(root)` or `BOT_UNIT_RUNTIME=python`
  - Supports `backend='process'` (`ProcessRuntime`), `backend='docker'` (`DockerRuntime`), `backend='cells'` (`CellRuntime`), and `backend='kubernetes'`.
- Opt-in (`pi_durable`):
  - `Host(root, unit_runtime='pi_durable')`, `python host.py --unit-runtime pi_durable serve`, or `BOT_UNIT_RUNTIME=pi_durable`
  - Supports `backend='process'` (`PiDurableRuntime`) and `backend='cells'` (`PiDurableCellRuntime` with S5 `cells.py` `bash` sandboxes).

Requires Node.js `>=22.19.0` (built-in `node:sqlite` and `--experimental-strip-types`) with dependencies installed via `npm --prefix pi_sidecar ci`.

## Single-PID `.writer` `flock` Launcher

`[pi_sidecar/launch.py](pi_sidecar/launch.py)` mirrors `[unit/launch.py](unit/launch.py)`:

1. Opens `<unit_root>/.writer` (`O_RDWR | O_CREAT | O_NOFOLLOW | O_NONBLOCK`), acquires `flock(LOCK_EX | LOCK_NB)`, truncates, writes `os.getpid()`, and `fsync`s.
2. Constant-time validates `BOOT_PERMIT` against `.permit`, atomically advances `.generation` with temp-file `fsync` + `replace` + directory `fsync`, exports `BOT_GENERATION`, and unlinks `.permit`.
3. Marks the `.writer` descriptor inheritable (`BOT_WRITER_LOCK_FD`) and calls `os.execvp('node', [..., 'pi_sidecar/src/server.ts', host, port])`.

Because `execvp` replaces the Python launcher in-place, `node` is the single PID holding `.writer` directly with zero child `python3` helper processes.

## End-to-End In-Place `Pump` Submission Recovery

All `pi-durable` tables (`pi_*`), `bot_unit_runs`, `bot_unit_items`, and `memory_outbox` share `<unit_root>/db/deerflow.db` under `PRAGMA journal_mode = WAL; PRAGMA synchronous = FULL`.

Unlike the Python runtime (which marks unfinished Runs from a crashed boot as `error` / `orphan_recovered` so `Pump.retry_orphan()` replays the turn on `attempt=2`), `PiBotUnitHarness.open()` defaults to **in-place startup submission recovery**:

- **`K0` (`SIGKILL` inside `/admit` before HTTP 200 reaches `consumer.py`)**: Boot 2 resumes the committed `run_id` in place (`idempotency_key = extension:bot-unit:<bot>/<seq>/1`). When `Pump` re-sends `/admit` for `attempt=1`, `admit()` returns the active/completed `run_id`, `Pump` records `record_import`, and `consumer.py` settles on **`attempt=1`, `0` orphan rows**.
- **`K1` (`SIGKILL` during first model call after `record_import`)**: Boot 2 resumes `GenerationTask` in place; `consumer.py` polls `GET /api/threads/{thread}/runs/{run_id}` until `status == 'success'` and settles on **`attempt=1`, `0` orphan rows**.
- **`K2` (`SIGKILL` after Tool 1 committed its `ToolResult` in `deerflow.db`, before Tool 2 / final reply)**: Boot 2 sees Tool 1's committed `ToolResultEntry` in SQLite (**Tool 1 executes `1x`, even for unfenced `bash`**), executes Tool 2 and the final model reply, and settles on **`attempt=1`, `0` orphan rows**.
- **`K3` (`SIGKILL` after `status == 'success'`, before `Pump` records `ack`)**: Boot 2 serves the stored reply from `/messages` with zero re-execution.

## Two-Layer Side-Effect Safety (`ToolTask` Intent + `sentinel` Fencing)

1. **Intra-unit `ToolTask` intent journal (`replay: "unsafe"`)**: Side-effecting tools (`memory_add`, `write_file`, `external_write`, `bash`) declare `replay: "unsafe"`. `pi-durable` commits `intent = "execute"` to `wal/full` SQLite *before* invoking `tool.execute()`. If the unit is killed *mid-tool* (`K2-mid-unsafe-tool`), Boot 2 never silently re-executes the `unsafe` tool body; instead `pi-durable` records an interrupted `ToolResultEntry` (`isError: true`) so the model sees that the tool was interrupted and may have partially run.
2. **Host-side `sentinel` intent ledger**: External HTTP mutations go through Host `sentinel.py`, which journals `<registration_id>\0<seq>\0<resource>\0<content>` in `control.db` before calling the downstream endpoint. Even if a model explicitly re-invokes `external_write` with the same parameters after a mid-tool crash, `sentinel` deduplicates the write (`0` duplicate downstream HTTP calls). When owner authorization ends (`Pump.revoke()`), both `WRITE_KEY` and `CELL_KEY` are revoked synchronously before stopping the unit; once re-authorized, Boot 2 resumes with fresh per-boot broker keys.

## Automatic Pre-Turn OpenViking Recall

On owner turns (`bot-*`), `bot-owner` registers an `openviking_memory` prompt section matching `recall_owner_context()` in `[unit/bot.py](unit/bot.py)`:

- Strips the `IM: ` / `Web: ` prefix and trailing `--- END USER INPUT ---` marker from the active owner prompt.
- Queries Host Memory Proxy `POST /v1/memory/recall` (`max_tokens: 2000`, 3s timeout, fail-open on error) once per run and caches the result across tool-call loops within that turn.
- Injects non-empty recalled text as `<openviking_memory>\n...\n</openviking_memory>` into the system prompt even when the Bot's policy has `tools: []`.
- External conversations (`ext-*`) never call recall and never receive `<openviking_memory>`.

## Python `AgentMiddleware` Plugin Boundary

`pi_sidecar` enforces owner/external persona prompts, policy tool allowlists, and `ext-*` zero-tool / zero-memory / zero-outbox isolation natively via TypeScript `defineExtension` (`bot-owner` and `bot-external`) plus stream sanitization. Arbitrary Python `langchain` `AgentMiddleware` classes (such as custom third-party Python middlewares registered on `unit/bot.py`) apply only to `unit_runtime='python'` and are not loaded inside the TypeScript `pi_durable` sidecar.
