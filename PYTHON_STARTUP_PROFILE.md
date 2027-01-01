# Python Bot Unit Startup Profile

Measured breakdown of where startup time, imported modules, SQLite handles, and `pgid` RSS go during a Python Bot Unit boot (`unit/launch.py` -> Uvicorn -> module imports -> ASGI lifespan -> `ProcessRuntime.resume()` handshake -> first turn), using `drills/profile_python_runtime.py` with zero changes to DeerFlow core.

- **Raw data**: [`evidence/python_startup_profile.json`](evidence/python_startup_profile.json)
- **Generated (UTC)**: `2026-12-31T10:01:15.982441+00:00`
- **DeerFlow revision**: `86e0427604daef8e6b55294729a285aa522bf201` (0 core changes)
- **Environment**: `macOS-15.6.1-arm64-arm-64bit` (`arm64`), Python `3.12.13`
- **Sample count**: `N=3` cold-boot cycles and `N=3` warm-wake cycles per entrypoint (`N=9` warm turns per entrypoint)

> **Scope & caveats**
> - This PR contains only the profiler, its recorded JSON artifact, and this summary. The experimental `unit/thin_app.py` entrypoint, `pi_sidecar/`, `drills/bench_three_way.py`, and production runtime edits were removed during PR split; `drills/profile_python_runtime.py` defaults to profiling stock `app.gateway.app:app` (`--entrypoints gateway`).
> - `evidence/python_startup_profile.json` preserves the original `d95ce66` run containing both `full_python_gateway` and the experimental `thin_python_unit` baseline for reference.
> - With only `N=3` samples on a single arm64 laptop, run-to-run variance is substantial. The `comparison` ratios stored in the raw JSON are mechanical ratios from those 3 samples; **no speedup is claimed for pause-to-wake + first reply**, because deferring imports only moves import work from boot (`P2`) to the first turn (`P5`).

## Cold Boot Phase Breakdown (`P1`–`P5`, `N=3`)

All times in `ms` as `median (mean; min–max)`.

| Phase | Step | `full_python_gateway` (`app.gateway.app:app`) | `thin_python_unit` (reference run) |
| :--- | :--- | :--- | :--- |
| **`P1_spawn_and_launcher`** | `Popen` -> `unit/launch.py` -> `os.execv` -> Uvicorn entry -> import start | `199.39` (`200.41`; `171.87–229.97`) | `196.11` (`187.35`; `159.27–206.68`) |
| ↳ sub-step | `spawn_to_uvicorn_entry_ms` | `79.30` (`76.65`; `67.78–82.86`) | `79.38` (`76.88`; `62.43–88.84`) |
| ↳ sub-step | `uvicorn_cli_to_import_start_ms` | `116.53` (`123.76`; `104.09–150.67`) | `116.73` (`110.47`; `96.84–117.84`) |
| **`P2_module_imports`** | ASGI app import wall time | `3322.95` (`3331.74`; `3184.93–3487.33`) | `509.20` (`557.17`; `492.30–670.00`) |
| ↳ CPU / modules / RSS | Import CPU / `sys.modules` (added) / RSS delta | `2097.35 ms` / `3950` (`+3589`) / `+180.90 MiB` | `382.96 ms` / `915` (`+554`) / `+49.81 MiB` |
| **`P3_lifespan_and_sqlite_init`** | ASGI lifespan + schema bootstrap + SQLite pools | `698.61` (`704.95`; `654.75–761.48`) | `1197.53` (`1184.23`; `1077.24–1277.92`) |
| ↳ CPU / modules / RSS | Lifespan CPU / `sys.modules` / RSS after | `504.11 ms` / `4228` / `302.83 MiB` | `730.15 ms` / `2451` / `152.33 MiB` |
| **`P4_host_resume_handshake`** | Post-lifespan readiness + auth + verification | `296.98` (`290.48`; `273.70–300.77`) | `272.58` (`274.95`; `270.89–281.39`) |
| ↳ sub-step | `wait_health_ready_post_lifespan_ms` | `49.33` (`46.39`; `26.44–63.39`) | `27.38` (`30.20`; `27.29–35.92`) |
| ↳ sub-step | `auth_init_or_login_ms` (`cold_initialize`) | `224.65` (`226.16`; `224.12–229.71`) | `235.83` (`234.97`; `232.73–236.35`) |
| ↳ sub-step | `auth_initialize_bcrypt_ms` | `215.57` (`216.91`; `214.26–220.90`) | `221.69` (`221.22`; `218.93–223.03`) |
| ↳ sub-step | `boot_verification_ms` (`/generation`, `/policy`, `/sqlite`) | `15.82` (`gen 4.32`, `pol 2.44`, `sqlite 6.86`) | `7.42` (`gen 2.66`, `pol 1.88`, `sqlite 2.70`) |
| **Total cold `resume()`** | `provision()` + `attach_volume()` + `resume()` | `4611.62` (`4646.95`; `4436.07–4893.15`) | `2378.78` (`2318.53`; `2122.31–2454.51`) |
| **`P5_first_agent_build_and_turn`** | First `/api/bot-unit/admit` -> reply | `925.88` (`907.22`; `866.37–929.41`) | `2765.46` (`2752.75`; `2715.14–2777.65`) |
| ↳ CPU / modules | Child admit CPU / `sys.modules` after turn 1 | `267.03 ms` / `4275` | `1630.28 ms` / `4140` |

## `P2` Import Group Breakdown (Cold Boot)

From the final cold-boot cycle in `evidence/python_startup_profile.json`:

| Import Group | `full_python_gateway` Modules | `full_python_gateway` Self Wall (`ms`) | `thin_python_unit` Modules | `thin_python_unit` Self Wall (`ms`) |
| :--- | :---: | :---: | :---: | :---: |
| `deerflow_core_and_unit` | `507` | `894.53` | `121` | `130.34` |
| `stdlib_and_other` | `1886` (`1525` added) | `890.42` | `447` (`86` added) | `49.94` |
| `deerflow_agents_memory_tiktoken` | `640` | `514.64` | `0` | `0.00` |
| `mcp_and_sandbox` | `140` | `302.51` | `0` | `0.00` |
| `langchain_ecosystem` | `187` | `214.99` | `0` | `0.00` |
| `sqlalchemy_aiosqlite` | `167` | `205.17` | `167` | `146.10` |
| `fastapi_starlette_pydantic` | `168` | `187.78` | `131` | `135.86` |
| `langgraph` | `140` | `115.84` | `0` | `0.00` |
| `unused_gateway_services_channels_oauth` | `72` | `65.83` | `49` | `26.08` |
| `unused_gateway_routers` | `43` | `1.27` | `0` | `0.00` |

Both entrypoints started with `361` modules loaded in `stdlib_and_other` before ASGI app import (`35.83 MiB` RSS for `full_python_gateway`, `37.12 MiB` for `thin_python_unit`).

## Warm Wake, Steady State, and `pgid` RSS (`N=3`, Warm Turns `N=9`)

| Metric | `full_python_gateway` | `thin_python_unit` (reference run) |
| :--- | :--- | :--- |
| Warm wake `resume()` (`ms`) | `4782.15` (`4757.28`; `4539.92–4949.77`) | `1312.75` (`1294.81`; `1165.81–1405.88`) |
| ↳ `P1` / `P2` / `P3` / `P4` medians (`ms`) | `236.58` / `3510.94` / `598.83` / `262.44` | `219.59` / `631.01` / `77.54` / `254.35` |
| ↳ `P4` warm login bcrypt / boot verify (`ms`) | `208.32` / `10.43` | `211.16` / `7.44` |
| Warm wake `P5` `recall` turn (`ms`) | `831.61` (`854.69`; `809.51–922.94`) | `3591.41` (`3625.67`; `3492.79–3792.82`) |
| Pause-to-wake + `recall` E2E (`ms`) | `5613.76` (`5611.97`; `5462.86–5759.28`) | `4805.54` (`4920.49`; `4757.22–5198.70`) |
| `sys.modules` at warm ready | `4228` | `923` |
| Warm turn roundtrip (`N=9`, `ms`) | `480.40` (`486.02`; `408.22–625.04`) | `424.43` (`435.41`; `347.46–522.65`) |
| S3 drain + pause (`ms`) | `192.53` (`212.40`; `191.87–252.81`) | `196.92` (`202.25`; `145.64–264.19`) |
| `pgid` RSS idle ready (`MiB`) | `317.31` | `182.53` |
| `pgid` RSS post-1st-turn (`MiB`) | `331.67` | `279.81` |
| `pgid` RSS post-8-turn (`MiB`) | `285.95` | `264.45` |
| `pgid` RSS paused (`MiB`) | `0.00` | `0.00` |

## SQLite Writer Inventory at `/health/ready`

Both entrypoints reported `4` tracked `wal/full` connections on `db/deerflow.db` at `/health/ready` (`application`, `checkpointer`, `store`, `sync-0`).

- For `full_python_gateway`, `open_sqlite_fds_at_ready` also includes `home/.retrieval/memory-fts5.sqlite3` (opened eagerly during startup).
- For `thin_python_unit`, `home/.retrieval/memory-fts5.sqlite3` appears only in `open_sqlite_fds_after_first_turn` (opened lazily on Turn 1).

## Observations

1. On stock `app.gateway.app:app`, **`P2` eager module imports dominate cold and warm boot** (`3322.95 ms` cold / `3510.94 ms` warm, ~72–73% of `resume()`), adding `3589` modules and `+180.90 MiB` RSS before lifespan even starts.
2. **`P3` lifespan and SQLite init** is the second largest cost on stock Gateway (`698.61 ms` cold / `598.83 ms` warm).
3. **`P1` launcher + Uvicorn CLI** (`~199 ms` cold / `~237 ms` warm) and **`P4` Host handshake** (`~297 ms` cold / `~262 ms` warm, mostly `$dfv2$` bcrypt at `~208–222 ms`; `/generation` + `/policy` + `/sqlite` checks take `~10–16 ms`) are comparatively small.
4. Deferring imports out of boot only moves the cost to the first turn (`P5`), so reducing imports inside DeerFlow itself would be needed to improve wake-to-first-reply latency without duplicating Gateway logic.

## Reproduce (Stock Gateway)

```bash
.venv/bin/python drills/profile_python_runtime.py --cycles 3 --output evidence/python_startup_profile.json
```
