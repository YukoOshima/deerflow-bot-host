"""Granular phase-by-phase Python Bot Runtime startup, CPU, module & pgid RSS profiler.

Measures ``N=3`` cold-boot and warm-wake medians across every step separately
for BOTH ``gateway`` (stock ``app.gateway.app:app``) and ``thin`` (``unit/thin_app.py``)
without modifying any file in ``.runtime/backend``:

  - P1_spawn_and_launcher: subprocess spawn -> ``unit/launch.py`` (``.writer`` flock,
    ``.permit`` validation, ``.generation`` fsync, ``os.execv``) -> Uvicorn Python entry
  - P2_module_imports: ASGI app import, ``len(sys.modules)``, RSS delta, and import-group
    sub-breakdown (FastAPI/Pydantic, SQLAlchemy/aiosqlite, Alembic, LangGraph, LangChain,
    DeerFlow agents/memory/tiktoken, MCP/sandbox, unused Gateway routers/channels/OAuth)
  - P3_lifespan_and_sqlite_init: ASGI lifespan startup + schema bootstrap + checkpointer /
    store / sync engine / DeerMem initialization + live SQLite connection & PRAGMA inventory
  - P4_host_resume_handshake: ``wait_health_ready`` (post-lifespan HTTP readiness probe +
    poll sleep), ``auth_init_or_login`` (cold ``/initialize`` vs warm ``/login/local``
    ``$dfv2$`` bcrypt cost), and ``boot_verification`` (``/generation``, ``/policy``, ``/sqlite``)
  - P5_first_agent_build_and_turn: first ``/api/bot-unit/admit`` -> lazy runtime/graph
    assembly + ``AgentMiddleware`` wrapping -> checkpointer execution -> ``consumer.py``
    delivery, plus warm turn latency (``N=9``), S3 drain + pause latency (``N=3``), and
    full ``pgid`` RSS across Idle Ready, Post-1st-Turn, Post-8-Turn, and Paused (``0 MiB``).
"""

from __future__ import annotations

import argparse
import json
import math
import os
import platform
import secrets
import statistics
import subprocess
import sys
import tempfile
import time
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

import httpx

ROOT = Path(__file__).resolve().parents[1]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))
if str(ROOT / "unit") not in sys.path:
    sys.path.insert(0, str(ROOT / "unit"))

from bot_host.edge.host import Host
from bot_host.units.root_files import place
from bot_host.units.runtime import PLUGIN, SOURCE, ProcessRuntime, checked, free_port

DEFAULT_OUTPUT = ROOT / "evidence/python_startup_profile.json"


def summarize_ms(values: list[float]) -> dict[str, Any]:
    if not values:
        return {
            "count": 0,
            "samples": [],
            "min": 0.0,
            "median": 0.0,
            "p95": 0.0,
            "max": 0.0,
            "mean": 0.0,
        }
    ordered = sorted(values)
    idx95 = min(len(ordered) - 1, max(0, math.ceil(0.95 * len(ordered)) - 1))
    return {
        "count": len(ordered),
        "samples": [round(v, 2) for v in values],
        "min": round(ordered[0], 2),
        "median": round(statistics.median(ordered), 2),
        "p95": round(ordered[idx95], 2),
        "max": round(ordered[-1], 2),
        "mean": round(statistics.fmean(ordered), 2),
    }


def summarize_scalar(values: list[float]) -> dict[str, Any]:
    if not values:
        return {"count": 0, "samples": [], "min": 0.0, "median": 0.0, "max": 0.0, "mean": 0.0}
    ordered = sorted(values)
    return {
        "count": len(ordered),
        "samples": [round(v, 2) for v in values],
        "min": round(ordered[0], 2),
        "median": round(statistics.median(ordered), 2),
        "max": round(ordered[-1], 2),
        "mean": round(statistics.fmean(ordered), 2),
    }


def process_group_rss_mib(leader_pid: int | None) -> tuple[float, list[dict[str, Any]]]:
    """Sum RSS MiB across all live processes in ``leader_pid``'s process group."""
    if not leader_pid:
        return 0.0, []
    out = subprocess.check_output(["ps", "-axo", "pid=,pgid=,rss=,comm="], text=True)
    members: list[dict[str, Any]] = []
    total_kib = 0
    for raw_line in out.splitlines():
        parts = raw_line.strip().split(None, 3)
        if len(parts) < 4:
            continue
        pid_s, pgid_s, rss_s, comm = parts
        if not (pid_s.isdigit() and pgid_s.isdigit() and rss_s.isdigit()):
            continue
        if int(pgid_s) == leader_pid or int(pid_s) == leader_pid:
            rss_kib = int(rss_s)
            total_kib += rss_kib
            members.append(
                {
                    "pid": int(pid_s),
                    "rss_mib": round(rss_kib / 1024.0, 2),
                    "comm": Path(comm).name,
                }
            )
    return round(total_kib / 1024.0, 2), members


def inspect_open_sqlite_fds(pid: int | None, unit_root: Path) -> list[dict[str, Any]]:
    """Inspect open SQLite file descriptors in ``pid`` via ``lsof``."""
    if not pid:
        return []
    try:
        out = subprocess.check_output(["lsof", "-n", "-P", "-p", str(pid)], text=True, stderr=subprocess.DEVNULL)
    except (OSError, subprocess.SubprocessError):
        return []
    root_str = str(unit_root.resolve())
    seen: list[dict[str, Any]] = []
    for line in out.splitlines()[1:]:
        parts = line.split(None, 8)
        if len(parts) < 9:
            continue
        fd = parts[3]
        name = parts[8]
        if any(ext in name for ext in (".db", ".sqlite", ".sqlite3")):
            rel = name[len(root_str) + 1 :] if name.startswith(root_str + "/") else name
            seen.append({"fd": fd, "path": rel})
    return seen


_SITECUSTOMIZE_SOURCE = r'''
import builtins
import json
import os
import resource
import sys
import time
from pathlib import Path

_TRACE_PATH = os.environ.get("BOT_PROFILE_TRACE_FILE")


def _rss_mib() -> float:
    ru = resource.getrusage(resource.RUSAGE_SELF).ru_maxrss
    # macOS reports ru_maxrss in bytes; Linux reports KiB.
    try:
        import subprocess
        out = subprocess.check_output(["ps", "-o", "rss=", "-p", str(os.getpid())], text=True).strip()
        if out.isdigit():
            return round(int(out) / 1024.0, 2)
    except Exception:
        pass
    return round(ru / (1024.0 * 1024.0 if sys.platform == "darwin" else 1024.0), 2)


def _emit(phase: str, **payload) -> None:
    if not _TRACE_PATH:
        return
    rec = {
        "phase": phase,
        "pid": os.getpid(),
        "wall_ns": time.time_ns(),
        "cpu_ns": time.process_time_ns(),
        "rss_mib": _rss_mib(),
        "sys_modules": len(sys.modules),
        **payload,
    }
    with open(_TRACE_PATH, "a", encoding="utf-8") as stream:
        stream.write(json.dumps(rec) + "\n")


def _classify_module(name: str) -> str:
    if name.startswith(("fastapi", "starlette", "pydantic", "pydantic_core", "annotated_types", "typing_inspection")):
        return "fastapi_starlette_pydantic"
    if name.startswith(("sqlalchemy", "aiosqlite", "sqlite3", "greenlet")):
        return "sqlalchemy_aiosqlite"
    if name.startswith(("alembic", "mako")):
        return "alembic_migrations"
    if name.startswith("langgraph"):
        return "langgraph"
    if name.startswith(("langchain", "langsmith")):
        return "langchain_ecosystem"
    if name.startswith(("deerflow.agents", "deerflow.subagents", "tiktoken", "openai")):
        return "deerflow_agents_memory_tiktoken"
    if name.startswith(("deerflow.mcp", "mcp", "deerflow.sandbox", "deerflow.community", "agent_sandbox")):
        return "mcp_and_sandbox"
    if name.startswith(("app.channels", "app.scheduler", "app.mcp_tasks", "app.subagent_batches", "authlib", "cryptography")):
        return "unused_gateway_services_channels_oauth"
    if name.startswith("app.gateway.routers.") and name not in (
        "app.gateway.routers.auth",
        "app.gateway.routers.thread_runs",
        "app.gateway.routers.threads",
        "app.gateway.routers.memory",
    ):
        return "unused_gateway_routers"
    if name.startswith(("deerflow.", "deerflow_extension_api", "app.gateway", "bot", "thin_app", "items", "answers")):
        return "deerflow_core_and_unit"
    return "stdlib_and_other"


def _module_group_counts() -> dict[str, int]:
    counts: dict[str, int] = {}
    for mod_name in list(sys.modules.keys()):
        grp = _classify_module(mod_name)
        counts[grp] = counts.get(grp, 0) + 1
    return dict(sorted(counts.items(), key=lambda kv: (-kv[1], kv[0])))


async def _collect_sqlite_inventory(app) -> list[dict]:
    inventory: list[dict] = []
    root_str = os.getcwd()

    def _rel(p: str) -> str:
        return p[len(root_str) + 1 :] if p and p.startswith(root_str + "/") else p

    def _sync_level(jm, sy) -> str:
        label = {1: "normal", 2: "full"}.get(sy, sy)
        return f"{jm}/{label}"

    # 1. Async SQLAlchemy application engine
    if "deerflow.persistence.engine" in sys.modules:
        from deerflow.persistence import engine as pe
        eng = pe.get_engine()
        if eng is not None:
            async with eng.connect() as conn:
                db_list = (await conn.exec_driver_sql("PRAGMA database_list")).fetchall()
                path = db_list[0][2] if db_list else ""
                jm = (await conn.exec_driver_sql("PRAGMA journal_mode")).scalar()
                sy = (await conn.exec_driver_sql("PRAGMA synchronous")).scalar()
                inventory.append({
                    "role": "application",
                    "driver": "sqlalchemy+aiosqlite",
                    "path": _rel(path),
                    "journal_mode": jm,
                    "synchronous": sy,
                    "level": _sync_level(jm, sy),
                })

    # 2. Checkpointer & Store connections
    for role in ("checkpointer", "store"):
        holder = getattr(getattr(app, "state", None), role, None)
        conn = getattr(holder, "conn", None)
        if conn is None and hasattr(holder, "source_saver"):
            conn = getattr(holder.source_saver, "conn", None)
        if conn is not None:
            async with conn.execute("PRAGMA database_list") as cur:
                row = await cur.fetchone()
                path = row[2] if row else ""
            async with conn.execute("PRAGMA journal_mode") as cur:
                jm = (await cur.fetchone())[0]
            async with conn.execute("PRAGMA synchronous") as cur:
                sy = (await cur.fetchone())[0]
            inventory.append({
                "role": role,
                "driver": type(holder).__name__,
                "path": _rel(path),
                "journal_mode": jm,
                "synchronous": sy,
                "level": _sync_level(jm, sy),
            })

    # 3. Sync SQLAlchemy engines (agents / mcp_oauth)
    sync_pools = []
    if "deerflow.persistence.agents.sql" in sys.modules:
        from deerflow.persistence.agents import sql as asql
        sync_pools = list(asql._engines.values())
    elif hasattr(getattr(app, "state", None), "_sync_engines"):
        sync_pools = list(app.state._sync_engines.values())
    for idx, pool in enumerate(sync_pools):
        with pool.connect() as conn:
            db_list = conn.exec_driver_sql("PRAGMA database_list").fetchall()
            path = db_list[0][2] if db_list else ""
            jm = conn.exec_driver_sql("PRAGMA journal_mode").scalar()
            sy = conn.exec_driver_sql("PRAGMA synchronous").scalar()
            inventory.append({
                "role": f"sync-{idx}",
                "driver": "sqlalchemy+pysqlite",
                "path": _rel(path),
                "journal_mode": jm,
                "synchronous": sy,
                "level": _sync_level(jm, sy),
            })

    # 4. Isolated subagent checkpoint peer saver (if initialized)
    if "deerflow.subagents.checkpoints" in sys.modules:
        from deerflow.subagents import checkpoints as sub_cp
        with sub_cp._registry_lock:
            runtimes = list(sub_cp._runtimes.values())
        for idx, rt in enumerate(runtimes):
            saver = getattr(rt, "saver", None)
            conn = getattr(getattr(saver, "source_saver", saver), "conn", None)
            if conn is not None:
                inventory.append({
                    "role": f"subagent-checkpointer-{idx}",
                    "driver": f"{type(saver).__name__} (isolated thread loop)",
                    "path": "db/deerflow.db",
                    "journal_mode": "wal",
                    "synchronous": 2,
                    "level": "wal/full",
                })

    # 5. DeerMem FTS5 retrieval SQLite index (if initialized)
    if "deerflow.agents.memory.manager" in sys.modules:
        from deerflow.agents.memory import manager as mm
        mgr = getattr(mm, "_memory_manager", None)
        backend = getattr(mgr, "_backend", mgr)
        retrieval = getattr(backend, "_retrieval", None)
        r_conn = getattr(retrieval, "_conn", None)
        if r_conn is not None:
            cur = r_conn.cursor()
            try:
                cur.execute("PRAGMA database_list")
                row = cur.fetchone()
                path = row[2] if row else ""
                cur.execute("PRAGMA journal_mode")
                jm = cur.fetchone()[0]
                cur.execute("PRAGMA synchronous")
                sy = cur.fetchone()[0]
            finally:
                cur.close()
            inventory.append({
                "role": "deermem-fts5-retrieval",
                "driver": "sqlite3 (sync FTS5)",
                "path": _rel(path),
                "journal_mode": jm,
                "synchronous": sy,
                "level": _sync_level(jm, sy),
            })
    return inventory


def _install_uvicorn_hooks() -> None:
    if not _TRACE_PATH:
        return
    orig_args = [str(a) for a in getattr(sys, "orig_argv", sys.argv)]
    if any(a.endswith("launch.py") for a in orig_args):
        _emit("launch_py_entry")
        return
    if not any("uvicorn" in a for a in orig_args):
        return

    _emit("uvicorn_entry")
    import uvicorn.config
    import uvicorn.importer

    orig_import = uvicorn.importer.import_from_string

    def profiled_import_from_string(import_str):
        if str(import_str) not in ("app.gateway.app:app", "thin_app:app"):
            return orig_import(import_str)
        pre_mods = set(sys.modules.keys())
        group_self_ns: dict[str, int] = {}
        orig_imp = builtins.__import__
        stack: list[list] = []

        def timed_import(name, globals=None, locals=None, fromlist=(), level=0):
            t0 = time.perf_counter_ns()
            frame = [0]
            stack.append(frame)
            actual = name
            try:
                mod = orig_imp(name, globals, locals, fromlist, level)
                actual = getattr(mod, "__name__", name) or name
                return mod
            finally:
                stack.pop()
                total = time.perf_counter_ns() - t0
                self_ns = max(0, total - frame[0])
                if stack:
                    stack[-1][0] += total
                grp = _classify_module(actual)
                group_self_ns[grp] = group_self_ns.get(grp, 0) + self_ns

        _emit("p2_import_start", target=str(import_str))
        builtins.__import__ = timed_import
        try:
            loaded_app = orig_import(import_str)
        finally:
            builtins.__import__ = orig_imp

        added_mods = set(sys.modules.keys()) - pre_mods
        added_by_group: dict[str, int] = {}
        for m in added_mods:
            g = _classify_module(m)
            added_by_group[g] = added_by_group.get(g, 0) + 1

        _emit(
            "p2_import_end",
            target=str(import_str),
            added_modules_count=len(added_mods),
            module_groups_total=_module_group_counts(),
            added_modules_by_group=dict(sorted(added_by_group.items(), key=lambda kv: (-kv[1], kv[0]))),
            import_self_wall_ms_by_group={
                k: round(v / 1e6, 2)
                for k, v in sorted(group_self_ns.items(), key=lambda kv: (-kv[1], kv[0]))
            },
        )

        first_admit_recorded = False

        class ASGIProfileWrapper:
            def __getattr__(self, item):
                return getattr(loaded_app, item)

            async def __call__(self, scope, receive, send):
                nonlocal first_admit_recorded
                if scope["type"] == "lifespan":
                    async def wrapped_receive():
                        msg = await receive()
                        if msg["type"] == "lifespan.startup":
                            _emit("p3_lifespan_start")
                        return msg

                    async def wrapped_send(msg):
                        if msg["type"] == "lifespan.startup.complete":
                            inv = await _collect_sqlite_inventory(loaded_app)
                            _emit(
                                "p3_lifespan_end",
                                module_groups_total=_module_group_counts(),
                                sqlite_inventory=inv,
                            )
                        await send(msg)

                    return await loaded_app(scope, wrapped_receive, wrapped_send)

                if scope["type"] == "http" and scope.get("path", "").startswith("/api/bot-unit/admit") and not first_admit_recorded:
                    first_admit_recorded = True
                    _emit("p5_admit_child_start")
                    try:
                        return await loaded_app(scope, receive, send)
                    finally:
                        inv = await _collect_sqlite_inventory(loaded_app)
                        _emit(
                            "p5_admit_child_end",
                            module_groups_total=_module_group_counts(),
                            sqlite_inventory=inv,
                        )
                return await loaded_app(scope, receive, send)

        return ASGIProfileWrapper()

    uvicorn.importer.import_from_string = profiled_import_from_string
    uvicorn.config.import_from_string = profiled_import_from_string


try:
    _install_uvicorn_hooks()
except Exception as _exc:
    if _TRACE_PATH:
        _emit("profiler_hook_error", error=repr(_exc))
'''


class InstrumentedProcessRuntime(ProcessRuntime):
    """``ProcessRuntime`` subclass capturing exact P1–P4 timestamps and child trace events."""

    def __init__(self, root: Path, *, entrypoint: str, hook_dir: Path) -> None:
        super().__init__(root)
        self.entrypoint = entrypoint
        self.hook_dir = hook_dir
        self.last_boot_trace: dict[str, Any] = {}

    def _trace_file(self) -> Path:
        return self._beside(".profile.jsonl")

    def _launch(self, env: dict[str, str], port: int, log: Any) -> subprocess.Popen[bytes]:
        trace_file = self._trace_file()
        trace_file.unlink(missing_ok=True)
        env["BOT_PROFILE_TRACE_FILE"] = str(trace_file)
        env.update(
            PYTHONDONTWRITEBYTECODE="1",
            PYTHONPATH=os.pathsep.join(
                [
                    str(self.hook_dir),
                    str(SOURCE),
                    str(SOURCE / "packages/harness"),
                    str(SOURCE / "packages/extension-api"),
                    str(PLUGIN),
                ]
            ),
        )
        self._spawn_wall_ns = time.time_ns()
        return subprocess.Popen(
            [sys.executable, PLUGIN / "launch.py", "127.0.0.1", str(port)],
            env=env,
            cwd=self.root,
            stdout=log,
            stderr=log,
            start_new_session=True,
        )

    def resume(self) -> None:
        if self.child or not self.lease:
            raise RuntimeError("resume requires an attached stopped unit")
        self.sqlite = self.ended = None
        port = free_port()
        env: dict[str, str] = {
            "PATH": os.environ["PATH"],
            "BOOT_PERMIT": secrets.token_hex(),
            "BOT_SESSION": secrets.token_hex(),
            "DEER_FLOW_INTERNAL_AUTH_TOKEN": secrets.token_hex(),
        }
        if self.entrypoint != "gateway":
            env["BOT_UNIT_ENTRYPOINT"] = self.entrypoint
        if self.display_name:
            env.update(BOT_DISPLAY_NAME=self.display_name, BOT_INSTRUCTIONS=self.instructions)
        if self.policy is not None:
            env["BOT_POLICY"] = json.dumps({k: v for k, v in self.policy.items() if k != "avatar"})
            if self.catalog:
                from bot_host.units.catalog import needs_catalog

                if needs_catalog(self.policy):
                    self.catalog.admit(self.root, self.host_address, self.policy, env)
        generation = None
        if self.generations:
            generation = self.generations.issue_generation(self.root.name)
            env["BOOT_PERMIT"] = json.dumps({**generation, "nonce": env["BOOT_PERMIT"]})
        place(self.root / ".permit", env["BOOT_PERMIT"])
        if edits := self._brokered(env):
            config = (PLUGIN / "config.yaml").read_text()
            for old, new in edits:
                if config.count(old) != 1:
                    raise RuntimeError("unexpected unit config")
                config = config.replace(old, new)
            place(self.root / "unit.yaml", config)
            env["DEER_FLOW_CONFIG_PATH"] = self._config_path()

        t_resume_start_ns = time.time_ns()
        with self.log.open("a") as log:
            self.child = self._launch(env, port, log)
        self.boots += 1
        self.url = f"http://127.0.0.1:{port}"
        self.client = httpx.Client(base_url=self.url, timeout=60, trust_env=False)

        with self._limit(120):
            # Step 4a: Poll GET /health/ready
            t_wait_start_ns = time.time_ns()
            polls = 0
            deadline = time.monotonic() + 90
            while time.monotonic() < deadline and self.child.poll() is None:
                polls += 1
                try:
                    if self.client.get("/health/ready", timeout=2).is_success:
                        break
                except httpx.TransportError:
                    pass
                time.sleep(0.02)
            else:
                raise RuntimeError(f"Gateway failed; see {self.log}")
            t_health_ready_ns = time.time_ns()

            # Step 4b: Auth login/local (warm) or initialize (cold)
            login = self._beside(".login")
            if not login.exists():
                login.write_text(
                    json.dumps(
                        {
                            "email": f"{secrets.token_hex(8)}@example.com",
                            "password": secrets.token_urlsafe(24) + "aA9!",
                        }
                    )
                )
            credentials = json.loads(login.read_text())
            t_login_start_ns = time.time_ns()
            response = self.client.post(
                "/api/v1/auth/login/local",
                data={"username": credentials["email"], "password": credentials["password"]},
            )
            t_login_end_ns = time.time_ns()
            auth_mode = "warm_login_local"
            init_ms = 0.0
            if response.status_code == 401:
                auth_mode = "cold_initialize"
                t_init_start_ns = time.time_ns()
                response = self.client.post("/api/v1/auth/initialize", json=credentials)
                init_ms = (time.time_ns() - t_init_start_ns) / 1e6
            checked(response)
            t_auth_done_ns = time.time_ns()

        # Step 4c: Boot verification (/generation, /policy, /sqlite)
        t_verify_start_ns = time.time_ns()
        self.headers = {"x-boot": env["BOT_SESSION"], "x-csrf-token": self.client.cookies["csrf_token"]}
        gen_ms = 0.0
        if self.generations and generation is not None:
            t_g = time.time_ns()
            applied = checked(self.client.get("/api/bot-unit/generation", headers=self.headers))
            gen_ms = (time.time_ns() - t_g) / 1e6
            if applied != generation:
                raise RuntimeError("Gateway did not verify the expected volume generation")
            self.generations.confirm_generation(self.root.name, generation)
        pol_ms = 0.0
        if "BOT_POLICY" in env:
            t_p = time.time_ns()
            applied = checked(self.client.get("/api/bot-unit/policy", headers=self.headers))
            pol_ms = (time.time_ns() - t_p) / 1e6
            if applied != json.loads(env["BOT_POLICY"]):
                raise RuntimeError("Gateway did not load the requested Bot policy")
        self.control = {
            "x-csrf-token": self.client.cookies["csrf_token"],
            "x-deerflow-internal-token": env["DEER_FLOW_INTERNAL_AUTH_TOKEN"],
        }
        t_sq = time.time_ns()
        with self._limit(30):
            self._verify_sqlite()
        sq_ms = (time.time_ns() - t_sq) / 1e6
        t_resume_done_ns = time.time_ns()

        child_events = self._read_child_events()
        by_phase = {ev["phase"]: ev for ev in child_events}
        p1_end = by_phase["p2_import_start"]["wall_ns"]
        p2_start = by_phase["p2_import_start"]
        p2_end = by_phase["p2_import_end"]
        p3_start = by_phase["p3_lifespan_start"]
        p3_end = by_phase["p3_lifespan_end"]
        uv_entry = by_phase.get("uvicorn_entry", p2_start)

        pgid_rss, pgid_members = process_group_rss_mib(self.child.pid)
        open_fds = inspect_open_sqlite_fds(self.child.pid, self.root)

        self.last_boot_trace = {
            "total_resume_wall_ms": round((t_resume_done_ns - t_resume_start_ns) / 1e6, 2),
            "P1_spawn_and_launcher": {
                "wall_ms": round((p1_end - self._spawn_wall_ns) / 1e6, 2),
                "spawn_to_uvicorn_entry_ms": round((uv_entry["wall_ns"] - self._spawn_wall_ns) / 1e6, 2),
                "uvicorn_cli_to_import_start_ms": round((p1_end - uv_entry["wall_ns"]) / 1e6, 2),
                "uvicorn_entry_cpu_ms": round(uv_entry["cpu_ns"] / 1e6, 2),
                "sys_modules_before_app_import": p2_start["sys_modules"],
                "rss_before_app_import_mib": p2_start["rss_mib"],
            },
            "P2_module_imports": {
                "wall_ms": round((p2_end["wall_ns"] - p2_start["wall_ns"]) / 1e6, 2),
                "cpu_ms": round((p2_end["cpu_ns"] - p2_start["cpu_ns"]) / 1e6, 2),
                "sys_modules_after": p2_end["sys_modules"],
                "added_modules": p2_end["added_modules_count"],
                "rss_after_mib": p2_end["rss_mib"],
                "rss_delta_mib": round(p2_end["rss_mib"] - p2_start["rss_mib"], 2),
                "module_groups_total": p2_end["module_groups_total"],
                "added_modules_by_group": p2_end["added_modules_by_group"],
                "import_self_wall_ms_by_group": p2_end["import_self_wall_ms_by_group"],
            },
            "P3_lifespan_and_sqlite_init": {
                "wall_ms": round((p3_end["wall_ns"] - p3_start["wall_ns"]) / 1e6, 2),
                "cpu_ms": round((p3_end["cpu_ns"] - p3_start["cpu_ns"]) / 1e6, 2),
                "uvicorn_server_bind_gap_ms": round((p3_start["wall_ns"] - p2_end["wall_ns"]) / 1e6, 2),
                "sys_modules_after": p3_end["sys_modules"],
                "rss_after_mib": p3_end["rss_mib"],
                "rss_delta_mib": round(p3_end["rss_mib"] - p2_end["rss_mib"], 2),
                "sqlite_writer_count": len(p3_end["sqlite_inventory"]),
                "sqlite_inventory": p3_end["sqlite_inventory"],
                "open_sqlite_fds": open_fds,
            },
            "P4_host_resume_handshake": {
                "total_post_lifespan_handshake_ms": round((t_resume_done_ns - p3_end["wall_ns"]) / 1e6, 2),
                "wait_health_ready_from_spawn_ms": round((t_health_ready_ns - t_wait_start_ns) / 1e6, 2),
                "wait_health_ready_post_lifespan_ms": round(max(0.0, (t_health_ready_ns - p3_end["wall_ns"]) / 1e6), 2),
                "health_poll_attempts": polls,
                "auth_mode": auth_mode,
                "auth_init_or_login_ms": round((t_auth_done_ns - t_login_start_ns) / 1e6, 2),
                "auth_login_probe_ms": round((t_login_end_ns - t_login_start_ns) / 1e6, 2),
                "auth_initialize_ms": round(init_ms, 2),
                "boot_verification_ms": round((t_resume_done_ns - t_verify_start_ns) / 1e6, 2),
                "verify_generation_ms": round(gen_ms, 2),
                "verify_policy_ms": round(pol_ms, 2),
                "verify_sqlite_ms": round(sq_ms, 2),
            },
            "idle_ready_pgid_rss_mib": pgid_rss,
            "idle_ready_processes": pgid_members,
        }

    def _read_child_events(self) -> list[dict[str, Any]]:
        tf = self._trace_file()
        if not tf.exists():
            return []
        return [json.loads(line) for line in tf.read_text(encoding="utf-8").splitlines() if line.strip()]

    def destroy(self) -> None:
        super().destroy()
        self._trace_file().unlink(missing_ok=True)


def profile_entrypoint(base_dir: Path, entrypoint: str, cycles: int) -> dict[str, Any]:
    hook_dir = base_dir / "hooks"
    hook_dir.mkdir(parents=True, exist_ok=True)
    (hook_dir / "sitecustomize.py").write_text(_SITECUSTOMIZE_SOURCE, encoding="utf-8")

    sub = base_dir / f"profile-{entrypoint}"
    sub.mkdir(parents=True, exist_ok=True)

    class ConfiguredProfileRuntime(InstrumentedProcessRuntime):
        def __init__(self, unit_root: Path) -> None:
            super().__init__(unit_root, entrypoint=entrypoint, hook_dir=hook_dir)

    service = Host(sub / "host", idle=600)
    service.backend = ConfiguredProfileRuntime

    cold_boots: list[dict[str, Any]] = []
    warm_boots: list[dict[str, Any]] = []
    cold_p5_turns_ms: list[float] = []
    cold_p5_admit_cpu_ms: list[float] = []
    warm_p5_turns_ms: list[float] = []
    pause_to_wake_e2e_ms: list[float] = []
    warm_turn_samples_ms: list[float] = []
    drain_pause_samples_ms: list[float] = []

    rss_idle_samples: list[float] = []
    rss_turn1_samples: list[float] = []
    rss_turn8_samples: list[float] = []
    rss_paused_samples: list[float] = []
    post_turn1_modules_samples: list[float] = []
    post_turn1_sqlite_inventory: list[dict[str, Any]] = []
    post_turn1_open_fds: list[dict[str, Any]] = []

    try:
        for cycle in range(1, cycles + 1):
            bot = f"bot{cycle}"
            route = f"chat{cycle}"
            ext_route = f"ext{cycle}"
            marker = f"cedar-{cycle}"

            service.execute(
                "register",
                bot,
                route,
                f"Bot{cycle}",
                "Keep concise notes.",
                {"avatar": "bot", "model": "default", "tools": ["memory_add", "memory_search", "write_file", "read_file"], "skills": ["summarize"]},
            )
            service.execute("external", bot, ext_route)
            worker = service.pumps[bot]
            unit: InstrumentedProcessRuntime = worker.runtime  # type: ignore[assignment]
            worker.shutdown.set()
            worker.join(timeout=30)

            # ── Cold Boot (P1..P4) ───────────────────────────────────────────
            t_cold0 = time.perf_counter()
            unit.provision()
            unit.attach_volume()
            unit.resume()
            _cold_wall_ms = (time.perf_counter() - t_cold0) * 1000.0
            cold_trace = dict(unit.last_boot_trace)
            cold_trace["host_provision_attach_resume_ms"] = round(_cold_wall_ms, 2)
            cold_boots.append(cold_trace)
            rss_idle_samples.append(cold_trace["idle_ready_pgid_rss_mib"])

            # ── P5: First Agent Build & Turn (consumer.py -> /admit -> reply) ─
            service.store.accept(route, f"c{cycle}-t1", f"remember {marker}")
            t_p5 = time.perf_counter()
            assert worker.attempt(service.store.pending(bot)) is True
            p5_ms = (time.perf_counter() - t_p5) * 1000.0
            assert "write_file: OK" in service.store.receipt(bot, 1)["reply"]
            cold_p5_turns_ms.append(p5_ms)

            events_after_t1 = {ev["phase"]: ev for ev in unit._read_child_events()}
            if "p5_admit_child_end" in events_after_t1 and "p5_admit_child_start" in events_after_t1:
                s_ev = events_after_t1["p5_admit_child_start"]
                e_ev = events_after_t1["p5_admit_child_end"]
                cold_p5_admit_cpu_ms.append((e_ev["cpu_ns"] - s_ev["cpu_ns"]) / 1e6)
                post_turn1_modules_samples.append(float(e_ev["sys_modules"]))
                if cycle == cycles:
                    post_turn1_sqlite_inventory = e_ev["sqlite_inventory"]
                    post_turn1_open_fds = inspect_open_sqlite_fds(unit.child.pid, unit.root)

            t1_pgid_rss, _ = process_group_rss_mib(unit.child.pid)
            rss_turn1_samples.append(t1_pgid_rss)

            # ── 3 Warm Turns per cycle (N=9 across 3 cycles) ────────────────
            for w_idx in range(1, 4):
                seq = 1 + w_idx
                service.store.accept(route, f"c{cycle}-w{w_idx}", f"warm ping {w_idx}")
                t_w = time.perf_counter()
                assert worker.attempt(service.store.pending(bot)) is True
                w_ms = (time.perf_counter() - t_w) * 1000.0
                assert f"warm ping {w_idx}" in service.store.receipt(bot, seq)["reply"]
                warm_turn_samples_ms.append(w_ms)

            # Complete up to 8 turns on this boot to measure Post-8-Turn pgid RSS
            service.store.accept(route, f"c{cycle}-t5", "recall")
            assert worker.attempt(service.store.pending(bot)) is True
            service.store.accept(route, f"c{cycle}-t6", "checkpoint six")
            assert worker.attempt(service.store.pending(bot)) is True
            unit.items({"key": f"it-{cycle}", "action": "create", "title": "Profile item"})
            service.store.accept(ext_route, f"c{cycle}-t7", "external hello")
            assert worker.attempt(service.store.pending(bot)) is True
            service.store.accept(ext_route, f"c{cycle}-t8", "remember blocked")
            assert worker.attempt(service.store.pending(bot)) is True

            t8_pgid_rss, _ = process_group_rss_mib(unit.child.pid)
            rss_turn8_samples.append(t8_pgid_rss)

            # ── S3 Drain + Pause to 0 MiB ───────────────────────────────────
            leader_pid = unit.child.pid
            t_dp = time.perf_counter()
            drain_res = unit.drain()
            unit.pause()
            dp_ms = (time.perf_counter() - t_dp) * 1000.0
            assert drain_res in (None, "drained")
            drain_pause_samples_ms.append(dp_ms)
            paused_rss, _ = process_group_rss_mib(leader_pid)
            rss_paused_samples.append(paused_rss)

            # ── Warm Wake on Existing Volume + Durable Recall Turn ──────────
            service.store.accept(route, f"c{cycle}-wake", "recall")
            wake_event = service.store.pending(bot)
            t_wake0 = time.perf_counter()
            unit.provision()
            unit.attach_volume()
            unit.resume()
            warm_boot_ms = (time.perf_counter() - t_wake0) * 1000.0
            warm_trace = dict(unit.last_boot_trace)
            warm_trace["host_provision_attach_resume_ms"] = round(warm_boot_ms, 2)
            warm_boots.append(warm_trace)

            t_wp5 = time.perf_counter()
            assert worker.attempt(wake_event) is True
            wp5_ms = (time.perf_counter() - t_wp5) * 1000.0
            wake_e2e_ms = (time.perf_counter() - t_wake0) * 1000.0
            wake_reply = service.store.receipt(bot, 9)["reply"]
            assert f"Notebook preference: {marker}" in wake_reply and f"File entry: {marker}" in wake_reply
            warm_p5_turns_ms.append(wp5_ms)
            pause_to_wake_e2e_ms.append(wake_e2e_ms)

            unit.drain()
            unit.pause()
    finally:
        service.close()

    def _agg_phase(boots: list[dict[str, Any]], phase_key: str, field: str) -> dict[str, Any]:
        return summarize_ms([float(b[phase_key][field]) for b in boots])

    last_cold = cold_boots[-1]
    last_warm = warm_boots[-1]

    return {
        "entrypoint": entrypoint,
        "cycles": cycles,
        "cold_boot_phases": {
            "total_provision_attach_resume_ms": summarize_ms([b["host_provision_attach_resume_ms"] for b in cold_boots]),
            "P1_spawn_and_launcher": {
                "wall_ms": _agg_phase(cold_boots, "P1_spawn_and_launcher", "wall_ms"),
                "spawn_to_uvicorn_entry_ms": _agg_phase(cold_boots, "P1_spawn_and_launcher", "spawn_to_uvicorn_entry_ms"),
                "uvicorn_cli_to_import_start_ms": _agg_phase(cold_boots, "P1_spawn_and_launcher", "uvicorn_cli_to_import_start_ms"),
                "uvicorn_entry_cpu_ms": _agg_phase(cold_boots, "P1_spawn_and_launcher", "uvicorn_entry_cpu_ms"),
                "sys_modules_before_app_import": last_cold["P1_spawn_and_launcher"]["sys_modules_before_app_import"],
                "rss_before_app_import_mib": last_cold["P1_spawn_and_launcher"]["rss_before_app_import_mib"],
            },
            "P2_module_imports": {
                "wall_ms": _agg_phase(cold_boots, "P2_module_imports", "wall_ms"),
                "cpu_ms": _agg_phase(cold_boots, "P2_module_imports", "cpu_ms"),
                "sys_modules_after": last_cold["P2_module_imports"]["sys_modules_after"],
                "added_modules": last_cold["P2_module_imports"]["added_modules"],
                "rss_after_mib": summarize_scalar([b["P2_module_imports"]["rss_after_mib"] for b in cold_boots]),
                "rss_delta_mib": summarize_scalar([b["P2_module_imports"]["rss_delta_mib"] for b in cold_boots]),
                "module_groups_total": last_cold["P2_module_imports"]["module_groups_total"],
                "added_modules_by_group": last_cold["P2_module_imports"]["added_modules_by_group"],
                "import_self_wall_ms_by_group": last_cold["P2_module_imports"]["import_self_wall_ms_by_group"],
            },
            "P3_lifespan_and_sqlite_init": {
                "wall_ms": _agg_phase(cold_boots, "P3_lifespan_and_sqlite_init", "wall_ms"),
                "cpu_ms": _agg_phase(cold_boots, "P3_lifespan_and_sqlite_init", "cpu_ms"),
                "sys_modules_after": last_cold["P3_lifespan_and_sqlite_init"]["sys_modules_after"],
                "rss_after_mib": summarize_scalar([b["P3_lifespan_and_sqlite_init"]["rss_after_mib"] for b in cold_boots]),
                "rss_delta_mib": summarize_scalar([b["P3_lifespan_and_sqlite_init"]["rss_delta_mib"] for b in cold_boots]),
                "sqlite_writer_count_at_ready": last_cold["P3_lifespan_and_sqlite_init"]["sqlite_writer_count"],
                "sqlite_inventory_at_ready": last_cold["P3_lifespan_and_sqlite_init"]["sqlite_inventory"],
                "open_sqlite_fds_at_ready": last_cold["P3_lifespan_and_sqlite_init"]["open_sqlite_fds"],
            },
            "P4_host_resume_handshake": {
                "total_post_lifespan_handshake_ms": _agg_phase(cold_boots, "P4_host_resume_handshake", "total_post_lifespan_handshake_ms"),
                "wait_health_ready_from_spawn_ms": _agg_phase(cold_boots, "P4_host_resume_handshake", "wait_health_ready_from_spawn_ms"),
                "wait_health_ready_post_lifespan_ms": _agg_phase(cold_boots, "P4_host_resume_handshake", "wait_health_ready_post_lifespan_ms"),
                "auth_mode": "cold_initialize",
                "auth_init_or_login_ms": _agg_phase(cold_boots, "P4_host_resume_handshake", "auth_init_or_login_ms"),
                "auth_login_probe_ms": _agg_phase(cold_boots, "P4_host_resume_handshake", "auth_login_probe_ms"),
                "auth_initialize_bcrypt_ms": _agg_phase(cold_boots, "P4_host_resume_handshake", "auth_initialize_ms"),
                "boot_verification_ms": _agg_phase(cold_boots, "P4_host_resume_handshake", "boot_verification_ms"),
                "verify_generation_ms": _agg_phase(cold_boots, "P4_host_resume_handshake", "verify_generation_ms"),
                "verify_policy_ms": _agg_phase(cold_boots, "P4_host_resume_handshake", "verify_policy_ms"),
                "verify_sqlite_ms": _agg_phase(cold_boots, "P4_host_resume_handshake", "verify_sqlite_ms"),
            },
            "P5_first_agent_build_and_turn": {
                "first_turn_end_to_end_ms": summarize_ms(cold_p5_turns_ms),
                "child_admit_cpu_ms": summarize_ms(cold_p5_admit_cpu_ms),
                "sys_modules_after_first_turn": int(post_turn1_modules_samples[-1]) if post_turn1_modules_samples else 0,
                "sqlite_writer_count_after_first_turn": len(post_turn1_sqlite_inventory),
                "sqlite_inventory_after_first_turn": post_turn1_sqlite_inventory,
                "open_sqlite_fds_after_first_turn": post_turn1_open_fds,
            },
        },
        "warm_wake_phases": {
            "total_provision_attach_resume_ms": summarize_ms([b["host_provision_attach_resume_ms"] for b in warm_boots]),
            "P1_spawn_and_launcher_wall_ms": _agg_phase(warm_boots, "P1_spawn_and_launcher", "wall_ms"),
            "P2_module_imports_wall_ms": _agg_phase(warm_boots, "P2_module_imports", "wall_ms"),
            "P3_lifespan_and_sqlite_init_wall_ms": _agg_phase(warm_boots, "P3_lifespan_and_sqlite_init", "wall_ms"),
            "P4_post_lifespan_handshake_ms": _agg_phase(warm_boots, "P4_host_resume_handshake", "total_post_lifespan_handshake_ms"),
            "P4_auth_login_bcrypt_ms": _agg_phase(warm_boots, "P4_host_resume_handshake", "auth_login_probe_ms"),
            "P4_boot_verification_ms": _agg_phase(warm_boots, "P4_host_resume_handshake", "boot_verification_ms"),
            "P5_wake_recall_turn_ms": summarize_ms(warm_p5_turns_ms),
            "pause_to_wake_plus_recall_end_to_end_ms": summarize_ms(pause_to_wake_e2e_ms),
            "warm_sys_modules_at_ready": last_warm["P3_lifespan_and_sqlite_init"]["sys_modules_after"],
        },
        "steady_state_and_lifecycle": {
            "warm_turn_roundtrip_ms": summarize_ms(warm_turn_samples_ms),
            "s3_drain_and_pause_ms": summarize_ms(drain_pause_samples_ms),
            "pgid_rss_mib": {
                "idle_ready": summarize_scalar(rss_idle_samples),
                "post_1st_turn": summarize_scalar(rss_turn1_samples),
                "post_8_turn": summarize_scalar(rss_turn8_samples),
                "paused": summarize_scalar(rss_paused_samples),
            },
        },
    }


def run_profile(
    cycles: int = 3,
    output_path: Path = DEFAULT_OUTPUT,
    entrypoints: tuple[str, ...] = ("gateway",),
) -> dict[str, Any]:
    if "thin" in entrypoints and not (PLUGIN / "thin_app.py").exists():
        raise SystemExit("thin entrypoint is not present in this checkout (unit/thin_app.py missing)")
    os.umask(0o077)
    profiles: dict[str, Any] = {}
    with tempfile.TemporaryDirectory(prefix=".state-pyprofile-", dir=str(ROOT)) as tmp_str:
        base_dir = Path(tmp_str)
        # Prime OS filesystem cache with one quick import so neither first-run contestant pays cold dylib fault skew.
        subprocess.run(
            [sys.executable, "-c", "import fastapi, sqlalchemy, aiosqlite, langgraph"],
            check=True,
            stdout=subprocess.DEVNULL,
            stderr=subprocess.DEVNULL,
        )
        if "gateway" in entrypoints:
            profiles["full_python_gateway"] = profile_entrypoint(base_dir, "gateway", cycles)
        if "thin" in entrypoints:
            profiles["thin_python_unit"] = profile_entrypoint(base_dir, "thin", cycles)

    report: dict[str, Any] = {
        "schema_version": "1.0",
        "generated_at_utc": datetime.now(UTC).isoformat(),
        "deerflow_revision": (SOURCE.parent / "revision").read_text(encoding="utf-8").strip(),
        "environment": {
            "platform": platform.platform(),
            "machine": platform.machine(),
            "python_version": platform.python_version(),
        },
        "cycles": cycles,
        "profiles": profiles,
    }
    if "full_python_gateway" in profiles and "thin_python_unit" in profiles:
        gw = profiles["full_python_gateway"]
        thin = profiles["thin_python_unit"]
        gw_cold = gw["cold_boot_phases"]["total_provision_attach_resume_ms"]["median"]
        thin_cold = thin["cold_boot_phases"]["total_provision_attach_resume_ms"]["median"]
        gw_wake = gw["warm_wake_phases"]["pause_to_wake_plus_recall_end_to_end_ms"]["median"]
        thin_wake = thin["warm_wake_phases"]["pause_to_wake_plus_recall_end_to_end_ms"]["median"]
        gw_idle_rss = gw["steady_state_and_lifecycle"]["pgid_rss_mib"]["idle_ready"]["median"]
        thin_idle_rss = thin["steady_state_and_lifecycle"]["pgid_rss_mib"]["idle_ready"]["median"]
        gw_t8_rss = gw["steady_state_and_lifecycle"]["pgid_rss_mib"]["post_8_turn"]["median"]
        thin_t8_rss = thin["steady_state_and_lifecycle"]["pgid_rss_mib"]["post_8_turn"]["median"]
        report["comparison"] = {
            "cold_boot_to_ready_speedup_x": round(gw_cold / thin_cold, 2) if thin_cold else 0.0,
            "cold_boot_saved_ms": round(gw_cold - thin_cold, 2),
            "pause_to_wake_recall_e2e_speedup_x": round(gw_wake / thin_wake, 2) if thin_wake else 0.0,
            "pause_to_wake_recall_saved_ms": round(gw_wake - thin_wake, 2),
            "ready_modules_reduction": {
                "full_gateway": gw["cold_boot_phases"]["P3_lifespan_and_sqlite_init"]["sys_modules_after"],
                "thin_unit": thin["cold_boot_phases"]["P3_lifespan_and_sqlite_init"]["sys_modules_after"],
                "saved_modules": (
                    gw["cold_boot_phases"]["P3_lifespan_and_sqlite_init"]["sys_modules_after"]
                    - thin["cold_boot_phases"]["P3_lifespan_and_sqlite_init"]["sys_modules_after"]
                ),
            },
            "idle_ready_pgid_rss_reduction_x": round(gw_idle_rss / thin_idle_rss, 2) if thin_idle_rss else 0.0,
            "post_8_turn_pgid_rss_reduction_x": round(gw_t8_rss / thin_t8_rss, 2) if thin_t8_rss else 0.0,
        }
    output_path.parent.mkdir(parents=True, exist_ok=True)
    output_path.write_text(json.dumps(report, indent=2) + "\n", encoding="utf-8")
    return report


def main() -> None:
    parser = argparse.ArgumentParser(description="Granular P1-P5 Python Bot Runtime startup & pgid RSS profiler")
    parser.add_argument("--cycles", type=int, default=3, help="Number of cold & warm cycles per runtime (default: 3)")
    parser.add_argument(
        "--entrypoints",
        nargs="+",
        choices=("gateway", "thin"),
        default=["gateway"],
        help="Entrypoints to profile (default: gateway; thin requires unit/thin_app.py)",
    )
    parser.add_argument("--output", type=Path, default=DEFAULT_OUTPUT, help="Output JSON artifact path")
    args = parser.parse_args()
    report = run_profile(cycles=args.cycles, output_path=args.output, entrypoints=tuple(args.entrypoints))
    profiles = report["profiles"]
    lines = [f"Profile saved to {args.output}"]
    for key, prof in profiles.items():
        lines.append(
            f"  [{key}] Cold Boot (resume): {prof['cold_boot_phases']['total_provision_attach_resume_ms']['median']} ms | "
            f"Warm Wake+Recall E2E: {prof['warm_wake_phases']['pause_to_wake_plus_recall_end_to_end_ms']['median']} ms | "
            f"Modules at Ready: {prof['cold_boot_phases']['P3_lifespan_and_sqlite_init']['sys_modules_after']} | "
            f"pgid RSS (Idle / 8-Turn): "
            f"{prof['steady_state_and_lifecycle']['pgid_rss_mib']['idle_ready']['median']} / "
            f"{prof['steady_state_and_lifecycle']['pgid_rss_mib']['post_8_turn']['median']} MiB"
        )
    print("\n".join(lines))


if __name__ == "__main__":
    main()
