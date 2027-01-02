/**
 * Co-located `wal/full` SQLite backend for the `pi-durable` Bot Unit Sidecar.
 *
 * Uses Node 22.19+/24's built-in `node:sqlite` (`DatabaseSync`) on `<unit_root>/db/deerflow.db`
 * with strict `PRAGMA journal_mode = WAL; PRAGMA synchronous = FULL; PRAGMA busy_timeout = 5000;`
 * and shares one serialized `BEGIN IMMEDIATE ... COMMIT` mutation queue across:
 *   1. `@earendil-works/pi-durable`'s `SqliteStorage` (`pi_*` tables by default)
 *   2. `turns` & `memory_outbox` (exact `unit/ov_outbox.py` schema & state machine)
 *   3. `bot_unit_items` & `bot_unit_item_requests` (exact `unit/items.py` schema & rules)
 *   4. `bot_unit_auth`, `bot_unit_threads`, and `bot_unit_runs` (admin auth & run ledger)
 */

import { createHash, randomBytes, randomUUID, scryptSync, timingSafeEqual } from "node:crypto";
import { existsSync, mkdirSync, unlinkSync, writeFileSync } from "node:fs";
import { dirname, join } from "node:path";
import { DatabaseSync } from "node:sqlite";

import { SqliteStorage } from "@earendil-works/pi-durable/storage/sqlite";
import { NodeSqliteDatabase } from "@earendil-works/pi-durable/storage/sqlite/node";

// ── OpenViking Session ID & Sequence Digest (byte-for-byte parity with Python) ──

const SAFE_PEER_RE = /^[a-z0-9][a-z0-9_-]{0,63}$/;
const GENERATED_PEER_PREFIX = "df-agent-";
const SESSION_NAMESPACE_V1 = "deerflow-openviking-adapter-v1";
const SESSION_NAMESPACE_V2 = "deerflow-openviking-adapter-v2";
const DEFAULT_AGENT_SCOPE = "__default__";

export function isSafePeerId(value: string): boolean {
	return SAFE_PEER_RE.test(value);
}

export function canonicalPeerId(
	agentName: string | null | undefined,
	defaultPeerId = "deerflow",
): string {
	if (agentName === null || agentName === undefined) {
		return defaultPeerId;
	}
	const value = String(agentName).trim().toLowerCase();
	if (!value || value === DEFAULT_AGENT_SCOPE) {
		throw new Error(`Invalid OpenViking peer scope: ${JSON.stringify(agentName)}`);
	}
	if (isSafePeerId(value) && value !== defaultPeerId && !value.startsWith(GENERATED_PEER_PREFIX)) {
		return value;
	}
	const digest = createHash("sha256").update(value, "utf8").digest("hex").slice(0, 32);
	return `${GENERATED_PEER_PREFIX}${digest}`;
}

export function sessionId(
	ownerUserId: string,
	peerId: string,
	threadId: string,
	tenantId: string | null = null,
): string {
	const raw =
		tenantId === null
			? `${SESSION_NAMESPACE_V1}\0${ownerUserId}\0${peerId}\0${threadId}`
			: `${SESSION_NAMESPACE_V2}\0${tenantId}\0${ownerUserId}\0${peerId}\0${threadId}`;
	const digest = createHash("sha256").update(raw, "utf8").digest("hex");
	return `df_${digest.slice(0, 48)}`;
}

export function isExternalThread(threadId: string | null | undefined, peerId?: string | null): boolean {
	if (typeof threadId === "string" && threadId.startsWith("ext-")) {
		return true;
	}
	if (typeof peerId === "string" && peerId.trim().toLowerCase() === "external") {
		return true;
	}
	return false;
}

/** Canonical sorted-keys compact JSON serializer matching Python `json.dumps(..., sort_keys=True, separators=(",", ":"), ensure_ascii=False)`. */
export function canonicalJson(value: unknown): string {
	if (value === null || value === undefined) {
		return "null";
	}
	if (typeof value === "boolean" || typeof value === "number") {
		return JSON.stringify(value);
	}
	if (typeof value === "string") {
		return JSON.stringify(value);
	}
	if (Array.isArray(value)) {
		return `[${value.map((item) => canonicalJson(item)).join(",")}]`;
	}
	if (typeof value === "object") {
		const record = value as Record<string, unknown>;
		const keys = Object.keys(record).sort();
		const pairs = keys.map((k) => `${JSON.stringify(k)}:${canonicalJson(record[k])}`);
		return `{${pairs.join(",")}}`;
	}
	return JSON.stringify(String(value));
}

/** Canonical Python-style `json.dumps(..., sort_keys=True)` WITH default spaces `(", ", ": ")` for `unit/items.py` digest parity! */
function pythonDefaultSortedJson(value: unknown): string {
	if (value === null || value === undefined) {
		return "null";
	}
	if (typeof value === "boolean" || typeof value === "number") {
		return JSON.stringify(value);
	}
	if (typeof value === "string") {
		return JSON.stringify(value).replace(/[\u007f-\uffff]/g, (ch) => {
			return `\\u${ch.charCodeAt(0).toString(16).padStart(4, "0")}`;
		});
	}
	if (Array.isArray(value)) {
		return `[${value.map((item) => pythonDefaultSortedJson(item)).join(", ")}]`;
	}
	if (typeof value === "object") {
		const record = value as Record<string, unknown>;
		const keys = Object.keys(record).sort();
		const pairs = keys.map((k) => `${pythonDefaultSortedJson(k)}: ${pythonDefaultSortedJson(record[k])}`);
		return `{${pairs.join(", ")}}`;
	}
	return JSON.stringify(String(value));
}

export function messageSignature(message: Record<string, unknown>): string {
	const additionalKwargs =
		message.additional_kwargs && typeof message.additional_kwargs === "object" && !Array.isArray(message.additional_kwargs)
			? (message.additional_kwargs as Record<string, unknown>)
			: {};
	let toolCalls = message.tool_calls;
	if (!toolCalls || (Array.isArray(toolCalls) && toolCalls.length === 0)) {
		toolCalls = additionalKwargs.tool_calls ?? [];
	}
	const normalized = {
		content: message.content ?? "",
		id: message.id ?? null,
		role: (message.type as string | undefined) || (message.role as string | undefined) || null,
		tool_call_id: (message.tool_call_id as string | undefined) || (message.tool_id as string | undefined) || null,
		tool_calls: toolCalls,
		tool_name: (message.name as string | undefined) || (message.tool_name as string | undefined) || null,
		tool_status: (message.status as string | undefined) || (message.tool_status as string | undefined) || null,
	};
	return createHash("sha256").update(canonicalJson(normalized), "utf8").digest("hex");
}

export function sequenceDigest(signatures: readonly string[]): string {
	const hash = createHash("sha256");
	const lenBuf = Buffer.allocUnsafe(8);
	for (const sig of signatures) {
		const encoded = Buffer.from(sig, "utf8");
		lenBuf.writeBigUInt64BE(BigInt(encoded.length), 0);
		hash.update(lenBuf);
		hash.update(encoded);
	}
	return hash.digest("hex");
}

export function batchEndpoint(memoryUrl: string): string {
	const base = memoryUrl.replace(/\/+$/, "");
	if (base.endsWith("/v1/memory")) {
		return `${base}/outbox/batch`;
	}
	return `${base}/v1/memory/outbox/batch`;
}

export function recallEndpoint(memoryUrl: string): string {
	const base = memoryUrl.replace(/\/+$/, "");
	if (base.endsWith("/v1/memory")) {
		return `${base}/recall`;
	}
	return `${base}/v1/memory/recall`;
}

// ── Co-Located SQLite Schemas ──

export const OUTBOX_SCHEMA_SQL = `
CREATE TABLE IF NOT EXISTS turns (
    turn_id TEXT PRIMARY KEY,
    thread_id TEXT NOT NULL,
    request_id TEXT NOT NULL UNIQUE,
    reply_text TEXT NOT NULL,
    created_at REAL NOT NULL
);

CREATE TABLE IF NOT EXISTS memory_outbox (
    outbox_id INTEGER PRIMARY KEY AUTOINCREMENT,
    unit_scope TEXT NOT NULL,
    session_id TEXT NOT NULL,
    peer_id TEXT NOT NULL,
    thread_id TEXT NOT NULL,
    turn_id TEXT NOT NULL,
    sequence_digest TEXT NOT NULL,
    message_count INTEGER NOT NULL,
    payload_json TEXT NOT NULL,
    state TEXT NOT NULL DEFAULT 'pending'
        CHECK (state IN ('pending', 'inflight', 'flushed', 'failed')),
    attempts INTEGER NOT NULL DEFAULT 0,
    last_error TEXT,
    remote_receipt_id TEXT,
    created_at REAL NOT NULL,
    updated_at REAL NOT NULL,
    flushed_at REAL,
    UNIQUE (session_id, sequence_digest)
);

CREATE INDEX IF NOT EXISTS idx_memory_outbox_state_created
    ON memory_outbox (state, outbox_id);
`;

export const ITEMS_SCHEMA_SQL = [
	`CREATE TABLE IF NOT EXISTS bot_unit_items(
        id TEXT PRIMARY KEY, title TEXT NOT NULL,
        state TEXT NOT NULL CHECK(state IN ('planned', 'in_progress', 'waiting', 'needs_you', 'done', 'canceled')),
        prompt TEXT, revision INTEGER NOT NULL, created_at REAL NOT NULL, updated_at REAL NOT NULL,
        CHECK((state = 'needs_you') = (prompt IS NOT NULL)))`,
	`CREATE TABLE IF NOT EXISTS bot_unit_item_requests(
        key TEXT PRIMARY KEY, digest TEXT NOT NULL, result TEXT NOT NULL, created_at REAL NOT NULL)`,
] as const;

export const UNIT_CONTROL_SCHEMA_SQL = `
CREATE TABLE IF NOT EXISTS bot_unit_auth (
    singleton INTEGER PRIMARY KEY CHECK (singleton = 1),
    user_id TEXT NOT NULL,
    email TEXT NOT NULL UNIQUE,
    password_salt TEXT NOT NULL,
    password_hash TEXT NOT NULL,
    created_at REAL NOT NULL
);

CREATE TABLE IF NOT EXISTS bot_unit_threads (
    thread_id TEXT PRIMARY KEY,
    conversation_id INTEGER NOT NULL UNIQUE,
    audience TEXT NOT NULL CHECK (audience IN ('owner', 'external')),
    created_at REAL NOT NULL
);

CREATE TABLE IF NOT EXISTS bot_unit_runs (
    run_id TEXT PRIMARY KEY,
    thread_id TEXT NOT NULL,
    idempotency_key TEXT NOT NULL UNIQUE,
    assistant_id TEXT NOT NULL,
    status TEXT NOT NULL CHECK (status IN ('pending', 'running', 'success', 'error', 'interrupted', 'timeout')),
    stop_reason TEXT,
    error TEXT,
    reply_text TEXT,
    user_text TEXT,
    external_filtered INTEGER NOT NULL DEFAULT 0,
    boot_session TEXT NOT NULL,
    submission_id INTEGER,
    created_at REAL NOT NULL,
    updated_at REAL NOT NULL
);

CREATE INDEX IF NOT EXISTS idx_bot_unit_runs_thread_created
    ON bot_unit_runs (thread_id, created_at ASC);
`;

// ── Live Durability Inspection & `SqliteStorage` Initialization ──

export type SynchronousMode = "FULL" | "NORMAL" | "OFF" | "EXTRA";

export interface OpenUnitDatabaseOptions {
	/** Database file path (e.g. `<unit_root>/db/deerflow.db` or `:memory:`). */
	readonly path: string;
	/** Table prefix for `pi-durable` schema tables. Defaults to `"pi_"`. Use `undefined` for unprefixed conformance tests. */
	readonly prefix?: string;
	/** SQLite synchronous level; defaults strictly to `"FULL"`. Configurable only for negative-control durability drills. */
	readonly synchronous?: SynchronousMode;
	/** Busy timeout in milliseconds; defaults to `5000`. */
	readonly busyTimeoutMs?: number;
	/** Initialize co-located `turns`/`memory_outbox` and `bot_unit_*` control tables on open. Defaults to `true`. */
	readonly initSidecarTables?: boolean;
}

export interface DurabilityLevelsReport {
	readonly application: string;
	readonly checkpointer: string;
	readonly store: string;
	readonly "sync-0": string;
}

function formatPragmaLevel(journalMode: string, synchronousVal: number): string {
	const syncMap: Record<number, string> = {
		0: "off",
		1: "normal",
		2: "full",
		3: "extra",
	};
	return `${journalMode.toLowerCase()}/${syncMap[synchronousVal] ?? String(synchronousVal)}`;
}

export function queryLivePragmaLevel(rawDb: DatabaseSync): {
	journalMode: string;
	synchronous: number;
	formatted: string;
} {
	const journalRow = rawDb.prepare("PRAGMA journal_mode").get() as { journal_mode?: string } | undefined;
	const syncRow = rawDb.prepare("PRAGMA synchronous").get() as { synchronous?: number } | undefined;
	const journalMode = String(journalRow?.journal_mode ?? "").toLowerCase();
	const synchronous = Number(syncRow?.synchronous ?? -1);
	return {
		journalMode,
		synchronous,
		formatted: formatPragmaLevel(journalMode, synchronous),
	};
}

export interface UnitSqliteBundle {
	readonly dbPath: string;
	readonly rawDb: DatabaseSync;
	readonly sqliteDb: NodeSqliteDatabase;
	readonly storage: SqliteStorage;
	readonly outbox: UnitOutboxStore;
	readonly items: UnitItemsStore;
	readonly control: UnitControlStore;
	/** Queries live `PRAGMA journal_mode` and `PRAGMA synchronous` on `rawDb` (never hardcoded). */
	inspectSqliteLevels(): DurabilityLevelsReport;
	/** Single `<journal>/<synchronous>` string queried live from `rawDb`. */
	durabilityMode(): string;
	/** Run an arbitrary synchronous SQLite callback serialized on `NodeSqliteDatabase`'s queue inside `BEGIN IMMEDIATE ... COMMIT`. */
	runImmediate<T>(fn: (db: DatabaseSync) => T): Promise<T>;
	close(): Promise<void>;
}

function ensureRunsColumns(rawDb: DatabaseSync): void {
	const cols = rawDb.prepare("PRAGMA table_info(bot_unit_runs)").all() as Array<{ name?: string }>;
	const names = new Set(cols.map((c) => String(c.name ?? "")));
	if (!names.has("user_text")) {
		rawDb.exec("ALTER TABLE bot_unit_runs ADD COLUMN user_text TEXT;");
	}
	if (!names.has("external_filtered")) {
		rawDb.exec("ALTER TABLE bot_unit_runs ADD COLUMN external_filtered INTEGER NOT NULL DEFAULT 0;");
	}
}

/**
 * Open a `wal/full` `node:sqlite` `DatabaseSync` and attach `pi-durable`'s `SqliteStorage`
 * plus co-located `memory_outbox`, `bot_unit_items`, and `bot_unit_runs` stores.
 */
export async function openUnitSqliteBundle(options: OpenUnitDatabaseOptions): Promise<UnitSqliteBundle> {
	const dbPath = options.path;
	const busyTimeoutMs = options.busyTimeoutMs ?? 5000;
	const targetSync = options.synchronous ?? "FULL";
	if (dbPath !== ":memory:") {
		mkdirSync(dirname(dbPath), { recursive: true });
	}
	const rawDb = new DatabaseSync(dbPath, { timeout: busyTimeoutMs });
	try {
		rawDb.exec(`PRAGMA busy_timeout = ${busyTimeoutMs};`);
		if (dbPath !== ":memory:") {
			const jRow = rawDb.prepare("PRAGMA journal_mode = WAL").get() as { journal_mode?: string } | undefined;
			const actualJournal = String(jRow?.journal_mode ?? "").toLowerCase();
			if (actualJournal !== "wal") {
				throw new Error(`Expected WAL journal_mode on ${dbPath}, got ${JSON.stringify(actualJournal)}`);
			}
		}
		rawDb.exec(`PRAGMA synchronous = ${targetSync};`);
		if (targetSync === "FULL") {
			const live = queryLivePragmaLevel(rawDb);
			if (live.synchronous !== 2) {
				throw new Error(`Expected FULL synchronous (2) on ${dbPath}, got ${live.synchronous}`);
			}
		}
		rawDb.exec("PRAGMA wal_autocheckpoint = 1000;");
		rawDb.exec("PRAGMA secure_delete = ON;");
		rawDb.exec("PRAGMA foreign_keys = ON;");

		if (options.initSidecarTables !== false) {
			rawDb.exec(OUTBOX_SCHEMA_SQL);
			rawDb.exec(UNIT_CONTROL_SCHEMA_SQL);
			ensureRunsColumns(rawDb);
			// NOTE: Matching `unit/items.py:listing()`, `bot_unit_items` is created lazily on first `apply()`, NOT on read!
		}

		const sqliteDb = new NodeSqliteDatabase(rawDb);
		const storage = await SqliteStorage.open(
			sqliteDb,
			options.prefix === undefined ? {} : { prefix: options.prefix },
		);

		const runImmediate = <T>(fn: (db: DatabaseSync) => T): Promise<T> =>
			sqliteDb.transaction(async () => fn(rawDb));

		const outbox = new UnitOutboxStore(rawDb, runImmediate);
		const items = new UnitItemsStore(rawDb, runImmediate);
		const control = new UnitControlStore(rawDb, runImmediate);

		let closed = false;
		return {
			dbPath,
			rawDb,
			sqliteDb,
			storage,
			outbox,
			items,
			control,
			inspectSqliteLevels(): DurabilityLevelsReport {
				const level = queryLivePragmaLevel(rawDb).formatted;
				return {
					application: level,
					checkpointer: level,
					store: level,
					"sync-0": level,
				};
			},
			durabilityMode(): string {
				return queryLivePragmaLevel(rawDb).formatted;
			},
			runImmediate,
			async close(): Promise<void> {
				if (closed) return;
				closed = true;
				await storage.close({ abortSignal: undefined, telemetry: undefined } as never);
			},
		};
	} catch (err) {
		try {
			rawDb.close();
		} catch {
			// Ignore close error on failed open.
		}
		throw err;
	}
}

/** Convenience factory returning a standalone `wal/full` `SqliteStorage` for `pi-durable` storage conformance tests. */
export async function openConformantSqliteStorage(dbPath: string, prefix = "pi_"): Promise<SqliteStorage> {
	const bundle = await openUnitSqliteBundle({
		path: dbPath,
		prefix,
		synchronous: "FULL",
		initSidecarTables: true,
	});
	return bundle.storage;
}

// ── Unit Items Store (Exact `unit/items.py` Contract) ──

export type ItemState = "planned" | "in_progress" | "waiting" | "needs_you" | "done" | "canceled";

export interface BotUnitItem {
	id: string;
	title: string;
	state: ItemState;
	prompt: string | null;
	revision: number;
	created_at: number;
	updated_at: number;
}

const ITEM_TRANSITIONS: Record<ItemState, ReadonlySet<ItemState>> = {
	planned: new Set<ItemState>(["in_progress", "waiting", "needs_you", "canceled"]),
	in_progress: new Set<ItemState>(["waiting", "needs_you", "done", "canceled"]),
	waiting: new Set<ItemState>(["in_progress", "needs_you", "canceled"]),
	needs_you: new Set<ItemState>(["in_progress", "waiting", "canceled"]),
	done: new Set<ItemState>(),
	canceled: new Set<ItemState>(),
};

const MAX_ITEM_TITLE = 200;
const MAX_ITEM_PROMPT = 500;
const MAX_OPEN_ITEMS = 100;
const MAX_PROMPT_ITEMS = 3;
const RECENT_CLOSED_ITEMS = 20;
const ITEM_ID_RE = /^[0-9a-f]{32}$/;
const ITEM_KEY_RE = /^[A-Za-z0-9._:/-]{1,128}$/;

export class ItemRefusedError extends Error {
	readonly status: number;

	constructor(status: number, detail: string) {
		super(detail);
		this.name = "ItemRefusedError";
		this.status = status;
	}
}

function validateItemText(value: unknown, name: string, limit: number): string {
	if (typeof value !== "string" || !value.trim() || value.length > limit || value.includes("\0")) {
		throw new ItemRefusedError(422, `${name} must be a text of 1 to ${limit} characters`);
	}
	if (!value.isWellFormed()) {
		throw new ItemRefusedError(422, `${name} is not valid Unicode`);
	}
	return value;
}

function toBotUnitItem(row: Record<string, unknown>): BotUnitItem {
	return {
		id: String(row.id),
		title: String(row.title),
		state: String(row.state) as ItemState,
		prompt: row.prompt === null || row.prompt === undefined ? null : String(row.prompt),
		revision: Number(row.revision),
		created_at: Number(row.created_at),
		updated_at: Number(row.updated_at),
	};
}

export class UnitItemsStore {
	private readonly rawDb: DatabaseSync;
	private readonly runImmediate: <T>(fn: (db: DatabaseSync) => T) => Promise<T>;

	constructor(rawDb: DatabaseSync, runImmediate: <T>(fn: (db: DatabaseSync) => T) => Promise<T>) {
		this.rawDb = rawDb;
		this.runImmediate = runImmediate;
	}

	private requireDurable(db: DatabaseSync): void {
		const live = queryLivePragmaLevel(db);
		if (live.journalMode !== "wal" || live.synchronous !== 2) {
			throw new ItemRefusedError(
				503,
				`Items need WAL and synchronous FULL; this connection reports ${live.journalMode} and ${live.synchronous}`,
			);
		}
	}

	/** Every open Item, oldest first, then up to 20 most recently closed Items. Reading creates no table. */
	listing(): BotUnitItem[] {
		const tableExists = this.rawDb
			.prepare("SELECT 1 FROM sqlite_master WHERE type='table' AND name='bot_unit_items'")
			.get();
		if (!tableExists) {
			return [];
		}
		const rows = this.rawDb
			.prepare(
				`SELECT id, title, state, prompt, revision, created_at, updated_at
				 FROM bot_unit_items
				 WHERE state NOT IN ('done', 'canceled')
				    OR id IN (
				        SELECT id FROM bot_unit_items
				        WHERE state IN ('done', 'canceled')
				        ORDER BY updated_at DESC, id
				        LIMIT ${RECENT_CLOSED_ITEMS}
				    )
				 ORDER BY state IN ('done', 'canceled'),
				          CASE WHEN state IN ('done', 'canceled') THEN -updated_at ELSE created_at END,
				          id`,
			)
			.all() as Record<string, unknown>[];
		return rows.map(toBotUnitItem);
	}

	async apply(request: Record<string, unknown>): Promise<BotUnitItem> {
		const key = request.key;
		if (typeof key !== "string" || !ITEM_KEY_RE.test(key)) {
			throw new ItemRefusedError(422, "key must have 1 to 128 letters, digits or . _ : / -");
		}
		const action = request.action;
		if (action !== "create" && action !== "move") {
			throw new ItemRefusedError(422, "action must be create or move");
		}
		const args: Record<string, unknown> = {};
		for (const [k, v] of Object.entries(request)) {
			if (k !== "key" && k !== "action") {
				args[k] = v;
			}
		}
		if (action === "create") {
			const keys = Object.keys(args);
			if (keys.length !== 1 || !Object.hasOwn(args, "title")) {
				throw new ItemRefusedError(422, "create takes title");
			}
		} else {
			const required = ["id", "revision", "state"];
			const allowed = new Set(["id", "revision", "state", "prompt"]);
			for (const reqKey of required) {
				if (!Object.hasOwn(args, reqKey)) {
					throw new ItemRefusedError(422, "move takes id, prompt, revision, state");
				}
			}
			for (const k of Object.keys(args)) {
				if (!allowed.has(k)) {
					throw new ItemRefusedError(422, "move takes id, prompt, revision, state");
				}
			}
		}

		const digest = createHash("sha256")
			.update(pythonDefaultSortedJson([action, args]), "utf8")
			.digest("hex");

		return this.runImmediate((db) => {
			this.requireDurable(db);
			for (const stmt of ITEMS_SCHEMA_SQL) {
				db.exec(stmt);
			}
			const recorded = db
				.prepare("SELECT digest, result FROM bot_unit_item_requests WHERE key = ?")
				.get(key) as { digest: string; result: string } | undefined;
			if (recorded) {
				if (recorded.digest !== digest) {
					throw new ItemRefusedError(409, "this key belongs to another request");
				}
				return JSON.parse(recorded.result) as BotUnitItem;
			}

			const now = Date.now() / 1000;
			let result: BotUnitItem;
			if (action === "create") {
				const title = validateItemText(args.title, "title", MAX_ITEM_TITLE);
				const openCountRow = db
					.prepare("SELECT count(*) AS cnt FROM bot_unit_items WHERE state NOT IN ('done', 'canceled')")
					.get() as { cnt: number };
				if (Number(openCountRow.cnt) >= MAX_OPEN_ITEMS) {
					throw new ItemRefusedError(409, `this Bot already has ${MAX_OPEN_ITEMS} open Items`);
				}
				const id = randomUUID().replace(/-/g, "");
				result = {
					id,
					title,
					state: "planned",
					prompt: null,
					revision: 1,
					created_at: now,
					updated_at: now,
				};
				db.prepare(
					`INSERT INTO bot_unit_items(id, title, state, prompt, revision, created_at, updated_at)
					 VALUES (?, ?, ?, ?, ?, ?, ?)`,
				).run(result.id, result.title, result.state, result.prompt, result.revision, result.created_at, result.updated_at);
			} else {
				const id = args.id;
				const revision = args.revision;
				const state = args.state;
				const promptArg = Object.hasOwn(args, "prompt") ? args.prompt : null;
				if (
					typeof id !== "string" ||
					!ITEM_ID_RE.test(id) ||
					typeof revision !== "number" ||
					!Number.isInteger(revision) ||
					typeof state !== "string" ||
					!Object.hasOwn(ITEM_TRANSITIONS, state)
				) {
					throw new ItemRefusedError(
						422,
						"a move needs the id of an Item, its current revision and one of the six states",
					);
				}
				const targetState = state as ItemState;
				let validatedPrompt: string | null = null;
				if (targetState === "needs_you") {
					validatedPrompt = validateItemText(promptArg, "prompt", MAX_ITEM_PROMPT);
				} else if (promptArg !== null && promptArg !== undefined) {
					throw new ItemRefusedError(422, "only needs_you takes a prompt");
				}
				const currentRow = db
					.prepare(
						"SELECT id, title, state, prompt, revision, created_at, updated_at FROM bot_unit_items WHERE id = ?",
					)
					.get(id) as Record<string, unknown> | undefined;
				if (!currentRow) {
					throw new ItemRefusedError(404, "unknown Item");
				}
				const current = toBotUnitItem(currentRow);
				if (current.revision !== revision) {
					throw new ItemRefusedError(409, `stale revision: the Item is at ${current.revision}`);
				}
				if (!ITEM_TRANSITIONS[current.state].has(targetState)) {
					throw new ItemRefusedError(409, `an Item cannot go from ${current.state} to ${targetState}`);
				}
				if (targetState === "needs_you") {
					const promptCountRow = db
						.prepare("SELECT count(*) AS cnt FROM bot_unit_items WHERE state = 'needs_you'")
						.get() as { cnt: number };
					if (Number(promptCountRow.cnt) >= MAX_PROMPT_ITEMS) {
						throw new ItemRefusedError(409, `${MAX_PROMPT_ITEMS} Items already wait for an answer`);
					}
				}
				const updated = db
					.prepare(
						`UPDATE bot_unit_items
						 SET state = ?, prompt = ?, revision = ?, updated_at = ?
						 WHERE id = ? AND revision = ? AND state = ?`,
					)
					.run(targetState, validatedPrompt, revision + 1, now, id, revision, current.state);
				if (Number(updated.changes) !== 1) {
					throw new ItemRefusedError(409, "the Item changed at the same time");
				}
				result = {
					...current,
					state: targetState,
					prompt: validatedPrompt,
					revision: revision + 1,
					updated_at: now,
				};
			}

			db.prepare("INSERT INTO bot_unit_item_requests(key, digest, result, created_at) VALUES (?, ?, ?, ?)").run(
				key,
				digest,
				JSON.stringify(result),
				now,
			);
			return result;
		});
	}
}

// ── Unit Outbox Store & Flusher (Exact `unit/ov_outbox.py` Contract) ──

export interface OutboxRow {
	outbox_id: number;
	unit_scope: string;
	session_id: string;
	peer_id: string;
	thread_id: string;
	turn_id: string;
	sequence_digest: string;
	message_count: number;
	payload: Array<Record<string, unknown>>;
	state: "pending" | "inflight" | "flushed" | "failed";
	attempts: number;
	last_error: string | null;
	remote_receipt_id: string | null;
}

export interface OutboxMetrics {
	outbox_committed: number;
	ov_flushed: number;
	pending: number;
	inflight: number;
	failed: number;
}

export interface CommitTurnAndOutboxParams {
	unitScope: string;
	sessionId: string;
	peerId: string;
	threadId: string;
	turnId: string;
	requestId: string;
	replyText: string;
	messages: Array<Record<string, unknown>>;
	/** Optional callback inside the same `BEGIN IMMEDIATE ... COMMIT` transaction (e.g. marking `bot_unit_runs` `success`). */
	alsoInTx?: (db: DatabaseSync) => void;
	/** Test/benchmark hook called inside `BEGIN IMMEDIATE` right before `COMMIT`. */
	beforeCommitHook?: () => void;
	failBeforeCommit?: boolean;
}

export class UnitOutboxStore {
	private readonly rawDb: DatabaseSync;
	private readonly runImmediate: <T>(fn: (db: DatabaseSync) => T) => Promise<T>;

	constructor(rawDb: DatabaseSync, runImmediate: <T>(fn: (db: DatabaseSync) => T) => Promise<T>) {
		this.rawDb = rawDb;
		this.runImmediate = runImmediate;
	}

	async commitTurnAndOutbox(params: CommitTurnAndOutboxParams): Promise<{ digest: string; inserted: boolean }> {
		if (!params.threadId || isExternalThread(params.threadId, params.peerId)) {
			throw new Error("External conversation threads cannot write to memory_outbox");
		}
		const sigs = params.messages.map((m) => messageSignature(m));
		const digest = sequenceDigest(sigs);
		const payloadJson = JSON.stringify(params.messages);
		const now = Date.now() / 1000;

		return this.runImmediate((db) => {
			db.prepare(
				`INSERT OR REPLACE INTO turns (turn_id, thread_id, request_id, reply_text, created_at)
				 VALUES (?, ?, ?, ?, ?)`,
			).run(params.turnId, params.threadId, params.requestId, params.replyText, now);

			const res = db
				.prepare(
					`INSERT OR IGNORE INTO memory_outbox (
						unit_scope, session_id, peer_id, thread_id, turn_id,
						sequence_digest, message_count, payload_json,
						state, attempts, created_at, updated_at
					) VALUES (?, ?, ?, ?, ?, ?, ?, ?, 'pending', 0, ?, ?)`,
				)
				.run(
					params.unitScope,
					params.sessionId,
					params.peerId,
					params.threadId,
					params.turnId,
					digest,
					params.messages.length,
					payloadJson,
					now,
					now,
				);
			params.alsoInTx?.(db);
			params.beforeCommitHook?.();
			if (params.failBeforeCommit) {
				throw new Error("Simulated crash before SQLite COMMIT");
			}
			return { digest, inserted: Number(res.changes) === 1 };
		});
	}

	pendingRows(limit = 50, includeInflight = true): OutboxRow[] {
		const states = includeInflight ? ["pending", "inflight", "failed"] : ["pending"];
		const placeholders = states.map(() => "?").join(",");
		const rows = this.rawDb
			.prepare(
				`SELECT * FROM memory_outbox
				 WHERE state IN (${placeholders})
				 ORDER BY outbox_id ASC
				 LIMIT ?`,
			)
			.all(...states, limit) as Record<string, unknown>[];
		return rows.map((row) => ({
			outbox_id: Number(row.outbox_id),
			unit_scope: String(row.unit_scope),
			session_id: String(row.session_id),
			peer_id: String(row.peer_id),
			thread_id: String(row.thread_id),
			turn_id: String(row.turn_id),
			sequence_digest: String(row.sequence_digest),
			message_count: Number(row.message_count),
			payload: JSON.parse(String(row.payload_json)) as Array<Record<string, unknown>>,
			state: String(row.state) as OutboxRow["state"],
			attempts: Number(row.attempts),
			last_error: row.last_error === null || row.last_error === undefined ? null : String(row.last_error),
			remote_receipt_id:
				row.remote_receipt_id === null || row.remote_receipt_id === undefined
					? null
					: String(row.remote_receipt_id),
		}));
	}

	async markInflight(outboxId: number): Promise<void> {
		const now = Date.now() / 1000;
		await this.runImmediate((db) => {
			db.prepare(
				`UPDATE memory_outbox
				 SET state = 'inflight', attempts = attempts + 1, updated_at = ?
				 WHERE outbox_id = ? AND state != 'flushed'`,
			).run(now, outboxId);
		});
	}

	async markFlushed(outboxId: number, receiptId: string): Promise<void> {
		const now = Date.now() / 1000;
		await this.runImmediate((db) => {
			db.prepare(
				`UPDATE memory_outbox
				 SET state = 'flushed', remote_receipt_id = ?, last_error = NULL,
				     updated_at = ?, flushed_at = ?
				 WHERE outbox_id = ?`,
			).run(receiptId, now, now, outboxId);
		});
	}

	async markFailed(outboxId: number, error: string): Promise<void> {
		const now = Date.now() / 1000;
		await this.runImmediate((db) => {
			db.prepare(
				`UPDATE memory_outbox
				 SET state = 'failed', last_error = ?, updated_at = ?
				 WHERE outbox_id = ? AND state != 'flushed'`,
			).run(error.slice(0, 500), now, outboxId);
		});
	}

	metrics(): OutboxMetrics {
		const rows = this.rawDb
			.prepare(
				`SELECT state,
				        COUNT(*) AS cnt,
				        SUM(CASE WHEN state = 'flushed' AND remote_receipt_id IS NOT NULL THEN 1 ELSE 0 END) AS verified_flushed
				 FROM memory_outbox
				 GROUP BY state`,
			)
			.all() as Array<{ state: string; cnt: number; verified_flushed: number | null }>;
		const counts: Record<string, number> = {};
		let verifiedFlushed = 0;
		for (const r of rows) {
			counts[String(r.state)] = Number(r.cnt);
			verifiedFlushed += Number(r.verified_flushed ?? 0);
		}
		const pending = counts.pending ?? 0;
		const inflight = counts.inflight ?? 0;
		const flushed = counts.flushed ?? 0;
		const failed = counts.failed ?? 0;
		return {
			outbox_committed: pending + inflight + flushed + failed,
			ov_flushed: verifiedFlushed,
			pending,
			inflight,
			failed,
		};
	}
}

export interface MemoryRecallResult {
	uri: string;
	content: string;
	category: string;
	score: number;
}

export class MemoryProxyClient {
	readonly endpointBatch: string;
	readonly endpointRecall: string;
	private readonly memoryKey: string;
	private readonly unitScope: string;

	constructor(options: { memoryUrl: string; memoryKey: string; unitScope: string }) {
		this.endpointBatch = batchEndpoint(options.memoryUrl);
		this.endpointRecall = recallEndpoint(options.memoryUrl);
		this.memoryKey = options.memoryKey;
		this.unitScope = options.unitScope;
	}

	private headers(): Record<string, string> {
		return {
			Authorization: `Bearer ${this.memoryKey}`,
			"Content-Type": "application/json",
		};
	}

	async recall(params: {
		query: string;
		threadId?: string;
		agentName?: string | null;
		topK?: number;
	}): Promise<MemoryRecallResult[]> {
		const res = await fetch(this.endpointRecall, {
			method: "POST",
			headers: this.headers(),
			body: JSON.stringify({
				unit_scope: this.unitScope,
				query: params.query,
				thread_id: params.threadId,
				agent_name: params.agentName ?? null,
				top_k: params.topK ?? 8,
			}),
			signal: AbortSignal.timeout(5000),
		});
		if (!res.ok) {
			throw new Error(`HTTP ${res.status}`);
		}
		const data = (await res.json()) as { results?: MemoryRecallResult[] };
		return Array.isArray(data.results) ? data.results : [];
	}

	async recallContext(params: {
		query: string;
		threadId: string;
		agentName?: string | null;
		maxTokens?: number;
		timeoutMs?: number;
		signal?: AbortSignal;
	}): Promise<string> {
		const timeoutSignal = AbortSignal.timeout(params.timeoutMs ?? 3000);
		const signal = params.signal ? AbortSignal.any([timeoutSignal, params.signal]) : timeoutSignal;
		try {
			const res = await fetch(this.endpointRecall, {
				method: "POST",
				headers: this.headers(),
				body: JSON.stringify({
					unit_scope: this.unitScope,
					query: params.query,
					thread_id: params.threadId,
					agent_name: params.agentName ?? null,
					max_tokens: params.maxTokens ?? 2000,
				}),
				signal,
			});
			if (!res.ok) {
				return "";
			}
			const payload = (await res.json()) as {
				rendered?: unknown;
				entries?: unknown;
			};
			if (!payload || typeof payload !== "object") {
				return "";
			}
			const rendered = typeof payload.rendered === "string" ? payload.rendered.trim() : "";
			if (rendered) {
				return rendered;
			}
			if (Array.isArray(payload.entries)) {
				return payload.entries
					.map((entry) =>
						entry && typeof entry === "object" && typeof (entry as Record<string, unknown>).text === "string"
							? String((entry as Record<string, unknown>).text).trim()
							: "",
					)
					.filter(Boolean)
					.join("\n");
			}
			return "";
		} catch {
			return "";
		}
	}

	async submitBatch(row: OutboxRow, timeoutMs = 5000): Promise<{ status: string; receipt_id: string }> {
		const res = await fetch(this.endpointBatch, {
			method: "POST",
			headers: this.headers(),
			body: JSON.stringify({
				unit_scope: row.unit_scope,
				session_id: row.session_id,
				peer_id: row.peer_id,
				thread_id: row.thread_id,
				sequence_digest: row.sequence_digest,
				messages: row.payload,
			}),
			signal: AbortSignal.timeout(timeoutMs),
		});
		if (!res.ok) {
			throw new Error(`HTTP ${res.status}`);
		}
		return (await res.json()) as { status: string; receipt_id: string };
	}
}

export async function waitForFileBarrier(
	waitingFile: string,
	releaseFiles: readonly string[],
	timeoutMs = 45_000,
	signal?: AbortSignal,
): Promise<void> {
	writeFileSync(waitingFile, "");
	const deadline = Date.now() + timeoutMs;
	while (!releaseFiles.some((f) => existsSync(f))) {
		signal?.throwIfAborted();
		if (Date.now() > deadline) {
			throw new Error(`Timed out waiting for release barrier (${waitingFile})`);
		}
		await new Promise((r) => setTimeout(r, 25));
	}
}

export class OutboxFlusher {
	private readonly store: UnitOutboxStore;
	private readonly client: MemoryProxyClient;
	private readonly unitRoot: string;
	private readonly pollIntervalMs: number;
	private timer: ReturnType<typeof setTimeout> | null = null;
	private stopped = false;
	private flushing: Promise<{ flushed: number; failed: number }> | null = null;
	private wakeResolver: (() => void) | null = null;

	constructor(options: {
		store: UnitOutboxStore;
		client: MemoryProxyClient;
		unitRoot: string;
		pollIntervalMs?: number;
	}) {
		this.store = options.store;
		this.client = options.client;
		this.unitRoot = options.unitRoot;
		this.pollIntervalMs = options.pollIntervalMs ?? 250;
	}

	start(): void {
		this.stopped = false;
		this.scheduleNext(10);
	}

	notify(): void {
		if (this.wakeResolver) {
			const wake = this.wakeResolver;
			this.wakeResolver = null;
			wake();
		} else if (!this.stopped) {
			this.scheduleNext(0);
		}
	}

	private scheduleNext(delayMs: number): void {
		if (this.stopped) return;
		if (this.timer !== null) {
			clearTimeout(this.timer);
		}
		this.timer = setTimeout(async () => {
			this.timer = null;
			if (this.stopped) return;
			try {
				await this.flushOnce();
			} catch {
				// Errors are recorded per row in memory_outbox.
			}
			if (!this.stopped) {
				await new Promise<void>((resolve) => {
					this.wakeResolver = resolve;
					this.timer = setTimeout(() => {
						this.wakeResolver = null;
						resolve();
					}, this.pollIntervalMs);
					this.timer.unref?.();
				});
				this.scheduleNext(0);
			}
		}, delayMs);
		this.timer.unref?.();
	}

	flushOnce(limit = 50): Promise<{ flushed: number; failed: number }> {
		if (this.flushing !== null) {
			return this.flushing;
		}
		const run = this.doFlushOnce(limit).finally(() => {
			this.flushing = null;
		});
		this.flushing = run;
		return run;
	}

	private async doFlushOnce(limit: number): Promise<{ flushed: number; failed: number }> {
		const rows = this.store.pendingRows(limit, true);
		let flushed = 0;
		let failed = 0;
		for (const row of rows) {
			if (isExternalThread(row.thread_id, row.peer_id)) {
				await this.store.markFailed(row.outbox_id, "external thread excluded");
				failed++;
				continue;
			}
			await this.store.markInflight(row.outbox_id);
			try {
				const data = await this.client.submitBatch(row);
				const ovGatePath = join(this.unitRoot, "ov-crash-gate");
				if (existsSync(ovGatePath)) {
					try {
						const gateMode = String(
							await import("node:fs/promises").then((fs) => fs.readFile(ovGatePath, "utf8")),
						).trim();
						if (gateMode === "after_http_before_mark") {
							try {
								unlinkSync(ovGatePath);
							} catch {
								// Best-effort single-shot gate consumption if caller didn't unlink.
							}
							await waitForFileBarrier(join(this.unitRoot, "ov-waiting"), [
								join(this.unitRoot, "ov-release"),
								join(this.unitRoot, "release"),
							]);
						}
					} catch {
						// Ignore if unlinked concurrently.
					}
				}
				await this.store.markFlushed(row.outbox_id, String(data.receipt_id));
				flushed++;
			} catch (err) {
				const msg = err instanceof Error ? err.message : String(err);
				await this.store.markFailed(row.outbox_id, msg);
				failed++;
			}
		}
		return { flushed, failed };
	}

	async drain(timeoutSeconds = 10.0): Promise<boolean> {
		const deadline = Date.now() + Math.max(0, timeoutSeconds * 1000);
		while (true) {
			await this.flushOnce();
			const m = this.store.metrics();
			if (m.pending === 0 && m.inflight === 0 && m.failed === 0) {
				return true;
			}
			const remaining = deadline - Date.now();
			if (remaining <= 0) {
				return false;
			}
			await new Promise((r) => setTimeout(r, Math.min(100, remaining)));
		}
	}

	async stop(drainTimeoutSeconds = 5.0): Promise<void> {
		this.stopped = true;
		if (this.timer !== null) {
			clearTimeout(this.timer);
			this.timer = null;
		}
		if (this.wakeResolver) {
			const wake = this.wakeResolver;
			this.wakeResolver = null;
			wake();
		}
		if (this.flushing !== null) {
			await this.flushing.catch(() => {});
		}
		if (drainTimeoutSeconds > 0) {
			await this.drain(drainTimeoutSeconds).catch(() => {});
		}
	}
}

// ── Unit Control Store (Single-Admin Auth, Thread Mapping & Run Ledger) ──

export interface StoredRunRecord {
	run_id: string;
	thread_id: string;
	idempotency_key: string;
	assistant_id: string;
	status: "pending" | "running" | "success" | "error" | "interrupted" | "timeout";
	stop_reason: string | null;
	error: string | null;
	reply_text: string | null;
	user_text: string | null;
	external_filtered: boolean;
	boot_session: string;
	submission_id: number | null;
	created_at: number;
	updated_at: number;
}

export interface StoredAdminUser {
	user_id: string;
	email: string;
}

function toStoredRun(row: Record<string, unknown>): StoredRunRecord {
	return {
		run_id: String(row.run_id),
		thread_id: String(row.thread_id),
		idempotency_key: String(row.idempotency_key),
		assistant_id: String(row.assistant_id),
		status: String(row.status) as StoredRunRecord["status"],
		stop_reason: row.stop_reason === null || row.stop_reason === undefined ? null : String(row.stop_reason),
		error: row.error === null || row.error === undefined ? null : String(row.error),
		reply_text: row.reply_text === null || row.reply_text === undefined ? null : String(row.reply_text),
		user_text: row.user_text === null || row.user_text === undefined ? null : String(row.user_text),
		external_filtered: Number(row.external_filtered ?? 0) !== 0,
		boot_session: String(row.boot_session),
		submission_id:
			row.submission_id === null || row.submission_id === undefined ? null : Number(row.submission_id),
		created_at: Number(row.created_at),
		updated_at: Number(row.updated_at),
	};
}

export class UnitControlStore {
	private readonly rawDb: DatabaseSync;
	private readonly runImmediate: <T>(fn: (db: DatabaseSync) => T) => Promise<T>;

	constructor(rawDb: DatabaseSync, runImmediate: <T>(fn: (db: DatabaseSync) => T) => Promise<T>) {
		this.rawDb = rawDb;
		this.runImmediate = runImmediate;
	}

	hasAdmin(): boolean {
		const row = this.rawDb.prepare("SELECT 1 FROM bot_unit_auth WHERE singleton = 1").get();
		return row !== undefined;
	}

	async initializeAdmin(email: string, password: string): Promise<StoredAdminUser | null> {
		const salt = randomBytes(16).toString("hex");
		const hash = scryptSync(password, salt, 32).toString("hex");
		const userId = "owner";
		const now = Date.now() / 1000;
		return this.runImmediate((db) => {
			const existing = db.prepare("SELECT 1 FROM bot_unit_auth WHERE singleton = 1").get();
			if (existing) {
				return null;
			}
			db.prepare(
				`INSERT INTO bot_unit_auth (singleton, user_id, email, password_salt, password_hash, created_at)
				 VALUES (1, ?, ?, ?, ?, ?)`,
			).run(userId, email, salt, hash, now);
			return { user_id: userId, email };
		});
	}

	authenticateAdmin(email: string, password: string): StoredAdminUser | null {
		const row = this.rawDb
			.prepare("SELECT user_id, email, password_salt, password_hash FROM bot_unit_auth WHERE singleton = 1")
			.get() as
			| { user_id: string; email: string; password_salt: string; password_hash: string }
			| undefined;
		if (!row || row.email !== email) {
			return null;
		}
		const computed = scryptSync(password, row.password_salt, 32);
		const expected = Buffer.from(row.password_hash, "hex");
		if (computed.length !== expected.length || !timingSafeEqual(computed, expected)) {
			return null;
		}
		return { user_id: row.user_id, email: row.email };
	}

	getAdmin(): StoredAdminUser | null {
		const row = this.rawDb
			.prepare("SELECT user_id, email FROM bot_unit_auth WHERE singleton = 1")
			.get() as { user_id: string; email: string } | undefined;
		return row ? { user_id: row.user_id, email: row.email } : null;
	}

	getThreadBinding(threadId: string): { conversationId: number; audience: "owner" | "external" } | undefined {
		const row = this.rawDb
			.prepare("SELECT conversation_id, audience FROM bot_unit_threads WHERE thread_id = ?")
			.get(threadId) as { conversation_id: number; audience: "owner" | "external" } | undefined;
		if (!row) return undefined;
		return { conversationId: Number(row.conversation_id), audience: row.audience };
	}

	async bindThread(threadId: string, conversationId: number, audience: "owner" | "external"): Promise<void> {
		const now = Date.now() / 1000;
		await this.runImmediate((db) => {
			db.prepare(
				`INSERT OR IGNORE INTO bot_unit_threads (thread_id, conversation_id, audience, created_at)
				 VALUES (?, ?, ?, ?)`,
			).run(threadId, conversationId, audience, now);
		});
	}

	/** Return all unfinished (`pending` / `running`) Runs in creation order for in-place startup recovery. */
	listActiveRuns(): StoredRunRecord[] {
		const rows = this.rawDb
			.prepare(
				`SELECT * FROM bot_unit_runs
				 WHERE status IN ('pending', 'running')
				 ORDER BY created_at ASC, rowid ASC`,
			)
			.all() as Record<string, unknown>[];
		return rows.map(toStoredRun);
	}

	/**
	 * Legacy whole-turn orphan abort helper (used only when `abortOrphansOnStartup: true` is explicitly configured).
	 */
	async recoverOrphanRuns(currentBootSession: string): Promise<StoredRunRecord[]> {
		const now = Date.now() / 1000;
		return this.runImmediate((db) => {
			const orphans = db
				.prepare(
					`SELECT * FROM bot_unit_runs
					 WHERE status IN ('pending', 'running') AND boot_session != ?`,
				)
				.all(currentBootSession) as Record<string, unknown>[];
			if (orphans.length > 0) {
				db.prepare(
					`UPDATE bot_unit_runs
					 SET status = 'error', stop_reason = 'orphan_recovered', updated_at = ?
					 WHERE status IN ('pending', 'running') AND boot_session != ?`,
				).run(now, currentBootSession);
			}
			return orphans.map((row) => ({
				...toStoredRun(row),
				status: "error",
				stop_reason: "orphan_recovered",
				updated_at: now,
			}));
		});
	}

	getRunByIdempotencyKey(key: string): StoredRunRecord | undefined {
		const row = this.rawDb
			.prepare("SELECT * FROM bot_unit_runs WHERE idempotency_key = ?")
			.get(key) as Record<string, unknown> | undefined;
		return row ? toStoredRun(row) : undefined;
	}

	getRun(threadId: string, runId: string): StoredRunRecord | undefined {
		const row = this.rawDb
			.prepare("SELECT * FROM bot_unit_runs WHERE thread_id = ? AND run_id = ?")
			.get(threadId, runId) as Record<string, unknown> | undefined;
		return row ? toStoredRun(row) : undefined;
	}

	listRunsByThread(threadId: string): StoredRunRecord[] {
		const rows = this.rawDb
			.prepare("SELECT * FROM bot_unit_runs WHERE thread_id = ? ORDER BY created_at DESC, rowid DESC LIMIT 100")
			.all(threadId) as Record<string, unknown>[];
		return rows.map(toStoredRun);
	}

	hasActiveRunOnThread(threadId: string, excludeKey?: string): boolean {
		const row = excludeKey
			? this.rawDb
					.prepare(
						`SELECT 1 FROM bot_unit_runs
						 WHERE thread_id = ? AND status IN ('pending', 'running') AND idempotency_key != ?
						 LIMIT 1`,
					)
					.get(threadId, excludeKey)
			: this.rawDb
					.prepare(
						`SELECT 1 FROM bot_unit_runs
						 WHERE thread_id = ? AND status IN ('pending', 'running')
						 LIMIT 1`,
					)
					.get(threadId);
		return row !== undefined;
	}

	async createRun(record: {
		runId: string;
		threadId: string;
		idempotencyKey: string;
		assistantId: string;
		userText: string;
		bootSession: string;
		submissionId?: number | null;
	}): Promise<{ run: StoredRunRecord; created: boolean }> {
		const now = Date.now() / 1000;
		return this.runImmediate((db) => {
			const existing = db
				.prepare("SELECT * FROM bot_unit_runs WHERE idempotency_key = ?")
				.get(record.idempotencyKey) as Record<string, unknown> | undefined;
			if (existing) {
				return { run: toStoredRun(existing), created: false };
			}
			const active = db
				.prepare(
					`SELECT 1 FROM bot_unit_runs
					 WHERE thread_id = ? AND status IN ('pending', 'running')
					 LIMIT 1`,
				)
				.get(record.threadId);
			if (active) {
				throw new ThreadBusyError(`Thread ${record.threadId} already has an active run`);
			}
			db.prepare(
				`INSERT INTO bot_unit_runs (
					run_id, thread_id, idempotency_key, assistant_id,
					status, stop_reason, error, reply_text, user_text, external_filtered,
					boot_session, submission_id, created_at, updated_at
				) VALUES (?, ?, ?, ?, 'running', NULL, NULL, NULL, ?, 0, ?, ?, ?, ?)`,
			).run(
				record.runId,
				record.threadId,
				record.idempotencyKey,
				record.assistantId,
				record.userText,
				record.bootSession,
				record.submissionId ?? null,
				now,
				now,
			);
			return {
				created: true,
				run: {
					run_id: record.runId,
					thread_id: record.threadId,
					idempotency_key: record.idempotencyKey,
					assistant_id: record.assistantId,
					status: "running",
					stop_reason: null,
					error: null,
					reply_text: null,
					user_text: record.userText,
					external_filtered: false,
					boot_session: record.bootSession,
					submission_id: record.submissionId ?? null,
					created_at: now,
					updated_at: now,
				},
			};
		});
	}

	async setRunSubmissionId(runId: string, submissionId: number): Promise<void> {
		const now = Date.now() / 1000;
		await this.runImmediate((db) => {
			db.prepare(
				`UPDATE bot_unit_runs
				 SET submission_id = ?, updated_at = ?
				 WHERE run_id = ?`,
			).run(submissionId, now, runId);
		});
	}

	async completeRunSuccess(runId: string, replyText: string, externalFiltered = false): Promise<void> {
		const now = Date.now() / 1000;
		await this.runImmediate((db) => {
			this.completeRunSuccessSync(db, runId, replyText, now, externalFiltered);
		});
	}

	completeRunSuccessSync(
		db: DatabaseSync,
		runId: string,
		replyText: string,
		now = Date.now() / 1000,
		externalFiltered = false,
	): void {
		db.prepare(
			`UPDATE bot_unit_runs
			 SET status = 'success', stop_reason = NULL, error = NULL,
			     reply_text = ?, external_filtered = ?, updated_at = ?
			 WHERE run_id = ?`,
		).run(replyText, externalFiltered ? 1 : 0, now, runId);
	}

	async completeRunError(runId: string, errorMessage: string, stopReason: string | null = null): Promise<void> {
		const now = Date.now() / 1000;
		await this.runImmediate((db) => {
			db.prepare(
				`UPDATE bot_unit_runs
				 SET status = 'error', stop_reason = ?, error = ?, updated_at = ?
				 WHERE run_id = ?`,
			).run(stopReason, errorMessage.slice(0, 500), now, runId);
		});
	}
}

export class ThreadBusyError extends Error {
	constructor(message: string) {
		super(message);
		this.name = "ThreadBusyError";
	}
}
