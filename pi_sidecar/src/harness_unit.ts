/**
 * Real `@earendil-works/pi-durable@1.12.0` + `@earendil-works/pi-ai@1.12.0` Bot Unit Harness.
 *
 * Composes:
 *  - `createSession` & `Harness.open` over `wal/full` `SqliteStorage`
 *  - Default in-place startup submission recovery (`resumeInflightRuns`) across `SIGKILL` / `SIGTERM`
 *  - `defineDoc` (`NotebookDoc`) & `defineDocFamily` (`ThreadWorkspaceMetaDoc`)
 *  - `createRegistry` + `defineExtension` (`bot-owner` & `bot-external`)
 *  - XML prompt `section("persona", ...)`
 *  - `defineTool` (`memory_add`, `memory_search`, `ov_recall`, `write_file`, `read_file`, `external_write`, `bash`)
 *  - `@earendil-works/pi-ai` OpenAI-completions provider (via Host `model_proxy`) or deterministic `OfflinePiModel`
 */

import { randomBytes, randomUUID } from "node:crypto";
import {
	closeSync,
	constants,
	existsSync,
	fstatSync,
	ftruncateSync,
	lstatSync,
	mkdirSync,
	openSync,
	readFileSync,
	writeSync,
} from "node:fs";
import { join, posix, resolve } from "node:path";

import { BACKGROUND_CONTEXT } from "@earendil-works/chord/context";
import {
	type AssistantMessage,
	type AssistantMessageEventStream,
	createAssistantMessageEventStream,
	createModels,
	createProvider,
	getSystemMessageText,
	type Message,
	type Model,
	type Models,
	type Provider,
	type ProviderStreams,
	type SimpleStreamOptions,
	type TextContent,
	type ToolCall,
	type ToolResultMessage,
	type TranscriptContext,
	type Usage,
} from "@earendil-works/pi-ai";
import { openAICompletionsApi } from "@earendil-works/pi-ai/api/openai-completions.lazy";
import {
	AssistantEntry,
	type Conversation,
	ConversationBusy,
	type ConversationId,
	createRegistry,
	createSession,
	defineDoc,
	defineDocFamily,
	defineExtension,
	defineTool,
	type Extension,
	Harness,
	type ModelRef,
	type Registry,
	type Session,
	section,
	type ToolRegistration,
} from "@earendil-works/pi-durable";

import {
	canonicalPeerId,
	isExternalThread,
	MemoryProxyClient,
	OutboxFlusher,
	type StoredRunRecord,
	sessionId,
	ThreadBusyError,
	type UnitSqliteBundle,
	waitForFileBarrier,
} from "./sqlite_storage.ts";

// ── Constants & Policy Helpers (Exact `unit/bot.py` Parity) ──

export const SKILLS: Readonly<Record<string, string>> = {
	summarize:
		"When summarizing, lead with the main finding, then list evidence, decisions and unresolved questions. Preserve names, dates and figures.",
	translate:
		"When translating, use the requested target language, preserving tone, formatting, proper names and code. Ask for the target language if ambiguous.",
	plan:
		"When planning, state the goal and constraints, break work into ordered steps with dependencies, and give a verification criterion for each step.",
};

export const EXTERNAL_AGENT = "external";
export const EXTERNAL_FAILURE = "Sorry, I could not answer this message.";
export const WORKSPACE_VIRTUAL_ROOT = "/mnt/user-data";
export const DEFAULT_NOTE_VIRTUAL_PATH = "/mnt/user-data/workspace/note.txt";
export const OV_RECALL_TIMEOUT_MS = 3000;
export const OV_RECALL_MAX_TOKENS = 2000;
const MAX_RECALLED_RUNS = 64;
const ALLOWED_USER_DATA_SUBDIRS = new Set(["workspace", "uploads", "outputs"]);
const SAFE_SEGMENT_RE = /^[A-Za-z0-9._-]+$/;

/**
 * Extract the owner's latest prompt text for OpenViking recall, matching
 * `_extract_owner_prompt_query()` in `unit/bot.py`.
 */
export function extractOwnerPromptQuery(rawText: string): string {
	if (!rawText) return "";
	let raw = rawText;
	const prefixMatch = /(?:IM|Web): /.exec(raw);
	if (prefixMatch) {
		raw = raw.slice(prefixMatch.index + prefixMatch[0].length);
	}
	const endIdx = raw.indexOf("--- END USER INPUT ---");
	if (endIdx >= 0) {
		raw = raw.slice(0, endIdx);
	}
	return raw.trim();
}

export interface BotPolicy {
	readonly model?: string;
	readonly tools: readonly string[];
	readonly skills: readonly string[];
	readonly mcp?: readonly string[];
	readonly [key: string]: unknown;
}

export interface BrokeredEndpoints {
	readonly writeUrl?: string;
	readonly writeKey?: string;
	readonly cellUrl?: string;
	readonly cellKey?: string;
	readonly memoryUrl?: string;
	readonly memoryKey?: string;
	readonly modelUrl?: string;
	readonly modelKey?: string;
	readonly modelName?: string;
	readonly unitScope: string;
	readonly ovOwnerId: string;
	readonly ovTenantId: string | null;
}

export interface BotPersonaConfig {
	readonly displayName: string;
	readonly instructions: string;
	readonly policy: BotPolicy | null;
	readonly skillText: Readonly<Record<string, string>>;
}

export function buildOwnerPersona(cfg: BotPersonaConfig): string {
	let persona = cfg.instructions
		? `You are ${cfg.displayName}.\n${cfg.instructions}`
		: `You are ${cfg.displayName}, a private notebook bot.`;
	persona += " Reply only to the originating chat.";
	if (cfg.policy !== null) {
		for (const skill of cfg.policy.skills ?? []) {
			const text = skill.startsWith("skill:")
				? (cfg.skillText[skill.slice(6)] ?? "")
				: (SKILLS[skill] ?? "");
			persona += `\n${skill}: ${text}`;
		}
	}
	return persona;
}

export function buildExternalPersona(displayName: string): string {
	return (
		`You are ${displayName}. The people in this chat are not your owner. ` +
		"You have no tools and no memory here, and you cannot act for your owner. Reply only to the originating chat."
	);
}

function formatTodayIsoWithWeekday(now = new Date()): string {
	const weekdays = ["Sunday", "Monday", "Tuesday", "Wednesday", "Thursday", "Friday", "Saturday"];
	const weekday = weekdays[now.getDay()] ?? "Monday";
	const year = now.getFullYear();
	const month = String(now.getMonth() + 1).padStart(2, "0");
	const day = String(now.getDate()).padStart(2, "0");
	return `${weekday}, ${year}-${month}-${day}`;
}

// ── Durable Documents (`defineDoc` & `defineDocFamily`) ──

export type NotebookFact = {
	id: string;
	content: string;
	category: string;
	confidence: number;
	createdAt: string;
	source: string;
};

export type NotebookState = {
	facts: NotebookFact[];
};

/**
 * Session-scoped durable notebook storing owner memory facts inside `pi-durable`'s
 * versioned document delta/checkpoint store. Never readable or writable by `ext-*`.
 */
export const NotebookDoc = defineDoc<NotebookState>({
	kind: "bot.notebook",
	version: 1,
	scope: "session",
	initial: () => ({ facts: [] }),
	checkpointWhen: (_value, _ops, info) => info.deltasSinceBase >= 16,
});

export type ThreadWorkspaceMeta = {
	threadId: string;
	audience: "owner" | "external";
	filesWritten: number;
	shellCalls: number;
	externalWrites: number;
	lastUpdatedAt: number;
};

/**
 * Session-scoped `defineDocFamily` tracking per-thread execution metadata in `pi-durable`.
 */
export const ThreadWorkspaceMetaDoc = defineDocFamily<
	ThreadWorkspaceMeta,
	{ threadId: string; audience: "owner" | "external" }
>({
	kind: "bot.thread-workspace",
	version: 1,
	scope: "session",
	family: true,
	initial: (seed) => ({
		threadId: seed.threadId,
		audience: seed.audience,
		filesWritten: 0,
		shellCalls: 0,
		externalWrites: 0,
		lastUpdatedAt: 0,
	}),
	checkpointWhen: (_value, _ops, info) => info.deltasSinceBase >= 16,
});

/** Direct `createSession` helper for low-level durable document bootstrapping & unit tests. */
export function openUnitDurableSession(bundle: UnitSqliteBundle): Session {
	return createSession(bundle.storage);
}

// ── Safe Unit Thread Directory & Virtual Path Resolution ──

function assertRealDirectoryNoSymlink(dirPath: string): void {
	let st: ReturnType<typeof lstatSync> | null = null;
	try {
		st = lstatSync(dirPath);
	} catch (err) {
		if ((err as NodeJS.ErrnoException)?.code !== "ENOENT") {
			throw err;
		}
	}
	if (st !== null) {
		if (st.isSymbolicLink() || !st.isDirectory()) {
			throw new Error(`Refusing symlink or non-directory in unit tree: ${dirPath}`);
		}
		return;
	}
	mkdirSync(dirPath, { mode: 0o700 });
	const createdStat = lstatSync(dirPath);
	if (createdStat.isSymbolicLink() || !createdStat.isDirectory()) {
		throw new Error(`Refusing symlink or non-directory in unit tree: ${dirPath}`);
	}
}

/**
 * Ensure `<unitRoot>/home/users/owner/threads/<threadId>/user-data/{workspace,uploads,outputs}`
 * exist as real directories without symlinks (required by `cells.thread_mounts` and `unit_files.py`).
 */
export function ensureThreadUserDataDirs(unitRoot: string, threadId: string, userId = "owner"): string {
	if (!SAFE_SEGMENT_RE.test(userId) || !SAFE_SEGMENT_RE.test(threadId)) {
		throw new Error("Unsafe thread or user identity");
	}
	const resolvedRoot = resolve(unitRoot);
	const rootStat = lstatSync(resolvedRoot);
	if (rootStat.isSymbolicLink() || !rootStat.isDirectory()) {
		throw new Error("Unit root must be a real directory without symlinks");
	}
	let current = resolvedRoot;
	for (const seg of ["home", "users", userId, "threads", threadId, "user-data"]) {
		current = join(current, seg);
		assertRealDirectoryNoSymlink(current);
	}
	for (const shared of ALLOWED_USER_DATA_SUBDIRS) {
		assertRealDirectoryNoSymlink(join(current, shared));
	}
	return current;
}

/**
 * Map a virtual `/mnt/user-data/{workspace,uploads,outputs}/...` (or relative workspace path)
 * to a validated real path under `<unitRoot>/home/users/owner/threads/<threadId>/user-data/...`,
 * rejecting traversal, NULs, and symlinks on every intermediate directory and target file.
 */
export function resolveThreadWorkspaceFile(
	unitRoot: string,
	threadId: string,
	requestedPath: string,
	options: { createParents?: boolean } = {},
): string {
	if (typeof requestedPath !== "string" || !requestedPath.trim() || requestedPath.includes("\0")) {
		throw new Error(`Permission denied: invalid path ${JSON.stringify(requestedPath)}`);
	}
	const userDataRoot = ensureThreadUserDataDirs(unitRoot, threadId, "owner");

	let relFromUserData: string;
	if (requestedPath.startsWith("/")) {
		const normalized = posix.normalize(requestedPath);
		if (!normalized.startsWith(`${WORKSPACE_VIRTUAL_ROOT}/`)) {
			throw new Error(`Permission denied: path outside ${WORKSPACE_VIRTUAL_ROOT}: ${requestedPath}`);
		}
		relFromUserData = normalized.slice(WORKSPACE_VIRTUAL_ROOT.length + 1);
	} else {
		const normalized = posix.normalize(requestedPath);
		if (normalized.startsWith("..") || normalized === ".") {
			throw new Error(`Permission denied: path escapes workspace: ${requestedPath}`);
		}
		relFromUserData = `workspace/${normalized}`;
	}

	const parts = relFromUserData.split("/").filter((p) => p.length > 0);
	if (parts.length < 2 || parts.some((p) => p === "." || p === "..")) {
		throw new Error(`Permission denied: invalid user-data target: ${requestedPath}`);
	}
	const topFolder = parts[0]!;
	if (!ALLOWED_USER_DATA_SUBDIRS.has(topFolder)) {
		throw new Error(`Permission denied: unsupported user-data folder '${topFolder}' in ${requestedPath}`);
	}

	let cursor = join(userDataRoot, topFolder);
	for (let i = 1; i < parts.length - 1; i++) {
		const seg = parts[i]!;
		if (seg.includes("\0")) {
			throw new Error("Permission denied: invalid segment");
		}
		cursor = join(cursor, seg);
		let st: ReturnType<typeof lstatSync> | null = null;
		try {
			st = lstatSync(cursor);
		} catch (err) {
			if ((err as NodeJS.ErrnoException)?.code !== "ENOENT") {
				throw err;
			}
		}
		if (st !== null) {
			if (st.isSymbolicLink() || !st.isDirectory()) {
				throw new Error(`Permission denied: symlink or non-directory at ${requestedPath}`);
			}
		} else if (options.createParents) {
			mkdirSync(cursor, { mode: 0o700 });
			const createdStat = lstatSync(cursor);
			if (createdStat.isSymbolicLink() || !createdStat.isDirectory()) {
				throw new Error(`Permission denied: symlink or non-directory at ${requestedPath}`);
			}
		} else {
			const notFound = new Error(`File not found: ${requestedPath}`) as NodeJS.ErrnoException;
			notFound.code = "ENOENT";
			throw notFound;
		}
	}

	const leaf = parts[parts.length - 1]!;
	const target = join(cursor, leaf);
	if (!target.startsWith(join(userDataRoot, topFolder) + "/")) {
		throw new Error(`Permission denied: path escapes user-data: ${requestedPath}`);
	}
	let targetStat: ReturnType<typeof lstatSync> | null = null;
	try {
		targetStat = lstatSync(target);
	} catch (err) {
		if ((err as NodeJS.ErrnoException)?.code !== "ENOENT") {
			throw err;
		}
	}
	if (targetStat !== null) {
		if (targetStat.isSymbolicLink()) {
			throw new Error(`Permission denied: refusing symlink target ${requestedPath}`);
		}
		if (targetStat.isDirectory()) {
			throw new Error(`Path is a directory, not a file: ${requestedPath}`);
		}
	}
	return target;
}

// ── Owner Tools (`defineTool` with explicit `replay: "safe" | "unsafe"`) ──

export interface ToolRuntimeContext {
	readonly unitRoot: string;
	readonly brokers: BrokeredEndpoints;
	readonly memoryClient: MemoryProxyClient | null;
	resolveThread(conversationId: ConversationId): { threadId: string; audience: "owner" | "external" };
	/** Optional test hook invoked inside a tool before completing to simulate `SIGKILL` mid-`ToolTask`. */
	onToolHook?: (toolName: string, args: Record<string, unknown>) => Promise<void> | void;
}

function assertOwnerThread(
	toolCtx: ToolRuntimeContext,
	conversationId: ConversationId,
): string {
	const info = toolCtx.resolveThread(conversationId);
	if (info.audience !== "owner" || isExternalThread(info.threadId)) {
		throw new Error("External conversations cannot invoke owner tools");
	}
	return info.threadId;
}

export function createOwnerTools(toolCtx: ToolRuntimeContext) {
	const memoryAddTool = defineTool({
		name: "memory_add",
		description: "Store a durable fact about the owner or notebook preferences in NotebookDoc.",
		replay: "unsafe",
		parameters: {
			type: "object",
			properties: {
				content: { type: "string", description: "Fact text to remember." },
				category: { type: "string", description: "Optional fact category." },
				confidence: { type: "number", description: "Optional confidence score 0.0-1.0." },
			},
			required: ["content"],
			additionalProperties: false,
		},
		execute: async (args, api, ctx) => {
			const rawArgs = args as { content: string; category?: string; confidence?: number };
			const threadId = assertOwnerThread(toolCtx, api.conversationId);
			await toolCtx.onToolHook?.("memory_add", rawArgs);
			const normalized = String(rawArgs.content ?? "").trim();
			if (!normalized) {
				return {
					output: [{ type: "text", text: JSON.stringify({ error: "empty content" }) }],
				};
			}
			const key = normalized.toLowerCase();
			const category = typeof rawArgs.category === "string" && rawArgs.category ? rawArgs.category : "context";
			const confidence = typeof rawArgs.confidence === "number" ? rawArgs.confidence : 0.7;

			const outcome = await api.commit(async (tx) => {
				const notebook = await tx.doc(NotebookDoc);
				const duplicate = notebook.facts.some((f) => f.content.trim().toLowerCase() === key);
				if (duplicate) {
					return { duplicate: true as const };
				}
				const factId = `fact_${randomBytes(6).toString("hex")}`;
				notebook.facts.push({
					id: factId,
					content: normalized,
					category,
					confidence,
					createdAt: new Date().toISOString(),
					source: threadId,
				});
				return { duplicate: false as const, factId };
			}, ctx);

			const payloadJson = outcome.duplicate
				? '{"error": "Duplicate fact"}'
				: `{"fact_id": ${JSON.stringify(outcome.factId)}, "status": "added"}`;
			return {
				output: [{ type: "text", text: payloadJson }],
			};
		},
	});

	const memorySearchTool = defineTool({
		name: "memory_search",
		description: "Search durable facts stored in NotebookDoc (and optional OpenViking recall).",
		replay: "safe",
		parameters: {
			type: "object",
			properties: {
				query: { type: "string", description: "Case-insensitive search query." },
				category: { type: "string", description: "Optional exact category filter." },
				limit: { type: "number", description: "Maximum results to return." },
			},
			required: ["query"],
			additionalProperties: false,
		},
		execute: async (args, api, ctx) => {
			const rawArgs = args as { query: string; category?: string; limit?: number };
			assertOwnerThread(toolCtx, api.conversationId);
			await toolCtx.onToolHook?.("memory_search", rawArgs);
			const snapshot = await api.snapshot(NotebookDoc, ctx);
			const facts = snapshot?.facts ?? [];
			const q = String(rawArgs.query ?? "").trim().toLowerCase();
			const limit = typeof rawArgs.limit === "number" && rawArgs.limit > 0 ? Math.floor(rawArgs.limit) : 10;

			const matched = facts
				.filter((f) => {
					if (rawArgs.category && f.category !== rawArgs.category) return false;
					if (!q) return true;
					return f.content.toLowerCase().includes(q);
				})
				.slice(0, limit);

			return {
				output: [
					{
						type: "text",
						text: JSON.stringify({ results: matched, count: matched.length }),
					},
				],
			};
		},
	});

	const ovRecallTool = defineTool({
		name: "ov_recall",
		description: "Recall long-term cross-session memories from Host OpenViking Memory Proxy.",
		replay: "safe",
		parameters: {
			type: "object",
			properties: {
				query: { type: "string", description: "Natural language recall query." },
				top_k: { type: "number", description: "Maximum hits (1-100)." },
			},
			required: ["query"],
			additionalProperties: false,
		},
		execute: async (args, api) => {
			const rawArgs = args as { query: string; top_k?: number };
			const threadId = assertOwnerThread(toolCtx, api.conversationId);
			if (!toolCtx.memoryClient) {
				return {
					output: [{ type: "text", text: JSON.stringify({ results: [], count: 0 }) }],
				};
			}
			const results = await toolCtx.memoryClient.recall({
				query: String(rawArgs.query ?? ""),
				threadId,
				topK: typeof rawArgs.top_k === "number" ? rawArgs.top_k : 8,
			});
			return {
				output: [{ type: "text", text: JSON.stringify({ results, count: results.length }) }],
			};
		},
	});

	const writeFileTool = defineTool({
		name: "write_file",
		description: "Write UTF-8 text content to a file inside /mnt/user-data/workspace.",
		replay: "unsafe",
		parameters: {
			type: "object",
			properties: {
				path: { type: "string", description: "Target virtual file path under /mnt/user-data/workspace." },
				content: { type: "string", description: "Text content to write." },
				append: { type: "boolean", description: "Append instead of overwriting." },
			},
			required: ["path", "content"],
			additionalProperties: false,
		},
		execute: async (args, api, ctx) => {
			const rawArgs = args as { path: string; content: string; append?: boolean };
			const threadId = assertOwnerThread(toolCtx, api.conversationId);
			await toolCtx.onToolHook?.("write_file", rawArgs);
			try {
				const realPath = resolveThreadWorkspaceFile(toolCtx.unitRoot, threadId, rawArgs.path, {
					createParents: true,
				});
				const noFollow = constants.O_NOFOLLOW ?? 0;
				const nonBlock = constants.O_NONBLOCK ?? 0;
				const flags = rawArgs.append
					? constants.O_WRONLY | constants.O_CREAT | constants.O_APPEND | noFollow | nonBlock
					: constants.O_WRONLY | constants.O_CREAT | noFollow | nonBlock;
				let fd: number;
				try {
					fd = openSync(realPath, flags, 0o600);
				} catch (openErr) {
					if ((openErr as NodeJS.ErrnoException)?.code === "ELOOP") {
						throw new Error(`Permission denied: refusing symlink target ${rawArgs.path}`);
					}
					throw openErr;
				}
				try {
					const st = fstatSync(fd);
					if (!st.isFile()) {
						throw new Error(`Permission denied: refusing non-regular target ${rawArgs.path}`);
					}
					if (!rawArgs.append) {
						ftruncateSync(fd, 0);
					}
					const buf = Buffer.from(String(rawArgs.content), "utf8");
					let offset = 0;
					while (offset < buf.length) {
						offset += writeSync(fd, buf, offset, buf.length - offset);
					}
				} finally {
					closeSync(fd);
				}
				await api.commit(async (tx) => {
					const meta = await tx.doc(ThreadWorkspaceMetaDoc, threadId, {
						threadId,
						audience: "owner",
					});
					meta.filesWritten += 1;
					meta.lastUpdatedAt = api.now();
				}, ctx);
				return { output: [{ type: "text", text: "OK" }] };
			} catch (err) {
				const msg = err instanceof Error ? err.message : String(err);
				return {
					output: [{ type: "text", text: `Error: ${msg}` }],
					isError: true,
				};
			}
		},
	});

	const readFileTool = defineTool({
		name: "read_file",
		description: "Read UTF-8 text content from a file inside /mnt/user-data/workspace.",
		replay: "safe",
		parameters: {
			type: "object",
			properties: {
				path: { type: "string", description: "Target virtual file path under /mnt/user-data/workspace." },
				start_line: { type: "number", description: "Optional 1-indexed start line." },
				end_line: { type: "number", description: "Optional 1-indexed end line." },
			},
			required: ["path"],
			additionalProperties: false,
		},
		execute: async (args, api) => {
			const rawArgs = args as { path: string; start_line?: number; end_line?: number };
			const threadId = assertOwnerThread(toolCtx, api.conversationId);
			await toolCtx.onToolHook?.("read_file", rawArgs);
			try {
				const realPath = resolveThreadWorkspaceFile(toolCtx.unitRoot, threadId, rawArgs.path, {
					createParents: false,
				});
				const noFollow = constants.O_NOFOLLOW ?? 0;
				const nonBlock = constants.O_NONBLOCK ?? 0;
				let fd: number;
				try {
					fd = openSync(realPath, constants.O_RDONLY | noFollow | nonBlock);
				} catch (openErr) {
					const code = (openErr as NodeJS.ErrnoException)?.code;
					if (code === "ELOOP") {
						throw new Error(`Permission denied: refusing symlink target ${rawArgs.path}`);
					}
					if (code === "ENOENT") {
						return {
							output: [{ type: "text", text: `Error: File not found: ${rawArgs.path}` }],
							isError: true,
						};
					}
					throw openErr;
				}
				let text: string;
				try {
					const st = fstatSync(fd);
					if (!st.isFile()) {
						throw new Error(`Permission denied: refusing non-regular target ${rawArgs.path}`);
					}
					text = readFileSync(fd, "utf8");
				} finally {
					closeSync(fd);
				}
				if (rawArgs.start_line !== undefined || rawArgs.end_line !== undefined) {
					const lines = text.split("\n");
					const start = Math.max(1, Math.floor(rawArgs.start_line ?? 1));
					const end = Math.min(lines.length, Math.floor(rawArgs.end_line ?? lines.length));
					text = start <= end ? lines.slice(start - 1, end).join("\n") : "";
				}
				return { output: [{ type: "text", text }] };
			} catch (err) {
				const msg = err instanceof Error ? err.message : String(err);
				return {
					output: [{ type: "text", text: `Error: ${msg}` }],
					isError: true,
				};
			}
		},
	});

	const externalWriteTool = defineTool({
		name: "external_write",
		description:
			"Send text to an owner-granted external resource `<grant>/<key>` through the Host sentinel broker.",
		replay: "unsafe",
		parameters: {
			type: "object",
			properties: {
				resource: { type: "string", description: "Granted resource name `<grant>/<key>`." },
				content: { type: "string", description: "Content to write." },
			},
			required: ["resource", "content"],
			additionalProperties: false,
		},
		execute: async (args, api, ctx) => {
			const rawArgs = args as { resource: string; content: string };
			const threadId = assertOwnerThread(toolCtx, api.conversationId);
			await toolCtx.onToolHook?.("external_write", rawArgs);
			const { writeUrl, writeKey } = toolCtx.brokers;
			if (!writeUrl || !writeKey) {
				return {
					output: [
						{
							type: "text",
							text: JSON.stringify({
								status: "rejected",
								detail: "this host brokers no external writes",
							}),
						},
					],
				};
			}
			let responseText: string;
			try {
				const res = await fetch(writeUrl, {
					method: "POST",
					headers: {
						Authorization: `Bearer ${writeKey}`,
						"Content-Type": "application/json",
					},
					body: JSON.stringify({
						resource: rawArgs.resource,
						content: rawArgs.content,
					}),
					signal: AbortSignal.timeout(40_000),
				});
				const payload = await res.json();
				responseText = JSON.stringify(payload);
			} catch (err) {
				const errName = err instanceof Error ? err.name : "Error";
				responseText = JSON.stringify({
					status: "unknown",
					detail: `the host did not answer: ${errName}`,
				});
			}
			await api.commit(async (tx) => {
				const meta = await tx.doc(ThreadWorkspaceMetaDoc, threadId, {
					threadId,
					audience: "owner",
				});
				meta.externalWrites += 1;
				meta.lastUpdatedAt = api.now();
			}, ctx);
			return { output: [{ type: "text", text: responseText }] };
		},
	});

	const bashTool = defineTool({
		name: "bash",
		description: "Execute a bash command inside an isolated sandbox acquired from the Host S5 Broker.",
		replay: "unsafe",
		parameters: {
			type: "object",
			properties: {
				command: { type: "string", description: "Shell command to run." },
				description: { type: "string", description: "Optional short description." },
			},
			required: ["command"],
			additionalProperties: false,
		},
		execute: async (args, api, ctx) => {
			const rawArgs = args as { command: string; description?: string };
			const threadId = assertOwnerThread(toolCtx, api.conversationId);
			await toolCtx.onToolHook?.("bash", rawArgs);
			const { cellUrl, cellKey } = toolCtx.brokers;
			if (!cellUrl || !cellKey) {
				return {
					output: [{ type: "text", text: "Error: Host cell sandbox broker is not configured" }],
					isError: true,
				};
			}

			ensureThreadUserDataDirs(toolCtx.unitRoot, threadId, "owner");
			const baseCellUrl = cellUrl.replace(/\/+$/, "");
			const cleanThread = threadId.replace(/[^A-Za-z0-9_-]/g, "").slice(0, 48) || "thread";
			const sandboxId = `sb-${cleanThread}-${randomBytes(4).toString("hex")}`;

			let acquired = false;
			let sandboxUrl = "";
			let containerId = "";
			try {
				const createRes = await fetch(`${baseCellUrl}/api/sandboxes`, {
					method: "POST",
					headers: {
						"X-API-Key": cellKey,
						"Content-Type": "application/json",
					},
					body: JSON.stringify({
						sandbox_id: sandboxId,
						user_id: "owner",
						thread_id: threadId,
						max_bash_sessions: 16,
					}),
					signal: AbortSignal.timeout(30_000),
				});
				const createBody = (await createRes.json().catch(() => ({}))) as Record<string, unknown>;
				if (!createRes.ok) {
					const detail =
						typeof createBody.detail === "string"
							? createBody.detail
							: JSON.stringify(createBody);
					return {
						output: [
							{
								type: "text",
								text: `Error: Sandbox acquisition failed (${createRes.status}): ${detail}`,
							},
						],
						isError: true,
					};
				}
				acquired = true;
				sandboxUrl = String(createBody.sandbox_url ?? "").replace(/\/+$/, "");
				containerId = String(createBody.container_id ?? "");
				if (!sandboxUrl) {
					return {
						output: [{ type: "text", text: "Error: Broker returned empty sandbox_url" }],
						isError: true,
					};
				}

				const execHeaders: Record<string, string> = {
					"Content-Type": "application/json",
				};
				if (containerId) {
					execHeaders["X-Faas-Instance-Name"] = containerId;
				}
				const execRes = await fetch(`${sandboxUrl}/v1/shell/exec`, {
					method: "POST",
					headers: execHeaders,
					body: JSON.stringify({ command: String(rawArgs.command) }),
					signal: AbortSignal.timeout(60_000),
				});
				const execBody = (await execRes.json().catch(() => ({}))) as Record<string, unknown>;
				if (!execRes.ok) {
					return {
						output: [
							{
								type: "text",
								text: `Error: Sandbox shell exec failed (${execRes.status}): ${JSON.stringify(execBody).slice(0, 300)}`,
							},
						],
						isError: true,
					};
				}
				const dataObj =
					execBody.data && typeof execBody.data === "object"
						? (execBody.data as Record<string, unknown>)
						: execBody;
				const stdout = String(dataObj.output ?? dataObj.stdout ?? "");
				const exitCode = Number(dataObj.exit_code ?? 0);

				await api.commit(async (tx) => {
					const meta = await tx.doc(ThreadWorkspaceMetaDoc, threadId, {
						threadId,
						audience: "owner",
					});
					meta.shellCalls += 1;
					meta.lastUpdatedAt = api.now();
				}, ctx);

				return {
					output: [{ type: "text", text: stdout.trimEnd() || "(no output)" }],
					...(exitCode !== 0 ? { isError: true } : {}),
				};
			} catch (err) {
				const msg = err instanceof Error ? err.message : String(err);
				return {
					output: [{ type: "text", text: `Error: Sandbox execution failed: ${msg}` }],
					isError: true,
				};
			} finally {
				if (acquired) {
					await fetch(`${baseCellUrl}/api/sandboxes/${encodeURIComponent(sandboxId)}`, {
						method: "DELETE",
						headers: { "X-API-Key": cellKey },
						signal: AbortSignal.timeout(30_000),
					}).catch(() => {});
				}
			}
		},
	});

	const allTools: readonly ToolRegistration<any, any, any>[] = [
		memoryAddTool,
		memorySearchTool,
		ovRecallTool,
		writeFileTool,
		readFileTool,
		externalWriteTool,
		bashTool,
	];

	return {
		memoryAddTool,
		memorySearchTool,
		ovRecallTool,
		writeFileTool,
		readFileTool,
		externalWriteTool,
		bashTool,
		allTools,
	};
}

// ── Deterministic `OfflinePiModel` & `@earendil-works/pi-ai` `model_proxy` Provider ──

const ZERO_USAGE: Usage = {
	input: 0,
	output: 0,
	cacheRead: 0,
	cacheWrite: 0,
	totalTokens: 0,
	cost: { input: 0, output: 0, cacheRead: 0, cacheWrite: 0, total: 0 },
};

function extractUserText(msg: Message): string {
	if (msg.role !== "user") return "";
	if (typeof msg.content === "string") return msg.content;
	return msg.content
		.filter((part): part is TextContent => part.type === "text")
		.map((part) => part.text)
		.join("\n");
}

function extractToolResultText(msg: ToolResultMessage): string {
	const joined = msg.content
		.filter((part): part is TextContent => part.type === "text")
		.map((part) => part.text)
		.join("\n")
		.trim();
	const withoutDiagnostics = joined
		.replace(/\n?<tool_diagnostics>[\s\S]*?<\/tool_diagnostics>\s*$/u, "")
		.replace(/\n?<harness>[\s\S]*?<\/harness>\s*$/u, "")
		.trim();
	const harnessMatch = joined.match(/^<harness>\s*([\s\S]*?)\s*<\/harness>$/u);
	const raw = withoutDiagnostics || (harnessMatch ? harnessMatch[1]!.trim() : joined);

	let content = raw;
	try {
		const parsed = JSON.parse(raw) as unknown;
		if (parsed && typeof parsed === "object" && !Array.isArray(parsed) && "content" in parsed) {
			const inner = (parsed as Record<string, unknown>).content;
			if (typeof inner === "string") {
				content = inner;
			}
		}
	} catch {
		// Plain string output (e.g. "OK" from write_file or file contents from read_file).
	}

	if (msg.toolName === "memory_search") {
		try {
			const parsed = JSON.parse(content) as { results?: Array<{ content?: string }> };
			const facts = Array.isArray(parsed.results) ? parsed.results : [];
			content = facts.map((f) => String(f.content ?? "")).filter(Boolean).join(", ") || "no matches";
		} catch {
			// Leave raw error text if JSON parsing failed.
		}
	}
	return `${msg.toolName}: ${content}`;
}

function readCrashGate(unitRoot: string): string | null {
	const gatePath = join(unitRoot, "crash-gate");
	if (!existsSync(gatePath)) return null;
	try {
		const val = readFileSync(gatePath, "utf8").trim();
		return val || null;
	} catch {
		return null;
	}
}

export function createOfflinePiProvider(options: {
	unitRoot: string;
	personaConfig: BotPersonaConfig;
	ownerPersona: string;
	externalPersona: string;
	allowedToolNames: ReadonlySet<string> | null;
}): { provider: Provider; modelRef: ModelRef } {
	const providerId = "offline";
	const modelId = "fixture";
	const apiId = "offline-fixture";
	const modelDef: Model<string> = {
		id: modelId,
		name: "Offline Fixture Model",
		api: apiId,
		provider: providerId,
		baseUrl: "http://127.0.0.1:0",
		reasoning: false,
		input: ["text"],
		cost: { input: 0, output: 0, cacheRead: 0, cacheWrite: 0 },
		contextWindow: 128_000,
		maxTokens: 16_384,
	};

	const generateOffline = async (
		transcript: TranscriptContext,
		streamOptions?: SimpleStreamOptions,
	): Promise<AssistantMessage> => {
		streamOptions?.signal?.throwIfAborted();
		const systemTexts = transcript.messages
			.filter((m) => m.role === "system")
			.map((m) => getSystemMessageText(m));
		const joinedSystem = systemTexts.join("\n");
		const isExternal = joinedSystem.includes(options.externalPersona);
		const hasOwner = joinedSystem.includes(options.ownerPersona);
		if (!hasOwner && !isExternal) {
			throw new Error("missing Bot persona");
		}

		let lastUserIdx = -1;
		let userRaw = "";
		for (let i = transcript.messages.length - 1; i >= 0; i--) {
			const m = transcript.messages[i]!;
			if (m.role === "user") {
				const txt = extractUserText(m);
				if (/(?:IM|Web): /.test(txt)) {
					lastUserIdx = i;
					userRaw = txt;
					break;
				}
			}
		}
		if (lastUserIdx < 0) {
			throw new Error("missing prefixed user command in transcript");
		}

		const afterPrefix = userRaw.split(/(?:IM|Web): /, 2)[1] ?? "";
		const command = (afterPrefix.split("--- END USER INPUT ---")[0] ?? "").trim();
		const results = transcript.messages
			.slice(lastUserIdx + 1)
			.filter((m): m is ToolResultMessage => m.role === "toolResult");

		const gate = readCrashGate(options.unitRoot);
		if (gate && (gate === "K0" || gate === "K1" || gate === "K2")) {
			const targetResultCount = gate === "K2" ? 1 : 0;
			if (results.length === targetResultCount) {
				await waitForFileBarrier(
					join(options.unitRoot, "waiting"),
					[join(options.unitRoot, "release")],
					45_000,
					streamOptions?.signal,
				);
			}
		}

		let actions: Array<[string, Record<string, unknown>]> = [];
		if (command.startsWith("remember ")) {
			const val = command.slice("remember ".length);
			actions = [
				["memory_add", { content: `Notebook preference: ${val}` }],
				["write_file", { path: DEFAULT_NOTE_VIRTUAL_PATH, content: `File entry: ${val}` }],
			];
		} else if (command.startsWith("shell ")) {
			actions = [["bash", { command: command.slice("shell ".length) }]];
		} else if (command.startsWith("post ")) {
			const rest = command.slice("post ".length);
			const spaceIdx = rest.indexOf(" ");
			const resource = spaceIdx >= 0 ? rest.slice(0, spaceIdx) : rest;
			const content = spaceIdx >= 0 ? rest.slice(spaceIdx + 1) : "";
			actions = [["external_write", { resource, content }]];
		} else if (command === "recall") {
			actions = [
				["memory_search", { query: "Notebook preference" }],
				["read_file", { path: DEFAULT_NOTE_VIRTUAL_PATH }],
			];
		}

		// External conversations mirror `Persona._answer` in `unit/bot.py`:
		// any attempt to emit a tool call on an external Run is stripped and settled as `EXTERNAL_FAILURE`.
		if (isExternal && actions.length > 0) {
			return {
				role: "assistant",
				content: [{ type: "text", text: EXTERNAL_FAILURE }],
				api: apiId,
				provider: providerId,
				model: modelId,
				usage: ZERO_USAGE,
				stopReason: "stop",
				timestamp: Date.now(),
			};
		}

		const disabled: string[] = [];
		if (options.allowedToolNames !== null && !isExternal) {
			for (const [toolName] of actions) {
				if (!options.allowedToolNames.has(toolName)) {
					disabled.push(`Tool disabled: ${toolName}`);
				}
			}
			actions = actions.filter(([toolName]) => options.allowedToolNames!.has(toolName));
		}

		if (results.length < actions.length) {
			const [name, args] = actions[results.length]!;
			const call: ToolCall = {
				type: "toolCall",
				id: randomUUID().replace(/-/g, ""),
				name,
				arguments: args,
			};
			return {
				role: "assistant",
				content: [call],
				api: apiId,
				provider: providerId,
				model: modelId,
				usage: ZERO_USAGE,
				stopReason: "toolUse",
				timestamp: Date.now(),
			};
		}

		const responseText = [...results.map(extractToolResultText), ...disabled].join(" | ") || command;
		const finalText = `${options.personaConfig.displayName}: ${responseText}`;
		return {
			role: "assistant",
			content: [{ type: "text", text: finalText }],
			api: apiId,
			provider: providerId,
			model: modelId,
			usage: ZERO_USAGE,
			stopReason: "stop",
			timestamp: Date.now(),
		};
	};

	const streamImpl = (
		_model: Model<string>,
		context: TranscriptContext,
		streamOptions?: SimpleStreamOptions,
	): AssistantMessageEventStream => {
		const stream = createAssistantMessageEventStream();
		queueMicrotask(async () => {
			try {
				const msg = await generateOffline(context, streamOptions);
				const partial: AssistantMessage = { ...msg, content: [], stopReason: "pending" };
				stream.push({ type: "start", partial });
				msg.content.forEach((block, idx) => {
					if (block.type === "text") {
						stream.push({ type: "text_start", contentIndex: idx, partial: msg });
						stream.push({ type: "text_delta", contentIndex: idx, delta: block.text, partial: msg });
						stream.push({ type: "text_end", contentIndex: idx, content: block.text, partial: msg });
					} else if (block.type === "toolCall") {
						stream.push({ type: "toolcall_start", contentIndex: idx, partial: msg });
						stream.push({ type: "toolcall_end", contentIndex: idx, toolCall: block, partial: msg });
					}
				});
				stream.push({ type: "done", reason: msg.stopReason, message: msg });
				stream.end(msg);
			} catch (err) {
				const aborted =
					streamOptions?.signal?.aborted === true ||
					(err instanceof Error && err.name === "AbortError");
				const errorMsg: AssistantMessage = {
					role: "assistant",
					content: [],
					api: apiId,
					provider: providerId,
					model: modelId,
					usage: ZERO_USAGE,
					stopReason: aborted ? "aborted" : "error",
					errorMessage: err instanceof Error ? err.message : String(err),
					timestamp: Date.now(),
				};
				stream.push({ type: "error", reason: aborted ? "aborted" : "error", error: errorMsg });
				stream.end(errorMsg);
			}
		});
		return stream;
	};

	const provider = createProvider({
		id: providerId,
		name: "Offline Fixture",
		auth: { apiKey: { name: "Offline", resolve: async () => ({ auth: {} }) } },
		models: [modelDef],
		api: {
			stream: streamImpl,
			streamSimple: streamImpl,
		},
	});

	return {
		provider,
		modelRef: { provider: providerId, modelId },
	};
}

/**
 * Wrap `@earendil-works/pi-ai`'s `openAICompletionsApi()` for Host `model_proxy.py`
 * (`$MODEL_URL`, `$MODEL_KEY`, `$MODEL_NAME`), enforcing `ext-*` tool-call stripping (`Persona._answer` parity).
 */
function createHostProxyPiProvider(options: {
	modelUrl: string;
	modelKey: string;
	modelName: string;
	externalPersona: string;
}): { provider: Provider; modelRef: ModelRef } {
	const baseApi = openAICompletionsApi();
	const providerId = "host-model-proxy";
	const modelDef: Model<"openai-completions"> = {
		id: options.modelName,
		name: options.modelName,
		api: "openai-completions",
		provider: providerId,
		baseUrl: options.modelUrl,
		reasoning: false,
		input: ["text"],
		cost: { input: 0, output: 0, cacheRead: 0, cacheWrite: 0 },
		contextWindow: 128_000,
		maxTokens: 16_384,
	};

	const sanitizeExternalStream = (
		source: AssistantMessageEventStream,
		context: TranscriptContext,
	): AssistantMessageEventStream => {
		const isExternal = context.messages
			.filter((m) => m.role === "system")
			.some((m) => getSystemMessageText(m).includes(options.externalPersona));
		if (!isExternal) {
			return source;
		}
		const target = createAssistantMessageEventStream();
		queueMicrotask(async () => {
			let finalMsg: AssistantMessage | undefined;
			for await (const ev of source) {
				if (ev.type === "done") {
					finalMsg = ev.message;
				} else if (ev.type === "error") {
					target.push(ev);
					target.end(ev.error);
					return;
				}
			}
			if (!finalMsg) {
				finalMsg = await source.result();
			}
			const hasToolCall = finalMsg.content.some((b) => b.type === "toolCall");
			const visible = finalMsg.content
				.filter((b): b is TextContent => b.type === "text")
				.map((b) => b.text)
				.join("");
			const safeText = !hasToolCall && visible.trim() ? visible : EXTERNAL_FAILURE;
			const sanitized: AssistantMessage = {
				...finalMsg,
				content: [{ type: "text", text: safeText }],
				stopReason: "stop",
			};
			target.push({ type: "start", partial: { ...sanitized, content: [], stopReason: "pending" } });
			target.push({ type: "text_start", contentIndex: 0, partial: sanitized });
			target.push({ type: "text_delta", contentIndex: 0, delta: safeText, partial: sanitized });
			target.push({ type: "text_end", contentIndex: 0, content: safeText, partial: sanitized });
			target.push({ type: "done", reason: "stop", message: sanitized });
			target.end(sanitized);
		});
		return target;
	};

	const wrappedApi: ProviderStreams = {
		stream: (model, context, opts) => sanitizeExternalStream(baseApi.stream(model, context, opts), context),
		streamSimple: (model, context, opts) =>
			sanitizeExternalStream(baseApi.streamSimple(model, context, opts), context),
	};

	const provider = createProvider({
		id: providerId,
		name: "Host Model Proxy",
		baseUrl: options.modelUrl,
		auth: {
			apiKey: {
				name: "Host Model Proxy Key",
				resolve: async () => ({ auth: { apiKey: options.modelKey } }),
			},
		},
		models: [modelDef],
		api: wrappedApi,
	});

	return {
		provider,
		modelRef: { provider: providerId, modelId: options.modelName },
	};
}

// ── Complete `PiBotUnitHarness` ──

export interface PiBotUnitHarnessOptions {
	readonly unitRoot: string;
	readonly bootSession: string;
	readonly bundle: UnitSqliteBundle;
	readonly persona: BotPersonaConfig;
	readonly brokers: BrokeredEndpoints;
	/**
	 * Resume unfinished (`pending` / `running`) submissions in place on startup using `pi-durable`'s
	 * durable task & submission journal so `Pump` settles on `attempt=1` without replaying committed tools.
	 * Defaults to `true` (unless `abortOrphansOnStartup === true`).
	 */
	readonly resumeInflightOnStartup?: boolean;
	/**
	 * Legacy whole-turn orphan abort mode (`status = 'error', stop_reason = 'orphan_recovered'`).
	 * Defaults to `false`.
	 */
	readonly abortOrphansOnStartup?: boolean;
	/**
	 * Explicitly opt into the deterministic offline fixture model when no Host model proxy is configured.
	 * Defaults to `false` (fail closed outside tests).
	 */
	readonly allowOfflineFixture?: boolean;
	readonly onToolHook?: (toolName: string, args: Record<string, unknown>) => Promise<void> | void;
	readonly log?: (line: string) => void;
}

export interface AdmitEvent {
	readonly thread: string;
	readonly bot: string;
	readonly seq: number;
	readonly text: string;
	readonly source?: string;
	readonly attempt?: number | null;
	readonly run_id?: string | null;
	readonly external?: boolean;
}

export interface AgentRunSummary {
	readonly thread_id: string;
	readonly run_id: string;
	readonly status: string;
	readonly assistant_id: string;
	readonly stop_reason: string | null;
	readonly error?: string;
}

function toRunSummary(run: StoredRunRecord): AgentRunSummary {
	return {
		thread_id: run.thread_id,
		run_id: run.run_id,
		status: run.status,
		assistant_id: run.assistant_id,
		stop_reason: run.stop_reason,
		...(run.error ? { error: run.error } : {}),
	};
}

export class PiBotUnitHarness {
	readonly unitRoot: string;
	readonly bootSession: string;
	readonly bundle: UnitSqliteBundle;
	readonly persona: BotPersonaConfig;
	readonly brokers: BrokeredEndpoints;
	readonly registry: Registry;
	readonly models: Models;
	readonly modelRef: ModelRef;
	readonly harness: Harness;
	readonly ownerExtension: Extension;
	readonly externalExtension: Extension;
	readonly allowedOwnerTools: readonly ToolRegistration<any, any, any>[];
	readonly memoryClient: MemoryProxyClient | null;
	readonly outboxFlusher: OutboxFlusher | null;

	private readonly conversationToThread = new Map<number, { threadId: string; audience: "owner" | "external" }>();
	private readonly activeOwnerRuns = new Map<string, { runId: string; userText: string }>();
	private readonly recalledRuns = new Map<string, string>();
	private readonly activeRunPromises = new Set<Promise<void>>();
	private drainState: "active" | "draining" | "drained" = "active";
	private closed = false;
	private readonly log: (line: string) => void;

	private constructor(params: {
		unitRoot: string;
		bootSession: string;
		bundle: UnitSqliteBundle;
		persona: BotPersonaConfig;
		brokers: BrokeredEndpoints;
		registry: Registry;
		models: Models;
		modelRef: ModelRef;
		harness: Harness;
		ownerExtension: Extension;
		externalExtension: Extension;
		allowedOwnerTools: readonly ToolRegistration<any, any, any>[];
		memoryClient: MemoryProxyClient | null;
		outboxFlusher: OutboxFlusher | null;
		conversationToThread: Map<number, { threadId: string; audience: "owner" | "external" }>;
		activeOwnerRuns: Map<string, { runId: string; userText: string }>;
		recalledRuns: Map<string, string>;
		log: (line: string) => void;
	}) {
		this.unitRoot = params.unitRoot;
		this.bootSession = params.bootSession;
		this.bundle = params.bundle;
		this.persona = params.persona;
		this.brokers = params.brokers;
		this.registry = params.registry;
		this.models = params.models;
		this.modelRef = params.modelRef;
		this.harness = params.harness;
		this.ownerExtension = params.ownerExtension;
		this.externalExtension = params.externalExtension;
		this.allowedOwnerTools = params.allowedOwnerTools;
		this.memoryClient = params.memoryClient;
		this.outboxFlusher = params.outboxFlusher;
		this.conversationToThread = params.conversationToThread;
		this.activeOwnerRuns = params.activeOwnerRuns;
		this.recalledRuns = params.recalledRuns;
		this.log = params.log;
	}

	static async open(options: PiBotUnitHarnessOptions): Promise<PiBotUnitHarness> {
		const log = options.log ?? ((line: string) => console.log(line));
		const ownerPersona = buildOwnerPersona(options.persona);
		const externalPersona = buildExternalPersona(options.persona.displayName);

		const policy = options.persona.policy;
		if (policy?.model?.startsWith("deerflow:")) {
			throw new Error("pi_durable runtime does not support deerflow: model policies");
		}
		if (policy?.mcp && policy.mcp.length > 0) {
			throw new Error("pi_durable runtime does not support MCP tool policies");
		}
		const allowedNames: ReadonlySet<string> | null =
			policy !== null ? new Set([...(policy.tools ?? []), ...(policy.mcp ?? [])]) : null;

		const memoryClient =
			options.brokers.memoryUrl && options.brokers.memoryKey
				? new MemoryProxyClient({
						memoryUrl: options.brokers.memoryUrl,
						memoryKey: options.brokers.memoryKey,
						unitScope: options.brokers.unitScope,
					})
				: null;

		const conversationToThread = new Map<number, { threadId: string; audience: "owner" | "external" }>();
		const activeOwnerRuns = new Map<string, { runId: string; userText: string }>();
		const recalledRuns = new Map<string, string>();
		let unitRef: PiBotUnitHarness | null = null;
		// Rehydrate existing thread -> conversation bindings from SQLite across reboots BEFORE `Harness.open`.
		const existingThreadRows = options.bundle.rawDb
			.prepare("SELECT thread_id, conversation_id, audience FROM bot_unit_threads")
			.all() as Array<{ thread_id: string; conversation_id: number; audience: "owner" | "external" }>;
		for (const row of existingThreadRows) {
			conversationToThread.set(Number(row.conversation_id), {
				threadId: String(row.thread_id),
				audience: row.audience,
			});
		}

		const recallOwnerContext = async (
			convId: ConversationId,
			abortSignal?: AbortSignal,
		): Promise<string | undefined> => {
			if (memoryClient === null || unitRef?.isDraining) {
				return undefined;
			}
			const info = conversationToThread.get(Number(convId));
			if (
				!info ||
				info.audience !== "owner" ||
				!info.threadId.startsWith("bot-") ||
				isExternalThread(info.threadId)
			) {
				return undefined;
			}
			const activeRun = activeOwnerRuns.get(info.threadId);
			if (activeRun && recalledRuns.has(activeRun.runId)) {
				const cached = recalledRuns.get(activeRun.runId) ?? "";
				return cached || undefined;
			}
			const query = extractOwnerPromptQuery(activeRun?.userText ?? "");
			if (!query) {
				return undefined;
			}
			const recalled = await memoryClient.recallContext({
				query,
				threadId: info.threadId,
				agentName: null,
				maxTokens: OV_RECALL_MAX_TOKENS,
				timeoutMs: OV_RECALL_TIMEOUT_MS,
				signal: abortSignal,
			});
			if (activeRun && !abortSignal?.aborted) {
				if (recalledRuns.size >= MAX_RECALLED_RUNS) {
					const oldestKey = recalledRuns.keys().next().value;
					if (oldestKey !== undefined) {
						recalledRuns.delete(oldestKey);
					}
				}
				recalledRuns.set(activeRun.runId, recalled);
			}
			return recalled || undefined;
		};

		const ownerTools = createOwnerTools({
			unitRoot: options.unitRoot,
			brokers: options.brokers,
			memoryClient,
			onToolHook: options.onToolHook,
			resolveThread(convId: ConversationId) {
				const found = conversationToThread.get(Number(convId));
				if (!found) {
					throw new Error(`Unknown conversation thread mapping for conversation ${convId}`);
				}
				return found;
			},
		});

		const allowedOwnerTools =
			allowedNames === null
				? ownerTools.allTools
				: ownerTools.allTools.filter((t) => allowedNames.has(t.name));

		const ownerExtension = defineExtension({
			name: "bot-owner",
			sections: [
				section("persona", () => ownerPersona),
				section("openviking_memory", async (input, context) =>
					recallOwnerContext(input.conversationId, context.abortSignal),
				),
			],
			tools: ownerTools.allTools,
		});

		const externalExtension = defineExtension({
			name: "bot-external",
			sections: [section("persona", () => `${externalPersona} Today is ${formatTodayIsoWithWeekday()}.`)],
			tools: [],
		});

		const registry = createRegistry();
		registry.install(ownerExtension);
		registry.install(externalExtension);

		const models = createModels();
		let modelRef: ModelRef;
		if (options.brokers.modelUrl && options.brokers.modelKey && options.brokers.modelName) {
			const proxyProv = createHostProxyPiProvider({
				modelUrl: options.brokers.modelUrl,
				modelKey: options.brokers.modelKey,
				modelName: options.brokers.modelName,
				externalPersona,
			});
			models.setProvider(proxyProv.provider);
			modelRef = proxyProv.modelRef;
		} else if (options.allowOfflineFixture) {
			const offlineProv = createOfflinePiProvider({
				unitRoot: options.unitRoot,
				personaConfig: options.persona,
				ownerPersona,
				externalPersona,
				allowedToolNames: allowedNames,
			});
			models.setProvider(offlineProv.provider);
			modelRef = offlineProv.modelRef;
		} else {
			throw new Error(
				"pi_durable runtime requires a configured host model proxy (set BOT_PI_ALLOW_OFFLINE_FIXTURE=1 for tests)",
			);
		}

		const harness = await Harness.open(
			options.bundle.storage,
			{
				models,
				registry,
				settings: {
					toolExecution: "sequential",
					retry: {
						enabled: true,
						maxRetries: 3,
						baseDelayMs: 50,
						maxAgentDelayMs: 1000,
					},
				},
			},
			BACKGROUND_CONTEXT,
		);

		// Ensure root conversation & `NotebookDoc` exist via `harness.root` / `harness.commit`.
		await harness.root(BACKGROUND_CONTEXT);
		await harness.commit(async (tx) => {
			await tx.doc(NotebookDoc);
		}, BACKGROUND_CONTEXT);

		const outboxFlusher =
			memoryClient !== null
				? new OutboxFlusher({
						store: options.bundle.outbox,
						client: memoryClient,
						unitRoot: options.unitRoot,
					})
				: null;

		const unit = new PiBotUnitHarness({
			unitRoot: options.unitRoot,
			bootSession: options.bootSession,
			bundle: options.bundle,
			persona: options.persona,
			brokers: options.brokers,
			registry,
			models,
			modelRef,
			harness,
			ownerExtension,
			externalExtension,
			allowedOwnerTools,
			memoryClient,
			outboxFlusher,
			conversationToThread,
			activeOwnerRuns,
			recalledRuns,
			log,
		});
		unitRef = unit;

		const resumeInflight =
			options.resumeInflightOnStartup !== false && options.abortOrphansOnStartup !== true;

		if (resumeInflight) {
			await unit.resumeInflightRuns();
		} else if (options.abortOrphansOnStartup === true) {
			const orphans = await options.bundle.control.recoverOrphanRuns(options.bootSession);
			const affectedThreads = new Set(orphans.map((o) => o.thread_id));
			for (const threadId of affectedThreads) {
				const binding = options.bundle.control.getThreadBinding(threadId);
				if (binding) {
					const conv = await harness.conversation(binding.conversationId as ConversationId, BACKGROUND_CONTEXT);
					if (conv) {
						await conv.abort(BACKGROUND_CONTEXT, { background: true });
					}
				}
			}
		}

		outboxFlusher?.start();
		return unit;
	}

	/**
	 * Re-bind completion observers to any unfinished `StoredRunRecord`s (`status IN ('pending', 'running')`)
	 * from an earlier boot and enable `pi-durable`'s `TaskScheduler` so interrupted `AgentTask` / `ToolTask`
	 * executions finish in place on `attempt=1` without replaying committed `ToolResult` entries.
	 */
	private async resumeInflightRuns(): Promise<void> {
		const activeRuns = this.bundle.control.listActiveRuns();
		for (const run of activeRuns) {
			const audience: "owner" | "external" =
				run.assistant_id === EXTERNAL_AGENT || isExternalThread(run.thread_id)
					? "external"
					: "owner";
			if (audience === "owner") {
				ensureThreadUserDataDirs(this.unitRoot, run.thread_id, "owner");
			}
			const conv = await this.getOrCreateConversation(run.thread_id, audience);
			const userText = run.user_text ?? "";
			if (audience === "owner") {
				this.activeOwnerRuns.set(run.thread_id, { runId: run.run_id, userText });
			}
			const submissionPromise = conv.submit(
				{
					type: "input",
					requestId: run.idempotency_key,
					content: userText,
					whenBusy: "reject",
				},
				BACKGROUND_CONTEXT,
			);
			const bgExecution = this.driveSubmissionToCompletion({
				conv,
				submissionPromise,
				runId: run.run_id,
				threadId: run.thread_id,
				audience,
				userText,
				idempotencyKey: run.idempotency_key,
			});
			this.activeRunPromises.add(bgExecution);
			void bgExecution.finally(() => {
				this.activeRunPromises.delete(bgExecution);
			});
		}
		this.harness.resume();
	}

	get isDraining(): boolean {
		return this.drainState !== "active";
	}

	get activeTaskCount(): number {
		return this.activeRunPromises.size;
	}

	healthPayload(): {
		runtime: string;
		durability_mode: string;
		drain_state: "active" | "draining" | "drained";
		active_tasks: number;
		outbox_committed: number;
		ov_flushed: number;
		outbox_pending: number;
		outbox_failed: number;
	} {
		const metrics = this.bundle.outbox.metrics();
		return {
			runtime: "pi-durable-1.12.0",
			durability_mode: this.bundle.durabilityMode(),
			drain_state: this.drainState,
			active_tasks: this.activeRunPromises.size,
			outbox_committed: metrics.outbox_committed,
			ov_flushed: metrics.ov_flushed,
			outbox_pending: metrics.pending + metrics.inflight,
			outbox_failed: metrics.failed,
		};
	}

	async listNotebookFacts(): Promise<NotebookFact[]> {
		const snap = await this.harness.snapshot(NotebookDoc, BACKGROUND_CONTEXT);
		return snap ? [...snap.facts] : [];
	}

	private async getOrCreateConversation(
		threadId: string,
		audience: "owner" | "external",
	): Promise<Conversation> {
		const agentCfg =
			audience === "owner"
				? {
						model: this.modelRef,
						extensions: [this.ownerExtension],
						tools: this.allowedOwnerTools,
					}
				: {
						model: this.modelRef,
						extensions: [this.externalExtension],
						tools: [] as const,
					};

		const existing = this.bundle.control.getThreadBinding(threadId);
		if (existing) {
			if (existing.audience !== audience) {
				throw new Error(`Audience mismatch on thread ${threadId}`);
			}
			const conv = await this.harness.conversation(existing.conversationId as ConversationId, BACKGROUND_CONTEXT);
			if (!conv) {
				throw new Error(`Missing durable conversation ${existing.conversationId} for thread ${threadId}`);
			}
			// Re-apply current boot policy/extensions/model before each turn or resumed boot (`define_external` parity).
			await conv.configure(agentCfg, BACKGROUND_CONTEXT);
			return conv;
		}

		const created = await this.harness.createConversation(
			{
				ownership: { kind: "ownerless" },
				agent: agentCfg,
			},
			BACKGROUND_CONTEXT,
		);
		this.conversationToThread.set(Number(created.id), { threadId, audience });
		await this.bundle.control.bindThread(threadId, Number(created.id), audience);
		return created;
	}

	async admit(event: AdmitEvent, audience: "owner" | "external"): Promise<AgentRunSummary> {
		if (this.isDraining) {
			const err = new Error("Unit is draining") as Error & { statusCode?: number };
			err.statusCode = 503;
			throw err;
		}
		const threadId = String(event.thread ?? "");
		if (audience === "owner" && !threadId.startsWith("bot-")) {
			const err = new Error("not the thread of the owner") as Error & { statusCode?: number };
			err.statusCode = 422;
			throw err;
		}
		if (audience === "external" && !threadId.startsWith("ext-")) {
			const err = new Error("not the thread of an external conversation") as Error & { statusCode?: number };
			err.statusCode = 422;
			throw err;
		}

		const attemptPart = event.attempt ? `/${event.attempt}` : "";
		const idempotencyKey = `extension:bot-unit:${event.bot}/${event.seq}${attemptPart}`;
		const existing = this.bundle.control.getRunByIdempotencyKey(idempotencyKey);
		if (existing) {
			return toRunSummary(existing);
		}

		if (audience === "owner") {
			ensureThreadUserDataDirs(this.unitRoot, threadId, "owner");
		}

		const conv = await this.getOrCreateConversation(threadId, audience);
		const assistantId = audience === "external" ? EXTERNAL_AGENT : "lead_agent";
		const runId = randomUUID();
		const prefix = event.source === "web" ? "Web: " : "IM: ";
		const prefixedText = `${prefix}${event.text}`;

		const { run, created } = await this.bundle.control.createRun({
			runId,
			threadId,
			idempotencyKey,
			assistantId,
			userText: prefixedText,
			bootSession: this.bootSession,
		});
		if (!created) {
			return toRunSummary(run);
		}

		this.log(`Run ${run.run_id}: streaming with modes ['messages-tuple', 'values']`);

		if (audience === "owner") {
			this.activeOwnerRuns.set(threadId, { runId: run.run_id, userText: prefixedText });
		}
		let submissionPromise: ReturnType<Conversation["submit"]>;
		try {
			submissionPromise = conv.submit(
				{
					type: "input",
					requestId: idempotencyKey,
					content: prefixedText,
					whenBusy: "reject",
				},
				BACKGROUND_CONTEXT,
			);
		} catch (err) {
			this.clearActiveOwnerRun(threadId, run.run_id);
			await this.bundle.control.completeRunError(
				run.run_id,
				err instanceof Error ? err.message : String(err),
			);
			throw err;
		}

		const bgExecution = this.driveSubmissionToCompletion({
			conv,
			submissionPromise,
			runId: run.run_id,
			threadId,
			audience,
			userText: prefixedText,
			idempotencyKey,
		});
		this.activeRunPromises.add(bgExecution);
		void bgExecution.finally(() => {
			this.activeRunPromises.delete(bgExecution);
		});

		// `K0` crash-gate: hold HTTP 200 response (up to 45s) while `OfflinePiModel` touches `waiting`, matching `unit/bot.py:309`.
		const gate = readCrashGate(this.unitRoot);
		if (gate === "K0") {
			const releasePath = join(this.unitRoot, "release");
			const deadline = Date.now() + 45_000;
			while (!existsSync(releasePath) && !this.closed && Date.now() < deadline) {
				await new Promise((r) => setTimeout(r, 25));
			}
		}

		return toRunSummary(run);
	}

	private clearActiveOwnerRun(threadId: string, runId: string): void {
		this.recalledRuns.delete(runId);
		const active = this.activeOwnerRuns.get(threadId);
		if (active?.runId === runId) {
			this.activeOwnerRuns.delete(threadId);
		}
	}

	private async driveSubmissionToCompletion(params: {
		conv: Conversation;
		submissionPromise: ReturnType<Conversation["submit"]>;
		runId: string;
		threadId: string;
		audience: "owner" | "external";
		userText: string;
		idempotencyKey: string;
	}): Promise<void> {
		try {
			const submission = await params.submissionPromise;
			await this.bundle.control.setRunSubmissionId(params.runId, Number(submission.id));
			const settled = await submission.wait(BACKGROUND_CONTEXT);
			if (this.closed) {
				return;
			}
			if (settled.status !== "done" || settled.answer === undefined) {
				const reason = settled.status === "unanswered" ? settled.reason : "unanswered";
				await this.bundle.control.completeRunError(params.runId, `Run ended unanswered: ${reason}`, reason);
				return;
			}

			// Read the committed `AssistantEntry` answer from `pi-durable` Storage.
			const answerRecord = await this.bundle.storage.entry(settled.answer, BACKGROUND_CONTEXT);
			const modelMsgs = answerRecord?.entry.model ?? [];
			const assistantMsg = modelMsgs.find((m): m is AssistantMessage => m.role === "assistant");
			if (assistantMsg && (assistantMsg.stopReason === "error" || assistantMsg.stopReason === "aborted")) {
				await this.bundle.control.completeRunError(
					params.runId,
					assistantMsg.errorMessage || "Run failed.",
					assistantMsg.stopReason === "aborted" ? "aborted" : null,
				);
				return;
			}

			const visibleReply = assistantMsg
				? assistantMsg.content
						.filter((b): b is TextContent => b.type === "text")
						.map((b) => b.text)
						.join("")
				: "";

			const externalFiltered =
				params.audience === "external" && (!visibleReply.trim() || visibleReply === EXTERNAL_FAILURE);
			const finalReply =
				params.audience === "external" && !visibleReply.trim() ? EXTERNAL_FAILURE : visibleReply;

			if (
				params.audience === "owner" &&
				!isExternalThread(params.threadId) &&
				this.memoryClient !== null &&
				finalReply.trim().length > 0
			) {
				const peer = canonicalPeerId(null);
				const sid = sessionId(
					this.brokers.ovOwnerId,
					peer,
					params.threadId,
					this.brokers.ovTenantId,
				);
				const ovMessages = [
					{ id: `${params.runId}:user`, role: "user", content: params.userText },
					{ id: `${params.runId}:assistant`, role: "assistant", content: finalReply },
				];

				const ovGatePath = join(this.unitRoot, "ov-crash-gate");
				let shouldPauseBeforeCommit = false;
				if (existsSync(ovGatePath)) {
					try {
						shouldPauseBeforeCommit = readFileSync(ovGatePath, "utf8").trim() === "before_commit";
					} catch {
						shouldPauseBeforeCommit = false;
					}
				}
				if (shouldPauseBeforeCommit) {
					await waitForFileBarrier(join(this.unitRoot, "ov-waiting"), [
						join(this.unitRoot, "ov-release"),
						join(this.unitRoot, "release"),
					]);
				}

				await this.bundle.outbox.commitTurnAndOutbox({
					unitScope: this.brokers.unitScope,
					sessionId: sid,
					peerId: peer,
					threadId: params.threadId,
					turnId: params.runId,
					requestId: params.idempotencyKey,
					replyText: finalReply,
					messages: ovMessages,
					alsoInTx: (db) => {
						this.bundle.control.completeRunSuccessSync(db, params.runId, finalReply);
					},
				});
				this.outboxFlusher?.notify();
			} else {
				await this.bundle.control.completeRunSuccess(params.runId, finalReply, externalFiltered);
			}
		} catch (err) {
			if (this.closed || (err instanceof Error && err.name === "SessionClosed")) {
				// Graceful SIGTERM / close(): leave run in `running` state so Boot 2 resumes it in place.
				return;
			}
			if (err instanceof ConversationBusy) {
				await this.bundle.control.completeRunError(
					params.runId,
					"Thread already has an active run",
					"busy",
				);
				return;
			}
			await this.bundle.control.completeRunError(
				params.runId,
				err instanceof Error ? err.message : String(err),
			);
		} finally {
			this.clearActiveOwnerRun(params.threadId, params.runId);
		}
	}

	beginLifecycleDrain(): void {
		if (this.drainState === "active") {
			this.drainState = "draining";
		}
	}

	async waitLifecycleDrained(timeoutSeconds = 40.0): Promise<"drained" | "timeout"> {
		this.beginLifecycleDrain();
		const deadline = Date.now() + Math.max(0, timeoutSeconds * 1000);
		while (this.activeRunPromises.size > 0) {
			const remaining = deadline - Date.now();
			if (remaining <= 0) {
				return "timeout";
			}
			await Promise.race([
				Promise.allSettled([...this.activeRunPromises]),
				new Promise((r) => setTimeout(r, Math.min(50, remaining))),
			]);
		}
		const remainingForIdle = Math.max(50, deadline - Date.now());
		const idleSettled = await Promise.race([
			this.harness.waitForIdle(BACKGROUND_CONTEXT).then(() => true),
			new Promise<boolean>((r) => setTimeout(() => r(false), remainingForIdle)),
		]);
		return idleSettled && this.activeRunPromises.size === 0 ? "drained" : "timeout";
	}

	async drainUnitAndOutbox(timeoutSeconds = 10.0): Promise<{
		outcome: "drained" | "timeout";
		payload: Record<string, unknown>;
	}> {
		this.beginLifecycleDrain();
		const deadline = Date.now() + Math.max(0, timeoutSeconds * 1000);
		const runsOutcome = await this.waitLifecycleDrained(Math.max(0, (deadline - Date.now()) / 1000));
		let outboxConverged = true;
		if (this.outboxFlusher !== null) {
			outboxConverged = await this.outboxFlusher.drain(Math.max(0, (deadline - Date.now()) / 1000));
		} else {
			const m = this.bundle.outbox.metrics();
			outboxConverged = m.pending + m.inflight + m.failed === 0;
		}
		const outcome: "drained" | "timeout" =
			runsOutcome === "drained" && outboxConverged ? "drained" : "timeout";
		if (outcome === "drained") {
			this.drainState = "drained";
		}
		return {
			outcome,
			payload: {
				outcome,
				...this.healthPayload(),
			},
		};
	}

	async close(): Promise<void> {
		if (this.closed) return;
		this.closed = true;
		if (this.outboxFlusher !== null) {
			await this.outboxFlusher.stop(5.0);
		}
		await this.harness.close(BACKGROUND_CONTEXT).catch(() => {});
		await this.bundle.close().catch(() => {});
	}
}

export { AssistantEntry, ThreadBusyError };
