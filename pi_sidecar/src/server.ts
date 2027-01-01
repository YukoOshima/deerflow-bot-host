/**
 * `pi-durable` Bot Unit Sidecar HTTP Server & Boot Entrypoint.
 *
 * Launched either via `pi_sidecar/launch.py` (single-PID `execvp` inheriting `.writer` lock FD
 * in `BOT_WRITER_LOCK_FD` + `BOT_GENERATION`) or standalone for direct Node unit tests:
 *   node --experimental-strip-types server.ts <host> <port>
 *
 * Enforces:
 *   - Exclusive POSIX `flock(LOCK_EX | LOCK_NB)` on `<unit_root>/.writer` with PID inside
 *   - Constant-time `.permit` validation & atomic `.generation` advancement + `fsync`
 *   - Full `deerflow-bot-host` Bot Unit HTTP wire contract (`PiDurableRuntime`, `consumer.py`, `Pump`)
 */

import { type ChildProcessWithoutNullStreams, spawn } from "node:child_process";
import { randomBytes, timingSafeEqual } from "node:crypto";
import { lookup } from "node:dns/promises";
import {
	closeSync,
	constants as fsConstants,
	fstatSync,
	fsyncSync,
	lstatSync,
	openSync,
	readSync,
	renameSync,
	unlinkSync,
	writeSync,
} from "node:fs";
import { createServer, type IncomingMessage, type Server, type ServerResponse } from "node:http";
import { hostname } from "node:os";
import { basename, join, resolve } from "node:path";
import { fileURLToPath } from "node:url";

import {
	type AdmitEvent,
	type BotPersonaConfig,
	type BotPolicy,
	type BrokeredEndpoints,
	PiBotUnitHarness,
	ThreadBusyError,
} from "./harness_unit.ts";
import {
	ItemRefusedError,
	openUnitSqliteBundle,
	type SynchronousMode,
} from "./sqlite_storage.ts";

const MAX_BODY_BYTES = 2 * 1024 * 1024;
const MAX_MARKER_BYTES = 512;

// ── Boot Helpers: `.writer` Exclusive POSIX `flock`, `.permit`, `.generation` ──

export interface GenerationHeader {
	readonly unit: string;
	readonly issued: number;
	readonly confirmed: number;
}

export interface WriterLockHandle {
	release(): Promise<void>;
}

/**
 * Verify and adopt an already-locked `.writer` file descriptor inherited from `pi_sidecar/launch.py`
 * (`os.execvp`), keeping `node` as the single PID holding `.writer` with zero child processes.
 */
export function adoptInheritedWriterLockFd(unitRoot: string, rawFd: string): WriterLockHandle {
	const fd = Number(rawFd);
	if (!Number.isInteger(fd) || fd < 3) {
		throw new Error(`Invalid inherited BOT_WRITER_LOCK_FD: ${JSON.stringify(rawFd)}`);
	}
	const fdStat = fstatSync(fd);
	if (!fdStat.isFile()) {
		throw new Error("Inherited BOT_WRITER_LOCK_FD is not a regular file");
	}
	const writerStat = lstatSync(join(unitRoot, ".writer"));
	if (writerStat.isSymbolicLink() || !writerStat.isFile()) {
		throw new Error(".writer is not a regular file");
	}
	if (fdStat.dev !== writerStat.dev || fdStat.ino !== writerStat.ino) {
		throw new Error("Inherited BOT_WRITER_LOCK_FD does not match unit .writer");
	}
	let released = false;
	return {
		async release(): Promise<void> {
			if (released) return;
			released = true;
			try {
				closeSync(fd);
			} catch {
				// Ignore double-close on exit.
			}
		},
	};
}

const FLOCK_HELPER_PY = `
import fcntl, os, stat, sys
path, pid_text = sys.argv[1], sys.argv[2]
flags = os.O_RDWR | os.O_CREAT | os.O_APPEND | getattr(os, "O_NOFOLLOW", 0) | os.O_NONBLOCK
try:
    fd = os.open(path, flags, 0o600)
except OSError as exc:
    sys.stderr.write(f"open failed: {exc}\\n")
    sys.exit(2)
if not stat.S_ISREG(os.fstat(fd).st_mode):
    sys.stderr.write("not a regular file\\n")
    sys.exit(2)
try:
    fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
except OSError:
    sys.exit(3)
os.ftruncate(fd, 0)
os.write(fd, (pid_text + "\\n").encode("ascii"))
os.fsync(fd)
sys.stdout.write("LOCKED\\n")
sys.stdout.flush()
try:
    sys.stdin.read()
except KeyboardInterrupt:
    pass
`;

export async function acquireWriterFlock(unitRoot: string, holderPid = process.pid): Promise<WriterLockHandle> {
	const writerPath = join(unitRoot, ".writer");
	const child: ChildProcessWithoutNullStreams = spawn(
		"python3",
		["-u", "-c", FLOCK_HELPER_PY, writerPath, String(holderPid)],
		{
			stdio: ["pipe", "pipe", "pipe"],
		},
	);

	await new Promise<void>((resolveLock, rejectLock) => {
		let settled = false;
		let stderrBuf = "";
		child.stderr.on("data", (chunk: Buffer) => {
			stderrBuf += chunk.toString("utf8");
		});
		child.stdout.on("data", (chunk: Buffer) => {
			if (!settled && chunk.toString("utf8").includes("LOCKED")) {
				settled = true;
				resolveLock();
			}
		});
		child.once("error", (err) => {
			if (!settled) {
				settled = true;
				rejectLock(err);
			}
		});
		child.once("exit", (code) => {
			if (!settled) {
				settled = true;
				rejectLock(
					new Error(
						code === 3
							? `Unit .writer lock is already held in ${unitRoot}`
							: `Failed to acquire .writer lock (exit ${code}): ${stderrBuf.trim()}`,
					),
				);
			}
		});
	});

	let released = false;
	return {
		async release(): Promise<void> {
			if (released) return;
			released = true;
			if (child.exitCode !== null) return;
			await new Promise<void>((res) => {
				const killTimer = setTimeout(() => {
					child.kill("SIGKILL");
				}, 1000);
				killTimer.unref?.();
				child.once("exit", () => {
					clearTimeout(killTimer);
					res();
				});
				try {
					child.stdin.end();
				} catch {
					child.kill("SIGTERM");
				}
			});
		},
	};
}

function readRegularFileNoFollow(filePath: string, maxBytes: number): string {
	const noFollow = fsConstants.O_NOFOLLOW ?? 0;
	const nonBlock = fsConstants.O_NONBLOCK ?? 0;
	const fd = openSync(filePath, fsConstants.O_RDONLY | noFollow | nonBlock);
	try {
		const st = fstatSync(fd);
		if (!st.isFile()) {
			throw new Error(`${filePath} is not a regular file`);
		}
		const buf = Buffer.allocUnsafe(maxBytes + 1);
		const bytesRead = readSync(fd, buf, 0, maxBytes + 1, 0);
		if (bytesRead > maxBytes) {
			throw new Error(`${filePath} exceeds ${maxBytes} bytes`);
		}
		return buf.subarray(0, bytesRead).toString("utf8");
	} finally {
		closeSync(fd);
	}
}

export function constantTimeEqualStrings(a: string, b: string): boolean {
	const bufA = Buffer.from(a, "utf8");
	const bufB = Buffer.from(b, "utf8");
	if (bufA.length !== bufB.length) {
		timingSafeEqual(bufA, bufA);
		return false;
	}
	return timingSafeEqual(bufA, bufB);
}

export function advanceGenerationMarker(
	unitRoot: string,
	permit: { unit: string; issued: number; confirmed: number },
): GenerationHeader {
	const markerPath = join(unitRoot, ".generation");
	let previous: { unit: string; issued: number };
	try {
		const raw = readRegularFileNoFollow(markerPath, MAX_MARKER_BYTES);
		previous = JSON.parse(raw) as { unit: string; issued: number };
	} catch (err) {
		if ((err as NodeJS.ErrnoException)?.code === "ENOENT") {
			previous = { unit: permit.unit, issued: 0 };
		} else {
			throw err;
		}
	}

	if (
		previous.unit !== permit.unit ||
		!(permit.confirmed <= previous.issued && previous.issued < permit.issued)
	) {
		throw new Error("wrong volume, rolled back generation or replayed permit");
	}

	const header: GenerationHeader = {
		unit: permit.unit,
		issued: permit.issued,
		confirmed: permit.confirmed,
	};

	const tempPath = join(unitRoot, `.generation-${randomBytes(16).toString("hex")}`);
	const noFollow = fsConstants.O_NOFOLLOW ?? 0;
	const tmpFd = openSync(
		tempPath,
		fsConstants.O_WRONLY | fsConstants.O_CREAT | fsConstants.O_EXCL | noFollow,
		0o600,
	);
	try {
		const encoded = Buffer.from(JSON.stringify(header), "utf8");
		writeSync(tmpFd, encoded, 0, encoded.length);
		fsyncSync(tmpFd);
	} finally {
		closeSync(tmpFd);
	}
	renameSync(tempPath, markerPath);

	const dirFd = openSync(unitRoot, fsConstants.O_RDONLY);
	try {
		fsyncSync(dirFd);
	} finally {
		closeSync(dirFd);
	}
	return header;
}

export function validateBootPermitAndAdvance(
	unitRoot: string,
	expectedPermit: string,
	permitFilePath = join(unitRoot, ".permit"),
): GenerationHeader | null {
	const st = lstatSync(permitFilePath);
	if (st.isSymbolicLink() || !st.isFile()) {
		throw new Error("invalid boot permit file");
	}
	const diskPermit = readRegularFileNoFollow(permitFilePath, 4096);
	if (!constantTimeEqualStrings(diskPermit, expectedPermit)) {
		throw new Error("invalid boot permit");
	}
	let generation: GenerationHeader | null = null;
	if (expectedPermit.startsWith("{")) {
		const parsed = JSON.parse(expectedPermit) as {
			unit: string;
			issued: number;
			confirmed: number;
		};
		generation = advanceGenerationMarker(unitRoot, parsed);
	}
	if (resolve(permitFilePath) === resolve(join(unitRoot, ".permit"))) {
		unlinkSync(permitFilePath);
	}
	return generation;
}

function popEnv(name: string): string | undefined {
	const val = process.env[name];
	delete process.env[name];
	return val;
}

// ── HTTP Request/Response Utilities ──

function sendJson(
	res: ServerResponse,
	status: number,
	payload: unknown,
	extraHeaders?: Record<string, string | string[]>,
): void {
	const body = Buffer.from(JSON.stringify(payload), "utf8");
	res.writeHead(status, {
		"Content-Type": "application/json; charset=utf-8",
		"Content-Length": String(body.length),
		...(extraHeaders ?? {}),
	});
	res.end(body);
}

async function readRawBody(req: IncomingMessage): Promise<Buffer> {
	const chunks: Buffer[] = [];
	let total = 0;
	for await (const chunk of req) {
		const buf = Buffer.isBuffer(chunk) ? chunk : Buffer.from(chunk);
		total += buf.length;
		if (total > MAX_BODY_BYTES) {
			const err = new Error("Request body too large") as Error & { statusCode?: number };
			err.statusCode = 413;
			throw err;
		}
		chunks.push(buf);
	}
	return Buffer.concat(chunks);
}

async function readJsonObject(
	req: IncomingMessage,
	allowEmpty = false,
): Promise<Record<string, unknown>> {
	const raw = await readRawBody(req);
	if (raw.length === 0) {
		if (allowEmpty) return {};
		const err = new Error("Expected JSON request body") as Error & { statusCode?: number };
		err.statusCode = 400;
		throw err;
	}
	let parsed: unknown;
	try {
		parsed = JSON.parse(raw.toString("utf8"));
	} catch {
		const err = new Error("Malformed JSON body") as Error & { statusCode?: number };
		err.statusCode = 400;
		throw err;
	}
	if (!parsed || typeof parsed !== "object" || Array.isArray(parsed)) {
		const err = new Error("Expected JSON object") as Error & { statusCode?: number };
		err.statusCode = 400;
		throw err;
	}
	return parsed as Record<string, unknown>;
}

function parseCookies(cookieHeader: string | undefined): Record<string, string> {
	if (!cookieHeader) return {};
	const out: Record<string, string> = {};
	for (const part of cookieHeader.split(";")) {
		const eq = part.indexOf("=");
		if (eq > 0) {
			const k = part.slice(0, eq).trim();
			const v = part.slice(eq + 1).trim();
			if (k) out[k] = v;
		}
	}
	return out;
}

// ── Sidecar Server Factory ──

export interface StartSidecarOptions {
	readonly host: string;
	readonly port: number;
	readonly unitRoot?: string;
	readonly bootSession: string;
	readonly internalAuthToken: string;
	readonly generation: GenerationHeader | null;
	readonly persona: BotPersonaConfig;
	readonly brokers: BrokeredEndpoints;
	readonly sqliteSynchronous?: SynchronousMode;
	readonly allowOfflineFixture?: boolean;
	readonly writerLock?: WriterLockHandle | null;
}

export interface RunningSidecarServer {
	readonly server: Server;
	readonly unitHarness: PiBotUnitHarness;
	readonly port: number;
	close(): Promise<void>;
}

export async function startSidecarServer(options: StartSidecarOptions): Promise<RunningSidecarServer> {
	const unitRoot = resolve(options.unitRoot ?? process.cwd());
	const dbPath = join(unitRoot, "db", "deerflow.db");

	const bundle = await openUnitSqliteBundle({
		path: dbPath,
		prefix: "pi_",
		synchronous: options.sqliteSynchronous ?? "FULL",
		initSidecarTables: true,
	});

	let unitHarness: PiBotUnitHarness;
	try {
		unitHarness = await PiBotUnitHarness.open({
			unitRoot,
			bootSession: options.bootSession,
			bundle,
			persona: options.persona,
			brokers: options.brokers,
			allowOfflineFixture: options.allowOfflineFixture,
		});
	} catch (err) {
		await bundle.close().catch(() => {});
		throw err;
	}

	const activeSessions = new Map<string, { userId: string; email: string; csrfToken: string }>();

	const hasBootHeader = (req: IncomingMessage): boolean => {
		const xBoot = req.headers["x-boot"];
		return (
			typeof xBoot === "string" &&
			options.bootSession.length > 0 &&
			constantTimeEqualStrings(xBoot, options.bootSession)
		);
	};

	const hasInternalToken = (req: IncomingMessage): boolean => {
		const tok = req.headers["x-deerflow-internal-token"];
		return (
			typeof tok === "string" &&
			options.internalAuthToken.length > 0 &&
			constantTimeEqualStrings(tok, options.internalAuthToken)
		);
	};

	const getAuthenticatedSession = (req: IncomingMessage) => {
		const cookies = parseCookies(req.headers.cookie);
		const accessToken = cookies.access_token;
		if (!accessToken) return null;
		return activeSessions.get(accessToken) ?? null;
	};

	const isAuthorizedUserOrHost = (req: IncomingMessage): boolean => {
		return getAuthenticatedSession(req) !== null || hasBootHeader(req) || hasInternalToken(req);
	};

	const issueAuthCookies = (user: { user_id: string; email: string }): string[] => {
		const accessToken = randomBytes(32).toString("hex");
		const csrfToken = randomBytes(24).toString("hex");
		activeSessions.set(accessToken, {
			userId: user.user_id,
			email: user.email,
			csrfToken,
		});
		return [
			`access_token=${accessToken}; Path=/; HttpOnly; SameSite=Strict`,
			`csrf_token=${csrfToken}; Path=/; SameSite=Strict`,
		];
	};

	const drainingErrorPayload = {
		detail: {
			code: "gateway_draining",
			message: "Gateway is draining",
		},
	};

	const handleRequest = async (req: IncomingMessage, res: ServerResponse): Promise<void> => {
		const method = req.method ?? "GET";
		const urlObj = new URL(req.url ?? "/", "http://127.0.0.1");
		const pathname = urlObj.pathname;

		// 1. Liveness & Readiness Probes (public)
		if (method === "GET" && pathname === "/health") {
			sendJson(res, 200, { status: "ok" });
			return;
		}
		if (method === "GET" && pathname === "/health/ready") {
			if (unitHarness.isDraining) {
				sendJson(res, 503, drainingErrorPayload);
				return;
			}
			sendJson(res, 200, {
				status: "ready",
				service: "pi-durable-bot-sidecar",
				database: "ok",
				checkpointer: "ok",
				stream_bridge: "not_configured",
				provisioner: "not_configured",
			});
			return;
		}

		// 2. Local Single-Admin Authentication
		if (method === "POST" && pathname === "/api/v1/auth/initialize") {
			const body = await readJsonObject(req);
			const email = String(body.email ?? "").trim();
			const password = String(body.password ?? "");
			if (!email || !password) {
				sendJson(res, 400, { detail: "email and password are required" });
				return;
			}
			const created = await bundle.control.initializeAdmin(email, password);
			if (!created) {
				sendJson(res, 409, {
					detail: {
						code: "system_already_initialized",
						message: "System already initialized",
					},
				});
				return;
			}
			const cookies = issueAuthCookies(created);
			sendJson(
				res,
				200,
				{
					id: created.user_id,
					email: created.email,
					system_role: "admin",
					oauth_provider: null,
				},
				{ "Set-Cookie": cookies },
			);
			return;
		}

		if (method === "POST" && pathname === "/api/v1/auth/register") {
			await readRawBody(req);
			sendJson(res, 403, { detail: "Registration is disabled" });
			return;
		}

		if (method === "POST" && pathname === "/api/v1/auth/login/local") {
			const raw = (await readRawBody(req)).toString("utf8");
			let username = "";
			let password = "";
			const contentType = String(req.headers["content-type"] ?? "").toLowerCase();
			if (contentType.includes("application/json")) {
				const parsed = JSON.parse(raw || "{}") as Record<string, unknown>;
				username = String(parsed.username ?? parsed.email ?? "");
				password = String(parsed.password ?? "");
			} else {
				const form = new URLSearchParams(raw);
				username = form.get("username") ?? form.get("email") ?? "";
				password = form.get("password") ?? "";
			}
			const user = bundle.control.authenticateAdmin(username, password);
			if (!user) {
				sendJson(res, 401, {
					detail: {
						code: "invalid_credentials",
						message: "Incorrect email or password",
					},
				});
				return;
			}
			const cookies = issueAuthCookies(user);
			sendJson(
				res,
				200,
				{
					expires_in: 86400 * 7,
					needs_setup: false,
				},
				{ "Set-Cookie": cookies },
			);
			return;
		}

		if (method === "GET" && pathname === "/api/v1/auth/me") {
			const sess = getAuthenticatedSession(req);
			const admin = sess
				? { user_id: sess.userId, email: sess.email }
				: hasInternalToken(req)
					? bundle.control.getAdmin()
					: null;
			if (!admin) {
				sendJson(res, 401, { detail: "Not authenticated" });
				return;
			}
			sendJson(res, 200, {
				id: admin.user_id,
				email: admin.email,
				system_role: "admin",
				oauth_provider: null,
			});
			return;
		}

		// 3. S3 Lifecycle Drain Endpoints (`self.control`: `x-deerflow-internal-token` or `x-boot`)
		if (method === "POST" && pathname === "/api/lifecycle/drain") {
			if (!hasInternalToken(req) && !hasBootHeader(req)) {
				sendJson(res, 403, { detail: "forbidden" });
				return;
			}
			await readRawBody(req);
			unitHarness.beginLifecycleDrain();
			sendJson(res, 200, { status: "draining" });
			return;
		}

		if (method === "POST" && pathname === "/api/lifecycle/wait-drained") {
			if (!hasInternalToken(req) && !hasBootHeader(req)) {
				sendJson(res, 403, { detail: "forbidden" });
				return;
			}
			const body = await readJsonObject(req, true);
			const timeout = typeof body.timeout === "number" ? body.timeout : 40.0;
			const outcome = await unitHarness.waitLifecycleDrained(timeout);
			sendJson(res, outcome === "drained" ? 200 : 504, { outcome });
			return;
		}

		// 4. Bot Unit Control Plane (`/api/bot-unit/*` strictly guarded by `x-boot`)
		if (pathname.startsWith("/api/bot-unit/")) {
			if (!hasBootHeader(req)) {
				sendJson(res, 403, { detail: "not this boot" });
				return;
			}

			if (method === "GET" && pathname === "/api/bot-unit/generation") {
				sendJson(res, 200, options.generation);
				return;
			}

			if (method === "GET" && pathname === "/api/bot-unit/policy") {
				sendJson(res, 200, options.persona.policy);
				return;
			}

			if (method === "GET" && pathname === "/api/bot-unit/sqlite") {
				sendJson(res, 200, bundle.inspectSqliteLevels());
				return;
			}

			if (method === "GET" && pathname === "/api/bot-unit/health") {
				sendJson(res, 200, unitHarness.healthPayload());
				return;
			}

			if (method === "POST" && pathname === "/api/bot-unit/drain") {
				const body = await readJsonObject(req, true);
				const timeout = typeof body.timeout === "number" ? body.timeout : 10.0;
				const { outcome, payload } = await unitHarness.drainUnitAndOutbox(timeout);
				sendJson(res, outcome === "drained" ? 200 : 504, payload);
				return;
			}

			if (method === "POST" && (pathname === "/api/bot-unit/admit" || pathname === "/api/bot-unit/admit-external")) {
				if (unitHarness.isDraining) {
					sendJson(res, 503, drainingErrorPayload);
					return;
				}
				const body = await readJsonObject(req);
				const event: AdmitEvent = {
					thread: String(body.thread ?? ""),
					bot: String(body.bot ?? ""),
					seq: Number(body.seq ?? 0),
					text: String(body.text ?? ""),
					source: typeof body.source === "string" ? body.source : undefined,
					attempt: typeof body.attempt === "number" ? body.attempt : null,
					run_id: typeof body.run_id === "string" ? body.run_id : null,
					external: Boolean(body.external),
				};
				const audience = pathname === "/api/bot-unit/admit-external" ? "external" : "owner";
				try {
					const summary = await unitHarness.admit(event, audience);
					sendJson(res, 200, summary);
				} catch (err) {
					if (err instanceof ThreadBusyError) {
						sendJson(res, 409, { detail: err.message });
						return;
					}
					const code = (err as { statusCode?: number })?.statusCode ?? 500;
					if (code === 503) {
						sendJson(res, 503, drainingErrorPayload);
						return;
					}
					sendJson(res, code, { detail: err instanceof Error ? err.message : String(err) });
				}
				return;
			}

			if (method === "GET" && pathname === "/api/bot-unit/items") {
				sendJson(res, 200, bundle.items.listing());
				return;
			}

			if (method === "POST" && pathname === "/api/bot-unit/items") {
				const body = await readJsonObject(req);
				try {
					const item = await bundle.items.apply(body);
					sendJson(res, 200, item);
				} catch (err) {
					if (err instanceof ItemRefusedError) {
						sendJson(res, err.status, { detail: err.message });
						return;
					}
					throw err;
				}
				return;
			}

			sendJson(res, 404, { detail: "Not Found" });
			return;
		}

		// 5. Reject native run submissions during drain (`drills/drain.py` compatibility)
		if (
			method === "POST" &&
			unitHarness.isDraining &&
			(pathname.startsWith("/api/runs") || /^\/api\/threads\/[^/]+\/runs/.test(pathname))
		) {
			if (!isAuthorizedUserOrHost(req)) {
				sendJson(res, 401, { detail: "Not authenticated" });
				return;
			}
			await readRawBody(req);
			sendJson(res, 503, drainingErrorPayload);
			return;
		}

		// 6. Authenticated Run & Memory Read Endpoints (`consumer.py`, `stream_events.py`, `drills/*`)
		if (!isAuthorizedUserOrHost(req)) {
			sendJson(res, 401, { detail: "Not authenticated" });
			return;
		}

		if (method === "GET" && pathname === "/api/memory") {
			const facts = await unitHarness.listNotebookFacts();
			sendJson(res, 200, {
				version: "1.0",
				facts,
			});
			return;
		}

		const threadRunsMatch = pathname.match(/^\/api\/threads\/([^/]+)\/runs$/);
		if (method === "GET" && threadRunsMatch) {
			const threadId = decodeURIComponent(threadRunsMatch[1]!);
			const runs = bundle.control.listRunsByThread(threadId).map((r) => ({
				thread_id: r.thread_id,
				run_id: r.run_id,
				status: r.status,
				assistant_id: r.assistant_id,
				stop_reason: r.stop_reason,
				...(r.error ? { error: r.error } : {}),
			}));
			sendJson(res, 200, runs);
			return;
		}

		const singleRunMatch = pathname.match(/^\/api\/threads\/([^/]+)\/runs\/([^/]+)$/);
		if (method === "GET" && singleRunMatch) {
			const threadId = decodeURIComponent(singleRunMatch[1]!);
			const runId = decodeURIComponent(singleRunMatch[2]!);
			const run = bundle.control.getRun(threadId, runId);
			if (!run) {
				sendJson(res, 404, { detail: `Run ${runId} not found` });
				return;
			}
			sendJson(res, 200, {
				thread_id: run.thread_id,
				run_id: run.run_id,
				status: run.status,
				assistant_id: run.assistant_id,
				stop_reason: run.stop_reason,
				...(run.error ? { error: run.error } : {}),
			});
			return;
		}

		const runMessagesMatch = pathname.match(/^\/api\/threads\/([^/]+)\/runs\/([^/]+)\/messages$/);
		if (method === "GET" && runMessagesMatch) {
			const threadId = decodeURIComponent(runMessagesMatch[1]!);
			const runId = decodeURIComponent(runMessagesMatch[2]!);
			const run = bundle.control.getRun(threadId, runId);
			if (!run) {
				sendJson(res, 404, { detail: `Run ${runId} not found` });
				return;
			}
			const data: Array<Record<string, unknown>> = [];
			if (run.user_text !== null) {
				data.push({
					id: `${run.run_id}-human`,
					seq: 1,
					content: {
						type: "human",
						id: `${run.run_id}-human`,
						content: run.user_text,
						additional_kwargs: {},
						response_metadata: {},
					},
				});
			}
			if (run.reply_text !== null) {
				const aiContent = run.external_filtered ? "" : run.reply_text;
				data.push({
					id: `${run.run_id}-ai`,
					seq: data.length + 1,
					content: {
						type: "ai",
						id: `${run.run_id}-ai`,
						content: aiContent,
						additional_kwargs: {},
						response_metadata: {},
					},
				});
			}
			sendJson(res, 200, { data, has_more: false });
			return;
		}

		const runStreamMatch = pathname.match(/^\/api\/threads\/([^/]+)\/runs\/([^/]+)\/stream$/);
		if (method === "GET" && runStreamMatch) {
			const threadId = decodeURIComponent(runStreamMatch[1]!);
			const runId = decodeURIComponent(runStreamMatch[2]!);
			const run = bundle.control.getRun(threadId, runId);
			if (!run) {
				sendJson(res, 404, { detail: `Run ${runId} not found` });
				return;
			}
			res.writeHead(200, {
				"Content-Type": "text/event-stream",
				"Cache-Control": "no-cache",
				Connection: "keep-alive",
			});
			res.write(`event: metadata\ndata: ${JSON.stringify({ thread_id: threadId, run_id: runId })}\n\n`);

			let closedByClient = false;
			req.on("close", () => {
				closedByClient = true;
			});

			while (!closedByClient) {
				const latest = bundle.control.getRun(threadId, runId);
				if (!latest) break;
				if (latest.status === "success" && latest.reply_text !== null) {
					const payload = [
						{
							type: "AIMessageChunk",
							id: `${runId}-ai`,
							content: latest.reply_text,
							additional_kwargs: {},
							response_metadata: {},
						},
						{
							langgraph_node: "model",
							ls_model_type: "chat",
							checkpoint_ns: "model:lead",
						},
					];
					res.write(`id: 1-1\nevent: messages\ndata: ${JSON.stringify(payload)}\n\n`);
					res.write("event: end\ndata: null\n\n");
					break;
				}
				if (latest.status !== "pending" && latest.status !== "running") {
					res.write("event: end\ndata: null\n\n");
					break;
				}
				await new Promise((r) => setTimeout(r, 25));
			}
			res.end();
			return;
		}

		sendJson(res, 404, { detail: "Not Found" });
	};

	const server = createServer((req, res) => {
		handleRequest(req, res).catch((err) => {
			const status = (err as { statusCode?: number })?.statusCode ?? 500;
			if (!res.headersSent) {
				sendJson(res, status, {
					detail: err instanceof Error ? err.message : "Internal server error",
				});
			} else {
				res.end();
			}
		});
	});

	await new Promise<void>((res, rej) => {
		server.once("error", rej);
		server.listen(options.port, options.host, () => {
			server.off("error", rej);
			res();
		});
	});

	const addr = server.address();
	const boundPort = typeof addr === "object" && addr !== null ? addr.port : options.port;

	let closed = false;
	return {
		server,
		unitHarness,
		port: boundPort,
		async close(): Promise<void> {
			if (closed) return;
			closed = true;
			await new Promise<void>((res) => {
				server.close(() => res());
				server.closeAllConnections?.();
			});
			await unitHarness.close();
			if (options.writerLock) {
				await options.writerLock.release();
			}
		},
	};
}

// ── CLI Entrypoint (`node --experimental-strip-types server.ts <host> <port>`) ──

async function main(): Promise<void> {
	const rawHost = process.argv[2] ?? "127.0.0.1";
	const rawPort = Number(process.argv[3] ?? "0");
	if (!Number.isInteger(rawPort) || rawPort < 0 || rawPort > 65535) {
		throw new Error(`Invalid port argument: ${process.argv[3]}`);
	}

	const unitRoot = process.cwd();
	const inheritedLockFd = popEnv("BOT_WRITER_LOCK_FD");
	const writerLock = inheritedLockFd
		? adoptInheritedWriterLockFd(unitRoot, inheritedLockFd)
		: await acquireWriterFlock(unitRoot, process.pid);

	try {
		let generation: GenerationHeader | null = null;
		if (inheritedLockFd) {
			// `pi_sidecar/launch.py` already verified `.permit`, advanced `.generation`, and unlinked `.permit`.
			popEnv("BOT_PERMIT_FILE");
			popEnv("BOOT_PERMIT");
			const rawGeneration = popEnv("BOT_GENERATION");
			generation = rawGeneration ? (JSON.parse(rawGeneration) as GenerationHeader) : null;
		} else {
			const permitFilePath = popEnv("BOT_PERMIT_FILE") ?? join(unitRoot, ".permit");
			const expectedPermit = popEnv("BOOT_PERMIT");
			if (!expectedPermit) {
				throw new Error("missing BOOT_PERMIT");
			}
			popEnv("BOT_GENERATION");
			generation = validateBootPermitAndAdvance(unitRoot, expectedPermit, permitFilePath);
		}

		const bootSession = popEnv("BOT_SESSION") ?? "";
		const internalAuthToken = popEnv("DEER_FLOW_INTERNAL_AUTH_TOKEN") ?? "";
		if (!bootSession || !internalAuthToken) {
			throw new Error("missing BOT_SESSION or DEER_FLOW_INTERNAL_AUTH_TOKEN");
		}

		const displayName = popEnv("BOT_DISPLAY_NAME") ?? "Heron";
		const instructions = popEnv("BOT_INSTRUCTIONS") ?? "";
		const rawPolicy = popEnv("BOT_POLICY");
		const policy: BotPolicy | null = rawPolicy ? (JSON.parse(rawPolicy) as BotPolicy) : null;
		const rawSkillText = popEnv("BOT_SKILL_TEXT");
		const skillText: Record<string, string> = rawSkillText
			? (JSON.parse(rawSkillText) as Record<string, string>)
			: {};

		const brokers: BrokeredEndpoints = {
			writeUrl: popEnv("WRITE_URL")?.trim() || undefined,
			writeKey: popEnv("WRITE_KEY")?.trim() || undefined,
			cellUrl: popEnv("CELL_URL")?.trim() || undefined,
			cellKey: popEnv("CELL_KEY")?.trim() || undefined,
			memoryUrl: popEnv("MEMORY_URL")?.trim() || undefined,
			memoryKey: popEnv("MEMORY_KEY")?.trim() || undefined,
			modelUrl: popEnv("MODEL_URL")?.trim() || undefined,
			modelKey: popEnv("MODEL_KEY")?.trim() || undefined,
			modelName: popEnv("MODEL_NAME")?.trim() || undefined,
			unitScope: popEnv("BOT_UNIT_SCOPE")?.trim() || basename(unitRoot),
			ovOwnerId: popEnv("BOT_OV_OWNER_ID")?.trim() || "default",
			ovTenantId: popEnv("BOT_OV_TENANT_ID")?.trim() || null,
		};

		const allowOfflineFixture = popEnv("BOT_PI_ALLOW_OFFLINE_FIXTURE") === "1";

		const rawSyncOverride = popEnv("BOT_PI_SQLITE_SYNCHRONOUS")?.trim().toUpperCase();
		const sqliteSynchronous: SynchronousMode =
			rawSyncOverride === "NORMAL" || rawSyncOverride === "OFF" || rawSyncOverride === "EXTRA"
				? rawSyncOverride
				: "FULL";

		process.env.HOME = unitRoot;
		process.env.DEER_FLOW_HOME = join(unitRoot, "home");

		let bindHost = rawHost;
		if (bindHost === "container") {
			const resolved = await lookup(hostname());
			bindHost = resolved.address;
		}

		const running = await startSidecarServer({
			host: bindHost,
			port: rawPort,
			unitRoot,
			bootSession,
			internalAuthToken,
			generation,
			persona: {
				displayName,
				instructions,
				policy,
				skillText,
			},
			brokers,
			sqliteSynchronous,
			allowOfflineFixture,
			writerLock,
		});

		let shuttingDown = false;
		const shutdown = async (): Promise<void> => {
			if (shuttingDown) return;
			shuttingDown = true;
			try {
				await running.close();
			} finally {
				process.exit(0);
			}
		};

		process.on("SIGTERM", () => {
			void shutdown();
		});
		process.on("SIGINT", () => {
			void shutdown();
		});
	} catch (err) {
		await writerLock.release().catch(() => {});
		throw err;
	}
}

const isEntrypoint =
	process.argv[1] !== undefined && resolve(fileURLToPath(import.meta.url)) === resolve(process.argv[1]);

if (isEntrypoint) {
	main().catch((err) => {
		console.error(err instanceof Error ? err.message : String(err));
		process.exit(1);
	});
}
