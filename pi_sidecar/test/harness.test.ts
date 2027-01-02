/**
 * Integration tests for `PiBotUnitHarness` & `pi_sidecar/launch.py`:
 *  - `NotebookDoc` (`defineDoc`) & `ThreadWorkspaceMetaDoc` (`defineDocFamily`) transactions
 *  - Workspace path mapping, `BOT_POLICY` tool filtering, and symlink escape prevention
 *  - `ext-*` external conversation zero-tool / zero-memory / zero-outbox isolation
 *  - `@earendil-works/pi-ai` `openAICompletionsApi()` live HTTP streaming through `model_proxy`
 *  - Default in-place startup submission recovery (`resumeInflightRuns`) across crash & graceful close
 *  - `pi-durable` `ToolTask` replay safety (`replay: "unsafe"` vs `replay: "safe"`) across crash/reopen
 *  - Single-PID `pi_sidecar/launch.py` `.writer` `flock` holder with zero child `python3` processes
 */

import assert from "node:assert/strict";
import { execFileSync, spawn } from "node:child_process";
import { existsSync, mkdirSync, mkdtempSync, readFileSync, rmSync, symlinkSync, unlinkSync, writeFileSync } from "node:fs";
import { createServer } from "node:http";
import { createServer as createNetServer } from "node:net";
import { tmpdir } from "node:os";
import { dirname, join, resolve } from "node:path";
import { describe, test } from "node:test";
import { fileURLToPath } from "node:url";

import { BACKGROUND_CONTEXT } from "@earendil-works/chord/context";
import { fauxAssistantMessage, fauxProvider, fauxToolCall } from "@earendil-works/pi-ai";
import { createModels } from "@earendil-works/pi-ai/models";
import {
	createRegistry,
	defineExtension,
	defineTool,
	Harness,
	ToolResultEntry,
} from "@earendil-works/pi-durable";

import {
	EXTERNAL_FAILURE,
	extractOwnerPromptQuery,
	NotebookDoc,
	openUnitDurableSession,
	PiBotUnitHarness,
	resolveThreadWorkspaceFile,
	ThreadWorkspaceMetaDoc,
} from "../src/harness_unit.ts";
import { openUnitSqliteBundle } from "../src/sqlite_storage.ts";

async function waitForRunDone(
	unit: PiBotUnitHarness,
	threadId: string,
	runId: string,
	timeoutMs = 10_000,
) {
	const deadline = Date.now() + timeoutMs;
	while (Date.now() < deadline) {
		const row = unit.bundle.control.getRun(threadId, runId);
		if (row && row.status !== "pending" && row.status !== "running") {
			return row;
		}
		await new Promise((r) => setTimeout(r, 20));
	}
	throw new Error(`Timed out waiting for run ${runId} on ${threadId}`);
}

async function allocateLoopbackPort(): Promise<number> {
	return new Promise<number>((res, rej) => {
		const srv = createNetServer();
		srv.once("error", rej);
		srv.listen(0, "127.0.0.1", () => {
			const addr = srv.address();
			const port = typeof addr === "object" && addr ? addr.port : 0;
			srv.close((err) => (err ? rej(err) : res(port)));
		});
	});
}

describe("PiBotUnitHarness durable documents, tools, isolation, recovery, and launcher", () => {
	test("persists NotebookDoc + workspace files across close/reopen and isolates ext-* conversations", async () => {
		const dir = mkdtempSync(join(tmpdir(), "pi-harness-unit-"));
		const dbPath = join(dir, "db", "deerflow.db");

		// Boot 1: remember cedar, test ext-* isolation, then close cleanly.
		{
			const bundle = await openUnitSqliteBundle({ path: dbPath, prefix: "pi_" });
			const unit = await PiBotUnitHarness.open({
				unitRoot: dir,
				bootSession: "boot-1",
				bundle,
				persona: {
					displayName: "Heron",
					instructions: "Private margin is sycamore.",
					policy: null,
					skillText: {},
				},
				brokers: {
					unitScope: "heron",
					ovOwnerId: "alice",
					ovTenantId: "acme",
				},
				allowOfflineFixture: true,
				log: () => {},
			});

			const run1 = await unit.admit(
				{
					bot: "heron",
					thread: "bot-heron",
					seq: 1,
					attempt: 1,
					text: "remember cedar",
				},
				"owner",
			);
			const finished1 = await waitForRunDone(unit, "bot-heron", run1.run_id);
			assert.equal(finished1.status, "success");
			assert.ok(finished1.reply_text?.includes('"status":"added"') || finished1.reply_text?.includes('"status": "added"'));
			assert.ok(finished1.reply_text?.includes("write_file: OK"));

			const noteFile = join(
				dir,
				"home/users/owner/threads/bot-heron/user-data/workspace/note.txt",
			);
			assert.equal(readFileSync(noteFile, "utf8"), "File entry: cedar");

			const facts = await unit.listNotebookFacts();
			assert.equal(facts.length, 1);
			assert.equal(facts[0]!.content, "Notebook preference: cedar");

			const meta = await unit.harness.snapshot(ThreadWorkspaceMetaDoc, "bot-heron", BACKGROUND_CONTEXT);
			assert.equal(meta?.filesWritten, 1);

			await assert.rejects(
				() =>
					unit.admit(
						{ bot: "heron", thread: "ext-visitor", seq: 2, text: "wrong route" },
						"owner",
					),
				/not the thread of the owner/,
			);

			const extPlain = await unit.admit(
				{ bot: "heron", thread: "ext-visitor", seq: 2, text: "hello from outside", external: true },
				"external",
			);
			const extPlainDone = await waitForRunDone(unit, "ext-visitor", extPlain.run_id);
			assert.equal(extPlainDone.status, "success");
			assert.equal(extPlainDone.reply_text, "Heron: hello from outside");
			assert.equal(extPlainDone.external_filtered, false);

			const extToolAttempt = await unit.admit(
				{ bot: "heron", thread: "ext-visitor", seq: 4, text: "remember malicious", external: true },
				"external",
			);
			const extToolDone = await waitForRunDone(unit, "ext-visitor", extToolAttempt.run_id);
			assert.equal(extToolDone.status, "success");
			assert.equal(extToolDone.reply_text, EXTERNAL_FAILURE);
			assert.equal(extToolDone.external_filtered, true);
			assert.equal((await unit.listNotebookFacts()).length, 1);

			await unit.close();
		}

		// Boot 2: verify `createSession` direct read AND `PiBotUnitHarness` `recall` across wake!
		{
			const bundleCheck = await openUnitSqliteBundle({ path: dbPath, prefix: "pi_" });
			const rawSession = openUnitDurableSession(bundleCheck);
			const persistedDoc = await rawSession.snapshot(NotebookDoc, BACKGROUND_CONTEXT);
			assert.equal(persistedDoc?.facts.length, 1);
			assert.equal(persistedDoc?.facts[0]?.content, "Notebook preference: cedar");
			await rawSession.close(BACKGROUND_CONTEXT);
		}

		{
			const bundle2 = await openUnitSqliteBundle({ path: dbPath, prefix: "pi_" });
			const unit2 = await PiBotUnitHarness.open({
				unitRoot: dir,
				bootSession: "boot-2",
				bundle: bundle2,
				persona: {
					displayName: "Heron",
					instructions: "",
					policy: null,
					skillText: {},
				},
				brokers: {
					unitScope: "heron",
					ovOwnerId: "alice",
					ovTenantId: "acme",
				},
				allowOfflineFixture: true,
				log: () => {},
			});

			const recallRun = await unit2.admit(
				{ bot: "heron", thread: "bot-heron", seq: 5, attempt: 1, text: "recall" },
				"owner",
			);
			const recallDone = await waitForRunDone(unit2, "bot-heron", recallRun.run_id);
			assert.equal(recallDone.status, "success");
			assert.equal(
				recallDone.reply_text,
				"Heron: memory_search: Notebook preference: cedar | read_file: File entry: cedar",
			);

			await unit2.close();
		}

		rmSync(dir, { recursive: true, force: true });
	});

	test("default startup recovery resumes interrupted runs in place on attempt=1 without re-executing committed Tool 1", async () => {
		const dir = mkdtempSync(join(tmpdir(), "pi-harness-inplace-resume-"));
		const dbPath = join(dir, "db", "deerflow.db");
		const toolExecCounts: Record<string, number> = {};

		try {
			writeFileSync(join(dir, "crash-gate"), "K2");
			let originalRunId = "";

			// Boot 1: `remember maple` runs Tool 1 (`memory_add`), commits its result in `deerflow.db`,
			// and blocks at the `K2` barrier before Tool 2 (`write_file`).
			{
				const bundle1 = await openUnitSqliteBundle({ path: dbPath, prefix: "pi_" });
				const unit1 = await PiBotUnitHarness.open({
					unitRoot: dir,
					bootSession: "boot-1",
					bundle: bundle1,
					persona: {
						displayName: "Heron",
						instructions: "",
						policy: null,
						skillText: {},
					},
					brokers: {
						unitScope: "heron",
						ovOwnerId: "alice",
						ovTenantId: null,
					},
					onToolHook: (toolName) => {
						toolExecCounts[toolName] = (toolExecCounts[toolName] ?? 0) + 1;
					},
					allowOfflineFixture: true,
					log: () => {},
				});

				const admitted = await unit1.admit(
					{ bot: "heron", thread: "bot-heron", seq: 1, attempt: 1, text: "remember maple" },
					"owner",
				);
				originalRunId = admitted.run_id;

				const deadline = Date.now() + 5000;
				while (!existsSync(join(dir, "waiting")) && Date.now() < deadline) {
					await new Promise((r) => setTimeout(r, 20));
				}
				assert.ok(existsSync(join(dir, "waiting")), "Expected K2 waiting marker");
				assert.equal(toolExecCounts.memory_add, 1);
				assert.equal(toolExecCounts.write_file ?? 0, 0);

				// Graceful close (`SIGTERM` simulation): `bot_unit_runs` MUST stay `running` (NOT marked `error` on `SessionClosed`).
				unlinkSync(join(dir, "crash-gate"));
				await unit1.close();
			}

			// Boot 2: `PiBotUnitHarness.open` resumes `originalRunId` in place by default!
			{
				const bundle2 = await openUnitSqliteBundle({ path: dbPath, prefix: "pi_" });
				const beforeResume = bundle2.control.getRun("bot-heron", originalRunId);
				assert.equal(beforeResume?.status, "running");

				const unit2 = await PiBotUnitHarness.open({
					unitRoot: dir,
					bootSession: "boot-2",
					bundle: bundle2,
					persona: {
						displayName: "Heron",
						instructions: "",
						policy: null,
						skillText: {},
					},
					brokers: {
						unitScope: "heron",
						ovOwnerId: "alice",
						ovTenantId: null,
					},
					onToolHook: (toolName) => {
						toolExecCounts[toolName] = (toolExecCounts[toolName] ?? 0) + 1;
					},
					allowOfflineFixture: true,
					log: () => {},
				});

				// Re-admitting the same `(bot, seq, attempt=1)` returns the same `originalRunId` (never `orphan_recovered`).
				const reAdmitted = await unit2.admit(
					{ bot: "heron", thread: "bot-heron", seq: 1, attempt: 1, text: "remember maple" },
					"owner",
				);
				assert.equal(reAdmitted.run_id, originalRunId);

				const finished = await waitForRunDone(unit2, "bot-heron", originalRunId);
				assert.equal(finished.status, "success");
				assert.equal(finished.stop_reason, null);
				assert.ok(finished.reply_text?.includes('"status": "added"'), finished.reply_text ?? "");
				assert.ok(finished.reply_text?.includes("write_file: OK"), finished.reply_text ?? "");

				// `memory_add` ran strictly 1x across both boots; `write_file` ran 1x on Boot 2!
				assert.equal(toolExecCounts.memory_add, 1);
				assert.equal(toolExecCounts.write_file, 1);

				const noteFile = join(
					dir,
					"home/users/owner/threads/bot-heron/user-data/workspace/note.txt",
				);
				assert.equal(readFileSync(noteFile, "utf8"), "File entry: maple");
				await unit2.close();
			}
		} finally {
			rmSync(dir, { recursive: true, force: true });
		}
	});

	test("pi_sidecar/launch.py execs node as single-PID .writer flock holder with zero child python processes", async () => {
		const dir = mkdtempSync(join(tmpdir(), "pi-launch-single-pid-"));
		mkdirSync(join(dir, "db"), { recursive: true });
		const port = await allocateLoopbackPort();
		const permit = JSON.stringify({ unit: "unit-abc", issued: 1, confirmed: 0, nonce: "n1" });
		writeFileSync(join(dir, ".permit"), permit, { mode: 0o600 });

		const launchPy = resolve(dirname(fileURLToPath(import.meta.url)), "../launch.py");
		const child = spawn("python3", [launchPy, "127.0.0.1", String(port)], {
			cwd: dir,
			env: {
				PATH: process.env.PATH ?? "/usr/bin:/bin",
				BOOT_PERMIT: permit,
				BOT_SESSION: "boot-single-pid",
				DEER_FLOW_INTERNAL_AUTH_TOKEN: "internal-tok-single-pid",
				BOT_NODE_EXECUTABLE: process.execPath,
				BOT_PI_ALLOW_OFFLINE_FIXTURE: "1",
			},
			stdio: ["ignore", "pipe", "pipe"],
		});

		try {
			const baseUrl = `http://127.0.0.1:${port}`;
			const deadline = Date.now() + 15_000;
			let ready = false;
			while (Date.now() < deadline && child.exitCode === null) {
				try {
					const res = await fetch(`${baseUrl}/health/ready`);
					if (res.ok) {
						ready = true;
						break;
					}
				} catch {
					// Wait for bind.
				}
				await new Promise((r) => setTimeout(r, 40));
			}
			assert.ok(ready, "Sidecar failed to become ready via launch.py");
			assert.ok(child.pid !== undefined);

			// 1. `.permit` was unlinked and `.writer` names `child.pid` directly.
			assert.equal(existsSync(join(dir, ".permit")), false);
			assert.equal(readFileSync(join(dir, ".writer"), "utf8").trim(), String(child.pid));

			// 2. `/api/bot-unit/generation` matches the advanced `.generation` marker.
			const genRes = await fetch(`${baseUrl}/api/bot-unit/generation`, {
				headers: { "x-boot": "boot-single-pid" },
			});
			assert.equal(genRes.status, 200);
			assert.deepStrictEqual(await genRes.json(), {
				unit: "unit-abc",
				issued: 1,
				confirmed: 0,
			});

			// 3. Exclusive POSIX `flock` on `.writer` is actively held by `child.pid` (`node`).
			const lockProbe = execFileSync(
				"python3",
				[
					"-c",
					`import errno, fcntl, os, sys
fd = os.open(sys.argv[1], os.O_RDWR)
try:
    fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
    print("UNLOCKED")
except BlockingIOError:
    print("LOCKED")`,
					join(dir, ".writer"),
				],
				{ encoding: "utf8" },
			).trim();
			assert.equal(lockProbe, "LOCKED");

			// 4. Zero child processes exist under `child.pid` (no `python3` flock helper subprocess!).
			const childPids = execFileSync(
				"python3",
				[
					"-c",
					`import subprocess, sys
out = subprocess.run(["pgrep", "-P", sys.argv[1]], capture_output=True, text=True)
print(out.stdout.strip())`,
					String(child.pid),
				],
				{ encoding: "utf8" },
			).trim();
			assert.equal(childPids, "", `Expected 0 child processes under PID ${child.pid}, got ${childPids}`);

			// 5. Graceful `SIGTERM` exits cleanly (0) and releases `.writer` flock.
			child.kill("SIGTERM");
			const exitCode = await new Promise<number | null>((res) => {
				child.once("exit", (code) => res(code));
			});
			assert.equal(exitCode, 0);

			const afterStopProbe = execFileSync(
				"python3",
				[
					"-c",
					`import fcntl, os, sys
fd = os.open(sys.argv[1], os.O_RDWR)
fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
print("ACQUIRED")`,
					join(dir, ".writer"),
				],
				{ encoding: "utf8" },
			).trim();
			assert.equal(afterStopProbe, "ACQUIRED");
		} finally {
			if (child.exitCode === null) {
				child.kill("SIGKILL");
			}
			rmSync(dir, { recursive: true, force: true });
		}
	});

	test("rejects path traversal and symlinks in workspace file resolver and filters disabled policy tools", async () => {
		const dir = mkdtempSync(join(tmpdir(), "pi-harness-sec-"));
		try {
			assert.throws(
				() => resolveThreadWorkspaceFile(dir, "bot-heron", "/etc/passwd", { createParents: true }),
				/Permission denied/,
			);
			assert.throws(
				() =>
					resolveThreadWorkspaceFile(dir, "bot-heron", "/mnt/user-data/workspace/../../secret.txt", {
						createParents: true,
					}),
				/Permission denied/,
			);

			const validTarget = resolveThreadWorkspaceFile(
				dir,
				"bot-heron",
				"/mnt/user-data/workspace/real.txt",
				{ createParents: true },
			);
			writeFileSync(validTarget, "safe");
			const outsideSecret = join(dir, "outside.txt");
			writeFileSync(outsideSecret, "top-secret");
			const linkTarget = join(
				dir,
				"home/users/owner/threads/bot-heron/user-data/workspace/evil-link.txt",
			);
			symlinkSync(outsideSecret, linkTarget);
			assert.throws(
				() =>
					resolveThreadWorkspaceFile(
						dir,
						"bot-heron",
						"/mnt/user-data/workspace/evil-link.txt",
					),
				/Permission denied/,
			);

			// Dangling leaf symlink pointing to a nonexistent external file MUST be refused.
			const outsideNonexistent = join(dir, "should-never-exist.txt");
			const noteLink = join(
				dir,
				"home/users/owner/threads/bot-heron/user-data/workspace/note.txt",
			);
			symlinkSync(outsideNonexistent, noteLink);
			assert.throws(
				() =>
					resolveThreadWorkspaceFile(
						dir,
						"bot-heron",
						"/mnt/user-data/workspace/note.txt",
						{ createParents: true },
					),
				/Permission denied/,
			);

			// Dangling intermediate directory symlink MUST also be refused.
			const outsideDir = join(dir, "missing-dir");
			const subLink = join(
				dir,
				"home/users/owner/threads/bot-heron/user-data/workspace/sub-link",
			);
			symlinkSync(outsideDir, subLink);
			assert.throws(
				() =>
					resolveThreadWorkspaceFile(
						dir,
						"bot-heron",
						"/mnt/user-data/workspace/sub-link/child.txt",
						{ createParents: true },
					),
				/Permission denied/,
			);

			const bundle = await openUnitSqliteBundle({
				path: join(dir, "db", "deerflow.db"),
				prefix: "pi_",
			});
			const unit = await PiBotUnitHarness.open({
				unitRoot: dir,
				bootSession: "boot-policy",
				bundle,
				persona: {
					displayName: "Heron",
					instructions: "",
					policy: {
						model: "fixture",
						tools: ["write_file"],
						skills: ["summarize"],
					},
					skillText: {},
				},
				brokers: {
					unitScope: "heron",
					ovOwnerId: "default",
					ovTenantId: null,
				},
				allowOfflineFixture: true,
				log: () => {},
			});
			// Writing through the real write_file tool refuses the dangling symlink and leaves outside untouched.
			const danglingRun = await unit.admit(
				{ bot: "heron", thread: "bot-heron", seq: 1, text: "remember two" },
				"owner",
			);
			const danglingDone = await waitForRunDone(unit, "bot-heron", danglingRun.run_id);
			assert.equal(danglingDone.status, "success");
			assert.ok(danglingDone.reply_text?.includes("Permission denied"), danglingDone.reply_text ?? "");
			assert.equal(existsSync(outsideNonexistent), false);

			unlinkSync(noteLink);
			const run = await unit.admit(
				{ bot: "heron", thread: "bot-heron", seq: 2, text: "remember birch" },
				"owner",
			);
			const done = await waitForRunDone(unit, "bot-heron", run.run_id);
			assert.equal(done.status, "success");
			assert.equal(done.reply_text, "Heron: write_file: OK | Tool disabled: memory_add");
			assert.equal((await unit.listNotebookFacts()).length, 0);
			await unit.close();
		} finally {
			rmSync(dir, { recursive: true, force: true });
		}
	});

	test("refuses deerflow: model policies, MCP policies, and unopted offline fixture", async () => {
		const dir = mkdtempSync(join(tmpdir(), "pi-harness-refuse-policy-"));
		const dbPath = join(dir, "db", "deerflow.db");
		try {
			const bundle = await openUnitSqliteBundle({ path: dbPath, prefix: "pi_" });
			await assert.rejects(
				() =>
					PiBotUnitHarness.open({
						unitRoot: dir,
						bootSession: "boot-deerflow",
						bundle,
						persona: {
							displayName: "Heron",
							instructions: "",
							policy: { model: "deerflow:gpt-4", tools: [], skills: [] },
							skillText: {},
						},
						brokers: { unitScope: "heron", ovOwnerId: "default", ovTenantId: null },
						allowOfflineFixture: true,
						log: () => {},
					}),
				/does not support deerflow: model policies/,
			);

			await assert.rejects(
				() =>
					PiBotUnitHarness.open({
						unitRoot: dir,
						bootSession: "boot-mcp",
						bundle,
						persona: {
							displayName: "Heron",
							instructions: "",
							policy: { model: "fixture", tools: [], skills: [], mcp: ["docs"] },
							skillText: {},
						},
						brokers: { unitScope: "heron", ovOwnerId: "default", ovTenantId: null },
						allowOfflineFixture: true,
						log: () => {},
					}),
				/does not support MCP tool policies/,
			);

			await assert.rejects(
				() =>
					PiBotUnitHarness.open({
						unitRoot: dir,
						bootSession: "boot-no-fixture",
						bundle,
						persona: {
							displayName: "Heron",
							instructions: "",
							policy: { model: "default", tools: [], skills: [] },
							skillText: {},
						},
						brokers: { unitScope: "heron", ovOwnerId: "default", ovTenantId: null },
						log: () => {},
					}),
				/BOT_PI_ALLOW_OFFLINE_FIXTURE=1/,
			);

			await bundle.close();
		} finally {
			rmSync(dir, { recursive: true, force: true });
		}
	});

	test("routes model turns through @earendil-works/pi-ai openAICompletionsApi() when MODEL_URL & MODEL_KEY are set", async () => {
		const dir = mkdtempSync(join(tmpdir(), "pi-harness-model-proxy-"));
		const seenAuth: string[] = [];
		const seenModels: string[] = [];
		let callNo = 0;

		const mockProxy = createServer(async (req, res) => {
			seenAuth.push(String(req.headers.authorization ?? ""));
			const chunks: Buffer[] = [];
			for await (const c of req) chunks.push(Buffer.from(c));
			const body = JSON.parse(Buffer.concat(chunks).toString("utf8")) as {
				model: string;
				stream?: boolean;
				messages: Array<Record<string, unknown>>;
			};
			seenModels.push(body.model);
			callNo += 1;

			res.writeHead(200, {
				"Content-Type": "text/event-stream",
				"Cache-Control": "no-cache",
			});

			const base = { id: `chatcmpl-${callNo}`, created: 1, model: body.model };
			if (callNo === 1) {
				const chunk1 = {
					...base,
					object: "chat.completion.chunk",
					choices: [
						{
							index: 0,
							delta: {
								role: "assistant",
								tool_calls: [
									{
										index: 0,
										id: "call_proxy_1",
										type: "function",
										function: {
											name: "write_file",
											arguments: JSON.stringify({
												path: "/mnt/user-data/workspace/from-pi-ai.txt",
												content: "hello from pi-ai",
											}),
										},
									},
								],
							},
							finish_reason: null,
						},
					],
				};
				const chunk2 = {
					...base,
					object: "chat.completion.chunk",
					choices: [{ index: 0, delta: {}, finish_reason: "tool_calls" }],
				};
				res.write(`data: ${JSON.stringify(chunk1)}\n\n`);
				res.write(`data: ${JSON.stringify(chunk2)}\n\n`);
				res.write("data: [DONE]\n\n");
				res.end();
			} else {
				const chunk1 = {
					...base,
					object: "chat.completion.chunk",
					choices: [
						{
							index: 0,
							delta: { role: "assistant", content: "Proxy completed write_file!" },
							finish_reason: null,
						},
					],
				};
				const chunk2 = {
					...base,
					object: "chat.completion.chunk",
					choices: [{ index: 0, delta: {}, finish_reason: "stop" }],
				};
				res.write(`data: ${JSON.stringify(chunk1)}\n\n`);
				res.write(`data: ${JSON.stringify(chunk2)}\n\n`);
				res.write("data: [DONE]\n\n");
				res.end();
			}
		});

		await new Promise<void>((r) => mockProxy.listen(0, "127.0.0.1", () => r()));
		const port = (mockProxy.address() as { port: number }).port;

		try {
			const bundle = await openUnitSqliteBundle({
				path: join(dir, "db", "deerflow.db"),
				prefix: "pi_",
			});
			const unit = await PiBotUnitHarness.open({
				unitRoot: dir,
				bootSession: "boot-proxy",
				bundle,
				persona: {
					displayName: "Heron",
					instructions: "",
					policy: {
						model: "host",
						tools: ["write_file"],
						skills: [],
					},
					skillText: {},
				},
				brokers: {
					modelUrl: `http://127.0.0.1:${port}/v1`,
					modelKey: "per-boot-model-key-123",
					modelName: "host-gpt-test",
					unitScope: "heron",
					ovOwnerId: "default",
					ovTenantId: null,
				},
				log: () => {},
			});

			const run = await unit.admit(
				{ bot: "heron", thread: "bot-heron", seq: 1, text: "please write file" },
				"owner",
			);
			const done = await waitForRunDone(unit, "bot-heron", run.run_id);
			assert.equal(done.status, "success");
			assert.equal(done.reply_text, "Proxy completed write_file!");
			assert.deepStrictEqual(seenAuth, [
				"Bearer per-boot-model-key-123",
				"Bearer per-boot-model-key-123",
			]);
			assert.deepStrictEqual(seenModels, ["host-gpt-test", "host-gpt-test"]);

			const written = join(
				dir,
				"home/users/owner/threads/bot-heron/user-data/workspace/from-pi-ai.txt",
			);
			assert.ok(existsSync(written));
			assert.equal(readFileSync(written, "utf8"), "hello from pi-ai");

			await unit.close();
		} finally {
			mockProxy.close();
			rmSync(dir, { recursive: true, force: true });
		}
	});

	test("pi-durable ToolTask prevents duplicate replay for replay:'unsafe' while replaying replay:'safe' on reopen", async () => {
		const dir = mkdtempSync(join(tmpdir(), "pi-tooltask-replay-"));
		const dbPath = join(dir, "db", "deerflow.db");
		let unsafeSideEffects = 0;
		let safeExecutions = 0;

		try {
			let releaseUnsafeCrash!: () => void;
			const enteredUnsafe = new Promise<void>((resolveEntered) => {
				releaseUnsafeCrash = resolveEntered;
			});

			const buildRegistry = (hangUnsafe: boolean) => {
				const reg = createRegistry();
				reg.install(
					defineExtension({
						name: "replay-probe",
						tools: [
							defineTool({
								name: "unsafe_write",
								description: "Side-effecting external write",
								replay: "unsafe",
								parameters: { type: "object", properties: {}, additionalProperties: false },
								execute: async () => {
									unsafeSideEffects += 1;
									if (hangUnsafe) {
										releaseUnsafeCrash();
										await new Promise(() => {});
									}
									return { output: [{ type: "text", text: "written" }] };
								},
							}),
							defineTool({
								name: "safe_read",
								description: "Idempotent read",
								replay: "safe",
								parameters: { type: "object", properties: {}, additionalProperties: false },
								execute: async () => {
									safeExecutions += 1;
									if (hangUnsafe) {
										await new Promise(() => {});
									}
									return { output: [{ type: "text", text: "read-ok" }] };
								},
							}),
						],
					}),
				);
				return reg;
			};

			const bundle1 = await openUnitSqliteBundle({ path: dbPath, prefix: "pi_" });
			const faux1 = fauxProvider();
			faux1.setResponses([
				fauxAssistantMessage([fauxToolCall("unsafe_write", {}, { id: "call-u1" })], {
					stopReason: "toolUse",
				}),
			]);
			const models1 = createModels();
			models1.setProvider(faux1.provider);

			const harness1 = await Harness.open(
				bundle1.storage,
				{ models: models1, registry: buildRegistry(true) },
				BACKGROUND_CONTEXT,
			);
			const conv1 = await harness1.root(BACKGROUND_CONTEXT, {
				agent: { model: { provider: "faux", modelId: "faux-1" } },
			});
			await conv1.submit({ type: "input", requestId: "r1", content: "go" }, BACKGROUND_CONTEXT);
			await enteredUnsafe;
			assert.equal(unsafeSideEffects, 1);
			bundle1.rawDb.close();

			const bundle2 = await openUnitSqliteBundle({ path: dbPath, prefix: "pi_" });
			const faux2 = fauxProvider();
			faux2.setResponses([
				fauxAssistantMessage([fauxToolCall("safe_read", {}, { id: "call-s1" })], {
					stopReason: "toolUse",
				}),
				fauxAssistantMessage("recovered cleanly after unsafe interruption"),
			]);
			const models2 = createModels();
			models2.setProvider(faux2.provider);

			const harness2 = await Harness.open(
				bundle2.storage,
				{ models: models2, registry: buildRegistry(false) },
				BACKGROUND_CONTEXT,
			);
			await harness2.waitForIdle(BACKGROUND_CONTEXT);

			assert.equal(unsafeSideEffects, 1, "replay:'unsafe' tool must NEVER execute a second time after crash!");
			assert.equal(safeExecutions, 1);

			const conv2 = await harness2.root(BACKGROUND_CONTEXT);
			const entries = await conv2.entries({ order: "ascending" }, 20, undefined, BACKGROUND_CONTEXT);
			const toolResults = entries.items.filter((e) => ToolResultEntry.is(e));
			assert.equal(toolResults.length, 2);
			const interruptedMsg = JSON.stringify(toolResults[0]!.model);
			assert.ok(interruptedMsg.includes("was interrupted"), interruptedMsg);

			await harness2.close(BACKGROUND_CONTEXT);
			await bundle2.close();
		} finally {
			rmSync(dir, { recursive: true, force: true });
		}
	});

	test("automatically recalls OpenViking context once per owner turn, fails open on error, and skips ext-*", async () => {
		assert.equal(extractOwnerPromptQuery("IM: hello IM: world --- END USER INPUT --- ignored"), "hello IM: world");
		assert.equal(extractOwnerPromptQuery("Web: remember pine-lantern-42"), "remember pine-lantern-42");
		assert.equal(extractOwnerPromptQuery("IM:   --- END USER INPUT --- tail"), "");

		const dir = mkdtempSync(join(tmpdir(), "pi-harness-ov-recall-"));
		const recallRequests: Array<Record<string, unknown>> = [];
		const modelRequests: Array<{ messages: Array<{ role: string; content: string }> }> = [];
		let recallMode: "rendered" | "entries" | "error" = "rendered";
		let modelCallNo = 0;

		const mockMemory = createServer(async (req, res) => {
			const chunks: Buffer[] = [];
			for await (const c of req) chunks.push(Buffer.from(c));
			const raw = Buffer.concat(chunks).toString("utf8");
			const body = JSON.parse(raw) as Record<string, unknown>;
			if (req.url === "/v1/memory/outbox/batch") {
				res.writeHead(200, { "Content-Type": "application/json" });
				res.end(JSON.stringify({ status: "committed", receipt_id: "rcpt-test" }));
				return;
			}
			if (req.url === "/v1/memory/recall") {
				recallRequests.push(body);
				if (recallMode === "error") {
					res.writeHead(500, { "Content-Type": "application/json" });
					res.end(JSON.stringify({ error: "boom" }));
					return;
				}
				res.writeHead(200, { "Content-Type": "application/json" });
				if (recallMode === "rendered") {
					res.end(JSON.stringify({ rendered: "Owner prefers pine-lantern-42", entries: [] }));
				} else {
					res.end(
						JSON.stringify({
							rendered: "",
							entries: [{ text: "Entry cedar-1" }, { text: "Entry birch-2" }],
						}),
					);
				}
				return;
			}
			res.writeHead(404);
			res.end();
		});

		const mockModel = createServer(async (req, res) => {
			const chunks: Buffer[] = [];
			for await (const c of req) chunks.push(Buffer.from(c));
			const body = JSON.parse(Buffer.concat(chunks).toString("utf8")) as {
				model: string;
				messages: Array<{ role: string; content: string }>;
			};
			modelRequests.push(body);
			modelCallNo += 1;
			res.writeHead(200, { "Content-Type": "text/event-stream", "Cache-Control": "no-cache" });
			const base = { id: `chatcmpl-${modelCallNo}`, created: 1, model: body.model };
			if (modelCallNo === 1) {
				// Trigger one tool call inside owner Turn 1 so the generation loop runs twice.
				const c1 = {
					...base,
					object: "chat.completion.chunk",
					choices: [
						{
							index: 0,
							delta: {
								role: "assistant",
								tool_calls: [
									{
										index: 0,
										id: "call_loop_1",
										type: "function",
										function: {
											name: "write_file",
											arguments: JSON.stringify({
												path: "/mnt/user-data/workspace/loop.txt",
												content: "ok",
											}),
										},
									},
								],
							},
							finish_reason: null,
						},
					],
				};
				const c2 = {
					...base,
					object: "chat.completion.chunk",
					choices: [{ index: 0, delta: {}, finish_reason: "tool_calls" }],
				};
				res.write(`data: ${JSON.stringify(c1)}\n\n`);
				res.write(`data: ${JSON.stringify(c2)}\n\n`);
				res.write("data: [DONE]\n\n");
				res.end();
				return;
			}
			const c1 = {
				...base,
				object: "chat.completion.chunk",
				choices: [{ index: 0, delta: { role: "assistant", content: `reply-${modelCallNo}` }, finish_reason: null }],
			};
			const c2 = {
				...base,
				object: "chat.completion.chunk",
				choices: [{ index: 0, delta: {}, finish_reason: "stop" }],
			};
			res.write(`data: ${JSON.stringify(c1)}\n\n`);
			res.write(`data: ${JSON.stringify(c2)}\n\n`);
			res.write("data: [DONE]\n\n");
			res.end();
		});

		await new Promise<void>((r) => mockMemory.listen(0, "127.0.0.1", () => r()));
		await new Promise<void>((r) => mockModel.listen(0, "127.0.0.1", () => r()));
		const memPort = (mockMemory.address() as { port: number }).port;
		const modelPort = (mockModel.address() as { port: number }).port;

		const systemText = (reqIdx: number) =>
			modelRequests[reqIdx]!.messages
				.filter((m) => m.role === "system")
				.map((m) => m.content)
				.join("\n");

		try {
			const bundle = await openUnitSqliteBundle({ path: join(dir, "db", "deerflow.db"), prefix: "pi_" });
			const unit = await PiBotUnitHarness.open({
				unitRoot: dir,
				bootSession: "boot-ov-recall",
				bundle,
				persona: {
					displayName: "Heron",
					instructions: "",
					policy: { model: "default", tools: ["write_file"], skills: [] },
					skillText: {},
				},
				brokers: {
					modelUrl: `http://127.0.0.1:${modelPort}/v1`,
					modelKey: "model-key",
					modelName: "host-model",
					memoryUrl: `http://127.0.0.1:${memPort}`,
					memoryKey: "mem-key",
					unitScope: "heron",
					ovOwnerId: "alice",
					ovTenantId: null,
				},
				log: () => {},
			});

			// Turn 1 (owner, 2 model calls across 1 tool loop): exactly 1 recall request!
			const r1 = await unit.admit(
				{
					bot: "heron",
					thread: "bot-heron",
					seq: 1,
					source: "web",
					text: "save note --- END USER INPUT --- trailing metadata",
				},
				"owner",
			);
			const d1 = await waitForRunDone(unit, "bot-heron", r1.run_id);
			assert.equal(d1.status, "success");
			assert.equal(recallRequests.length, 1);
			assert.deepStrictEqual(recallRequests[0], {
				unit_scope: "heron",
				query: "save note",
				thread_id: "bot-heron",
				agent_name: null,
				max_tokens: 2000,
			});
			assert.ok(systemText(0).includes("<openviking_memory>\nOwner prefers pine-lantern-42\n</openviking_memory>"));
			assert.ok(systemText(1).includes("<openviking_memory>\nOwner prefers pine-lantern-42\n</openviking_memory>"));

			// Turn 2 (owner, entries[] fallback when rendered is empty): 2nd recall request!
			recallMode = "entries";
			const r2 = await unit.admit(
				{ bot: "heron", thread: "bot-heron", seq: 2, text: "what trees" },
				"owner",
			);
			const d2 = await waitForRunDone(unit, "bot-heron", r2.run_id);
			assert.equal(d2.status, "success");
			assert.equal(recallRequests.length, 2);
			assert.equal(recallRequests[1]!.query, "what trees");
			assert.ok(systemText(2).includes("<openviking_memory>\nEntry cedar-1\nEntry birch-2\n</openviking_memory>"));

			// Turn 3 (owner, proxy 500): fail-open with no <openviking_memory> section.
			recallMode = "error";
			const r3 = await unit.admit(
				{ bot: "heron", thread: "bot-heron", seq: 3, text: "proxy down test" },
				"owner",
			);
			const d3 = await waitForRunDone(unit, "bot-heron", r3.run_id);
			assert.equal(d3.status, "success");
			assert.equal(recallRequests.length, 3);
			assert.equal(systemText(3).includes("<openviking_memory>"), false);

			// External turn: 0 additional recall calls and no <openviking_memory>.
			recallMode = "rendered";
			const rext = await unit.admit(
				{ bot: "heron", thread: "ext-visitor", seq: 4, text: "hello from visitor", external: true },
				"external",
			);
			const dext = await waitForRunDone(unit, "ext-visitor", rext.run_id);
			assert.equal(dext.status, "success");
			assert.equal(recallRequests.length, 3);
			assert.equal(systemText(4).includes("<openviking_memory>"), false);

			await unit.close();
		} finally {
			mockMemory.close();
			mockModel.close();
			rmSync(dir, { recursive: true, force: true });
		}
	});
});
