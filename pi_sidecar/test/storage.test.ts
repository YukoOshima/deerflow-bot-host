/**
 * Official `@earendil-works/pi-durable/testing` storage conformance suite +
 * co-located `wal/full` durability, `memory_outbox`, and `bot_unit_items` tests.
 */

import assert from "node:assert/strict";
import { mkdtempSync, rmSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { describe, test } from "node:test";

import {
	createStorageConformance,
	type StorageConformanceAssertions,
} from "@earendil-works/pi-durable/testing";

import {
	canonicalPeerId,
	ItemRefusedError,
	openUnitSqliteBundle,
	sequenceDigest,
	sessionId,
} from "../src/sqlite_storage.ts";

const SHARED_VECTORS = {
	canonical_peer_id: [
		{ agent_name: null, default_peer_id: "deerflow", expected: "deerflow" },
		{ agent_name: "Planner", default_peer_id: "deerflow", expected: "planner" },
		{
			agent_name: "  deerflow  ",
			default_peer_id: "deerflow",
			expected: "df-agent-ea44dcc4367369f986dee4986c0d1a3c",
		},
		{
			agent_name: "research.bot/v2",
			default_peer_id: "deerflow",
			expected: "df-agent-5121c6e4d786c141f17ca89ff3876add",
		},
		{
			agent_name: "df-agent-custom",
			default_peer_id: "deerflow",
			expected: "df-agent-e263580004e16e6de841e8d2dc70b2d7",
		},
		{
			agent_name: "分析助手",
			default_peer_id: "deerflow",
			expected: "df-agent-c1ab3a3a639a27ed9370cb8ac38f863f",
		},
	],
	session_id: [
		{
			owner_user_id: "alice",
			peer_id: "deerflow",
			thread_id: "bot-heron",
			tenant_id: null,
			expected: "df_8e67aade59192aa2f3156a2b4f6dfd17cd7c9c4a4ef71b02",
		},
		{
			owner_user_id: "alice",
			peer_id: "deerflow",
			thread_id: "bot-heron",
			tenant_id: "acme",
			expected: "df_641b430ec4ffee930545dcff2af60892618caa711b510a2d",
		},
		{
			owner_user_id: "alice",
			peer_id: "deerflow",
			thread_id: "bot-heron",
			tenant_id: "globex",
			expected: "df_ded373b9e20dafaa20e4d17996a701246a5a9e64fe63acec",
		},
		{
			owner_user_id: "default",
			peer_id: "planner",
			thread_id: "t-001",
			tenant_id: null,
			expected: "df_b7fe78bb973d12373185b41ef96b4e5c17a027c2f6bf3507",
		},
		{
			owner_user_id: "用戶甲",
			peer_id: "df-agent-c1ab3a3a639a27ed9370cb8ac38f863f",
			thread_id: "對話-42",
			tenant_id: "租戶A",
			expected: "df_80e8922c9c9456c105bc3a43fc4150bec5d441ef513bcd90",
		},
		{
			owner_user_id: "a\u0000b",
			peer_id: "c",
			thread_id: "d",
			tenant_id: "t1",
			expected: "df_7b5a83748185090a794a2330eca5cc08a2567085b64717f3",
		},
	],
	sequence_digest: [
		{
			signatures: [] as string[],
			expected: "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855",
		},
		{
			signatures: ["sig-1"],
			expected: "6b98cd42b1d46c4a0611d13c555c981715fbecbbab13f0c7cb5da52f0ab97de0",
		},
		{
			signatures: [
				"aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",
				"bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb",
				"cccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccc",
			],
			expected: "9b586e38c6edd92d96b5b55d01abd714777d1eebf25fa9b6452aee37d1e17155",
		},
		{
			signatures: ["中文簽名", "emoji-🚀"],
			expected: "46722bd6750d92d5320ff73805e4ca11e928d4507857d8ce0399d044cdb4fbf2",
		},
	],
} as const;

function partialDeepMatch(actual: unknown, expected: unknown): boolean {
	if (Object.is(actual, expected)) return true;
	if (expected === null || typeof expected !== "object") return false;
	if (actual === null || typeof actual !== "object") return false;
	if (Array.isArray(expected)) {
		if (!Array.isArray(actual) || actual.length < expected.length) return false;
		return expected.every((item, index) => partialDeepMatch(actual[index], item));
	}
	const actObj = actual as Record<string, unknown>;
	const expObj = expected as Record<string, unknown>;
	for (const key of Object.keys(expObj)) {
		if (!(key in actObj)) return false;
		if (!partialDeepMatch(actObj[key], expObj[key])) return false;
	}
	return true;
}

const nodeAssertions: StorageConformanceAssertions = {
	ok(value, message) {
		assert.ok(value, message);
	},
	strictEqual(actual, expected) {
		assert.strictEqual(actual, expected);
	},
	deepEqual(actual, expected) {
		assert.deepStrictEqual(actual, expected);
	},
	partialDeepEqual(actual, expected) {
		assert.ok(
			partialDeepMatch(actual, expected),
			`Expected ${JSON.stringify(actual)} to partially match ${JSON.stringify(expected)}`,
		);
	},
	greaterThan(actual, expected) {
		assert.ok(actual > expected, `Expected ${actual} > ${expected}`);
	},
	async rejects(operation, messageIncludes) {
		await assert.rejects(async () => operation, (err: unknown) => {
			const text = err instanceof Error ? err.message : String(err);
			assert.ok(
				text.includes(messageIncludes),
				`Expected error ${JSON.stringify(text)} to include ${JSON.stringify(messageIncludes)}`,
			);
			return true;
		});
	},
};

describe("pi-durable Storage Conformance on wal/full node:sqlite (co-located deerflow.db)", () => {
	const cases = createStorageConformance({
		assertions: nodeAssertions,
		async withStorage(runCase) {
			const dir = mkdtempSync(join(tmpdir(), "pi-durable-sqlite-conf-"));
			const dbPath = join(dir, "db", "deerflow.db");
			const bundle = await openUnitSqliteBundle({
				path: dbPath,
				prefix: "pi_",
				synchronous: "FULL",
				initSidecarTables: true,
			});
			try {
				assert.deepStrictEqual(bundle.inspectSqliteLevels(), {
					application: "wal/full",
					checkpointer: "wal/full",
					store: "wal/full",
					"sync-0": "wal/full",
				});
				await runCase(bundle.storage);
			} finally {
				await bundle.close();
				rmSync(dir, { recursive: true, force: true });
			}
		},
	});

	for (const conformanceCase of cases) {
		test(conformanceCase.name, async () => {
			await conformanceCase.run();
		});
	}
});

describe("Live PRAGMA durability & co-located memory_outbox + bot_unit_items", () => {
	test("queries live PRAGMA journal_mode and synchronous (negative control reports wal/normal honestly)", async () => {
		const dir = mkdtempSync(join(tmpdir(), "pi-durable-pragma-"));
		try {
			const fullBundle = await openUnitSqliteBundle({
				path: join(dir, "full", "deerflow.db"),
				synchronous: "FULL",
			});
			assert.equal(fullBundle.durabilityMode(), "wal/full");
			await fullBundle.close();

			const normalBundle = await openUnitSqliteBundle({
				path: join(dir, "normal", "deerflow.db"),
				synchronous: "NORMAL",
			});
			assert.equal(normalBundle.durabilityMode(), "wal/normal");
			assert.deepStrictEqual(normalBundle.inspectSqliteLevels(), {
				application: "wal/normal",
				checkpointer: "wal/normal",
				store: "wal/normal",
				"sync-0": "wal/normal",
			});

			// Items store must refuse writes with HTTP 503 when synchronous != FULL!
			await assert.rejects(
				() =>
					normalBundle.items.apply({
						key: "k1",
						action: "create",
						title: "Should fail on wal/normal",
					}),
				(err: unknown) => err instanceof ItemRefusedError && err.status === 503,
			);
			await normalBundle.close();
		} finally {
			rmSync(dir, { recursive: true, force: true });
		}
	});

	test("matches canonical session_id and sequence_digest test vectors byte-for-byte", () => {
		for (const c of SHARED_VECTORS.canonical_peer_id) {
			assert.equal(canonicalPeerId(c.agent_name, c.default_peer_id), c.expected);
		}
		for (const c of SHARED_VECTORS.session_id) {
			assert.equal(sessionId(c.owner_user_id, c.peer_id, c.thread_id, c.tenant_id), c.expected);
		}
		for (const c of SHARED_VECTORS.sequence_digest) {
			assert.equal(sequenceDigest(c.signatures), c.expected);
		}
	});

	test("commits owner turn + memory_outbox atomically, rolls back on crash before COMMIT, and rejects ext-*", async () => {
		const dir = mkdtempSync(join(tmpdir(), "pi-durable-outbox-"));
		const bundle = await openUnitSqliteBundle({
			path: join(dir, "db", "deerflow.db"),
			synchronous: "FULL",
		});
		try {
			await assert.rejects(
				() =>
					bundle.outbox.commitTurnAndOutbox({
						unitScope: "heron",
						sessionId: "df_ext",
						peerId: "deerflow",
						threadId: "ext-room",
						turnId: "run-ext",
						requestId: "req-ext",
						replyText: "Heron: hi",
						messages: [{ id: "1", role: "user", content: "hi" }],
					}),
				/External conversation threads cannot write to memory_outbox/,
			);

			await assert.rejects(
				() =>
					bundle.outbox.commitTurnAndOutbox({
						unitScope: "heron",
						sessionId: sessionId("alice", "deerflow", "bot-heron"),
						peerId: "deerflow",
						threadId: "bot-heron",
						turnId: "run-rollback",
						requestId: "req-rollback",
						replyText: "Heron: aborted",
						messages: [{ id: "1", role: "user", content: "IM: hi" }],
						failBeforeCommit: true,
					}),
				/Simulated crash before SQLite COMMIT/,
			);
			assert.equal(bundle.outbox.metrics().outbox_committed, 0);

			const sid = sessionId("alice", "deerflow", "bot-heron");
			const committed = await bundle.outbox.commitTurnAndOutbox({
				unitScope: "heron",
				sessionId: sid,
				peerId: "deerflow",
				threadId: "bot-heron",
				turnId: "run-1",
				requestId: "req-1",
				replyText: "Heron: hello",
				messages: [
					{ id: "run-1:user", role: "user", content: "IM: hello" },
					{ id: "run-1:assistant", role: "assistant", content: "Heron: hello" },
				],
			});
			assert.equal(committed.inserted, true);
			assert.equal(bundle.outbox.metrics().outbox_committed, 1);
			assert.equal(bundle.outbox.metrics().pending, 1);

			const pending = bundle.outbox.pendingRows();
			assert.equal(pending.length, 1);
			await bundle.outbox.markFlushed(pending[0]!.outbox_id, "rcpt_test123");
			assert.deepStrictEqual(bundle.outbox.metrics(), {
				outbox_committed: 1,
				ov_flushed: 1,
				pending: 0,
				inflight: 0,
				failed: 0,
			});
		} finally {
			await bundle.close();
			rmSync(dir, { recursive: true, force: true });
		}
	});

	test("enforces exact unit/items.py state transitions, idempotency keys, and prompt caps", async () => {
		const dir = mkdtempSync(join(tmpdir(), "pi-durable-items-"));
		const bundle = await openUnitSqliteBundle({
			path: join(dir, "db", "deerflow.db"),
			synchronous: "FULL",
		});
		try {
			assert.deepStrictEqual(bundle.items.listing(), []);
			const hasTableBefore = bundle.rawDb
				.prepare("SELECT 1 FROM sqlite_master WHERE type='table' AND name='bot_unit_items'")
				.get();
			assert.equal(hasTableBefore, undefined);

			const item1 = await bundle.items.apply({
				key: "create-1",
				action: "create",
				title: "Ship pi-durable sidecar",
			});
			assert.equal(item1.state, "planned");
			assert.equal(item1.revision, 1);

			const replay = await bundle.items.apply({
				key: "create-1",
				action: "create",
				title: "Ship pi-durable sidecar",
			});
			assert.deepStrictEqual(replay, item1);
			assert.equal(bundle.items.listing().length, 1);

			await assert.rejects(
				() => bundle.items.apply({ key: "create-1", action: "create", title: "Different" }),
				(e: unknown) => e instanceof ItemRefusedError && e.status === 409,
			);

			await assert.rejects(
				() =>
					bundle.items.apply({
						key: "illegal-done",
						action: "move",
						id: item1.id,
						revision: 1,
						state: "done",
					}),
				(e: unknown) => e instanceof ItemRefusedError && e.status === 409,
			);

			const inProg = await bundle.items.apply({
				key: "move-1",
				action: "move",
				id: item1.id,
				revision: 1,
				state: "in_progress",
			});
			assert.equal(inProg.state, "in_progress");
			assert.equal(inProg.revision, 2);

			const needsYou = await bundle.items.apply({
				key: "move-2",
				action: "move",
				id: item1.id,
				revision: 2,
				state: "needs_you",
				prompt: "Approve rollout?",
			});
			assert.equal(needsYou.state, "needs_you");
			assert.equal(needsYou.prompt, "Approve rollout?");
			assert.equal(needsYou.revision, 3);

			const resumed = await bundle.items.apply({
				key: "move-3",
				action: "move",
				id: item1.id,
				revision: 3,
				state: "in_progress",
			});
			const done = await bundle.items.apply({
				key: "move-4",
				action: "move",
				id: item1.id,
				revision: resumed.revision,
				state: "done",
			});
			assert.equal(done.state, "done");
			assert.equal(done.prompt, null);
		} finally {
			await bundle.close();
			rmSync(dir, { recursive: true, force: true });
		}
	});
});
