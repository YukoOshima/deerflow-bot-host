import assert from "node:assert/strict";
import { readFileSync } from "node:fs";
import { createServer } from "node:http";
import type { AddressInfo } from "node:net";
import { dirname, resolve } from "node:path";
import { test } from "node:test";
import { fileURLToPath } from "node:url";

import { MemoryProxyClient, canonicalPeerId, sequenceDigest, sessionId } from "./client.ts";

const __dirname = dirname(fileURLToPath(import.meta.url));
const vectorsPath = resolve(__dirname, "..", "shared_vectors.json");

interface PeerCase {
  agent_name: string | null;
  default_peer_id: string;
  expected: string;
}

interface SessionIdCase {
  owner_user_id: string;
  peer_id: string;
  thread_id: string;
  tenant_id: string | null;
  expected: string;
}

interface SequenceDigestCase {
  signatures: string[];
  expected: string;
}

interface SharedVectors {
  version: number;
  canonical_peer_id: PeerCase[];
  session_id: SessionIdCase[];
  sequence_digest: SequenceDigestCase[];
}

const vectors = JSON.parse(readFileSync(vectorsPath, "utf8")) as SharedVectors;

test("canonicalPeerId matches Python shared vectors byte-for-byte", () => {
  for (const c of vectors.canonical_peer_id) {
    assert.equal(canonicalPeerId(c.agent_name, c.default_peer_id), c.expected);
  }
});

test("canonicalPeerId rejects empty and reserved __default__ scopes", () => {
  assert.throws(() => canonicalPeerId(""));
  assert.throws(() => canonicalPeerId("   "));
  assert.throws(() => canonicalPeerId("__default__"));
});

test("sessionId v1 and v2 match Python shared vectors byte-for-byte", () => {
  for (const c of vectors.session_id) {
    assert.equal(
      sessionId(c.owner_user_id, c.peer_id, c.thread_id, c.tenant_id),
      c.expected,
    );
  }
});

test("v1 and v2 tenant session IDs are disjoint for identical owner/peer/thread", () => {
  const v1 = sessionId("alice", "deerflow", "bot-heron", null);
  const acme = sessionId("alice", "deerflow", "bot-heron", "acme");
  const globex = sessionId("alice", "deerflow", "bot-heron", "globex");
  assert.notEqual(v1, acme);
  assert.notEqual(v1, globex);
  assert.notEqual(acme, globex);
  assert.match(acme, /^df_[0-9a-f]{48}$/);
});

test("sequenceDigest matches Python length-prefixed SHA-256 vectors byte-for-byte", () => {
  for (const c of vectors.sequence_digest) {
    assert.equal(sequenceDigest(c.signatures), c.expected);
  }
});

test("MemoryProxyClient recallContext and recall send OpenViking 0.6.0 context parameters", async () => {
  let seenBody: Record<string, unknown> | null = null;
  let seenAuth = "";
  const server = createServer((req, res) => {
    seenAuth = req.headers.authorization ?? "";
    const chunks: Buffer[] = [];
    req.on("data", (chunk: Buffer) => chunks.push(chunk));
    req.on("end", () => {
      seenBody = JSON.parse(Buffer.concat(chunks).toString("utf8")) as Record<string, unknown>;
      res.writeHead(200, { "Content-Type": "application/json" });
      res.end(
        JSON.stringify({
          entries: [
            {
              uri: "viking://user/memories/df_1/0",
              category: "memory",
              score: 0.91,
              detail: "l2",
              text: "Standardize on sapphire runbooks",
            },
          ],
          rendered:
            '<memory uri="viking://user/memories/df_1/0" type="memory" score="0.91" detail="l2">\nStandardize on sapphire runbooks\n</memory>',
          digest: "",
          results: [
            {
              uri: "viking://user/memories/df_1/0",
              content: "Standardize on sapphire runbooks",
              text: "Standardize on sapphire runbooks",
              category: "memory",
              score: 0.91,
              detail: "l2",
            },
          ],
        }),
      );
    });
  });
  await new Promise<void>((resolveListen) => server.listen(0, "127.0.0.1", resolveListen));
  try {
    const { port } = server.address() as AddressInfo;
    const client = new MemoryProxyClient({
      baseUrl: `http://127.0.0.1:${port}`,
      memoryKey: "unit-mem-key-123",
      unitScope: "heron",
    });
    const ctx = await client.recallContext({
      query: "runbooks",
      threadId: "bot-heron",
      topK: 4,
      maxTokens: 1500,
    });
    assert.equal(seenAuth, "Bearer unit-mem-key-123");
    assert.deepEqual(seenBody, {
      unit_scope: "heron",
      query: "runbooks",
      thread_id: "bot-heron",
      agent_name: null,
      limit: 4,
      max_tokens: 1500,
    });
    assert.equal(ctx.entries.length, 1);
    assert.match(ctx.rendered, /sapphire runbooks/);
    const hits = await client.recall({ query: "runbooks", threadId: "bot-heron" });
    assert.equal(hits.length, 1);
    assert.equal(hits[0].content, "Standardize on sapphire runbooks");
  } finally {
    await new Promise<void>((resolveClose) => server.close(() => resolveClose()));
  }
});
