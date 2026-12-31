import assert from "node:assert/strict";
import { readFileSync } from "node:fs";
import { dirname, resolve } from "node:path";
import { test } from "node:test";
import { fileURLToPath } from "node:url";

import { canonicalPeerId, sequenceDigest, sessionId } from "./client.ts";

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
