/**
 * Thin TypeScript OpenViking Memory Proxy client for a `pi-durable` Bot Unit sidecar.
 *
 * Zero upstream OpenViking SDK dependency and zero USER `X-API-Key` handling:
 * authenticates solely with the Host-issued per-boot `MEMORY_KEY` and produces
 * byte-for-byte identical v1/v2 `df_<hash>` session IDs and sequence digests as
 * DeerFlow's Python backend (`ov_session_id.py`).
 */

import { createHash } from "node:crypto";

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
  if (
    isSafePeerId(value) &&
    value !== defaultPeerId &&
    !value.startsWith(GENERATED_PEER_PREFIX)
  ) {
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

export function sequenceDigest(signatures: string[]): string {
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

export interface MemoryProxyClientOptions {
  baseUrl: string;
  memoryKey: string;
  unitScope: string;
}

export interface MemoryRecallEntry {
  uri: string;
  category: string;
  score: number;
  detail: string;
  text: string;
}

export interface MemoryRecallResult {
  uri: string;
  content: string;
  text?: string;
  category: string;
  score: number;
  detail?: string;
}

export interface MemoryRecallResponse {
  entries: MemoryRecallEntry[];
  rendered: string;
  digest: string;
  results: MemoryRecallResult[];
}

export class MemoryProxyClient {
  private readonly baseUrl: string;
  private readonly memoryKey: string;
  private readonly unitScope: string;

  constructor(options: MemoryProxyClientOptions) {
    const trimmed = options.baseUrl.replace(/\/+$/, "");
    this.baseUrl = trimmed.endsWith("/v1/memory") ? trimmed : `${trimmed}/v1/memory`;
    this.memoryKey = options.memoryKey;
    this.unitScope = options.unitScope;
  }

  private headers(): Record<string, string> {
    return {
      Authorization: `Bearer ${this.memoryKey}`,
      "Content-Type": "application/json",
    };
  }

  async health(): Promise<{ status: string; unit_scope: string; draining: boolean }> {
    const res = await fetch(`${this.baseUrl}/health`, {
      method: "GET",
      headers: this.headers(),
    });
    if (!res.ok) {
      throw new Error(`Memory Proxy health failed: HTTP ${res.status}`);
    }
    return (await res.json()) as { status: string; unit_scope: string; draining: boolean };
  }

  async recallContext(params: {
    query: string;
    threadId?: string;
    agentName?: string | null;
    topK?: number;
    maxTokens?: number;
  }): Promise<MemoryRecallResponse> {
    const res = await fetch(`${this.baseUrl}/recall`, {
      method: "POST",
      headers: this.headers(),
      body: JSON.stringify({
        unit_scope: this.unitScope,
        query: params.query,
        thread_id: params.threadId,
        agent_name: params.agentName ?? null,
        limit: params.topK ?? 8,
        max_tokens: params.maxTokens ?? 2000,
      }),
    });
    if (!res.ok) {
      throw new Error(`Memory Proxy recall failed: HTTP ${res.status}`);
    }
    return (await res.json()) as MemoryRecallResponse;
  }

  async recall(params: {
    query: string;
    threadId?: string;
    agentName?: string | null;
    topK?: number;
    maxTokens?: number;
  }): Promise<MemoryRecallResult[]> {
    const data = await this.recallContext(params);
    return data.results;
  }

  async submitOutboxBatch(params: {
    threadId: string;
    peerId: string;
    sessionId: string;
    sequenceDigest: string;
    messages: Array<Record<string, unknown>>;
  }): Promise<{ status: string; receipt_id: string; session_id: string; sequence_digest: string }> {
    const res = await fetch(`${this.baseUrl}/outbox/batch`, {
      method: "POST",
      headers: this.headers(),
      body: JSON.stringify({
        unit_scope: this.unitScope,
        thread_id: params.threadId,
        peer_id: params.peerId,
        session_id: params.sessionId,
        sequence_digest: params.sequenceDigest,
        messages: params.messages,
      }),
    });
    if (!res.ok) {
      throw new Error(`Memory Proxy batch failed: HTTP ${res.status}`);
    }
    return (await res.json()) as {
      status: string;
      receipt_id: string;
      session_id: string;
      sequence_digest: string;
    };
  }
}
