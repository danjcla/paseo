import { createHash } from "node:crypto";
import type { Logger } from "pino";
import type { DaemonDatabase } from "../database/index.js";
import { ReceiptLifecycle } from "../receipt-lifecycle.js";
import { importLegacyReceipts } from "./legacy-import.js";
import { MessageReceiptsTable } from "./receipts-table.js";

export { messageReceiptsSchema } from "./receipts-table.js";

const PRUNE_BATCH_SIZE = 5000;

interface SendMessageInput {
  agentId: string;
  /** Prior predecessor IDs along a handoff chain checked for dedup before sending. */
  aliasAgentIds?: readonly string[];
  messageId: string;
  request: unknown;
  /**
   * Delivers the message. It awaits `beforeDispatch` immediately before the provider can receive
   * the message; a failure before that call proves nothing was submitted and leaves no receipt.
   * Returning `"queued"` hands delivery ownership to the queue, so no completed receipt is written
   * until `complete` is called on dispatch.
   */
  send: (beforeDispatch: () => Promise<void>) => Promise<"queued" | void>;
}

type AcceptMessageInput = {
  agentId: string;
  /** Prior predecessor IDs along a handoff chain checked for dedup before admitting. */
  aliasAgentIds?: readonly string[];
  messageId: string;
  resolveLegacyFingerprint?: () => Promise<string | undefined>;
  /** Saves the message with its new owner. */
  admit: () => Promise<void>;
} & (
  | { request: unknown }
  // Archived peer sends defer request preparation until a receipt needs comparison.
  | { resolveRequest: () => unknown | Promise<unknown> }
);

/** The identity `send` and `accept` compare a retried request against. */
export function fingerprintRequest(request: unknown): string {
  return digest(request);
}

export interface LegacyAgentCreation {
  fingerprint: string;
  agentId: string;
  /** `pending` when the daemon stopped before it knew whether the agent was created. */
  state: "pending" | "completed";
}

export interface MessageReceiptsOptions {
  database: DaemonDatabase;
  /** The JSON receipts of daemons from before `paseo.db`, imported once. */
  legacyDirectory: string;
  logger: Logger;
}

/** Owns message delivery receipts; creation is owned by CreationService. */
export class MessageReceipts {
  private readonly pending = new Map<string, Promise<void>>();
  private readonly table: MessageReceiptsTable;
  private readonly lifecycle: ReceiptLifecycle;

  constructor(options: MessageReceiptsOptions) {
    const { database, legacyDirectory } = options;
    const table = new MessageReceiptsTable(database);
    const logger = options.logger.child({ module: "message-receipts" });
    this.table = table;
    this.lifecycle = new ReceiptLifecycle({
      meta: table,
      legacyDirectory,
      logger,
      pruneBatchSize: PRUNE_BATCH_SIZE,
      prune: (beforeMs, limit) => table.pruneCompleted(beforeMs, limit),
      importLegacy: (cutoffMs, signal) =>
        importLegacyReceipts({ directory: legacyDirectory, table, cutoffMs, signal, logger }),
    });
  }

  /** Imports older receipts now instead of on the first message. */
  initialize(): Promise<void> {
    return this.lifecycle.ready();
  }

  /** Stops pruning. Call before closing the database. */
  close(): void {
    this.lifecycle.close();
  }

  // COMPAT(agentRequestReceipts): added in v0.8.0, remove after 2027-03-11 once old creation receipts can expire.
  /** The receipt of an agent created under `idempotencyKey` before creation had its own store. */
  async findLegacyAgentCreation(idempotencyKey: string): Promise<LegacyAgentCreation | null> {
    await this.lifecycle.ready();
    return this.table.get(digest(["create", idempotencyKey]));
  }

  send(input: SendMessageInput): Promise<void> {
    const key = receiptKey(input);
    const allKeys = collectReceiptKeys(input);
    return this.exclusiveMany(allKeys, () => this.sendOnce(key, allKeys, input));
  }

  /**
   * Hands a message to an owner that delivers it later. A delivered message is not handed over
   * again, and no receipt is written until that owner calls `complete`.
   */
  accept(input: AcceptMessageInput): Promise<void> {
    const allKeys = collectReceiptKeys(input);
    return this.exclusiveMany(allKeys, async () => {
      const resolveFingerprint = async () =>
        digest("resolveRequest" in input ? await input.resolveRequest() : input.request);
      if (!(await this.isAnyDelivered(allKeys, resolveFingerprint, input.resolveLegacyFingerprint)))
        await input.admit();
    });
  }

  /** Records the delivery of an accepted message, so a client's retry reads as done. */
  complete(input: { agentId: string; messageId: string; fingerprint: string }): Promise<void> {
    const { agentId, fingerprint } = input;
    const key = receiptKey(input);
    return this.exclusive(key, async () =>
      this.table.save(key, { fingerprint, agentId, state: "completed" }),
    );
  }

  /** One operation per message at a time. */
  private exclusive(key: string, action: () => Promise<void>): Promise<void> {
    const previous = this.pending.get(key);
    const result = (previous ? previous.catch(() => undefined) : Promise.resolve())
      .then(() => this.lifecycle.ready())
      .then(action);
    this.pending.set(key, result);
    void result
      .finally(() => {
        if (this.pending.get(key) === result) this.pending.delete(key);
      })
      .catch(() => undefined);
    return result;
  }

  /** Acquire per-key locks sequentially in sorted order so multi-key alias checks cannot deadlock. */
  private exclusiveMany(keys: readonly string[], action: () => Promise<void>): Promise<void> {
    if (keys.length === 1) {
      return this.exclusive(keys[0]!, action);
    }
    const sorted = Array.from(new Set(keys)).sort();
    const run = (index: number): Promise<void> => {
      if (index >= sorted.length) return action();
      return this.exclusive(sorted[index]!, () => run(index + 1));
    };
    return run(0);
  }

  private async isAnyDelivered(
    keys: readonly string[],
    fingerprint: () => Promise<string> | string,
    resolveLegacyFingerprint?: () => Promise<string | undefined>,
  ): Promise<boolean> {
    let delivered = false;
    for (const key of keys) {
      if (await this.isDelivered(key, fingerprint, resolveLegacyFingerprint)) {
        delivered = true;
      }
    }
    return delivered;
  }

  private async isDelivered(
    key: string,
    fingerprint: () => Promise<string> | string,
    resolveLegacyFingerprint?: () => Promise<string | undefined>,
  ): Promise<boolean> {
    const existing = this.table.get(key);
    if (!existing) return false;
    if (
      existing.fingerprint !== (await fingerprint()) &&
      existing.fingerprint !== (await resolveLegacyFingerprint?.())
    ) {
      throw new Error("agent_request_key_conflict");
    }
    if (existing.state === "completed") return true;
    // A provider may have accepted the message before its receipt was committed.
    throw new Error("agent_request_outcome_unknown");
  }

  private async sendOnce(
    key: string,
    allKeys: readonly string[],
    input: SendMessageInput,
  ): Promise<void> {
    const fingerprint = digest(input.request);
    if (await this.isAnyDelivered(allKeys, () => fingerprint)) return;
    const receipt = { fingerprint, agentId: input.agentId };
    const outcome = await input.send(async () =>
      this.table.save(key, { ...receipt, state: "pending" }),
    );
    if (outcome !== "queued") this.table.save(key, { ...receipt, state: "completed" });
  }
}

function collectReceiptKeys(input: {
  agentId: string;
  aliasAgentIds?: readonly string[];
  messageId: string;
}): string[] {
  const keys = [receiptKey({ agentId: input.agentId, messageId: input.messageId })];
  for (const aliasId of input.aliasAgentIds ?? []) {
    if (aliasId !== input.agentId) {
      keys.push(receiptKey({ agentId: aliasId, messageId: input.messageId }));
    }
  }
  return keys;
}

// Preserve the existing on-disk identity and shape across daemon upgrades.
function receiptKey(input: { agentId: string; messageId: string }): string {
  return digest(["send", input.agentId, input.messageId]);
}

function digest(value: unknown): string {
  return createHash("sha256")
    .update(
      JSON.stringify(value, (_key, candidate: unknown) => {
        if (candidate !== null && typeof candidate === "object" && !Array.isArray(candidate)) {
          return Object.fromEntries(
            Object.entries(candidate).sort(([a], [b]) => a.localeCompare(b)),
          );
        }
        return candidate;
      }),
    )
    .digest("hex");
}
