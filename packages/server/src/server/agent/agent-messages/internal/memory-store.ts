import {
  MAX_HANDOFF_HOPS,
  type AgentMessageQueueStore,
  type BindHandoffStoreInput,
  type BindHandoffStoreResult,
  type HandoffLinkRecord,
  type HandoffTargetResolution,
  type PersistedQueuedMessage,
} from "../store.js";
import {
  assertValidRecipientId,
  clearHeldInQueue,
  clearQueue,
  clearUrgencyInQueue,
  cloneQueuedMessage,
  createEmptyRecipientQueueState,
  enqueueIntoQueue,
  markDispatchingInQueue,
  markHeldInQueue,
  promoteInQueue,
  removeFromQueue,
  revertDispatchingInQueue,
  sortAllQueuedMessages,
  validateBindHandoffInput,
  withdrawFromQueue,
  type RecipientQueueState,
  type TransitionOutcome,
} from "./queue-state.js";

/** Creates an in-memory `AgentMessageQueueStore` for fast deterministic unit tests. */
export function createMemoryAgentMessageQueueStore(): AgentMessageQueueStore {
  const queues = new Map<string, RecipientQueueState>();
  const links = new Map<string, HandoffLinkRecord>();
  let opTail: Promise<void> = Promise.resolve();

  async function runExclusive<T>(action: () => Promise<T>): Promise<T> {
    const previous = opTail;
    const result = previous.then(action);
    const nextTail = result.then(
      () => undefined,
      () => undefined,
    );
    opTail = nextTail;
    return await result;
  }

  function resolveHandoffTargetSync(startAgentId: string): HandoffTargetResolution {
    const visited = new Set<string>([startAgentId]);
    const chain: string[] = [startAgentId];
    let current = startAgentId;
    let hopCount = 0;
    while (true) {
      const link = links.get(current);
      if (!link) {
        return {
          requestedAgentId: startAgentId,
          resolvedAgentId: current,
          ...(hopCount > 0 ? { forwardedFromAgentId: startAgentId } : {}),
          hopCount,
          chain,
        };
      }
      hopCount += 1;
      if (visited.has(link.successorAgentId) || hopCount > MAX_HANDOFF_HOPS) {
        throw new Error("handoff_chain_cycle_or_depth_exceeded");
      }
      visited.add(link.successorAgentId);
      chain.push(link.successorAgentId);
      current = link.successorAgentId;
    }
  }

  function computeIncomingHandoffDepthSync(startAgentId: string): number {
    const queue: Array<{ id: string; depth: number }> = [{ id: startAgentId, depth: 0 }];
    const seen = new Set<string>([startAgentId]);
    let maxDepth = 0;
    while (queue.length > 0) {
      const current = queue.shift()!;
      for (const link of links.values()) {
        if (link.successorAgentId !== current.id) continue;
        const nextDepth = current.depth + 1;
        if (nextDepth > MAX_HANDOFF_HOPS) return nextDepth;
        if (nextDepth > maxDepth) maxDepth = nextDepth;
        if (!seen.has(link.predecessorAgentId)) {
          seen.add(link.predecessorAgentId);
          queue.push({ id: link.predecessorAgentId, depth: nextDepth });
        }
      }
    }
    return maxDepth;
  }

  function hasMigrationFingerprintConflictSync(
    predecessorAgentId: string,
    targetAgentId: string,
    skipIds?: ReadonlySet<string>,
  ): boolean {
    const predState = queues.get(predecessorAgentId);
    if (!predState) return false;
    const targetItems = queues.get(targetAgentId)?.items ?? [];
    const targetById = new Map(targetItems.map((item) => [item.id, item]));
    for (const item of predState.items) {
      if (item.state !== "queued" || skipIds?.has(item.id)) continue;
      const existing = targetById.get(item.id);
      if (existing && existing.fingerprint !== item.fingerprint) {
        return true;
      }
    }
    return false;
  }

  function listPredecessorAgentIdsSync(agentId: string): string[] {
    const queue: Array<{ id: string; depth: number }> = [{ id: agentId, depth: 0 }];
    const seen = new Set<string>([agentId]);
    const predecessors: string[] = [];
    while (queue.length > 0) {
      const current = queue.shift()!;
      if (current.depth >= MAX_HANDOFF_HOPS) continue;
      for (const link of links.values()) {
        if (link.successorAgentId !== current.id || seen.has(link.predecessorAgentId)) continue;
        seen.add(link.predecessorAgentId);
        predecessors.push(link.predecessorAgentId);
        queue.push({ id: link.predecessorAgentId, depth: current.depth + 1 });
      }
    }
    return predecessors;
  }

  function migrateQueuedItemsSync(
    predecessorAgentId: string,
    targetAgentId: string,
    skipConflicts = false,
    skipIds?: ReadonlySet<string>,
  ): {
    migratedRecords: PersistedQueuedMessage[];
    deduplicatedIds: string[];
    conflictedIds: string[];
  } {
    if (predecessorAgentId === targetAgentId) {
      return { migratedRecords: [], deduplicatedIds: [], conflictedIds: [] };
    }
    const predState = queues.get(predecessorAgentId);
    if (!predState) {
      return { migratedRecords: [], deduplicatedIds: [], conflictedIds: [] };
    }
    const queued = predState.items.filter(
      (item) => item.state === "queued" && !skipIds?.has(item.id),
    );
    if (queued.length === 0) {
      return { migratedRecords: [], deduplicatedIds: [], conflictedIds: [] };
    }

    const targetState = queues.get(targetAgentId) ?? createEmptyRecipientQueueState();
    const targetItems = targetState.items.map(cloneQueuedMessage);
    const targetById = new Map(targetItems.map((item) => [item.id, item]));
    let nextSeq = targetState.nextSeq;
    const migratedRecords: PersistedQueuedMessage[] = [];
    const deduplicatedIds: string[] = [];
    const conflictedIds: string[] = [];
    const remainingPredItems: PersistedQueuedMessage[] = [];

    for (const item of predState.items) {
      if (item.state !== "queued" || skipIds?.has(item.id)) {
        remainingPredItems.push(cloneQueuedMessage(item));
        continue;
      }
      const existing = targetById.get(item.id);
      if (existing) {
        if (existing.fingerprint !== item.fingerprint) {
          if (skipConflicts) {
            conflictedIds.push(item.id);
            remainingPredItems.push(cloneQueuedMessage(item));
            continue;
          }
          throw new Error("handoff_migration_fingerprint_conflict");
        }
        deduplicatedIds.push(item.id);
        continue;
      }
      const moved: PersistedQueuedMessage = {
        ...cloneQueuedMessage(item),
        recipientId: targetAgentId,
        seq: nextSeq,
        held: false,
      };
      nextSeq += 1;
      targetItems.push(moved);
      targetById.set(moved.id, moved);
      migratedRecords.push(cloneQueuedMessage(moved));
    }

    queues.set(predecessorAgentId, { nextSeq: predState.nextSeq, items: remainingPredItems });
    queues.set(targetAgentId, { nextSeq, items: targetItems });
    return { migratedRecords, deduplicatedIds, conflictedIds };
  }

  async function mutate<Result>(
    recipientId: string,
    transition: (current: RecipientQueueState) => TransitionOutcome<Result>,
  ): Promise<Result> {
    assertValidRecipientId(recipientId);
    return runExclusive(async () => {
      const current = queues.get(recipientId) ?? createEmptyRecipientQueueState();
      const outcome = transition(current);
      if (outcome.changed) {
        queues.set(recipientId, outcome.nextState);
      }
      return outcome.result;
    });
  }

  function bindHandoffSync(input: BindHandoffStoreInput): BindHandoffStoreResult {
    const validationError = validateBindHandoffInput(input);
    if (validationError) return validationError;
    const {
      predecessorAgentId,
      successorAgentId,
      handoffId,
      epoch,
      boundAt,
      successorArchived,
      expectedTargetAgentId,
      skipIds,
    } = input;
    const skipIdSet = skipIds?.length ? new Set(skipIds) : undefined;

    const existing = links.get(predecessorAgentId);
    if (existing) {
      const sameBinding =
        existing.successorAgentId === successorAgentId &&
        existing.handoffId === handoffId &&
        (epoch === null || existing.epoch === epoch);
      if (!sameBinding) {
        return {
          ok: false,
          errorCode: "HANDOFF_CONFLICT",
          alreadyBoundTo: existing.successorAgentId,
          error: `Predecessor ${predecessorAgentId} is already bound to ${existing.successorAgentId}`,
        };
      }
      const targetResolution = resolveHandoffTargetSync(existing.successorAgentId);
      if (
        expectedTargetAgentId !== undefined &&
        targetResolution.resolvedAgentId !== expectedTargetAgentId
      ) {
        return {
          ok: false,
          errorCode: "HANDOFF_CONFLICT",
          error: "Resolved handoff target changed concurrently",
        };
      }
      if (
        hasMigrationFingerprintConflictSync(
          predecessorAgentId,
          targetResolution.resolvedAgentId,
          skipIdSet,
        )
      ) {
        return {
          ok: false,
          errorCode: "INVALID_HANDOFF",
          error: "Queued message fingerprint conflict on successor",
        };
      }
      const { migratedRecords, deduplicatedIds } = migrateQueuedItemsSync(
        predecessorAgentId,
        targetResolution.resolvedAgentId,
        false,
        skipIdSet,
      );
      return {
        ok: true,
        predecessorAgentId: existing.predecessorAgentId,
        successorAgentId: existing.successorAgentId,
        targetAgentId: targetResolution.resolvedAgentId,
        handoffId: existing.handoffId,
        epoch: existing.epoch,
        boundAt: existing.boundAt,
        idempotent: true,
        migratedRecords,
        deduplicatedIds,
      };
    }

    if (successorArchived === true) {
      return {
        ok: false,
        errorCode: "INVALID_HANDOFF",
        error: `Successor agent ${successorAgentId} is archived`,
      };
    }

    let outgoingResolution: HandoffTargetResolution;
    try {
      outgoingResolution = resolveHandoffTargetSync(successorAgentId);
    } catch {
      return {
        ok: false,
        errorCode: "HANDOFF_CYCLE",
        error: "Existing successor handoff chain contains a cycle or exceeds depth limit",
      };
    }
    if (outgoingResolution.chain.includes(predecessorAgentId)) {
      return {
        ok: false,
        errorCode: "HANDOFF_CYCLE",
        error: `Binding ${predecessorAgentId} -> ${successorAgentId} creates a cycle`,
      };
    }
    const incomingHops = computeIncomingHandoffDepthSync(predecessorAgentId);
    if (incomingHops + 1 + outgoingResolution.hopCount > MAX_HANDOFF_HOPS) {
      return {
        ok: false,
        errorCode: "HANDOFF_CYCLE",
        error: `Binding ${predecessorAgentId} -> ${successorAgentId} exceeds max handoff depth (${MAX_HANDOFF_HOPS})`,
      };
    }

    const targetAgentId = outgoingResolution.resolvedAgentId;
    if (expectedTargetAgentId !== undefined && targetAgentId !== expectedTargetAgentId) {
      return {
        ok: false,
        errorCode: "HANDOFF_CONFLICT",
        error: "Resolved handoff target changed concurrently",
      };
    }
    if (hasMigrationFingerprintConflictSync(predecessorAgentId, targetAgentId, skipIdSet)) {
      return {
        ok: false,
        errorCode: "INVALID_HANDOFF",
        error: "Queued message fingerprint conflict on successor",
      };
    }

    links.set(predecessorAgentId, {
      predecessorAgentId,
      successorAgentId,
      handoffId,
      epoch,
      boundAt,
    });
    const { migratedRecords, deduplicatedIds } = migrateQueuedItemsSync(
      predecessorAgentId,
      targetAgentId,
      false,
      skipIdSet,
    );
    return {
      ok: true,
      predecessorAgentId,
      successorAgentId,
      targetAgentId,
      handoffId,
      epoch,
      boundAt,
      idempotent: false,
      migratedRecords,
      deduplicatedIds,
    };
  }

  return {
    listAll() {
      return runExclusive(async () => {
        const all: PersistedQueuedMessage[] = [];
        for (const state of queues.values()) {
          for (const item of state.items) {
            all.push(cloneQueuedMessage(item));
          }
        }
        return sortAllQueuedMessages(all);
      });
    },
    async listByRecipient(recipientId) {
      assertValidRecipientId(recipientId);
      return runExclusive(async () => {
        const state = queues.get(recipientId);
        return state ? state.items.map(cloneQueuedMessage) : [];
      });
    },
    async enqueue(input) {
      assertValidRecipientId(input.recipientId);
      return runExclusive(async () => {
        const resolved = resolveHandoffTargetSync(input.recipientId);
        const effectiveRecipientId = resolved.resolvedAgentId;
        if (input.pinRecipient === true && effectiveRecipientId !== input.recipientId) {
          return { status: "redirect_forbidden", resolvedAgentId: effectiveRecipientId };
        }
        const forwarding =
          resolved.hopCount > 0
            ? { forwardedFromAgentId: input.recipientId, hopCount: resolved.hopCount }
            : {};
        const current = queues.get(effectiveRecipientId) ?? createEmptyRecipientQueueState();
        const outcome = enqueueIntoQueue(
          current,
          effectiveRecipientId === input.recipientId
            ? input
            : { ...input, recipientId: effectiveRecipientId },
        );
        if (outcome.changed) {
          queues.set(effectiveRecipientId, outcome.nextState);
        }
        if (outcome.result.status === "inserted" || outcome.result.status === "duplicate") {
          return { ...outcome.result, ...forwarding };
        }
        return outcome.result;
      });
    },
    markDispatching: (recipientId, ids, attemptedAt) =>
      mutate(recipientId, (current) => markDispatchingInQueue(current, ids, attemptedAt)),
    revertDispatching: (recipientId, ids) =>
      mutate(recipientId, (current) => revertDispatchingInQueue(current, ids)),
    markHeld: (recipientId, options) =>
      mutate(recipientId, (current) => markHeldInQueue(current, options)),
    clearHeld: (recipientId, options) =>
      mutate(recipientId, (current) => clearHeldInQueue(current, options)),
    clearUrgency: (recipientId, ids) =>
      mutate(recipientId, (current) => clearUrgencyInQueue(current, ids)),
    promote: (recipientId, targetId, urgency) =>
      mutate(recipientId, (current) => promoteInQueue(current, targetId, urgency)),
    withdraw: (recipientId, id) => mutate(recipientId, (current) => withdrawFromQueue(current, id)),
    remove: (recipientId, ids) => mutate(recipientId, (current) => removeFromQueue(current, ids)),
    clearRecipient: (recipientId) => mutate(recipientId, (current) => clearQueue(current)),
    bindHandoff: (input) => runExclusive(async () => bindHandoffSync(input)),
    getHandoffLink: (predecessorAgentId) =>
      runExclusive(async () => {
        const existing = links.get(predecessorAgentId);
        return existing ? { ...existing } : null;
      }),
    listHandoffLinks: () =>
      runExclusive(async () => Array.from(links.values(), (link) => ({ ...link }))),
    resolveHandoffTarget: (agentId) => runExclusive(async () => resolveHandoffTargetSync(agentId)),
    listPredecessorAgentIds: (agentId) =>
      runExclusive(async () => listPredecessorAgentIdsSync(agentId)),
    async migrateQueuedForBoundPredecessor(predecessorAgentId, options) {
      assertValidRecipientId(predecessorAgentId);
      const skipConflicts = Boolean(options?.skipConflicts);
      const skipIdSet = options?.skipIds?.length ? new Set(options.skipIds) : undefined;
      return runExclusive(async () => {
        const resolved = resolveHandoffTargetSync(predecessorAgentId);
        if (resolved.hopCount === 0) return null;
        if (
          options?.expectedTargetAgentId !== undefined &&
          resolved.resolvedAgentId !== options.expectedTargetAgentId
        ) {
          throw new Error("handoff_migration_target_changed");
        }
        if (
          !skipConflicts &&
          hasMigrationFingerprintConflictSync(
            predecessorAgentId,
            resolved.resolvedAgentId,
            skipIdSet,
          )
        ) {
          throw new Error("handoff_migration_fingerprint_conflict");
        }
        const { migratedRecords, deduplicatedIds, conflictedIds } = migrateQueuedItemsSync(
          predecessorAgentId,
          resolved.resolvedAgentId,
          skipConflicts,
          skipIdSet,
        );
        return {
          targetAgentId: resolved.resolvedAgentId,
          migratedRecords,
          deduplicatedIds,
          conflictedIds,
        };
      });
    },
  };
}
