import { join } from "node:path";
import { afterEach, expect, test } from "vitest";
import { createTempDir, removeTempDir } from "../../../test-utils/temp-dir.js";
import { createTestLogger } from "../../../test-utils/test-logger.js";
import { openDaemonDatabase, type DaemonDatabase } from "../../database/index.js";
import { fingerprintRequest } from "../../message-receipts/index.js";
import { createTestMessageReceipts } from "../../test-utils/receipt-stores.js";
import { ArchivedAgentMessageError } from "../agent-prompt.js";
import {
  AgentHandoffScopeError,
  AgentQueueNonEmptyError,
  agentMessageQueueSchema,
  createAgentMessageDelivery,
  createSqliteAgentMessageQueueStore,
  type AgentMessageQueueStore,
} from "./index.js";

const peer = { kind: "agent-message" as const, agentId: "worker" };
const cleanup: Array<() => Promise<void> | void> = [];

afterEach(async () => {
  for (const fn of cleanup.splice(0).toReversed()) {
    await fn();
  }
});

async function createHome(): Promise<string> {
  const home = await createTempDir("paseo-handoff-delivery-");
  cleanup.push(() => removeTempDir(home));
  return home;
}

function openDb(home: string): DaemonDatabase {
  const db = openDaemonDatabase({
    path: join(home, "paseo.db"),
    modules: [agentMessageQueueSchema],
    logger: createTestLogger(),
  });
  cleanup.push(() => db.close());
  return db;
}

test("handBack reverts a dispatching message and migrates it onto the bound successor", async () => {
  const home = await createHome();
  const db = openDb(home);
  const store = createSqliteAgentMessageQueueStore(db);
  const delivered: Array<{ recipientId: string; ids: readonly string[] }> = [];
  let releaseDispatch!: () => void;
  const dispatchStarted = new Promise<void>((resolve) => {
    releaseDispatch = resolve;
  });
  let failOnce = true;

  const delivery = createAgentMessageDelivery({
    store,
    paseoHome: home,
    isRunning: () => false,
    schedule: (_ms, cb) => {
      const timer = setTimeout(cb, 5);
      timer.unref?.();
      return () => clearTimeout(timer);
    },
    dispatch: async (req) => {
      if (req.recipientId === "pred" && failOnce) {
        failOnce = false;
        releaseDispatch();
        await new Promise((r) => setTimeout(r, 40));
        throw new Error("transient provider reset");
      }
      delivered.push({ recipientId: req.recipientId, ids: req.messageIds });
      return "turn_started";
    },
    onError: () => undefined,
  });

  await delivery.start();
  await delivery.enqueue({
    recipientId: "pred",
    messageId: "m-inflight",
    text: "needs retry on successor",
    source: peer,
  });
  await dispatchStarted;

  // Bind while m-inflight is in state='dispatching' on pred.
  const bindResult = await delivery.bindHandoff({
    predecessorAgentId: "pred",
    successorAgentId: "succ",
    handoffId: "hoff-race",
    epoch: 1,
  });
  expect(bindResult.ok).toBe(true);
  if (bindResult.ok) {
    expect(bindResult.migratedRecords).toEqual([]);
  }

  await expect
    .poll(
      () =>
        delivered.some((entry) => entry.recipientId === "succ" && entry.ids.includes("m-inflight")),
      {
        timeout: 5_000,
      },
    )
    .toBe(true);
  expect(await store.listByRecipient("pred")).toEqual([]);
  await delivery.close();
});

test("restart recovery preserves handoff links, late redirects, and recovers unsubmitted archived-predecessor dispatches onto active successor", async () => {
  const home = await createHome();
  const db1 = openDb(home);
  const store1 = createSqliteAgentMessageQueueStore(db1);

  await store1.enqueue({
    id: "m-unsub",
    recipientId: "pred",
    enqueuedAt: "2027-01-01T00:00:00.000Z",
    text: "unsubmitted crash item",
    attachments: [],
    source: peer,
    unarchive: false,
    clearPendingPermissions: false,
    urgency: null,
    held: false,
  });
  await store1.markDispatching("pred", ["m-unsub"], "2027-01-01T00:00:01.000Z");
  const bound = await store1.bindHandoff({
    predecessorAgentId: "pred",
    successorAgentId: "succ",
    handoffId: "hoff-restart",
    epoch: 2,
    boundAt: "2027-01-01T00:00:02.000Z",
  });
  expect(bound.ok).toBe(true);
  db1.close();

  // Reopen SQLite in a "restarted" daemon where pred is archived and succ is active.
  const db2 = openDb(home);
  const store2 = createSqliteAgentMessageQueueStore(db2);
  const delivered: Array<{ recipientId: string; ids: readonly string[] }> = [];
  const delivery2 = createAgentMessageDelivery({
    store: store2,
    paseoHome: home,
    isRunning: () => false,
    recipientStatus: async (agentId) =>
      agentId === "pred" ? { status: "archived" } : { status: "active" },
    readDeliveryEvidence: async () => ({ matches: [], lastPrompt: null }),
    schedule: (_ms, cb) => {
      const timer = setTimeout(cb, 5);
      timer.unref?.();
      return () => clearTimeout(timer);
    },
    dispatch: async (req) => {
      delivered.push({ recipientId: req.recipientId, ids: req.messageIds });
      return "turn_started";
    },
    onError: () => undefined,
  });
  await delivery2.start();

  const lateReceipt = await delivery2.enqueue({
    recipientId: "pred",
    messageId: "m-late",
    text: "sent after restart",
    source: peer,
  });
  expect(lateReceipt).toMatchObject({
    resolvedAgentId: "succ",
    forwardedFromAgentId: "pred",
    hopCount: 1,
  });

  await expect
    .poll(
      () => {
        const ids = new Set(
          delivered.filter((entry) => entry.recipientId === "succ").flatMap((entry) => entry.ids),
        );
        return ids.has("m-unsub") && ids.has("m-late");
      },
      { timeout: 5_000 },
    )
    .toBe(true);
  expect(await store2.listByRecipient("pred")).toEqual([]);
  await delivery2.close();
});

test("MessageReceipts deduplicates retries across predecessor and successor aliases", async () => {
  const home = await createHome();
  const receipts = createTestMessageReceipts(home);
  let calls = 0;
  const req = { prompt: "hello" };

  await receipts.send({
    agentId: "pred",
    messageId: "mid-1",
    request: req,
    send: async (beforeDispatch) => {
      await beforeDispatch();
      calls += 1;
    },
  });
  expect(calls).toBe(1);

  // Retry addressed to successor with pred as alias must not re-dispatch.
  await receipts.send({
    agentId: "succ",
    aliasAgentIds: ["pred"],
    messageId: "mid-1",
    request: req,
    send: async (beforeDispatch) => {
      await beforeDispatch();
      calls += 1;
    },
  });
  expect(calls).toBe(1);

  // Conflicting payload under the same messageId across alias must reject.
  await expect(
    receipts.accept({
      agentId: "succ",
      aliasAgentIds: ["pred"],
      messageId: "mid-1",
      request: { prompt: "different" },
      admit: async () => {
        calls += 1;
      },
    }),
  ).rejects.toThrow("agent_request_key_conflict");
  expect(calls).toBe(1);

  // Completed on successor, retried with pred primary + succ alias (or reverse) stays deduped.
  await receipts.complete({
    agentId: "succ",
    messageId: "mid-2",
    fingerprint: fingerprintRequest({ prompt: "migrated" }),
  });
  let admitted = 0;
  await receipts.accept({
    agentId: "pred",
    aliasAgentIds: ["succ"],
    messageId: "mid-2",
    request: { prompt: "migrated" },
    admit: async () => {
      admitted += 1;
    },
  });
  expect(admitted).toBe(0);
});

test("getArchiveQueueGuard rejects bound predecessors whose resolved successor is archived", async () => {
  const home = await createHome();
  const db = openDb(home);
  const store = createSqliteAgentMessageQueueStore(db);
  let succStatus: "active" | "archived" = "archived";

  const delivery = createAgentMessageDelivery({
    store,
    paseoHome: home,
    isRunning: () => true,
    recipientStatus: async (agentId) => ({
      status: agentId === "succ" ? succStatus : "active",
    }),
    dispatch: async () => "turn_started",
    onError: () => undefined,
  });
  await delivery.start();
  await delivery.enqueue({ recipientId: "pred", messageId: "m-1", text: "queued", source: peer });
  await store.bindHandoff({
    predecessorAgentId: "pred",
    successorAgentId: "succ",
    handoffId: "hoff-guard",
    epoch: 1,
    boundAt: "2027-01-01T00:00:00.000Z",
  });

  expect(await delivery.getArchiveQueueGuard("pred")).toEqual({
    boundSuccessorId: null,
    undeliveredCount: 1,
  });
  succStatus = "active";
  expect(await delivery.getArchiveQueueGuard("pred")).toEqual({
    boundSuccessorId: "succ",
    undeliveredCount: 0,
  });
  await delivery.close();
});

test("start honors clearedMessageIds before recovery, recovers active bound predecessors, migrates queued rows despite evidence error, and sorts by seq", async () => {
  const home = await createHome();
  const db = openDb(home);
  const store = createSqliteAgentMessageQueueStore(db);

  // z-succ gets seq=1 first; a-pred sorts earlier lexicographically and gets seq=2 after migration.
  await store.enqueue({
    id: "m-succ-first",
    recipientId: "z-succ",
    enqueuedAt: "2027-01-01T00:00:00.000Z",
    text: "first on succ",
    attachments: [],
    source: peer,
    unarchive: false,
    clearPendingPermissions: false,
    urgency: null,
    held: false,
  });
  await store.enqueue({
    id: "m-cleared-disp",
    recipientId: "a-pred",
    enqueuedAt: "2027-01-01T00:00:02.000Z",
    text: "tombstoned dispatching",
    attachments: [],
    source: peer,
    unarchive: false,
    clearPendingPermissions: false,
    urgency: null,
    held: false,
  });
  await store.markDispatching("a-pred", ["m-cleared-disp"], "2027-01-01T00:00:03.000Z");
  await store.enqueue({
    id: "m-live-move",
    recipientId: "a-pred",
    enqueuedAt: "2027-01-01T00:00:04.000Z",
    text: "move second",
    attachments: [],
    source: peer,
    unarchive: false,
    clearPendingPermissions: false,
    urgency: null,
    held: false,
  });
  await store.bindHandoff({
    predecessorAgentId: "a-pred",
    successorAgentId: "z-succ",
    handoffId: "hoff-start-order",
    epoch: 1,
    boundAt: "2027-01-01T00:00:05.000Z",
  });
  // Insert a row on a-pred directly in the table after binding to simulate crash post-revert.
  db.write((sql) => {
    sql.run(
      "INSERT INTO agent_message_queue_items (" +
        "recipient_id, id_json, seq, enqueued_at, text_json, attachments_json, source_json, " +
        "author_json, session_mode_json, provider_switch_json, delivery_class, max_queue_wait_ms, " +
        "origin_transport, unarchive, clear_pending_permissions, urgency, held, state, " +
        "dispatch_attempted_at, fingerprint_json" +
        ") VALUES (?, ?, ?, ?, ?, ?, ?, NULL, NULL, NULL, NULL, NULL, NULL, 0, 0, NULL, 0, 'queued', NULL, NULL)",
      "a-pred",
      JSON.stringify("m-cleared-queued"),
      10,
      "2027-01-01T00:00:06.000Z",
      JSON.stringify("tombstoned queued"),
      "[]",
      JSON.stringify(peer),
    );
    sql.run(
      "INSERT INTO agent_message_queue_items (" +
        "recipient_id, id_json, seq, enqueued_at, text_json, attachments_json, source_json, " +
        "author_json, session_mode_json, provider_switch_json, delivery_class, max_queue_wait_ms, " +
        "origin_transport, unarchive, clear_pending_permissions, urgency, held, state, " +
        "dispatch_attempted_at, fingerprint_json" +
        ") VALUES (?, ?, ?, ?, ?, ?, ?, NULL, NULL, NULL, NULL, NULL, NULL, 0, 0, NULL, 0, 'queued', NULL, NULL)",
      "a-pred",
      JSON.stringify("m-late-queued"),
      11,
      "2027-01-01T00:00:07.000Z",
      JSON.stringify("late queued on active pred"),
      "[]",
      JSON.stringify(peer),
    );
  });

  // Also test evidence failure on active b-pred: queued row migrates, dispatching row stays.
  await store.enqueue({
    id: "m-b-disp",
    recipientId: "b-pred",
    enqueuedAt: "2027-01-01T00:00:08.000Z",
    text: "b dispatching",
    attachments: [],
    source: peer,
    unarchive: false,
    clearPendingPermissions: false,
    urgency: null,
    held: false,
  });
  await store.markDispatching("b-pred", ["m-b-disp"], "2027-01-01T00:00:09.000Z");
  await store.bindHandoff({
    predecessorAgentId: "b-pred",
    successorAgentId: "b-succ",
    handoffId: "hoff-b",
    epoch: 1,
    boundAt: "2027-01-01T00:00:10.000Z",
  });
  db.write((sql) => {
    sql.run(
      "INSERT INTO agent_message_queue_items (" +
        "recipient_id, id_json, seq, enqueued_at, text_json, attachments_json, source_json, " +
        "author_json, session_mode_json, provider_switch_json, delivery_class, max_queue_wait_ms, " +
        "origin_transport, unarchive, clear_pending_permissions, urgency, held, state, " +
        "dispatch_attempted_at, fingerprint_json" +
        ") VALUES (?, ?, ?, ?, ?, ?, ?, NULL, NULL, NULL, NULL, NULL, NULL, 0, 0, NULL, 0, 'queued', NULL, NULL)",
      "b-pred",
      JSON.stringify("m-b-queued"),
      12,
      "2027-01-01T00:00:11.000Z",
      JSON.stringify("b queued migrates"),
      "[]",
      JSON.stringify(peer),
    );
  });

  const purged: string[] = [];
  const dispatchedOrder: Array<{ recipientId: string; ids: readonly string[] }> = [];
  const delivery = createAgentMessageDelivery({
    store,
    paseoHome: home,
    isRunning: () => false,
    recipientStatus: async (agentId) => {
      if (agentId === "a-pred") {
        return { status: "active", clearedMessageIds: ["m-cleared-queued", "m-cleared-disp"] };
      }
      return { status: "active" };
    },
    onClearedMessageIdsPurged: (_id, ids) => {
      purged.push(...ids);
    },
    readDeliveryEvidence: async (agentId) => {
      if (agentId === "b-pred") {
        throw new Error("evidence unavailable");
      }
      return { matches: [], lastPrompt: null };
    },
    schedule: (_ms, cb) => {
      const timer = setTimeout(cb, 5);
      timer.unref?.();
      return () => clearTimeout(timer);
    },
    dispatch: async (req) => {
      dispatchedOrder.push({ recipientId: req.recipientId, ids: req.messageIds });
      return "turn_started";
    },
    onError: () => undefined,
  });

  await delivery.start();
  await expect
    .poll(
      () =>
        dispatchedOrder.some((d) => d.recipientId === "z-succ") &&
        dispatchedOrder.some((d) => d.recipientId === "b-succ"),
      { timeout: 5_000 },
    )
    .toBe(true);

  expect(purged.sort()).toEqual(["m-cleared-disp", "m-cleared-queued"]);
  const zIds = dispatchedOrder.filter((d) => d.recipientId === "z-succ").flatMap((d) => d.ids);
  expect(zIds).toEqual(["m-succ-first", "m-live-move", "m-late-queued"]);
  expect(dispatchedOrder.filter((d) => d.recipientId === "b-succ").flatMap((d) => d.ids)).toEqual([
    "m-b-queued",
  ]);
  expect((await store.listByRecipient("b-pred")).map((r) => r.id)).toEqual(["m-b-disp"]);
  await delivery.close();
});

test("multi-hop bind computes hopCount=2, reconciles deduplicated receipts, skips relocating withdrawn items, and forwards JoinedPrompt.recipientId", async () => {
  const home = await createHome();
  const db = openDb(home);
  const baseStore = createSqliteAgentMessageQueueStore(db);
  let releaseEnqueue!: () => void;
  const enqueueGate = new Promise<void>((resolve) => {
    releaseEnqueue = resolve;
  });
  let interceptId: string | null = null;
  let notifyIntercepted!: () => void;
  const intercepted = new Promise<void>((resolve) => {
    notifyIntercepted = resolve;
  });
  const wrappedStore: AgentMessageQueueStore = {
    ...baseStore,
    async enqueue(input) {
      if (interceptId && input.id === interceptId) {
        notifyIntercepted();
        await enqueueGate;
        // Bind w-pred -> c directly in store while delivery still thinks w-pred is unbound.
        await baseStore.bindHandoff({
          predecessorAgentId: input.recipientId,
          successorAgentId: "c",
          handoffId: "h-race-withdraw",
          epoch: 1,
          boundAt: "2027-01-01T00:00:00.000Z",
        });
      }
      return baseStore.enqueue(input);
    },
  };

  let busy = true;
  const directRecipients: string[] = [];
  const delivery = createAgentMessageDelivery({
    store: wrappedStore,
    paseoHome: home,
    isRunning: () => busy,
    schedule: (_ms, cb) => {
      const timer = setTimeout(cb, 5);
      timer.unref?.();
      return () => clearTimeout(timer);
    },
    dispatch: async () => "turn_started",
    onError: () => undefined,
  });
  await delivery.start();

  // Multi-hop hopCount + deduplicated receipt settlement.
  const dupDispatchCalls: string[] = [];
  const dupOnC = await delivery.enqueue({
    recipientId: "c",
    messageId: "m-dup",
    text: "shared",
    fingerprint: "fp-dup",
    source: peer,
  });
  const dupOnA = await delivery.enqueue({
    recipientId: "a",
    messageId: "m-dup",
    text: "shared",
    fingerprint: "fp-dup",
    source: peer,
    onDispatch: (disp) => {
      dupDispatchCalls.push(disp);
    },
  });
  const hopOnA = await delivery.enqueue({
    recipientId: "a",
    messageId: "m-hop",
    text: "two hops",
    source: peer,
  });
  await delivery.bindHandoff({
    predecessorAgentId: "b",
    successorAgentId: "c",
    handoffId: "h-bc",
    epoch: 1,
  });
  const boundAB = await delivery.bindHandoff({
    predecessorAgentId: "a",
    successorAgentId: "b",
    handoffId: "h-ab",
    epoch: 1,
  });
  expect(boundAB).toMatchObject({ ok: true, targetAgentId: "c", deduplicatedIds: ["m-dup"] });
  expect(delivery.pendingMessageIds("a")).toEqual([]);
  const cItems = await delivery.list("c");
  expect(cItems.items.map((i) => i.id)).toEqual(["m-dup", "m-hop"]);
  expect(hopOnA.dispatched).toBeTruthy();
  // P3: check the migrated item's own forwarding metadata while it is still durable in c's inbox.
  const migratedReceipt = await delivery.enqueue({
    recipientId: "c",
    messageId: "m-hop",
    text: "two hops",
    source: peer,
  });
  expect(migratedReceipt).toMatchObject({
    resolvedAgentId: "c",
    forwardedFromAgentId: "a",
    hopCount: 2,
  });
  busy = false;
  await delivery.notifyTurnEnded("c");
  await expect(dupOnC.dispatched).resolves.toBe("turn_started");
  await expect(dupOnA.dispatched).resolves.toBe("turn_started");
  expect(dupDispatchCalls).toEqual(["turn_started"]);
  await expect(hopOnA.dispatched).resolves.toBe("turn_started");

  // Withdrawn item during redirected async store.enqueue must never appear in c's inbox.
  busy = true;
  interceptId = "m-withdrawn-redir";
  const pendingEnqueue = delivery.enqueue({
    recipientId: "w-pred",
    messageId: "m-withdrawn-redir",
    text: "withdraw me",
    source: peer,
  });
  await intercepted;
  await delivery.clearRecipient("w-pred", "archived");
  const savedItemPromise = pendingEnqueue.catch(() => undefined);
  releaseEnqueue();
  await savedItemPromise;
  expect(delivery.pendingMessageIds("c")).not.toContain("m-withdrawn-redir");
  await expect
    .poll(async () => (await baseStore.listByRecipient("c")).map((r) => r.id), { timeout: 5_000 })
    .not.toContain("m-withdrawn-redir");

  // sendDirect passes resolved recipientId inside JoinedPrompt and returns forwarding metadata.
  const directRes = await delivery.sendDirect(
    {
      recipientId: "a",
      prompt: "direct via handoff",
      activeTurnBehavior: "interrupt",
    },
    async (joined) => {
      directRecipients.push(joined.recipientId);
      return { disposition: "turn_started", started: Promise.resolve() };
    },
  );
  expect(directRecipients).toEqual(["c"]);
  expect(directRes).toMatchObject({
    disposition: "turn_started",
    resolvedAgentId: "c",
    forwardedFromAgentId: "a",
    hopCount: 2,
  });
  await delivery.close();
});

test("start quarantines unsubmitted dispatching fingerprint conflicts without aborting startup and purges tombstones globally before any migration", async () => {
  const home = await createHome();
  const db = openDb(home);
  const store = createSqliteAgentMessageQueueStore(db);

  // Finding 3: a-pred has unsubmitted dispatching row colliding with z-succ's different fingerprint.
  await store.enqueue({
    id: "m-fp-clash",
    recipientId: "a-pred",
    enqueuedAt: "2027-01-01T00:00:00.000Z",
    text: "from pred",
    attachments: [],
    source: peer,
    unarchive: false,
    clearPendingPermissions: false,
    urgency: null,
    held: false,
    fingerprint: "fp-pred",
  });
  await store.markDispatching("a-pred", ["m-fp-clash"], "2027-01-01T00:00:01.000Z");
  await store.enqueue({
    id: "m-fp-clash",
    recipientId: "z-succ",
    enqueuedAt: "2027-01-01T00:00:02.000Z",
    text: "from succ",
    attachments: [],
    source: peer,
    unarchive: false,
    clearPendingPermissions: false,
    urgency: null,
    held: false,
    fingerprint: "fp-succ",
  });
  await store.bindHandoff({
    predecessorAgentId: "a-pred",
    successorAgentId: "z-succ",
    handoffId: "h-startup-clash",
    epoch: 1,
    boundAt: "2027-01-01T00:00:03.000Z",
  });
  await store.enqueue({
    id: "m-other-ok",
    recipientId: "other-agent",
    enqueuedAt: "2027-01-01T00:00:04.000Z",
    text: "must still restore",
    attachments: [],
    source: peer,
    unarchive: false,
    clearPendingPermissions: false,
    urgency: null,
    held: false,
  });

  // Finding 6 (both sort orders): tombstoned row on successor must be purged globally before predecessor migrates.
  // Order 1: pred ("a2-pred") sorts BEFORE succ ("z2-succ"), equal fingerprints.
  await store.enqueue({
    id: "m-global-eq",
    recipientId: "z2-succ",
    enqueuedAt: "2027-01-01T00:00:05.000Z",
    text: "eq succ tombstoned",
    attachments: [],
    source: peer,
    unarchive: false,
    clearPendingPermissions: false,
    urgency: null,
    held: false,
    fingerprint: "fp-eq",
  });
  await store.enqueue({
    id: "m-global-eq",
    recipientId: "a2-pred",
    enqueuedAt: "2027-01-01T00:00:06.000Z",
    text: "eq pred survives",
    attachments: [],
    source: peer,
    unarchive: false,
    clearPendingPermissions: false,
    urgency: null,
    held: false,
    fingerprint: "fp-eq",
  });
  await store.markDispatching("a2-pred", ["m-global-eq"], "2027-01-01T00:00:07.000Z");
  await store.bindHandoff({
    predecessorAgentId: "a2-pred",
    successorAgentId: "z2-succ",
    handoffId: "h-global-eq",
    epoch: 1,
    boundAt: "2027-01-01T00:00:08.000Z",
  });

  // Order 2: pred ("z3-pred") sorts AFTER succ ("a3-succ"), unequal fingerprints.
  await store.enqueue({
    id: "m-global-neq",
    recipientId: "a3-succ",
    enqueuedAt: "2027-01-01T00:00:09.000Z",
    text: "neq succ tombstoned",
    attachments: [],
    source: peer,
    unarchive: false,
    clearPendingPermissions: false,
    urgency: null,
    held: false,
    fingerprint: "fp-tomb",
  });
  await store.enqueue({
    id: "m-global-neq",
    recipientId: "z3-pred",
    enqueuedAt: "2027-01-01T00:00:10.000Z",
    text: "neq pred survives",
    attachments: [],
    source: peer,
    unarchive: false,
    clearPendingPermissions: false,
    urgency: null,
    held: false,
    fingerprint: "fp-live",
  });
  await store.markDispatching("z3-pred", ["m-global-neq"], "2027-01-01T00:00:11.000Z");
  await store.bindHandoff({
    predecessorAgentId: "z3-pred",
    successorAgentId: "a3-succ",
    handoffId: "h-global-neq",
    epoch: 1,
    boundAt: "2027-01-01T00:00:12.000Z",
  });

  const errors: Array<{ recipientId: string; messageIds: readonly string[]; message: string }> = [];
  const delivered: Array<{ recipientId: string; ids: readonly string[]; text: string }> = [];
  const delivery = createAgentMessageDelivery({
    store,
    paseoHome: home,
    isRunning: () => false,
    recipientStatus: async (agentId) => {
      if (agentId === "z2-succ") {
        return { status: "active", clearedMessageIds: ["m-global-eq"] };
      }
      if (agentId === "a3-succ") {
        return { status: "active", clearedMessageIds: ["m-global-neq"] };
      }
      return { status: "active" };
    },
    readDeliveryEvidence: async () => ({ matches: [], lastPrompt: null }),
    schedule: (_ms, cb) => {
      const timer = setTimeout(cb, 5);
      timer.unref?.();
      return () => clearTimeout(timer);
    },
    dispatch: async (req) => {
      delivered.push({
        recipientId: req.recipientId,
        ids: req.messageIds,
        text: typeof req.prompt === "string" ? req.prompt : JSON.stringify(req.prompt),
      });
      return "turn_started";
    },
    onError: (err, ctx) => {
      errors.push({
        recipientId: ctx.recipientId,
        messageIds: ctx.messageIds,
        message: err instanceof Error ? err.message : String(err),
      });
    },
  });

  await delivery.start();
  await expect
    .poll(
      () =>
        delivered.some((d) => d.recipientId === "other-agent" && d.ids.includes("m-other-ok")) &&
        delivered.some((d) => d.recipientId === "z2-succ" && d.ids.includes("m-global-eq")) &&
        delivered.some((d) => d.recipientId === "a3-succ" && d.ids.includes("m-global-neq")),
      { timeout: 5_000 },
    )
    .toBe(true);

  expect(
    errors.some(
      (e) =>
        e.recipientId === "a-pred" &&
        e.messageIds.includes("m-fp-clash") &&
        e.message.includes("handoff_migration_fingerprint_conflict"),
    ),
  ).toBe(true);
  // Both conflicting durable rows remain preserved.
  expect((await store.listByRecipient("a-pred")).map((r) => r.id)).toEqual(["m-fp-clash"]);
  expect(
    delivered.find((d) => d.recipientId === "z2-succ" && d.ids.includes("m-global-eq"))?.text,
  ).toContain("eq pred survives");
  expect(
    delivered.find((d) => d.recipientId === "a3-succ" && d.ids.includes("m-global-neq"))?.text,
  ).toContain("neq pred survives");
  await delivery.close();
});

test("withdrawn redirected duplicate never deletes the successor's independently owned row and direct handoff race returns updated route", async () => {
  const home = await createHome();
  const db = openDb(home);
  const baseStore = createSqliteAgentMessageQueueStore(db);
  let releaseEnqueue!: () => void;
  const enqueueGate = new Promise<void>((r) => {
    releaseEnqueue = r;
  });
  let notifyIntercepted!: () => void;
  const intercepted = new Promise<void>((r) => {
    notifyIntercepted = r;
  });
  const wrappedStore: AgentMessageQueueStore = {
    ...baseStore,
    async enqueue(input) {
      if (input.recipientId === "dup-pred" && input.id === "m-owned-by-succ") {
        notifyIntercepted();
        await enqueueGate;
        await baseStore.bindHandoff({
          predecessorAgentId: "dup-pred",
          successorAgentId: "dup-succ",
          handoffId: "h-dup-withdraw",
          epoch: 1,
          boundAt: "2027-01-01T00:00:00.000Z",
        });
      }
      return baseStore.enqueue(input);
    },
  };

  let busy = true;
  const delivered: Array<{ recipientId: string; ids: readonly string[] }> = [];
  const delivery = createAgentMessageDelivery({
    store: wrappedStore,
    paseoHome: home,
    isRunning: () => busy,
    schedule: (_ms, cb) => {
      const timer = setTimeout(cb, 5);
      timer.unref?.();
      return () => clearTimeout(timer);
    },
    dispatch: async (req) => {
      delivered.push({ recipientId: req.recipientId, ids: req.messageIds });
      return "turn_started";
    },
    onError: () => undefined,
  });
  await delivery.start();

  // Finding 5: dup-succ independently owns m-owned-by-succ.
  const ownerReceipt = await delivery.enqueue({
    recipientId: "dup-succ",
    messageId: "m-owned-by-succ",
    text: "owned",
    fingerprint: "fp-owned",
    source: peer,
  });
  const racingWithdraw = delivery.enqueue({
    recipientId: "dup-pred",
    messageId: "m-owned-by-succ",
    text: "owned",
    fingerprint: "fp-owned",
    source: peer,
  });
  await intercepted;
  await delivery.clearRecipient("dup-pred", "archived");
  releaseEnqueue();
  await racingWithdraw.catch(() => undefined);

  // Successor's durable row MUST survive and dispatch normally.
  expect((await baseStore.listByRecipient("dup-succ")).map((r) => r.id)).toContain(
    "m-owned-by-succ",
  );
  busy = false;
  await delivery.notifyTurnEnded("dup-succ");
  await expect(ownerReceipt.dispatched).resolves.toBe("turn_started");
  expect(
    delivered.some((d) => d.recipientId === "dup-succ" && d.ids.includes("m-owned-by-succ")),
  ).toBe(true);

  // Finding 7: sendDirect hopping again while waiting in lane returns authoritative recipient + hopCount.
  let releaseLane!: () => void;
  const laneGate = new Promise<void>((r) => {
    releaseLane = r;
  });
  const firstDirect = delivery.sendDirect(
    { recipientId: "hop-1", prompt: "hold lane" },
    async () => {
      await laneGate;
      return { disposition: "turn_started", started: Promise.resolve() };
    },
  );
  const secondRecipients: string[] = [];
  const secondDirect = delivery.sendDirect(
    { recipientId: "hop-1", prompt: "must follow hop-2" },
    async (joined) => {
      secondRecipients.push(joined.recipientId);
      return { disposition: "turn_started", started: Promise.resolve() };
    },
  );
  await delivery.bindHandoff({
    predecessorAgentId: "hop-1",
    successorAgentId: "hop-2",
    handoffId: "h-lane-race",
    epoch: 1,
  });
  releaseLane();
  await firstDirect;
  const res = await secondDirect;
  expect(secondRecipients).toEqual(["hop-2"]);
  expect(res).toMatchObject({
    disposition: "turn_started",
    resolvedAgentId: "hop-2",
    forwardedFromAgentId: "hop-1",
    hopCount: 1,
  });
  await delivery.close();
});

test("transitive bind and handBack respect terminal archive fence and in-lane direct sends preserve order across fence", async () => {
  const home = await createHome();
  const db = openDb(home);
  const store = createSqliteAgentMessageQueueStore(db);
  let termStatus: "active" | "archived" = "active";
  let onStatusCheck: (() => void) | undefined;
  let releaseStatusGate!: () => void;
  let gateNextStatus = false;
  const delivered: string[] = [];
  const delivery = createAgentMessageDelivery({
    store,
    paseoHome: home,
    isRunning: () => false,
    recipientStatus: async (id) => {
      if (id === "t-term") {
        if (gateNextStatus) {
          gateNextStatus = false;
          onStatusCheck?.();
          await new Promise<void>((resolve) => {
            releaseStatusGate = resolve;
          });
        }
        return { status: termStatus };
      }
      return { status: "active" };
    },
    schedule: (_ms, cb) => {
      const timer = setTimeout(cb, 5);
      timer.unref?.();
      return () => clearTimeout(timer);
    },
    dispatch: async (req) => {
      if (req.recipientId === "hb-pred") throw new Error("transient failure");
      delivered.push(typeof req.prompt === "string" ? req.prompt : JSON.stringify(req.prompt));
      return "turn_started";
    },
    onError: () => undefined,
  });
  await delivery.start();

  // Finding 2a: transitive bind into a fenced terminal is refused without moving pred's rows.
  await delivery.bindHandoff({
    predecessorAgentId: "t-mid",
    successorAgentId: "t-term",
    handoffId: "h-mid-term",
    epoch: 1,
  });
  await store.enqueue({
    id: "m-trans-stay",
    recipientId: "t-pred",
    enqueuedAt: "2027-01-01T00:00:00.000Z",
    text: "stay on pred",
    attachments: [],
    source: peer,
    unarchive: false,
    clearPendingPermissions: false,
    urgency: null,
    held: false,
  });
  const releaseTermFence = delivery.beginArchiveGuard("t-term");
  const refusedTrans = await delivery.bindHandoff({
    predecessorAgentId: "t-pred",
    successorAgentId: "t-mid",
    handoffId: "h-pred-mid",
    epoch: 1,
  });
  expect(refusedTrans).toMatchObject({ ok: false, errorCode: "INVALID_HANDOFF" });
  expect((await store.listByRecipient("t-pred")).map((r) => r.id)).toEqual(["m-trans-stay"]);
  releaseTermFence();

  // Finding 1: completed archive of terminal before bind through active intermediate is refused.
  termStatus = "archived";
  const refusedArchivedTerm = await delivery.bindHandoff({
    predecessorAgentId: "t-pred",
    successorAgentId: "t-mid",
    handoffId: "h-pred-mid-archived",
    epoch: 1,
  });
  expect(refusedArchivedTerm).toMatchObject({ ok: false, errorCode: "INVALID_HANDOFF" });
  expect((await store.listByRecipient("t-pred")).map((r) => r.id)).toEqual(["m-trans-stay"]);
  termStatus = "active";

  // Finding 2b: live handBack does not migrate into a fenced terminal and never retries on predecessor.
  await delivery.close();
  const homeHb = await createHome();
  const dbHb = openDb(homeHb);
  const storeHb = createSqliteAgentMessageQueueStore(dbHb);
  let releaseDispatchFail!: () => void;
  const dispatchFailGate = new Promise<void>((r) => {
    releaseDispatchFail = r;
  });
  let hbDispatchEntered!: () => void;
  const hbEntered = new Promise<void>((r) => {
    hbDispatchEntered = r;
  });
  let hbBusy = false;
  let hbFailOnce = true;
  let hbPredDispatches = 0;
  const hbTermDispatched: string[] = [];
  const deliveryHb = createAgentMessageDelivery({
    store: storeHb,
    paseoHome: homeHb,
    isRunning: () => hbBusy,
    recipientStatus: async () => ({ status: "active" }),
    schedule: (_ms, cb) => {
      const timer = setTimeout(cb, 5);
      timer.unref?.();
      return () => clearTimeout(timer);
    },
    dispatch: async (req) => {
      if (req.recipientId === "hb-pred") {
        hbPredDispatches += 1;
        if (hbFailOnce) {
          hbFailOnce = false;
          hbDispatchEntered();
          await dispatchFailGate;
          throw new Error("dispatch rejected");
        }
        throw new Error("bound predecessor must never receive retry");
      }
      if (req.recipientId === "t-term") {
        hbTermDispatched.push(...req.messageIds);
      }
      return "turn_started";
    },
    onError: () => undefined,
  });
  await deliveryHb.start();
  const hbPending = deliveryHb
    .enqueue({
      recipientId: "hb-pred",
      messageId: "m-hb-fenced",
      text: "must stay on pred when term fenced",
      source: peer,
    })
    .catch(() => undefined);
  await hbEntered;
  hbBusy = true;
  const hbBound = await deliveryHb.bindHandoff({
    predecessorAgentId: "hb-pred",
    successorAgentId: "t-term",
    handoffId: "h-hb-fenced",
    epoch: 1,
  });
  expect(hbBound.ok).toBe(true);
  const releaseHbFence = deliveryHb.beginArchiveGuard("t-term");
  releaseDispatchFail();
  await hbPending;
  // Make predecessor idle while terminal fence is still raised: predecessor must never receive retry.
  hbBusy = false;
  await new Promise((r) => setTimeout(r, 30));
  expect(hbPredDispatches).toBe(1);
  expect((await storeHb.listByRecipient("hb-pred")).map((r) => r.id)).toEqual(["m-hb-fenced"]);
  expect((await storeHb.listByRecipient("hb-pred"))[0]?.state).toBe("queued");
  expect((await storeHb.listByRecipient("t-term")).some((r) => r.id === "m-hb-fenced")).toBe(false);
  // Release fence: deferred row migrates to terminal and dispatches there; predecessor stays at 1.
  releaseHbFence();
  await expect.poll(() => hbTermDispatched.includes("m-hb-fenced"), { timeout: 5_000 }).toBe(true);
  expect(hbPredDispatches).toBe(1);
  expect(await storeHb.listByRecipient("hb-pred")).toEqual([]);
  await deliveryHb.close();

  // Finding 5a: two in-lane direct sends waiting across an archive fence preserve FIFO order.
  const laneOrder: string[] = [];
  let blockerEnteredResolve!: () => void;
  const blockerEntered = new Promise<void>((r) => {
    blockerEnteredResolve = r;
  });
  let releaseBlocker!: () => void;
  const blockerGate = new Promise<void>((r) => {
    releaseBlocker = r;
  });
  const delivery2 = createAgentMessageDelivery({
    store,
    paseoHome: home,
    isRunning: () => false,
    recipientStatus: async (id) => {
      if (id === "t-term") {
        if (gateNextStatus) {
          gateNextStatus = false;
          onStatusCheck?.();
          await new Promise<void>((resolve) => {
            releaseStatusGate = resolve;
          });
        }
        return { status: termStatus };
      }
      return { status: "active" };
    },
    schedule: (_ms, cb) => {
      const timer = setTimeout(cb, 5);
      timer.unref?.();
      return () => clearTimeout(timer);
    },
    dispatch: async () => "turn_started",
    onError: () => undefined,
  });
  await delivery2.start();
  const blocker = delivery2.sendDirect({ recipientId: "ord-a", prompt: "block" }, async () => {
    blockerEnteredResolve();
    await blockerGate;
    return { disposition: "turn_started", started: Promise.resolve() };
  });
  await blockerEntered;
  const send1 = delivery2.sendDirect({ recipientId: "ord-a", prompt: "first" }, async () => {
    laneOrder.push("first");
    return { disposition: "turn_started", started: Promise.resolve() };
  });
  const send2 = delivery2.sendDirect({ recipientId: "ord-a", prompt: "second" }, async () => {
    laneOrder.push("second");
    return { disposition: "turn_started", started: Promise.resolve() };
  });
  const releaseOrdFence = delivery2.beginArchiveGuard("ord-a");
  releaseBlocker();
  await blocker;
  await new Promise((r) => setTimeout(r, 20));
  expect(laneOrder).toEqual([]);
  releaseOrdFence();
  await Promise.all([send1, send2]);
  expect(laneOrder).toEqual(["first", "second"]);

  // Finding 5b: enqueue re-checks archive fence raised during recipientStatus await.
  let enteredStatus!: () => void;
  const statusEntered = new Promise<void>((r) => {
    enteredStatus = r;
  });
  onStatusCheck = enteredStatus;
  gateNextStatus = true;
  const enqueueDuringRecheck = delivery2.enqueue({
    recipientId: "t-mid",
    messageId: "m-recheck-fence",
    text: "recheck",
    source: peer,
    unarchive: false,
  });
  await statusEntered;
  const releaseSecondFence = delivery2.beginArchiveGuard("t-term");
  releaseStatusGate();
  await new Promise((r) => setTimeout(r, 15));
  termStatus = "archived";
  releaseSecondFence();
  await expect(enqueueDuringRecheck).rejects.toThrow(/archived/i);
  expect((await store.listByRecipient("t-term")).some((r) => r.id === "m-recheck-fence")).toBe(
    false,
  );
  await delivery2.close();
});

test("redirected live duplicate colliding with pending dispatching owner fires callback once and matches owner settlement", async () => {
  for (const outcome of ["resolve", "reject"] as const) {
    const home = await createHome();
    const db = openDb(home);
    const baseStore = createSqliteAgentMessageQueueStore(db);
    let releaseOwnerDispatch!: () => void;
    const ownerDispatchGate = new Promise<void>((r) => {
      releaseOwnerDispatch = r;
    });
    let ownerDispatchStarted!: () => void;
    const ownerStarted = new Promise<void>((r) => {
      ownerDispatchStarted = r;
    });
    let releaseDupSave!: () => void;
    const dupSaveGate = new Promise<void>((r) => {
      releaseDupSave = r;
    });
    let dupSaveIntercepted!: () => void;
    const dupIntercepted = new Promise<void>((r) => {
      dupSaveIntercepted = r;
    });
    const wrappedStore: AgentMessageQueueStore = {
      ...baseStore,
      async enqueue(input) {
        if (input.recipientId === "dup-live-pred" && input.id === "m-live-dup") {
          dupSaveIntercepted();
          await dupSaveGate;
          await baseStore.bindHandoff({
            predecessorAgentId: "dup-live-pred",
            successorAgentId: "dup-live-succ",
            handoffId: `h-live-dup-${outcome}`,
            epoch: 1,
            boundAt: "2027-01-01T00:00:00.000Z",
          });
        }
        return baseStore.enqueue(input);
      },
    };
    const delivery = createAgentMessageDelivery({
      store: wrappedStore,
      paseoHome: home,
      isRunning: () => false,
      schedule: (_ms, cb) => {
        const timer = setTimeout(cb, 5);
        timer.unref?.();
        return () => clearTimeout(timer);
      },
      dispatch: async () => {
        ownerDispatchStarted();
        await ownerDispatchGate;
        if (outcome === "reject") throw new ArchivedAgentMessageError("dup-live-succ");
        return "turn_started";
      },
      onError: () => undefined,
    });
    await delivery.start();
    const ownerReceiptPromise = delivery.enqueue({
      recipientId: "dup-live-succ",
      messageId: "m-live-dup",
      text: "live dup",
      fingerprint: "fp-live",
      source: peer,
    });
    await ownerStarted;
    const dupCallbacks: string[] = [];
    const dupReceiptPromise = delivery.enqueue({
      recipientId: "dup-live-pred",
      messageId: "m-live-dup",
      text: "live dup",
      fingerprint: "fp-live",
      source: peer,
      onDispatch: (disp) => dupCallbacks.push(disp),
    });
    await dupIntercepted;
    releaseDupSave();
    const dupReceipt = await dupReceiptPromise;
    await new Promise((r) => setTimeout(r, 20));
    expect(dupCallbacks).toEqual([]);
    releaseOwnerDispatch();
    const ownerReceipt = await ownerReceiptPromise;
    if (outcome === "resolve") {
      await expect(ownerReceipt.dispatched).resolves.toBe("turn_started");
      await expect(dupReceipt.dispatched).resolves.toBe("turn_started");
      expect(dupCallbacks).toEqual(["turn_started"]);
    } else {
      await expect(ownerReceipt.dispatched).rejects.toBeInstanceOf(ArchivedAgentMessageError);
      await expect(dupReceipt.dispatched).rejects.toBeInstanceOf(ArchivedAgentMessageError);
      expect(dupCallbacks).toEqual([]);
    }
    await delivery.close();
  }
});

test("unresolved dispatch tombstone defers matching live duplicate across restarts until evidence succeeds", async () => {
  for (const evidenceOutcome of ["unsubmitted", "delivered"] as const) {
    const home = await createHome();
    const db = openDb(home);
    const store = createSqliteAgentMessageQueueStore(db);
    await store.enqueue({
      id: "m-shared",
      recipientId: "u-succ",
      enqueuedAt: "2027-01-01T00:00:00.000Z",
      text: "tombstoned dispatching",
      attachments: [],
      source: peer,
      unarchive: false,
      clearPendingPermissions: false,
      urgency: null,
      held: false,
      fingerprint: "fp-shared",
    });
    await store.markDispatching("u-succ", ["m-shared"], "2027-01-01T00:00:01.000Z");
    await store.enqueue({
      id: "m-shared",
      recipientId: "u-pred",
      enqueuedAt: "2027-01-01T00:00:02.000Z",
      text: "live pred copy",
      attachments: [],
      source: peer,
      unarchive: false,
      clearPendingPermissions: false,
      urgency: null,
      held: false,
      fingerprint: "fp-shared",
    });
    await store.enqueue({
      id: "m-other",
      recipientId: "u-pred",
      enqueuedAt: "2027-01-01T00:00:03.000Z",
      text: "other migrates now",
      attachments: [],
      source: peer,
      unarchive: false,
      clearPendingPermissions: false,
      urgency: null,
      held: false,
    });
    await store.markDispatching("u-pred", ["m-shared", "m-other"], "2027-01-01T00:00:04.000Z");
    await store.bindHandoff({
      predecessorAgentId: "u-pred",
      successorAgentId: "u-succ",
      handoffId: `h-unresolved-tomb-${evidenceOutcome}`,
      epoch: 1,
      boundAt: "2027-01-01T00:00:05.000Z",
    });

    // Restart 1: evidence fails for u-succ; m-other migrates & delivers, m-shared stays preserved on u-pred.
    const delivered1: Array<{ ids: readonly string[]; text: string }> = [];
    const d1 = createAgentMessageDelivery({
      store,
      paseoHome: home,
      isRunning: () => false,
      recipientStatus: async (id) =>
        id === "u-succ"
          ? { status: "active", clearedMessageIds: ["m-shared"] }
          : { status: "active" },
      readDeliveryEvidence: async (id) => {
        if (id === "u-succ") throw new Error("evidence offline");
        return { matches: [], lastPrompt: null };
      },
      schedule: (_ms, cb) => {
        const timer = setTimeout(cb, 5);
        timer.unref?.();
        return () => clearTimeout(timer);
      },
      dispatch: async (req) => {
        delivered1.push({
          ids: req.messageIds,
          text: typeof req.prompt === "string" ? req.prompt : JSON.stringify(req.prompt),
        });
        return "turn_started";
      },
      onError: () => undefined,
    });
    await d1.start();
    await expect
      .poll(() => delivered1.some((d) => d.ids.includes("m-other")), { timeout: 5_000 })
      .toBe(true);
    expect((await store.listByRecipient("u-pred")).map((r) => r.id)).toEqual(["m-shared"]);

    // Finding 1 (R4): non-forced archive boundary refuses while skipped live row remains protected.
    const withdrawnEvents: Array<{ recipientId: string; id: string; reason: string }> = [];
    d1.onWithdrawn((event) => {
      withdrawnEvents.push({
        recipientId: event.recipientId,
        id: event.id,
        reason: event.reason,
      });
    });
    expect(await d1.getArchiveQueueGuard("u-pred")).toEqual({
      boundSuccessorId: null,
      undeliveredCount: 1,
    });
    await expect(d1.migrateQueuedForBoundPredecessor("u-pred")).rejects.toBeInstanceOf(
      AgentQueueNonEmptyError,
    );
    expect((await store.listByRecipient("u-pred")).map((r) => r.id)).toEqual(["m-shared"]);
    expect(withdrawnEvents).toEqual([]);

    // Finding 4: idempotent bind retry between restarts must NOT consume the protected duplicate.
    const retryBind = await d1.bindHandoff({
      predecessorAgentId: "u-pred",
      successorAgentId: "u-succ",
      handoffId: `h-unresolved-tomb-${evidenceOutcome}`,
      epoch: 1,
    });
    expect(retryBind).toMatchObject({ ok: true, idempotent: true, migratedRecords: [] });
    expect((await store.listByRecipient("u-pred")).map((r) => r.id)).toEqual(["m-shared"]);
    expect((await store.listByRecipient("u-succ")).map((r) => r.id)).toEqual(["m-shared"]);
    await d1.close();

    // Restart 2: evidence resolves cleanly.
    const delivered2: Array<{ ids: readonly string[]; text: string }> = [];
    const onDeliveredRows: Array<{ recipientId: string; id: string }> = [];
    const d2 = createAgentMessageDelivery({
      store,
      paseoHome: home,
      isRunning: () => false,
      recipientStatus: async (id) =>
        id === "u-succ"
          ? { status: "active", clearedMessageIds: ["m-shared"] }
          : { status: "active" },
      readDeliveryEvidence: async () =>
        evidenceOutcome === "delivered"
          ? {
              matches: [
                {
                  type: "user_message",
                  text: "tombstoned dispatching",
                  clientMessageId: "m-shared",
                },
              ],
              lastPrompt: null,
            }
          : { matches: [], lastPrompt: null },
      onDelivered: async (record) => {
        onDeliveredRows.push({ recipientId: record.recipientId, id: record.id });
      },
      schedule: (_ms, cb) => {
        const timer = setTimeout(cb, 5);
        timer.unref?.();
        return () => clearTimeout(timer);
      },
      dispatch: async (req) => {
        delivered2.push({
          ids: req.messageIds,
          text: typeof req.prompt === "string" ? req.prompt : JSON.stringify(req.prompt),
        });
        return "turn_started";
      },
      onError: () => undefined,
    });
    await d2.start();
    if (evidenceOutcome === "unsubmitted") {
      await expect
        .poll(() => delivered2.some((d) => d.ids.includes("m-shared")), { timeout: 5_000 })
        .toBe(true);
      expect(delivered2.find((d) => d.ids.includes("m-shared"))?.text).toContain("live pred copy");
    } else {
      await new Promise((r) => setTimeout(r, 30));
      expect(delivered2).toEqual([]);
      expect(onDeliveredRows).toContainEqual({ recipientId: "u-succ", id: "m-shared" });
      expect(onDeliveredRows).toContainEqual({ recipientId: "u-pred", id: "m-shared" });
      expect(await store.listByRecipient("u-pred")).toEqual([]);
      expect(await store.listByRecipient("u-succ")).toEqual([]);
    }
    await d2.close();
  }
});

test("enqueueMessage and sendDirect have no unguarded microtask gap after fence wait", async () => {
  const home = await createHome();
  const db = openDb(home);
  const baseStore = createSqliteAgentMessageQueueStore(db);
  let eqFence2RaisedAtSave: boolean | null = null;
  let eqFence2Raised = false;
  const wrappedStore: AgentMessageQueueStore = {
    ...baseStore,
    async enqueue(input) {
      if (input.id === "m-eq-micro") {
        eqFence2RaisedAtSave = eqFence2Raised;
      }
      return baseStore.enqueue(input);
    },
  };
  const delivery = createAgentMessageDelivery({
    store: wrappedStore,
    paseoHome: home,
    isRunning: () => false,
    recipientStatus: async () => ({ status: "active" }),
    schedule: (_ms, cb) => {
      const timer = setTimeout(cb, 5);
      timer.unref?.();
      return () => clearTimeout(timer);
    },
    dispatch: async () => "turn_started",
    onError: () => undefined,
  });
  await delivery.start();

  // Enqueue: Tick 2 continuation must call admit/save synchronously before a Tick 2 fence raise.
  const releaseEqFence1 = delivery.beginArchiveGuard("ord-eq");
  const eqPromise = delivery.enqueue({
    recipientId: "ord-eq",
    messageId: "m-eq-micro",
    text: "no microtask gap",
    source: peer,
  });
  let releaseEqFence2: (() => void) | undefined;
  releaseEqFence1();
  void Promise.resolve().then(() =>
    Promise.resolve().then(() => {
      eqFence2Raised = true;
      releaseEqFence2 = delivery.beginArchiveGuard("ord-eq");
      return undefined;
    }),
  );
  await eqPromise;
  releaseEqFence2?.();
  expect(eqFence2RaisedAtSave).toBe(false);

  // Direct (in-lane): Tick 2 continuation must call send synchronously before a Tick 2 mutation.
  let boundDuringGap = false;
  let boundAtSend: boolean | null = null;
  let releaseLaneBlocker!: () => void;
  const laneBlockerGate = new Promise<void>((r) => {
    releaseLaneBlocker = r;
  });
  let laneBlockerStarted!: () => void;
  const laneStarted = new Promise<void>((r) => {
    laneBlockerStarted = r;
  });
  const laneBlocker = delivery.sendDirect(
    { recipientId: "dir-sync", prompt: "block" },
    async () => {
      laneBlockerStarted();
      await laneBlockerGate;
      return { disposition: "turn_started", started: Promise.resolve() };
    },
  );
  await laneStarted;
  const dirPromise = delivery.sendDirect(
    { recipientId: "dir-sync", prompt: "direct no gap" },
    async () => {
      boundAtSend = boundDuringGap;
      return { disposition: "turn_started", started: Promise.resolve() };
    },
  );
  const releaseDirFence = delivery.beginArchiveGuard("dir-sync");
  releaseLaneBlocker();
  await laneBlocker;
  await new Promise((r) => setTimeout(r, 15));
  releaseDirFence();
  void Promise.resolve().then(() =>
    Promise.resolve().then(() => {
      boundDuringGap = true;
      void delivery.bindHandoff({
        predecessorAgentId: "dir-sync",
        successorAgentId: "dir-sync-b",
        handoffId: "h-dir-sync",
        epoch: 1,
      });
      return undefined;
    }),
  );
  await dirPromise;
  expect(boundAtSend).toBe(false);

  // Direct (unpinned and pinned): bind landing before the lane callback runs redirects or rejects without calling send on pred.
  for (const pinned of [false, true]) {
    const pred = pinned ? "dir-pin-a" : "dir-unpin-a";
    const succ = pinned ? "dir-pin-b" : "dir-unpin-b";
    const calledOn: string[] = [];
    let releaseBlocker!: () => void;
    const blockerGate = new Promise<void>((r) => {
      releaseBlocker = r;
    });
    let blockerStarted!: () => void;
    const started = new Promise<void>((r) => {
      blockerStarted = r;
    });
    const blocker = delivery.sendDirect({ recipientId: pred, prompt: "block" }, async () => {
      blockerStarted();
      await blockerGate;
      return { disposition: "turn_started", started: Promise.resolve() };
    });
    await started;
    const sendPromise = delivery.sendDirect(
      {
        recipientId: pred,
        prompt: "bound before resume",
        ...(pinned ? { pinRecipient: true } : {}),
      },
      async (joined) => {
        calledOn.push(joined.recipientId);
        return { disposition: "turn_started", started: Promise.resolve() };
      },
    );
    const bound = await delivery.bindHandoff({
      predecessorAgentId: pred,
      successorAgentId: succ,
      handoffId: `h-dir-micro-${pinned}`,
      epoch: 1,
    });
    expect(bound.ok).toBe(true);
    releaseBlocker();
    await blocker;
    if (pinned) {
      await expect(sendPromise).rejects.toBeInstanceOf(AgentHandoffScopeError);
      expect(calledOn).toEqual([]);
    } else {
      const redirected = await sendPromise;
      expect(redirected).toMatchObject({
        resolvedAgentId: succ,
        forwardedFromAgentId: pred,
        hopCount: 1,
      });
      expect(calledOn).toEqual([succ]);
    }
  }
  await delivery.close();
});

test("route extension preserves intermediate tombstone protection across restarts and archive guard", async () => {
  for (const evidenceOutcome of ["unsubmitted", "delivered"] as const) {
    const home = await createHome();
    const db = openDb(home);
    const store = createSqliteAgentMessageQueueStore(db);
    await store.enqueue({
      id: "m-shared",
      recipientId: "u-b",
      enqueuedAt: "2027-01-01T00:00:00.000Z",
      text: "tombstoned on b",
      attachments: [],
      source: peer,
      unarchive: false,
      clearPendingPermissions: false,
      urgency: null,
      held: false,
      fingerprint: "fp-shared",
    });
    await store.markDispatching("u-b", ["m-shared"], "2027-01-01T00:00:01.000Z");
    await store.enqueue({
      id: "m-shared",
      recipientId: "u-a",
      enqueuedAt: "2027-01-01T00:00:02.000Z",
      text: "live pred copy",
      attachments: [],
      source: peer,
      unarchive: false,
      clearPendingPermissions: false,
      urgency: null,
      held: false,
      fingerprint: "fp-shared",
    });
    await store.enqueue({
      id: "m-unrelated",
      recipientId: "u-a",
      enqueuedAt: "2027-01-01T00:00:03.000Z",
      text: "unrelated migrates now",
      attachments: [],
      source: peer,
      unarchive: false,
      clearPendingPermissions: false,
      urgency: null,
      held: false,
    });
    await store.enqueue({
      id: "m-b-move",
      recipientId: "u-b",
      enqueuedAt: "2027-01-01T00:00:03.500Z",
      text: "b queued moves to c",
      attachments: [],
      source: peer,
      unarchive: false,
      clearPendingPermissions: false,
      urgency: null,
      held: false,
    });
    await store.markDispatching("u-a", ["m-shared", "m-unrelated"], "2027-01-01T00:00:04.000Z");
    await store.bindHandoff({
      predecessorAgentId: "u-a",
      successorAgentId: "u-b",
      handoffId: `h-ext-ab-${evidenceOutcome}`,
      epoch: 1,
      boundAt: "2027-01-01T00:00:05.000Z",
    });

    const delivered1: Array<{ recipientId: string; ids: readonly string[]; text: string }> = [];
    let uBBusy = true;
    const d1 = createAgentMessageDelivery({
      store,
      paseoHome: home,
      isRunning: (id) => id === "u-b" && uBBusy,
      recipientStatus: async (id) =>
        id === "u-b" ? { status: "active", clearedMessageIds: ["m-shared"] } : { status: "active" },
      readDeliveryEvidence: async (id) => {
        if (id === "u-b") throw new Error("evidence offline");
        return { matches: [], lastPrompt: null };
      },
      schedule: (_ms, cb) => {
        const timer = setTimeout(cb, 5);
        timer.unref?.();
        return () => clearTimeout(timer);
      },
      dispatch: async (req) => {
        delivered1.push({
          recipientId: req.recipientId,
          ids: req.messageIds,
          text: typeof req.prompt === "string" ? req.prompt : JSON.stringify(req.prompt),
        });
        return "turn_started";
      },
      onError: () => undefined,
    });
    await d1.start();
    // Wait until m-unrelated migrated off u-a onto (busy) u-b, while m-shared stayed protected on u-a.
    await expect
      .poll(async () => (await store.listByRecipient("u-b")).some((r) => r.id === "m-unrelated"), {
        timeout: 5_000,
      })
      .toBe(true);
    expect((await store.listByRecipient("u-a")).map((r) => r.id)).toEqual(["m-shared"]);

    // Extend route u-b -> u-c: u-b's unrelated queued rows move to u-c, while u-a's m-shared stays protected.
    const ext = await d1.bindHandoff({
      predecessorAgentId: "u-b",
      successorAgentId: "u-c",
      handoffId: `h-ext-bc-${evidenceOutcome}`,
      epoch: 1,
    });
    expect(ext.ok).toBe(true);
    uBBusy = false;
    await expect
      .poll(
        () =>
          delivered1.some((d) => d.recipientId === "u-c" && d.ids.includes("m-b-move")) &&
          delivered1.some((d) => d.recipientId === "u-c" && d.ids.includes("m-unrelated")),
        { timeout: 5_000 },
      )
      .toBe(true);

    const retry = await d1.bindHandoff({
      predecessorAgentId: "u-a",
      successorAgentId: "u-b",
      handoffId: `h-ext-ab-${evidenceOutcome}`,
      epoch: 1,
    });
    expect(retry).toMatchObject({ ok: true, idempotent: true, migratedRecords: [] });
    expect((await store.listByRecipient("u-a")).map((r) => r.id)).toEqual(["m-shared"]);
    expect((await store.listByRecipient("u-b")).map((r) => r.id)).toEqual(["m-shared"]);
    expect(delivered1.some((d) => d.recipientId === "u-c" && d.ids.includes("m-shared"))).toBe(
      false,
    );
    expect(await d1.getArchiveQueueGuard("u-a")).toEqual({
      boundSuccessorId: null,
      undeliveredCount: 1,
    });
    await d1.close();

    // Restart 2: evidence resolves on u-b.
    const delivered2: Array<{ recipientId: string; ids: readonly string[]; text: string }> = [];
    const onDeliveredRows: Array<{ recipientId: string; id: string }> = [];
    const d2 = createAgentMessageDelivery({
      store,
      paseoHome: home,
      isRunning: () => false,
      recipientStatus: async (id) =>
        id === "u-b" ? { status: "active", clearedMessageIds: ["m-shared"] } : { status: "active" },
      readDeliveryEvidence: async () =>
        evidenceOutcome === "delivered"
          ? {
              matches: [
                {
                  type: "user_message",
                  text: "tombstoned on b",
                  clientMessageId: "m-shared",
                },
              ],
              lastPrompt: null,
            }
          : { matches: [], lastPrompt: null },
      onDelivered: async (record) => {
        onDeliveredRows.push({ recipientId: record.recipientId, id: record.id });
      },
      schedule: (_ms, cb) => {
        const timer = setTimeout(cb, 5);
        timer.unref?.();
        return () => clearTimeout(timer);
      },
      dispatch: async (req) => {
        delivered2.push({
          recipientId: req.recipientId,
          ids: req.messageIds,
          text: typeof req.prompt === "string" ? req.prompt : JSON.stringify(req.prompt),
        });
        return "turn_started";
      },
      onError: () => undefined,
    });
    await d2.start();
    if (evidenceOutcome === "unsubmitted") {
      await expect
        .poll(() => delivered2.some((d) => d.recipientId === "u-c" && d.ids.includes("m-shared")), {
          timeout: 5_000,
        })
        .toBe(true);
      expect(delivered2.find((d) => d.ids.includes("m-shared"))?.text).toContain("live pred copy");
    } else {
      await new Promise((r) => setTimeout(r, 30));
      expect(delivered2).toEqual([]);
      expect(onDeliveredRows).toContainEqual({ recipientId: "u-b", id: "m-shared" });
      expect(onDeliveredRows).toContainEqual({ recipientId: "u-a", id: "m-shared" });
    }
    expect(await store.listByRecipient("u-a")).toEqual([]);
    expect(await store.listByRecipient("u-b")).toEqual([]);
    expect(await store.listByRecipient("u-c")).toEqual([]);
    await d2.close();
  }
});

test("deferred hand-back retries across terminal drift during status read and store target-CAS conflict", async () => {
  // Subcase A: B -> C binds and C is fenced while handBack("A") waits on recipientStatus("B").
  const homeA = await createHome();
  const dbA = openDb(homeA);
  const storeA = createSqliteAgentMessageQueueStore(dbA);
  let releaseDispatchFail!: () => void;
  const dispatchFailGate = new Promise<void>((r) => {
    releaseDispatchFail = r;
  });
  let dispatchEntered!: () => void;
  const enteredDispatch = new Promise<void>((r) => {
    dispatchEntered = r;
  });
  let releaseStatusB!: () => void;
  const statusBGate = new Promise<void>((r) => {
    releaseStatusB = r;
  });
  let statusBEntered!: () => void;
  const enteredStatusB = new Promise<void>((r) => {
    statusBEntered = r;
  });
  let gateStatusB = false;
  let aBusy = false;
  let aFailOnce = true;
  let cStatus: "active" | "archived" = "active";
  let notifyState: ((agentId: string) => void) | undefined;
  const dispatchesA = { a: 0, b: 0, c: 0 };
  const cIdsA: string[] = [];
  const deliveryA = createAgentMessageDelivery({
    store: storeA,
    paseoHome: homeA,
    isRunning: () => aBusy,
    subscribe: (notify) => {
      notifyState = notify;
      return () => {
        notifyState = undefined;
      };
    },
    recipientStatus: async (id) => {
      if (id === "drift-b" && gateStatusB) {
        gateStatusB = false;
        statusBEntered();
        await statusBGate;
      }
      if (id === "drift-c") return { status: cStatus };
      return { status: "active" };
    },
    schedule: (_ms, cb) => {
      const timer = setTimeout(cb, 5);
      timer.unref?.();
      return () => clearTimeout(timer);
    },
    dispatch: async (req) => {
      if (req.recipientId === "drift-a") {
        dispatchesA.a += 1;
        if (aFailOnce) {
          aFailOnce = false;
          dispatchEntered();
          await dispatchFailGate;
          throw new Error("dispatch rejected");
        }
        throw new Error("bound predecessor must never retry");
      }
      if (req.recipientId === "drift-b") dispatchesA.b += 1;
      if (req.recipientId === "drift-c") {
        dispatchesA.c += 1;
        cIdsA.push(...req.messageIds);
      }
      return "turn_started";
    },
    onError: () => undefined,
  });
  await deliveryA.start();
  const pendingA = deliveryA
    .enqueue({
      recipientId: "drift-a",
      messageId: "m-drift-status",
      text: "follow drift",
      source: peer,
    })
    .catch(() => undefined);
  await enteredDispatch;
  aBusy = true;
  expect(
    (
      await deliveryA.bindHandoff({
        predecessorAgentId: "drift-a",
        successorAgentId: "drift-b",
        handoffId: "h-drift-ab",
        epoch: 1,
      })
    ).ok,
  ).toBe(true);
  gateStatusB = true;
  releaseDispatchFail();
  await enteredStatusB;
  expect(
    (
      await deliveryA.bindHandoff({
        predecessorAgentId: "drift-b",
        successorAgentId: "drift-c",
        handoffId: "h-drift-bc",
        epoch: 1,
      })
    ).ok,
  ).toBe(true);
  const releaseFenceC = deliveryA.beginArchiveGuard("drift-c");
  aBusy = false;
  releaseStatusB();
  await pendingA;
  await new Promise((r) => setTimeout(r, 25));
  expect(dispatchesA).toEqual({ a: 1, b: 0, c: 0 });
  expect((await storeA.listByRecipient("drift-a")).map((r) => r.id)).toEqual(["m-drift-status"]);
  // Complete archive of drift-c under the fence, then release fence: no dispatch while archived.
  cStatus = "archived";
  releaseFenceC();
  await new Promise((r) => setTimeout(r, 30));
  expect(dispatchesA).toEqual({ a: 1, b: 0, c: 0 });
  expect((await storeA.listByRecipient("drift-a")).map((r) => r.id)).toEqual(["m-drift-status"]);
  // Unarchive drift-c via state event without any bind retry: deferred row wakes and migrates.
  cStatus = "active";
  notifyState?.("drift-c");
  await expect.poll(() => cIdsA.includes("m-drift-status"), { timeout: 5_000 }).toBe(true);
  expect(dispatchesA).toEqual({ a: 1, b: 0, c: 1 });
  expect(await storeA.listByRecipient("drift-a")).toEqual([]);
  await deliveryA.close();

  // Subcase B: B -> C binds directly in the store right before migration, triggering target-CAS conflict.
  const homeB = await createHome();
  const dbB = openDb(homeB);
  const baseStoreB = createSqliteAgentMessageQueueStore(dbB);
  let casInjected = false;
  const wrappedStoreB: AgentMessageQueueStore = {
    ...baseStoreB,
    async migrateQueuedForBoundPredecessor(predecessorAgentId, options) {
      if (
        !casInjected &&
        predecessorAgentId === "cas-a" &&
        options?.expectedTargetAgentId === "cas-b"
      ) {
        casInjected = true;
        await baseStoreB.bindHandoff({
          predecessorAgentId: "cas-b",
          successorAgentId: "cas-c",
          handoffId: "h-cas-bc",
          epoch: 1,
          boundAt: "2027-01-01T00:00:00.000Z",
        });
      }
      return baseStoreB.migrateQueuedForBoundPredecessor(predecessorAgentId, options);
    },
  };
  let releaseCasFail!: () => void;
  const casFailGate = new Promise<void>((r) => {
    releaseCasFail = r;
  });
  let casDispatchEntered!: () => void;
  const enteredCasDispatch = new Promise<void>((r) => {
    casDispatchEntered = r;
  });
  let casFailOnce = true;
  const dispatchesB = { a: 0, b: 0, c: 0 };
  const cIdsB: string[] = [];
  const deliveryB = createAgentMessageDelivery({
    store: wrappedStoreB,
    paseoHome: homeB,
    isRunning: () => false,
    recipientStatus: async () => ({ status: "active" }),
    schedule: (_ms, cb) => {
      const timer = setTimeout(cb, 5);
      timer.unref?.();
      return () => clearTimeout(timer);
    },
    dispatch: async (req) => {
      if (req.recipientId === "cas-a") {
        dispatchesB.a += 1;
        if (casFailOnce) {
          casFailOnce = false;
          casDispatchEntered();
          await casFailGate;
          throw new Error("dispatch rejected");
        }
        throw new Error("bound predecessor must never retry");
      }
      if (req.recipientId === "cas-b") dispatchesB.b += 1;
      if (req.recipientId === "cas-c") {
        dispatchesB.c += 1;
        cIdsB.push(...req.messageIds);
      }
      return "turn_started";
    },
    onError: () => undefined,
  });
  await deliveryB.start();
  const pendingB = deliveryB
    .enqueue({
      recipientId: "cas-a",
      messageId: "m-drift-cas",
      text: "follow cas drift",
      source: peer,
    })
    .catch(() => undefined);
  await enteredCasDispatch;
  expect(
    (
      await deliveryB.bindHandoff({
        predecessorAgentId: "cas-a",
        successorAgentId: "cas-b",
        handoffId: "h-cas-ab",
        epoch: 1,
      })
    ).ok,
  ).toBe(true);
  releaseCasFail();
  await pendingB;
  await expect.poll(() => cIdsB.includes("m-drift-cas"), { timeout: 5_000 }).toBe(true);
  expect(casInjected).toBe(true);
  expect(dispatchesB.a).toBe(1);
  expect(dispatchesB.b).toBe(0);
  expect(await baseStoreB.listByRecipient("cas-a")).toEqual([]);
  await deliveryB.close();
});

test("predecessor-row read failure during tombstone settlement keeps both copies and does not abort startup", async () => {
  const home = await createHome();
  const db = openDb(home);
  const baseStore = createSqliteAgentMessageQueueStore(db);
  await baseStore.enqueue({
    id: "m-shared",
    recipientId: "r-succ",
    enqueuedAt: "2027-01-01T00:00:00.000Z",
    text: "delivered tombstoned",
    attachments: [],
    source: peer,
    unarchive: false,
    clearPendingPermissions: false,
    urgency: null,
    held: false,
    fingerprint: "fp-read-fail",
  });
  await baseStore.markDispatching("r-succ", ["m-shared"], "2027-01-01T00:00:01.000Z");
  await baseStore.enqueue({
    id: "m-shared",
    recipientId: "r-pred",
    enqueuedAt: "2027-01-01T00:00:02.000Z",
    text: "pred duplicate",
    attachments: [],
    source: peer,
    unarchive: false,
    clearPendingPermissions: false,
    urgency: null,
    held: false,
    fingerprint: "fp-read-fail",
  });
  await baseStore.markDispatching("r-pred", ["m-shared"], "2027-01-01T00:00:02.500Z");
  await baseStore.enqueue({
    id: "m-unrelated",
    recipientId: "r-unrelated",
    enqueuedAt: "2027-01-01T00:00:03.000Z",
    text: "still restores",
    attachments: [],
    source: peer,
    unarchive: false,
    clearPendingPermissions: false,
    urgency: null,
    held: false,
  });
  await baseStore.bindHandoff({
    predecessorAgentId: "r-pred",
    successorAgentId: "r-succ",
    handoffId: "h-read-fail",
    epoch: 1,
    boundAt: "2027-01-01T00:00:04.000Z",
  });

  // Restart 1: listByRecipient("r-pred") fails during tombstone settlement.
  const wrappedStore: AgentMessageQueueStore = {
    ...baseStore,
    async listByRecipient(recipientId) {
      if (recipientId === "r-pred") {
        throw new Error("pred read failed");
      }
      return baseStore.listByRecipient(recipientId);
    },
  };
  const errors1: Array<{ recipientId: string; messageIds: readonly string[] }> = [];
  const delivered1: Array<{ recipientId: string; ids: readonly string[] }> = [];
  const d1 = createAgentMessageDelivery({
    store: wrappedStore,
    paseoHome: home,
    isRunning: () => false,
    recipientStatus: async (id) =>
      id === "r-succ"
        ? { status: "active", clearedMessageIds: ["m-shared"] }
        : { status: "active" },
    readDeliveryEvidence: async (id) =>
      id === "r-succ"
        ? {
            matches: [
              {
                type: "user_message",
                text: "delivered tombstoned",
                clientMessageId: "m-shared",
              },
            ],
            lastPrompt: null,
          }
        : { matches: [], lastPrompt: null },
    schedule: (_ms, cb) => {
      const timer = setTimeout(cb, 5);
      timer.unref?.();
      return () => clearTimeout(timer);
    },
    dispatch: async (req) => {
      delivered1.push({ recipientId: req.recipientId, ids: req.messageIds });
      return "turn_started";
    },
    onError: (_error, ctx) => {
      errors1.push({ recipientId: ctx.recipientId, messageIds: ctx.messageIds });
    },
  });
  await d1.start();
  await expect
    .poll(
      () =>
        delivered1.some((d) => d.recipientId === "r-unrelated" && d.ids.includes("m-unrelated")),
      { timeout: 5_000 },
    )
    .toBe(true);
  expect(errors1.some((e) => e.recipientId === "r-pred" && e.messageIds.includes("m-shared"))).toBe(
    true,
  );
  expect(delivered1.some((d) => d.ids.includes("m-shared"))).toBe(false);
  expect((await baseStore.listByRecipient("r-pred")).map((r) => r.id)).toEqual(["m-shared"]);
  expect((await baseStore.listByRecipient("r-succ")).map((r) => r.id)).toEqual(["m-shared"]);

  const retry = await d1.bindHandoff({
    predecessorAgentId: "r-pred",
    successorAgentId: "r-succ",
    handoffId: "h-read-fail",
    epoch: 1,
  });
  expect(retry).toMatchObject({ ok: true, idempotent: true, migratedRecords: [] });
  expect((await baseStore.listByRecipient("r-pred")).map((r) => r.id)).toEqual(["m-shared"]);
  expect((await baseStore.listByRecipient("r-succ")).map((r) => r.id)).toEqual(["m-shared"]);
  await d1.close();

  // Restart 2: healthy store settles both copies with zero dispatches.
  const delivered2: Array<{ recipientId: string; ids: readonly string[] }> = [];
  const onDeliveredRows: Array<{ recipientId: string; id: string }> = [];
  const d2 = createAgentMessageDelivery({
    store: baseStore,
    paseoHome: home,
    isRunning: () => false,
    recipientStatus: async (id) =>
      id === "r-succ"
        ? { status: "active", clearedMessageIds: ["m-shared"] }
        : { status: "active" },
    readDeliveryEvidence: async (id) =>
      id === "r-succ"
        ? {
            matches: [
              {
                type: "user_message",
                text: "delivered tombstoned",
                clientMessageId: "m-shared",
              },
            ],
            lastPrompt: null,
          }
        : { matches: [], lastPrompt: null },
    onDelivered: async (record) => {
      onDeliveredRows.push({ recipientId: record.recipientId, id: record.id });
    },
    schedule: (_ms, cb) => {
      const timer = setTimeout(cb, 5);
      timer.unref?.();
      return () => clearTimeout(timer);
    },
    dispatch: async (req) => {
      delivered2.push({ recipientId: req.recipientId, ids: req.messageIds });
      return "turn_started";
    },
    onError: () => undefined,
  });
  await d2.start();
  await new Promise((r) => setTimeout(r, 30));
  expect(delivered2).toEqual([]);
  expect(onDeliveredRows).toContainEqual({ recipientId: "r-succ", id: "m-shared" });
  expect(onDeliveredRows).toContainEqual({ recipientId: "r-pred", id: "m-shared" });
  expect(await baseStore.listByRecipient("r-pred")).toEqual([]);
  expect(await baseStore.listByRecipient("r-succ")).toEqual([]);
  await d2.close();
});
