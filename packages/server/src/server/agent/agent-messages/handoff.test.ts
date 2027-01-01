import { join } from "node:path";
import { afterEach, expect, test } from "vitest";
import { createTempDir, removeTempDir } from "../../../test-utils/temp-dir.js";
import { createTestLogger } from "../../../test-utils/test-logger.js";
import { openDaemonDatabase, type DaemonDatabase } from "../../database/index.js";
import { fingerprintRequest } from "../../message-receipts/index.js";
import { createTestMessageReceipts } from "../../test-utils/receipt-stores.js";
import {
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
  busy = false;
  await delivery.notifyTurnEnded("c");
  await expect(dupOnC.dispatched).resolves.toBe("turn_started");
  await expect(dupOnA.dispatched).resolves.toBe("turn_started");
  expect(dupDispatchCalls).toEqual(["turn_started"]);
  await expect(hopOnA.dispatched).resolves.toBe("turn_started");
  // Check migrated item's own hopCount (not only a fresh enqueue).
  const dupRetryOnA = await delivery.enqueue({
    recipientId: "a",
    messageId: "m-hop",
    text: "two hops",
    source: peer,
  });
  expect(dupRetryOnA).toMatchObject({
    resolvedAgentId: "c",
    forwardedFromAgentId: "a",
    hopCount: 2,
  });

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
