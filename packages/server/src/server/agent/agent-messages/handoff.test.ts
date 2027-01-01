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
