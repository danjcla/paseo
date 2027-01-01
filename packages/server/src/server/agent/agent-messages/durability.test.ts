import { access, mkdtemp, rm } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { expect, onTestFinished, test } from "vitest";
import type { UserMessageAuthor } from "@getpaseo/protocol/agent-types";
import { createTestLogger } from "../../../test-utils/test-logger.js";
import {
  createDispatchTracker,
  waitForDispatchOrEnqueueFailure,
} from "../../test-utils/agent-messages.js";
import { openDaemonDatabase, type DaemonDatabase } from "../../database/index.js";
import { fingerprintRequest } from "../../message-receipts/index.js";
import { createTestMessageReceipts } from "../../test-utils/receipt-stores.js";
import { AgentTurnStartRejectedError } from "../agent-prompt.js";
import type { AgentPromptInput, AgentTimelineItem } from "../agent-sdk-types.js";
import { AgentTimeline, createStoredAgentTimeline, type DeliveryKeys } from "../timeline/index.js";
import { openTestTimelineDatabase, switchProvider } from "../timeline/testing.js";
import {
  agentMessageQueueSchema,
  createAgentMessageDelivery,
  createSqliteAgentMessageQueueStore,
  MAX_AGENT_QUEUE_DEPTH,
  projectAgentMessages,
  type AgentPromptSource,
  type AgentMessageDelivery,
  type AgentMessageQueueStore,
} from "./index.js";

const peer = { kind: "agent-message" as const, agentId: "worker" };

async function createHome(): Promise<string> {
  const paseoHome = await mkdtemp(join(tmpdir(), "paseo-queue-durability-"));
  onTestFinished(() => rm(paseoHome, { recursive: true, force: true }));
  return paseoHome;
}

const openDatabases: DaemonDatabase[] = [];

function openQueueDatabase(paseoHome: string): DaemonDatabase {
  const database = openDaemonDatabase({
    path: join(paseoHome, "paseo.db"),
    modules: [agentMessageQueueSchema],
    logger: createTestLogger(),
  });
  openDatabases.push(database);
  onTestFinished(() => {
    database.close();
    const index = openDatabases.indexOf(database);
    if (index >= 0) openDatabases.splice(index, 1);
  });
  return database;
}

interface DaemonOptions {
  running?: boolean;
  /** The provider takes the prompt and the daemon dies before hearing back. */
  neverAnswers?: boolean;
  refuseStart?: () => boolean;
  history?: Record<string, AgentTimelineItem[]>;
  readHistory?: (recipientId: string) => Promise<readonly AgentTimelineItem[]>;
  failClearRecipient?: () => boolean;
  /** The histories the restarted daemon reads. */
  timeline?: AgentTimeline;
  status?: Record<string, "active" | "archived" | "deleted">;
  onDelivered?: Parameters<typeof createAgentMessageDelivery>[0]["onDelivered"];
  clearedMessageIds?: Record<string, readonly string[]>;
  failRemove?: () => boolean;
}

function timelineEvidence(options: DaemonOptions) {
  if (options.timeline) {
    return {
      readDeliveryEvidence: (recipientId: string, keys: DeliveryKeys) =>
        options.timeline!.findDeliveryEvidence({ agentId: recipientId }, keys),
    };
  }
  if (options.readHistory) {
    return {
      readDeliveryEvidence: async (recipientId: string, keys: DeliveryKeys) => {
        const items = await options.readHistory!(recipientId);
        const tl = await recordHistory(recipientId, items);
        return tl.findDeliveryEvidence({ agentId: recipientId }, keys);
      },
    };
  }
  if (options.history) {
    return {
      readDeliveryEvidence: async (recipientId: string, keys: DeliveryKeys) => {
        const tl = await recordHistory(recipientId, options.history![recipientId] ?? []);
        return tl.findDeliveryEvidence({ agentId: recipientId }, keys);
      },
    };
  }
  return {};
}

/** A stored history holding what the recipient's provider reported. */
async function recordHistory(
  recipientId: string,
  items: readonly AgentTimelineItem[],
): Promise<AgentTimeline> {
  const timeline = createStoredAgentTimeline(openTestTimelineDatabase());
  await timeline.create({ agentId: recipientId });
  await timeline.append(
    { agentId: recipientId },
    items.map((item) => ({ item })),
  );
  return timeline;
}

/** The real store, with a way to wait until every write the delivery asked for has finished. */
function trackWrites(store: AgentMessageQueueStore) {
  let started = 0;
  const inFlight = new Set<Promise<unknown>>();
  const tracked = new Proxy(store, {
    get: (target, name: keyof AgentMessageQueueStore) => {
      const operation = target[name] as (...args: unknown[]) => Promise<unknown>;
      return (...args: unknown[]) => {
        const result = operation.apply(target, args);
        started++;
        inFlight.add(result);
        void result.finally(() => inFlight.delete(result)).catch(() => undefined);
        return result;
      };
    },
  });
  /** Done once nothing is in flight and nothing new started for a few turns of the event loop. */
  async function settle(): Promise<void> {
    for (let quiet = 0, seen = started; quiet < 5; ) {
      await Promise.allSettled(inFlight);
      await new Promise((resolve) => setTimeout(resolve, 2));
      quiet = inFlight.size === 0 && seen === started ? quiet + 1 : 0;
      seen = started;
    }
  }
  return { store: tracked, settle };
}

/** One daemon process over `paseo.db` in `paseoHome`. Open another to restart it. */
function openDaemon(paseoHome: string, options: DaemonOptions = {}) {
  const database = openQueueDatabase(paseoHome);
  const sqliteStore = createSqliteAgentMessageQueueStore(database);
  const baseStore: AgentMessageQueueStore =
    options.failClearRecipient || options.failRemove
      ? {
          ...sqliteStore,
          async clearRecipient(recipientId) {
            if (options.failClearRecipient?.()) throw new Error("SQLITE_BUSY");
            return sqliteStore.clearRecipient(recipientId);
          },
          async remove(recipientId, ids) {
            if (options.failRemove?.()) throw new Error("SQLITE_BUSY");
            return sqliteStore.remove(recipientId, ids);
          },
        }
      : sqliteStore;
  const { store, settle } = trackWrites(baseStore);
  const sent: Array<{
    ids: readonly string[];
    behavior: string;
    prompt: AgentPromptInput;
    authors: ReadonlyMap<string, UserMessageAuthor>;
  }> = [];
  const dispatchTracker = createDispatchTracker();
  const withdrawn: string[] = [];
  const withdrawnEvents: Array<{ recipientId: string; id: string; reason: string }> = [];
  const purgedClearedIds: Array<{ recipientId: string; ids: readonly string[] }> = [];
  const errors: unknown[] = [];
  const timers = new Set<() => void>();
  const settleListeners = new Set<(recipientId: string) => void>();
  const stopListeners = new Set<(recipientId: string) => void>();
  let running = options.running ?? false;
  const delivery = createAgentMessageDelivery({
    store,
    paseoHome,
    schedule: (_delayMs, callback) => {
      timers.add(callback);
      return () => timers.delete(callback);
    },
    isRunning: () => running,
    subscribe: (listener) => {
      settleListeners.add(listener);
      return () => settleListeners.delete(listener);
    },
    onStop: (listener) => {
      stopListeners.add(listener);
      return () => stopListeners.delete(listener);
    },
    recipientStatus: async (recipientId) => {
      const status = options.status?.[recipientId] ?? "active";
      if (status === "deleted") return { status: "deleted" };
      const clearedMessageIds = options.clearedMessageIds?.[recipientId];
      return {
        status,
        ...(clearedMessageIds?.length ? { clearedMessageIds } : {}),
      };
    },
    onClearedMessageIdsPurged: (recipientId, ids) => {
      purgedClearedIds.push({ recipientId, ids });
    },
    onDelivered: options.onDelivered,
    ...timelineEvidence(options),
    dispatch: async (request) => {
      if (!request.admit()) throw new Error("The prompt was not admitted");
      if (options.refuseStart?.()) throw new AgentTurnStartRejectedError("no turn");
      sent.push({
        ids: request.messageIds,
        behavior: request.activeTurnBehavior,
        prompt: request.prompt,
        unarchive: request.unarchive,
        authors: request.authorsByMessageId,
      });
      dispatchTracker.record(request.messageIds);
      if (options.neverAnswers) await new Promise<never>(() => {});
      running = true;
      return "turn_started";
    },
    onError: (error) => {
      errors.push(error);
    },
  });
  delivery.onWithdrawn((event) => {
    withdrawn.push(event.id);
    withdrawnEvents.push({
      recipientId: event.recipientId,
      id: event.id,
      reason: event.reason,
    });
  });
  return {
    delivery,
    store,
    errors,
    sent,
    waitForSent: (...messageIds: string[]) => dispatchTracker.waitFor(...messageIds),
    withdrawn,
    withdrawnEvents,
    purgedClearedIds,
    settle,
    ids: () => sent.map((dispatch) => dispatch.ids),
    saved: async (recipientId: string) =>
      (await store.listByRecipient(recipientId)).map(({ id, state, held }) => ({
        id,
        state,
        held,
      })),
    /** Every scheduled quiet window and retry comes due. */
    async tick() {
      const due = Array.from(timers);
      timers.clear();
      for (const callback of due) callback();
      await settle();
    },
    async stop() {
      for (const listener of stopListeners) listener("parent");
      running = false;
      await settle();
    },
    async endTurn() {
      running = false;
      for (const listener of settleListeners) listener("parent");
      await settle();
    },
  };
}

function queue(
  delivery: AgentMessageDelivery,
  messageId: string,
  extra: Partial<Parameters<AgentMessageDelivery["enqueue"]>[0]> = {},
) {
  return delivery.enqueue({
    recipientId: "parent",
    messageId,
    source: peer,
    text: messageId,
    ...extra,
  });
}

test("admission refuses an empty message and a full queue, and saves neither", async () => {
  const daemon = openDaemon(await createHome(), { running: true });
  await expect(queue(daemon.delivery, "empty", { text: "  " })).rejects.toThrow("empty");
  expect(await daemon.saved("parent")).toEqual([]);

  for (let index = 0; index < MAX_AGENT_QUEUE_DEPTH; index++)
    await queue(daemon.delivery, `m${index}`);
  await expect(queue(daemon.delivery, "overflow")).rejects.toThrow(
    `already has ${MAX_AGENT_QUEUE_DEPTH} queued messages`,
  );
  expect(await daemon.saved("parent")).toHaveLength(MAX_AGENT_QUEUE_DEPTH);
  await daemon.delivery.close();
});

test("people's queued messages keep their authors across a restart, and agents' never gain one", async () => {
  const home = await createHome();
  const owner = { accountId: "owner", label: "Owner", avatarRevision: null };
  const alex = { accountId: "acct_alex", label: "Alex", avatarRevision: "custom:abc" };
  const first = openDaemon(home, { running: true });
  await first.delivery.enqueue({
    recipientId: "parent",
    messageId: "from-owner",
    text: "a",
    author: owner,
  });
  await first.delivery.enqueue({
    recipientId: "parent",
    messageId: "from-alex",
    text: "b",
    author: alex,
  });
  await queue(first.delivery, "from-peer");
  await first.delivery.close();

  const second = openDaemon(home, { running: true });
  await second.delivery.start();
  expect((await second.saved("parent")).map(({ id }) => id)).toEqual([
    "from-owner",
    "from-alex",
    "from-peer",
  ]);
  expect(
    (await second.delivery.list("parent")).items.map(({ id, author }) => ({ id, author })),
  ).toEqual([
    { id: "from-owner", author: owner },
    { id: "from-alex", author: alex },
    { id: "from-peer", author: undefined },
  ]);
  await second.endTurn();
  await second.tick();
  const authors = new Map(second.sent.flatMap((dispatch) => [...dispatch.authors]));
  expect(Object.fromEntries(authors)).toEqual({ "from-owner": owner, "from-alex": alex });
  await second.delivery.close();
});

test("a retried admission is the same message, and a reused id for another request is refused", async () => {
  const home = await createHome();
  const first = openDaemon(home, { running: true });
  await queue(first.delivery, "report", { fingerprint: "a" });
  await queue(first.delivery, "report", { fingerprint: "a" });
  await expect(queue(first.delivery, "report", { fingerprint: "b" })).rejects.toThrow(
    "agent_request_key_conflict",
  );
  await first.delivery.close();

  const second = openDaemon(home, { running: true });
  await second.delivery.start();
  await queue(second.delivery, "report", { fingerprint: "a" });
  await expect(queue(second.delivery, "report", { fingerprint: "b" })).rejects.toThrow(
    "agent_request_key_conflict",
  );
  expect(await second.saved("parent")).toMatchObject([{ id: "report" }]);
  await second.endTurn();
  expect(second.ids()).toEqual([["report"]]);
  await second.delivery.close();
});

test("a dispatch the crash interrupted is removed if the history shows it, and sent again if not", async () => {
  const home = await createHome();
  const crashed = openDaemon(home, { neverAnswers: true });
  const seenEnqueue = queue(crashed.delivery, "seen", {
    recipientId: "received",
    activeTurnBehavior: "steer",
  });
  const unseenEnqueue = queue(crashed.delivery, "unseen", {
    recipientId: "lost",
    activeTurnBehavior: "steer",
  });
  await waitForDispatchOrEnqueueFailure(crashed.waitForSent("seen", "unseen"), [
    seenEnqueue,
    unseenEnqueue,
  ]);
  expect(await crashed.saved("received")).toMatchObject([{ id: "seen", state: "dispatching" }]);
  expect(await crashed.saved("lost")).toMatchObject([{ id: "unseen", state: "dispatching" }]);

  const received = crashed.sent.find((dispatch) => dispatch.ids[0] === "seen")!;
  const timeline = await recordHistory(
    "received",
    projectAgentMessages({ type: "user_message", text: String(received.prompt) }),
  );
  await timeline.create({ agentId: "lost" });
  const restarted = openDaemon(home, { timeline });
  await restarted.delivery.start();
  await restarted.settle();
  await restarted.tick();

  expect(restarted.ids()).toEqual([["unseen"]]);
  expect(await restarted.saved("received")).toEqual([]);
  expect(await restarted.saved("lost")).toEqual([]);
  await restarted.delivery.close();
  await crashed.tick();
  await expect(seenEnqueue).resolves.toMatchObject({ status: "queued" });
  await expect(unseenEnqueue).resolves.toMatchObject({ status: "queued" });
});

async function seedLegacyPeerDispatches(
  store: AgentMessageQueueStore,
  recipientId: string,
  ids: string[],
  text: string,
  fingerprint: string,
): Promise<void> {
  const timestamp = new Date().toISOString();

  for (const id of ids) {
    await store.enqueue({
      recipientId,
      id,
      enqueuedAt: timestamp,
      text,
      fingerprint,
      source: peer,
      unarchive: true,
      clearPendingPermissions: false,
      attachments: [],
      held: false,
      urgency: null,
    });
  }
  await store.markDispatching(recipientId, ids, timestamp);
}

test("startup recovers the receipt for a submitted legacy peer message to an archived recipient", async () => {
  const home = await createHome();
  const crashed = openDaemon(home, { running: true });
  const recipientId = "archived";
  const ids = ["seen", "unseen"];
  const request = { prompt: "Peer follow-up" };
  const fingerprint = fingerprintRequest(request);
  await seedLegacyPeerDispatches(crashed.store, recipientId, ids, request.prompt, fingerprint);
  expect(await crashed.store.listByRecipient(recipientId)).toMatchObject([
    { id: "seen", state: "dispatching", source: peer, unarchive: true },
    { id: "unseen", state: "dispatching", source: peer, unarchive: true },
  ]);
  await crashed.delivery.close();

  const receipts = createTestMessageReceipts(join(home, "receipts"));
  const delivered: string[] = [];
  const status = { [recipientId]: "archived" } as const;
  const restarted = openDaemon(home, {
    status,
    history: {
      [recipientId]: [{ type: "user_message", text: request.prompt, clientMessageId: "seen" }],
    },
    async onDelivered(record) {
      expect(record.fingerprint).toBe(fingerprint);
      await receipts.complete({ agentId: record.recipientId, messageId: record.id, fingerprint });
      delivered.push(record.id);
    },
  });
  try {
    await restarted.delivery.start();
    expect(delivered).toEqual(["seen"]);
    expect(restarted.withdrawn).toEqual(["unseen"]);
    expect(await restarted.saved(recipientId)).toEqual([]);
    const admitted: string[] = [];
    for (const messageId of ids) {
      await receipts.accept({
        agentId: recipientId,
        messageId,
        resolveRequest: () => request,
        admit: async () => {
          admitted.push(messageId);
        },
      });
    }
    expect(admitted).toEqual(["unseen"]);
    await restarted.tick();
    expect(restarted.sent).toEqual([]);
    expect(restarted.errors).toEqual([]);
  } finally {
    await restarted.delivery.close();
  }
});

test("startup retains archived peer evidence across history and receipt failures", async () => {
  const home = await createHome();
  const crashed = openDaemon(home, { running: true });
  const recipientId = "archived";
  const ids = ["failed", "recorded", "unsubmitted"];
  const request = { prompt: "Peer follow-up" };
  const fingerprint = fingerprintRequest(request);
  await seedLegacyPeerDispatches(crashed.store, recipientId, ids, request.prompt, fingerprint);
  await queue(crashed.delivery, "active-queued", { recipientId: "active" });
  await crashed.delivery.close();

  const receipts = createTestMessageReceipts(join(home, "receipts"));
  async function hasReceipt(messageId: string): Promise<boolean> {
    let admitted = false;
    await receipts.accept({
      agentId: recipientId,
      messageId,
      resolveRequest: () => request,
      admit: async () => {
        admitted = true;
      },
    });
    return !admitted;
  }
  const history: Record<string, AgentTimelineItem[]> = {
    [recipientId]: ids.slice(0, 2).map((clientMessageId) => ({
      type: "user_message",
      text: request.prompt,
      clientMessageId,
    })),
  };
  const status = { [recipientId]: "archived" } as const;
  const receiptError = new Error("Failed to write receipt");
  const onDelivered: NonNullable<DaemonOptions["onDelivered"]> = async (record) => {
    if (record.fingerprint) {
      await receipts.complete({
        agentId: record.recipientId,
        messageId: record.id,
        fingerprint: record.fingerprint,
      });
    }
  };
  const historyError = new Error("Failed to read archived history");
  const unreadable = openDaemon(home, {
    status,
    running: true,
    readHistory: async () => {
      throw historyError;
    },
    onDelivered,
  });
  try {
    await unreadable.delivery.start();
    expect(unreadable.errors).toEqual([historyError]);
    expect(unreadable.withdrawn).toEqual([]);
    expect(unreadable.ids()).toEqual([]);
    expect(unreadable.delivery.hasPending(recipientId)).toBe(false);
    expect(await unreadable.saved(recipientId)).toEqual(
      ids.map((id) => ({ id, state: "dispatching", held: false })),
    );
  } finally {
    await unreadable.delivery.close();
  }

  const restarted = openDaemon(home, {
    status,
    history,
    async onDelivered(record) {
      if (record.id === "failed") throw receiptError;
      await onDelivered(record);
    },
  });
  try {
    await restarted.delivery.start();
    expect(restarted.errors).toEqual([receiptError]);
    expect(restarted.withdrawn).toEqual(["unsubmitted"]);
    expect(await hasReceipt("recorded")).toBe(true);
    expect(await hasReceipt("failed")).toBe(false);
    expect(await restarted.saved(recipientId)).toEqual([
      { id: "failed", state: "dispatching", held: false },
    ]);
    expect(restarted.delivery.hasPending(recipientId)).toBe(false);
    expect(restarted.delivery.dispatchOf(recipientId, "failed")).toBeUndefined();
    await restarted.tick();
    expect(restarted.ids()).toEqual([["active-queued"]]);
    expect(await restarted.saved("active")).toEqual([]);
  } finally {
    await restarted.delivery.close();
  }

  const retried = openDaemon(home, { status, history, onDelivered });
  try {
    await retried.delivery.start();
    expect(await hasReceipt("failed")).toBe(true);
    expect(await retried.saved(recipientId)).toEqual([]);
    expect(retried.withdrawn).toEqual([]);
    expect(retried.errors).toEqual([]);
    await retried.tick();
    expect(retried.ids()).toEqual([]);
  } finally {
    await retried.delivery.close();
  }
});

const deliveredSources: Array<[string, AgentPromptSource | undefined]> = [
  ["a person's prompt", undefined],
  ["an agent's message", peer],
  ["an agent's notice", { kind: "agent-notification", agentId: "worker", event: "finished" }],
  ["a change request update", { kind: "change-request-update", url: "https://example.com/pull/1" }],
];

test.each(deliveredSources)(
  "%s delivered before a provider switch is not sent again after a crash",
  async (_, source) => {
    const home = await createHome();
    const crashed = openDaemon(home, { neverAnswers: true });
    await queue(crashed.delivery, "seen", { source });
    // A finish notice waits out its quiet window first.
    await crashed.tick();
    await crashed.waitForSent("seen");
    // A person's prompt carries no marker; its provider echoes the id it was submitted under.
    const echo = {
      type: "user_message" as const,
      text: String(crashed.sent[0]!.prompt),
      ...(source ? {} : { clientMessageId: "seen" }),
    };
    const timeline = await recordHistory("parent", projectAgentMessages(echo));
    await switchProvider(timeline, { agentId: "parent" });
    await timeline.append({ agentId: "parent" }, [
      { item: { type: "user_message", text: "Carry on", clientMessageId: "later" } },
    ]);

    const restarted = openDaemon(home, { timeline });
    await restarted.delivery.start();
    await restarted.settle();
    await restarted.tick();

    expect(restarted.ids()).toEqual([]);
    expect(await restarted.saved("parent")).toEqual([]);
    await restarted.delivery.close();
  },
);

const lonePromptHistories: Array<[string, string[], string[][]]> = [
  ["counts as received when the history ends with its exact text", ["Approve D4"], []],
  [
    "is sent again when the history has a newer prompt",
    ["Approve D4", "Something else"],
    [["decision"]],
  ],
];

test.each(lonePromptHistories)("a person's lone prompt %s", async (_, prompts, sentAgain) => {
  const home = await createHome();
  const crashed = openDaemon(home, { neverAnswers: true });
  await queue(crashed.delivery, "decision", { source: undefined, text: "Approve D4" });
  await crashed.settle();

  const restarted = openDaemon(home, {
    timeline: await recordHistory(
      "parent",
      prompts.map((text) => ({ type: "user_message" as const, text })),
    ),
  });
  await restarted.delivery.start();
  await restarted.settle();
  await restarted.tick();

  expect(restarted.ids()).toEqual(sentAgain);
  expect(await restarted.saved("parent")).toEqual([]);
  await restarted.delivery.close();
});

test("a queued message survives a restart and waits for the recipient's restart resume", async () => {
  const home = await createHome();
  const first = openDaemon(home, { running: true });
  await queue(first.delivery, "report");
  await first.delivery.close();

  const second = openDaemon(home);
  let resumed!: () => void;
  const resume = new Promise<void>((resolve) => {
    resumed = resolve;
  });
  await second.delivery.start({ waitForResume: () => resume });
  await second.tick();
  await second.endTurn();
  expect(second.ids()).toEqual([]);
  expect(second.delivery.hasPending("parent")).toBe(true);

  resumed();
  await second.settle();
  expect(second.ids()).toEqual([["report"]]);
  expect(await second.saved("parent")).toEqual([]);
  await second.delivery.close();
});

test("Stop preserves queued human prompts unheld across a restart and auto-drains them on idle", async () => {
  const home = await createHome();
  const first = openDaemon(home, { running: true });
  await queue(first.delivery, "one", { source: undefined });
  await queue(first.delivery, "two", { source: undefined, activeTurnBehavior: "queue" });
  await first.stop();
  await first.delivery.close();
  expect(await first.saved("parent")).toEqual([
    { id: "one", state: "queued", held: false },
    { id: "two", state: "queued", held: false },
  ]);

  const second = openDaemon(home);
  await second.delivery.start();
  await second.settle();
  expect(second.sent).toMatchObject([{ ids: ["one", "two"], behavior: "steer" }]);
  expect(await second.saved("parent")).toEqual([]);
  await second.delivery.close();
});

test("startup heals legacy persisted held=true rows (e.g. upgraded from Fork 13) and auto-drains them on idle", async () => {
  const home = await createHome();
  const first = openDaemon(home, { running: true });
  await queue(first.delivery, "legacy-human", { source: undefined });
  await queue(first.delivery, "legacy-peer");
  await first.store.markHeld("parent");
  await first.delivery.close();
  expect(await first.saved("parent")).toEqual([
    { id: "legacy-human", state: "queued", held: true },
    { id: "legacy-peer", state: "queued", held: true },
  ]);

  const second = openDaemon(home, { running: true });
  await second.delivery.start();
  await second.settle();
  expect(await second.saved("parent")).toEqual([
    { id: "legacy-human", state: "queued", held: false },
    { id: "legacy-peer", state: "queued", held: false },
  ]);
  expect(await second.delivery.list("parent")).toMatchObject({
    held: false,
    items: [
      { id: "legacy-human", held: false, state: "queued" },
      { id: "legacy-peer", held: false, state: "queued" },
    ],
  });

  await second.endTurn();
  expect(second.ids()).toEqual([["legacy-human", "legacy-peer"]]);
  expect(await second.saved("parent")).toEqual([]);
  await second.delivery.close();
});

test("a prompt sent after a restart runs alone and delivers queued human messages after the turn ends", async () => {
  const home = await createHome();
  const first = openDaemon(home, { running: true });
  await queue(first.delivery, "held", { source: undefined });
  await first.stop();
  await first.delivery.close();

  let prompt: AgentPromptInput = "";
  const second = openDaemon(home, { running: true });
  await second.delivery.start();
  await second.delivery.sendDirect(
    { recipientId: "parent", prompt: "continue", messageId: "next" },
    async (joined) => {
      prompt = joined.prompt;
      return { disposition: "turn_started" as const, started: Promise.resolve() };
    },
  );
  await second.settle();
  expect(prompt).toBe("continue");
  expect(await second.saved("parent")).toEqual([{ id: "held", state: "queued", held: false }]);
  expect(second.ids()).toEqual([]);

  await second.endTurn();
  expect(second.ids()).toEqual([["held"]]);
  expect(await second.saved("parent")).toEqual([]);
  await second.delivery.close();
});

test("Stop leaves both human prompts and peer messages unheld so both auto-drain in FIFO order after a restart", async () => {
  const home = await createHome();
  const first = openDaemon(home, { running: true });
  await queue(first.delivery, "human-1", { source: undefined });
  await queue(first.delivery, "peer-1");
  await first.stop();
  await first.delivery.close();
  expect(await first.saved("parent")).toEqual([
    { id: "human-1", state: "queued", held: false },
    { id: "peer-1", state: "queued", held: false },
  ]);

  const second = openDaemon(home);
  await second.delivery.start();
  await second.settle();
  expect(second.ids()).toEqual([["human-1", "peer-1"]]);
  expect(await second.delivery.list("parent")).toEqual({ held: false, items: [] });
  expect(await second.saved("parent")).toEqual([]);
  await second.delivery.close();
});

test("promoting releases the message and everything admitted before it, and nothing after", async () => {
  const daemon = openDaemon(await createHome(), { running: true });
  await queue(daemon.delivery, "one");
  await queue(daemon.delivery, "two");
  await queue(daemon.delivery, "three");

  await expect(daemon.delivery.promote("parent", "two", "interrupt")).resolves.toMatchObject({
    status: "promoted",
  });
  await daemon.settle();

  expect(daemon.sent).toMatchObject([{ ids: ["one", "two"], behavior: "interrupt" }]);
  expect(await daemon.saved("parent")).toMatchObject([{ id: "three", state: "queued" }]);
  await expect(daemon.delivery.promote("parent", "one", "steer")).resolves.toEqual({
    status: "not_found",
  });
  await daemon.delivery.close();
});

test("a withdrawn message is never sent, in this daemon or after a restart", async () => {
  const home = await createHome();
  const first = openDaemon(home, { running: true });
  const live = await queue(first.delivery, "live");
  await queue(first.delivery, "restored");
  await queue(first.delivery, "kept");
  const changes: string[] = [];
  first.delivery.onChange((recipientId) => changes.push(recipientId));

  await expect(first.delivery.withdraw("parent", "live")).resolves.toMatchObject({
    status: "withdrawn",
  });
  await expect(live.dispatched).rejects.toMatchObject({ name: "AbortError" });
  expect(first.withdrawn).toEqual(["live"]);
  expect(first.withdrawnEvents).toEqual([
    { recipientId: "parent", id: "live", reason: "withdrawn" },
  ]);
  expect(changes).toContain("parent");
  await first.delivery.close();

  const second = openDaemon(home, { running: true });
  await second.delivery.start();
  await expect(second.delivery.withdraw("parent", "restored")).resolves.toMatchObject({
    status: "withdrawn",
  });
  expect(second.withdrawn).toEqual(["restored"]);
  await second.endTurn();
  expect(second.ids()).toEqual([["kept"]]);
  await second.delivery.close();
});

test("a message the provider is receiving can no longer be withdrawn or promoted", async () => {
  const daemon = openDaemon(await createHome(), { neverAnswers: true });
  const goingEnqueue = queue(daemon.delivery, "going", { activeTurnBehavior: "steer" });
  await waitForDispatchOrEnqueueFailure(daemon.waitForSent("going"), [goingEnqueue]);

  await expect(daemon.delivery.withdraw("parent", "going")).resolves.toEqual({
    status: "already_dispatching",
  });
  await expect(daemon.delivery.promote("parent", "going", "interrupt")).resolves.toEqual({
    status: "already_dispatching",
  });
  expect(daemon.withdrawn).toEqual([]);
  await daemon.tick();
  await expect(goingEnqueue).resolves.toMatchObject({ status: "queued" });
});

test("clearing a recipient drops its queue, rejects waiters with AbortError, and reports the closure reason", async () => {
  const daemon = openDaemon(await createHome(), { running: true });
  const archivedReceipt = await queue(daemon.delivery, "report");
  const deletedReceipt = await queue(daemon.delivery, "gone", { recipientId: "deleted-agent" });
  await queue(daemon.delivery, "other", { recipientId: "sibling" });

  await daemon.delivery.clearRecipient("parent", "archived");
  await daemon.delivery.clearRecipient("deleted-agent", "deleted");

  await expect(archivedReceipt.dispatched).rejects.toMatchObject({ name: "AbortError" });
  await expect(deletedReceipt.dispatched).rejects.toMatchObject({ name: "AbortError" });
  expect(daemon.withdrawnEvents).toEqual([
    { recipientId: "parent", id: "report", reason: "archived" },
    { recipientId: "deleted-agent", id: "gone", reason: "deleted" },
  ]);
  expect(daemon.delivery.hasPending("parent")).toBe(false);
  expect(await daemon.saved("parent")).toEqual([]);
  expect(await daemon.saved("deleted-agent")).toEqual([]);
  expect(await daemon.saved("sibling")).toMatchObject([{ id: "other" }]);
  await daemon.delivery.close();
});

test("startup drops what a deleted agent, or an archived one it may not reopen, had queued", async () => {
  const home = await createHome();
  const first = openDaemon(home, { running: true });
  await queue(first.delivery, "gone", { recipientId: "deleted" });
  await queue(first.delivery, "silent", { recipientId: "archived", unarchive: false });
  await queue(first.delivery, "legacy-peer", { recipientId: "archived", unarchive: true });
  await queue(first.delivery, "reopens", { recipientId: "archived", source: undefined });
  await queue(first.delivery, "legacy-active-peer", { recipientId: "active", unarchive: true });
  expect(await first.store.listByRecipient("archived")).toMatchObject([
    { id: "silent", unarchive: false },
    { id: "legacy-peer", source: peer, unarchive: true },
    { id: "reopens", source: null, unarchive: true },
  ]);
  await first.delivery.close();

  const second = openDaemon(home, {
    running: true,
    status: { deleted: "deleted", archived: "archived" },
  });
  await second.delivery.start();

  expect(second.withdrawn.sort()).toEqual(["gone", "legacy-peer", "silent"]);
  expect(second.withdrawnEvents).toEqual(
    expect.arrayContaining([
      { recipientId: "deleted", id: "gone", reason: "deleted" },
      { recipientId: "archived", id: "silent", reason: "archived" },
      { recipientId: "archived", id: "legacy-peer", reason: "archived" },
    ]),
  );
  expect(second.withdrawnEvents).toHaveLength(3);
  expect(await second.saved("deleted")).toEqual([]);
  expect(await second.saved("archived")).toMatchObject([{ id: "reopens" }]);
  await second.tick();
  await second.endTurn();
  await second.tick();
  await second.endTurn();
  await second.tick();
  expect(second.sent).toEqual(
    expect.arrayContaining([
      expect.objectContaining({ ids: ["reopens"], unarchive: true }),
      expect.objectContaining({ ids: ["legacy-active-peer"], unarchive: false }),
    ]),
  );
  expect(second.sent).toHaveLength(2);
  await second.delivery.close();
});

test("a provider that refuses to start the turn retries both human prompts and non-human messages without holding them", async () => {
  let refuse = true;
  const daemon = openDaemon(await createHome(), { refuseStart: () => refuse });
  const humanReceipt = await queue(daemon.delivery, "human-prompt", {
    source: null,
    activeTurnBehavior: "steer",
  });
  await daemon.settle();

  expect(await daemon.saved("parent")).toEqual([
    { id: "human-prompt", state: "queued", held: false },
  ]);
  expect(daemon.errors).toHaveLength(1);

  refuse = false;
  await daemon.tick();
  await expect(humanReceipt.dispatched).resolves.toBe("turn_started");
  await daemon.endTurn();

  // Non-human peer messages also retry with bounded backoff and never stay held.
  refuse = true;
  const peerReceipt = await queue(daemon.delivery, "report", { activeTurnBehavior: "steer" });
  await daemon.settle();
  expect(await daemon.saved("parent")).toEqual([{ id: "report", state: "queued", held: false }]);
  expect(daemon.errors).toHaveLength(2);

  refuse = false;
  await daemon.tick();
  await expect(peerReceipt.dispatched).resolves.toBe("turn_started");
  expect(await daemon.saved("parent")).toEqual([]);
  await daemon.delivery.close();
});

test("a message that cannot be read is dropped instead of blocking the ones behind it", async () => {
  const daemon = openDaemon(await createHome(), { running: true });
  const broken = await queue(daemon.delivery, "broken", {
    attachments: [
      {
        type: "uploaded_file",
        role: "image",
        id: "upload_missing",
        fileName: "missing.png",
        mimeType: "image/png",
        size: 1,
        path: "/nowhere/missing.png",
      },
    ],
  });
  const fine = await queue(daemon.delivery, "fine");

  await daemon.endTurn();
  await daemon.tick();

  await expect(broken.dispatched).rejects.toThrow("Uploaded image");
  // Reading the attachment is file I/O, which `settle` does not track.
  await expect(fine.dispatched).resolves.toBe("turn_started");
  await daemon.settle();
  expect(daemon.ids()).toEqual([["fine"]]);
  expect(await daemon.saved("parent")).toEqual([]);
  await daemon.delivery.close();
});

test("splitting an urgent release persists the urgency downgrade so a restart waits for the resumed turn", async () => {
  const home = await createHome();
  const first = openDaemon(home, { running: true });
  const planned = await queue(first.delivery, "plan-1", {
    sessionMode: "plan",
    activeTurnBehavior: "queue",
  });
  await queue(first.delivery, "direct-1", {
    sessionMode: "bypassPermissions",
    activeTurnBehavior: "interrupt",
  });
  await expect(planned.dispatched).resolves.toBe("turn_started");
  await first.settle();

  expect(first.sent.map(({ ids }) => ids)).toEqual([["plan-1"]]);
  expect(await first.delivery.list("parent")).toMatchObject({
    held: false,
    items: [{ id: "direct-1", urgency: null, state: "queued" }],
  });
  await first.delivery.close();

  // After restart while the first group's turn is running, direct-1 must NOT interrupt it.
  await expect(access(join(home, "agent-queues"))).rejects.toMatchObject({ code: "ENOENT" });
  const second = openDaemon(home, { running: true });
  await second.delivery.start();
  await second.settle();
  expect(second.sent).toEqual([]);

  await second.endTurn();
  expect(second.sent.map(({ ids }) => ids)).toEqual([["direct-1"]]);
  await second.delivery.close();
});

test("restored agent-notification source in SQLite still excludes finish notices from non-notification pending work", async () => {
  const home = await createHome();
  const first = openDaemon(home, { running: true });
  await queue(first.delivery, "notice-1", {
    source: { kind: "agent-notification", agentId: "child-1", event: "finished" },
    activeTurnBehavior: "queue",
  });
  await first.settle();
  await first.delivery.close();

  const second = openDaemon(home, { running: true });
  let resolveResume!: () => void;
  const resume = new Promise<void>((resolve) => {
    resolveResume = resolve;
  });
  await second.delivery.start({ waitForResume: () => resume });
  expect(second.delivery.hasPending("parent")).toBe(true);
  expect(second.delivery.hasPending("parent", { includeNotifications: false })).toBe(false);

  // Adding a persisted peer message alongside or in another inbox marks non-notification work as pending across restart too.
  await queue(second.delivery, "peer-after-restart", {
    recipientId: "other",
    activeTurnBehavior: "queue",
  });
  await second.settle();
  await second.delivery.close();

  const third = openDaemon(home, { running: true });
  await third.delivery.start();
  expect(third.delivery.hasPending("parent", { includeNotifications: false })).toBe(false);
  expect(third.delivery.hasPending("other", { includeNotifications: false })).toBe(true);

  resolveResume();
  await third.delivery.close();
});

test("clearedMessageIds purges pre-archive idle, Stop-held, and live-unarchived rows after a SQLite clear failure while preserving post-archive sends and unrelated queues across repeated restarts", async () => {
  const home = await createHome();
  const first = openDaemon(home, { running: true, failClearRecipient: () => true });

  await queue(first.delivery, "pre-idle", { recipientId: "archived-idle" });
  await queue(first.delivery, "pre-held", { recipientId: "archived-held" });
  await queue(first.delivery, "pre-reopened", { recipientId: "reopened" });
  await queue(first.delivery, "unrelated", { recipientId: "active-other" });
  await first.store.markHeld("archived-held");

  for (const id of ["archived-idle", "archived-held", "reopened"]) {
    await expect(first.delivery.clearRecipient(id, "archived")).rejects.toThrow("SQLITE_BUSY");
  }

  const clearedIdle = first.delivery.unclearedMessageIds("archived-idle");
  const clearedHeld = first.delivery.unclearedMessageIds("archived-held");
  const clearedReopened = first.delivery.unclearedMessageIds("reopened");
  expect(clearedIdle).toEqual(["pre-idle"]);
  expect(clearedHeld).toEqual(["pre-held"]);
  expect(clearedReopened).toEqual(["pre-reopened"]);

  // Even before restart, delivery.list() hides rows whose clear already withdrew them.
  expect((await first.delivery.list("archived-idle")).items).toEqual([]);
  expect((await first.delivery.list("archived-held")).items).toEqual([]);

  // Closely spaced post-archive send to archived-idle and post-unarchive send to reopened.
  await queue(first.delivery, "post-archive-new", {
    recipientId: "archived-idle",
    source: undefined,
  });
  await queue(first.delivery, "fresh-after-unarchive", { recipientId: "reopened" });
  await first.delivery.close();

  // Restart 1 with store.remove failing: does NOT confirm purged IDs or drop the stale rows.
  const failedStart = openDaemon(home, {
    running: false,
    failRemove: () => true,
    status: {
      "archived-idle": "archived",
      "archived-held": "archived",
      reopened: "active",
      "active-other": "active",
    },
    clearedMessageIds: {
      "archived-idle": clearedIdle,
      "archived-held": clearedHeld,
      reopened: clearedReopened,
    },
  });
  await expect(failedStart.delivery.start()).rejects.toThrow("SQLITE_BUSY");
  expect(failedStart.purgedClearedIds).toEqual([]);
  await failedStart.delivery.close();

  // Restart 2: stale rows are purged across archived and live-unarchived recipients; new + unrelated survive.
  const second = openDaemon(home, {
    running: false,
    status: {
      "archived-idle": "archived",
      "archived-held": "archived",
      reopened: "active",
      "active-other": "active",
    },
    clearedMessageIds: {
      "archived-idle": [...clearedIdle, "later-failed-id"],
      "archived-held": clearedHeld,
      reopened: clearedReopened,
    },
  });
  await second.delivery.start();
  // Only IDs actually deleted from SQLite are confirmed purged; unpurged IDs (like later-failed-id) are untouched.
  expect(second.purgedClearedIds).toEqual(
    expect.arrayContaining([
      { recipientId: "archived-idle", ids: ["pre-idle"] },
      { recipientId: "archived-held", ids: ["pre-held"] },
      { recipientId: "reopened", ids: ["pre-reopened"] },
    ]),
  );
  expect(second.purgedClearedIds).toHaveLength(3);
  for (const id of ["archived-idle", "reopened", "active-other"]) {
    await second.settle();
    await second.tick();
    await second.endTurn();
    second.delivery.notifyTurnEnded(id);
  }
  await second.settle();
  await second.tick();

  expect(second.withdrawnEvents).toEqual(
    expect.arrayContaining([
      { recipientId: "archived-idle", id: "pre-idle", reason: "archived" },
      { recipientId: "archived-held", id: "pre-held", reason: "archived" },
      { recipientId: "reopened", id: "pre-reopened", reason: "archived" },
    ]),
  );
  expect(second.withdrawnEvents).toHaveLength(3);
  expect(second.ids().flat().sort()).toEqual([
    "fresh-after-unarchive",
    "post-archive-new",
    "unrelated",
  ]);
  expect(await second.saved("archived-idle")).toEqual([]);
  expect(await second.saved("archived-held")).toEqual([]);
  expect(await second.saved("reopened")).toEqual([]);

  // Reopening archived-held with a direct prompt must not replay pre-held.
  await second.delivery.sendDirect(
    { recipientId: "archived-held", prompt: "fresh-reopen" },
    async () => ({ disposition: "turn_started" as const, started: Promise.resolve() }),
  );
  await second.settle();
  expect(second.ids().flat()).not.toContain("pre-held");
  await second.delivery.close();

  // Restart 2: repeated restart neither replays nor re-announces anything.
  const third = openDaemon(home, {
    running: false,
    status: { "archived-idle": "archived", "archived-held": "archived", reopened: "active" },
    clearedMessageIds: {
      "archived-idle": clearedIdle,
      "archived-held": clearedHeld,
      reopened: clearedReopened,
    },
  });
  await third.delivery.start();
  await third.settle();
  expect(third.withdrawnEvents).toEqual([]);
  expect(third.ids()).toEqual([]);
  await third.delivery.close();
});

test("recreating paseo.db while agent metadata survives does not falsely discard new work on restart", async () => {
  const home = await createHome();
  const first = openDaemon(home, { running: true, failClearRecipient: () => true });
  await queue(first.delivery, "old-before-archive", { recipientId: "active-after-recreate" });
  await expect(first.delivery.clearRecipient("active-after-recreate", "archived")).rejects.toThrow(
    "SQLITE_BUSY",
  );
  const clearedIds = first.delivery.unclearedMessageIds("active-after-recreate");
  expect(clearedIds).toEqual(["old-before-archive"]);
  await first.delivery.close();

  // Delete and recreate paseo.db while agent JSON still carries clearedIds.
  for (const db of openDatabases.splice(0)) db.close();
  await rm(join(home, "paseo.db"), { force: true });
  await rm(join(home, "paseo.db-wal"), { force: true });
  await rm(join(home, "paseo.db-shm"), { force: true });

  const second = openDaemon(home, { running: true });
  await second.delivery.start();
  await queue(second.delivery, "new-after-db-recreate", { recipientId: "active-after-recreate" });
  await second.delivery.close();

  // Even if clearedIds is still present when restarting over the recreated DB (seq = 1), new work survives.
  const third = openDaemon(home, {
    running: false,
    status: { "active-after-recreate": "active" },
    clearedMessageIds: { "active-after-recreate": clearedIds },
  });
  await third.delivery.start();
  await third.settle();
  await third.tick();
  expect(third.ids()).toEqual([["new-after-db-recreate"]]);
  await third.delivery.close();
});

test("archive during store.enqueue continuation gap still captures already-committed SQLite row", async () => {
  const home = await createHome();
  const db = openQueueDatabase(home);
  const sqliteStore = createSqliteAgentMessageQueueStore(db);
  let releaseEnqueue!: () => void;
  let committedInSqlite!: () => void;
  const enqueueCommitted = new Promise<void>((resolve) => {
    committedInSqlite = resolve;
  });
  const pausedStore: AgentMessageQueueStore = {
    ...sqliteStore,
    async enqueue(input) {
      const result = await sqliteStore.enqueue(input);
      committedInSqlite();
      await new Promise<void>((resolve) => {
        releaseEnqueue = resolve;
      });
      return result;
    },
    async clearRecipient() {
      throw new Error("SQLITE_BUSY");
    },
    async remove() {
      throw new Error("SQLITE_BUSY");
    },
  };
  const delivery = createAgentMessageDelivery({
    store: pausedStore,
    isRunning: () => true,
    dispatch: async () => "turn_started",
    onError: () => undefined,
  });

  const enqueuePromise = delivery.enqueue({
    recipientId: "gap-target",
    messageId: "m-gap",
    text: "committed before archive",
    source: peer,
  });
  await enqueueCommitted;
  // SQLite already has m-gap committed, before save()'s await continuation resumes.
  const pendingBeforeClear = delivery.pendingMessageIds("gap-target");
  await expect(delivery.clearRecipient("gap-target", "archived")).rejects.toThrow("SQLITE_BUSY");
  const unclearedAfterClear = delivery.unclearedMessageIds("gap-target");
  releaseEnqueue();
  await enqueuePromise.catch(() => undefined);
  await delivery.close();

  expect(pendingBeforeClear).toEqual(["m-gap"]);
  expect(unclearedAfterClear).toEqual(["m-gap"]);

  // Restarting with those uncleared IDs purges m-gap from SQLite instead of replaying it.
  const restarted = openDaemon(home, {
    running: false,
    status: { "gap-target": "archived" },
    clearedMessageIds: { "gap-target": unclearedAfterClear },
  });
  await restarted.delivery.start();
  await restarted.settle();
  await restarted.tick();
  expect(restarted.ids()).toEqual([]);
  expect(await restarted.saved("gap-target")).toEqual([]);
  await restarted.delivery.close();
});
