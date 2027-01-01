import { access, mkdtemp, rm } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { afterEach, describe, expect, test } from "vitest";
import { createTestLogger } from "../../../../test-utils/test-logger.js";
import {
  DatabaseClosedError,
  openDaemonDatabase,
  type DaemonDatabase,
  type SchemaModule,
} from "../../../database/index.js";
import { timelineSchema } from "../../timeline/index.js";
import {
  MAX_AGENT_QUEUE_DEPTH,
  MAX_HANDOFF_HOPS,
  agentMessageQueueSchema,
  createMemoryAgentMessageQueueStore,
  createSqliteAgentMessageQueueStore,
  type AgentMessageQueueStore,
  type EnqueueStoreInput,
} from "../index.js";

const openDatabases: DaemonDatabase[] = [];
const temporaryHomes: string[] = [];

afterEach(async () => {
  for (const database of openDatabases.splice(0).toReversed()) {
    database.close();
  }
  await Promise.all(
    temporaryHomes.splice(0).map((home) => rm(home, { recursive: true, force: true })),
  );
});

async function createTempHome(): Promise<string> {
  const home = await mkdtemp(join(tmpdir(), "paseo-agent-queue-store-"));
  temporaryHomes.push(home);
  return home;
}

function openQueueDatabase(home: string): DaemonDatabase {
  const database = openDaemonDatabase({
    path: join(home, "paseo.db"),
    modules: [agentMessageQueueSchema],
    logger: createTestLogger(),
  });
  openDatabases.push(database);
  return database;
}

function makeInput(overrides: Partial<EnqueueStoreInput> = {}): EnqueueStoreInput {
  return {
    id: overrides.id ?? "msg-1",
    recipientId: overrides.recipientId ?? "agent-1",
    enqueuedAt: overrides.enqueuedAt ?? "2026-11-30T07:00:00.000Z",
    text: overrides.text ?? "hello world",
    attachments: overrides.attachments ?? [],
    source: overrides.source === undefined ? null : overrides.source,
    ...(overrides.sessionMode !== undefined ? { sessionMode: overrides.sessionMode } : {}),
    ...(overrides.providerSwitch ? { providerSwitch: overrides.providerSwitch } : {}),
    ...(overrides.deliveryClass !== undefined ? { deliveryClass: overrides.deliveryClass } : {}),
    ...(overrides.maxQueueWaitMs !== undefined ? { maxQueueWaitMs: overrides.maxQueueWaitMs } : {}),
    ...(overrides.originTransport !== undefined
      ? { originTransport: overrides.originTransport }
      : {}),
    ...(overrides.author ? { author: overrides.author } : {}),
    unarchive: overrides.unarchive ?? true,
    clearPendingPermissions: overrides.clearPendingPermissions ?? false,
    urgency: overrides.urgency === undefined ? null : overrides.urgency,
    held: overrides.held ?? false,
    ...(overrides.fingerprint !== undefined ? { fingerprint: overrides.fingerprint } : {}),
    ...(overrides.pinRecipient !== undefined ? { pinRecipient: overrides.pinRecipient } : {}),
  };
}

interface AdapterFactory {
  name: string;
  create(): Promise<{ store: AgentMessageQueueStore; home?: string }>;
}

const adapters: AdapterFactory[] = [
  {
    name: "memory",
    create: async () => ({ store: createMemoryAgentMessageQueueStore() }),
  },
  {
    name: "sqlite",
    create: async () => {
      const home = await createTempHome();
      const database = openQueueDatabase(home);
      return { store: createSqliteAgentMessageQueueStore(database), home };
    },
  },
];

describe.each(adapters)("AgentMessageQueueStore contract ($name)", (adapter) => {
  test("persists unified human and service sender metadata in author_json through dispatch and revert", async () => {
    const { store } = await adapter.create();
    const alex = {
      accountId: "acct_alex",
      label: "Alex",
      avatarRevision: "custom:abc",
      origin: { sessionId: "sess-1", transport: "direct" as const },
      permissionCeiling: ["workspace.read" as const, "workspace.write" as const],
    };
    const pluginService = {
      accountId: "plugin:guard",
      service: true,
      origin: { sessionId: "sess-2", transport: "plugin" as const },
    };

    await store.enqueue(makeInput({ id: "m1", author: alex }));
    await store.enqueue(makeInput({ id: "m2", author: pluginService }));
    await store.enqueue(makeInput({ id: "m3" }));
    await store.markDispatching("agent-1", ["m1"], "2026-11-30T07:00:01.000Z");
    await store.revertDispatching("agent-1", ["m1"]);

    const items = await store.listAll();
    expect(items.map((item) => item.author)).toEqual([alex, pluginService, undefined]);
    expect("author" in items[2]!).toBe(false);
  });

  test("keeps the provider switch a message carries", async () => {
    const { store } = await adapter.create();
    const providerSwitch = {
      provider: "codex",
      model: "gpt-5.4",
      modeId: "auto",
      thinkingOptionId: null,
      providerOptions: { fast_mode: true },
    };

    await store.enqueue(makeInput({ id: "m1", providerSwitch }));
    await store.markDispatching("agent-1", ["m1"], "2026-11-30T07:00:01.000Z");
    await store.revertDispatching("agent-1", ["m1"]);

    expect((await store.listAll()).map((item) => item.providerSwitch)).toEqual([providerSwitch]);
  });

  test("enqueues items with monotonic per-recipient seq and lists them in order", async () => {
    const { store } = await adapter.create();

    expect(await store.listAll()).toEqual([]);
    expect(await store.listByRecipient("agent-1")).toEqual([]);
    expect(MAX_AGENT_QUEUE_DEPTH).toBe(100);

    const first = await store.enqueue(
      makeInput({
        id: "msg-1",
        recipientId: "agent-1",
        text: "first",
        attachments: [
          {
            type: "uploaded_file",
            id: "up-1",
            fileName: "screen.png",
            mimeType: "image/png",
            size: 1234,
            path: "/tmp/uploads/up-1/screen.png",
            role: "image",
          },
        ],
        sessionMode: "code",
        fingerprint: "fp-1",
      }),
    );
    const second = await store.enqueue(
      makeInput({
        id: "msg-2",
        recipientId: "agent-1",
        text: "second",
        source: { kind: "agent-message", agentId: "sender-1", title: "Worker" },
        urgency: "steer",
      }),
    );
    const other = await store.enqueue(
      makeInput({
        id: "msg-other",
        recipientId: "agent-2",
        text: "other recipient",
      }),
    );

    expect(first).toEqual({
      status: "inserted",
      record: {
        id: "msg-1",
        recipientId: "agent-1",
        seq: 1,
        enqueuedAt: "2026-11-30T07:00:00.000Z",
        text: "first",
        attachments: [
          {
            type: "uploaded_file",
            id: "up-1",
            fileName: "screen.png",
            mimeType: "image/png",
            size: 1234,
            path: "/tmp/uploads/up-1/screen.png",
            role: "image",
          },
        ],
        source: null,
        sessionMode: "code",
        unarchive: true,
        clearPendingPermissions: false,
        urgency: null,
        held: false,
        state: "queued",
        fingerprint: "fp-1",
      },
    });
    expect(second).toMatchObject({ status: "inserted", record: { id: "msg-2", seq: 2 } });
    expect(other).toMatchObject({
      status: "inserted",
      record: { id: "msg-other", recipientId: "agent-2", seq: 1 },
    });

    const list1 = await store.listByRecipient("agent-1");
    expect(list1.map((item) => item.id)).toEqual(["msg-1", "msg-2"]);
    expect(list1.map((item) => item.seq)).toEqual([1, 2]);

    const all = await store.listAll();
    expect(all.map((item) => `${item.recipientId}:${item.id}:${item.seq}`)).toEqual([
      "agent-1:msg-1:1",
      "agent-1:msg-2:2",
      "agent-2:msg-other:1",
    ]);
  });

  test("round-trips NUL bytes, lone surrogates, CJK, and payloads over 64 KiB losslessly", async () => {
    const { store } = await adapter.create();
    const trickyId = "msg\0middle\ud800lone\udfff";
    const secondId = "before\0\ud800id";
    const trickyMode = "mode\0\ud800custom";
    const trickyFingerprint = "fp\0\ud800hash";
    const trickyText = `prefix\0middle\ud800lone\udfff日本語🚀${"x".repeat(70 * 1024)}`;
    const largeAttachmentText = `attach\0\ud800${"y".repeat(70 * 1024)}`;

    const inserted = await store.enqueue(
      makeInput({
        id: trickyId,
        text: trickyText,
        sessionMode: trickyMode,
        fingerprint: trickyFingerprint,
        source: { kind: "agent-message", agentId: "sender-1", title: "Worker\0\ud800日本語" },
        attachments: [
          {
            type: "text",
            fileName: "big.txt",
            mimeType: "text/plain",
            size: largeAttachmentText.length,
            text: largeAttachmentText,
          },
        ],
      }),
    );

    expect(inserted.status).toBe("inserted");

    // Idempotency, markDispatching, revertDispatching, promote, clearUrgency,
    // withdraw, and remove must all match the exact unmangled id.
    const dup = await store.enqueue(
      makeInput({ id: trickyId, text: "ignored", fingerprint: trickyFingerprint }),
    );
    expect(dup).toMatchObject({ status: "duplicate", record: { id: trickyId } });

    const second = await store.enqueue(
      makeInput({ id: secondId, text: "behind", urgency: "steer" }),
    );
    expect(second).toMatchObject({ status: "inserted", record: { id: secondId, seq: 2 } });

    await store.clearUrgency("agent-1", [secondId]);
    const promoted = await store.promote("agent-1", secondId, "interrupt");
    expect(promoted.status).toBe("promoted");
    if (promoted.status === "promoted") {
      expect(promoted.promoted.map((item) => item.id)).toEqual([trickyId, secondId]);
    }

    const marked = await store.markDispatching("agent-1", [trickyId], "2026-11-30T07:05:00.000Z");
    expect(marked.map((item) => item.id)).toEqual([trickyId]);
    await store.revertDispatching("agent-1", [trickyId]);

    const listed = await store.listByRecipient("agent-1");
    expect(listed.map((item) => item.id)).toEqual([trickyId, secondId]);
    expect(listed[0]!.text).toBe(trickyText);
    expect(listed[0]!.sessionMode).toBe(trickyMode);
    expect(listed[0]!.fingerprint).toBe(trickyFingerprint);
    expect(listed[0]!.source).toEqual({
      kind: "agent-message",
      agentId: "sender-1",
      title: "Worker\0\ud800日本語",
    });
    expect(listed[0]!.attachments).toEqual([
      {
        type: "text",
        fileName: "big.txt",
        mimeType: "text/plain",
        size: largeAttachmentText.length,
        text: largeAttachmentText,
      },
    ]);

    expect(await store.withdraw("agent-1", secondId)).toMatchObject({
      status: "withdrawn",
      item: { id: secondId },
    });
    await store.remove("agent-1", [trickyId]);
    expect(await store.listByRecipient("agent-1")).toEqual([]);
  });

  test("clones inputs and returned records so external mutations cannot corrupt store state", async () => {
    const { store } = await adapter.create();
    const attachments: EnqueueStoreInput["attachments"] = [
      {
        type: "text",
        fileName: "note.txt",
        mimeType: "text/plain",
        size: 5,
        text: "hello",
      },
    ];
    const source: EnqueueStoreInput["source"] = {
      kind: "agent-notification",
      agentId: "child-1",
      event: "finished",
    };

    const inserted = await store.enqueue(makeInput({ attachments, source }));
    expect(inserted.status).toBe("inserted");
    attachments.push({
      type: "text",
      fileName: "mutated.txt",
      mimeType: "text/plain",
      size: 3,
      text: "bad",
    });
    source.agentId = "tampered";
    if (inserted.status === "inserted") {
      inserted.record.text = "tampered";
      inserted.record.attachments.length = 0;
    }

    const listed = await store.listByRecipient("agent-1");
    expect(listed).toHaveLength(1);
    expect(listed[0]!.text).toBe("hello world");
    expect(listed[0]!.attachments).toHaveLength(1);
    expect(listed[0]!.source).toEqual({
      kind: "agent-notification",
      agentId: "child-1",
      event: "finished",
    });

    listed[0]!.text = "mutated-after-list";
    expect((await store.listByRecipient("agent-1"))[0]!.text).toBe("hello world");
  });

  test("enqueue is idempotent on matching fingerprint and reports conflict on mismatch", async () => {
    const { store } = await adapter.create();

    const first = await store.enqueue(makeInput({ id: "k1", text: "one", fingerprint: "fp-1" }));
    expect(first).toMatchObject({ status: "inserted", record: { id: "k1", seq: 1 } });

    const duplicate = await store.enqueue(
      makeInput({ id: "k1", text: "ignored duplicate payload", fingerprint: "fp-1" }),
    );
    expect(duplicate).toEqual({
      status: "duplicate",
      record: first.status === "inserted" ? first.record : undefined,
    });

    const conflict = await store.enqueue(
      makeInput({ id: "k1", text: "different", fingerprint: "fp-2" }),
    );
    expect(conflict).toEqual({ status: "conflict" });

    const undefFirst = await store.enqueue(makeInput({ id: "k2", text: "no-fp" }));
    expect(undefFirst).toMatchObject({ status: "inserted", record: { id: "k2", seq: 2 } });

    const undefDup = await store.enqueue(makeInput({ id: "k2", text: "retry" }));
    expect(undefDup).toMatchObject({ status: "duplicate", record: { id: "k2", seq: 2 } });

    const undefConflict = await store.enqueue(
      makeInput({ id: "k2", text: "added-fp", fingerprint: "fp-added" }),
    );
    expect(undefConflict).toEqual({ status: "conflict" });

    const items = await store.listByRecipient("agent-1");
    expect(items.map((item) => item.id)).toEqual(["k1", "k2"]);
  });

  test("enforces per-recipient depth cap while still allowing idempotent retries", async () => {
    const { store } = await adapter.create();

    for (let i = 1; i <= MAX_AGENT_QUEUE_DEPTH; i++) {
      const res = await store.enqueue(
        makeInput({ id: `m-${i}`, text: `msg ${i}`, fingerprint: `fp-${i}` }),
      );
      expect(res.status).toBe("inserted");
    }

    const overflow = await store.enqueue(
      makeInput({ id: "m-overflow", text: "too many", fingerprint: "fp-overflow" }),
    );
    expect(overflow).toEqual({ status: "full", limit: MAX_AGENT_QUEUE_DEPTH });

    const retryAtCap = await store.enqueue(
      makeInput({ id: "m-1", text: "msg 1", fingerprint: "fp-1" }),
    );
    expect(retryAtCap).toMatchObject({ status: "duplicate", record: { id: "m-1", seq: 1 } });

    const conflictAtCap = await store.enqueue(
      makeInput({ id: "m-1", text: "changed", fingerprint: "fp-other" }),
    );
    expect(conflictAtCap).toEqual({ status: "conflict" });

    // Other recipients have independent caps.
    const otherRecipient = await store.enqueue(
      makeInput({ id: "other-1", recipientId: "agent-2", text: "separate queue" }),
    );
    expect(otherRecipient.status).toBe("inserted");

    // Removing one frees capacity and keeps seq monotonic.
    await store.remove("agent-1", ["m-50"]);
    const afterRemoval = await store.enqueue(
      makeInput({ id: "m-101", text: "msg 101", fingerprint: "fp-101" }),
    );
    expect(afterRemoval).toMatchObject({
      status: "inserted",
      record: { id: "m-101", seq: MAX_AGENT_QUEUE_DEPTH + 1 },
    });
  });

  test("keeps seq strictly monotonic across removals and withdrawals", async () => {
    const { store } = await adapter.create();

    await store.enqueue(makeInput({ id: "a" }));
    await store.enqueue(makeInput({ id: "b" }));
    await store.enqueue(makeInput({ id: "c" }));

    const withdrawn = await store.withdraw("agent-1", "c");
    expect(withdrawn.status).toBe("withdrawn");
    await store.remove("agent-1", ["a"]);

    const fourth = await store.enqueue(makeInput({ id: "d" }));
    expect(fourth).toMatchObject({ status: "inserted", record: { id: "d", seq: 4 } });

    await store.clearRecipient("agent-1");
    const fifth = await store.enqueue(makeInput({ id: "e" }));
    expect(fifth).toMatchObject({ status: "inserted", record: { id: "e", seq: 5 } });
  });

  test("markDispatching and revertDispatching preserve seq, held, and urgency", async () => {
    const { store } = await adapter.create();

    await store.enqueue(makeInput({ id: "m1", held: true, urgency: "steer" }));
    await store.enqueue(makeInput({ id: "m2", held: false, urgency: null }));
    await store.enqueue(makeInput({ id: "m3" }));

    const marked = await store.markDispatching(
      "agent-1",
      ["m2", "m1", "missing"],
      "2026-11-30T07:05:00.000Z",
    );
    expect(marked.map((item) => item.id)).toEqual(["m1", "m2"]);
    expect(marked.every((item) => item.state === "dispatching")).toBe(true);
    expect(marked.every((item) => item.dispatchAttemptedAt === "2026-11-30T07:05:00.000Z")).toBe(
      true,
    );

    // Re-marking an already dispatching item does not overwrite its dispatchAttemptedAt.
    const remark = await store.markDispatching("agent-1", ["m1", "m3"], "2026-11-30T07:06:00.000Z");
    expect(remark.map((item) => item.id)).toEqual(["m3"]);
    expect(remark[0]!.dispatchAttemptedAt).toBe("2026-11-30T07:06:00.000Z");

    await store.revertDispatching("agent-1", ["m1", "m3", "nonexistent"]);

    const items = await store.listByRecipient("agent-1");
    expect(items).toEqual([
      expect.objectContaining({
        id: "m1",
        seq: 1,
        held: true,
        urgency: "steer",
        state: "queued",
      }),
      expect.objectContaining({
        id: "m2",
        seq: 2,
        held: false,
        urgency: null,
        state: "dispatching",
        dispatchAttemptedAt: "2026-11-30T07:05:00.000Z",
      }),
      expect.objectContaining({
        id: "m3",
        seq: 3,
        state: "queued",
      }),
    ]);
    expect("dispatchAttemptedAt" in items[0]!).toBe(false);
    expect("dispatchAttemptedAt" in items[2]!).toBe(false);
  });

  test("clearUrgency clears urgency for matching ids without changing held or state", async () => {
    const { store } = await adapter.create();

    await store.enqueue(makeInput({ id: "m1", urgency: "interrupt", held: false }));
    await store.enqueue(makeInput({ id: "m2", urgency: "steer", held: true }));
    await store.enqueue(makeInput({ id: "m3", urgency: null, held: false }));
    await store.markDispatching("agent-1", ["m1"], "2026-11-30T07:05:00.000Z");

    await store.clearUrgency("agent-1", ["m1", "m3", "missing"]);
    await store.clearUrgency("agent-1", []);

    expect(
      (await store.listByRecipient("agent-1")).map((item) => ({
        id: item.id,
        urgency: item.urgency,
        held: item.held,
        state: item.state,
      })),
    ).toEqual([
      { id: "m1", urgency: null, held: false, state: "dispatching" },
      { id: "m2", urgency: "steer", held: true, state: "queued" },
      { id: "m3", urgency: null, held: false, state: "queued" },
    ]);
  });

  test("markHeld marks all items held and clears urgency while preserving state", async () => {
    const { store } = await adapter.create();

    expect(await store.markHeld("agent-1")).toEqual([]);

    await store.enqueue(makeInput({ id: "m1", urgency: "interrupt", held: false }));
    await store.enqueue(makeInput({ id: "m2", urgency: "steer", held: false }));
    await store.markDispatching("agent-1", ["m1"], "2026-11-30T07:05:00.000Z");

    const held = await store.markHeld("agent-1");
    expect(held).toEqual([
      expect.objectContaining({
        id: "m1",
        seq: 1,
        held: true,
        urgency: null,
        state: "dispatching",
      }),
      expect.objectContaining({
        id: "m2",
        seq: 2,
        held: true,
        urgency: null,
        state: "queued",
      }),
    ]);

    await store.clearHeld("agent-1");
    expect(
      (await store.listByRecipient("agent-1")).map((item) => ({
        id: item.id,
        held: item.held,
        urgency: item.urgency,
        state: item.state,
      })),
    ).toEqual([
      { id: "m1", held: false, urgency: null, state: "dispatching" },
      { id: "m2", held: false, urgency: null, state: "queued" },
    ]);
  });

  test("markHeld({ humanOnly: true }) holds only source === null rows and clears urgency on all rows; clearHeld({ nonHumanOnly: true }) keeps human holds", async () => {
    const { store } = await adapter.create();

    await store.enqueue(makeInput({ id: "h1", source: null, urgency: "interrupt", held: false }));
    await store.enqueue(
      makeInput({
        id: "p1",
        source: { kind: "agent-message", agentId: "peer-1" },
        urgency: "steer",
        held: false,
      }),
    );
    await store.enqueue(
      makeInput({
        id: "p2-err",
        source: { kind: "agent-message", agentId: "peer-2" },
        urgency: null,
        held: true,
      }),
    );

    const afterStop = await store.markHeld("agent-1", { humanOnly: true });
    expect(afterStop.map(({ id, held, urgency }) => ({ id, held, urgency }))).toEqual([
      { id: "h1", held: true, urgency: null },
      { id: "p1", held: false, urgency: null },
      { id: "p2-err", held: true, urgency: null },
    ]);

    await store.clearHeld("agent-1", { nonHumanOnly: true });
    expect((await store.listByRecipient("agent-1")).map(({ id, held }) => ({ id, held }))).toEqual([
      { id: "h1", held: true },
      { id: "p1", held: false },
      { id: "p2-err", held: false },
    ]);
  });

  test("promote promotes FIFO prefix 0..k, clears held, and reports not_found / already_dispatching", async () => {
    const { store } = await adapter.create();

    expect(await store.promote("agent-1", "missing", "steer")).toEqual({ status: "not_found" });

    await store.enqueue(makeInput({ id: "m1", held: true, urgency: null }));
    await store.enqueue(makeInput({ id: "m2", held: true, urgency: null }));
    await store.enqueue(makeInput({ id: "m3", held: true, urgency: null }));

    // Promote middle item m2 -> promotes prefix [m1, m2], leaves m3 untouched.
    const promotedPrefix = await store.promote("agent-1", "m2", "interrupt");
    expect(promotedPrefix.status).toBe("promoted");
    if (promotedPrefix.status === "promoted") {
      expect(promotedPrefix.promoted.map((item) => item.id)).toEqual(["m1", "m2"]);
      expect(
        promotedPrefix.promoted.every((item) => !item.held && item.urgency === "interrupt"),
      ).toBe(true);
      expect(promotedPrefix.items.map((item) => [item.id, item.held, item.urgency])).toEqual([
        ["m1", false, "interrupt"],
        ["m2", false, "interrupt"],
        ["m3", true, null],
      ]);
    }

    // Target itself is dispatching -> already_dispatching without mutating anything.
    await store.markDispatching("agent-1", ["m1"], "2026-11-30T07:05:00.000Z");
    expect(await store.promote("agent-1", "m1", "steer")).toEqual({
      status: "already_dispatching",
    });

    // Earlier item m1 is dispatching while target m3 is queued -> leaves m1 dispatching, promotes queued prefix [m2, m3].
    const promotePastDispatching = await store.promote("agent-1", "m3", "steer");
    expect(promotePastDispatching.status).toBe("promoted");
    if (promotePastDispatching.status === "promoted") {
      expect(promotePastDispatching.promoted.map((item) => item.id)).toEqual(["m2", "m3"]);
      expect(
        promotePastDispatching.items.map((item) => ({
          id: item.id,
          state: item.state,
          held: item.held,
          urgency: item.urgency,
        })),
      ).toEqual([
        { id: "m1", state: "dispatching", held: false, urgency: "interrupt" },
        { id: "m2", state: "queued", held: false, urgency: "steer" },
        { id: "m3", state: "queued", held: false, urgency: "steer" },
      ]);
    }
  });

  test("withdraw atomically distinguishes withdrawn, not_found, and already_dispatching", async () => {
    const { store } = await adapter.create();

    expect(await store.withdraw("agent-1", "missing")).toEqual({ status: "not_found" });

    await store.enqueue(makeInput({ id: "m1", text: "first" }));
    await store.enqueue(makeInput({ id: "m2", text: "second" }));
    await store.markDispatching("agent-1", ["m1"], "2026-11-30T07:05:00.000Z");

    expect(await store.withdraw("agent-1", "m1")).toEqual({ status: "already_dispatching" });
    expect((await store.listByRecipient("agent-1")).map((item) => item.id)).toEqual(["m1", "m2"]);

    const withdrawn = await store.withdraw("agent-1", "m2");
    expect(withdrawn).toEqual({
      status: "withdrawn",
      item: expect.objectContaining({ id: "m2", seq: 2, text: "second", state: "queued" }),
    });
    expect(await store.withdraw("agent-1", "m2")).toEqual({ status: "not_found" });
    expect((await store.listByRecipient("agent-1")).map((item) => item.id)).toEqual(["m1"]);
  });

  test("remove and clearRecipient delete items regardless of state without affecting other recipients", async () => {
    const { store } = await adapter.create();

    await store.enqueue(makeInput({ id: "a1", recipientId: "agent-1" }));
    await store.enqueue(makeInput({ id: "a2", recipientId: "agent-1" }));
    await store.enqueue(makeInput({ id: "a3", recipientId: "agent-1" }));
    await store.enqueue(makeInput({ id: "b1", recipientId: "agent-2" }));
    await store.markDispatching("agent-1", ["a1"], "2026-11-30T07:05:00.000Z");

    await store.remove("agent-1", ["a1", "missing"]);
    expect((await store.listByRecipient("agent-1")).map((item) => item.id)).toEqual(["a2", "a3"]);

    await store.markDispatching("agent-1", ["a2"], "2026-11-30T07:05:01.000Z");
    const cleared = await store.clearRecipient("agent-1");
    expect(cleared.map((item) => item.id)).toEqual(["a2", "a3"]);
    expect(await store.listByRecipient("agent-1")).toEqual([]);
    expect(await store.clearRecipient("agent-1")).toEqual([]);
    expect((await store.listByRecipient("agent-2")).map((item) => item.id)).toEqual(["b1"]);
  });

  test("serializes concurrent mutations on the same recipient without lost updates", async () => {
    const { store } = await adapter.create();

    const enqueueResults = await Promise.all(
      Array.from({ length: 20 }, (_, index) =>
        store.enqueue(makeInput({ id: `concurrent-${index}`, text: `msg ${index}` })),
      ),
    );
    expect(enqueueResults.every((result) => result.status === "inserted")).toBe(true);

    const listed = await store.listByRecipient("agent-1");
    expect(listed).toHaveLength(20);
    expect(listed.map((item) => item.seq)).toEqual(
      Array.from({ length: 20 }, (_, index) => index + 1),
    );

    // Racing withdraw vs markDispatching on the same item allows only one winner.
    const [withdrawOutcome, markOutcome] = await Promise.all([
      store.withdraw("agent-1", "concurrent-0"),
      store.markDispatching("agent-1", ["concurrent-0"], "2026-11-30T07:05:00.000Z"),
    ]);
    if (withdrawOutcome.status === "withdrawn") {
      expect(markOutcome).toEqual([]);
    } else {
      expect(withdrawOutcome).toEqual({ status: "already_dispatching" });
      expect(markOutcome.map((item) => item.id)).toEqual(["concurrent-0"]);
    }
  });

  test("rejects invalid recipient ids on every recipient-scoped operation", async () => {
    const { store } = await adapter.create();
    const invalidIds = ["", ".", "..", "../escape", "a/b", "a\\b", "a\0b", "agent.json"];

    for (const badId of invalidIds) {
      await expect(store.listByRecipient(badId)).rejects.toThrow(/Invalid agent queue recipient/);
      await expect(store.enqueue(makeInput({ recipientId: badId }))).rejects.toThrow(
        /Invalid agent queue recipient/,
      );
      await expect(
        store.markDispatching(badId, ["msg-1"], "2026-11-30T07:05:00.000Z"),
      ).rejects.toThrow(/Invalid agent queue recipient/);
      await expect(store.revertDispatching(badId, ["msg-1"])).rejects.toThrow(
        /Invalid agent queue recipient/,
      );
      await expect(store.markHeld(badId)).rejects.toThrow(/Invalid agent queue recipient/);
      await expect(store.clearUrgency(badId, ["msg-1"])).rejects.toThrow(
        /Invalid agent queue recipient/,
      );
      await expect(store.promote(badId, "msg-1", "steer")).rejects.toThrow(
        /Invalid agent queue recipient/,
      );
      await expect(store.withdraw(badId, "msg-1")).rejects.toThrow(/Invalid agent queue recipient/);
      await expect(store.remove(badId, ["msg-1"])).rejects.toThrow(/Invalid agent queue recipient/);
      await expect(store.clearRecipient(badId)).rejects.toThrow(/Invalid agent queue recipient/);
    }
  });

  test("bindHandoff atomically migrates queued and held items, leaves dispatching, and enforces idempotency and conflicts", async () => {
    const { store } = await adapter.create();
    await store.enqueue(makeInput({ id: "m-disp", recipientId: "pred", text: "in flight" }));
    await store.markDispatching("pred", ["m-disp"], "2027-01-01T00:00:00.000Z");
    await store.enqueue(
      makeInput({ id: "m-q1", recipientId: "pred", text: "queued 1", held: true }),
    );
    await store.enqueue(makeInput({ id: "m-q2", recipientId: "pred", text: "queued 2" }));
    await store.enqueue(makeInput({ id: "m-succ", recipientId: "succ", text: "existing on succ" }));

    const bound = await store.bindHandoff({
      predecessorAgentId: "pred",
      successorAgentId: "succ",
      handoffId: "hoff-1",
      epoch: 9,
      boundAt: "2027-01-01T00:01:00.000Z",
    });
    expect(bound).toMatchObject({
      ok: true,
      predecessorAgentId: "pred",
      successorAgentId: "succ",
      targetAgentId: "succ",
      handoffId: "hoff-1",
      epoch: 9,
      boundAt: "2027-01-01T00:01:00.000Z",
      idempotent: false,
    });
    if (!bound.ok) throw new Error("expected bind ok");
    expect(bound.migratedRecords.map((r) => r.id)).toEqual(["m-q1", "m-q2"]);
    expect(bound.migratedRecords.every((r) => r.recipientId === "succ" && !r.held)).toBe(true);

    // Dispatching item stayed on pred; queued items moved onto succ after m-succ.
    expect((await store.listByRecipient("pred")).map((r) => r.id)).toEqual(["m-disp"]);
    expect((await store.listByRecipient("succ")).map((r) => r.id)).toEqual([
      "m-succ",
      "m-q1",
      "m-q2",
    ]);

    // Idempotent retry (with matching epoch and with null epoch).
    const retry1 = await store.bindHandoff({
      predecessorAgentId: "pred",
      successorAgentId: "succ",
      handoffId: "hoff-1",
      epoch: 9,
      boundAt: "2027-01-01T00:02:00.000Z",
    });
    expect(retry1).toMatchObject({ ok: true, idempotent: true, migratedRecords: [] });
    const retry2 = await store.bindHandoff({
      predecessorAgentId: "pred",
      successorAgentId: "succ",
      handoffId: "hoff-1",
      epoch: null,
      boundAt: "2027-01-01T00:02:00.000Z",
    });
    expect(retry2).toMatchObject({ ok: true, idempotent: true, epoch: 9, migratedRecords: [] });

    // Conflicting successor / handoffId / epoch rejected with HANDOFF_CONFLICT + alreadyBoundTo.
    const conflict = await store.bindHandoff({
      predecessorAgentId: "pred",
      successorAgentId: "other",
      handoffId: "hoff-2",
      epoch: 10,
      boundAt: "2027-01-01T00:03:00.000Z",
    });
    expect(conflict).toMatchObject({
      ok: false,
      errorCode: "HANDOFF_CONFLICT",
      alreadyBoundTo: "succ",
    });

    // Late enqueue to pred redirects atomically onto succ and dedups with fingerprint.
    const redirected = await store.enqueue(
      makeInput({ id: "m-late", recipientId: "pred", text: "late", fingerprint: "fp-late" }),
    );
    expect(redirected).toMatchObject({
      status: "inserted",
      forwardedFromAgentId: "pred",
      hopCount: 1,
      record: { recipientId: "succ", id: "m-late" },
    });
    const dup = await store.enqueue(
      makeInput({ id: "m-late", recipientId: "pred", text: "late", fingerprint: "fp-late" }),
    );
    expect(dup).toMatchObject({ status: "duplicate", forwardedFromAgentId: "pred", hopCount: 1 });
    const fpConflict = await store.enqueue(
      makeInput({ id: "m-late", recipientId: "pred", text: "diff", fingerprint: "fp-diff" }),
    );
    expect(fpConflict).toEqual({ status: "conflict" });
  });

  test("bindHandoff rejects self, 2-cycle, 3-cycle, archived successor, fingerprint conflict, and depth limit", async () => {
    const { store } = await adapter.create();

    const selfBind = await store.bindHandoff({
      predecessorAgentId: "a",
      successorAgentId: "a",
      handoffId: "h-self",
      epoch: null,
      boundAt: "2027-01-01T00:00:00.000Z",
    });
    expect(selfBind).toMatchObject({ ok: false, errorCode: "HANDOFF_CYCLE" });

    const archived = await store.bindHandoff({
      predecessorAgentId: "a",
      successorAgentId: "arch",
      handoffId: "h-arch",
      epoch: null,
      boundAt: "2027-01-01T00:00:00.000Z",
      successorArchived: true,
    });
    expect(archived).toMatchObject({ ok: false, errorCode: "INVALID_HANDOFF" });

    // Fingerprint conflict pre-check rolls back cleanly before inserting link.
    await store.enqueue(makeInput({ id: "dup-id", recipientId: "x", fingerprint: "fp-1" }));
    await store.enqueue(makeInput({ id: "dup-id", recipientId: "y", fingerprint: "fp-2" }));
    const fpBind = await store.bindHandoff({
      predecessorAgentId: "x",
      successorAgentId: "y",
      handoffId: "h-fp",
      epoch: null,
      boundAt: "2027-01-01T00:00:00.000Z",
    });
    expect(fpBind).toMatchObject({ ok: false, errorCode: "INVALID_HANDOFF" });
    expect(await store.getHandoffLink("x")).toBeNull();

    // Multi-hop chain and cycle rejection.
    expect(
      await store.bindHandoff({
        predecessorAgentId: "a",
        successorAgentId: "b",
        handoffId: "h-ab",
        epoch: null,
        boundAt: "2027-01-01T00:00:00.000Z",
      }),
    ).toMatchObject({ ok: true });
    expect(
      await store.bindHandoff({
        predecessorAgentId: "b",
        successorAgentId: "a",
        handoffId: "h-ba",
        epoch: null,
        boundAt: "2027-01-01T00:00:00.000Z",
      }),
    ).toMatchObject({ ok: false, errorCode: "HANDOFF_CYCLE" });
    expect(
      await store.bindHandoff({
        predecessorAgentId: "b",
        successorAgentId: "c",
        handoffId: "h-bc",
        epoch: null,
        boundAt: "2027-01-01T00:00:00.000Z",
      }),
    ).toMatchObject({ ok: true });
    expect(
      await store.bindHandoff({
        predecessorAgentId: "c",
        successorAgentId: "a",
        handoffId: "h-ca",
        epoch: null,
        boundAt: "2027-01-01T00:00:00.000Z",
      }),
    ).toMatchObject({ ok: false, errorCode: "HANDOFF_CYCLE" });
    expect(await store.resolveHandoffTarget("a")).toEqual({
      requestedAgentId: "a",
      resolvedAgentId: "c",
      forwardedFromAgentId: "a",
      hopCount: 2,
      chain: ["a", "b", "c"],
    });

    // Exceeding MAX_HANDOFF_HOPS rejected cleanly.
    for (let i = 0; i < MAX_HANDOFF_HOPS - 1; i += 1) {
      const res = await store.bindHandoff({
        predecessorAgentId: `n-${i}`,
        successorAgentId: `n-${i + 1}`,
        handoffId: `h-${i}`,
        epoch: null,
        boundAt: "2027-01-01T00:00:00.000Z",
      });
      expect(res.ok).toBe(true);
    }
    const overflow = await store.bindHandoff({
      predecessorAgentId: `n-${MAX_HANDOFF_HOPS - 1}`,
      successorAgentId: `n-${MAX_HANDOFF_HOPS}`,
      handoffId: "h-over",
      epoch: null,
      boundAt: "2027-01-01T00:00:00.000Z",
    });
    expect(overflow.ok).toBe(true);
    const tooDeep = await store.bindHandoff({
      predecessorAgentId: `n-${MAX_HANDOFF_HOPS}`,
      successorAgentId: `n-${MAX_HANDOFF_HOPS + 1}`,
      handoffId: "h-deep",
      epoch: null,
      boundAt: "2027-01-01T00:00:00.000Z",
    });
    expect(tooDeep).toMatchObject({ ok: false, errorCode: "HANDOFF_CYCLE" });
  });

  test("returns deduplicatedIds, checks expectedTargetAgentId atomically, enforces pinRecipient, and lists reverse predecessors", async () => {
    const { store } = await adapter.create();
    await store.enqueue(makeInput({ recipientId: "pred", id: "dup-1", fingerprint: "fp-same" }));
    await store.enqueue(makeInput({ recipientId: "succ", id: "dup-1", fingerprint: "fp-same" }));
    await store.enqueue(makeInput({ recipientId: "pred", id: "move-1", fingerprint: "fp-move" }));

    const bound = await store.bindHandoff({
      predecessorAgentId: "pred",
      successorAgentId: "succ",
      handoffId: "h-dedup",
      epoch: 1,
      boundAt: "2027-01-01T00:00:00.000Z",
      expectedTargetAgentId: "wrong-target",
    });
    expect(bound).toMatchObject({ ok: false, errorCode: "HANDOFF_CONFLICT" });
    expect(await store.getHandoffLink("pred")).toBeNull();
    expect((await store.listByRecipient("pred")).map((row) => row.id)).toEqual(["dup-1", "move-1"]);

    const okBound = await store.bindHandoff({
      predecessorAgentId: "pred",
      successorAgentId: "succ",
      handoffId: "h-dedup",
      epoch: 1,
      boundAt: "2027-01-01T00:00:00.000Z",
      expectedTargetAgentId: "succ",
    });
    expect(okBound).toMatchObject({
      ok: true,
      targetAgentId: "succ",
      deduplicatedIds: ["dup-1"],
    });
    if (okBound.ok) {
      expect(okBound.migratedRecords.map((row) => row.id)).toEqual(["move-1"]);
    }

    const pinned = await store.enqueue(
      makeInput({ recipientId: "pred", id: "pinned-1", pinRecipient: true }),
    );
    expect(pinned).toEqual({ status: "redirect_forbidden", resolvedAgentId: "succ" });
    expect((await store.listByRecipient("succ")).some((row) => row.id === "pinned-1")).toBe(false);

    await store.bindHandoff({
      predecessorAgentId: "root",
      successorAgentId: "pred",
      handoffId: "h-root",
      epoch: 1,
      boundAt: "2027-01-01T00:00:01.000Z",
    });
    await store.bindHandoff({
      predecessorAgentId: "side",
      successorAgentId: "succ",
      handoffId: "h-side",
      epoch: 1,
      boundAt: "2027-01-01T00:00:02.000Z",
    });
    expect((await store.listPredecessorAgentIds("succ")).sort()).toEqual(["pred", "root", "side"]);
  });

  test("migrateQueuedForBoundPredecessor skipConflicts preserves both conflicting rows while migrating others", async () => {
    const { store } = await adapter.create();
    await store.enqueue(makeInput({ recipientId: "pred", id: "c-disp", fingerprint: "fp-a" }));
    await store.markDispatching("pred", ["c-disp"], "2027-01-01T00:00:00.000Z");
    await store.enqueue(makeInput({ recipientId: "succ", id: "c-disp", fingerprint: "fp-b" }));
    await store.enqueue(makeInput({ recipientId: "pred", id: "ok-move", fingerprint: "fp-ok" }));
    const bound = await store.bindHandoff({
      predecessorAgentId: "pred",
      successorAgentId: "succ",
      handoffId: "h-skip-conflict",
      epoch: 1,
      boundAt: "2027-01-01T00:00:01.000Z",
    });
    expect(bound.ok).toBe(true);
    await store.revertDispatching("pred", ["c-disp"]);

    await expect(store.migrateQueuedForBoundPredecessor("pred")).rejects.toThrow(
      "handoff_migration_fingerprint_conflict",
    );
    const migrated = await store.migrateQueuedForBoundPredecessor("pred", { skipConflicts: true });
    expect(migrated).toMatchObject({
      targetAgentId: "succ",
      conflictedIds: ["c-disp"],
    });
    expect((await store.listByRecipient("pred")).map((r) => r.id)).toEqual(["c-disp"]);
    expect((await store.listByRecipient("succ")).map((r) => r.id)).toEqual(["c-disp", "ok-move"]);
    expect((await store.listByRecipient("succ"))[0]?.fingerprint).toBe("fp-b");
  });

  test("migrateQueuedForBoundPredecessor enforces expectedTargetAgentId and honors skipIds", async () => {
    const { store } = await adapter.create();
    // Leave both rows dispatching at bind time so both stay on pred2 when reverted.
    await store.enqueue(makeInput({ recipientId: "pred2", id: "skip-tomb", fingerprint: "fp-1" }));
    await store.enqueue(makeInput({ recipientId: "pred2", id: "move-ok", fingerprint: "fp-2" }));
    await store.markDispatching("pred2", ["skip-tomb", "move-ok"], "2027-01-01T00:00:01.000Z");
    await store.enqueue(makeInput({ recipientId: "succ2", id: "skip-tomb", fingerprint: "fp-1" }));
    await store.bindHandoff({
      predecessorAgentId: "pred2",
      successorAgentId: "succ2",
      handoffId: "h-cas-skip-2",
      epoch: 1,
      boundAt: "2027-01-01T00:00:02.000Z",
    });
    await store.revertDispatching("pred2", ["skip-tomb", "move-ok"]);

    await expect(
      store.migrateQueuedForBoundPredecessor("pred2", { expectedTargetAgentId: "other-target" }),
    ).rejects.toThrow("handoff_migration_target_changed");
    expect((await store.listByRecipient("pred2")).map((r) => r.id).sort()).toEqual([
      "move-ok",
      "skip-tomb",
    ]);

    const migrated = await store.migrateQueuedForBoundPredecessor("pred2", {
      skipIds: ["skip-tomb"],
    });
    expect(migrated).toMatchObject({
      targetAgentId: "succ2",
      deduplicatedIds: [],
      conflictedIds: [],
    });
    expect(migrated?.migratedRecords.map((r) => r.id)).toEqual(["move-ok"]);
    expect((await store.listByRecipient("pred2")).map((r) => r.id)).toEqual(["skip-tomb"]);
    expect((await store.listByRecipient("succ2")).map((r) => r.id).sort()).toEqual([
      "move-ok",
      "skip-tomb",
    ]);
  });

  test("bindHandoff honors skipIds on both fresh bind and idempotent retry", async () => {
    const { store } = await adapter.create();
    await store.enqueue(makeInput({ recipientId: "bp", id: "skip-fresh", fingerprint: "fp-s" }));
    await store.enqueue(makeInput({ recipientId: "bp", id: "move-fresh", fingerprint: "fp-m" }));
    await store.enqueue(makeInput({ recipientId: "bp", id: "skip-retry", fingerprint: "fp-r" }));
    await store.markDispatching("bp", ["skip-retry"], "2027-01-01T00:00:00.500Z");
    await store.enqueue(makeInput({ recipientId: "bs", id: "skip-fresh", fingerprint: "fp-c" }));
    await store.enqueue(makeInput({ recipientId: "bs", id: "skip-retry", fingerprint: "fp-r" }));

    const fresh = await store.bindHandoff({
      predecessorAgentId: "bp",
      successorAgentId: "bs",
      handoffId: "h-skip-bind",
      epoch: 1,
      boundAt: "2027-01-01T00:00:01.000Z",
      skipIds: ["skip-fresh"],
    });
    expect(fresh.ok).toBe(true);
    if (!fresh.ok) throw new Error("expected bind success");
    expect(fresh.idempotent).toBe(false);
    expect(fresh.migratedRecords.map((r) => r.id)).toEqual(["move-fresh"]);
    expect(fresh.deduplicatedIds).toEqual([]);
    expect((await store.listByRecipient("bp")).map((r) => r.id).sort()).toEqual([
      "skip-fresh",
      "skip-retry",
    ]);

    // Revert skip-retry to queued on bp; retry with skipIds must NOT deduplicate/delete it.
    await store.revertDispatching("bp", ["skip-retry"]);
    const retrySkipped = await store.bindHandoff({
      predecessorAgentId: "bp",
      successorAgentId: "bs",
      handoffId: "h-skip-bind",
      epoch: 1,
      boundAt: "2027-01-01T00:00:02.000Z",
      skipIds: ["skip-fresh", "skip-retry"],
    });
    expect(retrySkipped.ok).toBe(true);
    if (!retrySkipped.ok) throw new Error("expected retry success");
    expect(retrySkipped.idempotent).toBe(true);
    expect(retrySkipped.migratedRecords).toEqual([]);
    expect(retrySkipped.deduplicatedIds).toEqual([]);
    expect((await store.listByRecipient("bp")).map((r) => r.id).sort()).toEqual([
      "skip-fresh",
      "skip-retry",
    ]);

    // Once skip-retry leaves skipIds, the idempotent retry deduplicates it cleanly.
    const retryUnprotected = await store.bindHandoff({
      predecessorAgentId: "bp",
      successorAgentId: "bs",
      handoffId: "h-skip-bind",
      epoch: 1,
      boundAt: "2027-01-01T00:00:03.000Z",
      skipIds: ["skip-fresh"],
    });
    expect(retryUnprotected.ok).toBe(true);
    if (!retryUnprotected.ok) throw new Error("expected retry success");
    expect(retryUnprotected.idempotent).toBe(true);
    expect(retryUnprotected.deduplicatedIds).toEqual(["skip-retry"]);
    expect((await store.listByRecipient("bp")).map((r) => r.id)).toEqual(["skip-fresh"]);
  });
});

describe("createSqliteAgentMessageQueueStore persistence & schema", () => {
  test("upgrades a database saved before authors existed and keeps authors across reopen", async () => {
    const home = await createTempHome();
    const beforeAuthors: SchemaModule = {
      name: agentMessageQueueSchema.name,
      migrations: agentMessageQueueSchema.migrations.slice(0, 1),
    };
    const legacy = openDaemonDatabase({
      path: join(home, "paseo.db"),
      modules: [beforeAuthors],
      logger: createTestLogger(),
    });
    openDatabases.push(legacy);
    legacy.write((sql) => {
      sql.run(
        "INSERT INTO agent_message_queue_recipients (recipient_id, next_seq) VALUES (?, ?)",
        "agent-1",
        2,
      );
      sql.run(
        "INSERT INTO agent_message_queue_items (recipient_id, id_json, seq, enqueued_at, text_json, " +
          "attachments_json, unarchive, clear_pending_permissions, held, state) " +
          "VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
        "agent-1",
        JSON.stringify("old"),
        1,
        "2026-11-30T07:00:00.000Z",
        JSON.stringify("saved by an older daemon"),
        "[]",
        1,
        0,
        0,
        "queued",
      );
    });
    legacy.close();

    const upgraded = openQueueDatabase(home);
    const store = createSqliteAgentMessageQueueStore(upgraded);
    const alex = { accountId: "acct_alex", label: "Alex", avatarRevision: "custom:abc" };
    await store.enqueue(makeInput({ id: "new", author: alex }));
    upgraded.close();

    const reopened = createSqliteAgentMessageQueueStore(openQueueDatabase(home));
    const items = await reopened.listAll();
    expect(items.map(({ id, author }) => ({ id, author }))).toEqual([
      { id: "old", author: undefined },
      { id: "new", author: alex },
    ]);
  });

  test("persists items, states, payloads, and monotonic nextSeq across database reopen", async () => {
    const home = await createTempHome();
    const db1 = openQueueDatabase(home);
    const store1 = createSqliteAgentMessageQueueStore(db1);
    const largeText = `first\0\ud800${"z".repeat(70 * 1024)}`;

    await store1.enqueue(
      makeInput({
        id: "m1",
        text: largeText,
        source: { kind: "change-request-update", url: "https://github.com/getpaseo/paseo/pull/1" },
        sessionMode: "plan",
        fingerprint: "fp-1",
      }),
    );
    await store1.enqueue(
      makeInput({
        id: "m2",
        text: "second",
        held: true,
        providerSwitch: {
          provider: "codex",
          model: "gpt-5.4",
          modeId: "auto",
          thinkingOptionId: null,
        },
      }),
    );
    await store1.enqueue(makeInput({ id: "m3", text: "third" }));
    await store1.markDispatching("agent-1", ["m1"], "2026-11-30T07:10:00.000Z");
    await store1.withdraw("agent-1", "m3");
    db1.close();

    // Never creates the legacy agent-queues directory.
    await expect(access(join(home, "agent-queues"))).rejects.toMatchObject({ code: "ENOENT" });

    const db2 = openQueueDatabase(home);
    const restarted = createSqliteAgentMessageQueueStore(db2);
    expect(await restarted.listAll()).toEqual([
      expect.objectContaining({
        id: "m1",
        seq: 1,
        text: largeText,
        sessionMode: "plan",
        state: "dispatching",
        dispatchAttemptedAt: "2026-11-30T07:10:00.000Z",
        fingerprint: "fp-1",
      }),
      expect.objectContaining({
        id: "m2",
        seq: 2,
        held: true,
        state: "queued",
        providerSwitch: {
          provider: "codex",
          model: "gpt-5.4",
          modeId: "auto",
          thinkingOptionId: null,
        },
      }),
    ]);

    const afterRestartEnqueue = await restarted.enqueue(makeInput({ id: "m4", text: "fourth" }));
    expect(afterRestartEnqueue).toMatchObject({ status: "inserted", record: { id: "m4", seq: 4 } });

    // Monotonic nextSeq also survives clearRecipient + reopen.
    await restarted.clearRecipient("agent-1");
    db2.close();

    const db3 = openQueueDatabase(home);
    const afterClear = createSqliteAgentMessageQueueStore(db3);
    const fifth = await afterClear.enqueue(makeInput({ id: "m5", text: "fifth" }));
    expect(fifth).toMatchObject({ status: "inserted", record: { id: "m5", seq: 5 } });
  });

  test("registers agent_message_queues schema alongside timelineSchema and leaves empty recipients untouched", async () => {
    const home = await createTempHome();
    const database = openDaemonDatabase({
      path: join(home, "paseo.db"),
      modules: [timelineSchema, agentMessageQueueSchema],
      logger: createTestLogger(),
    });
    openDatabases.push(database);

    const version = database.read((sql) =>
      sql.get<{ version: number; min_reader_version: number }>(
        "SELECT version, min_reader_version FROM schema_versions WHERE module = ?",
        "agent_message_queues",
      ),
    );
    expect(version).toEqual({ version: 4, min_reader_version: 1 });

    const store = createSqliteAgentMessageQueueStore(database);
    expect(await store.listByRecipient("agent-1")).toEqual([]);
    expect(await store.markHeld("agent-1")).toEqual([]);
    expect(await store.withdraw("agent-1", "missing")).toEqual({ status: "not_found" });
    expect(await store.promote("agent-1", "missing", "steer")).toEqual({ status: "not_found" });
    await store.clearUrgency("agent-1", ["missing"]);
    await store.remove("agent-1", ["missing"]);
    expect(await store.clearRecipient("agent-1")).toEqual([]);

    const recipientCount = database.read((sql) =>
      sql.get<{ count: number }>("SELECT COUNT(*) AS count FROM agent_message_queue_recipients"),
    );
    expect(recipientCount?.count).toBe(0);
  });

  test("rejects operations with DatabaseClosedError after the database closes", async () => {
    const home = await createTempHome();
    const database = openQueueDatabase(home);
    const store = createSqliteAgentMessageQueueStore(database);
    database.close();

    await expect(store.listAll()).rejects.toBeInstanceOf(DatabaseClosedError);
    await expect(store.enqueue(makeInput({ id: "m1" }))).rejects.toBeInstanceOf(
      DatabaseClosedError,
    );
  });

  test("persists soft-steer deliveryClass, maxQueueWaitMs (including null), and originTransport across restart", async () => {
    const home = await createTempHome();
    const db1 = openQueueDatabase(home);
    const store1 = createSqliteAgentMessageQueueStore(db1);

    await store1.enqueue(
      makeInput({
        id: "class-1",
        deliveryClass: 1,
        maxQueueWaitMs: 120_000,
        originTransport: "local",
      }),
    );
    await store1.enqueue(
      makeInput({
        id: "class-3",
        deliveryClass: 3,
        maxQueueWaitMs: null,
        originTransport: "nats",
      }),
    );
    await store1.enqueue(makeInput({ id: "plain" }));
    db1.close();

    const db2 = openQueueDatabase(home);
    const store2 = createSqliteAgentMessageQueueStore(db2);
    const rows = await store2.listByRecipient("agent-1");
    expect(rows).toMatchObject([
      { id: "class-1", deliveryClass: 1, maxQueueWaitMs: 120_000, originTransport: "local" },
      { id: "class-3", deliveryClass: 3, maxQueueWaitMs: null, originTransport: "nats" },
      { id: "plain" },
    ]);
    expect(rows[2]?.deliveryClass).toBeUndefined();
    expect(rows[2]?.maxQueueWaitMs).toBeUndefined();
    expect(rows[2]?.originTransport).toBeUndefined();
  });

  test("migrates a v1 agent_message_queues database to v2 while preserving existing rows", async () => {
    const home = await createTempHome();
    const dbV1 = openDaemonDatabase({
      path: join(home, "paseo.db"),
      modules: [
        {
          name: agentMessageQueueSchema.name,
          migrations: [agentMessageQueueSchema.migrations[0]!],
        },
      ],
      logger: createTestLogger(),
    });
    openDatabases.push(dbV1);
    dbV1.write((sql) => {
      sql.run(
        "INSERT INTO agent_message_queue_recipients (recipient_id, next_seq) VALUES (?, ?)",
        "agent-1",
        2,
      );
      sql.run(
        "INSERT INTO agent_message_queue_items (" +
          "recipient_id, id_json, seq, enqueued_at, text_json, attachments_json, source_json, " +
          "session_mode_json, provider_switch_json, unarchive, clear_pending_permissions, " +
          "urgency, held, state, dispatch_attempted_at, fingerprint_json" +
          ") VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
        "agent-1",
        JSON.stringify("legacy-1"),
        1,
        "2026-12-01T00:00:00.000Z",
        JSON.stringify("from v1"),
        "[]",
        null,
        null,
        null,
        1,
        0,
        null,
        0,
        "queued",
        null,
        null,
      );
    });
    dbV1.close();

    const dbV2 = openQueueDatabase(home);
    const storeV2 = createSqliteAgentMessageQueueStore(dbV2);
    await storeV2.enqueue(
      makeInput({
        id: "v2-msg",
        deliveryClass: 1,
        maxQueueWaitMs: 120_000,
        originTransport: "local",
      }),
    );
    const rows = await storeV2.listByRecipient("agent-1");
    expect(rows).toMatchObject([
      { id: "legacy-1", seq: 1, text: "from v1" },
      { id: "v2-msg", seq: 2, deliveryClass: 1, maxQueueWaitMs: 120_000, originTransport: "local" },
    ]);
    expect(rows[0]?.deliveryClass).toBeUndefined();
    expect(rows[0]?.maxQueueWaitMs).toBeUndefined();
    expect(rows[0]?.originTransport).toBeUndefined();
  });
});
