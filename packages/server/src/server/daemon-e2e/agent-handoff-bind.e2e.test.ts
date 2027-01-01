import { mkdir } from "node:fs/promises";
import path from "node:path";
import { expect, test, vi } from "vitest";
import { DaemonRpcError } from "@getpaseo/client";
import { createTempDir } from "../../test-utils/temp-dir.js";
import { resolveDaemonVersion } from "../daemon-version.js";
import { makeOwnerIpcClient } from "../plugins/test-fixtures/access-e2e-harness.js";
import { DaemonClient } from "../test-utils/daemon-client.js";
import { createTestAgentClient } from "../test-utils/fake-agent-client.js";
import { createTestPaseoDaemon } from "../test-utils/paseo-daemon.js";

test("same-host handoff bind advertises capability, enforces archive refusal, forwards sends, and deduplicates retries", async () => {
  const cwd = await createTempDir("agent-handoff-bind-");
  const promptsByProviderSession: Array<{ text: string; sessionId: string }> = [];
  let releaseBusyTurn!: () => void;
  const busyTurnGate = new Promise<void>((resolve) => {
    releaseBusyTurn = resolve;
  });
  let releaseSuccBusyTurn!: () => void;
  const succBusyTurnGate = new Promise<void>((resolve) => {
    releaseSuccBusyTurn = resolve;
  });
  let sessionCounter = 0;

  const base = createTestAgentClient("codex", {
    onStartTurn(prompt, ctx) {
      const text = typeof prompt === "string" ? prompt : JSON.stringify(prompt);
      promptsByProviderSession.push({ text, sessionId: ctx.sessionId });
    },
    async beforeTurnComplete(prompt) {
      const text = typeof prompt === "string" ? prompt : JSON.stringify(prompt);
      if (text.includes("HOLD_SUCC_BUSY")) {
        await succBusyTurnGate;
      } else if (text.includes("HOLD_BUSY")) {
        await busyTurnGate;
      }
    },
  });
  const origCreate = base.createSession.bind(base);
  base.createSession = async (...args) => {
    sessionCounter += 1;
    return origCreate(...args);
  };

  let daemon: Awaited<ReturnType<typeof createTestPaseoDaemon>> | undefined;
  let client: DaemonClient | undefined;
  try {
    daemon = await createTestPaseoDaemon({
      paseoHomeRoot: path.join(cwd, "home"),
      workDir: path.join(cwd, "static"),
      cleanup: false,
      pluginsEnabled: false,
      agentClients: { codex: base },
    });
    client = new DaemonClient({ url: `ws://127.0.0.1:${daemon.port}/ws` });
    await client.connect();

    expect(client.getLastServerInfoMessage()?.features?.agentHandoffBind).toBe(true);

    const pred = await client.createAgent({ config: { provider: "codex", cwd } });
    const succ = await client.createAgent({ config: { provider: "codex", cwd } });
    const other = await client.createAgent({ config: { provider: "codex", cwd } });

    // Start a busy turn on pred so the next queued message stays undelivered.
    await client.sendMessage(pred.id, "HOLD_BUSY");
    await expect
      .poll(() => promptsByProviderSession.some((p) => p.text.includes("HOLD_BUSY")), {
        timeout: 5_000,
      })
      .toBe(true);

    const queued = await client.sendMessage(pred.id, "MIGRATE_ME", {
      activeTurnBehavior: "queue",
      messageId: "mid-migrate-1",
    });
    expect(queued.deliveryStatus).toBe("queued");

    // Archive without binding fails closed with AGENT_QUEUE_NONEMPTY + undeliveredCount.
    let archiveError: unknown;
    try {
      await client.archiveAgent(pred.id);
    } catch (err) {
      archiveError = err;
    }
    expect(archiveError).toBeInstanceOf(DaemonRpcError);
    expect(archiveError).toMatchObject({
      code: "AGENT_QUEUE_NONEMPTY",
      undeliveredCount: 1,
    });

    // Validation & cycle refusals.
    const selfRes = await client.bindAgentHandoff({
      predecessorAgentId: pred.id,
      successorAgentId: pred.id,
      handoffId: "h-self",
    });
    expect(selfRes).toMatchObject({ ok: false, errorCode: "HANDOFF_CYCLE" });

    const missingRes = await client.bindAgentHandoff({
      predecessorAgentId: pred.id,
      successorAgentId: "00000000-0000-4000-8000-000000000404",
      handoffId: "h-missing",
    });
    expect(missingRes).toMatchObject({ ok: false, errorCode: "AGENT_NOT_FOUND" });

    const blankRes = await client.bindAgentHandoff({
      predecessorAgentId: pred.id,
      successorAgentId: succ.id,
      handoffId: "   ",
    });
    expect(blankRes).toMatchObject({ ok: false, errorCode: "INVALID_HANDOFF" });

    // Hold succ busy so MIGRATE_ME stays queued on succ for the duplicate-while-queued check.
    await client.sendMessage(succ.id, "HOLD_SUCC_BUSY");
    await expect
      .poll(() => promptsByProviderSession.some((p) => p.text.includes("HOLD_SUCC_BUSY")), {
        timeout: 5_000,
      })
      .toBe(true);

    // Real bind migrates MIGRATE_ME atomically onto succ.
    const bindRes = await client.bindAgentHandoff({
      predecessorAgentId: pred.id,
      successorAgentId: succ.id,
      handoffId: "hoff-1",
      epoch: 9,
    });
    expect(bindRes).toMatchObject({
      ok: true,
      predecessorAgentId: pred.id,
      successorAgentId: succ.id,
      handoffId: "hoff-1",
      epoch: 9,
      idempotent: false,
      migratedCount: 1,
      migratedMessageIds: ["mid-migrate-1"],
    });
    expect(bindRes.error).toBeUndefined();
    expect(bindRes.errorCode).toBeUndefined();

    // Retry while MIGRATE_ME is still queued on busy succ: hopCount stays 1 (no double-counting).
    const queuedDupRetry = await client.sendMessage(pred.id, "MIGRATE_ME", {
      activeTurnBehavior: "queue",
      messageId: "mid-migrate-1",
    });
    expect(queuedDupRetry).toMatchObject({
      resolvedAgentId: succ.id,
      forwardedFromAgentId: pred.id,
      hopCount: 1,
    });

    // Idempotent retry & conflict refusal.
    const retryRes = await client.bindAgentHandoff({
      predecessorAgentId: pred.id,
      successorAgentId: succ.id,
      handoffId: "hoff-1",
      epoch: 9,
    });
    expect(retryRes).toMatchObject({ ok: true, idempotent: true, migratedCount: 0 });

    const conflictRes = await client.bindAgentHandoff({
      predecessorAgentId: pred.id,
      successorAgentId: other.id,
      handoffId: "hoff-2",
      epoch: 10,
    });
    expect(conflictRes).toMatchObject({
      ok: false,
      errorCode: "HANDOFF_CONFLICT",
      alreadyBoundTo: succ.id,
    });

    // Release succ so MIGRATE_ME drains exactly once.
    releaseSuccBusyTurn();
    await expect
      .poll(() => promptsByProviderSession.some((p) => p.text.includes("MIGRATE_ME")), {
        timeout: 10_000,
      })
      .toBe(true);

    // Retry with same messageId to pred does not duplicate on succ.
    const dupRetry = await client.sendMessage(pred.id, "MIGRATE_ME", {
      activeTurnBehavior: "queue",
      messageId: "mid-migrate-1",
    });
    expect(dupRetry).toMatchObject({
      resolvedAgentId: succ.id,
      forwardedFromAgentId: pred.id,
      hopCount: 1,
    });
    // Reverse retry addressed directly to succ after delivery on other (bound other -> succ) also deduplicates.
    await client.sendMessage(other.id, "REV_DEDUP", {
      activeTurnBehavior: "queue",
      messageId: "mid-rev-1",
    });
    await expect
      .poll(() => promptsByProviderSession.some((p) => p.text.includes("REV_DEDUP")), {
        timeout: 10_000,
      })
      .toBe(true);
    const otherBound = await client.bindAgentHandoff({
      predecessorAgentId: other.id,
      successorAgentId: succ.id,
      handoffId: "hoff-other-to-succ",
      epoch: 1,
    });
    expect(otherBound.ok).toBe(true);
    await client.sendMessage(succ.id, "REV_DEDUP", {
      activeTurnBehavior: "queue",
      messageId: "mid-rev-1",
    });
    await new Promise((r) => setTimeout(r, 150));
    expect(promptsByProviderSession.filter((p) => p.text.includes("MIGRATE_ME"))).toHaveLength(1);
    expect(promptsByProviderSession.filter((p) => p.text.includes("REV_DEDUP"))).toHaveLength(1);

    // Now pred can be archived cleanly without force!
    releaseBusyTurn();
    await client.waitForFinish(pred.id, 10_000);
    await client.archiveAgent(pred.id);

    // Late send to archived bound predecessor forwards to active successor with forwarding metadata.
    const forwarded = await client.sendMessage(pred.id, "AFTER_ARCHIVE", {
      activeTurnBehavior: "queue",
      messageId: "mid-after-1",
    });
    expect(forwarded).toMatchObject({
      resolvedAgentId: succ.id,
      forwardedFromAgentId: pred.id,
      hopCount: 1,
    });
    await expect
      .poll(() => promptsByProviderSession.some((p) => p.text.includes("AFTER_ARCHIVE")), {
        timeout: 10_000,
      })
      .toBe(true);
    expect(sessionCounter).toBeGreaterThanOrEqual(3);
  } finally {
    releaseBusyTurn();
    releaseSuccBusyTurn();
    await client?.close();
    await daemon?.close();
  }
}, 45_000);

test("scoped session is denied out-of-scope handoff binds and redirected sends", async () => {
  const cwd = await createTempDir("agent-handoff-scope-");
  const allowedDir = path.join(cwd, "allowed");
  const outsideDir = path.join(cwd, "outside");
  await Promise.all([mkdir(allowedDir), mkdir(outsideDir)]);

  let daemon: Awaited<ReturnType<typeof createTestPaseoDaemon>> | undefined;
  let admin: DaemonClient | undefined;
  let scoped: DaemonClient | undefined;
  let owner: ReturnType<typeof makeOwnerIpcClient> | undefined;
  try {
    daemon = await createTestPaseoDaemon({
      paseoHomeRoot: path.join(cwd, "home"),
      workDir: path.join(cwd, "static"),
      cleanup: false,
      pluginsEnabled: false,
      agentClients: { codex: createTestAgentClient("codex") },
    });
    owner = makeOwnerIpcClient(
      daemon.ownerEndpoint!,
      resolveDaemonVersion(import.meta.url),
      "owner-handoff",
    );
    await owner.connect();
    admin = new DaemonClient({
      url: `ws://127.0.0.1:${daemon.port}/ws`,
      clientId: "cid_handoff_admin",
    });
    await admin.connect();
    const beforeIds = new Set(
      (await owner.listConnectedClients({ includeInternal: true })).sessions.map(
        (s) => s.sessionId,
      ),
    );
    scoped = new DaemonClient({
      url: `ws://127.0.0.1:${daemon.port}/ws`,
      clientId: "cid_handoff_scoped",
    });
    await scoped.connect();

    const pred = await admin.createAgent({ config: { provider: "codex", cwd: allowedDir } });
    const mid = await admin.createAgent({ config: { provider: "codex", cwd: allowedDir } });
    const fresh = await admin.createAgent({ config: { provider: "codex", cwd: allowedDir } });
    const succ = await admin.createAgent({ config: { provider: "codex", cwd: outsideDir } });

    const { sessions } = await owner.listConnectedClients({ includeInternal: true });
    const scopedSession = sessions.find((s) => !beforeIds.has(s.sessionId));
    expect(scopedSession).toBeTruthy();
    await owner.setAccessSessionScope(scopedSession!.sessionId, { pathPrefixes: [allowedDir] });

    // Bind involving out-of-scope successor is denied with access_denied.
    await expect(
      scoped.bindAgentHandoff({
        predecessorAgentId: pred.id,
        successorAgentId: succ.id,
        handoffId: "hoff-scope-denied",
      }),
    ).rejects.toMatchObject({ code: "access_denied" });

    // Owner/admin binds mid -> succ cleanly; scoped bind pred -> mid must deny transitive target succ.
    expect(
      (
        await admin.bindAgentHandoff({
          predecessorAgentId: mid.id,
          successorAgentId: succ.id,
          handoffId: "hoff-mid-outside",
          epoch: 1,
        })
      ).ok,
    ).toBe(true);
    await expect(
      scoped.bindAgentHandoff({
        predecessorAgentId: pred.id,
        successorAgentId: mid.id,
        handoffId: "hoff-transitive-denied",
      }),
    ).rejects.toMatchObject({ code: "access_denied" });

    // Owner/admin binds pred -> succ cleanly; scoped conflict on pred -> fresh (unbound in-scope) must redact alreadyBoundTo.
    const bound = await admin.bindAgentHandoff({
      predecessorAgentId: pred.id,
      successorAgentId: succ.id,
      handoffId: "hoff-scope-admin",
      epoch: 1,
    });
    expect(bound.ok).toBe(true);
    const conflict = await scoped.bindAgentHandoff({
      predecessorAgentId: pred.id,
      successorAgentId: fresh.id,
      handoffId: "hoff-conflict-redact",
    });
    expect(conflict).toMatchObject({ ok: false, errorCode: "HANDOFF_CONFLICT" });
    expect(conflict.alreadyBoundTo).toBeUndefined();
    expect(conflict.error).not.toContain(succ.id);

    // Redirected send to in-scope pred whose bound successor is outside scope is denied with access_denied.
    let sendError: unknown;
    try {
      await scoped.sendMessage(pred.id, "FORBIDDEN_REDIRECT");
    } catch (err) {
      sendError = err;
    }
    expect(sendError).toBeInstanceOf(DaemonRpcError);
    expect(sendError).toMatchObject({ code: "access_denied" });
  } finally {
    await scoped?.close();
    await admin?.close();
    await owner?.close();
    await daemon?.close();
  }
}, 45_000);

test("scoped session is denied legacy provider switches and schedules redirected out of scope", async () => {
  const cwd = await createTempDir("agent-handoff-switch-schedule-");
  const allowedDir = path.join(cwd, "allowed");
  const outsideDir = path.join(cwd, "outside");
  await Promise.all([mkdir(allowedDir), mkdir(outsideDir)]);

  const receivedPrompts: Array<{ text: string; sessionId: string }> = [];
  let releaseSuccBusyTurn!: () => void;
  const succBusyTurnGate = new Promise<void>((resolve) => {
    releaseSuccBusyTurn = resolve;
  });

  let daemon: Awaited<ReturnType<typeof createTestPaseoDaemon>> | undefined;
  let admin: DaemonClient | undefined;
  let scoped: DaemonClient | undefined;
  let owner: ReturnType<typeof makeOwnerIpcClient> | undefined;
  try {
    daemon = await createTestPaseoDaemon({
      paseoHomeRoot: path.join(cwd, "home"),
      workDir: path.join(cwd, "static"),
      cleanup: false,
      pluginsEnabled: false,
      agentClients: {
        codex: createTestAgentClient("codex", {
          onStartTurn(prompt, ctx) {
            const text = typeof prompt === "string" ? prompt : JSON.stringify(prompt);
            receivedPrompts.push({ text, sessionId: ctx.sessionId });
          },
          async beforeTurnComplete(prompt) {
            const text = typeof prompt === "string" ? prompt : JSON.stringify(prompt);
            if (text.includes("HOLD_OUTSIDE_BUSY")) {
              await succBusyTurnGate;
            }
          },
        }),
      },
    });
    owner = makeOwnerIpcClient(
      daemon.ownerEndpoint!,
      resolveDaemonVersion(import.meta.url),
      "owner-handoff-switch-schedule",
    );
    await owner.connect();
    admin = new DaemonClient({
      url: `ws://127.0.0.1:${daemon.port}/ws`,
      clientId: "cid_handoff_sched_admin",
    });
    await admin.connect();
    const beforeIds = new Set(
      (await owner.listConnectedClients({ includeInternal: true })).sessions.map(
        (s) => s.sessionId,
      ),
    );
    scoped = new DaemonClient({
      url: `ws://127.0.0.1:${daemon.port}/ws`,
      clientId: "cid_handoff_sched_scoped",
    });
    await scoped.connect();

    const pred = await admin.createAgent({ config: { provider: "codex", cwd: allowedDir } });
    const succ = await admin.createAgent({ config: { provider: "codex", cwd: outsideDir } });

    const { sessions } = await owner.listConnectedClients({ includeInternal: true });
    const scopedSession = sessions.find((s) => !beforeIds.has(s.sessionId));
    expect(scopedSession).toBeTruthy();
    await owner.setAccessSessionScope(scopedSession!.sessionId, { pathPrefixes: [allowedDir] });

    // Create a schedule targeting pred while it is unbound and visible to the scoped session.
    const createdSchedule = await admin.scheduleCreate({
      prompt: "SCHED_HANDOFF_TEST",
      cadence: { type: "every", everyMs: 3_600_000 },
      target: { type: "agent", agentId: pred.id },
      runOnCreate: false,
    });
    const scheduleId = createdSchedule.schedule!.id;
    expect((await scoped.scheduleList()).schedules.map((s) => s.id)).toContain(scheduleId);

    // Put a queued item on succ so pending-queue fallback exists on the effective target too.
    await admin.sendMessage(succ.id, "HOLD_OUTSIDE_BUSY");
    await expect
      .poll(() => receivedPrompts.some((p) => p.text.includes("HOLD_OUTSIDE_BUSY")), {
        timeout: 5_000,
      })
      .toBe(true);
    await admin.sendMessage(succ.id, "OUTSIDE_QUEUED", {
      activeTurnBehavior: "queue",
      messageId: "mid-outside-queued",
    });

    // Bind pred -> succ (outside allowedDir).
    expect(
      (
        await admin.bindAgentHandoff({
          predecessorAgentId: pred.id,
          successorAgentId: succ.id,
          handoffId: "hoff-sched-switch-out",
          epoch: 1,
        })
      ).ok,
    ).toBe(true);

    const expectDeniedWithoutTargetLeak = async (promise: Promise<unknown>): Promise<void> => {
      let err: unknown;
      try {
        await promise;
      } catch (caught) {
        err = caught;
      }
      expect(err).toBeInstanceOf(DaemonRpcError);
      expect(err).toMatchObject({ code: "access_denied" });
      expect((err as Error).message).not.toContain(succ.id);
    };

    // Finding 1: legacy provider switch (queued and direct/fallback) denies without leaking succ.id.
    await expectDeniedWithoutTargetLeak(
      scoped.switchAgentProviderAndSendLegacy(pred.id, {
        provider: "codex",
        text: "SWITCH_QUEUE_FORBIDDEN",
        activeTurnBehavior: "queue",
      }),
    );
    await expectDeniedWithoutTargetLeak(
      scoped.switchAgentProviderAndSendLegacy(pred.id, {
        provider: "codex",
        text: "SWITCH_DIRECT_FORBIDDEN",
      }),
    );

    // Finding 2: schedule list omits redirected schedule and inspect/logs/run-once deny without leaking succ.id.
    expect((await scoped.scheduleList()).schedules.map((s) => s.id)).not.toContain(scheduleId);
    await expectDeniedWithoutTargetLeak(scoped.scheduleInspect({ id: scheduleId }));
    await expectDeniedWithoutTargetLeak(scoped.scheduleLogs({ id: scheduleId }));
    await expectDeniedWithoutTargetLeak(scoped.scheduleRunOnce({ id: scheduleId }));

    releaseSuccBusyTurn();
    await expect
      .poll(() => receivedPrompts.some((p) => p.text.includes("OUTSIDE_QUEUED")), {
        timeout: 10_000,
      })
      .toBe(true);
    await expectDeniedWithoutTargetLeak(
      scoped.switchAgentProviderAndSendLegacy(pred.id, {
        provider: "codex",
        text: "SWITCH_IDLE_DIRECT_FORBIDDEN",
      }),
    );
    await new Promise((r) => setTimeout(r, 150));
    expect(receivedPrompts.some((p) => p.text.includes("SWITCH_QUEUE_FORBIDDEN"))).toBe(false);
    expect(receivedPrompts.some((p) => p.text.includes("SWITCH_DIRECT_FORBIDDEN"))).toBe(false);
    expect(receivedPrompts.some((p) => p.text.includes("SWITCH_IDLE_DIRECT_FORBIDDEN"))).toBe(
      false,
    );
    expect(receivedPrompts.some((p) => p.text.includes("SCHED_HANDOFF_TEST"))).toBe(false);

    // Admin can still run the bound schedule once and it delivers to succ.
    await admin.scheduleRunOnce({ id: scheduleId });
    await expect
      .poll(() => receivedPrompts.some((p) => p.text.includes("SCHED_HANDOFF_TEST")), {
        timeout: 10_000,
      })
      .toBe(true);
  } finally {
    releaseSuccBusyTurn();
    await scoped?.close();
    await admin?.close();
    await owner?.close();
    await daemon?.close();
  }
}, 45_000);

test("WS direct send propagates forwarding metadata when handoff binds after ingress resolution", async () => {
  const cwd = await createTempDir("agent-handoff-ws-direct-race-");
  const receivedPrompts: string[] = [];
  const base = createTestAgentClient("codex", {
    onStartTurn(prompt) {
      receivedPrompts.push(typeof prompt === "string" ? prompt : JSON.stringify(prompt));
    },
  });

  let daemon: Awaited<ReturnType<typeof createTestPaseoDaemon>> | undefined;
  let client: DaemonClient | undefined;
  try {
    daemon = await createTestPaseoDaemon({
      paseoHomeRoot: path.join(cwd, "home"),
      workDir: path.join(cwd, "static"),
      cleanup: false,
      pluginsEnabled: false,
      agentClients: { codex: base },
    });
    client = new DaemonClient({ url: `ws://127.0.0.1:${daemon.port}/ws` });
    await client.connect();

    const predDirect = await client.createAgent({ config: { provider: "codex", cwd } });
    const succDirect = await client.createAgent({ config: { provider: "codex", cwd } });

    const agentManager = daemon.daemon.agentManager;
    const streamSpy = vi.spyOn(agentManager, "streamAgent");
    const origSetTitle = agentManager.setTitle.bind(agentManager);
    let raceTriggered = false;
    agentManager.setTitle = async (id, title, options) => {
      if (!raceTriggered && id === predDirect.id) {
        raceTriggered = true;
        const bound = await client!.bindAgentHandoff({
          predecessorAgentId: predDirect.id,
          successorAgentId: succDirect.id,
          handoffId: "hoff-ws-direct-race",
          epoch: 1,
        });
        expect(bound.ok).toBe(true);
      }
      return origSetTitle(id, title, options);
    };

    const directRes = await client.sendMessage(predDirect.id, "WS_DIRECT_RACE");
    expect(raceTriggered).toBe(true);
    expect(directRes).toMatchObject({
      resolvedAgentId: succDirect.id,
      forwardedFromAgentId: predDirect.id,
      hopCount: 1,
    });
    await expect
      .poll(() => receivedPrompts.some((text) => text.includes("WS_DIRECT_RACE")), {
        timeout: 10_000,
      })
      .toBe(true);
    expect(receivedPrompts.filter((text) => text.includes("WS_DIRECT_RACE"))).toHaveLength(1);
    expect(streamSpy.mock.calls.map((call) => call[0])).toEqual([succDirect.id]);
  } finally {
    await client?.close();
    await daemon?.close();
  }
}, 45_000);

test("schedule scope requires both stored and terminal targets and filters historical runs across all responses", async () => {
  const cwd = await createTempDir("agent-handoff-sched-history-");
  const allowedDir = path.join(cwd, "allowed");
  const outsideDir = path.join(cwd, "outside");
  await Promise.all([mkdir(allowedDir), mkdir(outsideDir)]);

  let releaseOutBBusy!: () => void;
  const outBBusyGate = new Promise<void>((r) => {
    releaseOutBBusy = r;
  });
  let outBBusyStarted!: () => void;
  const outBStarted = new Promise<void>((r) => {
    outBBusyStarted = r;
  });

  let daemon: Awaited<ReturnType<typeof createTestPaseoDaemon>> | undefined;
  let admin: DaemonClient | undefined;
  let scoped: DaemonClient | undefined;
  let owner: ReturnType<typeof makeOwnerIpcClient> | undefined;
  try {
    daemon = await createTestPaseoDaemon({
      paseoHomeRoot: path.join(cwd, "home"),
      workDir: path.join(cwd, "static"),
      cleanup: false,
      pluginsEnabled: false,
      agentClients: {
        codex: createTestAgentClient("codex", {
          async beforeTurnComplete(prompt) {
            const text = typeof prompt === "string" ? prompt : JSON.stringify(prompt);
            if (text.includes("HOLD_OUTB")) {
              outBBusyStarted();
              await outBBusyGate;
            }
          },
        }),
      },
    });
    owner = makeOwnerIpcClient(
      daemon.ownerEndpoint!,
      resolveDaemonVersion(import.meta.url),
      "owner-handoff-sched-history",
    );
    await owner.connect();
    admin = new DaemonClient({
      url: `ws://127.0.0.1:${daemon.port}/ws`,
      clientId: "cid_sched_hist_admin",
    });
    await admin.connect();
    const beforeIds = new Set(
      (await owner.listConnectedClients({ includeInternal: true })).sessions.map(
        (s) => s.sessionId,
      ),
    );
    scoped = new DaemonClient({
      url: `ws://127.0.0.1:${daemon.port}/ws`,
      clientId: "cid_sched_hist_scoped",
    });
    await scoped.connect();

    const outPred = await admin.createAgent({ config: { provider: "codex", cwd: outsideDir } });
    const inSucc = await admin.createAgent({ config: { provider: "codex", cwd: allowedDir } });
    const inA = await admin.createAgent({ config: { provider: "codex", cwd: allowedDir } });
    const outB = await admin.createAgent({ config: { provider: "codex", cwd: outsideDir } });
    const inC = await admin.createAgent({ config: { provider: "codex", cwd: allowedDir } });

    const { sessions } = await owner.listConnectedClients({ includeInternal: true });
    const scopedSession = sessions.find((s) => !beforeIds.has(s.sessionId));
    expect(scopedSession).toBeTruthy();
    await owner.setAccessSessionScope(scopedSession!.sessionId, { pathPrefixes: [allowedDir] });

    // Reverse-direction handoff: schedule stored on outPred cannot be accessed via inSucc.
    const reverseSched = await admin.scheduleCreate({
      prompt: "REVERSE_SCOPE",
      cadence: { type: "every", everyMs: 3_600_000 },
      target: { type: "agent", agentId: outPred.id },
      runOnCreate: false,
    });
    const reverseId = reverseSched.schedule!.id;
    expect(
      (
        await admin.bindAgentHandoff({
          predecessorAgentId: outPred.id,
          successorAgentId: inSucc.id,
          handoffId: "h-reverse-scope",
          epoch: 1,
        })
      ).ok,
    ).toBe(true);
    expect((await scoped.scheduleList()).schedules.map((s) => s.id)).not.toContain(reverseId);
    await expect(scoped.scheduleInspect({ id: reverseId })).rejects.toMatchObject({
      code: "access_denied",
    });
    await expect(scoped.scheduleLogs({ id: reverseId })).rejects.toMatchObject({
      code: "access_denied",
    });
    await expect(
      scoped.scheduleUpdate({ id: reverseId, prompt: "TAMPERED" }),
    ).rejects.toMatchObject({ code: "access_denied" });
    await expect(scoped.scheduleRunOnce({ id: reverseId })).rejects.toMatchObject({
      code: "access_denied",
    });

    // 3-hop history filtering: inA -> outB (succeeded + failed runs) -> inC.
    const histSched = await admin.scheduleCreate({
      prompt: "HIST_SCOPE",
      cadence: { type: "every", everyMs: 3_600_000 },
      target: { type: "agent", agentId: inA.id },
      runOnCreate: false,
    });
    const histId = histSched.schedule!.id;
    expect(
      (
        await admin.bindAgentHandoff({
          predecessorAgentId: inA.id,
          successorAgentId: outB.id,
          handoffId: "h-hist-ab",
          epoch: 1,
        })
      ).ok,
    ).toBe(true);
    await admin.scheduleRunOnce({ id: histId });
    await admin.sendMessage(outB.id, "HOLD_OUTB");
    await outBStarted;
    await admin.scheduleRunOnce({ id: histId });
    releaseOutBBusy();
    await admin.waitForFinish(outB.id, 10_000);
    const adminRunsBefore = (await admin.scheduleLogs({ id: histId })).runs;
    expect(adminRunsBefore.some((r) => r.agentId === outB.id && r.status === "succeeded")).toBe(
      true,
    );
    expect(adminRunsBefore.some((r) => r.agentId === outB.id && r.status === "failed")).toBe(true);

    expect(
      (
        await admin.bindAgentHandoff({
          predecessorAgentId: outB.id,
          successorAgentId: inC.id,
          handoffId: "h-hist-bc",
          epoch: 1,
        })
      ).ok,
    ).toBe(true);

    // Now both stored inA and terminal inC are in scope; outB succeeded and failed runs must stay hidden.
    const inspected = await scoped.scheduleInspect({ id: histId });
    expect(inspected.schedule?.runs.some((r) => r.agentId === outB.id)).toBe(false);
    const logs = await scoped.scheduleLogs({ id: histId });
    expect(logs.runs.some((r) => r.agentId === outB.id)).toBe(false);
    const updated = await scoped.scheduleUpdate({ id: histId, prompt: "HIST_SCOPE_UPDATED" });
    expect(updated.schedule?.runs.some((r) => r.agentId === outB.id)).toBe(false);
    const ranOnce = await scoped.scheduleRunOnce({ id: histId });
    expect(ranOnce.schedule?.runs.some((r) => r.agentId === outB.id)).toBe(false);
    expect(
      ranOnce.schedule?.runs.some((r) => r.agentId === inC.id && r.status === "succeeded"),
    ).toBe(true);
    const adminLogsAfter = (await admin.scheduleLogs({ id: histId })).runs;
    expect(adminLogsAfter.some((r) => r.agentId === outB.id && r.status === "succeeded")).toBe(
      true,
    );
    expect(adminLogsAfter.some((r) => r.agentId === outB.id && r.status === "failed")).toBe(true);
  } finally {
    releaseOutBBusy();
    await scoped?.close();
    await admin?.close();
    await owner?.close();
    await daemon?.close();
  }
}, 45_000);

test("bindAgentHandoff rejects binding through an active intermediate to an archived terminal", async () => {
  const cwd = await createTempDir("agent-handoff-archived-terminal-");
  let daemon: Awaited<ReturnType<typeof createTestPaseoDaemon>> | undefined;
  let client: DaemonClient | undefined;
  try {
    daemon = await createTestPaseoDaemon({
      paseoHomeRoot: path.join(cwd, "home"),
      workDir: path.join(cwd, "static"),
      cleanup: false,
      pluginsEnabled: false,
      agentClients: { codex: createTestAgentClient("codex") },
    });
    client = new DaemonClient({ url: `ws://127.0.0.1:${daemon.port}/ws` });
    await client.connect();

    const pred = await client.createAgent({ config: { provider: "codex", cwd } });
    const mid = await client.createAgent({ config: { provider: "codex", cwd } });
    const term = await client.createAgent({ config: { provider: "codex", cwd } });

    const boundMid = await client.bindAgentHandoff({
      predecessorAgentId: mid.id,
      successorAgentId: term.id,
      handoffId: "h-e2e-mid-term",
      epoch: 1,
    });
    expect(boundMid.ok).toBe(true);

    await client.archiveAgent(term.id);

    const refused = await client.bindAgentHandoff({
      predecessorAgentId: pred.id,
      successorAgentId: mid.id,
      handoffId: "h-e2e-pred-mid-archived-term",
      epoch: 1,
    });
    expect(refused).toMatchObject({ ok: false, errorCode: "INVALID_HANDOFF" });
  } finally {
    await client?.close();
    await daemon?.close();
  }
}, 45_000);

test("unarchiving a closed terminal wakes deferred bound predecessor migration without bind retry", async () => {
  const cwd = await createTempDir("agent-handoff-unarchive-wake-");
  const receivedPrompts: Array<{ text: string; sessionId: string }> = [];
  let releasePredBusy!: () => void;
  const predBusyGate = new Promise<void>((resolve) => {
    releasePredBusy = resolve;
  });
  let predBusyStarted!: () => void;
  const busyStarted = new Promise<void>((resolve) => {
    predBusyStarted = resolve;
  });
  let releaseDeferGate!: () => void;
  const deferGate = new Promise<void>((resolve) => {
    releaseDeferGate = resolve;
  });
  let deferEntered!: () => void;
  const enteredDefer = new Promise<void>((resolve) => {
    deferEntered = resolve;
  });

  let daemon: Awaited<ReturnType<typeof createTestPaseoDaemon>> | undefined;
  let client: DaemonClient | undefined;
  try {
    daemon = await createTestPaseoDaemon({
      paseoHomeRoot: path.join(cwd, "home"),
      workDir: path.join(cwd, "static"),
      cleanup: false,
      pluginsEnabled: false,
      agentClients: {
        codex: createTestAgentClient("codex", {
          onStartTurn(prompt, ctx) {
            const text = typeof prompt === "string" ? prompt : JSON.stringify(prompt);
            receivedPrompts.push({ text, sessionId: ctx.sessionId });
          },
          async beforeTurnComplete(prompt) {
            const text = typeof prompt === "string" ? prompt : JSON.stringify(prompt);
            if (text.includes("HOLD_PRED_BUSY")) {
              predBusyStarted();
              await predBusyGate;
            }
          },
        }),
      },
    });
    client = new DaemonClient({ url: `ws://127.0.0.1:${daemon.port}/ws` });
    await client.connect();

    const pred = await client.createAgent({ config: { provider: "codex", cwd } });
    const term = await client.createAgent({ config: { provider: "codex", cwd } });
    const agentManager = daemon.daemon.agentManager;
    const origStream = agentManager.streamAgent.bind(agentManager);
    let interceptedOnce = false;
    const streamSpy = vi
      .spyOn(agentManager, "streamAgent")
      .mockImplementation((agentId, prompt, options, promptStart) => {
        const text = typeof prompt === "string" ? prompt : JSON.stringify(prompt);
        if (!interceptedOnce && agentId === pred.id && text.includes("DEFER_UNARCHIVE")) {
          interceptedOnce = true;
          const failOnce: ReturnType<typeof origStream> = {
            [Symbol.asyncIterator]() {
              return failOnce;
            },
            async next() {
              deferEntered();
              await deferGate;
              throw new Error("transient pred fail");
            },
            async return(value) {
              return { done: true, value };
            },
            async throw(err) {
              throw err;
            },
            async [Symbol.asyncDispose]() {},
          };
          return failOnce;
        }
        return origStream(agentId, prompt, options, promptStart);
      });

    await client.sendMessage(pred.id, "HOLD_PRED_BUSY");
    await busyStarted;
    await client.sendMessage(pred.id, "DEFER_UNARCHIVE", { activeTurnBehavior: "queue" });
    releasePredBusy();
    await enteredDefer;

    const bound = await client.bindAgentHandoff({
      predecessorAgentId: pred.id,
      successorAgentId: term.id,
      handoffId: "h-e2e-unarchive-wake",
      epoch: 1,
    });
    expect(bound.ok).toBe(true);

    await client.archiveAgent(term.id);
    expect(agentManager.getAgent(term.id)).toBeNull();

    releaseDeferGate();
    await new Promise((r) => setTimeout(r, 50));
    expect(receivedPrompts.filter((p) => p.text.includes("DEFER_UNARCHIVE"))).toHaveLength(0);
    expect(
      streamSpy.mock.calls.filter(
        (c) => c[0] === pred.id && JSON.stringify(c[1]).includes("DEFER_UNARCHIVE"),
      ),
    ).toHaveLength(1);
    expect(streamSpy.mock.calls.filter((c) => c[0] === term.id)).toHaveLength(0);

    await client.unarchiveAgent(term.id);
    await expect
      .poll(() => receivedPrompts.some((p) => p.text.includes("DEFER_UNARCHIVE")), {
        timeout: 10_000,
      })
      .toBe(true);
    expect(receivedPrompts.filter((p) => p.text.includes("DEFER_UNARCHIVE"))).toHaveLength(1);
    expect(
      streamSpy.mock.calls.filter(
        (c) => c[0] === pred.id && JSON.stringify(c[1]).includes("DEFER_UNARCHIVE"),
      ),
    ).toHaveLength(1);
    expect(streamSpy.mock.calls.filter((c) => c[0] === term.id)).toHaveLength(1);
  } finally {
    releasePredBusy();
    releaseDeferGate();
    await client?.close();
    await daemon?.close();
  }
}, 45_000);
