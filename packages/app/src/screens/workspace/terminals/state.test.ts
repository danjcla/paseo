import { describe, expect, it } from "vitest";
import {
  collectScriptTerminalIds,
  collectStandaloneTerminalIds,
  createInitialTerminalFocusRefetchGate,
  isWorkspaceTerminalsHydrated,
  removeTerminalFromPayload,
  resolveTerminalFocusRefetchTransition,
  upsertCreatedTerminalPayload,
  type ListTerminalsPayload,
} from "@/screens/workspace/terminals/state";
import type { CreateTerminalResponse } from "@getpaseo/protocol/messages";

function listedTerminal(id: string): ListTerminalsPayload["terminals"][number] {
  return { id, name: id, title: id };
}

function createdTerminal(id: string): NonNullable<CreateTerminalResponse["payload"]["terminal"]> {
  return { id, name: id, cwd: "/repo", title: id };
}

describe("workspace terminal state", () => {
  it("leaves script terminals out of the standalone terminals", () => {
    const scriptTerminalIds = collectScriptTerminalIds([
      { terminalId: "script-live" },
      { terminalId: null },
    ]);

    expect(scriptTerminalIds).toEqual(new Set(["script-live"]));
    expect(
      collectStandaloneTerminalIds({
        terminals: [listedTerminal("terminal-1"), listedTerminal("script-live")],
        scriptTerminalIds,
      }),
    ).toEqual(["terminal-1"]);
  });

  it("updates terminal cache entries for created and closed terminals", () => {
    const current: ListTerminalsPayload = {
      cwd: "/repo",
      requestId: "existing",
      terminals: [listedTerminal("terminal-1")],
    };

    expect(
      upsertCreatedTerminalPayload({
        current,
        terminal: createdTerminal("terminal-2"),
        workspaceDirectory: "/repo",
      }),
    ).toEqual({
      cwd: "/repo",
      requestId: "existing",
      terminals: [
        listedTerminal("terminal-1"),
        { id: "terminal-2", name: "terminal-2", title: "terminal-2" },
      ],
    });
    expect(removeTerminalFromPayload("terminal-1")(current)).toEqual({
      cwd: "/repo",
      requestId: "existing",
      terminals: [],
    });
  });

  it("holds terminalsHydrated false on mount, refocus, and queryKey switches with stale cache (#9378)", () => {
    const keyA = "srv_1\u0000/repo/a\u0000wks_a";
    const keyB = "srv_1\u0000/repo/b\u0000wks_b";

    // Cold mount without cached data does not gate hydration
    const coldGate = createInitialTerminalFocusRefetchGate({
      canCreateNow: true,
      queryKeySignature: keyA,
      queryIsSuccess: false,
    });
    expect(coldGate.pendingToken).toBeNull();

    // Evicted workspace remounting with stale cached data gates hydration immediately
    const remountGate = createInitialTerminalFocusRefetchGate({
      canCreateNow: true,
      queryKeySignature: keyA,
      queryIsSuccess: true,
    });
    expect(remountGate.pendingToken).toBe(1);
    expect(
      isWorkspaceTerminalsHydrated({
        queryIsSuccess: true,
        pendingFocusRefetchToken: remountGate.pendingToken,
      }),
    ).toBe(false);

    // Retained workspace transitions unfocused -> focused with cached data
    const unfocusedGate = resolveTerminalFocusRefetchTransition({
      gate: remountGate,
      canCreateNow: false,
      queryKeySignature: keyA,
      queryIsSuccess: true,
    });
    expect(unfocusedGate.pendingToken).toBeNull();

    const refocusedGate = resolveTerminalFocusRefetchTransition({
      gate: unfocusedGate,
      canCreateNow: true,
      queryKeySignature: keyA,
      queryIsSuccess: true,
    });
    expect(refocusedGate.pendingToken).toBe(2);
    expect(
      isWorkspaceTerminalsHydrated({
        queryIsSuccess: true,
        pendingFocusRefetchToken: refocusedGate.pendingToken,
      }),
    ).toBe(false);

    // Steady-state focused re-renders return the identical gate object
    expect(
      resolveTerminalFocusRefetchTransition({
        gate: refocusedGate,
        canCreateNow: true,
        queryKeySignature: keyA,
        queryIsSuccess: true,
      }),
    ).toBe(refocusedGate);

    // Switching queryKey while focused with cached data also allocates a fresh token
    const switchedKeyGate = resolveTerminalFocusRefetchTransition({
      gate: { ...refocusedGate, pendingToken: null },
      canCreateNow: true,
      queryKeySignature: keyB,
      queryIsSuccess: true,
    });
    expect(switchedKeyGate.pendingToken).toBe(3);

    // Once refetch settles (token cleared), hydration becomes true
    expect(
      isWorkspaceTerminalsHydrated({
        queryIsSuccess: true,
        pendingFocusRefetchToken: null,
      }),
    ).toBe(true);
  });
});
