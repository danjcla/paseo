import { describe, expect, it } from "vitest";
import type { AgentTimelineSearchPayload } from "@getpaseo/client/internal/daemon-client";
import { CrossTabFindModel, findHighlightSegments } from "./model";
import type { CrossTabSearchTarget } from "./targets";

function target(id: string, title = id): CrossTabSearchTarget {
  return {
    key: `srv:${id}`,
    serverId: "srv",
    serverLabel: "Mac",
    workspaceId: "ws",
    workspaceKey: "srv:ws",
    workspaceName: "Main",
    tabId: `tab-${id}`,
    agentId: id,
    agentTitle: title,
    isCurrentWorkspace: true,
    isCurrentTab: id === "a1",
  };
}

function payload(
  agentId: string,
  locations: AgentTimelineSearchPayload["locations"],
  nextCursor: number | null = null,
): AgentTimelineSearchPayload {
  return {
    requestId: `req-${agentId}`,
    agentId,
    epoch: "epoch-1",
    locations,
    nextCursor,
    error: null,
  };
}

describe("findHighlightSegments", () => {
  it("highlights multi-word whitespace-normalized case-insensitive matches safely", () => {
    expect(findHighlightSegments("See Hello   World here and hello world.", "hello world")).toEqual(
      [
        { text: "See ", match: false },
        { text: "Hello   World", match: true },
        { text: " here and ", match: false },
        { text: "hello world", match: true },
        { text: ".", match: false },
      ],
    );
  });

  it("returns original text when query is blank", () => {
    expect(findHighlightSegments("plain text", "   ")).toEqual([
      { text: "plain text", match: false },
    ]);
  });
});

describe("CrossTabFindModel", () => {
  it("streams results in target order, respects concurrency cap, and supports fallback snippets", async () => {
    let inFlight = 0;
    let peak = 0;
    const targets = [target("a1"), target("a2"), target("a3"), target("a4")];
    const model = new CrossTabFindModel({
      debounceMs: 0,
      concurrency: 2,
      resolveTargets: () => ({ targets, disconnectedTabCount: 1 }),
      async searchTab(t) {
        inFlight += 1;
        peak = Math.max(peak, inFlight);
        await new Promise((resolve) => setTimeout(resolve, 10));
        inFlight -= 1;
        if (t.agentId === "a2") throw new Error("boom");
        if (t.agentId === "a3") return payload(t.agentId, []);
        if (t.agentId === "a4") {
          return payload(t.agentId, [{ seq: 8, role: "user", count: 2 }]);
        }
        return payload(t.agentId, [
          { seq: 3, role: "assistant", count: 1, snippet: "found needle here" },
        ]);
      },
      fallbackSnippet: (t, seq) => (t.agentId === "a4" && seq === 8 ? "local fallback" : null),
    });

    model.start("workspace", "needle", true);
    await expect.poll(() => model.getSnapshot().phase).toBe("ready");

    expect(peak).toBeLessThanOrEqual(2);
    const snap = model.getSnapshot();
    expect(snap.totalTabs).toBe(4);
    expect(snap.completedTabs).toBe(4);
    expect(snap.disconnectedTabCount).toBe(1);
    expect(snap.failedTabs).toBe(1);
    expect(snap.totalMatchCount).toBe(3);
    expect(snap.groups.map((g) => g.target.agentId)).toEqual(["a1", "a4"]);
    expect(snap.groups[0]?.matches[0]?.snippet).toBe("found needle here");
    expect(snap.groups[1]?.matches[0]?.snippet).toBe("local fallback");

    model.moveSelection(1);
    expect(model.getSelectedMatch()?.target.agentId).toBe("a4");
    model.moveSelection(1);
    expect(model.getSelectedMatch()?.target.agentId).toBe("a1");
    model.moveSelection(-1);
    expect(model.getSelectedMatch()?.target.agentId).toBe("a4");
  });

  it("caps locations per tab and marks truncated", async () => {
    const model = new CrossTabFindModel({
      debounceMs: 0,
      maxLocationsPerTab: 2,
      resolveTargets: () => ({ targets: [target("a1")], disconnectedTabCount: 0 }),
      async searchTab(_t, _q, cursor) {
        if (cursor === undefined) {
          return payload(
            "a1",
            [
              { seq: 1, role: "user", count: 1, snippet: "one" },
              { seq: 2, role: "assistant", count: 1, snippet: "two" },
            ],
            2,
          );
        }
        return payload("a1", [{ seq: 3, role: "user", count: 1, snippet: "three" }], null);
      },
    });

    model.start("workspace", "one", true);
    await expect.poll(() => model.getSnapshot().phase).toBe("ready");
    expect(model.getSnapshot().hasTruncatedTabs).toBe(true);
    expect(model.getSnapshot().groups[0]?.matches).toHaveLength(2);
    expect(model.getSnapshot().groups[0]?.truncated).toBe(true);
  });

  it("ignores stale replies after a newer query supersedes them", async () => {
    const resolvers: Array<(v: AgentTimelineSearchPayload) => void> = [];
    const model = new CrossTabFindModel({
      debounceMs: 0,
      resolveTargets: () => ({ targets: [target("a1")], disconnectedTabCount: 0 }),
      searchTab() {
        return new Promise((resolve) => {
          resolvers.push(resolve);
        });
      },
    });

    model.start("workspace", "old", true);
    model.start("workspace", "new", true);
    expect(resolvers).toHaveLength(2);

    resolvers[0]!(payload("a1", [{ seq: 1, role: "user", count: 1, snippet: "stale" }]));
    await Promise.resolve();
    expect(model.getSnapshot().groups).toEqual([]);
    expect(model.getSnapshot().phase).toBe("searching");

    resolvers[1]!(payload("a1", [{ seq: 2, role: "assistant", count: 1, snippet: "fresh" }]));
    await expect.poll(() => model.getSnapshot().phase).toBe("ready");
    expect(model.getSnapshot().groups[0]?.matches[0]?.snippet).toBe("fresh");
  });
});
