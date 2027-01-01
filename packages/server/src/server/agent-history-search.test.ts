import { describe, expect, it } from "vitest";
import {
  type AgentHistorySearchCandidate,
  prepareAgentHistoryQuery,
} from "./agent-history-search.js";

function matchesAgentHistoryQuery(query: string, entry: AgentHistorySearchCandidate): boolean {
  return prepareAgentHistoryQuery(query)(entry);
}

function candidate(input: {
  id?: string;
  title?: string | null;
  workspaceName?: string | null;
  branch?: string | null;
  projectName?: string;
  updatedAt?: string;
}): AgentHistorySearchCandidate & { agent: { id: string; updatedAt: string } } {
  const branch = input.branch ?? null;
  return {
    agent: {
      id: input.id ?? input.title ?? "agent",
      title: input.title ?? null,
      updatedAt: input.updatedAt ?? "2026-08-07T00:00:00.000Z",
    },
    project: {
      projectKey: "key",
      projectName: input.projectName ?? "getpaseo/paseo",
      workspaceName: input.workspaceName ?? null,
      checkout: {
        cwd: "/tmp/repo",
        isGit: branch !== null,
        currentBranch: branch,
        remoteUrl: null,
        worktreeRoot: "/tmp/repo",
        isPaseoOwnedWorktree: false,
        mainRepoRoot: null,
      },
    },
    // The module only reads the four names; the rest of the payload is the
    // session's business.
  } as unknown as AgentHistorySearchCandidate & { agent: { id: string; updatedAt: string } };
}

describe("matchesAgentHistoryQuery", () => {
  it("rejects scattered letters across words while keeping within-word subsequences", () => {
    expect(
      matchesAgentHistoryQuery(
        "terminal",
        candidate({
          title: "Let me diagnose this problem in a diagnose this problem and",
        }),
      ),
    ).toBe(false);
    expect(matchesAgentHistoryQuery("trmnl", candidate({ title: "Fix terminal resizing" }))).toBe(
      true,
    );
  });

  it("matches the workspace name", () => {
    expect(
      matchesAgentHistoryQuery("stripe", candidate({ workspaceName: "Add Stripe billing" })),
    ).toBe(true);
  });

  it("matches the agent title", () => {
    expect(
      matchesAgentHistoryQuery("entitlements", candidate({ title: "Reshape entitlements" })),
    ).toBe(true);
  });

  it("matches the branch name", () => {
    expect(matchesAgentHistoryQuery("billing", candidate({ branch: "add-stripe-billing" }))).toBe(
      true,
    );
  });

  it("matches the project name", () => {
    expect(matchesAgentHistoryQuery("paseo", candidate({ projectName: "getpaseo/paseo" }))).toBe(
      true,
    );
  });

  it("requires every token to match somewhere", () => {
    const entry = candidate({ workspaceName: "Add Stripe billing", branch: "main" });
    expect(matchesAgentHistoryQuery("stripe main", entry)).toBe(true);
    expect(matchesAgentHistoryQuery("stripe rosetta", entry)).toBe(false);
  });

  it("checks each conversation title in the same placement", () => {
    const first = candidate({ workspaceName: "Stripe billing", title: "Retry invoice" });
    const matches = prepareAgentHistoryQuery("stripe invoice");
    expect(matches(first)).toBe(true);
    expect(matches({ project: first.project, agent: { title: "Fix checkout" } })).toBe(false);
    expect(matches({ project: first.project, agent: { title: "New invoice" } })).toBe(true);
    expect(matches(candidate({ workspaceName: "Billing", title: "New invoice" }))).toBe(false);
  });

  it("matches repeated titles against their own placement", () => {
    const billing = candidate({ workspaceName: "Stripe billing", title: "Retry invoice" });
    const other = candidate({ workspaceName: "Release builds", title: "Retry invoice" });
    const matches = prepareAgentHistoryQuery("stripe invoice");

    expect([billing, billing, other, other, billing].map(matches)).toEqual([
      true,
      true,
      false,
      false,
      true,
    ]);
  });

  it("tolerates a typo", () => {
    expect(
      matchesAgentHistoryQuery("bulling", candidate({ workspaceName: "Add Stripe billing" })),
    ).toBe(true);
  });

  it("tolerates a transposed branch name", () => {
    expect(matchesAgentHistoryQuery("mian", candidate({ branch: "main" }))).toBe(true);
    expect(matchesAgentHistoryQuery("rain", candidate({ branch: "main" }))).toBe(false);
  });

  it("keeps candidates for a blank query", () => {
    expect(matchesAgentHistoryQuery("   ", candidate({ title: "anything" }))).toBe(true);
  });

  it("matches archived agents strictly by agent ID prefix, substring, or full UUID in both scopes", () => {
    const entry = candidate({
      id: "54b15a51-1111-4222-8333-444455556666",
      title: "Unrelated title",
      workspaceName: "Unrelated workspace",
      projectName: "acme/widgets",
    });
    for (const scope of [{ oneWorkspace: false }, { oneWorkspace: true }]) {
      expect(matchesAgentHistoryQuery("54b1", entry, scope)).toBe(true);
      expect(matchesAgentHistoryQuery("54b15a51", entry, scope)).toBe(true);
      expect(matchesAgentHistoryQuery("4222-8333", entry, scope)).toBe(true);
      expect(matchesAgentHistoryQuery("54b15a51-1111-4222-8333-444455556666", entry, scope)).toBe(
        true,
      );
      // Short prefix, short mid-UUID fragment, scattered subsequence, and fuzzy near-misses must not match.
      expect(matchesAgentHistoryQuery("54b", entry, scope)).toBe(false);
      expect(matchesAgentHistoryQuery("5a51", entry, scope)).toBe(false);
      expect(matchesAgentHistoryQuery("541236", entry, scope)).toBe(false);
      expect(matchesAgentHistoryQuery("42", entry, scope)).toBe(false);
      expect(matchesAgentHistoryQuery("54b1x", entry, scope)).toBe(false);
      expect(matchesAgentHistoryQuery("54b15a99", entry, scope)).toBe(false);
      expect(matchesAgentHistoryQuery("9999aaaa", entry, scope)).toBe(false);
    }
  });

  describe("a workspace without a project", () => {
    function projectless(input: {
      title?: string | null;
      displayName?: string;
      branch?: string | null;
    }) {
      return {
        agent: { id: "agent", title: null, updatedAt: "2026-08-07T00:00:00.000Z" },
        project: null,
        workspace: {
          title: input.title ?? null,
          displayName: input.displayName ?? "New workspace",
          branch: input.branch ?? null,
        },
      } as unknown as AgentHistorySearchCandidate;
    }

    it("matches the workspace title", () => {
      expect(matchesAgentHistoryQuery("invoices", projectless({ title: "Sort invoices" }))).toBe(
        true,
      );
    });

    it("matches the workspace display name when it has no title", () => {
      expect(matchesAgentHistoryQuery("workspace", projectless({}))).toBe(true);
    });

    it("matches the workspace branch after git init", () => {
      expect(matchesAgentHistoryQuery("trunk", projectless({ branch: "trunk" }))).toBe(true);
    });

    it("rejects a query that matches nothing", () => {
      expect(matchesAgentHistoryQuery("rosetta", projectless({ title: "Sort invoices" }))).toBe(
        false,
      );
    });
  });
});
