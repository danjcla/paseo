import { getFocusedWorkspaceSelection } from "@/navigation/workspace-route-navigation";
import { getHostRuntimeStore } from "@/runtime/host-runtime";
import { useSessionStore, type Agent, type WorkspaceDescriptor } from "@/stores/session-store";
import type { CrossTabFindScope } from "@/stores/cross-tab-find-store";
import {
  collectAllPanes,
  collectAllTabs,
  useWorkspaceLayoutStore,
  type SheetTab,
  type WorkspaceLayout,
} from "@/stores/workspace-layout-store";
import {
  buildWorkspaceTabPersistenceKey,
  parseWorkspaceTabPersistenceKey,
  type WorkspaceTab,
} from "@/workspace-tabs/model";

export interface CrossTabSearchTarget {
  key: string;
  serverId: string;
  serverLabel: string;
  workspaceId: string;
  workspaceKey: string;
  workspaceName: string;
  tabId: string;
  agentId: string;
  agentTitle: string;
  isCurrentWorkspace: boolean;
  isCurrentTab: boolean;
}

export interface ResolvedCrossTabTargets {
  targets: CrossTabSearchTarget[];
  disconnectedTabCount: number;
}

export interface CrossTabSessionSnapshot {
  workspaces?: Map<string, WorkspaceDescriptor>;
  agents?: Map<string, Agent>;
  agentDetails?: Map<string, Agent>;
}

export interface ResolveCrossTabTargetsInput {
  scope: CrossTabFindScope;
  currentSelection: { serverId: string; workspaceId: string } | null;
  layoutByWorkspace: Record<string, WorkspaceLayout>;
  sheetsByWorkspace: Record<string, readonly SheetTab[]>;
  sessions: Record<string, CrossTabSessionSnapshot | undefined>;
  hostLabels: Record<string, string | undefined>;
  isServerConnected: (serverId: string) => boolean;
}

function getFocusedTabId(layout: WorkspaceLayout | undefined): string | null {
  if (!layout?.focusedPaneId) return null;
  const panes = collectAllPanes(layout.root);
  const focused = panes.find((pane) => pane.id === layout.focusedPaneId);
  return focused?.focusedTabId ?? null;
}

function collectWorkspaceTabsInOrder(
  workspaceKey: string,
  layoutByWorkspace: Record<string, WorkspaceLayout>,
  sheetsByWorkspace: Record<string, readonly SheetTab[]>,
): WorkspaceTab[] {
  const layout = layoutByWorkspace[workspaceKey];
  const paneTabs = layout ? collectAllTabs(layout.root) : [];
  const sheetTabs = (sheetsByWorkspace[workspaceKey] ?? []).map((sheet) => sheet.tab);
  return [...paneTabs, ...sheetTabs];
}

function workspaceDisplayName(
  workspaceId: string,
  workspace: WorkspaceDescriptor | undefined,
): string {
  const title = workspace?.title?.trim();
  if (title) return title;
  const name = workspace?.name?.trim();
  if (name) return name;
  return workspaceId;
}

function agentDisplayTitle(agentId: string, agent: Agent | undefined): string {
  const title = agent?.title?.trim();
  if (title) return title;
  return `Agent ${agentId.slice(0, 8)}`;
}

export function resolveActiveAgentTabTarget(
  input: Omit<ResolveCrossTabTargetsInput, "scope">,
): CrossTabSearchTarget | null {
  if (!input.currentSelection) return null;
  const workspaceKey = buildWorkspaceTabPersistenceKey(input.currentSelection);
  if (!workspaceKey) return null;
  const layout = input.layoutByWorkspace[workspaceKey];
  const focusedTabId = getFocusedTabId(layout);
  if (!focusedTabId) return null;
  const tabs = collectWorkspaceTabsInOrder(
    workspaceKey,
    input.layoutByWorkspace,
    input.sheetsByWorkspace,
  );
  const tab = tabs.find((candidate) => candidate.tabId === focusedTabId);
  if (!tab || tab.target.kind !== "agent") return null;
  const { serverId, workspaceId } = input.currentSelection;
  const session = input.sessions[serverId];
  const workspace = session?.workspaces?.get(workspaceId);
  const agent =
    session?.agents?.get(tab.target.agentId) ?? session?.agentDetails?.get(tab.target.agentId);
  return {
    key: `${serverId}:${tab.target.agentId}`,
    serverId,
    serverLabel: input.hostLabels[serverId]?.trim() || serverId,
    workspaceId,
    workspaceKey,
    workspaceName: workspaceDisplayName(workspaceId, workspace),
    tabId: tab.tabId,
    agentId: tab.target.agentId,
    agentTitle: agentDisplayTitle(tab.target.agentId, agent),
    isCurrentWorkspace: true,
    isCurrentTab: true,
  };
}

function collectOrderedWorkspaceKeys(
  input: ResolveCrossTabTargetsInput,
  currentWorkspaceKey: string | null,
): string[] {
  if (input.scope === "workspace") {
    return currentWorkspaceKey ? [currentWorkspaceKey] : [];
  }
  const allKeys = new Set([
    ...Object.keys(input.layoutByWorkspace),
    ...Object.keys(input.sheetsByWorkspace),
  ]);
  return Array.from(allKeys).sort((a, b) => {
    if (a === currentWorkspaceKey) return -1;
    if (b === currentWorkspaceKey) return 1;
    return a.localeCompare(b);
  });
}

function compareCrossTabTargets(a: CrossTabSearchTarget, b: CrossTabSearchTarget): number {
  if (a.isCurrentTab !== b.isCurrentTab) return a.isCurrentTab ? -1 : 1;
  if (a.isCurrentWorkspace !== b.isCurrentWorkspace) return a.isCurrentWorkspace ? -1 : 1;
  if (a.isCurrentWorkspace && b.isCurrentWorkspace) return 0;
  const wsCmp = a.workspaceName.localeCompare(b.workspaceName);
  if (wsCmp !== 0) return wsCmp;
  const hostCmp = a.serverLabel.localeCompare(b.serverLabel);
  if (hostCmp !== 0) return hostCmp;
  return a.agentTitle.localeCompare(b.agentTitle);
}

function upsertCrossTabTarget(
  byKey: Map<string, CrossTabSearchTarget>,
  candidate: CrossTabSearchTarget,
): void {
  const existing = byKey.get(candidate.key);
  if (!existing) {
    byKey.set(candidate.key, candidate);
    return;
  }
  const promotesToCurrentTab = candidate.isCurrentTab && !existing.isCurrentTab;
  const promotesToCurrentWorkspace = candidate.isCurrentWorkspace && !existing.isCurrentWorkspace;
  if (promotesToCurrentTab || promotesToCurrentWorkspace) {
    byKey.set(candidate.key, {
      ...existing,
      workspaceId: candidate.workspaceId,
      workspaceKey: candidate.workspaceKey,
      workspaceName: candidate.workspaceName,
      tabId: candidate.tabId,
      isCurrentWorkspace: candidate.isCurrentWorkspace,
      isCurrentTab: candidate.isCurrentTab,
    });
  }
}

export function resolveCrossTabTargets(
  input: ResolveCrossTabTargetsInput,
): ResolvedCrossTabTargets {
  const currentWorkspaceKey = input.currentSelection
    ? buildWorkspaceTabPersistenceKey(input.currentSelection)
    : null;
  const currentFocusedTabId = currentWorkspaceKey
    ? getFocusedTabId(input.layoutByWorkspace[currentWorkspaceKey])
    : null;
  const workspaceKeys = collectOrderedWorkspaceKeys(input, currentWorkspaceKey);
  const byKey = new Map<string, CrossTabSearchTarget>();
  let disconnectedTabCount = 0;

  for (const workspaceKey of workspaceKeys) {
    const parsed = parseWorkspaceTabPersistenceKey(workspaceKey);
    if (!parsed) continue;
    const { serverId, workspaceId } = parsed;
    const agentTabs = collectWorkspaceTabsInOrder(
      workspaceKey,
      input.layoutByWorkspace,
      input.sheetsByWorkspace,
    ).filter(
      (tab): tab is WorkspaceTab & { target: { kind: "agent"; agentId: string } } =>
        tab.target.kind === "agent",
    );
    if (agentTabs.length === 0) continue;

    if (!input.isServerConnected(serverId)) {
      disconnectedTabCount += agentTabs.length;
      continue;
    }

    const session = input.sessions[serverId];
    const workspaceName = workspaceDisplayName(workspaceId, session?.workspaces?.get(workspaceId));
    const serverLabel = input.hostLabels[serverId]?.trim() || serverId;
    const isCurrentWorkspace = workspaceKey === currentWorkspaceKey;

    for (const tab of agentTabs) {
      const agentId = tab.target.agentId;
      const agent = session?.agents?.get(agentId) ?? session?.agentDetails?.get(agentId);
      upsertCrossTabTarget(byKey, {
        key: `${serverId}:${agentId}`,
        serverId,
        serverLabel,
        workspaceId,
        workspaceKey,
        workspaceName,
        tabId: tab.tabId,
        agentId,
        agentTitle: agentDisplayTitle(agentId, agent),
        isCurrentWorkspace,
        isCurrentTab: isCurrentWorkspace && tab.tabId === currentFocusedTabId,
      });
    }
  }

  return {
    targets: Array.from(byKey.values()).sort(compareCrossTabTargets),
    disconnectedTabCount,
  };
}

function readLiveInputs(): Omit<ResolveCrossTabTargetsInput, "scope"> {
  const layoutState = useWorkspaceLayoutStore.getState();
  const sessionState = useSessionStore.getState();
  const runtime = getHostRuntimeStore();
  const hostLabels: Record<string, string | undefined> = {};
  for (const host of runtime.getHosts()) {
    hostLabels[host.serverId] = host.label;
  }
  return {
    currentSelection: getFocusedWorkspaceSelection(),
    layoutByWorkspace: layoutState.layoutByWorkspace,
    sheetsByWorkspace: layoutState.sheetsByWorkspace,
    sessions: sessionState.sessions,
    hostLabels,
    isServerConnected: (serverId) => runtime.getClient(serverId) !== null,
  };
}

export function collectLiveCrossTabTargets(scope: CrossTabFindScope): ResolvedCrossTabTargets {
  return resolveCrossTabTargets({
    scope,
    ...readLiveInputs(),
  });
}

export function getLiveActiveAgentTabTarget(): CrossTabSearchTarget | null {
  return resolveActiveAgentTabTarget(readLiveInputs());
}
