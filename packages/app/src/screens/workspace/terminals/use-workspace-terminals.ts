import { useEffect, useMemo, useState } from "react";
import { useQueryClient } from "@tanstack/react-query";
import type { DaemonClient } from "@getpaseo/client/internal/daemon-client";
import type { WorkspaceDescriptor } from "@/stores/session-store";
import { useTranslation } from "react-i18next";
import { useHostQuery } from "@/data/host-query";
import { workspaceTerminalsPushRoute } from "@/data/push-router";
import {
  buildTerminalsQueryKey,
  canCreateWorkspaceTerminal,
  collectScriptTerminalIds,
  collectStandaloneTerminalIds,
  createInitialTerminalFocusRefetchGate,
  isWorkspaceTerminalsHydrated,
  resolveTerminalFocusRefetchTransition,
} from "@/screens/workspace/terminals/state";

interface UseWorkspaceTerminalsInput {
  client: DaemonClient | null;
  isConnected: boolean;
  isRouteFocused: boolean;
  normalizedServerId: string;
  normalizedWorkspaceId: string;
  workspaceDirectory: string | null;
  workspaceScripts: WorkspaceDescriptor["scripts"];
  /** The list is read once this resolves. Left out, it is read at once. */
  beforeRead?: () => Promise<void>;
}

/** What a workspace knows about its terminals. */
export interface WorkspaceTerminals {
  canCreateNow: boolean;
  /** The host has answered, with the list or with a failure. */
  hasSettled: boolean;
  /** The list arrived. */
  isListed: boolean;
  /** When the list last arrived, in milliseconds since the epoch. Zero until it does. */
  listedAt: number;
  liveTerminalIds: string[];
  /** Listed terminals that no script runs in. */
  standaloneTerminalIds: string[];
}

export function useWorkspaceTerminals(input: UseWorkspaceTerminalsInput): WorkspaceTerminals {
  const {
    client,
    isConnected,
    isRouteFocused,
    normalizedServerId,
    normalizedWorkspaceId,
    workspaceDirectory,
    workspaceScripts,
    beforeRead,
  } = input;
  const { t } = useTranslation();
  const queryClient = useQueryClient();
  const canCreateNow = useMemo(
    () => canCreateWorkspaceTerminal({ isRouteFocused, client, isConnected, workspaceDirectory }),
    [isRouteFocused, client, isConnected, workspaceDirectory],
  );
  const queryKey = useMemo(
    () =>
      buildTerminalsQueryKey(normalizedServerId, workspaceDirectory, normalizedWorkspaceId || null),
    [normalizedServerId, normalizedWorkspaceId, workspaceDirectory],
  );
  const paneWorkspaceId = normalizedWorkspaceId || undefined;

  const query = useHostQuery({
    serverId: normalizedServerId,
    queryKey,
    enabled: canCreateNow,
    dataShape: "value",
    staleTimeMs: "untilInvalidated",
    gcTime: Infinity,
    meta: workspaceTerminalsPushRoute({
      enabled: canCreateNow,
      serverId: normalizedServerId,
      cwd: workspaceDirectory ?? "",
      ...(paneWorkspaceId ? { workspaceId: paneWorkspaceId } : {}),
    }),
    read: async (hostClient) => {
      await beforeRead?.();
      if (!workspaceDirectory) {
        throw new Error(t("workspace.terminal.hostDisconnected"));
      }
      if (paneWorkspaceId) {
        return await hostClient.listTerminals(workspaceDirectory, undefined, {
          workspaceId: paneWorkspaceId,
        });
      }
      return await hostClient.listTerminals(workspaceDirectory, undefined, {});
    },
  });
  const terminals = useMemo(() => query.data?.terminals ?? [], [query.data]);
  const liveTerminalIds = useMemo(() => terminals.map((terminal) => terminal.id), [terminals]);

  // Refetch cached terminal lists whenever a workspace mounts or regains focus (or switches query
  // keys) with an existing cached `query.isSuccess` snapshot before allowing tab reconciliation to
  // prune unknown terminal IDs (prevents dropping deep-linked terminals created while unfocused or
  // evicted, getpaseo/paseo#9378).
  const queryKeySignature = `${normalizedServerId}\u0000${workspaceDirectory ?? ""}\u0000${normalizedWorkspaceId}`;
  const [focusGate, setFocusGate] = useState(() =>
    createInitialTerminalFocusRefetchGate({
      canCreateNow,
      queryKeySignature,
      queryIsSuccess: query.isSuccess,
    }),
  );
  const nextFocusGate = resolveTerminalFocusRefetchTransition({
    gate: focusGate,
    canCreateNow,
    queryKeySignature,
    queryIsSuccess: query.isSuccess,
  });
  if (nextFocusGate !== focusGate) {
    setFocusGate(nextFocusGate);
  }

  const pendingFocusToken = nextFocusGate.pendingToken;
  useEffect(() => {
    if (!canCreateNow || pendingFocusToken === null) {
      return;
    }
    let cancelled = false;
    void queryClient.refetchQueries({ queryKey, exact: true }).finally(() => {
      if (!cancelled) {
        setFocusGate((current) =>
          current.pendingToken === pendingFocusToken ? { ...current, pendingToken: null } : current,
        );
      }
    });
    return () => {
      cancelled = true;
    };
  }, [canCreateNow, pendingFocusToken, queryClient, queryKey]);

  const terminalsHydrated = isWorkspaceTerminalsHydrated({
    queryIsSuccess: query.isSuccess,
    pendingFocusRefetchToken: pendingFocusToken,
  });

  const scriptTerminalIds = useMemo(
    () => collectScriptTerminalIds(workspaceScripts),
    [workspaceScripts],
  );
  const standaloneTerminalIds = useMemo(
    () => collectStandaloneTerminalIds({ terminals, scriptTerminalIds }),
    [scriptTerminalIds, terminals],
  );

  return {
    canCreateNow,
    hasSettled: query.isSuccess || query.isError,
    isListed: terminalsHydrated,
    listedAt: query.dataUpdatedAt,
    liveTerminalIds,
    standaloneTerminalIds,
  };
}
