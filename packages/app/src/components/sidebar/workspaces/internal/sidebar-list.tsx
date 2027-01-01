import { useCallback, useEffect, useMemo, type MutableRefObject, type ReactNode } from "react";
import { View } from "react-native";
import type { GestureType } from "react-native-gesture-handler";
import { StyleSheet } from "react-native-unistyles";
import { SidebarFilterBar } from "@/components/sidebar/sidebar-filter-bar";
import { hasActiveSidebarSearchQuery } from "@/components/sidebar/sidebar-agent-filter";
import { resolveSidebarGroupVisibility } from "@/components/sidebar/sidebar-group-visibility";
import {
  SidebarListScroll,
  useSidebarListBottomInsets,
} from "@/components/sidebar/sidebar-list-scroll";
import { SidebarRevealRowRegistryProvider } from "@/components/sidebar/sidebar-reveal-context";
import { SidebarToastStage } from "@/components/sidebar/sidebar-toast-region";
import { useIsCompactFormFactor } from "@/constants/layout";
import { useSidebarWorkspacePinController } from "@/hooks/use-sidebar-workspace-pin";
import { registerSidebarVisibleWorkspaceKeysReader } from "@/sidebar-selection";
import { useSidebarViewStore } from "@/stores/sidebar-view-store";
import { navigateToAgent } from "@/utils/navigate-to-agent";
import { persistRowReorder, persistSectionReorder, toggleSidebarFold } from "./actions";
import { useSidebarModelStores, useSidebarVisualSnapshot } from "./model-provider";
import { collectVisibleKeys } from "./projection";
import { SidebarSectionView, type SidebarSectionCallbacks } from "./sidebar-section";
import {
  SidebarWorkspaceSwitchProvider,
  useSidebarWorkspaceSwitch,
} from "./sidebar-workspace-switch-context";
import type { Fold, RowOrder, SectionOrder, SidebarRowPlacement, SidebarSection } from "./types";

function findFirstVisibleRow(
  sections: readonly SidebarSection[],
  activeSelectionKey: string | null,
): SidebarRowPlacement | null {
  for (const section of sections) {
    const resolved = resolveSidebarGroupVisibility(section.rows, activeSelectionKey);
    if (resolved.leading) return resolved.leading;
    if (resolved.items.length > 0) return resolved.items[0]!;
    for (const block of section.body) {
      if (block.kind === "sections") {
        const nested = findFirstVisibleRow(block.items, activeSelectionKey);
        if (nested) return nested;
      }
    }
  }
  return null;
}

export interface SidebarWorkspaceListProps {
  /** Called before navigating to a new-workspace creation route (never for workspace switching). */
  onBeforeCreateNavigate?: () => void;
  onAddProject?: () => void;
  onImportSession?: () => void;
  /** Gesture ref for coordinating with parent gestures (e.g., sidebar close). */
  parentGestureRef?: MutableRefObject<GestureType | undefined>;
  /** Scrolls ahead of the first section. */
  leading?: ReactNode;
}

/**
 * The single generic sidebar workspace list. Renders `SidebarSection[]` from the unified
 * projection strictly from section data and declared capabilities.
 */
export function SidebarWorkspaceList(props: SidebarWorkspaceListProps) {
  return (
    <SidebarWorkspaceSwitchProvider>
      <SidebarRevealRowRegistryProvider>
        <SidebarWorkspaceListContent {...props} />
      </SidebarRevealRowRegistryProvider>
    </SidebarWorkspaceSwitchProvider>
  );
}

function SidebarWorkspaceListContent({
  onBeforeCreateNavigate,
  onAddProject,
  onImportSession,
  parentGestureRef,
  leading,
}: SidebarWorkspaceListProps) {
  const stores = useSidebarModelStores();
  const isCompact = useIsCompactFormFactor();
  const { openWorkspace } = useSidebarWorkspaceSwitch();
  const { projection, scrollResetVersion } = useSidebarVisualSnapshot();
  const { toasts: toastsEnd } = useSidebarListBottomInsets();
  const toastAreaStyle = useMemo(() => [styles.toastArea, { bottom: toastsEnd }], [toastsEnd]);
  const onToggleWorkspacePin = useSidebarWorkspacePinController();

  // Supply committed visible keys directly from the external snapshot stores (zero render-time refs).
  useEffect(() => {
    return registerSidebarVisibleWorkspaceKeysReader(() =>
      collectVisibleKeys(
        stores.visualStore.getSnapshot().projection.sections,
        stores.selectionStore.getEffectiveKey(),
      ),
    );
  }, [stores]);

  const onToggleFold = useCallback((fold: Fold) => {
    if (hasActiveSidebarSearchQuery(useSidebarViewStore.getState().searchQuery)) {
      return;
    }
    toggleSidebarFold(fold);
  }, []);

  const onToggleMore = useCallback(
    (expandKey: string) => {
      stores.toggleExpanded(expandKey);
    },
    [stores],
  );

  const onReorderRows = useCallback(
    (order: RowOrder, reorderedVisibleKeys: string[], movedKey?: string) => {
      persistRowReorder(order, reorderedVisibleKeys, movedKey);
    },
    [],
  );

  const onReorderSections = useCallback((order: SectionOrder, reorderedVisibleKeys: string[]) => {
    persistSectionReorder(order, reorderedVisibleKeys);
  }, []);

  const handleSubmitFirstMatch = useCallback(() => {
    if (!hasActiveSidebarSearchQuery(useSidebarViewStore.getState().searchQuery)) {
      return;
    }
    const firstRow = findFirstVisibleRow(
      stores.visualStore.getSnapshot().projection.sections,
      stores.selectionStore.getEffectiveKey(),
    );
    if (!firstRow) return;
    const entry = stores.entriesStore.getEntry(firstRow.key);
    if (!entry) return;
    if (firstRow.matchedAgent) {
      navigateToAgent({ serverId: entry.serverId, agentId: firstRow.matchedAgent.id });
    } else {
      openWorkspace({ serverId: entry.serverId, workspaceId: entry.workspaceId });
    }
  }, [openWorkspace, stores]);

  const scrollLeading = useMemo(
    () =>
      isCompact ? (
        <>
          <SidebarFilterBar compact onSubmitMatch={handleSubmitFirstMatch} />
          {leading}
        </>
      ) : (
        leading
      ),
    [handleSubmitFirstMatch, isCompact, leading],
  );

  const callbacks = useMemo<SidebarSectionCallbacks>(
    () => ({
      onToggleFold,
      onToggleMore,
      onReorderRows,
      onReorderSections,
      onToggleWorkspacePin,
      onBeforeCreateNavigate,
      onAddProject,
      onImportSession,
      parentGestureRef,
    }),
    [
      onAddProject,
      onBeforeCreateNavigate,
      onImportSession,
      onReorderRows,
      onReorderSections,
      onToggleFold,
      onToggleMore,
      onToggleWorkspacePin,
      parentGestureRef,
    ],
  );

  return (
    <View style={styles.container}>
      {!isCompact ? <SidebarFilterBar onSubmitMatch={handleSubmitFirstMatch} /> : null}
      <View style={styles.listArea}>
        <SidebarListScroll
          leading={scrollLeading}
          testID={projection.scrollTestID}
          scrollResetKey={scrollResetVersion}
        >
          {projection.sections.map((section) => (
            <SidebarSectionView key={section.key} section={section} callbacks={callbacks} />
          ))}
        </SidebarListScroll>
      </View>
      <View style={toastAreaStyle} pointerEvents="box-none">
        <SidebarToastStage />
      </View>
    </View>
  );
}

const styles = StyleSheet.create({
  container: {
    flex: 1,
  },
  listArea: {
    flex: 1,
    minHeight: 0,
  },
  toastArea: {
    position: "absolute",
    top: 0,
    left: 0,
    right: 0,
  },
});
