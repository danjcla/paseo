import { create } from "zustand";

export type CrossTabFindScope = "workspace" | "all";

export interface PendingChatFindJump {
  serverId: string;
  agentId: string;
  query: string;
  /** `null` opens single-tab Find with `query` without jumping to a specific seq. */
  seq: number | null;
  requestedAt: number;
}

export const PENDING_CHAT_FIND_JUMP_TTL_MS = 15_000;

interface CrossTabFindState {
  open: boolean;
  scope: CrossTabFindScope;
  query: string;
  pendingJump: PendingChatFindJump | null;
  openFind: (options?: { scope?: CrossTabFindScope; query?: string }) => void;
  closeFind: () => void;
  setScope: (scope: CrossTabFindScope) => void;
  setQuery: (query: string) => void;
  requestJump: (jump: Omit<PendingChatFindJump, "requestedAt">, now?: number) => void;
  consumeJump: (serverId: string, agentId: string, now?: number) => PendingChatFindJump | null;
  clearJump: () => void;
}

export const useCrossTabFindStore = create<CrossTabFindState>((set, get) => ({
  open: false,
  scope: "workspace",
  query: "",
  pendingJump: null,

  openFind: (options) =>
    set((state) => ({
      open: true,
      scope: options?.scope ?? state.scope,
      query: options?.query !== undefined ? options.query : state.query,
    })),

  closeFind: () => set({ open: false }),

  setScope: (scope) => set({ scope }),

  setQuery: (query) => set({ query }),

  requestJump: (jump, now = Date.now()) =>
    set({
      pendingJump: {
        ...jump,
        requestedAt: now,
      },
    }),

  consumeJump: (serverId, agentId, now = Date.now()) => {
    const pending = get().pendingJump;
    if (!pending) return null;
    if (now - pending.requestedAt > PENDING_CHAT_FIND_JUMP_TTL_MS) {
      set({ pendingJump: null });
      return null;
    }
    if (pending.serverId !== serverId || pending.agentId !== agentId) {
      return null;
    }
    set({ pendingJump: null });
    return pending;
  },

  clearJump: () => set({ pendingJump: null }),
}));
