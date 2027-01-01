import {
  AgentModeUnavailableError,
  AgentTurnBusyError,
  AgentTurnChangedError,
  ArchivedAgentMessageError,
  isCommand,
  takeOverOnceAccepted,
  type PromptDispatchDisposition,
  type PromptDispatchResult,
} from "../agent-prompt.js";
import type { PluginAccount } from "@getpaseo/plugin/server";
import {
  EMPTY_PLUGIN_ORIGIN,
  intersectDaemonCallers,
  resolveBuiltinServiceAccount,
  SYSTEM_PLUGIN_CALLER,
  type DaemonCaller,
} from "../../authorization/index.js";
import { randomUUID } from "node:crypto";
import type { UploadedImage, UserMessageAuthor } from "@getpaseo/protocol/agent-types";
import type {
  AgentAttachment,
  AgentMessageDeliveryClass,
  AgentMessageOriginTransport,
  QueuedProviderSwitch,
} from "@getpaseo/protocol/messages";
import type { AgentPromptContentBlock, AgentPromptInput } from "../agent-sdk-types.js";
import type { DeliveryEvidence, DeliveryKeys } from "../timeline/index.js";
import { resolveAgentPrompt, type ResolvedAgentPrompt } from "../prompt-attachments.js";
import {
  deliveryKeys,
  envelopeMessage,
  prepareAgentMessage,
  prepareAuthoredMessage,
  type AgentPromptSource,
} from "./envelope.js";
import {
  describeAgentMessage,
  type AgentMessageBehavior,
  type QueuedMessageReason,
} from "./guidance.js";
import { findSubmitted } from "./internal/submitted.js";
import {
  computeSteerEligibleAtMs,
  evaluateAgentQueueReadiness,
  isExternalReviewLabels,
  resolveMaxQueueWaitMs,
} from "./soft-steer.js";
import {
  AgentHandoffScopeError,
  AgentQueueNonEmptyError,
  MAX_HANDOFF_HOPS,
  toQueuedSenderFromIdentity,
  toUserMessageAuthor,
  type AgentMessageQueueStore,
  type BindHandoffStoreInput,
  type BindHandoffStoreResult,
  type EnqueueStoreInput,
  type HandoffLinkRecord,
  type HandoffTargetResolution,
  type PersistedQueuedMessage,
  type PromptCallerIdentity,
  type QueuedMessageSender,
  type QueuedMessageUrgency,
  type WithdrawStoreResult,
} from "./store.js";

/** A message's quiet window closes this long after the latest arrival. */
const QUIET_MS = 2000;
const PROMOTE_ADMISSION_WAIT_MS = 2_000;
/** Steady arrivals cannot keep a quiet window open longer than this. */
const MAX_COLLECTING_MS = 10_000;
/** Cooldown after a cooperative soft steer receives AgentTurnBusyError. */
const SOFT_STEER_BUSY_RETRY_MS = 5000;
/** Maximum safe 32-bit signed delay for Node.js timers (avoids 1ms overflow clamping). */
const MAX_TIMER_DELAY_MS = 2_147_483_647;
/** Exponential backoff delays (ms) for bounded retries of failed dispatches. */
const DEFAULT_DISPATCH_FAILURE_RETRY_DELAYS_MS: readonly number[] = [5_000, 15_000, 45_000];
/** Bound how long an urgent enqueue awaits its immediate dispatch attempt before returning queued. */
const IMMEDIATE_DISPATCH_TIMEOUT_MS = 5_000;

interface Message {
  recipientId: string;
  messageId?: string;
  source?: AgentPromptSource;
  /** Unified sender account (human or service). Service accounts never stamp `user_message.author`. */
  author?: QueuedMessageSender;
  text: string;
  /** Uploaded images are references, read when the message is dispatched. */
  attachments?: readonly AgentAttachment[];
  sessionMode?: string;
  /** The recipient moves to this provider before the message runs there, alone. */
  providerSwitch?: QueuedProviderSwitch;
  /** Optional 4-class cooperative tool-boundary soft-steer policy class (0..3). */
  deliveryClass?: AgentMessageDeliveryClass;
  /** Optional soft-steer age threshold in ms (null disables soft-steer promotion). */
  maxQueueWaitMs?: number | null;
  /** Transport origin for soft-steer eligibility; non-local origins never soft-steer. */
  originTransport?: AgentMessageOriginTransport;
  unarchive?: boolean;
  clearPendingPermissions?: boolean;
  /** Absent: queue. */
  activeTurnBehavior?: AgentMessageBehavior;
  /** The sender's identity for retries of `messageId`. Another value under that id conflicts. */
  fingerprint?: string;
  legacyFingerprint?: string;
  /** When true, refuse redirecting away from `recipientId` if a handoff link exists. */
  pinRecipient?: boolean;
  beforeDispatch?: () => void;
  onDispatch?: (disposition: PromptDispatchDisposition) => void;
}
export interface DispatchedAgentMessageReceipt {
  status: "dispatched";
  disposition: PromptDispatchDisposition;
  messageId: string;
  activeTurnBehavior: AgentMessageBehavior;
  /** What happened to the message. */
  guidance: string;
  resolvedAgentId?: string;
  forwardedFromAgentId?: string;
  hopCount?: number;
  dispatched: Promise<PromptDispatchDisposition>;
}
export interface QueuedAgentMessageReceipt {
  status: "queued";
  messageId: string;
  activeTurnBehavior: AgentMessageBehavior;
  /** What happens to the message, and how the sender can change it. */
  guidance: string;
  resolvedAgentId?: string;
  forwardedFromAgentId?: string;
  hopCount?: number;
  dispatched: Promise<PromptDispatchDisposition>;
}
export type AgentMessageReceipt = DispatchedAgentMessageReceipt | QueuedAgentMessageReceipt;
export type ProjectedAgentMessageReceipt =
  | {
      disposition: PromptDispatchDisposition;
      messageId: string;
      activeTurnBehavior: AgentMessageBehavior;
      guidance: string;
      resolvedAgentId?: string;
      forwardedFromAgentId?: string;
      hopCount?: number;
    }
  | {
      deliveryStatus: "queued";
      messageId: string;
      activeTurnBehavior: AgentMessageBehavior;
      guidance: string;
      resolvedAgentId?: string;
      forwardedFromAgentId?: string;
      hopCount?: number;
    };

/** Shared wire/tool projection for an observed agent message receipt. */
export function projectAgentMessageReceipt(
  receipt: AgentMessageReceipt,
): ProjectedAgentMessageReceipt {
  const forwarding =
    receipt.hopCount !== undefined &&
    receipt.hopCount > 0 &&
    receipt.resolvedAgentId &&
    receipt.forwardedFromAgentId
      ? {
          resolvedAgentId: receipt.resolvedAgentId,
          forwardedFromAgentId: receipt.forwardedFromAgentId,
          hopCount: receipt.hopCount,
        }
      : {};
  if (receipt.status === "queued") {
    return {
      deliveryStatus: "queued",
      messageId: receipt.messageId,
      activeTurnBehavior: receipt.activeTurnBehavior,
      guidance: receipt.guidance,
      ...forwarding,
    };
  }
  return {
    disposition: receipt.disposition,
    messageId: receipt.messageId,
    activeTurnBehavior: receipt.activeTurnBehavior,
    guidance: receipt.guidance,
    ...forwarding,
  };
}

export interface DirectDispatchForwarding {
  resolvedAgentId?: string;
  forwardedFromAgentId?: string;
  hopCount?: number;
}

export type DirectSendResult<Result extends PromptDispatchResult> =
  | (Result & DirectDispatchForwarding)
  | { disposition: "queued"; receipt: QueuedAgentMessageReceipt }
  | { disposition: "dispatched"; receipt: DispatchedAgentMessageReceipt };

function toDirectReceiptResult(
  receipt: AgentMessageReceipt,
):
  | { disposition: "queued"; receipt: QueuedAgentMessageReceipt }
  | { disposition: "dispatched"; receipt: DispatchedAgentMessageReceipt } {
  if (receipt.status === "queued") {
    return { disposition: "queued", receipt };
  }
  return { disposition: "dispatched", receipt };
}
/** What a queued message is. Urgency and the hold change while it waits. */
type QueuedContent = Omit<EnqueueStoreInput, "urgency" | "held" | "insertBeforeId">;
interface Admitted extends QueuedContent {
  /** True once the row has been persisted to the durable store. */
  persisted?: boolean;
  /** claimed: a dispatch has it. It leaves the queue when the provider admits the prompt. */
  state: "queued" | "claimed" | "withdrawn" | "rejected";
  /** The behavior requested when this message was admitted. */
  requestedBehavior: AgentMessageBehavior;
  /** A steer or interrupt that was not released yet. After a Stop it waits like any other message. */
  urgency: QueuedMessageUrgency | null;
  /** Legacy held flag (always false for active queues; healed on startup restore). */
  held: boolean;
  /** True when explicitly released by Send now (`promote`) and allowed to replace a non-steering turn. */
  promoted: boolean;
  /** True when an urgent non-replacing steer was refused with AgentTurnBusyError. */
  steerRefused: boolean;
  outOfBandDeclined: boolean;
  /** Cached numeric timestamp parsed once from `enqueuedAt`. */
  enqueuedAtMs: number;
  /** Earliest timestamp (ms) to retry cooperative soft steer after a busy rejection. */
  softSteerRetryAfterMs: number | null;
  /** Consecutive dispatch failures seen in this daemon run. */
  dispatchFailures: number;
  /** True while waiting for a scheduled backoff timer after a dispatch failure. */
  retryCoolingDown: boolean;
  /** Settles once the store holds it. Nothing dispatches it before that. */
  saved: Promise<void>;
  /** In-flight immediate dispatch attempt shared by concurrent idempotent retries. */
  immediateAttempt: Promise<AgentMessageReceipt> | null;
  /** Present when ingress or handoff migration redirected this message across a handoff link. */
  forwarding?: {
    resolvedAgentId: string;
    forwardedFromAgentId: string;
    hopCount: number;
  };
  receipt: AgentMessageReceipt;
  resolve(disposition: PromptDispatchDisposition): void;
  reject(error: unknown): void;
  beforeDispatch?: () => void;
  onDispatch?: (disposition: PromptDispatchDisposition) => void;
}
/** A queued message with the provider prompt it becomes. */
interface Ready {
  message: Admitted;
  resolved: ResolvedAgentPrompt;
}
/**
 * A recipient's queue. A dispatch in flight for the recipient is its entry in `releasing`:
 * collecting → waiting → releasing; Stop voids in-flight urgency without holding the queue.
 */
interface Inbox {
  /**
   * Admission order. A message stays, in its place, until the provider admits the prompt that
   * carries it, so a Stop or a later prompt always finds it here.
   */
  messages: Admitted[];
  phase:
    | "collecting" // The quiet window is open.
    | "waiting" // The window closed; released as soon as the recipient is idle.
    | "held"; // Legacy phase retained for compatibility; active queues stay collecting/waiting.
  /** Restored at startup, and the recipient's interrupted turn has not been resumed yet. */
  restoring: boolean;
  /** The quiet window while collecting, the busy retry while waiting. */
  cancelTimer(): void;
  cancelCap: (() => void) | null;
  /** Timer for aged Class 0/1/2/3 soft-steer promotion or nosteer lease expiry. */
  cancelSoftSteerTimer: (() => void) | null;
  /** Timer for bounded backoff retry after a dispatch failure. */
  cancelRetryTimer: (() => void) | null;
  /** A polling queue step is already in line behind the recipient's current operation. */
  advancing: boolean;
  /** Stops seen. A queue step reserved before a Stop is void, whatever is admitted afterwards. */
  stops: number;
}
interface DispatchRequest {
  recipientId: string;
  messageIds: readonly string[];
  prompt: AgentPromptInput;
  uploadedImages: readonly UploadedImage[];
  /** Per-message uploaded images so multi-row batches keep each image on the row that owns it. */
  uploadedImagesByMessageId: ReadonlyMap<string, readonly UploadedImage[]>;
  /** The account behind each person's message in the batch, so every row keeps its own author. */
  authorsByMessageId: ReadonlyMap<string, UserMessageAuthor>;
  /** Resolved live caller for the batch (single sender or system with intersected permissions). */
  caller: DaemonCaller;
  activeTurnBehavior: "steer" | "interrupt";
  idleOnly: boolean;
  /** True when this batch may only steer an active turn and must never start an idle turn. */
  steerOnly: boolean;
  /** True when this batch may interrupt/replace an active turn if steering is unavailable. */
  replaceRunning: boolean;
  /**
   * Claim this exact prompt at provider admission. A withdrawn message or a Stop that reached
   * the recipient first invalidates it.
   */
  admit(): boolean;
  sessionMode?: string;
  /** Set when the batch is the one message that carries it. */
  providerSwitch?: QueuedProviderSwitch;
  clearPendingPermissions: boolean;
  unarchive: boolean;
}
/** A prompt that does not wait its turn: a person's, or the daemon's own. */
interface DirectPrompt {
  recipientId: string;
  prompt: AgentPromptInput;
  /** Raw message text when the caller has it, used if queueing behind a boundary. */
  text?: string;
  /** Raw message attachments when the caller has them, used if queueing behind a boundary. */
  attachments?: readonly AgentAttachment[];
  /** Lazy attachment persistence invoked only when a direct prompt is queued behind a boundary. */
  resolveAttachments?: () => Promise<AgentAttachment[]>;
  uploadedImages?: readonly UploadedImage[];
  source?: AgentPromptSource;
  /** Single caller identity; delivery derives the prompt's author. */
  identity?: PromptCallerIdentity;
  messageId?: string;
  sessionMode?: string;
  providerSwitch?: QueuedProviderSwitch;
  activeTurnBehavior?: QueuedMessageUrgency;
  clearPendingPermissions?: boolean;
  fingerprint?: string;
  /** When true, refuse redirecting away from `recipientId` if a handoff link exists. */
  pinRecipient?: boolean;
  unarchive?: boolean;
  onDispatch?: (disposition: PromptDispatchDisposition) => void;
  /** It continues the turn the queue is waiting on, so it takes nothing queued with it. */
  resumesTurn?: boolean;
}
/** The provider prompt a direct prompt became. Unchanged when nothing was queued. */
interface JoinedPrompt {
  /** Resolved recipient that owns this direct dispatch. */
  recipientId: string;
  prompt: AgentPromptInput;
  uploadedImages: readonly UploadedImage[];
  /** Holds the prompt's author under its message id; empty without an author. */
  authorsByMessageId: ReadonlyMap<string, UserMessageAuthor>;
  messageId?: string;
  sessionMode?: string;
  unarchive: boolean;
}
/** The messages an error concerns. */
type ErrorContext = Pick<DispatchRequest, "recipientId" | "messageIds">;
/** Context reported once queued messages exhaust bounded dispatch retries. */
export interface DeliveryFailureReport {
  recipientId: string;
  messages: readonly Pick<PersistedQueuedMessage, "id" | "source" | "text">[];
  error: unknown;
  attempts: number;
}

export type RecipientStartupStatus =
  | { status: "deleted" }
  | { status: "active" | "archived"; clearedMessageIds?: readonly string[] };

interface Dependencies {
  /** Holds every admitted message until the provider takes it. */
  store: AgentMessageQueueStore;
  /** Where uploaded image attachments are read from at dispatch. */
  paseoHome?: string;
  /** What startup recovery may do with a recipient's saved messages. Absent: active. */
  recipientStatus?: (recipientId: string) => Promise<RecipientStartupStatus>;
  /** Called after startup recovery confirms durable removal of `clearedMessageIds` rows. */
  onClearedMessageIdsPurged?: (recipientId: string, ids: readonly string[]) => Promise<void> | void;
  /** The recipient's history, to tell which interrupted dispatches already reached it. */
  readDeliveryEvidence?: (recipientId: string, keys: DeliveryKeys) => Promise<DeliveryEvidence>;
  /** A message reached its recipient. Resolves before the message leaves the store. */
  onDelivered?: (
    message: Pick<EnqueueStoreInput, "recipientId" | "id" | "fingerprint">,
  ) => Promise<void>;
  /** Includes admitted starts and provider turns, including compaction. */
  isRunning?: (recipientId: string) => boolean;
  /** A failed provider needs to recover before the automatic queue can run again. */
  isProviderFailed?: (recipientId: string) => boolean;
  /** A running recipient that can accept a queued prompt without interrupting its turn. */
  canSteerDeferredTurn?: (recipientId: string) => boolean;
  /** The recipient's provider can take a message into a running turn. */
  canSteer?: (recipientId: string) => boolean;
  /** True while the recipient is actively compacting context. */
  isCompacting?: (recipientId: string) => boolean;
  hasPendingPermission?: (recipientId: string) => boolean;
  /** Count of pending permission/question cards for readiness checks. */
  pendingPermissionsCount?: (recipientId: string) => number;
  /** Agent labels for ADE soft-steer guardrails (`ade.nosteer_until`, `ade.kind`). */
  getAgentLabels?: (agentId: string) => Readonly<Record<string, string>> | undefined;
  /** Clock for soft-steer age thresholds. Defaults to Date.now. */
  now?: () => number;
  /** Notify when recipient state changes; dispatch still checks current turn readiness. */
  subscribe?: (listener: (recipientId: string) => void) => () => void;
  /** The recipient accepted a person's or an agent's prompt. Daemon notices do not count. */
  onPrompt?: (recipientId: string) => boolean;
  /** Notify before a recipient's turn is stopped with no prompt replacing it. */
  onStop?: (listener: (recipientId: string) => void) => () => void;
  /** Notify whenever a recipient no longer has a ready follow-up so a pending turn claim can release. */
  onFollowUpCleared?: (recipientId: string) => void;
  tryRunOutOfBand?(
    request: DispatchRequest,
    onAccepted: () => boolean | void | Promise<boolean | void>,
  ): Promise<boolean>;
  /** Live account lookup for resolving queued batch sender identity at dispatch. */
  resolveSenderAccount?: (sender: QueuedMessageSender) => PluginAccount | null;
  /** Hand a batch to the recipient. Resolves once the provider admitted it. */
  dispatch(request: DispatchRequest): Promise<PromptDispatchDisposition>;
  /** Bound the wait for the provider to admit a direct prompt. Unbounded when absent. */
  awaitStart?(recipientId: string, started: Promise<void>): Promise<void>;
  onError(error: unknown, context: ErrorContext): void;
  /** Called once queued messages exhaust bounded dispatch retries and are discarded. */
  onDeliveryFailed?: (failure: DeliveryFailureReport) => void | Promise<void>;
  /** Backoff delays (ms) for retrying failed dispatches. Defaults to [5000, 15000, 45000]. */
  dispatchFailureRetryDelaysMs?: readonly number[];
  /** Return a cancellation function. Production uses the daemon's event loop. */
  schedule?: (
    delayMs: number,
    callback: () => void,
    kind?: "quiet" | "collecting" | "dispatch_deadline",
  ) => () => void;
}
type PromoteDeliveryResult =
  | { status: "promoted"; dispatched: Promise<readonly string[]> }
  | { status: "not_found" | "already_dispatching" };

export const RECIPIENT_CLOSURE_REASONS = ["archived", "deleted"] as const;
export type RecipientClosureReason = (typeof RECIPIENT_CLOSURE_REASONS)[number];
export type AgentMessageRemovalReason = "withdrawn" | RecipientClosureReason;

export class AgentMessageWithdrawnError extends DOMException {
  readonly reason: AgentMessageRemovalReason;

  constructor(reason: AgentMessageRemovalReason) {
    super("Agent message withdrawn", "AbortError");
    this.reason = reason;
  }
}

export interface AgentMessageDelivery {
  /**
   * Restore the queues saved before the daemon stopped. Call before finish subscriptions,
   * change request watches and clients can ask about a recipient.
   */
  start(options?: {
    /** Resolves once the recipient's restart resume was sent or abandoned. */
    waitForResume?: (recipientId: string) => Promise<void>;
  }): Promise<void>;
  /**
   * Admit a message and resolve once it is saved. A queued one waits for idle or a passive
   * deferred turn. A steer or an interrupt releases at once, and human or promoted ones take
   * queued items ahead of them.
   */
  enqueue(message: Message): Promise<AgentMessageReceipt>;
  /**
   * Send a prompt directly without sweeping queued messages. Queued messages remain in the queue
   * and dispatch once the turn settles. A direct provider switch behind queued messages
   * for the current provider queues behind them so they run on the current provider first.
   * and dispatch once the turn settles. A non-command prompt that starts after a Stop reopens any
   * Stop-held queue so it drains after this turn.
   */
  sendDirect<Result extends PromptDispatchResult>(
    direct: DirectPrompt,
    send: (joined: JoinedPrompt) => Promise<Result>,
  ): Promise<DirectSendResult<Result>>;
  /**
   * Run an operation on the recipient that starts no turn, in its place among the prompts sent to
   * it. A prompt admitted meanwhile reaches the recipient after the operation.
   */
  runInOrder<Result>(recipientId: string, operation: () => Promise<Result>): Promise<Result>;
  /** The saved queue in delivery order. `held`: it waits for the recipient's next prompt. */
  list(recipientId: string): Promise<{ held: boolean; items: PersistedQueuedMessage[] }>;
  /** Settles with the delivery of a message still in the queue. Undefined once it has left. */
  dispatchOf(recipientId: string, messageId: string): Promise<unknown> | undefined;
  /** Take one message back, unless a dispatch already has it. */
  withdraw(recipientId: string, messageId: string): Promise<WithdrawStoreResult>;
  /** Release a message now, with everything queued before it. */
  promote(
    recipientId: string,
    messageId: string,
    urgency: QueuedMessageUrgency,
  ): Promise<PromoteDeliveryResult>;
  /** Drop the recipient's queue because the recipient is archived or deleted. */
  clearRecipient(
    recipientId: string,
    reason: RecipientClosureReason,
    options?: {
      actorAgentId?: string;
      recipientTitle?: string | null;
      onDurableCleared?: () => void;
    },
  ): Promise<void>;
  /** Message IDs currently queued in memory or awaiting startup purge after a failed clear. */
  pendingMessageIds(recipientId: string): string[];
  /** Sources of messages currently queued in memory for `recipientId`. */
  pendingMessageSources(recipientId: string): Array<AgentPromptSource | null>;
  /** Message IDs whose durable clear failed and still require startup purge. */
  unclearedMessageIds(recipientId: string): string[];
  /** Atomically bind predecessor -> successor and migrate queued (including held) items. */
  bindHandoff(
    input: Omit<BindHandoffStoreInput, "boundAt"> & { boundAt?: string },
  ): Promise<BindHandoffStoreResult>;
  /** Direct handoff link for `predecessorAgentId`, if bound. */
  getHandoffLink(predecessorAgentId: string): Promise<HandoffLinkRecord | null>;
  /** Follow durable handoff links up to `MAX_HANDOFF_HOPS` with cycle detection. */
  resolveHandoffTarget(agentId: string): Promise<HandoffTargetResolution>;
  /** Synchronously resolve cached handoff links up to `MAX_HANDOFF_HOPS`. */
  resolveHandoffTargetSync(agentId: string): { resolvedAgentId: string; hopCount: number };
  /** Block new admissions for `agentId` while an archive decision is in flight. */
  beginArchiveGuard(agentId: string): () => void;
  /** All bounded-hop predecessors bound directly or transitively to `agentId`. */
  listPredecessorAgentIds(agentId: string): Promise<string[]>;
  /** Migrate any remaining `queued` rows on a bound predecessor into its resolved successor. */
  migrateQueuedForBoundPredecessor(
    predecessorAgentId: string,
    options?: {
      skipConflicts?: boolean;
      expectedTargetAgentId?: string;
      skipIds?: readonly string[];
    },
  ): Promise<{
    targetAgentId: string;
    migratedRecords: PersistedQueuedMessage[];
    deduplicatedIds: string[];
    conflictedIds: string[];
  } | null>;
  /** Guard check for archiving `agentId` without `force: true`. */
  getArchiveQueueGuard(
    agentId: string,
  ): Promise<{ boundSuccessorId: string | null; undeliveredCount: number }>;
  /** Remove matching messages that the queue still owns before dispatcher handoff. */
  withdrawPending(recipientId: string, matches: (source: AgentPromptSource) => boolean): number;
  /** The recipient's saved queue changed. */
  onChange(listener: (recipientId: string) => void): () => void;
  /** A message was admitted to a recipient's queue. */
  onEnqueued(
    listener: (message: {
      recipientId: string;
      id: string;
      source: AgentPromptSource | null;
    }) => void,
  ): () => void;
  /** A message left the queue without being delivered. */
  onWithdrawn(
    listener: (message: {
      recipientId: string;
      recipientTitle?: string | null;
      id: string;
      reason: AgentMessageRemovalReason;
      source: AgentPromptSource | null;
      actorAgentId?: string;
      /** True when startup purged a row whose live archive already announced withdrawal. */
      alreadyAnnounced?: boolean;
    }) => void | Promise<void>,
  ): () => void;
  /**
   * Messages and dispatches that will proceed without a new prompt. Held messages do not count.
   * Pass `{ includeNotifications: false }` to exclude all finish notices (`agent-notification`),
   * or `{ excludeNotificationFrom }` to exclude only `agent-notification` items from those agents.
   */
  hasPending(
    recipientId: string,
    options?: {
      includeNotifications?: boolean;
      excludeNotificationFrom?: ReadonlySet<string>;
    },
  ): boolean;
  /** True when an unheld queued message is ready to drain as soon as the current turn finishes. */
  hasReadyFollowUp(recipientId: string): boolean;
  /** Wake the recipient's queue immediately after its foreground turn finishes. */
  notifyTurnEnded(recipientId: string): void;
  /** Stop admission and wait for the dispatches in flight. The rest of the queue stays saved. */
  close(): Promise<void>;
  /** Completion waits include admitted messages, but return at permission checkpoints and holds. */
  waitForDispatch(recipientId: string, signal: AbortSignal): Promise<void>;
}

const isQueued = (message: Admitted): boolean => message.state === "queued";
const isWithdrawn = (message: Admitted): boolean => message.state === "withdrawn";
const isUrgent = (message: Admitted): boolean => isQueued(message) && message.urgency !== null;
const isHumanQueued = (message: Admitted): boolean =>
  message.source === null && message.urgency === null;
const isDirectUrgent = (message: Admitted): boolean =>
  isUrgent(message) && (message.promoted || message.source === null);
const canInterruptOrDirectSteer = (message: Admitted): boolean =>
  isUrgent(message) && (message.urgency === "interrupt" || isDirectUrgent(message));
const isOfferable = (message: Admitted): boolean =>
  isQueued(message) &&
  !message.held &&
  !message.retryCoolingDown &&
  !message.outOfBandDeclined &&
  message.sessionMode === undefined &&
  message.providerSwitch === undefined;
const offerable = ({ message }: Ready): boolean => isOfferable(message);

/** The provider reads a person's command itself, so queuing one asks for no turn. */
const isOwnCommand = (message: {
  source: AgentPromptSource | null | undefined;
  text: string;
}): boolean => message.source === null && isCommand(message.text);

function combine(prompts: AgentPromptInput[]): AgentPromptInput {
  return prompts.every((entry) => typeof entry === "string")
    ? prompts.join("\n\n")
    : prompts.flatMap((entry): AgentPromptContentBlock[] =>
        typeof entry === "string" ? [{ type: "text", text: entry }] : entry,
      );
}

function envelopeEntry({ message, resolved }: Ready): AgentPromptInput {
  return envelopeMessage(resolved.prompt, message.source, message.id).prompt;
}

function formatBatch(batch: Ready[]): AgentPromptInput {
  if (batch.length === 1) {
    const [{ message, resolved }] = batch as [Ready];
    return prepareAgentMessage(resolved.prompt, message.source ?? undefined, message.id).prompt;
  }
  return combine(batch.map(envelopeEntry));
}

const uploadedImagesOf = (batch: Ready[]): UploadedImage[] =>
  batch.flatMap(({ resolved }) => resolved.uploadedImages);
const uploadedImagesByMessageIdOf = (
  batch: Ready[],
): ReadonlyMap<string, readonly UploadedImage[]> =>
  new Map(batch.map(({ message, resolved }) => [message.id, resolved.uploadedImages]));
const authorsByMessageIdOf = (batch: Ready[]): ReadonlyMap<string, UserMessageAuthor> =>
  new Map(
    batch.flatMap(({ message }) => {
      // An agent's message or service account never reads as a person's, whatever else it carries.
      const author = message.source ? undefined : toUserMessageAuthor(message.author);
      return author ? [[message.id, author] as const] : [];
    }),
  );
const messagesOf = (batch: Ready[]): Admitted[] => batch.map(({ message }) => message);
const idsOf = (messages: Admitted[]): string[] => messages.map((message) => message.id);

/** What precedes the first provider switch: the part meant for the current provider. */
function toUploadedImageAttachments(
  uploadedImages: readonly UploadedImage[] | undefined,
): AgentAttachment[] {
  return (uploadedImages ?? []).map((image) => ({
    type: "uploaded_file",
    role: "image",
    id: image.id,
    fileName: image.fileName,
    mimeType: image.mimeType,
    size: image.size,
    path: image.path,
  }));
}

function isPlainTextBlock(block: AgentPromptContentBlock): block is { type: "text"; text: string } {
  return block.type === "text" && !("contextKind" in block);
}

function directQueueContent(direct: DirectPrompt): {
  text: string;
  attachments: AgentAttachment[];
} {
  if (direct.text !== undefined || direct.attachments !== undefined) {
    return {
      text: direct.text ?? "",
      attachments: [...(direct.attachments ?? [])],
    };
  }
  const uploadedAttachments = toUploadedImageAttachments(direct.uploadedImages);
  if (typeof direct.prompt === "string") {
    return { text: direct.prompt, attachments: uploadedAttachments };
  }
  const textParts: string[] = [];
  const otherAttachments: AgentAttachment[] = [];
  for (const block of direct.prompt) {
    if (isPlainTextBlock(block)) {
      textParts.push(block.text);
    } else if (block.type !== "image") {
      otherAttachments.push(block);
    }
  }
  return {
    text: textParts.join("\n\n"),
    attachments: [...uploadedAttachments, ...otherAttachments],
  };
}

function beforeSwitch(messages: Admitted[]): Admitted[] {
  const index = messages.findIndex((message) => message.providerSwitch);
  return index < 0 ? messages : messages.slice(0, index);
}

interface DispatchBoundary {
  readonly prompt: AgentPromptInput;
  readonly source: AgentPromptSource | null | undefined;
  readonly sessionMode?: string;
  readonly providerSwitch?: QueuedProviderSwitch;
}

function travelsAlone(entry: DispatchBoundary): boolean {
  return Boolean(entry.providerSwitch) || (!entry.source && isCommand(entry.prompt));
}

function hasConflictingSessionMode(input: {
  groupMode: string | undefined;
  nextMode: string | undefined;
}): boolean {
  // An explicit sessionMode switches modes for this message and onward, so it cannot coalesce
  // onto an earlier group with either a different mode or an unset (implicit) mode.
  return input.nextMode !== undefined && input.groupMode !== input.nextMode;
}

/**
 * Provider switches, explicitly conflicting session modes and non-agent commands require
 * separate, ordered dispatches.
 */
function dispatchGroups<Entry>(input: {
  entries: readonly Entry[];
  boundaryOf: (entry: Entry) => DispatchBoundary;
}): Entry[][] {
  const groups: Entry[][] = [];
  let group: Entry[] = [];
  let mode: string | undefined;
  for (const entry of input.entries) {
    const boundary = input.boundaryOf(entry);
    if (travelsAlone(boundary)) {
      if (group.length) {
        groups.push(group);
        group = [];
        mode = undefined;
      }
      groups.push([entry]);
      continue;
    }
    if (
      group.length > 0 &&
      hasConflictingSessionMode({ groupMode: mode, nextMode: boundary.sessionMode })
    ) {
      groups.push(group);
      group = [];
      mode = undefined;
    }
    group.push(entry);
    mode ??= boundary.sessionMode;
  }
  if (group.length) groups.push(group);
  return groups;
}

function boundaryOfAdmitted(message: Admitted): DispatchBoundary {
  return {
    prompt: message.text,
    source: message.source,
    sessionMode: message.sessionMode,
    providerSwitch: message.providerSwitch,
  };
}

function modeGroups(messages: readonly Admitted[]): Admitted[][] {
  return dispatchGroups({ entries: messages, boundaryOf: boundaryOfAdmitted });
}

/**
 * Owns the order in which prompts reach a recipient. Delivery order equals admission order:
 * only a prefix of the queue is ever dispatched, except a command a provider runs out of band.
 *
 * Every prompt for a recipient takes its place when it is admitted, and one operation at a
 * time acts on the queue. A message stays in the queue until the provider admits the prompt
 * that carries it, so agent messages, a person's prompts, and Stop all decide over the same list.
 *
 * The store holds the same queue. A message is saved before admission resolves, marked
 * dispatching before a provider can receive it, and removed once the provider admitted it.
 * The in-memory list decides order and timing; the store decides what survives the daemon.
 */
export function createAgentMessageDelivery(dependencies: Dependencies): AgentMessageDelivery {
  const { store } = dependencies;
  const currentTimeMs = dependencies.now ?? Date.now;
  const schedule =
    dependencies.schedule ??
    ((delayMs, callback) => {
      const timer = setTimeout(callback, delayMs);
      timer.unref?.();
      return () => clearTimeout(timer);
    });
  const inboxes = new Map<string, Inbox>();
  const handoffLinks = new Map<string, string>();
  const archivingFence = new Map<string, number>();
  const fenceWaiters = new Map<string, Array<() => void>>();
  const pendingSaves = new Map<string, Set<Promise<void>>>();
  const pendingBoundFenceRetries = new Set<string>();
  const deferredMigrationByTerminal = new Map<string, Set<string>>();
  const deferredTerminalByPredecessor = new Map<string, string>();
  const reactivationEpochByTerminal = new Map<string, number>();
  const unclearedIds = new Map<string, Set<string>>();
  const unresolvedTombstonesByRecipient = new Map<string, Set<string>>();

  function mergeUnresolvedSkipIdsForRoute(
    routeAgentIds: readonly string[],
    extra?: readonly string[],
  ): string[] | undefined {
    const merged = new Set<string>(extra);
    for (const agentId of routeAgentIds) {
      const tracked = unresolvedTombstonesByRecipient.get(agentId);
      if (!tracked) continue;
      for (const id of tracked) merged.add(id);
    }
    return merged.size > 0 ? Array.from(merged) : undefined;
  }

  function clearUnresolvedTombstone(recipientId: string, id: string): void {
    const tracked = unresolvedTombstonesByRecipient.get(recipientId);
    if (!tracked) return;
    tracked.delete(id);
    if (tracked.size === 0) unresolvedTombstonesByRecipient.delete(recipientId);
  }

  function beginArchiveGuard(agentId: string): () => void {
    archivingFence.set(agentId, (archivingFence.get(agentId) ?? 0) + 1);
    let released = false;
    return () => {
      if (released) return;
      released = true;
      const next = (archivingFence.get(agentId) ?? 1) - 1;
      if (next > 0) {
        archivingFence.set(agentId, next);
        return;
      }
      archivingFence.delete(agentId);
      const waiters = fenceWaiters.get(agentId);
      if (waiters) {
        fenceWaiters.delete(agentId);
        for (const wake of waiters) wake();
      }
    };
  }

  async function waitForArchiveFence(agentId: string): Promise<boolean> {
    let waited = false;
    while ((archivingFence.get(agentId) ?? 0) > 0) {
      waited = true;
      await new Promise<void>((resolve) => {
        const list = fenceWaiters.get(agentId) ?? [];
        list.push(resolve);
        fenceWaiters.set(agentId, list);
      });
    }
    return waited;
  }

  async function drainPendingSaves(agentId: string): Promise<void> {
    while (true) {
      const pending = pendingSaves.get(agentId);
      if (!pending || pending.size === 0) return;
      await Promise.allSettled(Array.from(pending));
    }
  }

  function trackPendingSave(agentId: string, savePromise: Promise<void>): void {
    const set = pendingSaves.get(agentId) ?? new Set<Promise<void>>();
    set.add(savePromise);
    pendingSaves.set(agentId, set);
    void savePromise
      .finally(() => {
        set.delete(savePromise);
        if (set.size === 0 && pendingSaves.get(agentId) === set) {
          pendingSaves.delete(agentId);
        }
      })
      .catch(() => undefined);
  }
  const releasing = new Map<string, Promise<void>>();
  const pendingPromotions = new Set<string>();
  const activePromotions = new Map<string, string>();
  /** Settled receipts retained while `recordDelivered` + `store.remove` finish asynchronously. */
  const completingReceipts = new Map<
    string,
    { fingerprint: string | undefined; receipt: AgentMessageReceipt }
  >();
  /** Active bounded-wait timers cancelled immediately when delivery closes. */
  const cancelPendingWaits = new Set<() => void>();
  /** Store writes that no caller awaits. Shutdown waits for them. */
  const writes = new Set<Promise<void>>();
  const changeListeners = new Set<(recipientId: string) => void>();
  const enqueuedListeners = new Set<Parameters<AgentMessageDelivery["onEnqueued"]>[0]>();
  const withdrawnListeners = new Set<Parameters<AgentMessageDelivery["onWithdrawn"]>[0]>();
  let closed = false;
  let closing: Promise<void> | undefined;

  const isRunning = (recipientId: string): boolean =>
    Boolean(dependencies.isRunning?.(recipientId));
  const isProviderFailed = (recipientId: string): boolean =>
    Boolean(dependencies.isProviderFailed?.(recipientId));
  const isCompacting = (recipientId: string): boolean =>
    Boolean(dependencies.isCompacting?.(recipientId));
  const isBusy = (recipientId: string): boolean =>
    isRunning(recipientId) || isCompacting(recipientId);
  const canSteer = (recipientId: string): boolean =>
    dependencies.canSteer ? dependencies.canSteer(recipientId) : true;
  const isHeld = (recipientId: string): boolean => {
    const inbox = inboxes.get(recipientId);
    return Boolean(
      inbox &&
      (inbox.phase === "held" ||
        (inbox.messages.length > 0 && inbox.messages.every((message) => message.held))),
    );
  };
  const pendingPermissionsCount = (recipientId: string): number => {
    if (dependencies.pendingPermissionsCount) {
      return dependencies.pendingPermissionsCount(recipientId);
    }
    return dependencies.hasPendingPermission?.(recipientId) ? 1 : 0;
  };
  const recipientReadiness = (recipientId: string, nowMs = currentTimeMs()) =>
    evaluateAgentQueueReadiness({
      isRunning: isRunning(recipientId),
      isCompacting: Boolean(dependencies.isCompacting?.(recipientId)),
      canSteer: canSteer(recipientId),
      pendingPermissionsCount: pendingPermissionsCount(recipientId),
      labels: dependencies.getAgentLabels?.(recipientId),
      nowMs,
    });

  function hasRemoteSourceServerId(source: AgentPromptSource | null): boolean {
    return Boolean(source && "serverId" in source && source.serverId);
  }

  function softSteerDueAtMs(message: Admitted): number | null {
    if (!isQueued(message) || message.held || message.retryCoolingDown || message.urgency !== null)
      return null;
    if (!message.source || message.providerSwitch || message.sessionMode !== undefined) return null;
    if (message.source.kind === "change-request-update") return null;
    if (
      message.source.kind === "agent-message" &&
      !message.source.serverId &&
      isExternalReviewLabels(dependencies.getAgentLabels?.(message.source.agentId))
    ) {
      return null;
    }
    const baseDueMs = computeSteerEligibleAtMs({
      enqueuedAt: message.enqueuedAtMs,
      deliveryClass: message.deliveryClass,
      maxQueueWaitMs: message.maxQueueWaitMs,
      originTransport: message.originTransport,
      hasSource: true,
      hasRemoteServerId: hasRemoteSourceServerId(message.source),
      isChangeRequestUpdate: false,
    });
    if (baseDueMs === null) return null;
    return Math.max(baseDueMs, message.softSteerRetryAfterMs ?? 0);
  }

  function collectAgedSoftSteerBatch(
    recipientId: string,
    messages: Admitted[],
    nowMs: number,
  ): Admitted[] {
    let aged: Admitted[] | null = null;
    for (const message of messages) {
      if (!isQueued(message) || message.held) continue;
      if (message.providerSwitch || message.sessionMode !== undefined) break;
      const dueAtMs = softSteerDueAtMs(message);
      if (dueAtMs !== null && dueAtMs <= nowMs) {
        if (aged === null) {
          if (recipientReadiness(recipientId, nowMs).readiness.steerBlockedReason !== null) {
            return [];
          }
          aged = [];
        }
        aged.push(message);
      }
    }
    return aged ?? [];
  }

  /** The mode group that leaves next. Later groups stay queued for the turn ends that follow. */
  const headGroup = (messages: Admitted[]): Admitted[] =>
    modeGroups(messages.filter((message) => isQueued(message) && !message.held))[0] ?? [];

  /** Guarded steers keep the current provider and mode; switches and mode changes wait for idle. */
  const canSteerDeferred = (recipientId: string, group: Admitted[]): boolean =>
    group.length > 0 &&
    !group.some((message) => message.sessionMode || message.providerSwitch) &&
    Boolean(dependencies.canSteerDeferredTurn?.(recipientId));

  function noteUnclearedIds(recipientId: string, ids: Iterable<string>): void {
    const existing = unclearedIds.get(recipientId) ?? new Set<string>();
    for (const id of ids) existing.add(id);
    if (existing.size) unclearedIds.set(recipientId, existing);
  }

  function report(error: unknown, recipientId: string, messageIds: readonly string[] = []): void {
    dependencies.onError(error, { recipientId, messageIds });
  }

  function changed(recipientId: string): void {
    for (const listener of changeListeners) listener(recipientId);
  }

  function announceEnqueued(
    recipientId: string,
    id: string,
    source: AgentPromptSource | null,
  ): void {
    for (const listener of enqueuedListeners)
      try {
        listener({ recipientId, id, source });
      } catch (error) {
        report(error, recipientId, [id]);
      }
  }

  async function announceWithdrawn(
    recipientId: string,
    id: string,
    reason: AgentMessageRemovalReason,
    source: AgentPromptSource | null,
    options?: { actorAgentId?: string; alreadyAnnounced?: boolean; recipientTitle?: string | null },
  ): Promise<void> {
    for (const listener of withdrawnListeners)
      try {
        await listener({
          recipientId,
          ...(options?.recipientTitle !== undefined
            ? { recipientTitle: options.recipientTitle }
            : {}),
          id,
          reason,
          source,
          ...(options?.actorAgentId ? { actorAgentId: options.actorAgentId } : {}),
          ...(options?.alreadyAnnounced ? { alreadyAnnounced: true } : {}),
        });
      } catch (error) {
        report(error, recipientId, [id]);
      }
  }

  /** A store write whose failure is reported. The queue in memory carries on without it. */
  function write(
    operation: Promise<unknown>,
    recipientId: string,
    messageIds: readonly string[] = [],
  ): Promise<void> {
    const written = operation.then(
      () => changed(recipientId),
      (error) => report(error, recipientId, messageIds),
    );
    writes.add(written);
    void written.then(() => writes.delete(written));
    return written;
  }

  /** Tells whether a Stop has reached the recipient since this call. */
  function watchForStop(inbox: Inbox): () => boolean {
    const seen = inbox.stops;
    return () => inbox.stops !== seen;
  }

  function requestFor(
    recipientId: string,
    batch: Ready[],
    stopped: () => boolean,
    options: {
      idleOnly: boolean;
      activeTurnBehavior?: QueuedMessageUrgency;
      allowReplace?: boolean;
      softSteer?: boolean;
    },
  ): DispatchRequest {
    const { idleOnly, activeTurnBehavior, allowReplace = false, softSteer = false } = options;
    const messages = messagesOf(batch);
    const resolvedBehavior = softSteer
      ? "steer"
      : (activeTurnBehavior ??
        (messages.some((message) => message.urgency === "interrupt") ? "interrupt" : "steer"));
    return {
      recipientId,
      idleOnly,
      steerOnly: softSteer,
      admit() {
        if (messages.some(isWithdrawn) || stopped() || isProviderFailed(recipientId)) return false;
        for (const message of messages) message.state = "claimed";
        return true;
      },
      messageIds: idsOf(messages),
      prompt: formatBatch(batch),
      uploadedImages: uploadedImagesOf(batch),
      uploadedImagesByMessageId: uploadedImagesByMessageIdOf(batch),
      authorsByMessageId: authorsByMessageIdOf(batch),
      caller: resolveBatchCaller(messages.map((message) => message.author)),
      // A batch that waited for the turn to end is dispatched idle-only, so it never steers.
      activeTurnBehavior: resolvedBehavior,
      // Cooperative soft steers never replace or interrupt an active turn.
      replaceRunning: !softSteer && !idleOnly && (resolvedBehavior === "interrupt" || allowReplace),
      // Every message in a batch belongs to one compatible mode group.
      sessionMode: messages.findLast((message) => message.sessionMode)?.sessionMode,
      providerSwitch: messages[0]?.providerSwitch,
      clearPendingPermissions: softSteer
        ? false
        : messages.some((message) => message.clearPendingPermissions),
      unarchive: messages.some((message) => message.unarchive),
    };
  }

  function resolveBatchCaller(senders: readonly (QueuedMessageSender | undefined)[]): DaemonCaller {
    const resolveSenderAccount = dependencies.resolveSenderAccount;
    if (senders.length === 0) {
      return SYSTEM_PLUGIN_CALLER;
    }
    const resolveOne = (sender: QueuedMessageSender | undefined): DaemonCaller => {
      if (!sender) {
        return SYSTEM_PLUGIN_CALLER;
      }
      const account =
        (sender.service ? resolveBuiltinServiceAccount(sender.accountId) : null) ??
        resolveSenderAccount?.(sender) ??
        null;
      if (!account) {
        return SYSTEM_PLUGIN_CALLER;
      }
      return { account, origin: sender.origin ?? EMPTY_PLUGIN_ORIGIN };
    };
    let merged = resolveOne(senders[0]);
    for (let index = 1; index < senders.length; index += 1) {
      merged = intersectDaemonCallers(merged, resolveOne(senders[index]));
    }
    return merged;
  }

  function clearCap(inbox: Inbox): void {
    inbox.cancelCap?.();
    inbox.cancelCap = null;
  }

  function clearSoftSteerTimer(inbox: Inbox): void {
    inbox.cancelSoftSteerTimer?.();
    inbox.cancelSoftSteerTimer = null;
  }

  function clearRetryTimer(inbox: Inbox): void {
    inbox.cancelRetryTimer?.();
    inbox.cancelRetryTimer = null;
  }

  function scheduleDispatchRetry(recipientId: string, inbox: Inbox, delayMs: number): boolean {
    clearRetryTimer(inbox);
    if (closed || inbox.phase === "held" || inbox.restoring) return false;
    const boundedDelay = Math.max(0, Math.min(delayMs, MAX_TIMER_DELAY_MS));
    inbox.cancelRetryTimer = schedule(boundedDelay, () => {
      inbox.cancelRetryTimer = null;
      for (const message of inbox.messages) {
        message.retryCoolingDown = false;
      }
      attempt(recipientId);
    });
    return true;
  }

  function scheduleSoftSteer(recipientId: string, inbox: Inbox): void {
    clearSoftSteerTimer(inbox);
    if (closed || inbox.phase === "held" || inbox.restoring) return;
    if (!isRunning(recipientId)) return;
    let earliestDueAtMs: number | null = null;
    for (const message of inbox.messages) {
      if (!isQueued(message) || message.held) continue;
      if (message.providerSwitch || message.sessionMode !== undefined) break;
      const dueAtMs = softSteerDueAtMs(message);
      if (dueAtMs === null) continue;
      if (earliestDueAtMs === null || dueAtMs < earliestDueAtMs) {
        earliestDueAtMs = dueAtMs;
      }
    }
    if (earliestDueAtMs === null) return;
    const nowMs = currentTimeMs();
    const evaluated = recipientReadiness(recipientId, nowMs);
    let wakeAtMs = earliestDueAtMs;
    if (evaluated.readiness.steerBlockedReason !== null) {
      if (
        evaluated.readiness.steerBlockedReason === "nosteer_until" &&
        evaluated.nosteerExpiresAtMs !== null
      ) {
        wakeAtMs = Math.max(earliestDueAtMs, evaluated.nosteerExpiresAtMs);
      } else {
        return;
      }
    }
    const delayMs = wakeAtMs - nowMs;
    if (delayMs > 0) {
      inbox.cancelSoftSteerTimer = schedule(Math.min(delayMs, MAX_TIMER_DELAY_MS), () =>
        attempt(recipientId),
      );
    }
  }

  function retire(recipientId: string, inbox: Inbox): void {
    inbox.cancelTimer();
    clearCap(inbox);
    clearSoftSteerTimer(inbox);
    clearRetryTimer(inbox);
    clearDeferredTerminalWait(recipientId);
    if (inboxes.get(recipientId) === inbox) inboxes.delete(recipientId);
  }

  /** The message reached its end: delivered, failed, or withdrawn. */
  function settle(message: Admitted, state: "claimed" | "rejected" | "withdrawn"): void {
    message.state = state;
    const inbox = inboxes.get(message.recipientId);
    const index = inbox?.messages.indexOf(message) ?? -1;
    if (!inbox || index < 0) return;
    inbox.messages.splice(index, 1);
    if (!inbox.messages.length) retire(message.recipientId, inbox);
    else if (inbox.messages.every((entry) => entry.held)) {
      inbox.cancelTimer();
      clearCap(inbox);
      clearSoftSteerTimer(inbox);
      clearRetryTimer(inbox);
      inbox.phase = "held";
    }
    notifyIfFollowUpCleared(message.recipientId);
  }

  interface CompletionContext {
    activeTurnBehavior?: AgentMessageBehavior;
    interruptedRunningTurn: boolean;
  }

  function claim(
    message: Admitted,
    disposition: PromptDispatchDisposition,
    completion: CompletionContext,
  ): DispatchedAgentMessageReceipt | null {
    if (isWithdrawn(message)) return null;
    const receipt = dispatchedReceiptFor(message, disposition, completion);
    message.receipt = receipt;
    settle(message, "claimed");
    try {
      message.onDispatch?.(disposition);
    } catch (error) {
      report(error, message.recipientId, [message.id]);
    }
    message.resolve(disposition);
    return receipt;
  }

  function fail(message: Admitted, error: unknown): void {
    if (isWithdrawn(message)) return;
    settle(message, "rejected");
    message.reject(error);
  }

  function withdrawFromInbox(
    message: Admitted,
    error = new DOMException("Agent message withdrawn", "AbortError"),
  ): void {
    settle(message, "withdrawn");
    message.reject(error instanceof AgentMessageWithdrawnError ? error : error);
  }

  async function withdrawArchived(
    recipientId: string,
    messages: Admitted[],
    error: ArchivedAgentMessageError,
  ): Promise<void> {
    const withdrawn = messages.filter((message) => !isWithdrawn(message));
    const ids = idsOf(withdrawn);
    if (!ids.length) return;
    const removed = write(store.remove(recipientId, ids), recipientId, ids);
    for (const message of withdrawn) withdrawFromInbox(message, error);
    await removed;
    for (const message of withdrawn)
      await announceWithdrawn(recipientId, message.id, "archived", message.source);
  }

  /** The provider may receive these from here on. Returns the ones that are still saved. */
  async function markDispatching(recipientId: string, batch: Ready[]): Promise<Ready[]> {
    if (!batch.length) return [];
    const requested = idsOf(messagesOf(batch));
    try {
      const marked = await store.markDispatching(recipientId, requested, new Date().toISOString());
      changed(recipientId);
      const ids = new Set(marked.map((record) => record.id));
      return batch.filter(({ message }) => ids.has(message.id));
    } catch (error) {
      // Unsaved, nothing goes to the provider. The messages stay queued.
      report(error, recipientId, requested);
      return [];
    }
  }

  function adoptMigratedRecord(
    predecessorAgentId: string,
    targetAgentId: string,
    record: PersistedQueuedMessage,
    predInbox: Inbox | undefined,
    targetInbox: Inbox,
    targetIds: Set<string>,
    hopDelta: number,
  ): boolean {
    const existingIdx = predInbox?.messages.findIndex((entry) => entry.id === record.id) ?? -1;
    if (predInbox && existingIdx >= 0) {
      const [movedItem] = predInbox.messages.splice(existingIdx, 1) as [Admitted];
      const origFrom = movedItem.forwarding?.forwardedFromAgentId ?? predecessorAgentId;
      const prevHops = movedItem.forwarding?.hopCount ?? 0;
      movedItem.recipientId = targetAgentId;
      movedItem.held = false;
      movedItem.retryCoolingDown = false;
      movedItem.persisted = true;
      movedItem.forwarding = {
        resolvedAgentId: targetAgentId,
        forwardedFromAgentId: origFrom,
        hopCount: prevHops + hopDelta,
      };
      movedItem.receipt = withForwarding(movedItem, movedItem.receipt);
      if (targetIds.has(movedItem.id)) return false;
      targetInbox.messages.push(movedItem);
      targetIds.add(movedItem.id);
      return true;
    }
    if (targetIds.has(record.id)) return false;
    const { seq: _seq, state: _state, dispatchAttemptedAt: _at, ...content } = record;
    const item = createAdmitted(
      { ...content, recipientId: targetAgentId },
      { urgency: record.urgency, held: false, requestedBehavior: record.urgency ?? "queue" },
      receiptFor(targetAgentId, record.urgency ?? "queue", record.source),
    );
    item.persisted = true;
    item.forwarding = {
      resolvedAgentId: targetAgentId,
      forwardedFromAgentId: predecessorAgentId,
      hopCount: hopDelta,
    };
    item.receipt = withForwarding(item, item.receipt);
    targetInbox.messages.push(item);
    targetIds.add(item.id);
    return true;
  }

  function reconcileDeduplicatedRecord(
    predecessorAgentId: string,
    predInbox: Inbox | undefined,
    targetInbox: Inbox,
    id: string,
  ): boolean {
    const existingIdx = predInbox?.messages.findIndex((entry) => entry.id === id) ?? -1;
    if (!predInbox || existingIdx < 0) return false;
    const [dupItem] = predInbox.messages.splice(existingIdx, 1) as [Admitted];
    const targetItem = targetInbox.messages.find((entry) => entry.id === id);
    if (targetItem) {
      void targetItem.receipt.dispatched.then(
        (disposition) => {
          try {
            dupItem.onDispatch?.(disposition);
          } catch (error) {
            report(error, predecessorAgentId, [dupItem.id]);
          }
          dupItem.resolve(disposition);
          return undefined;
        },
        (error) => {
          dupItem.reject(error);
          return undefined;
        },
      );
      return true;
    }
    try {
      dupItem.onDispatch?.("turn_started");
    } catch (error) {
      report(error, predecessorAgentId, [dupItem.id]);
    }
    dupItem.resolve("turn_started");
    return true;
  }

  function moveMigratedRecordsToInbox(
    predecessorAgentId: string,
    targetAgentId: string,
    migratedRecords: readonly PersistedQueuedMessage[],
    deduplicatedIds: readonly string[] = [],
  ): void {
    if (
      predecessorAgentId === targetAgentId ||
      (migratedRecords.length === 0 && deduplicatedIds.length === 0)
    ) {
      return;
    }
    const hopDelta = Math.max(1, resolveHandoffTargetSync(predecessorAgentId).hopCount);
    const predInbox = inboxes.get(predecessorAgentId);
    const targetInbox = inboxes.get(targetAgentId) ?? emptyInbox();
    const targetIds = new Set(targetInbox.messages.map((entry) => entry.id));
    let movedAny = false;
    let dedupedAny = false;
    for (const record of migratedRecords) {
      if (
        adoptMigratedRecord(
          predecessorAgentId,
          targetAgentId,
          record,
          predInbox,
          targetInbox,
          targetIds,
          hopDelta,
        )
      ) {
        movedAny = true;
      }
    }
    for (const id of deduplicatedIds) {
      if (reconcileDeduplicatedRecord(predecessorAgentId, predInbox, targetInbox, id)) {
        dedupedAny = true;
      }
    }
    if (predInbox && predInbox.messages.length === 0) {
      retire(predecessorAgentId, predInbox);
    }
    notifyIfFollowUpCleared(predecessorAgentId);
    if (dedupedAny && !movedAny) {
      changed(predecessorAgentId);
      return;
    }
    if (!movedAny) return;
    inboxes.set(targetAgentId, targetInbox);
    targetInbox.phase = "waiting";
    changed(predecessorAgentId);
    changed(targetAgentId);
    if (!closed && !targetInbox.restoring) {
      attempt(targetAgentId);
      scheduleSoftSteer(targetAgentId, targetInbox);
    }
  }

  function relocateRedirectedItem(
    item: Admitted,
    fromRecipientId: string,
    toRecipientId: string,
    hopDelta: number,
    options?: { skipAttempt?: boolean },
  ): "attached_existing" | "relocated" {
    if (fromRecipientId === toRecipientId) return "relocated";
    const fromInbox = inboxes.get(fromRecipientId);
    const idx = fromInbox?.messages.indexOf(item) ?? -1;
    if (fromInbox && idx >= 0) {
      fromInbox.messages.splice(idx, 1);
      if (fromInbox.messages.length === 0) {
        retire(fromRecipientId, fromInbox);
      }
    }
    const origFrom = item.forwarding?.forwardedFromAgentId ?? fromRecipientId;
    const totalHops = (item.forwarding?.hopCount ?? 0) + Math.max(1, hopDelta);
    item.recipientId = toRecipientId;
    item.held = false;
    item.retryCoolingDown = false;
    item.forwarding = {
      resolvedAgentId: toRecipientId,
      forwardedFromAgentId: origFrom,
      hopCount: totalHops,
    };
    item.receipt = withForwarding(item, item.receipt);
    const targetInbox = inboxes.get(toRecipientId) ?? emptyInbox();
    const existingTarget = targetInbox.messages.find((entry) => entry.id === item.id);
    if (existingTarget) {
      void existingTarget.receipt.dispatched.then(
        (disposition) => {
          try {
            item.onDispatch?.(disposition);
          } catch (error) {
            report(error, fromRecipientId, [item.id]);
          }
          item.resolve(disposition);
          return undefined;
        },
        (error) => {
          item.reject(error);
          return undefined;
        },
      );
      notifyIfFollowUpCleared(fromRecipientId);
      changed(fromRecipientId);
      return "attached_existing";
    }
    targetInbox.messages.push(item);
    inboxes.set(toRecipientId, targetInbox);
    targetInbox.phase = "waiting";
    notifyIfFollowUpCleared(fromRecipientId);
    changed(fromRecipientId);
    changed(toRecipientId);
    if (!closed && !targetInbox.restoring) {
      if (!options?.skipAttempt) attempt(toRecipientId);
      scheduleSoftSteer(toRecipientId, targetInbox);
    }
    return "relocated";
  }

  function resolveHandoffChainSync(startAgentId: string): {
    resolvedAgentId: string;
    hopCount: number;
    chain: string[];
  } {
    const visited = new Set<string>([startAgentId]);
    const chain = [startAgentId];
    let current = startAgentId;
    let hopCount = 0;
    while (hopCount < MAX_HANDOFF_HOPS) {
      const next = handoffLinks.get(current);
      if (!next || visited.has(next)) break;
      visited.add(next);
      chain.push(next);
      current = next;
      hopCount += 1;
    }
    return { resolvedAgentId: current, hopCount, chain };
  }

  function resolveHandoffTargetSync(startAgentId: string): {
    resolvedAgentId: string;
    hopCount: number;
  } {
    const { resolvedAgentId, hopCount } = resolveHandoffChainSync(startAgentId);
    return { resolvedAgentId, hopCount };
  }

  async function countUndelivered(agentId: string, filter?: ReadonlySet<string>): Promise<number> {
    const ids = new Set<string>();
    for (const record of await store.listByRecipient(agentId)) {
      if (!filter || filter.has(record.id)) ids.add(record.id);
    }
    for (const message of inboxes.get(agentId)?.messages ?? []) {
      if (!filter || filter.has(message.id)) ids.add(message.id);
    }
    return ids.size;
  }

  async function isRecipientActiveAndUnfenced(agentId: string): Promise<boolean> {
    const status = (await dependencies.recipientStatus?.(agentId)) ?? {
      status: "active" as const,
    };
    return status.status === "active" && (archivingFence.get(agentId) ?? 0) === 0;
  }

  function runTrackedStoreMigration(
    predecessorAgentId: string,
    expectedTargetAgentId: string,
    options?: {
      skipConflicts?: boolean;
      skipIds?: readonly string[];
      routeAgentIds?: readonly string[];
    },
  ): Promise<{
    targetAgentId: string;
    migratedRecords: PersistedQueuedMessage[];
    deduplicatedIds: string[];
    conflictedIds: string[];
  } | null> {
    const routeIds = options?.routeAgentIds ?? [
      ...resolveHandoffChainSync(predecessorAgentId).chain.slice(1),
      expectedTargetAgentId,
    ];
    const skipIds = mergeUnresolvedSkipIdsForRoute(routeIds, options?.skipIds);
    const promise = store
      .migrateQueuedForBoundPredecessor(predecessorAgentId, {
        ...(options?.skipConflicts !== undefined ? { skipConflicts: options.skipConflicts } : {}),
        ...(skipIds ? { skipIds } : {}),
        expectedTargetAgentId,
      })
      .then((migrated) => {
        if (migrated?.conflictedIds.length) {
          report(
            new Error("handoff_migration_fingerprint_conflict"),
            predecessorAgentId,
            migrated.conflictedIds,
          );
        }
        if (
          migrated &&
          (migrated.migratedRecords.length > 0 || migrated.deduplicatedIds.length > 0)
        ) {
          moveMigratedRecordsToInbox(
            predecessorAgentId,
            migrated.targetAgentId,
            migrated.migratedRecords,
            migrated.deduplicatedIds,
          );
        }
        return migrated;
      });
    trackPendingSave(
      expectedTargetAgentId,
      promise.then(
        () => undefined,
        () => undefined,
      ),
    );
    return promise;
  }

  async function syncHandoffChainFromStore(recipientId: string): Promise<void> {
    const storeTarget = await store.resolveHandoffTarget(recipientId).catch(() => null);
    if (!storeTarget) return;
    for (let i = 0; i < storeTarget.chain.length - 1; i += 1) {
      handoffLinks.set(storeTarget.chain[i]!, storeTarget.chain[i + 1]!);
    }
  }

  function scheduleDeferredPredecessorMigrations(agentId: string): void {
    const queue: Array<{ id: string; depth: number }> = [{ id: agentId, depth: 0 }];
    const seen = new Set<string>([agentId]);
    while (queue.length > 0) {
      const current = queue.shift()!;
      if (current.depth >= MAX_HANDOFF_HOPS) continue;
      for (const [predId, succId] of handoffLinks) {
        if (succId !== current.id || seen.has(predId)) continue;
        seen.add(predId);
        queue.push({ id: predId, depth: current.depth + 1 });
        if ((inboxes.get(predId)?.messages.length ?? 0) > 0) {
          run(predId, async () => {
            await migrateDeferredBoundInbox(predId);
          });
        }
      }
    }
  }

  function clearDeferredTerminalWait(recipientId: string): void {
    const previousTerminal = deferredTerminalByPredecessor.get(recipientId);
    if (!previousTerminal) return;
    deferredTerminalByPredecessor.delete(recipientId);
    const waiters = deferredMigrationByTerminal.get(previousTerminal);
    if (!waiters) return;
    waiters.delete(recipientId);
    if (waiters.size === 0) deferredMigrationByTerminal.delete(previousTerminal);
  }

  function noteDeferredTerminalWait(recipientId: string, terminalId: string): void {
    if (closed || deferredTerminalByPredecessor.get(recipientId) === terminalId) return;
    clearDeferredTerminalWait(recipientId);
    deferredTerminalByPredecessor.set(recipientId, terminalId);
    const waiters = deferredMigrationByTerminal.get(terminalId) ?? new Set<string>();
    waiters.add(recipientId);
    deferredMigrationByTerminal.set(terminalId, waiters);
  }

  function wakeDeferredMigrationsForTerminal(terminalId: string): void {
    if (closed) return;
    const waiters = deferredMigrationByTerminal.get(terminalId);
    if (!waiters?.size) return;
    for (const predId of Array.from(waiters)) {
      clearDeferredTerminalWait(predId);
      if (!handoffLinks.has(predId)) continue;
      if ((inboxes.get(predId)?.messages.length ?? 0) === 0) continue;
      run(predId, async () => {
        await migrateDeferredBoundInbox(predId);
      });
    }
  }

  function scheduleBoundMigrationAfterFence(recipientId: string, terminalId: string): void {
    if (closed || pendingBoundFenceRetries.has(recipientId)) return;
    pendingBoundFenceRetries.add(recipientId);
    void waitForArchiveFence(terminalId)
      .then(() => {
        pendingBoundFenceRetries.delete(recipientId);
        if (closed || !handoffLinks.has(recipientId)) return undefined;
        const inbox = inboxes.get(recipientId);
        if (!inbox || inbox.messages.length === 0) return undefined;
        run(recipientId, async () => {
          await migrateDeferredBoundInbox(recipientId);
        });
        return undefined;
      })
      .catch(() => {
        pendingBoundFenceRetries.delete(recipientId);
      });
  }

  function deferInactiveTerminal(
    recipientId: string,
    terminalId: string,
    attemptIndex: number,
    epochBefore: number,
  ): "retry" | "done" {
    if (
      attemptIndex < MAX_HANDOFF_HOPS &&
      (reactivationEpochByTerminal.get(terminalId) ?? 0) !== epochBefore
    ) {
      return "retry";
    }
    noteDeferredTerminalWait(recipientId, terminalId);
    return "done";
  }

  async function migrateDeferredBoundInbox(
    recipientId: string,
    ids: readonly string[] = [],
  ): Promise<boolean> {
    for (let attemptIndex = 0; attemptIndex <= MAX_HANDOFF_HOPS; attemptIndex += 1) {
      clearDeferredTerminalWait(recipientId);
      const route = resolveHandoffChainSync(recipientId);
      const terminalId = route.resolvedAgentId;
      if (terminalId === recipientId) return false;
      if ((archivingFence.get(terminalId) ?? 0) > 0) {
        scheduleBoundMigrationAfterFence(recipientId, terminalId);
        return true;
      }
      try {
        const epochBefore = reactivationEpochByTerminal.get(terminalId) ?? 0;
        const active = await isRecipientActiveAndUnfenced(terminalId);
        const latestRoute = resolveHandoffChainSync(recipientId);
        if (latestRoute.resolvedAgentId !== terminalId) continue;
        if ((archivingFence.get(terminalId) ?? 0) > 0) {
          scheduleBoundMigrationAfterFence(recipientId, terminalId);
          return true;
        }
        if (!active) {
          if (deferInactiveTerminal(recipientId, terminalId, attemptIndex, epochBefore) === "retry")
            continue;
          return true;
        }
        await runTrackedStoreMigration(recipientId, terminalId, {
          skipConflicts: true,
          routeAgentIds: latestRoute.chain.slice(1),
        });
        return true;
      } catch (error) {
        if (error instanceof Error && error.message === "handoff_migration_target_changed") {
          await syncHandoffChainFromStore(recipientId);
          continue;
        }
        report(error, recipientId, ids);
        return true;
      }
    }
    return true;
  }

  /** A dispatch that did not happen leaves its messages queued, each still in its place. */
  async function handBack(recipientId: string, messages: Admitted[]): Promise<void> {
    if (!messages.length) return;
    const ids = idsOf(messages);
    const reverted = write(store.revertDispatching(recipientId, ids), recipientId, ids);
    for (const message of messages) if (message.state === "claimed") message.state = "queued";
    await reverted;
    if (handoffLinks.has(recipientId)) {
      await migrateDeferredBoundInbox(recipientId, ids);
    }
  }

  function completionKey(recipientId: string, id: string): string {
    return `${recipientId}\0${id}`;
  }

  function withForwarding<R extends AgentMessageReceipt>(item: Admitted, receipt: R): R {
    if (!item.forwarding || item.forwarding.hopCount <= 0) return receipt;
    return {
      ...receipt,
      resolvedAgentId: item.forwarding.resolvedAgentId,
      forwardedFromAgentId: item.forwarding.forwardedFromAgentId,
      hopCount: item.forwarding.hopCount,
    };
  }

  function dispatchedReceiptFor(
    message: Admitted,
    disposition: PromptDispatchDisposition,
    completion: CompletionContext,
  ): DispatchedAgentMessageReceipt {
    const activeTurnBehavior: AgentMessageBehavior =
      disposition === "steered"
        ? "steer"
        : (completion.activeTurnBehavior ?? message.urgency ?? message.requestedBehavior);
    return withForwarding(message, {
      status: "dispatched",
      disposition,
      messageId: message.id,
      activeTurnBehavior,
      guidance: describeAgentMessage({
        status: "dispatched",
        disposition,
        activeTurnBehavior,
        interruptedRunningTurn: completion.interruptedRunningTurn,
      }),
      dispatched: message.receipt.dispatched,
    });
  }

  function describeQueuedMessage(
    recipientId: string,
    source: AgentPromptSource | null,
    options: { reason: QueuedMessageReason; activeTurnBehavior: AgentMessageBehavior },
  ): Pick<AgentMessageReceipt, "activeTurnBehavior" | "guidance"> {
    return {
      activeTurnBehavior: options.activeTurnBehavior,
      guidance: describeAgentMessage({
        status: "queued",
        reason: options.reason,
        activeTurnBehavior: options.activeTurnBehavior,
        running: isBusy(recipientId),
        canSteer: canSteer(recipientId),
        immediateWhenIdle: !source,
      }),
    };
  }

  function resolveEffectiveBehavior(
    recipientId: string,
    requestedBehavior: AgentMessageBehavior,
  ): AgentMessageBehavior {
    if (requestedBehavior === "steer" && isRunning(recipientId) && !canSteer(recipientId)) {
      return "queue";
    }
    return requestedBehavior;
  }

  function queuedReceiptFor(
    message: Admitted,
    options: { reason: QueuedMessageReason; activeTurnBehavior: AgentMessageBehavior },
  ): Extract<AgentMessageReceipt, { status: "queued" }> {
    return withForwarding(message, {
      status: "queued",
      messageId: message.id,
      ...describeQueuedMessage(message.recipientId, message.source, options),
      dispatched: message.receipt.dispatched,
    });
  }

  function overrideQueuedReceipt(
    item: Admitted,
  ): Extract<AgentMessageReceipt, { status: "queued" }> | null {
    const inbox = inboxes.get(item.recipientId);
    if (item.held || inbox?.phase === "held") {
      return queuedReceiptFor(item, { reason: "held", activeTurnBehavior: "queue" });
    }
    if (inbox?.restoring) {
      return queuedReceiptFor(item, { reason: "restoring", activeTurnBehavior: "queue" });
    }
    if (item.steerRefused) {
      return queuedReceiptFor(item, { reason: "steer_refused", activeTurnBehavior: "queue" });
    }
    return null;
  }

  function classifyPostAttemptQueuedReceipt(
    item: Admitted,
    timedOut: boolean,
  ): Extract<AgentMessageReceipt, { status: "queued" }> {
    const override = overrideQueuedReceipt(item);
    if (override) return override;
    if (resolveEffectiveBehavior(item.recipientId, item.requestedBehavior) === "queue") {
      return queuedReceiptFor(item, { reason: "queued", activeTurnBehavior: "queue" });
    }
    if (timedOut) {
      return queuedReceiptFor(item, {
        reason: "dispatch_pending",
        activeTurnBehavior: item.urgency ?? "queue",
      });
    }
    return queuedReceiptFor(item, { reason: "blocked", activeTurnBehavior: "queue" });
  }

  /** The provider admitted these, or already had them. */
  async function complete(
    recipientId: string,
    messages: Admitted[],
    disposition: PromptDispatchDisposition,
    completion: CompletionContext,
  ): Promise<void> {
    if (!messages.length) return;
    const ids = idsOf(messages);
    const completionEntries: Array<{
      key: string;
      entry: { fingerprint: string | undefined; receipt: AgentMessageReceipt };
    }> = [];
    for (const message of messages) {
      const receipt = claim(message, disposition, completion);
      if (!receipt) continue;
      const key = completionKey(recipientId, message.id);
      const entry = { fingerprint: message.fingerprint, receipt };
      completingReceipts.set(key, entry);
      completionEntries.push({ key, entry });
    }
    // The record goes only after the delivery is recorded elsewhere, so a retry finds one of them.
    const removed = write(
      recordDelivered(messages).then(() => store.remove(recipientId, ids)),
      recipientId,
      ids,
    );
    void removed.finally(() => {
      for (const { key, entry } of completionEntries) {
        if (completingReceipts.get(key) === entry) completingReceipts.delete(key);
      }
    });
    await removed;
  }

  async function recordDelivered(messages: Admitted[]): Promise<void> {
    for (const message of messages)
      try {
        await dependencies.onDelivered?.(message);
      } catch (error) {
        report(error, message.recipientId, [message.id]);
      }
  }

  /** These can never be delivered. They leave the queue so later messages are not stuck. */
  async function discard(
    recipientId: string,
    messages: Admitted[],
    error: unknown,
    options: { reportError?: boolean } = {},
  ): Promise<void> {
    const ids = idsOf(messages);
    const removed = write(store.remove(recipientId, ids), recipientId, ids);
    for (const message of messages) fail(message, error);
    if (options.reportError !== false) report(error, recipientId, ids);
    await removed;
  }

  /** The saved messages of a batch that are still queued, as the prompts they become. */
  async function prepare(recipientId: string, batch: Admitted[]): Promise<Ready[]> {
    await Promise.allSettled(batch.map((message) => message.saved));
    const ready: Ready[] = [];
    for (const message of batch.filter(isQueued)) {
      try {
        const resolved = await resolveAgentPrompt({
          paseoHome: dependencies.paseoHome,
          text: message.text,
          attachments: message.attachments,
        });
        ready.push({ message, resolved });
      } catch (error) {
        await discard(recipientId, [message], error);
      }
    }
    return ready.filter(({ message }) => isQueued(message));
  }

  /** One operation per recipient at a time, whether the queue or a person started it. */
  function run(recipientId: string, operation: () => Promise<void>): void {
    const previous = releasing.get(recipientId) ?? Promise.resolve();
    // An operation reports its own failure. The recipient's next one runs regardless.
    const tracked = previous
      .then(operation)
      .catch(() => undefined)
      .then(() => rest(recipientId));
    releasing.set(recipientId, tracked);
    void tracked.then(() => {
      if (releasing.get(recipientId) === tracked) {
        releasing.delete(recipientId);
        notifyIfFollowUpCleared(recipientId);
      }
      return undefined;
    });
  }

  function hasReadyFollowUp(recipientId: string): boolean {
    const inbox = inboxes.get(recipientId);
    if (closed || !inbox || inbox.phase !== "waiting" || inbox.restoring) return false;
    if (isProviderFailed(recipientId)) return false;
    if (dependencies.hasPendingPermission?.(recipientId) || isCompacting(recipientId)) return false;
    const group = headGroup(inbox.messages);
    return group.length > 0 && !group.some((message) => message.retryCoolingDown);
  }

  function notifyIfFollowUpCleared(recipientId: string): void {
    if (!hasReadyFollowUp(recipientId)) {
      dependencies.onFollowUpCleared?.(recipientId);
    }
  }

  /** After an operation, a waiting queue keeps polling for the turn to end. */
  function rest(recipientId: string): void {
    const inbox = inboxes.get(recipientId);
    if (closed || !inbox || inbox.advancing || isProviderFailed(recipientId)) return;
    if (handoffLinks.has(recipientId)) {
      const terminalId = resolveHandoffTargetSync(recipientId).resolvedAgentId;
      if ((archivingFence.get(terminalId) ?? 0) > 0) {
        scheduleBoundMigrationAfterFence(recipientId, terminalId);
      }
      return;
    }
    if (inbox.phase !== "held" && !inbox.restoring) {
      scheduleSoftSteer(recipientId, inbox);
    }
    if (inbox.phase !== "waiting") return;
    const nextGroup = headGroup(inbox.messages);
    if (nextGroup.some((message) => message.retryCoolingDown)) {
      // Backoff timer owns the next retry; avoid spinning a 2s poll while cooling down.
      return;
    }
    inbox.cancelTimer();
    inbox.cancelTimer = schedule(QUIET_MS, () => attempt(recipientId), "quiet");
  }

  async function clearUrgency(recipientId: string, messages: Admitted[]): Promise<void> {
    if (!messages.length) return;
    for (const message of messages) {
      message.urgency = null;
      message.promoted = false;
    }
    const ids = idsOf(messages);
    await write(store.clearUrgency(recipientId, ids), recipientId, ids);
  }

  async function handleDispatchFailure(
    recipientId: string,
    failedMessages: Admitted[],
    error: unknown,
    stopped: () => boolean,
  ): Promise<void> {
    await clearUrgency(recipientId, failedMessages);
    if (closed || stopped() || isProviderFailed(recipientId)) return;
    // Skip any message that was withdrawn while `clearUrgency` was in flight.
    const active = failedMessages.filter(isQueued);
    if (!active.length) {
      notifyIfFollowUpCleared(recipientId);
      return;
    }
    const retryDelays =
      dependencies.dispatchFailureRetryDelaysMs ?? DEFAULT_DISPATCH_FAILURE_RETRY_DELAYS_MS;
    const exhausted: Admitted[] = [];
    const retryable: Admitted[] = [];
    let nextDelayMs: number | null = null;
    let maxAttempts = 0;
    for (const message of active) {
      message.dispatchFailures += 1;
      if (message.dispatchFailures > retryDelays.length) {
        exhausted.push(message);
        maxAttempts = Math.max(maxAttempts, message.dispatchFailures);
      } else {
        retryable.push(message);
        const delayMs = retryDelays[message.dispatchFailures - 1]!;
        nextDelayMs = nextDelayMs === null ? delayMs : Math.max(nextDelayMs, delayMs);
      }
    }
    if (exhausted.length > 0) {
      await discard(recipientId, exhausted, error, { reportError: false });
      try {
        await dependencies.onDeliveryFailed?.({
          recipientId,
          messages: exhausted.map(({ id, source, text }) => ({ id, source, text })),
          error,
          attempts: maxAttempts,
        });
      } catch (notifyError) {
        report(notifyError, recipientId, idsOf(exhausted));
      }
    }
    if (closed || stopped()) return;
    const liveRetryable = retryable.filter(isQueued);
    const currentInbox = inboxes.get(recipientId);
    if (currentInbox && currentInbox.messages.some((entry) => isQueued(entry) && !entry.held)) {
      currentInbox.phase = "waiting";
      if (
        nextDelayMs !== null &&
        liveRetryable.length > 0 &&
        scheduleDispatchRetry(recipientId, currentInbox, nextDelayMs)
      ) {
        for (const message of liveRetryable) {
          message.retryCoolingDown = true;
        }
      }
    }
    notifyIfFollowUpCleared(recipientId);
  }

  async function handleTurnBusyError(
    recipientId: string,
    messages: Admitted[],
    request: DispatchRequest,
    softSteer: boolean,
  ): Promise<"done"> {
    await handBack(recipientId, messages);
    if (softSteer) {
      const retryAt = currentTimeMs() + SOFT_STEER_BUSY_RETRY_MS;
      for (const message of messages) message.softSteerRetryAfterMs = retryAt;
      return "done";
    }
    // A non-replacing steer that found a busy/non-steering turn drops its urgency so it
    // waits for turn end rather than spinning immediately.
    if (!request.idleOnly && !request.replaceRunning && request.activeTurnBehavior === "steer") {
      for (const message of messages) message.steerRefused = true;
      await clearUrgency(recipientId, messages);
    }
    return "done";
  }

  /** Return `"retry"` to loop with remaining messages, or `"done"` once handled. */
  async function handleDispatchError(input: {
    error: unknown;
    recipientId: string;
    messages: Admitted[];
    request: DispatchRequest;
    softSteer?: boolean;
    stopped: () => boolean;
  }): Promise<"retry" | "done"> {
    const { error, recipientId, messages, request, softSteer = false, stopped } = input;
    if (error instanceof ArchivedAgentMessageError) {
      await withdrawArchived(recipientId, messages, error);
      return "done";
    }
    // A Stop reached the recipient before the provider admitted the prompt.
    if (stopped()) {
      await handBack(recipientId, messages);
      return "done";
    }
    if (isProviderFailed(recipientId)) {
      await handBack(recipientId, messages);
      await clearUrgency(recipientId, messages.filter(isQueued));
      return "done";
    }
    // A withdrawal invalidated this exact prompt, or a steer's turn ended first: try again.
    if (messages.some(isWithdrawn) || error instanceof AgentTurnChangedError) {
      await handBack(recipientId, messages);
      // Cooperative soft steers must re-evaluate readiness and strict FIFO order on the next step
      // instead of retrying directly after a turn change or turn end.
      if (softSteer && error instanceof AgentTurnChangedError) {
        return "done";
      }
      return "retry";
    }
    // Only the messages that asked for the mode can never be delivered. The rest go on.
    if (error instanceof AgentModeUnavailableError) {
      const unavailable = messages.filter((message) => message.sessionMode !== undefined);
      if (unavailable.length) {
        await discard(recipientId, unavailable, error);
        await handBack(
          recipientId,
          messages.filter((message) => message.sessionMode === undefined),
        );
        return "retry";
      }
    }
    if (error instanceof AgentTurnBusyError) {
      return handleTurnBusyError(recipientId, messages, request, softSteer);
    }
    // Shutdown cut this dispatch off. The next start tries it again.
    if (closed) {
      await handBack(recipientId, messages);
      return "done";
    }
    // Transient timeouts, non-fatal RPC failures, and rejected turn starts:
    // never leave any queued prompt held while idle (zero manual up-arrow required).
    // Retry all failed messages (human and non-human) with bounded backoff, then report failure.
    await handBack(recipientId, messages);
    if (closed || stopped() || handoffLinks.has(recipientId)) return "done";
    report(error, recipientId, request.messageIds);
    await handleDispatchFailure(recipientId, messages, error, stopped);
    return "done";
  }

  /** Dispatch one batch. A batch that finds the recipient stopped, or busy when idle-only, stays queued. */
  async function deliver(
    recipientId: string,
    batch: Admitted[],
    stopped: () => boolean,
    options: {
      idleOnly: boolean;
      activeTurnBehavior?: QueuedMessageUrgency;
      allowReplace?: boolean;
      softSteer?: boolean;
      onDispatched?: (ids: readonly string[]) => void;
    },
  ): Promise<void> {
    for (;;) {
      if (handoffLinks.has(recipientId)) {
        await migrateDeferredBoundInbox(recipientId);
        return;
      }
      const owned = batch.filter((message) => message.recipientId === recipientId);
      const prepared = await prepare(recipientId, owned);
      if (!prepared.length || stopped() || closed || isProviderFailed(recipientId)) return;
      const stillOwned = prepared.filter(({ message }) => message.recipientId === recipientId);
      if (!stillOwned.length) return;
      const dispatching = await markDispatching(recipientId, stillOwned);
      if (!dispatching.length) return;
      const messages = messagesOf(dispatching);
      if (stopped() || closed || isProviderFailed(recipientId) || handoffLinks.has(recipientId)) {
        return handBack(recipientId, messages);
      }
      if (messages.some(isWithdrawn)) {
        await handBack(recipientId, messages);
        continue;
      }
      const request = requestFor(recipientId, dispatching, stopped, options);
      try {
        const runningAtDispatch = isRunning(recipientId);
        for (const message of messages) {
          message.beforeDispatch?.();
        }
        const disposition = await dependencies.dispatch(request);
        await complete(recipientId, messages, disposition, {
          activeTurnBehavior: request.activeTurnBehavior,
          interruptedRunningTurn: runningAtDispatch,
        });
        options.onDispatched?.(idsOf(messages));
        return;
      } catch (error) {
        const outcome = await handleDispatchError({
          error,
          recipientId,
          messages,
          request,
          softSteer: options.softSteer,
          stopped,
        });
        if (outcome === "retry") continue;
        return;
      }
    }
  }

  async function isArchivedForOutOfBand(
    recipientId: string,
    request: DispatchRequest,
  ): Promise<boolean> {
    return (
      !request.unarchive &&
      (await dependencies.recipientStatus?.(recipientId))?.status === "archived"
    );
  }

  /** A provider may run a command beside the turn. Each message is offered once, alone. */
  async function offerOutOfBand(
    recipientId: string,
    candidates: Admitted[],
    stopped: () => boolean,
    stillDue: () => boolean = () => true,
    onDispatched?: (ids: readonly string[]) => void,
  ): Promise<void> {
    const tryRunOutOfBand = dependencies.tryRunOutOfBand;
    if (!tryRunOutOfBand) return;
    const due = (): boolean =>
      !closed && !stopped() && !isProviderFailed(recipientId) && stillDue();
    for (const candidate of candidates) {
      if (!due()) return;
      if (handoffLinks.has(recipientId)) {
        await migrateDeferredBoundInbox(recipientId);
        return;
      }
      if (!isOfferable(candidate)) continue;
      const prepared = (await prepare(recipientId, [candidate])).filter(offerable);
      if (!due() || !prepared.length) continue;
      const [ready] = prepared as [Ready];
      const { message } = ready;
      if (!isQueued(message)) continue;
      const request = requestFor(recipientId, [ready], stopped, { idleOnly: true });
      let acceptedByProvider = false;
      let marked = false;
      try {
        // An archived recipient can still have a live session while archive cleanup runs.
        // Leave this candidate for normal dispatch, where a human message can carry it.
        const archived = await isArchivedForOutOfBand(recipientId, request);
        const accepted =
          !archived &&
          (await tryRunOutOfBand(request, async () => {
            acceptedByProvider = true;
            if (isWithdrawn(message) || stopped()) return false;
            if (handoffLinks.has(recipientId)) {
              await migrateDeferredBoundInbox(recipientId, [message.id]);
              return false;
            }
            const dispatching = await markDispatching(recipientId, [ready]);
            if (!dispatching.length) return false;
            marked = true;
            if (handoffLinks.has(recipientId) || !request.admit()) {
              await handBack(recipientId, [message]);
              return false;
            }
            message.beforeDispatch?.();
            return true;
          }));
        if (accepted) {
          await complete(recipientId, [message], "out_of_band", {
            activeTurnBehavior: request.activeTurnBehavior,
            interruptedRunningTurn: isRunning(recipientId),
          });
          onDispatched?.([message.id]);
        } else if (!acceptedByProvider) {
          message.outOfBandDeclined = true;
        }
      } catch (error) {
        if (isWithdrawn(message) || (stopped() && isQueued(message))) {
          if (marked) await handBack(recipientId, [message]);
        } else {
          await discard(recipientId, [message], error);
        }
      }
    }
  }

  /**
   * Dispatch what the latest steer or interrupt releases: it does not jump the queue, so
   * everything admitted before it goes first. The first compatible boundary group runs now
   * (respecting provider switches, conflicting session modes and non-agent commands), and
   * later groups follow as turns end. False when nothing may go into the running turn.
   */
  async function release(
    recipientId: string,
    ahead: Admitted[],
    stopped: () => boolean,
    onDispatched?: (ids: readonly string[]) => void,
  ): Promise<boolean> {
    const last = ahead.findLastIndex(isUrgent);
    if (last < 0) return false;
    const prefix = ahead.slice(0, last + 1).filter((message) => isQueued(message) && !message.held);
    const [first] = prefix;
    if (!first) return false;
    // Only releasing the switch itself replaces the running turn with it.
    if (first.providerSwitch && !isUrgent(first)) return false;
    // Do not jump over a queued provider switch ahead of urgent items.
    const segment = first.providerSwitch ? prefix : beforeSwitch(prefix);
    const behavior: QueuedMessageUrgency = prefix.some((message) => message.urgency === "interrupt")
      ? "interrupt"
      : "steer";
    const sweepsHumanQueued = prefix.some(isDirectUrgent);
    const replaceActiveTurn = behavior === "interrupt" || sweepsHumanQueued;
    const running = isRunning(recipientId);
    // While a turn is running, agent steers and interrupts leave human-queued items untouched.
    // Once idle, release in strict FIFO order so agent steers never overtake waiting human items.
    const released =
      sweepsHumanQueued || !running
        ? segment
        : segment.filter((message) => !isHumanQueued(message));
    const [head] = released;
    if (!head) return false;
    const now = head.providerSwitch ? [head] : (modeGroups(released)[0] ?? []);
    // A non-steering provider keeps agent/finish steer messages queued until turn end rather
    // than interrupting it. Human promotions ("Send now") and interrupts still replace it.
    if (running && behavior === "steer" && !replaceActiveTurn && !canSteer(recipientId)) {
      await clearUrgency(recipientId, released);
      return false;
    }
    // The rest follows when the turn these start ends. Persist the downgrade before dispatching
    // so a daemon restart while the first group runs does not revive consumed urgency.
    const nowIds = new Set(idsOf(now));
    const deferred = prefix.filter((message) => isUrgent(message) && !nowIds.has(message.id));
    await clearUrgency(recipientId, deferred);
    await deliver(recipientId, now, stopped, {
      idleOnly: !replaceActiveTurn && isHumanQueued(head),
      activeTurnBehavior: behavior,
      allowReplace: replaceActiveTurn,
      onDispatched,
    });
    return true;
  }

  /**
   * Move the queue forward: a steer or an interrupt takes it now. A closed window releases
   * when the recipient is idle or can accept a guarded steer into a passive deferred turn.
   * `ahead` is what was admitted before this step got in line; it leaves later messages alone.
   */
  async function advance(
    recipientId: string,
    inbox: Inbox,
    ahead: Admitted[],
    stopped: () => boolean,
    onDispatched?: (ids: readonly string[]) => void,
  ): Promise<void> {
    await Promise.allSettled(ahead.map((message) => message.saved));
    if (stopped() || inbox.restoring || isProviderFailed(recipientId)) return;
    const urgent = ahead.filter(isUrgent);
    if (urgent.length && !isCompacting(recipientId)) {
      // A command the provider runs beside the turn replaces nothing, so it takes nothing along.
      await offerOutOfBand(recipientId, beforeSwitch(urgent), stopped, () => true, onDispatched);
      if (await release(recipientId, ahead, stopped, onDispatched)) return;
    }
    if (inbox.phase !== "held" && !inbox.restoring && isRunning(recipientId)) {
      const aged = collectAgedSoftSteerBatch(recipientId, ahead, currentTimeMs());
      if (aged.length) {
        await deliver(recipientId, aged, stopped, {
          idleOnly: false,
          activeTurnBehavior: "steer",
          allowReplace: false,
          softSteer: true,
          onDispatched,
        });
        return;
      }
    }
    const waiting = (): boolean => inbox.phase === "waiting" && !inbox.restoring;
    if (!waiting()) return;
    const running = (): boolean => waiting() && isRunning(recipientId);
    if (running())
      await offerOutOfBand(recipientId, beforeSwitch(ahead), stopped, running, onDispatched);
    const group = headGroup(ahead);
    if (group.some((message) => message.retryCoolingDown)) return;
    if (
      waiting() &&
      (!isBusy(recipientId) || (!isCompacting(recipientId) && canSteerDeferred(recipientId, group)))
    )
      await deliver(recipientId, group, stopped, { idleOnly: true, onDispatched });
  }

  /**
   * Line up a queue step behind the recipient's current operation, for what is queued now.
   * A Stop voids the steps reserved before it: what they covered waits for the next prompt.
   */
  function lineUp(
    recipientId: string,
    inbox: Inbox,
    hooks?: {
      onStart?: () => void;
      onDispatched?: (ids: readonly string[]) => void;
      onDone?: () => void;
    },
  ): void {
    const ahead = [...inbox.messages];
    const stopped = watchForStop(inbox);
    run(recipientId, async () => {
      hooks?.onStart?.();
      try {
        if (!stopped()) await advance(recipientId, inbox, ahead, stopped, hooks?.onDispatched);
      } finally {
        hooks?.onDone?.();
      }
    });
  }

  /** Polling lines up one step at a time; a steer or an interrupt always reserves its own place. */
  function nudge(recipientId: string, inbox: Inbox): void {
    if (inbox.advancing) return;
    inbox.advancing = true;
    lineUp(recipientId, inbox, {
      onStart: () => {
        inbox.advancing = false;
      },
    });
  }

  function hasSteerableUrgent(recipientId: string, messages: Admitted[]): boolean {
    return (
      !isCompacting(recipientId) &&
      messages.some(
        (message) =>
          canInterruptOrDirectSteer(message) || (isUrgent(message) && canSteer(recipientId)),
      )
    );
  }

  function hasOfferableOutOfBand(recipientId: string, messages: Admitted[]): boolean {
    return (
      isRunning(recipientId) &&
      !isCompacting(recipientId) &&
      Boolean(dependencies.tryRunOutOfBand) &&
      messages.some(isOfferable)
    );
  }

  function canActWhileBusy(recipientId: string, inbox: Inbox, group: Admitted[]): boolean {
    if (isCompacting(recipientId)) return false;
    if (hasOfferableOutOfBand(recipientId, inbox.messages)) return true;
    if (hasSteerableUrgent(recipientId, inbox.messages)) return true;
    if (canSteerDeferred(recipientId, group)) return true;
    return (
      isRunning(recipientId) &&
      collectAgedSoftSteerBatch(recipientId, inbox.messages, currentTimeMs()).length > 0
    );
  }

  /** The quiet window closed, a retry came due, or the recipient settled. */
  function attempt(recipientId: string): void {
    const inbox = inboxes.get(recipientId);
    if (closed || !inbox || inbox.phase === "held" || inbox.restoring) return;
    if (inbox.messages.every((message) => message.held)) {
      inbox.cancelTimer();
      clearCap(inbox);
      clearSoftSteerTimer(inbox);
      inbox.phase = "held";
      return;
    }
    inbox.cancelTimer();
    clearCap(inbox);
    clearSoftSteerTimer(inbox);
    inbox.phase = "waiting";
    if (isProviderFailed(recipientId)) return;
    const group = headGroup(inbox.messages);
    if (
      group.some((message) => message.retryCoolingDown) &&
      !hasSteerableUrgent(recipientId, inbox.messages) &&
      !hasOfferableOutOfBand(recipientId, inbox.messages)
    ) {
      return;
    }
    if (!isBusy(recipientId)) {
      for (const message of inbox.messages) message.softSteerRetryAfterMs = null;
      nudge(recipientId, inbox);
      return;
    }
    inbox.cancelTimer = schedule(QUIET_MS, () => attempt(recipientId), "quiet");
    if (!canActWhileBusy(recipientId, inbox, group)) {
      scheduleSoftSteer(recipientId, inbox);
      return;
    }
    nudge(recipientId, inbox);
  }

  function emptyInbox(): Inbox {
    return {
      messages: [],
      phase: "waiting",
      restoring: false,
      cancelTimer: () => {},
      cancelCap: null,
      cancelSoftSteerTimer: null,
      cancelRetryTimer: null,
      advancing: false,
      stops: 0,
    };
  }

  function reopenHeldForAdmission(inbox: Inbox, item: Admitted): void {
    if (!item.source) {
      if (inbox.messages.some((entry) => entry !== item && entry.held)) {
        for (const entry of inbox.messages) entry.held = false;
        void write(store.clearHeld(item.recipientId), item.recipientId);
      }
    } else if (
      inbox.messages.some((entry) => entry !== item && entry.held && entry.source !== null)
    ) {
      for (const entry of inbox.messages) {
        if (entry.source !== null) entry.held = false;
      }
      void write(store.clearHeld(item.recipientId, { nonHumanOnly: true }), item.recipientId);
    }
  }

  function admit(
    item: Admitted,
    insertBeforeId?: string,
  ): { kind: "scheduled"; done: Promise<void> } | { kind: "restoring" } | { kind: "queued" } {
    const inbox = inboxes.get(item.recipientId) ?? emptyInbox();
    inboxes.set(item.recipientId, inbox);
    const insertIndex = insertBeforeId
      ? inbox.messages.findIndex((entry) => entry.id === insertBeforeId)
      : -1;
    if (insertIndex >= 0) inbox.messages.splice(insertIndex, 0, item);
    else inbox.messages.push(item);
    inbox.cancelTimer();
    reopenHeldForAdmission(inbox, item);
    const batchesInQuietWindow =
      item.source?.kind === "agent-notification" && item.urgency !== "interrupt";
    if (item.urgency && !batchesInQuietWindow) {
      // A steer or an interrupt closes the window and releases at once without waiting for the
      // quiet spell; reserving its place now stops a later prompt from overtaking it.
      // While compacting, wait for compaction to finish without calling dispatch or burning retries.
      clearCap(inbox);
      clearSoftSteerTimer(inbox);
      inbox.phase = "waiting";
      if (inbox.restoring) {
        return { kind: "restoring" };
      }
      if (isCompacting(item.recipientId)) {
        inbox.cancelTimer = schedule(QUIET_MS, () => attempt(item.recipientId), "quiet");
        return { kind: "queued" };
      }
      return { kind: "scheduled", done: lineUpAttempt(item.recipientId, inbox) };
    }
    if (!item.source) {
      // A non-agent queued message skips the coalescing quiet window: it starts a turn now if the
      // recipient is idle, or waits for the running turn to end.
      clearCap(inbox);
      inbox.phase = "waiting";
      attempt(item.recipientId);
      return { kind: "queued" };
    }
    if (
      !hasRemoteSourceServerId(item.source) &&
      softSteerDueAtMs(item) !== null &&
      item.maxQueueWaitMs === 0
    ) {
      clearCap(inbox);
      inbox.phase = "waiting";
      attempt(item.recipientId);
      return { kind: "queued" };
    }
    inbox.cancelTimer = schedule(QUIET_MS, () => attempt(item.recipientId), "quiet");
    scheduleSoftSteer(item.recipientId, inbox);
    const hasWaitingHuman =
      inbox.phase === "waiting" &&
      inbox.messages.some((entry) => isQueued(entry) && entry.source === null);
    if (inbox.phase === "collecting" || (hasWaitingHuman && inbox.cancelCap)) {
      return { kind: "queued" };
    }
    // Keep `waiting` intact when a human prompt is waiting so turn end drains immediately, while
    // still capping continuous finish reports at MAX_COLLECTING_MS.
    if (!hasWaitingHuman) inbox.phase = "collecting";
    inbox.cancelCap = schedule(MAX_COLLECTING_MS, () => attempt(item.recipientId), "collecting");
    return { kind: "queued" };
  }

  function createAdmitted(
    content: QueuedContent,
    state: Pick<Admitted, "urgency" | "held" | "requestedBehavior">,
    receipt: Pick<AgentMessageReceipt, "activeTurnBehavior" | "guidance">,
    enqueuedAtMs = Date.parse(content.enqueuedAt),
  ): Admitted {
    let resolve!: Admitted["resolve"];
    let reject!: Admitted["reject"];
    const dispatched = new Promise<PromptDispatchDisposition>((accepted, failed) => {
      resolve = accepted;
      reject = failed;
    });
    void dispatched.catch(() => undefined);
    return {
      ...content,
      ...state,
      enqueuedAtMs,
      receipt: { status: "queued", messageId: content.id, ...receipt, dispatched },
      resolve,
      reject,
      state: "queued",
      promoted: false,
      steerRefused: false,
      outOfBandDeclined: false,
      softSteerRetryAfterMs: null,
      dispatchFailures: 0,
      retryCoolingDown: false,
      saved: Promise.resolve(),
      immediateAttempt: null,
    };
  }

  function receiptFor(
    recipientId: string,
    activeTurnBehavior: AgentMessageBehavior,
    source: AgentPromptSource | null,
  ): Pick<AgentMessageReceipt, "activeTurnBehavior" | "guidance"> {
    return describeQueuedMessage(recipientId, source, { reason: "queued", activeTurnBehavior });
  }

  function handleSavedStoreResult(
    item: Admitted,
    recipientId: string,
    result: Awaited<ReturnType<AgentMessageQueueStore["enqueue"]>>,
  ): void {
    if (result.status === "conflict") throw new Error("agent_request_key_conflict");
    if (result.status === "redirect_forbidden") {
      throw new AgentHandoffScopeError(result.resolvedAgentId);
    }
    if (result.status === "full")
      throw new Error(`Agent ${recipientId} already has ${result.limit} queued messages`);
    item.persisted = true;
    const actualRecipientId = result.record.recipientId;
    if (isWithdrawn(item)) {
      // Only remove rows this admission actually created; duplicates belong to an existing owner.
      if (result.status === "inserted") {
        void write(store.remove(actualRecipientId, [item.id]), actualRecipientId, [item.id]);
      }
      return;
    }
    let relocation: "attached_existing" | "relocated" | null = null;
    const isDuplicateDispatching =
      result.status === "duplicate" && result.record.state === "dispatching";
    if (actualRecipientId !== recipientId) {
      relocation = relocateRedirectedItem(
        item,
        recipientId,
        actualRecipientId,
        result.hopCount ?? 1,
        { skipAttempt: isDuplicateDispatching },
      );
    }
    // A dispatch the store never saw removed already reached the recipient unless attached to a live owner.
    if (isDuplicateDispatching && relocation !== "attached_existing") {
      claim(item, "turn_started", { interruptedRunningTurn: false });
    }
    changed(actualRecipientId);
  }

  /** The store is called before this first yields (unless lazy attachments resolve first). */
  async function save(
    item: Admitted,
    insertBeforeId?: string,
    resolveAttachments?: () => Promise<AgentAttachment[]>,
  ): Promise<void> {
    const { recipientId, id } = item;
    try {
      if (resolveAttachments) {
        item.attachments = [...(await resolveAttachments())];
        // A Stop, withdrawal, or archive during lazy attachment saving may have mutated or removed item.
        if (isWithdrawn(item) || item.state === "rejected") return;
      }
      if (!item.text.trim() && !item.attachments.length) {
        throw new Error("Agent message is empty");
      }
      const inboxMessages = inboxes.get(recipientId)?.messages;
      const itemIndex = inboxMessages ? inboxMessages.indexOf(item) : -1;
      const nextPersistedId =
        itemIndex >= 0
          ? inboxMessages?.slice(itemIndex + 1).find((entry) => entry.persisted)?.id
          : undefined;
      const storeInsertBeforeId = nextPersistedId ?? insertBeforeId;
      const result = await store.enqueue({
        recipientId,
        id,
        enqueuedAt: item.enqueuedAt,
        text: item.text,
        attachments: item.attachments,
        source: item.source,
        ...(item.author ? { author: item.author } : {}),
        sessionMode: item.sessionMode,
        providerSwitch: item.providerSwitch,
        deliveryClass: item.deliveryClass,
        maxQueueWaitMs: item.maxQueueWaitMs,
        originTransport: item.originTransport,
        unarchive: item.unarchive,
        clearPendingPermissions: item.clearPendingPermissions,
        fingerprint: item.fingerprint,
        ...(item.pinRecipient ? { pinRecipient: true } : {}),
        urgency: item.urgency,
        held: item.held,
        ...(storeInsertBeforeId ? { insertBeforeId: storeInsertBeforeId } : {}),
      });
      handleSavedStoreResult(item, recipientId, result);
    } catch (error) {
      fail(item, error);
      throw error;
    }
  }

  function prepareDirectPrompt(direct: DirectPrompt): JoinedPrompt {
    const own = prepareAuthoredMessage({
      prompt: direct.prompt,
      source: direct.source,
      id: direct.messageId,
      author: toUserMessageAuthor(toQueuedSenderFromIdentity(direct.identity)),
    });
    return {
      recipientId: direct.recipientId,
      prompt: own.prompt,
      uploadedImages: direct.uploadedImages ?? [],
      authorsByMessageId: own.authorsByMessageId,
      messageId: own.messageId,
      sessionMode: direct.sessionMode,
      unarchive: direct.unarchive !== false,
    };
  }

  /**
   * Pause queued urgency when Stop halts the active turn, without holding any message.
   * Stop halts only the current turn: every queued item (human, peer, system, script)
   * clears urgency/cooldown and drains automatically once the recipient is idle.
   */
  function pauseAfterStop(recipientId: string, inbox: Inbox): void {
    inbox.cancelTimer();
    clearCap(inbox);
    clearSoftSteerTimer(inbox);
    clearRetryTimer(inbox);
    inbox.stops++;
    const urgentIds: string[] = [];
    let hadHeld = false;
    for (const message of inbox.messages) {
      if (message.urgency !== null) urgentIds.push(message.id);
      if (message.held) hadHeld = true;
      message.urgency = null;
      message.promoted = false;
      message.held = false;
      message.retryCoolingDown = false;
    }
    inbox.phase = "waiting";
    if (urgentIds.length > 0) {
      void write(store.clearUrgency(recipientId, urgentIds), recipientId, urgentIds);
    }
    if (hadHeld) {
      void write(store.clearHeld(recipientId), recipientId);
    }
    if (!closed && !inbox.restoring && inbox.messages.length > 0) {
      inbox.cancelTimer = schedule(QUIET_MS, () => attempt(recipientId));
    }
    notifyIfFollowUpCleared(recipientId);
  }

  /** A prompt admitted after a Stop unpauses any held queue so it drains after this turn. */
  async function reopenHeld(recipientId: string, stopped: () => boolean): Promise<void> {
    const inbox = inboxes.get(recipientId);
    if (closed || stopped() || !inbox) return;
    if (inbox.phase !== "held" && !inbox.messages.some((message) => message.held)) return;
    for (const message of inbox.messages) message.held = false;
    inbox.phase = "waiting";
    if (inbox.messages.length) {
      await write(store.clearHeld(recipientId), recipientId);
    } else {
      changed(recipientId);
    }
    if (!closed && !stopped() && !isRunning(recipientId)) {
      attempt(recipientId);
    }
  }

  /** Without an unheld message left in the queue, pause in the held phase. */
  function holdIfNothingReopensIt(recipientId: string): void {
    const inbox = inboxes.get(recipientId);
    if (inbox && inbox.messages.length > 0 && inbox.messages.every((message) => message.held)) {
      inbox.cancelTimer();
      clearCap(inbox);
      clearSoftSteerTimer(inbox);
      clearRetryTimer(inbox);
      inbox.phase = "held";
    }
  }

  function removeFromQueueMap(
    queues: Map<string, PersistedQueuedMessage[]> | undefined,
    recipientId: string,
    messageId: string,
  ): void {
    const q = queues?.get(recipientId);
    if (!q) return;
    const idx = q.findIndex((row) => row.id === messageId);
    if (idx >= 0) q.splice(idx, 1);
  }

  async function loadPredecessorRows(
    predIds: readonly string[],
    deliveredIds: readonly string[],
  ): Promise<{ rowsByPred: Map<string, PersistedQueuedMessage[]>; anyReadFailed: boolean }> {
    const rowsByPred = new Map<string, PersistedQueuedMessage[]>();
    let anyReadFailed = false;
    for (const predId of predIds) {
      try {
        rowsByPred.set(predId, await store.listByRecipient(predId));
      } catch (error) {
        anyReadFailed = true;
        report(error, predId, deliveredIds);
      }
    }
    return { rowsByPred, anyReadFailed };
  }

  async function settlePredecessorDuplicatesForDelivered(
    recipientId: string,
    deliveredRecords: readonly PersistedQueuedMessage[],
    queues?: Map<string, PersistedQueuedMessage[]>,
    onSettled?: (predId: string, messageId: string) => void,
  ): Promise<Set<string>> {
    const failedIds = new Set<string>();
    if (!deliveredRecords.length) return failedIds;
    const deliveredIds = deliveredRecords.map((record) => record.id);
    let predIds: string[];
    try {
      predIds = await store.listPredecessorAgentIds(recipientId);
    } catch (error) {
      report(error, recipientId, deliveredIds);
      for (const id of deliveredIds) failedIds.add(id);
      return failedIds;
    }
    if (!predIds.length) return failedIds;
    const { rowsByPred, anyReadFailed } = await loadPredecessorRows(predIds, deliveredIds);
    if (anyReadFailed) {
      for (const id of deliveredIds) failedIds.add(id);
      return failedIds;
    }
    for (const record of deliveredRecords) {
      for (const predId of predIds) {
        const predRow = rowsByPred
          .get(predId)
          ?.find((row) => row.id === record.id && row.fingerprint === record.fingerprint);
        if (!predRow) continue;
        try {
          await dependencies.onDelivered?.(predRow);
          await store.remove(predId, [predRow.id]);
          removeFromQueueMap(queues, predId, predRow.id);
          onSettled?.(predId, predRow.id);
        } catch (error) {
          failedIds.add(record.id);
          report(error, predId, [predRow.id]);
        }
      }
    }
    return failedIds;
  }

  async function finalizeReconciledIds(
    recipientId: string,
    ids: readonly string[],
    clearedIds: ReadonlySet<string> | null,
  ): Promise<void> {
    if (!ids.length) return;
    await store.remove(recipientId, ids);
    for (const id of ids) clearUnresolvedTombstone(recipientId, id);
    if (clearedIds === null) return;
    const removedClearedIds = ids.filter((id) => clearedIds.has(id));
    if (removedClearedIds.length) {
      await dependencies.onClearedMessageIdsPurged?.(recipientId, removedClearedIds);
    }
  }

  /** Recover receipts without putting archived messages back into the active queue. */
  async function reconcileArchived(
    recipientId: string,
    interrupted: PersistedQueuedMessage[],
    clearedIds: ReadonlySet<string> | null,
    queues?: Map<string, PersistedQueuedMessage[]>,
    onSettled?: (predId: string, messageId: string) => void,
  ): Promise<string[]> {
    if (!interrupted.length) return [];
    let evidence: DeliveryEvidence = { matches: [], lastPrompt: null };
    if (dependencies.readDeliveryEvidence) {
      try {
        const keys = deliveryKeys(interrupted.map((record) => record.id));
        evidence = await dependencies.readDeliveryEvidence(recipientId, keys);
      } catch (error) {
        // Keep dispatch evidence in SQLite until recovery can read the archived history.
        report(
          error,
          recipientId,
          interrupted.map((record) => record.id),
        );
        return clearedIds === null
          ? []
          : interrupted.filter((record) => clearedIds.has(record.id)).map((record) => record.id);
      }
    }
    const submitted = findSubmitted(evidence, interrupted);
    const delivered = interrupted.filter(({ id }) => submitted.has(id));
    const recordedCandidates: PersistedQueuedMessage[] = [];
    const unresolvedClearedIds: string[] = [];
    // A receipt write can fail independently of SQLite. Leave that row for the next startup.
    for (const record of delivered) {
      try {
        await dependencies.onDelivered?.(record);
        recordedCandidates.push(record);
      } catch (error) {
        if (clearedIds?.has(record.id)) unresolvedClearedIds.push(record.id);
        report(error, recipientId, [record.id]);
      }
    }
    const failedDupIds = await settlePredecessorDuplicatesForDelivered(
      recipientId,
      recordedCandidates,
      queues,
      onSettled,
    );
    const recordedIds: string[] = [];
    for (const record of recordedCandidates) {
      if (failedDupIds.has(record.id)) {
        if (clearedIds?.has(record.id)) unresolvedClearedIds.push(record.id);
      } else {
        recordedIds.push(record.id);
      }
    }
    await finalizeReconciledIds(recipientId, recordedIds, clearedIds);
    const unsubmitted = interrupted.filter(({ id }) => !submitted.has(id));
    await finalizeReconciledIds(
      recipientId,
      unsubmitted.map((record) => record.id),
      clearedIds,
    );
    for (const record of unsubmitted) {
      await announceWithdrawn(recipientId, record.id, "archived", record.source, {
        alreadyAnnounced: clearedIds !== null && clearedIds.has(record.id),
      });
    }
    return unresolvedClearedIds;
  }

  /** Settle the dispatches a crash or shutdown interrupted, from what the history shows. */
  async function reconcile(recipientId: string, interrupted: Admitted[]): Promise<void> {
    const queued = interrupted.filter(isQueued);
    let evidence: DeliveryEvidence = { matches: [], lastPrompt: null };
    try {
      const keys = deliveryKeys(idsOf(queued));
      evidence = (await dependencies.readDeliveryEvidence?.(recipientId, keys)) ?? evidence;
    } catch (error) {
      // Without a history, send again: a repeat is recoverable and a lost message is not.
      report(error, recipientId, idsOf(interrupted));
    }
    const submitted = findSubmitted(evidence, queued);
    await complete(
      recipientId,
      queued.filter((message) => submitted.has(message.id)),
      "turn_started",
      { interruptedRunningTurn: false },
    );
    await handBack(
      recipientId,
      queued.filter((message) => !submitted.has(message.id)),
    );
  }

  /**
   * The recipient's restart resume is over, so its restored queue may move. Only the first call
   * moves it. `reserve` takes the queue step the caller already has in mind; otherwise an urgent
   * message gets one. Returns the step it reserved.
   */
  function releaseRestored(
    recipientId: string,
    inbox: Inbox,
    reserve?: () => Promise<void>,
  ): Promise<void> | null {
    if (!inbox.restoring) return null;
    inbox.restoring = false;
    for (const message of inbox.messages) {
      message.retryCoolingDown = false;
    }
    if (closed || inboxes.get(recipientId) !== inbox) return null;
    if (reserve) return reserve();
    if (inbox.messages.some(isUrgent)) return lineUpAttempt(recipientId, inbox);
    attempt(recipientId);
    scheduleSoftSteer(recipientId, inbox);
    return null;
  }

  function restore(
    recipientId: string,
    records: PersistedQueuedMessage[],
    waitForResume: ((recipientId: string) => Promise<void>) | undefined,
  ): void {
    const existing = inboxes.get(recipientId);
    const admitted = new Set(existing?.messages.map((message) => message.id));
    const saved = records.filter((record) => !admitted.has(record.id));
    if (!saved.length) return;
    const hadPersistedHeld = saved.some((record) => record.held);
    const restored = saved.map(
      ({ seq: _seq, state: _state, dispatchAttemptedAt: _at, ...record }) => {
        const item = createAdmitted(
          record,
          {
            urgency: record.urgency,
            held: false,
            requestedBehavior: record.urgency ?? "queue",
          },
          receiptFor(recipientId, record.urgency ?? "queue", record.source),
        );
        return item;
      },
    );
    const inbox = existing ?? emptyInbox();
    inbox.messages.unshift(...restored);
    inbox.restoring = true;
    inboxes.set(recipientId, inbox);
    if (hadPersistedHeld) {
      void write(store.clearHeld(recipientId), recipientId);
    }
    const interrupted = restored.filter((_, index) => saved[index]!.state === "dispatching");
    if (interrupted.length) run(recipientId, () => reconcile(recipientId, interrupted));
    void Promise.resolve(waitForResume?.(recipientId))
      .catch((error) => report(error, recipientId))
      .then(() => releaseRestored(recipientId, inbox));
  }

  const unsubscribe = dependencies.subscribe?.((recipientId) => {
    reactivationEpochByTerminal.set(
      recipientId,
      (reactivationEpochByTerminal.get(recipientId) ?? 0) + 1,
    );
    wakeDeferredMigrationsForTerminal(recipientId);
    const inbox = inboxes.get(recipientId);
    if (!inbox || inbox.phase === "held" || inbox.restoring) return;
    if (isProviderFailed(recipientId)) {
      attempt(recipientId);
      notifyIfFollowUpCleared(recipientId);
      return;
    }
    if (isCompacting(recipientId)) return;
    if (inbox.phase === "waiting" && !isRunning(recipientId)) {
      attempt(recipientId);
      return;
    }
    if (isRunning(recipientId)) {
      const hasWaitingUrgent = inbox.phase === "waiting" && inbox.messages.some(isUrgent);
      const canSteerDeferredNow =
        inbox.phase === "waiting" && canSteerDeferred(recipientId, headGroup(inbox.messages));
      if (
        hasWaitingUrgent ||
        canSteerDeferredNow ||
        collectAgedSoftSteerBatch(recipientId, inbox.messages, currentTimeMs()).length > 0
      ) {
        attempt(recipientId);
      } else {
        scheduleSoftSteer(recipientId, inbox);
      }
    }
  });
  const unsubscribeStop = dependencies.onStop?.((recipientId) => {
    const inbox = inboxes.get(recipientId);
    if (inbox) pauseAfterStop(recipientId, inbox);
  });

  async function drain(): Promise<void> {
    const saves = Array.from(inboxes.values()).flatMap((inbox) =>
      inbox.messages.map((message) => message.saved),
    );
    await Promise.allSettled([...saves, ...releasing.values()]);
    await Promise.all(writes);
  }

  function hasSoftSteerPolicy(message: Message): boolean {
    return (
      message.deliveryClass !== undefined ||
      message.maxQueueWaitMs !== undefined ||
      message.originTransport !== undefined
    );
  }

  function resolveEnqueueBehavior(message: Message): AgentMessageBehavior {
    if (isProviderFailed(message.recipientId)) return "queue";
    const requestedBehavior = message.activeTurnBehavior ?? "queue";
    if (requestedBehavior !== "steer") return requestedBehavior;
    // Any message carrying soft-steer policy metadata routes through the cooperative
    // tool-boundary scheduler so it always re-checks live gates at dispatch time, never
    // sweeps Class 3/non-local items, and never sets replaceRunning/clearPendingPermissions.
    if (hasSoftSteerPolicy(message)) {
      return "queue";
    }
    if (isRunning(message.recipientId) && !canSteer(message.recipientId)) {
      return "queue";
    }
    return requestedBehavior;
  }

  function buildSoftSteerMetadata(
    message: Message,
    source: AgentPromptSource | null,
  ): Pick<QueuedContent, "deliveryClass" | "maxQueueWaitMs" | "originTransport"> {
    const senderIsExternalReview =
      source?.kind === "agent-message" &&
      !source.serverId &&
      isExternalReviewLabels(dependencies.getAgentLabels?.(source.agentId));
    const resolvedMaxQueueWaitMs = senderIsExternalReview
      ? null
      : resolveMaxQueueWaitMs({
          deliveryClass: message.deliveryClass,
          maxQueueWaitMs: message.maxQueueWaitMs,
          hasRemoteServerId: hasRemoteSourceServerId(source),
        });
    const metadata: Pick<QueuedContent, "deliveryClass" | "maxQueueWaitMs" | "originTransport"> =
      {};
    if (message.deliveryClass !== undefined) metadata.deliveryClass = message.deliveryClass;
    if (resolvedMaxQueueWaitMs !== undefined) metadata.maxQueueWaitMs = resolvedMaxQueueWaitMs;
    if (message.originTransport !== undefined) metadata.originTransport = message.originTransport;
    return metadata;
  }

  /**
   * The recipient takes a new turn's request. A queue restored for after its restart resume
   * stops waiting when the request replaces that resume.
   */
  function takeOver(recipientId: string, reserve?: () => Promise<void>): Promise<void> | null {
    if (!dependencies.onPrompt?.(recipientId)) return null;
    const inbox = inboxes.get(recipientId);
    return inbox ? releaseRestored(recipientId, inbox, reserve) : null;
  }

  /** The daemon's own notices do not take the recipient over. */
  function isRequest(source: AgentPromptSource | null | undefined): boolean {
    return !source || source.kind === "agent-message";
  }

  /** Reserve the recipient's next queue step; resolves when that step is over. */
  function lineUpAttempt(
    recipientId: string,
    inbox: Inbox,
    onDispatched?: (ids: readonly string[]) => void,
  ): Promise<void> {
    return new Promise<void>((resolve) => {
      lineUp(recipientId, inbox, { onDispatched, onDone: resolve });
    });
  }

  const isDispatched = (message: Admitted): boolean => message.receipt.status === "dispatched";

  async function awaitImmediateAttempt(
    item: Admitted,
    attemptDone: Promise<void>,
  ): Promise<AgentMessageReceipt> {
    await item.saved;
    if (isDispatched(item)) return item.receipt;
    type WaitOutcome =
      | { kind: "dispatched" }
      | { kind: "settled_error"; error: unknown }
      | { kind: "attempt_done" }
      | { kind: "timeout" };
    const dispatchedWait: Promise<WaitOutcome> = item.receipt.dispatched.then(
      () => ({ kind: "dispatched" as const }),
      (error: unknown) => ({ kind: "settled_error" as const, error }),
    );
    const doneWait: Promise<WaitOutcome> = attemptDone.then(() => ({
      kind: "attempt_done" as const,
    }));
    let cancelTimeout: (() => void) | undefined;
    const timeoutWait = new Promise<WaitOutcome>((resolve) => {
      let settled = false;
      const finish = () => {
        if (settled) return;
        settled = true;
        cancelPendingWaits.delete(cancel);
        resolve({ kind: "timeout" });
      };
      const cancelScheduled = schedule(IMMEDIATE_DISPATCH_TIMEOUT_MS, finish, "dispatch_deadline");
      const cancel = () => {
        cancelScheduled();
        finish();
      };
      cancelPendingWaits.add(cancel);
      cancelTimeout = () => {
        settled = true;
        cancelScheduled();
        cancelPendingWaits.delete(cancel);
      };
    });
    let outcome: WaitOutcome;
    try {
      outcome = await Promise.race([dispatchedWait, doneWait, timeoutWait]);
    } finally {
      cancelTimeout?.();
    }
    if (outcome.kind === "settled_error") {
      throw outcome.error;
    }
    if (outcome.kind === "dispatched" || isDispatched(item)) {
      return item.receipt;
    }
    const receipt = classifyPostAttemptQueuedReceipt(item, outcome.kind === "timeout");
    item.receipt = receipt;
    return receipt;
  }

  function findDuplicate(
    recipientId: string,
    id: string,
    fingerprint: string | undefined,
  ):
    | { kind: "completing"; receipt: AgentMessageReceipt }
    | { kind: "queued"; item: Admitted }
    | null {
    const completing = completingReceipts.get(completionKey(recipientId, id));
    if (completing) {
      if (completing.fingerprint !== fingerprint) throw new Error("agent_request_key_conflict");
      return { kind: "completing", receipt: completing.receipt };
    }
    const queued = inboxes.get(recipientId)?.messages.find((entry) => entry.id === id);
    if (!queued) return null;
    if (queued.fingerprint !== fingerprint) throw new Error("agent_request_key_conflict");
    return { kind: "queued", item: queued };
  }

  async function receiptForQueuedDuplicate(queued: Admitted): Promise<AgentMessageReceipt> {
    await queued.saved;
    if (queued.immediateAttempt) return await queued.immediateAttempt;
    if (isDispatched(queued)) return queued.receipt;
    if (isQueued(queued)) {
      const override = overrideQueuedReceipt(queued);
      if (override) return override;
    }
    return queued.receipt;
  }

  function awaitDuplicate(
    duplicate: NonNullable<ReturnType<typeof findDuplicate>>,
  ): Promise<AgentMessageReceipt> {
    return duplicate.kind === "completing"
      ? Promise.resolve(duplicate.receipt)
      : receiptForQueuedDuplicate(duplicate.item);
  }

  function startImmediateAttempt(item: Admitted, attemptDone: Promise<void>): void {
    const immediateAttempt = awaitImmediateAttempt(item, attemptDone).finally(() => {
      if (item.immediateAttempt === immediateAttempt) item.immediateAttempt = null;
    });
    void immediateAttempt.catch(() => undefined);
    item.immediateAttempt = immediateAttempt;
  }

  function buildAdmittedItem(
    message: Message,
    id: string,
    attachments: AgentAttachment[],
  ): Admitted {
    const requestedBehavior = message.activeTurnBehavior ?? "queue";
    const source = message.source ?? null;
    const activeTurnBehavior = resolveEnqueueBehavior(message);
    const softSteerMetadata = buildSoftSteerMetadata(message, source);
    const enqueuedAtMs = currentTimeMs();
    const urgency: QueuedMessageUrgency | null =
      activeTurnBehavior === "queue" ? null : activeTurnBehavior;
    const item = createAdmitted(
      {
        recipientId: message.recipientId,
        id,
        enqueuedAt: new Date(enqueuedAtMs).toISOString(),
        text: message.text,
        attachments,
        source,
        ...(message.author ? { author: message.author } : {}),
        sessionMode: message.sessionMode,
        providerSwitch: message.providerSwitch,
        ...softSteerMetadata,
        unarchive: message.unarchive !== false,
        clearPendingPermissions: message.clearPendingPermissions === true,
        fingerprint: message.fingerprint,
        ...(message.pinRecipient ? { pinRecipient: true } : {}),
      },
      { urgency, held: false, requestedBehavior },
      receiptFor(message.recipientId, activeTurnBehavior, source),
      enqueuedAtMs,
    );
    item.beforeDispatch = message.beforeDispatch;
    item.onDispatch = message.onDispatch;
    return item;
  }

  async function finalizeEnqueuedReceipt(
    item: Admitted,
    admitted: ReturnType<typeof admit>,
    effectiveRecipientId: string,
    skipImmediateWait: boolean | undefined,
  ): Promise<AgentMessageReceipt> {
    const finalRecipientId = item.recipientId;
    announceEnqueued(finalRecipientId, item.id, item.source);
    const asksForTurn = isRequest(item.source) && !isOwnCommand(item);
    const released = asksForTurn ? takeOver(finalRecipientId) : null;
    if (isDispatched(item)) {
      return item.receipt;
    }
    const stayedOnRecipient = finalRecipientId === effectiveRecipientId;
    if (!skipImmediateWait && admitted.kind === "restoring" && released && stayedOnRecipient) {
      // It was held for the resume it has just replaced, so it goes now.
      startImmediateAttempt(item, released);
    } else if (admitted.kind === "restoring" && stayedOnRecipient) {
      const receipt = queuedReceiptFor(item, {
        reason: "restoring",
        activeTurnBehavior: "queue",
      });
      item.receipt = receipt;
      return receipt;
    }
    return !skipImmediateWait && item.immediateAttempt && stayedOnRecipient
      ? await item.immediateAttempt
      : item.receipt;
  }

  function assertRecipientPin(
    message: Message,
    preResolved: { resolvedAgentId: string; hopCount: number },
  ): void {
    if (message.pinRecipient === true && preResolved.resolvedAgentId !== message.recipientId) {
      throw new AgentHandoffScopeError(preResolved.resolvedAgentId);
    }
  }

  function admitAndSaveEnqueuedItem(input: {
    message: Message;
    effectiveRecipientId: string;
    hopCount: number;
    id: string;
    attachments: AgentAttachment[];
    insertBeforeId?: string;
    resolveAttachments?: () => Promise<AgentAttachment[]>;
    skipImmediateWait?: boolean;
  }): { item: Admitted; admitted: ReturnType<typeof admit> } {
    const item = buildAdmittedItem(
      { ...input.message, recipientId: input.effectiveRecipientId },
      input.id,
      input.attachments,
    );
    if (input.hopCount > 0) {
      item.forwarding = {
        resolvedAgentId: input.effectiveRecipientId,
        forwardedFromAgentId: input.message.recipientId,
        hopCount: input.hopCount,
      };
      item.receipt = withForwarding(item, item.receipt);
    }
    const admitted = admit(item, input.insertBeforeId);
    const savedPromise = save(item, input.insertBeforeId, input.resolveAttachments);
    item.saved = savedPromise;
    trackPendingSave(input.effectiveRecipientId, savedPromise);
    item.saved.catch(() => undefined);
    if (!input.skipImmediateWait && admitted.kind === "scheduled") {
      startImmediateAttempt(item, admitted.done);
    }
    return { item, admitted };
  }

  function needsEnqueueFenceWait(
    preResolved: { resolvedAgentId: string; hopCount: number },
    unarchive: boolean | undefined,
    waitedOnFence: boolean,
  ): boolean {
    if ((archivingFence.get(preResolved.resolvedAgentId) ?? 0) > 0) return true;
    return unarchive === false && (waitedOnFence || preResolved.hopCount > 0);
  }

  async function enqueueMessage(
    message: Message,
    options: {
      insertBeforeId?: string;
      resolveAttachments?: () => Promise<AgentAttachment[]>;
      skipImmediateWait?: boolean;
    } = {},
  ): Promise<AgentMessageReceipt> {
    if (closed) throw new Error("Agent message delivery is closed");
    const { fingerprint } = message;
    const { insertBeforeId, resolveAttachments, skipImmediateWait } = options;
    const attachments = [...(message.attachments ?? [])];
    if (!message.text.trim() && !attachments.length && !resolveAttachments) {
      throw new Error("Agent message is empty");
    }
    let preResolved = resolveHandoffTargetSync(message.recipientId);
    assertRecipientPin(message, preResolved);
    let waitedOnFence = false;
    // Keep the unfenced, unredirected path synchronous before admit() so back-to-back calls preserve FIFO order.
    while (needsEnqueueFenceWait(preResolved, message.unarchive, waitedOnFence)) {
      if ((archivingFence.get(preResolved.resolvedAgentId) ?? 0) > 0) {
        waitedOnFence = true;
        await waitForArchiveFence(preResolved.resolvedAgentId);
        preResolved = resolveHandoffTargetSync(message.recipientId);
        assertRecipientPin(message, preResolved);
        continue;
      }
      const status = await dependencies.recipientStatus?.(preResolved.resolvedAgentId);
      if (status?.status === "archived" || status?.status === "deleted") {
        throw new ArchivedAgentMessageError(preResolved.resolvedAgentId);
      }
      const next = resolveHandoffTargetSync(message.recipientId);
      assertRecipientPin(message, next);
      if (
        next.resolvedAgentId !== preResolved.resolvedAgentId ||
        (archivingFence.get(next.resolvedAgentId) ?? 0) > 0
      ) {
        preResolved = next;
        continue;
      }
      break;
    }
    const effectiveRecipientId = preResolved.resolvedAgentId;
    const id = message.messageId ?? randomUUID();
    const duplicate = findDuplicate(effectiveRecipientId, id, fingerprint);
    if (duplicate) return await awaitDuplicate(duplicate);
    const { item, admitted } = admitAndSaveEnqueuedItem({
      message,
      effectiveRecipientId,
      hopCount: preResolved.hopCount,
      id,
      attachments,
      insertBeforeId,
      resolveAttachments,
      skipImmediateWait,
    });
    await item.saved;
    return finalizeEnqueuedReceipt(item, admitted, effectiveRecipientId, skipImmediateWait);
  }

  function queuedBehindCurrentProvider(
    direct: DirectPrompt,
  ): { insertBeforeId: string | undefined } | null {
    if (closed || !direct.providerSwitch) return null;
    const current = [...(inboxes.get(direct.recipientId)?.messages ?? [])];
    const ahead = beforeSwitch(current);
    return ahead.some(isQueued) ? { insertBeforeId: current[ahead.length]?.id } : null;
  }

  function enqueueDirect(input: {
    direct: DirectPrompt;
    insertBeforeId?: string;
  }): Promise<AgentMessageReceipt> {
    const { direct, insertBeforeId } = input;
    const { text, attachments } = directQueueContent(direct);
    return enqueueMessage(
      {
        recipientId: direct.recipientId,
        messageId: direct.messageId,
        source: direct.source,
        text,
        attachments,
        author: toQueuedSenderFromIdentity(direct.identity),
        sessionMode: direct.sessionMode,
        providerSwitch: direct.providerSwitch,
        unarchive: direct.unarchive,
        clearPendingPermissions: direct.clearPendingPermissions,
        activeTurnBehavior: direct.activeTurnBehavior ?? "interrupt",
        fingerprint: direct.fingerprint,
        ...(direct.pinRecipient ? { pinRecipient: true } : {}),
        onDispatch: direct.onDispatch,
      },
      { insertBeforeId, resolveAttachments: direct.resolveAttachments, skipImmediateWait: true },
    );
  }

  async function purgeClearedMessageIds(
    recipientId: string,
    records: PersistedQueuedMessage[],
    recipient: RecipientStartupStatus,
    queues: Map<string, PersistedQueuedMessage[]>,
    onSettled: (predId: string, messageId: string) => void,
  ): Promise<{ remaining: PersistedQueuedMessage[]; unresolvedTombstoneIds: string[] }> {
    if (recipient.status === "deleted" || !recipient.clearedMessageIds?.length) {
      return { remaining: records, unresolvedTombstoneIds: [] };
    }
    const clearedIds = new Set(recipient.clearedMessageIds);
    const cleared = records.filter((record) => clearedIds.has(record.id));
    if (cleared.length === 0) return { remaining: records, unresolvedTombstoneIds: [] };
    const dispatchingCleared = cleared.filter((record) => record.state === "dispatching");
    const queuedCleared = cleared.filter((record) => record.state !== "dispatching");
    if (queuedCleared.length > 0) {
      const purgedIds = queuedCleared.map((record) => record.id);
      await store.remove(recipientId, purgedIds);
      await dependencies.onClearedMessageIdsPurged?.(recipientId, purgedIds);
      for (const record of queuedCleared) {
        await announceWithdrawn(recipientId, record.id, "archived", record.source, {
          alreadyAnnounced: true,
        });
      }
    }
    const unresolvedTombstoneIds = await reconcileArchived(
      recipientId,
      dispatchingCleared,
      clearedIds,
      queues,
      onSettled,
    );
    return {
      remaining: records.filter((record) => !clearedIds.has(record.id)),
      unresolvedTombstoneIds,
    };
  }

  async function migrateBoundRecipientAtStartup(
    recipientId: string,
    routeAgentIds: readonly string[],
    records: PersistedQueuedMessage[],
    restoreQueues: Map<string, PersistedQueuedMessage[]>,
  ): Promise<void> {
    try {
      const skipIds = mergeUnresolvedSkipIdsForRoute(routeAgentIds);
      const migrated = await store.migrateQueuedForBoundPredecessor(recipientId, {
        skipConflicts: true,
        ...(skipIds ? { skipIds } : {}),
      });
      if (migrated?.conflictedIds.length) {
        report(
          new Error("handoff_migration_fingerprint_conflict"),
          recipientId,
          migrated.conflictedIds,
        );
      }
      if (migrated && migrated.migratedRecords.length > 0) {
        const targetRecords = restoreQueues.get(migrated.targetAgentId) ?? [];
        targetRecords.push(...migrated.migratedRecords);
        restoreQueues.set(migrated.targetAgentId, targetRecords);
      }
    } catch (error) {
      report(
        error,
        recipientId,
        records.map((record) => record.id),
      );
    }
  }

  async function recoverBoundRecipient(
    recipientId: string,
    records: PersistedQueuedMessage[],
    restoreQueues: Map<string, PersistedQueuedMessage[]>,
  ): Promise<boolean> {
    const resolved = await store.resolveHandoffTarget(recipientId);
    if (resolved.hopCount === 0) return false;
    const targetStatus = (await dependencies.recipientStatus?.(resolved.resolvedAgentId)) ?? {
      status: "active" as const,
    };
    if (targetStatus.status !== "active") return false;
    const dispatching = records.filter((record) => record.state === "dispatching");
    let evidenceReadFailed = false;
    let submitted = new Set<string>();
    if (dispatching.length > 0 && dependencies.readDeliveryEvidence) {
      try {
        const keys = deliveryKeys(dispatching.map((record) => record.id));
        const evidence = await dependencies.readDeliveryEvidence(recipientId, keys);
        submitted = findSubmitted(evidence, dispatching);
      } catch (error) {
        evidenceReadFailed = true;
        report(
          error,
          recipientId,
          dispatching.map((record) => record.id),
        );
      }
    }
    if (!evidenceReadFailed) {
      const delivered = dispatching.filter((record) => submitted.has(record.id));
      const deliveredIds: string[] = [];
      for (const record of delivered) {
        try {
          await dependencies.onDelivered?.(record);
          deliveredIds.push(record.id);
        } catch (error) {
          report(error, recipientId, [record.id]);
        }
      }
      if (deliveredIds.length > 0) {
        await store.remove(recipientId, deliveredIds);
      }
      const unsubmittedIds = dispatching
        .filter((record) => !submitted.has(record.id))
        .map((record) => record.id);
      if (unsubmittedIds.length > 0) {
        await store.revertDispatching(recipientId, unsubmittedIds);
      }
    }
    await migrateBoundRecipientAtStartup(
      recipientId,
      resolved.chain.slice(1),
      records,
      restoreQueues,
    );
    return true;
  }

  async function purgeAndRestoreRecipient(
    recipientId: string,
    records: PersistedQueuedMessage[],
    recipient: { status: "active" | "archived" | "deleted"; clearedMessageIds?: readonly string[] },
    restoreQueues: Map<string, PersistedQueuedMessage[]>,
  ): Promise<void> {
    const clearedIds =
      recipient.status === "deleted" || !recipient.clearedMessageIds?.length
        ? null
        : new Set(recipient.clearedMessageIds);
    const purged = records.filter(
      (record) =>
        recipient.status === "deleted" ||
        (clearedIds !== null && clearedIds.has(record.id)) ||
        (recipient.status === "archived" && !record.unarchive),
    );
    const archivedDispatching =
      recipient.status === "archived"
        ? purged.filter((record) => record.state === "dispatching")
        : [];
    const immediatePurged = purged.filter((record) => !archivedDispatching.includes(record));
    if (immediatePurged.length) {
      const purgedIds = immediatePurged.map((record) => record.id);
      await store.remove(recipientId, purgedIds);
      if (clearedIds !== null) {
        const removedClearedIds = purgedIds.filter((id) => clearedIds.has(id));
        if (removedClearedIds.length) {
          await dependencies.onClearedMessageIdsPurged?.(recipientId, removedClearedIds);
        }
      }
      const reason = recipient.status === "deleted" ? "deleted" : "archived";
      for (const record of immediatePurged) {
        await announceWithdrawn(recipientId, record.id, reason, record.source, {
          alreadyAnnounced: clearedIds !== null && clearedIds.has(record.id),
        });
      }
    }
    await reconcileArchived(recipientId, archivedDispatching, clearedIds);
    const remaining = records.filter((record) => !purged.includes(record));
    if (remaining.length) {
      const existing = restoreQueues.get(recipientId) ?? [];
      existing.push(...remaining);
      restoreQueues.set(recipientId, existing);
    }
  }

  function attachDirectReceiptForwarding(
    receipt: AgentMessageReceipt,
    originId: string,
    recipientId: string,
    totalHops: number,
  ): AgentMessageReceipt {
    if (totalHops <= 0) return receipt;
    const extraHops =
      receipt.resolvedAgentId && receipt.resolvedAgentId !== recipientId
        ? (receipt.hopCount ?? 1)
        : 0;
    return {
      ...receipt,
      resolvedAgentId:
        extraHops > 0 && receipt.resolvedAgentId ? receipt.resolvedAgentId : recipientId,
      forwardedFromAgentId: originId,
      hopCount: totalHops + extraHops,
    };
  }

  async function waitOutDirectArchiveFence<Result extends PromptDispatchResult>(
    direct: DirectPrompt,
    send: (joined: JoinedPrompt) => Promise<Result>,
    originId: string,
    initial: { resolvedAgentId: string; hopCount: number },
    accumulatedHops: number,
  ): Promise<DirectSendResult<Result>> {
    let preResolved = initial;
    while ((archivingFence.get(preResolved.resolvedAgentId) ?? 0) > 0) {
      await waitForArchiveFence(preResolved.resolvedAgentId);
      preResolved = resolveHandoffTargetSync(direct.recipientId);
      if (direct.pinRecipient === true && preResolved.resolvedAgentId !== direct.recipientId) {
        throw new AgentHandoffScopeError(preResolved.resolvedAgentId);
      }
    }
    return sendDirectHop(
      direct.recipientId === preResolved.resolvedAgentId
        ? direct
        : { ...direct, recipientId: preResolved.resolvedAgentId },
      send,
      originId,
      accumulatedHops + preResolved.hopCount,
    );
  }

  function checkDirectLaneRedirect(
    recipientId: string,
    pinRecipient: boolean,
    totalHops: number,
  ): { redirectTo: string; nextHops: number } | null {
    const latest = resolveHandoffTargetSync(recipientId);
    if (latest.resolvedAgentId === recipientId) return null;
    if (pinRecipient) {
      throw new AgentHandoffScopeError(latest.resolvedAgentId);
    }
    if (totalHops + latest.hopCount <= MAX_HANDOFF_HOPS) {
      return {
        redirectTo: latest.resolvedAgentId,
        nextHops: totalHops + latest.hopCount,
      };
    }
    return null;
  }

  async function finishDirectTurn<Result extends PromptDispatchResult>(input: {
    recipientId: string;
    resolvedDirect: DirectPrompt;
    joined: JoinedPrompt;
    result: Result;
    originId: string;
    totalHops: number;
    stopped: () => boolean;
    hasHeldMessages: () => boolean;
    resolve: (value: DirectSendResult<Result>) => void;
  }): Promise<void> {
    const {
      recipientId,
      resolvedDirect,
      joined,
      result,
      originId,
      totalHops,
      stopped,
      hasHeldMessages,
      resolve,
    } = input;
    if (!resolvedDirect.resumesTurn && isRequest(resolvedDirect.source)) {
      // Beside this step, so later operations do not wait for the turn to start.
      void takeOverOnceAccepted({
        prompt: joined.prompt,
        result,
        takeOver: () => void takeOver(recipientId),
      });
    }
    resolve(
      totalHops > 0
        ? {
            ...result,
            resolvedAgentId: recipientId,
            forwardedFromAgentId: originId,
            hopCount: totalHops,
          }
        : result,
    );
    const mayReopenHeld =
      !resolvedDirect.resumesTurn && !resolvedDirect.source && !isCommand(resolvedDirect.prompt);
    if (mayReopenHeld && hasHeldMessages() && result.disposition === "turn_started") {
      try {
        await (dependencies.awaitStart?.(recipientId, result.started) ?? result.started);
      } catch {
        return;
      }
    }
    if (mayReopenHeld) {
      await reopenHeld(recipientId, stopped);
    }
  }

  async function sendDirectHop<Result extends PromptDispatchResult>(
    direct: DirectPrompt,
    send: (joined: JoinedPrompt) => Promise<Result>,
    originId: string,
    accumulatedHops: number,
  ): Promise<DirectSendResult<Result>> {
    const preResolved = resolveHandoffTargetSync(direct.recipientId);
    const recipientId = preResolved.resolvedAgentId;
    const totalHops = accumulatedHops + preResolved.hopCount;
    if (direct.pinRecipient === true && recipientId !== direct.recipientId) {
      throw new AgentHandoffScopeError(recipientId);
    }
    if ((archivingFence.get(recipientId) ?? 0) > 0) {
      return waitOutDirectArchiveFence(direct, send, originId, preResolved, accumulatedHops);
    }
    const resolvedDirect: DirectPrompt =
      recipientId === direct.recipientId ? direct : { ...direct, recipientId };
    // A retried direct send whose earlier attempt was queued must return that queued entry
    // rather than duplicating or interrupting the turn ahead of it.
    if (resolvedDirect.messageId) {
      const duplicate = findDuplicate(
        recipientId,
        resolvedDirect.messageId,
        resolvedDirect.fingerprint,
      );
      if (duplicate) {
        return toDirectReceiptResult(
          attachDirectReceiptForwarding(
            await awaitDuplicate(duplicate),
            originId,
            recipientId,
            totalHops,
          ),
        );
      }
    }

    const stopsBefore = inboxes.get(recipientId)?.stops ?? 0;
    const stopped = () => (inboxes.get(recipientId)?.stops ?? 0) !== stopsBefore;
    const hasHeldMessages = (): boolean =>
      Boolean(inboxes.get(recipientId)?.messages.some((message) => message.held));
    // A direct provider switch must not move queued messages meant for the current provider
    // onto the target provider, so queue it right after them and release them first.
    const boundary = queuedBehindCurrentProvider(resolvedDirect);
    if (boundary) {
      const receipt = await enqueueDirect({
        direct: resolvedDirect,
        insertBeforeId: boundary.insertBeforeId,
      });
      return toDirectReceiptResult(
        attachDirectReceiptForwarding(receipt, originId, recipientId, totalHops),
      );
    }
    return new Promise<DirectSendResult<Result>>((resolve, reject) => {
      run(recipientId, async () => {
        let result: Result;
        let joined: JoinedPrompt;
        try {
          let redirect: { redirectTo: string; nextHops: number } | null = null;
          while (true) {
            redirect = checkDirectLaneRedirect(
              recipientId,
              resolvedDirect.pinRecipient === true,
              totalHops,
            );
            if (redirect) break;
            if ((archivingFence.get(recipientId) ?? 0) > 0) {
              // Stay inside this lane reservation so later direct sends cannot overtake us.
              await waitForArchiveFence(recipientId);
              continue;
            }
            break;
          }
          if (redirect) {
            void sendDirectHop(
              { ...resolvedDirect, recipientId: redirect.redirectTo },
              send,
              originId,
              redirect.nextHops,
            ).then(resolve, reject);
            return;
          }
          const deferredBoundary = queuedBehindCurrentProvider(resolvedDirect);
          if (deferredBoundary) {
            const receipt = await enqueueDirect({
              direct: resolvedDirect,
              insertBeforeId: deferredBoundary.insertBeforeId,
            });
            resolve(
              toDirectReceiptResult(
                attachDirectReceiptForwarding(receipt, originId, recipientId, totalHops),
              ),
            );
            return;
          }
          joined = prepareDirectPrompt(resolvedDirect);
          result = await send(joined);
        } catch (error) {
          reject(error);
          return;
        }
        await finishDirectTurn({
          recipientId,
          resolvedDirect,
          joined,
          result,
          originId,
          totalHops,
          stopped,
          hasHeldMessages,
          resolve,
        });
      });
    });
  }

  async function validateBindLiveness(
    successorAgentId: string,
    terminalId: string,
  ): Promise<BindHandoffStoreResult | null> {
    if (
      (archivingFence.get(successorAgentId) ?? 0) > 0 ||
      (archivingFence.get(terminalId) ?? 0) > 0
    ) {
      return {
        ok: false,
        errorCode: "INVALID_HANDOFF",
        error: "Successor agent is currently being archived",
      };
    }
    if (!(await isRecipientActiveAndUnfenced(successorAgentId))) {
      return {
        ok: false,
        errorCode: "INVALID_HANDOFF",
        error: `Successor agent ${successorAgentId} is not active`,
      };
    }
    if (terminalId !== successorAgentId && !(await isRecipientActiveAndUnfenced(terminalId))) {
      return {
        ok: false,
        errorCode: "INVALID_HANDOFF",
        error: `Terminal handoff target ${terminalId} is not active`,
      };
    }
    return null;
  }

  return {
    async start({ waitForResume } = {}) {
      unresolvedTombstonesByRecipient.clear();
      deferredMigrationByTerminal.clear();
      deferredTerminalByPredecessor.clear();
      reactivationEpochByTerminal.clear();
      for (const link of await store.listHandoffLinks()) {
        handoffLinks.set(link.predecessorAgentId, link.successorAgentId);
      }
      const queues = new Map<string, PersistedQueuedMessage[]>();
      for (const record of await store.listAll()) {
        const queue = queues.get(record.recipientId) ?? [];
        // Older daemons saved peer prompts with the default restore policy.
        queue.push(
          record.source?.kind === "agent-message" ? { ...record, unarchive: false } : record,
        );
        queues.set(record.recipientId, queue);
      }
      // Pass 1: purge tombstoned rows across ALL recipients before any migration runs.
      const statuses = new Map<string, RecipientStartupStatus>();
      const survivingQueues = new Map<string, PersistedQueuedMessage[]>();
      const pruneSurviving = (predId: string, messageId: string): void => {
        const remaining = survivingQueues.get(predId);
        if (!remaining) return;
        const idx = remaining.findIndex((row) => row.id === messageId);
        if (idx < 0) return;
        remaining.splice(idx, 1);
        if (remaining.length === 0) survivingQueues.delete(predId);
      };
      for (const recipientId of Array.from(queues.keys())) {
        const records = queues.get(recipientId)!;
        const recipient = (await dependencies.recipientStatus?.(recipientId)) ?? {
          status: "active" as const,
        };
        statuses.set(recipientId, recipient);
        const { remaining, unresolvedTombstoneIds } = await purgeClearedMessageIds(
          recipientId,
          records,
          recipient,
          queues,
          pruneSurviving,
        );
        if (unresolvedTombstoneIds.length > 0) {
          unresolvedTombstonesByRecipient.set(recipientId, new Set(unresolvedTombstoneIds));
        }
        if (remaining.length > 0) {
          survivingQueues.set(recipientId, remaining);
        }
      }
      // Pass 2: recover bound predecessors and queue remaining items strictly from survivors.
      const restoreQueues = new Map<string, PersistedQueuedMessage[]>();
      for (const [recipientId, remaining] of survivingQueues) {
        const recipient = statuses.get(recipientId)!;
        if (recipient.status !== "deleted") {
          try {
            if (await recoverBoundRecipient(recipientId, remaining, restoreQueues)) {
              continue;
            }
          } catch (error) {
            report(
              error,
              recipientId,
              remaining.map((record) => record.id),
            );
            continue;
          }
        }
        await purgeAndRestoreRecipient(recipientId, remaining, recipient, restoreQueues);
      }
      // Pass 3: restore every merged recipient queue in persisted seq order.
      for (const [targetId, targetRecords] of restoreQueues) {
        targetRecords.sort((left, right) => left.seq - right.seq);
        restore(targetId, targetRecords, waitForResume);
      }
    },
    enqueue(message) {
      return enqueueMessage(message);
    },
    sendDirect<Result extends PromptDispatchResult>(
      direct: DirectPrompt,
      send: (joined: JoinedPrompt) => Promise<Result>,
    ): Promise<DirectSendResult<Result>> {
      return sendDirectHop(direct, send, direct.recipientId, 0);
    },
    runInOrder<Result>(recipientId: string, operation: () => Promise<Result>): Promise<Result> {
      return new Promise<Result>((resolve, reject) => {
        run(recipientId, async () => {
          try {
            resolve(await operation());
          } catch (error) {
            reject(error);
          }
        });
      });
    },
    async list(recipientId) {
      const stale = unclearedIds.get(recipientId);
      const items = (await store.listByRecipient(recipientId)).filter(
        (item) => !stale?.has(item.id),
      );
      return { held: isHeld(recipientId), items };
    },
    dispatchOf(recipientId, messageId) {
      return inboxes.get(recipientId)?.messages.find((message) => message.id === messageId)?.receipt
        .dispatched;
    },
    async withdraw(recipientId, messageId) {
      const result = await store.withdraw(recipientId, messageId);
      const message = inboxes.get(recipientId)?.messages.find((entry) => entry.id === messageId);
      if (result.status === "withdrawn") {
        if (message) withdrawFromInbox(message, new AgentMessageWithdrawnError("withdrawn"));
        holdIfNothingReopensIt(recipientId);
        changed(recipientId);
        await announceWithdrawn(recipientId, messageId, "withdrawn", result.item.source);
      }
      // The provider admitted it and the store already let it go.
      if (result.status === "not_found" && message?.state === "claimed")
        return { status: "already_dispatching" };
      return result;
    },
    async promote(recipientId, messageId, urgency) {
      if (closed) throw new Error("Agent message delivery is closed");
      if (isProviderFailed(recipientId)) {
        throw new Error("The agent must recover before sending queued messages");
      }
      const before = inboxes.get(recipientId);
      const stopped = before ? watchForStop(before) : () => false;
      const deadlineMs = currentTimeMs() + PROMOTE_ADMISSION_WAIT_MS;
      const unavailable = (): PromoteDeliveryResult => ({
        status: inboxes.get(recipientId)?.messages.some((message) => message.id === messageId)
          ? "already_dispatching"
          : "not_found",
      });
      if (releasing.has(recipientId)) {
        // A persisted dispatch takes ownership before the provider answers its
        // request. Check that state without waiting behind the dispatch itself.
        const records = await store.listByRecipient(recipientId);
        const target = records.find((record) => record.id === messageId);
        if (target?.state === "dispatching") return { status: "already_dispatching" };
        if (!target) return unavailable();
      }
      const activePromotion = activePromotions.get(recipientId);
      if (pendingPromotions.has(recipientId) || activePromotion === messageId) {
        return unavailable();
      }

      let resolveAdmission!: (result: PromoteDeliveryResult) => void;
      let rejectAdmission!: (error: unknown) => void;
      const admission = new Promise<PromoteDeliveryResult>((resolve, reject) => {
        resolveAdmission = resolve;
        rejectAdmission = reject;
      });
      let resolveDispatched!: (ids: readonly string[]) => void;
      const dispatched = new Promise<readonly string[]>((resolve) => {
        resolveDispatched = resolve;
      });
      const dispatchedIds: string[] = [];
      let expired = false;
      let accepted = false;
      pendingPromotions.add(recipientId);
      // Do not persist urgency until this operation owns the recipient's dispatch lane.
      // Leave at most one reservation behind a stuck dispatch and void it on expiry.
      const cancelDeadline = schedule(Math.max(0, deadlineMs - currentTimeMs()), () => {
        expired = true;
        resolveAdmission(unavailable());
      });
      run(recipientId, async () => {
        cancelDeadline();
        pendingPromotions.delete(recipientId);
        if (expired) return;
        if (currentTimeMs() >= deadlineMs) {
          resolveAdmission(unavailable());
          return;
        }
        activePromotions.set(recipientId, messageId);
        try {
          if (closed || stopped()) {
            resolveAdmission(unavailable());
            return;
          }
          const result = await store.promote(recipientId, messageId, urgency);
          if (result.status !== "promoted") {
            resolveAdmission({ status: result.status });
            return;
          }
          const inbox = inboxes.get(recipientId);
          const promotedIds = result.promoted.map((record) => record.id);
          accepted = true;
          resolveAdmission({ status: "promoted", dispatched });
          // A Stop that arrived during the write cancels persisted urgency too.
          if (!inbox || stopped()) {
            if (promotedIds.length > 0) {
              await write(store.clearUrgency(recipientId, promotedIds), recipientId, promotedIds);
            }
            return;
          }
          const promoted = new Set(promotedIds);
          for (const message of inbox.messages) {
            if (!promoted.has(message.id)) continue;
            message.urgency = urgency;
            message.held = false;
            message.promoted = true;
            message.retryCoolingDown = false;
          }
          inbox.cancelTimer();
          clearCap(inbox);
          if (!inbox.messages.some((message) => message.retryCoolingDown)) {
            clearRetryTimer(inbox);
          }
          inbox.phase = "waiting";
          await advance(recipientId, inbox, [...inbox.messages], stopped, (ids) => {
            dispatchedIds.push(...ids);
          });
        } catch (error) {
          rejectAdmission(error);
        } finally {
          activePromotions.delete(recipientId);
          resolveDispatched(dispatchedIds);
          if (accepted && dispatchedIds.length === 0) changed(recipientId);
        }
      });
      return admission;
    },
    async clearRecipient(recipientId, reason, options) {
      // A copy: withdrawing takes the message out of the inbox.
      const inboxMessages = inboxes.get(recipientId)?.messages.slice() ?? [];
      for (const message of inboxMessages)
        withdrawFromInbox(message, new AgentMessageWithdrawnError(reason));
      let removed: PersistedQueuedMessage[] = [];
      let clearFailed = false;
      try {
        removed = await store.clearRecipient(recipientId);
      } catch (error) {
        clearFailed = true;
        throw error;
      } finally {
        const sourcesById = new Map<string, AgentPromptSource | null>();
        for (const message of inboxMessages) sourcesById.set(message.id, message.source);
        for (const record of removed) {
          if (!sourcesById.has(record.id)) sourcesById.set(record.id, record.source);
        }
        if (clearFailed) {
          if (sourcesById.size) noteUnclearedIds(recipientId, sourcesById.keys());
        } else {
          unclearedIds.delete(recipientId);
          unresolvedTombstonesByRecipient.delete(recipientId);
        }
        // Release the archive fence before notifying withdrawn listeners so bound senders never deadlock.
        options?.onDurableCleared?.();
        if (sourcesById.size) {
          changed(recipientId);
          for (const [id, source] of sourcesById) {
            await announceWithdrawn(recipientId, id, reason, source, {
              actorAgentId: options?.actorAgentId,
              recipientTitle: options?.recipientTitle,
            });
          }
        }
      }
    },
    pendingMessageIds(recipientId) {
      const ids = new Set<string>(unclearedIds.get(recipientId));
      for (const message of inboxes.get(recipientId)?.messages ?? []) ids.add(message.id);
      return Array.from(ids);
    },
    pendingMessageSources(recipientId) {
      return (inboxes.get(recipientId)?.messages ?? []).map((message) => message.source);
    },
    unclearedMessageIds(recipientId) {
      return Array.from(unclearedIds.get(recipientId) ?? []);
    },
    async bindHandoff(input) {
      const terminalId = resolveHandoffTargetSync(input.successorAgentId).resolvedAgentId;
      const effectiveExpectedTarget = input.expectedTargetAgentId ?? terminalId;
      if (
        (archivingFence.get(input.successorAgentId) ?? 0) > 0 ||
        (archivingFence.get(terminalId) ?? 0) > 0 ||
        (archivingFence.get(effectiveExpectedTarget) ?? 0) > 0
      ) {
        return {
          ok: false,
          errorCode: "INVALID_HANDOFF",
          error: "Successor agent is currently being archived",
        };
      }
      if (terminalId !== effectiveExpectedTarget) {
        return {
          ok: false,
          errorCode: "HANDOFF_CONFLICT",
          error: "Resolved handoff target changed concurrently",
        };
      }
      const livenessError = await validateBindLiveness(
        input.successorAgentId,
        effectiveExpectedTarget,
      );
      if (livenessError) return livenessError;
      const latestRoute = resolveHandoffChainSync(input.successorAgentId);
      if (latestRoute.resolvedAgentId !== effectiveExpectedTarget) {
        return {
          ok: false,
          errorCode: "HANDOFF_CONFLICT",
          error: "Resolved handoff target changed concurrently",
        };
      }
      if (
        (archivingFence.get(input.successorAgentId) ?? 0) > 0 ||
        (archivingFence.get(effectiveExpectedTarget) ?? 0) > 0
      ) {
        return {
          ok: false,
          errorCode: "INVALID_HANDOFF",
          error: "Successor agent is currently being archived",
        };
      }
      const skipIds = mergeUnresolvedSkipIdsForRoute(latestRoute.chain, input.skipIds);
      const promise = store
        .bindHandoff({
          ...input,
          ...(skipIds ? { skipIds } : {}),
          expectedTargetAgentId: effectiveExpectedTarget,
          boundAt: input.boundAt ?? new Date().toISOString(),
        })
        .then((result) => {
          if (result.ok) {
            handoffLinks.set(result.predecessorAgentId, result.successorAgentId);
            moveMigratedRecordsToInbox(
              result.predecessorAgentId,
              result.targetAgentId,
              result.migratedRecords,
              result.deduplicatedIds,
            );
            scheduleDeferredPredecessorMigrations(result.predecessorAgentId);
          }
          return result;
        });
      trackPendingSave(
        effectiveExpectedTarget,
        promise.then(
          () => undefined,
          () => undefined,
        ),
      );
      return promise;
    },
    getHandoffLink(predecessorAgentId) {
      return store.getHandoffLink(predecessorAgentId);
    },
    resolveHandoffTarget(agentId) {
      return store.resolveHandoffTarget(agentId);
    },
    resolveHandoffTargetSync(agentId) {
      return resolveHandoffTargetSync(agentId);
    },
    beginArchiveGuard(agentId) {
      return beginArchiveGuard(agentId);
    },
    listPredecessorAgentIds(agentId) {
      return store.listPredecessorAgentIds(agentId);
    },
    async migrateQueuedForBoundPredecessor(predecessorAgentId, options) {
      await drainPendingSaves(predecessorAgentId);
      const resolved = await store.resolveHandoffTarget(predecessorAgentId);
      if (resolved.hopCount === 0) return null;
      const terminalId = resolved.resolvedAgentId;
      const refuseOrEmpty = async () => {
        if (!options?.skipConflicts) {
          const undelivered = await countUndelivered(predecessorAgentId);
          if (undelivered > 0) {
            throw new AgentQueueNonEmptyError(predecessorAgentId, undelivered);
          }
        }
        return {
          targetAgentId: terminalId,
          migratedRecords: [],
          deduplicatedIds: [],
          conflictedIds: [],
        };
      };
      if (!(await isRecipientActiveAndUnfenced(terminalId))) return refuseOrEmpty();
      const latestTerminalId = resolveHandoffTargetSync(predecessorAgentId).resolvedAgentId;
      if (latestTerminalId !== terminalId || (archivingFence.get(terminalId) ?? 0) > 0) {
        return refuseOrEmpty();
      }
      try {
        const migrated = await runTrackedStoreMigration(predecessorAgentId, terminalId, {
          ...options,
          routeAgentIds: resolved.chain.slice(1),
        });
        if (!options?.skipConflicts) {
          const remaining = await countUndelivered(predecessorAgentId);
          if (remaining > 0) {
            throw new AgentQueueNonEmptyError(predecessorAgentId, remaining);
          }
        }
        return migrated;
      } catch (error) {
        if (error instanceof Error && error.message === "handoff_migration_target_changed") {
          return refuseOrEmpty();
        }
        throw error;
      }
    },
    async getArchiveQueueGuard(agentId) {
      await drainPendingSaves(agentId);
      let resolved: HandoffTargetResolution | null = null;
      try {
        const candidate = await store.resolveHandoffTarget(agentId);
        if (candidate.hopCount > 0) {
          const targetStatus = (await dependencies.recipientStatus?.(
            candidate.resolvedAgentId,
          )) ?? {
            status: "active" as const,
          };
          if (
            targetStatus.status === "active" &&
            (archivingFence.get(candidate.resolvedAgentId) ?? 0) === 0
          ) {
            resolved = candidate;
          }
        }
      } catch (error) {
        report(error, agentId);
      }
      if (resolved) {
        const protectedIds = new Set(
          mergeUnresolvedSkipIdsForRoute([agentId, ...resolved.chain.slice(1)]) ?? [],
        );
        if (protectedIds.size > 0) {
          const blockedCount = await countUndelivered(agentId, protectedIds);
          if (blockedCount > 0) {
            return { boundSuccessorId: null, undeliveredCount: blockedCount };
          }
        }
        return { boundSuccessorId: resolved.resolvedAgentId, undeliveredCount: 0 };
      }
      return { boundSuccessorId: null, undeliveredCount: await countUndelivered(agentId) };
    },
    withdrawPending(recipientId, matches) {
      const withdrawn = (inboxes.get(recipientId)?.messages ?? []).filter(
        (message) => isQueued(message) && message.source !== null && matches(message.source),
      );
      if (!withdrawn.length) return 0;
      for (const message of withdrawn)
        withdrawFromInbox(message, new AgentMessageWithdrawnError("withdrawn"));
      const ids = idsOf(withdrawn);
      void write(store.remove(recipientId, ids), recipientId, ids);
      for (const message of withdrawn)
        void announceWithdrawn(recipientId, message.id, "withdrawn", message.source);
      holdIfNothingReopensIt(recipientId);
      return withdrawn.length;
    },
    onChange(listener) {
      changeListeners.add(listener);
      return () => changeListeners.delete(listener);
    },
    onEnqueued(listener) {
      enqueuedListeners.add(listener);
      return () => enqueuedListeners.delete(listener);
    },
    onWithdrawn(listener) {
      withdrawnListeners.add(listener);
      return () => withdrawnListeners.delete(listener);
    },
    hasPending(recipientId, options) {
      const inbox = inboxes.get(recipientId);
      if (!inbox || inbox.phase === "held") return false;
      return inbox.messages.some((message) => {
        if (message.held) return false;
        if (
          options?.includeNotifications === false &&
          message.source?.kind === "agent-notification"
        ) {
          return false;
        }
        if (
          options?.excludeNotificationFrom &&
          message.source?.kind === "agent-notification" &&
          options.excludeNotificationFrom.has(message.source.agentId)
        ) {
          return false;
        }
        return true;
      });
    },
    hasReadyFollowUp,
    notifyTurnEnded(recipientId) {
      const inbox = inboxes.get(recipientId);
      if (closed || !inbox || inbox.phase !== "waiting" || inbox.restoring) return;
      if (!isBusy(recipientId)) attempt(recipientId);
    },
    async waitForDispatch(recipientId, signal) {
      signal.throwIfAborted();
      const waiting = Array.from(
        (inboxes.get(recipientId)?.messages ?? []).filter((message) => !message.held),
        (message) =>
          message.receipt.dispatched.catch((error) => {
            if (message.state !== "withdrawn") throw error;
            return undefined;
          }),
      );
      let unsubscribeCheckpoint: (() => void) | undefined;
      let onChange: ((agentId: string) => void) | undefined;
      const checkpoint = new Promise<void>((resolve) => {
        const check = (agentId: string) => {
          if (agentId !== recipientId) return;
          if (
            dependencies.hasPendingPermission?.(recipientId) ||
            isHeld(recipientId) ||
            isProviderFailed(recipientId)
          ) {
            resolve();
          }
        };
        unsubscribeCheckpoint = dependencies.subscribe?.(check);
        // Re-check checkpoint readiness on any queue change (e.g. pending permissions).
        onChange = check;
        changeListeners.add(check);
        check(recipientId);
      });
      let aborted!: () => void;
      const cancellation = new Promise<never>((_resolve, reject) => {
        aborted = () => reject(new DOMException("Wait aborted", "AbortError"));
        signal.addEventListener("abort", aborted, { once: true });
      });
      try {
        await Promise.race([
          Promise.all([releasing.get(recipientId), ...waiting]),
          cancellation,
          checkpoint,
        ]);
      } finally {
        signal.removeEventListener("abort", aborted);
        unsubscribeCheckpoint?.();
        if (onChange) changeListeners.delete(onChange);
      }
    },
    close() {
      if (closing) return closing;
      closed = true;
      deferredMigrationByTerminal.clear();
      deferredTerminalByPredecessor.clear();
      reactivationEpochByTerminal.clear();
      unsubscribe?.();
      unsubscribeStop?.();
      for (const cancel of cancelPendingWaits) cancel();
      for (const [recipientId, inbox] of inboxes) {
        inbox.cancelTimer();
        clearCap(inbox);
        clearSoftSteerTimer(inbox);
        clearRetryTimer(inbox);
        dependencies.onFollowUpCleared?.(recipientId);
      }
      closing = drain();
      return closing;
    },
  };
}
