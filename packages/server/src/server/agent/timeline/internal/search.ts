import MarkdownIt from "markdown-it";
import { MAX_CHAT_SEARCH_QUERY_LENGTH } from "@getpaseo/protocol/messages";
import type { ProjectedTimelineRow } from "../../timeline-projection.js";

const markdown = new MarkdownIt({ html: false });
const SNIPPET_MAX_CHARS = 160;
const SNIPPET_LEAD_CHARS = 50;

export const TIMELINE_SEARCH_PAGE_SIZE = 200;

export interface TimelineSearchLocation {
  seq: number;
  role: "user" | "assistant";
  count: number;
  snippet?: string;
}

// Discovery is deliberately approximate. Only the client can verify displayed text, so
// `count` estimates rendered occurrences and the client replaces it with the rendered
// count once the message is on screen. Blocks are counted separately, and the Markdown
// source is never searched whole, because a match the client cannot highlight — across
// a block boundary, or on syntax the reader never sees — still inflates the total until
// navigation reaches that message and drops it.
function searchableBlocks(text: string): string[] {
  return markdown
    .parse(text, {})
    .map((token) => {
      if (token.type === "inline") {
        return (token.children ?? [])
          .map((child) => {
            if (child.type === "text" || child.type === "code_inline") return child.content;
            if (child.type === "softbreak" || child.type === "hardbreak") return "\n";
            return "";
          })
          .join("");
      }
      if (token.type === "fence" || token.type === "code_block") return token.content;
      return "";
    })
    .filter(Boolean);
}

function clipWithoutSplittingSurrogate(text: string, start: number, end: number): string {
  let safeStart = start;
  let safeEnd = end;
  if (safeStart > 0 && safeStart < text.length) {
    const code = text.charCodeAt(safeStart);
    if (code >= 0xdc00 && code <= 0xdfff) safeStart += 1;
  }
  if (safeEnd > safeStart && safeEnd < text.length) {
    const code = text.charCodeAt(safeEnd - 1);
    if (code >= 0xd800 && code <= 0xdbff) safeEnd -= 1;
  }
  return text.slice(safeStart, safeEnd);
}

export function buildQueryRegex(query: string): RegExp | null {
  const clamped = clipWithoutSplittingSurrogate(query.trim(), 0, MAX_CHAT_SEARCH_QUERY_LENGTH);
  if (!clamped) return null;
  const parts = clamped.split(/\s+/).filter(Boolean);
  if (parts.length === 0) return null;
  const source = parts.map((part) => part.replace(/[.*+?^${}()|[\]\\]/g, "\\$&")).join("\\s+");
  try {
    return new RegExp(source, "giu");
  } catch {
    return null;
  }
}

export function createTimelineSearchPattern(query: string): RegExp {
  const source = query
    .trim()
    .split(/\s+/)
    .map((part) => part.replace(/[.*+?^${}()|[\]\\]/g, "\\$&"))
    .join("\\s+");
  return new RegExp(source, "giu");
}

function countMatches(text: string, pattern: RegExp): number {
  pattern.lastIndex = 0;
  let count = 0;
  for (const _ of text.matchAll(pattern)) count += 1;
  return count;
}

function extractSearchSnippet(
  blocks: readonly string[],
  pattern: RegExp,
  maxChars = SNIPPET_MAX_CHARS,
): string | undefined {
  const snippetPattern = new RegExp(pattern.source, pattern.flags);
  let fallback: string | undefined;
  for (const block of blocks) {
    const normalized = block.replace(/\s+/g, " ").trim();
    if (!normalized) continue;
    if (fallback === undefined) fallback = normalized;
    snippetPattern.lastIndex = 0;
    const match = snippetPattern.exec(normalized);
    if (!match) continue;
    if (normalized.length <= maxChars) return normalized;
    const leadBudget = Math.max(0, Math.min(SNIPPET_LEAD_CHARS, maxChars - match[0].length));
    let start = Math.max(0, match.index - leadBudget);
    const windowChars = Math.max(maxChars, Math.min(match[0].length, MAX_CHAT_SEARCH_QUERY_LENGTH));
    const end = Math.min(normalized.length, start + windowChars);
    if (end - start < maxChars && start > 0) {
      start = Math.max(0, end - maxChars);
    }
    const body = clipWithoutSplittingSurrogate(normalized, start, end).trim();
    return `${start > 0 ? "…" : ""}${body}${end < normalized.length ? "…" : ""}`;
  }
  if (fallback === undefined) return undefined;
  if (fallback.length <= maxChars) return fallback;
  return `${clipWithoutSplittingSurrogate(fallback, 0, maxChars).trim()}…`;
}

export function matchTimelineSearchRow(
  entry: ProjectedTimelineRow,
  pattern: RegExp,
): TimelineSearchLocation | null {
  const item = entry.item;
  if (item.type !== "user_message" && item.type !== "assistant_message") return null;
  const raw = item.text.replace(/\r/g, "");
  const blocks = item.type === "assistant_message" ? searchableBlocks(raw) : [raw];
  const count = blocks.reduce((sum, block) => sum + countMatches(block, pattern), 0);
  if (!count) return null;
  const snippet = extractSearchSnippet(blocks, pattern);
  return {
    seq: entry.seqEnd,
    role: item.type === "user_message" ? "user" : "assistant",
    count,
    ...(snippet !== undefined ? { snippet } : {}),
  };
}
