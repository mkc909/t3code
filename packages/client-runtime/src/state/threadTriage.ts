import type { EnvironmentThreadShell } from "./models.ts";
import { isThreadWorking } from "./threadInbox.ts";

export const THREAD_TRIAGE_FILTER_OPTIONS = [
  { value: "needs-attention", label: "Needs attention" },
  { value: "exceptions", label: "Exceptions" },
  { value: "working", label: "Working" },
  { value: "done", label: "Done" },
  { value: "unread", label: "Unread" },
] as const;

export type ThreadTriageFilter = (typeof THREAD_TRIAGE_FILTER_OPTIONS)[number]["value"];
export type ThreadTriageSort = "default" | "attention-first";
export type ThreadTriageInput = Pick<
  EnvironmentThreadShell,
  | "hasActionableProposedPlan"
  | "hasPendingApprovals"
  | "hasPendingUserInput"
  | "pendingSubagentRequest"
  | "pendingGuestMessageCount"
  | "interactionMode"
  | "latestRun"
  | "runtime"
  | "lastVisitedAt"
  | "hasUnresponsiveStop"
>;

export function normalizeThreadTriageFilters(value: unknown): ThreadTriageFilter[] | null {
  if (!Array.isArray(value)) return null;
  const valid = new Set<string>(THREAD_TRIAGE_FILTER_OPTIONS.map((option) => option.value));
  if (value.some((entry) => typeof entry !== "string" || !valid.has(entry))) return null;
  return [...new Set(value)] as ThreadTriageFilter[];
}

export function normalizeThreadTriageSort(value: unknown): ThreadTriageSort {
  return value === "attention-first" ? value : "default";
}

export function classifyThreadTriage(thread: ThreadTriageInput) {
  const runtimeWorking = isThreadWorking(thread);
  const needsAttention =
    thread.hasPendingApprovals ||
    thread.hasPendingUserInput ||
    thread.pendingSubagentRequest != null ||
    (thread.pendingGuestMessageCount ?? 0) > 0 ||
    (thread.interactionMode === "plan" && thread.hasActionableProposedPlan && !runtimeWorking);
  const unresponsive = thread.hasUnresponsiveStop === true;
  const working = runtimeWorking && !needsAttention && !unresponsive;
  const exceptions =
    unresponsive ||
    (!working &&
      (thread.runtime?.status === "failed" ||
        (thread.runtime == null && thread.latestRun?.status === "failed")));
  const completedAt = thread.latestRun?.completedAt;
  const completed = completedAt ? Date.parse(completedAt) : NaN;
  const visited = thread.lastVisitedAt ? Date.parse(thread.lastVisitedAt) : NaN;
  // Match the sidebar's completion watermark; unopened failures are also unseen.
  const unread =
    thread.latestRun?.status === "failed"
      ? Number.isNaN(visited) || Number.isNaN(completed) || completed > visited
      : !Number.isNaN(completed) &&
        !!thread.lastVisitedAt &&
        (Number.isNaN(visited) || completed > visited);
  const done =
    thread.latestRun?.status === "completed" && !working && !needsAttention && !exceptions;
  return { needsAttention, exceptions, working, done, unread };
}

export function matchesThreadTriage(
  thread: ThreadTriageInput,
  filters: readonly ThreadTriageFilter[] | null,
): boolean {
  if (filters === null) return true;
  const state = classifyThreadTriage(thread);
  return filters.some((filter) => {
    switch (filter) {
      case "needs-attention":
        return state.needsAttention;
      case "exceptions":
        return state.exceptions;
      case "working":
        return state.working;
      case "done":
        return state.done;
      case "unread":
        return state.unread;
    }
  });
}

export function applyThreadTriage<T extends ThreadTriageInput>(
  threads: readonly T[],
  options: {
    readonly filters?: readonly ThreadTriageFilter[] | null;
    readonly sort?: ThreadTriageSort;
  } = {},
): T[] {
  const filtered = threads.filter((thread) => matchesThreadTriage(thread, options.filters ?? null));
  if (options.sort !== "attention-first") return filtered;
  const bands: T[][] = [[], [], [], []];
  for (const thread of filtered) {
    const state = classifyThreadTriage(thread);
    const band = state.needsAttention
      ? 0
      : state.exceptions
        ? 1
        : state.unread && state.done
          ? 2
          : 3;
    bands[band]!.push(thread);
  }
  return bands.flat();
}
