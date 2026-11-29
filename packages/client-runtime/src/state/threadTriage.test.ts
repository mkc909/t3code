import type { ThreadTriageInput } from "./threadTriage.ts";
import { describe, expect, it } from "vite-plus/test";
import {
  applyThreadTriage,
  classifyThreadTriage,
  matchesThreadTriage,
  normalizeThreadTriageFilters,
  normalizeThreadTriageSort,
} from "./threadTriage.ts";

const base: ThreadTriageInput = {
  hasActionableProposedPlan: false,
  hasPendingApprovals: false,
  hasPendingUserInput: false,
  interactionMode: "default" as const,
  latestRun: null,
  runtime: null,
};
const run = {
  status: "completed" as const,
  completedAt: "2026-01-02T00:00:00Z",
} as ThreadTriageInput["latestRun"] & {};

describe("thread triage", () => {
  it("normalizes stored preferences safely, including explicit none", () => {
    expect(normalizeThreadTriageFilters(null)).toBeNull();
    expect(normalizeThreadTriageFilters([])).toEqual([]);
    expect(normalizeThreadTriageFilters(["unread", "unread"])).toEqual(["unread"]);
    expect(normalizeThreadTriageFilters(["working", "obsolete"])).toBeNull();
    expect(normalizeThreadTriageSort("obsolete")).toBe("default");
    expect(normalizeThreadTriageSort("attention-first")).toBe("attention-first");
  });
  it("combines status filters as a union and respects mixed attention and failure", () => {
    const thread = {
      ...base,
      hasPendingApprovals: true,
      runtime: { status: "failed" } as ThreadTriageInput["runtime"],
      latestRun: { ...run, status: "failed" as const },
    };
    expect(classifyThreadTriage(thread)).toMatchObject({
      needsAttention: true,
      exceptions: true,
      done: false,
      unread: true,
    });
    expect(matchesThreadTriage(thread, ["working", "exceptions"])).toBe(true);
    expect(matchesThreadTriage(thread, [])).toBe(false);
    expect(
      classifyThreadTriage({ ...base, interactionMode: "plan", hasActionableProposedPlan: true })
        .needsAttention,
    ).toBe(true);
    expect(
      classifyThreadTriage({ ...base, pendingSubagentRequest: "user_input" }).needsAttention,
    ).toBe(true);
  });
  it("uses visit watermarks for unread completions", () => {
    expect(classifyThreadTriage(base).done).toBe(false);
    expect(classifyThreadTriage({ ...base, latestRun: run }).done).toBe(true);
    expect(
      classifyThreadTriage({ ...base, latestRun: run, lastVisitedAt: "2026-01-01T00:00:00Z" })
        .unread,
    ).toBe(true);
    expect(
      classifyThreadTriage({ ...base, latestRun: run, lastVisitedAt: "2026-01-03T00:00:00Z" })
        .unread,
    ).toBe(false);
    expect(classifyThreadTriage({ ...base, latestRun: run }).unread).toBe(false);
  });
  it("places an authoritative unanswered unresponsive stop in Exceptions, not Working", () => {
    const stopped = {
      ...base,
      hasUnresponsiveStop: true,
      runtime: { status: "running" } as ThreadTriageInput["runtime"],
    };
    expect(classifyThreadTriage(stopped)).toMatchObject({
      exceptions: true,
      working: false,
      done: false,
    });
    expect(matchesThreadTriage(stopped, ["exceptions"])).toBe(true);
    expect(classifyThreadTriage({ ...base, runtime: stopped.runtime }).exceptions).toBe(false);
  });
  it("includes provider limits and gives guest requests precedence over active work", () => {
    const limited = {
      ...base,
      runtime: { status: "failed", lastErrorClass: "usage_limit" } as ThreadTriageInput["runtime"],
    };
    expect(matchesThreadTriage(limited, ["exceptions"])).toBe(true);
    const guest = {
      ...base,
      pendingGuestMessageCount: 1,
      runtime: { status: "running" } as ThreadTriageInput["runtime"],
    };
    expect(classifyThreadTriage(guest)).toMatchObject({ needsAttention: true, working: false });
    const recovered = {
      ...base,
      runtime: { status: "completed" } as ThreadTriageInput["runtime"],
      latestRun: { ...run, status: "failed" as const },
    };
    expect(classifyThreadTriage(recovered).exceptions).toBe(false);
  });
  it("keeps default order and stably partitions scoped duplicates by priority", () => {
    const threads = [
      { ...base, id: "same", env: "a" },
      { ...base, id: "unread", env: "a", latestRun: run, lastVisitedAt: "2026-01-01T00:00:00Z" },
      {
        ...base,
        id: "error",
        env: "a",
        runtime: { status: "failed" } as ThreadTriageInput["runtime"],
      },
      { ...base, id: "same", env: "b", hasPendingUserInput: true },
      { ...base, id: "attention", env: "a", hasPendingApprovals: true },
    ];
    expect(applyThreadTriage(threads)).toEqual(threads);
    expect(
      applyThreadTriage(threads, { sort: "attention-first" }).map((t) => `${t.env}:${t.id}`),
    ).toEqual(["b:same", "a:attention", "a:error", "a:unread", "a:same"]);
  });
});
