import {
  DEFAULT_SERVER_SETTINGS,
  ProjectId,
  ProviderDriverKind,
  ProviderInstanceId,
  type OrchestrationPrelaunchPolicy,
} from "@t3tools/contracts";
import { applyServerSettingsPatch } from "@t3tools/shared/serverSettings";
import { describe, expect, it } from "@effect/vitest";
import * as DateTime from "effect/DateTime";
import * as Effect from "effect/Effect";
import * as TestClock from "effect/testing/TestClock";

import {
  collectModelCandidates,
  evaluateCatalogModelPrelaunchPolicy,
  evaluatePrelaunchPolicy,
  evaluateSeatPrelaunchPolicy,
  formatPrelaunchPolicyDenial,
  matchesModelPattern,
  prelaunchPolicyFailure,
} from "./OrchestrationPrelaunchPolicy.ts";

describe("OrchestrationPrelaunchPolicy", () => {
  const seatA = ProviderInstanceId.make("seat-alpha");
  const seatB = ProviderInstanceId.make("seat-beta");
  const projectAllowed = ProjectId.make("project-allowed");
  const projectOther = ProjectId.make("project-other");
  const driverA = ProviderDriverKind.make("driver-alpha");
  const nowMs = Date.parse("2026-12-27T12:00:00.000Z");

  it("allows everything when disabled or default", () => {
    const decision = evaluatePrelaunchPolicy({
      policy: DEFAULT_SERVER_SETTINGS.orchestrationPrelaunchPolicy,
      nowMs,
      target: {
        driverKind: driverA,
        providerInstanceId: seatA,
        model: "any-model",
        role: "implementation",
        projectId: projectOther,
      },
    });
    expect(decision).toEqual({
      allowed: true,
      active: false,
      evaluatedRuleCount: 0,
    });
  });

  it("matches model wildcards safely without ReDoS", () => {
    expect(matchesModelPattern("*sonnet*", "claude-sonnet-4")).toBe(true);
    expect(matchesModelPattern("*sonnet*", "CLAUDE-SONNET-4-HIGH")).toBe(true);
    expect(matchesModelPattern("alpha**gamma", "alpha-beta-gamma")).toBe(true);
    expect(matchesModelPattern("foo*foo", "foo")).toBe(false);
    expect(matchesModelPattern("foo*foo", "foofoo")).toBe(true);
    expect(matchesModelPattern("   ", "model-a")).toBe(false);
    expect(matchesModelPattern("*", "")).toBe(false);
    expect(matchesModelPattern("a*a*a*a*a*b", "a".repeat(200) + "c")).toBe(false);
  });

  it("enforces model wildcard deny rules on slug, suffixed variant, and alias while allowing unrelated models", () => {
    const policy: OrchestrationPrelaunchPolicy = {
      enabled: true,
      policyId: "fixture-pol",
      version: "v1",
      approvalRef: "APR-100",
      onExpired: "fail_closed",
      rules: [
        {
          id: "deny-sonnet-family",
          effect: "deny",
          reason: "Blocked fixture model family.",
          approvalRef: "APR-200",
          modelPatterns: ["*sonnet*"],
        },
      ],
    };

    const exact = evaluatePrelaunchPolicy({
      policy,
      nowMs,
      target: {
        driverKind: driverA,
        providerInstanceId: seatA,
        model: "claude-sonnet-4",
      },
    });
    expect(exact.allowed).toBe(false);
    if (!exact.allowed) {
      expect(exact.kind).toBe("owner_policy_denied");
      const msg = formatPrelaunchPolicyDenial(exact);
      expect(msg.startsWith("[owner-policy]")).toBe(true);
      expect(msg).toContain("policyId=fixture-pol");
      expect(msg).toContain("version=v1");
      expect(msg).toContain("ruleId=deny-sonnet-family");
      expect(msg).toContain("approvalRef=APR-200");
      expect(prelaunchPolicyFailure(exact).code).toBe("capability_denied");
    }

    const suffixed = evaluatePrelaunchPolicy({
      policy,
      nowMs,
      target: {
        providerInstanceId: seatA,
        model: "claude-sonnet-4-medium",
      },
    });
    expect(suffixed.allowed).toBe(false);

    const alias = evaluatePrelaunchPolicy({
      policy,
      nowMs,
      target: {
        providerInstanceId: seatA,
        model: "alias-name",
        modelAliases: collectModelCandidates("alias-name", "claude-sonnet-4"),
      },
    });
    expect(alias.allowed).toBe(false);

    const unrelated = evaluatePrelaunchPolicy({
      policy,
      nowMs,
      target: {
        providerInstanceId: seatA,
        model: "gemini-4-hydrogen",
      },
    });
    expect(unrelated.allowed).toBe(true);
    expect(
      evaluatePrelaunchPolicy({
        policy,
        nowMs,
        target: {
          providerInstanceId: seatA,
          model: "alt-model",
        },
      }).allowed,
    ).toBe(true);
  });

  it("enforces project-scoped allow_only rules and seat vs catalog evaluators distinctly", () => {
    const policy: OrchestrationPrelaunchPolicy = {
      enabled: true,
      policyId: "scope-pol",
      version: "2",
      approvalRef: "APR-SCOPE",
      onExpired: "fail_closed",
      rules: [
        {
          id: "seat-a-project-only",
          effect: "allow_only",
          reason: "Seat restricted to approved project.",
          providerInstanceIds: [seatA],
          projectIds: [projectAllowed],
        },
        {
          id: "model-b-deny",
          effect: "deny",
          reason: "Model blocked.",
          providerInstanceIds: [seatB],
          modelPatterns: ["blocked-*"],
        },
        {
          id: "role-only-review",
          effect: "allow_only",
          reason: "Model restricted to review role.",
          providerInstanceIds: [seatB],
          modelPatterns: ["review-only-model"],
          roles: ["review"],
        },
      ],
    };

    expect(
      evaluatePrelaunchPolicy({
        policy,
        nowMs,
        target: { providerInstanceId: seatA, projectId: projectAllowed },
      }).allowed,
    ).toBe(true);
    const deniedProject = evaluatePrelaunchPolicy({
      policy,
      nowMs,
      target: { providerInstanceId: seatA, projectId: projectOther },
    });
    expect(deniedProject.allowed).toBe(false);
    if (!deniedProject.allowed) {
      expect(formatPrelaunchPolicyDenial(deniedProject)).toContain("approvalRef=APR-SCOPE");
      expect(formatPrelaunchPolicyDenial(deniedProject)).toContain("ruleId=seat-a-project-only");
    }

    // Model-only deny rule does not disable seatB as a whole.
    expect(
      evaluateSeatPrelaunchPolicy({
        policy,
        nowMs,
        target: { providerInstanceId: seatB, projectId: projectOther },
      }).allowed,
    ).toBe(true);
    expect(
      evaluateSeatPrelaunchPolicy({
        policy,
        nowMs,
        target: { providerInstanceId: seatA, projectId: projectOther },
      }).allowed,
    ).toBe(false);

    // Role-scoped rules remain visible in catalog evaluation but fail closed without matching role at launch time.
    expect(
      evaluateCatalogModelPrelaunchPolicy({
        policy,
        nowMs,
        target: { providerInstanceId: seatB, model: "review-only-model" },
      }).allowed,
    ).toBe(true);
    expect(
      evaluateCatalogModelPrelaunchPolicy({
        policy,
        nowMs,
        target: { providerInstanceId: seatB, model: "blocked-1" },
      }).allowed,
    ).toBe(false);
    expect(
      evaluatePrelaunchPolicy({
        policy,
        nowMs,
        target: { providerInstanceId: seatB, model: "review-only-model" },
      }).allowed,
    ).toBe(false);
    expect(
      evaluatePrelaunchPolicy({
        policy,
        nowMs,
        target: { providerInstanceId: seatB, model: "review-only-model", role: "implementation" },
      }).allowed,
    ).toBe(false);
    expect(
      evaluatePrelaunchPolicy({
        policy,
        nowMs,
        target: { providerInstanceId: seatB, model: "review-only-model", role: "review" },
      }).allowed,
    ).toBe(true);
  });

  it.effect(
    "handles expired rules, fail_closed stale policy, and warn_only stale policy with TestClock",
    () =>
      Effect.gen(function* () {
        yield* TestClock.setTime(Date.parse("2026-12-27T12:00:00.000Z"));
        const currentMs = DateTime.toEpochMillis(yield* DateTime.now);
        const expiredRulePolicy: OrchestrationPrelaunchPolicy = {
          enabled: true,
          policyId: "exp-pol",
          version: "1",
          onExpired: "fail_closed",
          rules: [
            {
              id: "old-ban",
              effect: "deny",
              reason: "Expired temporary ban.",
              modelPatterns: ["temp-model"],
              expiresAt: "2026-12-27T11:00:00.000Z",
            },
          ],
        };
        expect(
          evaluatePrelaunchPolicy({
            policy: expiredRulePolicy,
            nowMs: currentMs,
            target: { providerInstanceId: seatA, model: "temp-model" },
          }).allowed,
        ).toBe(true);

        const staleFailClosed: OrchestrationPrelaunchPolicy = {
          enabled: true,
          policyId: "stale-pol",
          version: "3",
          approvalRef: "APR-STALE",
          expiresAt: "2026-12-27T11:59:59.000Z",
          onExpired: "fail_closed",
          rules: [],
        };
        const staleDecision = evaluatePrelaunchPolicy({
          policy: staleFailClosed,
          nowMs: currentMs,
          target: { providerInstanceId: seatA, model: "any-model" },
        });
        expect(staleDecision.allowed).toBe(false);
        if (!staleDecision.allowed) {
          expect(staleDecision.kind).toBe("owner_policy_stale");
          expect(formatPrelaunchPolicyDenial(staleDecision)).toContain("ruleId=stale");
        }

        const warnOnlyDecision = evaluatePrelaunchPolicy({
          policy: { ...staleFailClosed, onExpired: "warn_only" },
          nowMs: currentMs,
          target: { providerInstanceId: seatA, model: "any-model" },
        });
        expect(warnOnlyDecision).toMatchObject({
          allowed: true,
          active: true,
          staleWarning: true,
        });

        const unparseableRuleDecision = evaluatePrelaunchPolicy({
          policy: {
            enabled: true,
            onExpired: "warn_only",
            rules: [
              {
                id: "bad-expiry",
                effect: "deny",
                reason: "Should fail closed on bad timestamp.",
                modelPatterns: ["any-model"],
                expiresAt: "not-a-timestamp",
              },
            ],
          },
          nowMs: currentMs,
          target: { providerInstanceId: seatA, model: "any-model" },
        });
        expect(unparseableRuleDecision.allowed).toBe(false);
      }),
  );

  it("reflects dynamic edits via applyServerSettingsPatch immediately", () => {
    const withRule = applyServerSettingsPatch(DEFAULT_SERVER_SETTINGS, {
      orchestrationPrelaunchPolicy: {
        enabled: true,
        policyId: "dyn",
        version: "1",
        onExpired: "fail_closed",
        rules: [
          {
            id: "dyn-deny",
            effect: "deny",
            reason: "Dynamic block.",
            modelPatterns: ["dyn-*"],
          },
        ],
      },
    });
    expect(
      evaluatePrelaunchPolicy({
        policy: withRule.orchestrationPrelaunchPolicy,
        nowMs,
        target: { providerInstanceId: seatA, model: "dyn-model" },
      }).allowed,
    ).toBe(false);

    const withoutRule = applyServerSettingsPatch(withRule, {
      orchestrationPrelaunchPolicy: {
        enabled: true,
        policyId: "dyn",
        version: "2",
        onExpired: "fail_closed",
        rules: [],
      },
    });
    expect(
      evaluatePrelaunchPolicy({
        policy: withoutRule.orchestrationPrelaunchPolicy,
        nowMs,
        target: { providerInstanceId: seatA, model: "dyn-model" },
      }).allowed,
    ).toBe(true);
  });
});
