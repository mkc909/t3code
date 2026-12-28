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
import * as Logger from "effect/Logger";
import * as TestClock from "effect/testing/TestClock";

import {
  collectModelCandidates,
  collectProviderModelAliases,
  evaluateCatalogModelPrelaunchPolicy,
  evaluateCatalogSeatPrelaunchPolicy,
  evaluateIncompleteModelIdentityPolicy,
  evaluatePrelaunchPolicy,
  evaluateSeatPrelaunchPolicy,
  formatPrelaunchPolicyDenial,
  logPrelaunchPolicyWarningIfStale,
  matchesModelPattern,
  prelaunchPolicyFailure,
  resolveProviderDriverKind,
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

  it("matches Antigravity legacy suffixed models against base family even without reasoning descriptors or when advertised", () => {
    const agProvider = {
      driver: ProviderDriverKind.make("antigravity"),
      models: [
        { slug: "gemini-3.8-flash", name: "Flash Base", capabilities: null },
        { slug: "gemini-3.8-flash-high", name: "Flash High", capabilities: null },
      ],
    };
    const aliases = collectProviderModelAliases({
      provider: agProvider,
      model: "gemini-3.8-flash-high",
      extraValues: ["gemini-3.8-flash-max"],
    });
    expect(aliases).toContain("gemini-3.8-flash");
    const policy: OrchestrationPrelaunchPolicy = {
      enabled: true,
      policyId: "ag-legacy",
      version: "1",
      onExpired: "fail_closed",
      rules: [
        {
          id: "deny-flash-base",
          effect: "deny",
          reason: "Exact base slug denied.",
          modelPatterns: ["gemini-3.8-flash"],
        },
      ],
    };
    const decision = evaluatePrelaunchPolicy({
      policy,
      nowMs,
      target: {
        driverKind: agProvider.driver,
        providerInstanceId: seatA,
        model: "gemini-3.8-flash-high",
        modelAliases: aliases,
      },
    });
    expect(decision.allowed).toBe(false);
    if (!decision.allowed && decision.kind === "owner_policy_denied") {
      expect(decision.ruleId).toBe("deny-flash-base");
    } else {
      throw new Error("Expected owner_policy_denied");
    }

    const inheritedDecision = evaluatePrelaunchPolicy({
      policy,
      nowMs,
      target: {
        driverKind: agProvider.driver,
        providerInstanceId: seatA,
        model: "other-model",
        modelAliases: collectProviderModelAliases({
          provider: agProvider,
          model: "other-model",
          extraValues: ["gemini-3.8-flash-medium"],
        }),
      },
    });
    expect(inheritedDecision.allowed).toBe(false);
  });

  it("fails closed when driverKind is unresolved for driver-scoped deny and allow_only rules", () => {
    expect(
      resolveProviderDriverKind(
        undefined,
        { providerInstances: {} },
        ProviderInstanceId.make("codex"),
      ),
    ).toBe(ProviderDriverKind.make("codex"));
    expect(resolveProviderDriverKind(undefined, { providerInstances: {} }, seatA)).toBeUndefined();

    const denyRule: OrchestrationPrelaunchPolicy = {
      enabled: true,
      policyId: "drv-fc",
      version: "1",
      onExpired: "fail_closed",
      rules: [
        {
          id: "deny-driver-alpha",
          effect: "deny",
          reason: "Blocked driver.",
          drivers: [driverA],
        },
      ],
    };
    const denyDecision = evaluatePrelaunchPolicy({
      policy: denyRule,
      nowMs,
      target: { providerInstanceId: seatA, model: "m" },
    });
    expect(denyDecision.allowed).toBe(false);
    if (!denyDecision.allowed) {
      expect(denyDecision.reason).toContain("Driver could not be resolved");
    }

    const allowOnlyRule: OrchestrationPrelaunchPolicy = {
      enabled: true,
      policyId: "drv-fc",
      version: "2",
      onExpired: "fail_closed",
      rules: [
        {
          id: "allow-driver-alpha-proj",
          effect: "allow_only",
          reason: "Restricted driver project.",
          drivers: [driverA],
          projectIds: [projectAllowed],
        },
      ],
    };
    expect(
      evaluatePrelaunchPolicy({
        policy: allowOnlyRule,
        nowMs,
        target: { providerInstanceId: seatA, model: "m", projectId: projectOther },
      }).allowed,
    ).toBe(false);
    expect(
      evaluatePrelaunchPolicy({
        policy: allowOnlyRule,
        nowMs,
        target: { providerInstanceId: seatA, model: "m", projectId: projectAllowed },
      }).allowed,
    ).toBe(true);
  });

  it("keeps role-scoped seats allowed in catalog seat evaluation", () => {
    const policy: OrchestrationPrelaunchPolicy = {
      enabled: true,
      policyId: "cat-seat",
      version: "1",
      onExpired: "fail_closed",
      rules: [
        {
          id: "review-only-seat",
          effect: "allow_only",
          reason: "Seat reserved for review role.",
          providerInstanceIds: [seatA],
          roles: ["review"],
        },
      ],
    };
    expect(
      evaluateCatalogSeatPrelaunchPolicy({
        policy,
        nowMs,
        target: { providerInstanceId: seatA, projectId: projectAllowed },
      }).allowed,
    ).toBe(true);
    expect(
      evaluateSeatPrelaunchPolicy({
        policy,
        nowMs,
        target: { providerInstanceId: seatA, projectId: projectAllowed },
      }).allowed,
    ).toBe(false);
  });

  it.effect("emits orchestration-prelaunch-policy.stale warning when onExpired is warn_only", () =>
    Effect.gen(function* () {
      const logs: Array<unknown> = [];
      const logger = Logger.make(({ message }) => {
        logs.push(message);
      });
      const expiresAt = "2026-12-27T00:00:00.000Z";
      const decision = evaluatePrelaunchPolicy({
        policy: {
          enabled: true,
          policyId: "stale-warn-pol",
          version: "7",
          expiresAt,
          onExpired: "warn_only",
          rules: [],
        },
        nowMs,
        target: { providerInstanceId: seatA, model: "any-model" },
      });
      expect(decision).toMatchObject({
        allowed: true,
        staleWarning: true,
        policyId: "stale-warn-pol",
        policyVersion: "7",
        expiresAt,
      });
      yield* logPrelaunchPolicyWarningIfStale(decision, {
        surface: "unit_test",
        providerInstanceId: seatA,
      }).pipe(Effect.provide(Logger.layer([logger])));
      expect(logs).toHaveLength(1);
      const entry = logs[0];
      expect(Array.isArray(entry)).toBe(true);
      if (Array.isArray(entry)) {
        expect(entry[0]).toBe("orchestration-prelaunch-policy.stale");
        expect(entry[1]).toMatchObject({
          policyId: "stale-warn-pol",
          policyVersion: "7",
          expiresAt,
        });
      }
    }),
  );

  it.effect(
    "emits orchestration-prelaunch-policy.stale warning on denial when onExpired is warn_only",
    () =>
      Effect.gen(function* () {
        const logs: Array<unknown> = [];
        const logger = Logger.make(({ message }) => {
          logs.push(message);
        });
        const expiresAt = "2026-12-27T00:00:00.000Z";
        const decisions = [
          evaluatePrelaunchPolicy({
            policy: {
              enabled: true,
              policyId: "stale-deny-pol",
              version: "8",
              expiresAt,
              onExpired: "warn_only",
              rules: [
                {
                  id: "deny-rule",
                  effect: "deny",
                  reason: "Blocked under stale warn_only policy.",
                  modelPatterns: ["denied-model"],
                },
              ],
            },
            nowMs,
            target: { providerInstanceId: seatA, model: "denied-model" },
          }),
          evaluatePrelaunchPolicy({
            policy: {
              enabled: true,
              policyId: "stale-deny-pol",
              version: "8",
              expiresAt,
              onExpired: "warn_only",
              rules: [
                {
                  id: "allow-only-rule",
                  effect: "allow_only",
                  reason: "Restricted under stale warn_only policy.",
                  projectIds: [projectAllowed],
                },
              ],
            },
            nowMs,
            target: { providerInstanceId: seatA, model: "any-model", projectId: projectOther },
          }),
          evaluatePrelaunchPolicy({
            policy: {
              enabled: true,
              policyId: "stale-deny-pol",
              version: "8",
              expiresAt,
              onExpired: "warn_only",
              rules: [
                {
                  id: "bad-expiry-rule",
                  effect: "deny",
                  reason: "Bad rule expiry.",
                  expiresAt: "not-a-timestamp",
                },
              ],
            },
            nowMs,
            target: { providerInstanceId: seatA, model: "any-model" },
          }),
          evaluatePrelaunchPolicy({
            policy: {
              enabled: true,
              policyId: "stale-deny-pol",
              version: "8",
              expiresAt,
              onExpired: "warn_only",
              rules: [
                {
                  id: "unresolved-driver-rule",
                  effect: "deny",
                  reason: "Driver scoped deny.",
                  drivers: [driverA],
                },
              ],
            },
            nowMs,
            target: { providerInstanceId: seatA, model: "any-model" },
          }),
        ];
        for (const decision of decisions) {
          expect(decision).toMatchObject({
            allowed: false,
            kind: "owner_policy_denied",
            staleWarning: true,
            policyId: "stale-deny-pol",
            policyVersion: "8",
            expiresAt,
          });
          yield* logPrelaunchPolicyWarningIfStale(decision, {
            surface: "unit_test_deny",
            providerInstanceId: seatA,
          }).pipe(Effect.provide(Logger.layer([logger])));
        }
        expect(logs).toHaveLength(decisions.length);
        for (const entry of logs) {
          expect(Array.isArray(entry)).toBe(true);
          if (Array.isArray(entry)) {
            expect(entry[0]).toBe("orchestration-prelaunch-policy.stale");
            expect(entry[1]).toMatchObject({
              policyId: "stale-deny-pol",
              policyVersion: "8",
              expiresAt,
            });
          }
        }
      }),
  );

  it("evaluateIncompleteModelIdentityPolicy fails closed on applicable model-pattern rules and allows unaffected targets", () => {
    const driverB = ProviderDriverKind.make("driver-beta");
    const nowMs = Date.parse("2026-12-01T00:00:00.000Z");
    const expiredAt = "2026-11-01T00:00:00.000Z";
    const detail = "Remote search truncated";

    // Disabled policy allows.
    expect(
      evaluateIncompleteModelIdentityPolicy({
        policy: { enabled: false, onExpired: "fail_closed", rules: [] },
        nowMs,
        target: { providerInstanceId: seatA, model: "unknown-model" },
        detail,
      }),
    ).toMatchObject({ allowed: true, active: false, evaluatedRuleCount: 0 });

    // Applicable model-pattern deny rule fails closed with detail prefix and stale metadata.
    const warnPolicy: OrchestrationPrelaunchPolicy = {
      enabled: true,
      policyId: "incomplete-pol",
      version: "3",
      approvalRef: "APR-99",
      expiresAt: expiredAt,
      onExpired: "warn_only",
      rules: [
        {
          id: "seat-only-rule",
          effect: "deny",
          reason: "Should be skipped because it has no modelPatterns.",
          providerInstanceIds: [seatA],
        },
        {
          id: "other-driver-model-rule",
          effect: "deny",
          reason: "Different driver.",
          drivers: [driverB],
          modelPatterns: ["blocked-*"],
        },
        {
          id: "other-role-model-rule",
          effect: "deny",
          reason: "Different role.",
          roles: ["review"],
          modelPatterns: ["blocked-*"],
        },
        {
          id: "matching-model-deny",
          effect: "deny",
          reason: "Blocked family.",
          drivers: [driverA],
          modelPatterns: ["blocked-*"],
        },
      ],
    };
    expect(
      evaluateIncompleteModelIdentityPolicy({
        policy: warnPolicy,
        nowMs,
        target: {
          driverKind: driverA,
          providerInstanceId: seatA,
          model: "unconfirmed-model",
          role: "implementation",
          projectId: projectAllowed,
        },
        detail,
      }),
    ).toEqual({
      allowed: false,
      kind: "owner_policy_denied",
      policyId: "incomplete-pol",
      policyVersion: "3",
      staleWarning: true,
      expiresAt: expiredAt,
      ruleId: "matching-model-deny",
      effect: "deny",
      approvalRef: "APR-99",
      reason: "Remote search truncated: Blocked family.",
    });

    // Applicable allow_only model-pattern rule denies out-of-scope project and allows in-scope project.
    const allowOnlyPolicy: OrchestrationPrelaunchPolicy = {
      enabled: true,
      policyId: "incomplete-allow-only",
      version: "1",
      onExpired: "fail_closed",
      rules: [
        {
          id: "model-allow-only",
          effect: "allow_only",
          reason: "Restricted model family.",
          modelPatterns: ["restricted-*"],
          projectIds: [projectAllowed],
        },
      ],
    };
    expect(
      evaluateIncompleteModelIdentityPolicy({
        policy: allowOnlyPolicy,
        nowMs,
        target: {
          driverKind: driverA,
          providerInstanceId: seatA,
          model: "unconfirmed-model",
          projectId: projectOther,
        },
        detail,
      }),
    ).toMatchObject({
      allowed: false,
      kind: "owner_policy_denied",
      ruleId: "model-allow-only",
      effect: "allow_only",
      reason: "Remote search truncated: Restricted model family.",
    });
    expect(
      evaluateIncompleteModelIdentityPolicy({
        policy: allowOnlyPolicy,
        nowMs,
        target: {
          driverKind: driverA,
          providerInstanceId: seatA,
          model: "unconfirmed-model",
          projectId: projectAllowed,
        },
        detail,
      }),
    ).toMatchObject({ allowed: true, active: true, evaluatedRuleCount: 1 });

    // Unresolved driver fails closed on driver-scoped model-pattern rules.
    expect(
      evaluateIncompleteModelIdentityPolicy({
        policy: {
          enabled: true,
          onExpired: "fail_closed",
          rules: [
            {
              id: "driver-scoped-model-deny",
              effect: "deny",
              reason: "Driver scoped model deny.",
              drivers: [driverA],
              modelPatterns: ["blocked-*"],
            },
          ],
        },
        nowMs,
        target: { providerInstanceId: seatA, model: "unconfirmed-model" },
        detail,
      }),
    ).toMatchObject({
      allowed: false,
      kind: "owner_policy_denied",
      ruleId: "driver-scoped-model-deny",
      effect: "deny",
      reason: "Remote search truncated: Driver scoped model deny.",
    });

    // Only seat/project rules (no modelPatterns) allow under warn_only and keep staleWarning.
    expect(
      evaluateIncompleteModelIdentityPolicy({
        policy: {
          enabled: true,
          policyId: "seat-only-pol",
          version: "2",
          expiresAt: expiredAt,
          onExpired: "warn_only",
          rules: [
            {
              id: "seat-rule",
              effect: "deny",
              reason: "Seat rule only.",
              providerInstanceIds: [seatA],
            },
          ],
        },
        nowMs,
        target: { driverKind: driverA, providerInstanceId: seatA, model: "unconfirmed-model" },
        detail,
      }),
    ).toMatchObject({
      allowed: true,
      active: true,
      evaluatedRuleCount: 0,
      staleWarning: true,
      expiresAt: expiredAt,
    });

    // Expired fail_closed policy returns owner_policy_stale.
    expect(
      evaluateIncompleteModelIdentityPolicy({
        policy: {
          enabled: true,
          expiresAt: expiredAt,
          onExpired: "fail_closed",
          rules: [],
        },
        nowMs,
        target: { driverKind: driverA, providerInstanceId: seatA, model: "unconfirmed-model" },
        detail,
      }),
    ).toMatchObject({
      allowed: false,
      kind: "owner_policy_stale",
      expiresAt: expiredAt,
    });

    // Unparseable rule expiry fails closed; expired model-pattern rule is skipped.
    expect(
      evaluateIncompleteModelIdentityPolicy({
        policy: {
          enabled: true,
          onExpired: "fail_closed",
          rules: [
            {
              id: "bad-rule-expiry",
              effect: "deny",
              reason: "Bad expiry.",
              expiresAt: "invalid-date",
              modelPatterns: ["blocked-*"],
            },
          ],
        },
        nowMs,
        target: { driverKind: driverA, providerInstanceId: seatA, model: "unconfirmed-model" },
        detail,
      }),
    ).toMatchObject({
      allowed: false,
      kind: "owner_policy_denied",
      ruleId: "bad-rule-expiry",
    });
    expect(
      evaluateIncompleteModelIdentityPolicy({
        policy: {
          enabled: true,
          onExpired: "fail_closed",
          rules: [
            {
              id: "expired-model-rule",
              effect: "deny",
              reason: "Already expired.",
              expiresAt: expiredAt,
              modelPatterns: ["blocked-*"],
            },
          ],
        },
        nowMs,
        target: { driverKind: driverA, providerInstanceId: seatA, model: "unconfirmed-model" },
        detail,
      }),
    ).toMatchObject({ allowed: true, active: true, evaluatedRuleCount: 0 });
  });

  it("synthesizes reasoning option suffix aliases without false positives on non-reasoning options", () => {
    const suffixPolicy: OrchestrationPrelaunchPolicy = {
      enabled: true,
      policyId: "suffix-options-pol",
      version: "1",
      onExpired: "fail_closed",
      rules: [
        {
          id: "deny-high-suffix",
          effect: "deny",
          reason: "High reasoning variants are blocked.",
          modelPatterns: ["*-high"],
        },
      ],
    };

    const genericAliases = collectProviderModelAliases({
      provider: {
        driver: driverA,
        models: [
          {
            slug: "base-family",
            name: "Base Family",
            aliases: ["family-alias"],
            capabilities: null,
          },
        ],
      },
      model: "base-family",
      options: [{ id: "thought_level", value: "high" }],
    });
    expect(genericAliases).toContain("base-family-high");
    expect(genericAliases).toContain("family-alias-high");
    expect(
      evaluatePrelaunchPolicy({
        policy: suffixPolicy,
        nowMs,
        target: {
          driverKind: driverA,
          providerInstanceId: seatA,
          model: "base-family",
          modelAliases: genericAliases,
        },
      }),
    ).toMatchObject({ allowed: false, kind: "owner_policy_denied", ruleId: "deny-high-suffix" });

    const descriptorProvider = {
      driver: driverA,
      models: [
        {
          slug: "custom-model",
          name: "Custom Model",
          capabilities: {
            optionDescriptors: [
              {
                id: "depth_mode",
                label: "Depth",
                type: "select" as const,
                role: "reasoning" as const,
                options: [{ id: "high", label: "High" }],
              },
            ],
          },
        },
      ],
    };
    const descriptorAliases = collectProviderModelAliases({
      provider: descriptorProvider,
      model: "custom-model",
      options: [{ id: "depth_mode", value: "high" }],
    });
    expect(descriptorAliases).toContain("custom-model-high");
    expect(
      evaluatePrelaunchPolicy({
        policy: suffixPolicy,
        nowMs,
        target: {
          driverKind: driverA,
          providerInstanceId: seatA,
          model: "custom-model",
          modelAliases: descriptorAliases,
        },
      }),
    ).toMatchObject({ allowed: false, kind: "owner_policy_denied", ruleId: "deny-high-suffix" });

    const alreadySuffixed = collectProviderModelAliases({
      provider: undefined,
      model: "base-family-high",
      options: [{ id: "effort", value: "high" }],
    });
    expect(alreadySuffixed).not.toContain("base-family-high-high");

    const nonReasoningAliases = collectProviderModelAliases({
      provider: descriptorProvider,
      model: "custom-model",
      options: [
        { id: "agent", value: "high" },
        { id: "thought_level", value: "high" },
        { id: "effort", value: true },
      ],
    });
    expect(nonReasoningAliases).not.toContain("custom-model-high");
    expect(nonReasoningAliases).not.toContain("custom-model-true");
    expect(
      evaluatePrelaunchPolicy({
        policy: suffixPolicy,
        nowMs,
        target: {
          driverKind: driverA,
          providerInstanceId: seatA,
          model: "custom-model",
          modelAliases: nonReasoningAliases,
        },
      }),
    ).toMatchObject({ allowed: true, active: true });
  });

  it("synthesizes reasoning suffixes from resolved legacy base family slug and aliases", () => {
    const legacyFamilyProvider = {
      driver: ProviderDriverKind.make("antigravity"),
      models: [
        {
          slug: "base-family",
          name: "Base Family",
          aliases: ["family-alias"],
          capabilities: {
            optionDescriptors: [
              {
                id: "depth_mode",
                label: "Depth",
                type: "select" as const,
                role: "reasoning" as const,
                options: [
                  { id: "low", label: "Low" },
                  { id: "max", label: "Max" },
                ],
              },
            ],
          },
        },
      ],
    };
    const legacyAliases = collectProviderModelAliases({
      provider: legacyFamilyProvider,
      model: "base-family-legacy",
      options: [{ id: "depth_mode", value: "max" }],
    });
    expect(legacyAliases).toContain("base-family-max");
    expect(legacyAliases).toContain("family-alias-max");
    expect(legacyAliases).toContain("base-family-legacy-max");

    const aliasSuffixPolicy: OrchestrationPrelaunchPolicy = {
      enabled: true,
      policyId: "legacy-family-suffix-pol",
      version: "1",
      onExpired: "fail_closed",
      rules: [
        {
          id: "deny-family-alias-max",
          effect: "deny",
          reason: "Alias max variant is blocked.",
          modelPatterns: ["family-alias-max"],
        },
      ],
    };
    expect(
      evaluatePrelaunchPolicy({
        policy: aliasSuffixPolicy,
        nowMs,
        target: {
          driverKind: ProviderDriverKind.make("antigravity"),
          providerInstanceId: seatA,
          model: "base-family-legacy",
          modelAliases: legacyAliases,
        },
      }),
    ).toMatchObject({
      allowed: false,
      kind: "owner_policy_denied",
      ruleId: "deny-family-alias-max",
    });

    const advertisedWithoutDescriptorProvider = {
      driver: ProviderDriverKind.make("antigravity"),
      models: [
        ...legacyFamilyProvider.models,
        {
          slug: "base-family-preview",
          name: "Base Family Preview",
          capabilities: null,
        },
      ],
    };
    const fallbackAliases = collectProviderModelAliases({
      provider: advertisedWithoutDescriptorProvider,
      model: "base-family-preview",
      options: [{ id: "depth_mode", value: "max" }],
    });
    expect(fallbackAliases).toContain("base-family-max");
    expect(fallbackAliases).toContain("family-alias-max");

    const aliasVariantProvider = {
      driver: ProviderDriverKind.make("antigravity"),
      models: [
        ...legacyFamilyProvider.models,
        {
          slug: "base-family-very-high",
          name: "Base Family Very High",
          aliases: ["base-family-max-alias"],
          capabilities: null,
        },
      ],
    };
    const aliasVariantAliases = collectProviderModelAliases({
      provider: aliasVariantProvider,
      model: "base-family-max-alias",
      options: [{ id: "depth_mode", value: "max" }],
    });
    expect(aliasVariantAliases).toContain("base-family-very-high");
    expect(aliasVariantAliases).toContain("base-family");
    expect(aliasVariantAliases).toContain("family-alias");
    expect(aliasVariantAliases).toContain("family-alias-max");
  });

  it("keeps extraNames as policy candidates without letting names hijack alias or slug lookup", () => {
    const provider = {
      driver: ProviderDriverKind.make("codex"),
      models: [
        {
          slug: "Model-X",
          name: "Shared Label",
          extraNames: ["Alt Label"],
          aliases: ["x-alias"],
          capabilities: null,
        },
        {
          slug: "model-y",
          name: "Model Y",
          aliases: ["Shared Label", "model-x-alias"],
          capabilities: null,
        },
        {
          slug: "model-x-alias",
          name: "Model X Alias Slug",
          capabilities: null,
        },
      ],
    };
    const sharedAliases = collectProviderModelAliases({
      provider,
      model: "Shared Label",
    });
    expect(sharedAliases).toContain("model-y");
    expect(sharedAliases).not.toContain("Model-X");

    const xAliases = collectProviderModelAliases({
      provider,
      model: "model-x",
    });
    expect(xAliases).toContain("model-x");
    expect(xAliases).toContain("Shared Label");
    expect(xAliases).toContain("Alt Label");
    expect(xAliases).not.toContain("model-y");

    const slugWinsAliases = collectProviderModelAliases({
      provider,
      model: "MODEL-X-ALIAS",
    });
    expect(slugWinsAliases).toContain("MODEL-X-ALIAS");
    expect(slugWinsAliases).toContain("Model X Alias Slug");
    expect(slugWinsAliases).not.toContain("model-y");
  });
});
