import {
  DEFAULT_MODEL_BY_PROVIDER,
  defaultInstanceIdForDriver,
  OrchestratorMcpFailure,
  type OrchestrationPrelaunchPolicy,
  type OrchestrationPrelaunchPolicyRule,
  type OrchestrationPrelaunchRuleEffect,
  type OrchestrationPrelaunchTaskRole,
  type ProjectId,
  ProviderDriverKind,
  type ProviderInstanceId,
  type ProviderOptionSelection,
  type ServerProvider,
  type ServerSettings,
} from "@t3tools/contracts";
import * as Effect from "effect/Effect";
import * as Option from "effect/Option";

export interface PrelaunchPolicyTarget {
  readonly driverKind?: ProviderDriverKind | undefined;
  readonly providerInstanceId: ProviderInstanceId;
  readonly model?: string | undefined;
  readonly modelAliases?: ReadonlyArray<string> | undefined;
  readonly role?: OrchestrationPrelaunchTaskRole | undefined;
  readonly projectId?: ProjectId | undefined;
}

export interface PrelaunchPolicyAllowed {
  readonly allowed: true;
  readonly active: boolean;
  readonly evaluatedRuleCount: number;
  readonly policyId?: string | undefined;
  readonly policyVersion?: string | undefined;
  readonly staleWarning?: true;
  readonly expiresAt?: string | undefined;
}

export interface PrelaunchPolicyStaleDenial {
  readonly allowed: false;
  readonly kind: "owner_policy_stale";
  readonly policyId?: string | undefined;
  readonly policyVersion?: string | undefined;
  readonly approvalRef?: string | undefined;
  readonly expiresAt: string;
  readonly reason: string;
}

export interface PrelaunchPolicyRuleDenial {
  readonly allowed: false;
  readonly kind: "owner_policy_denied";
  readonly policyId?: string | undefined;
  readonly policyVersion?: string | undefined;
  readonly staleWarning?: true;
  readonly expiresAt?: string | undefined;
  readonly ruleId: string;
  readonly effect: OrchestrationPrelaunchRuleEffect;
  readonly approvalRef?: string | undefined;
  readonly reason: string;
}

export type PrelaunchPolicyDenial = PrelaunchPolicyStaleDenial | PrelaunchPolicyRuleDenial;
export type PrelaunchPolicyDecision = PrelaunchPolicyAllowed | PrelaunchPolicyDenial;

const hasItems = (value: ReadonlyArray<unknown> | undefined): boolean =>
  value !== undefined && value.length > 0;

function policyMeta(policy: OrchestrationPrelaunchPolicy) {
  return {
    ...(policy.policyId === undefined ? {} : { policyId: policy.policyId }),
    ...(policy.version === undefined ? {} : { policyVersion: policy.version }),
  };
}

/** ReDoS-safe case-insensitive wildcard glob matcher supporting `*`. */
export function matchesModelPattern(pattern: string, candidate: string): boolean {
  const normalizedPattern = pattern.trim().toLowerCase();
  const normalizedCandidate = candidate.trim().toLowerCase();
  if (normalizedPattern.length === 0 || normalizedCandidate.length === 0) {
    return false;
  }
  if (!normalizedPattern.includes("*")) {
    return normalizedCandidate === normalizedPattern;
  }
  const rawParts = normalizedPattern.split("*");
  const startsWithWildcard = normalizedPattern.startsWith("*");
  const endsWithWildcard = normalizedPattern.endsWith("*");
  const parts = rawParts.filter((part) => part.length > 0);
  if (parts.length === 0) {
    return true;
  }

  let cursor = 0;
  let startIndex = 0;
  let endIndex = parts.length;

  if (!startsWithWildcard) {
    const prefix = parts[0]!;
    if (!normalizedCandidate.startsWith(prefix)) {
      return false;
    }
    cursor = prefix.length;
    startIndex = 1;
  }

  let suffix = "";
  if (!endsWithWildcard && endIndex > startIndex) {
    suffix = parts[endIndex - 1]!;
    if (!normalizedCandidate.endsWith(suffix)) {
      return false;
    }
    endIndex -= 1;
  }

  const maxEnd = normalizedCandidate.length - suffix.length;
  if (cursor > maxEnd) {
    return false;
  }

  for (let i = startIndex; i < endIndex; i += 1) {
    const segment = parts[i]!;
    const found = normalizedCandidate.indexOf(segment, cursor);
    if (found === -1 || found + segment.length > maxEnd) {
      return false;
    }
    cursor = found + segment.length;
  }

  return true;
}

export function collectModelCandidates(
  ...values: ReadonlyArray<string | undefined | null>
): ReadonlyArray<string> {
  const seen = new Set<string>();
  const out: Array<string> = [];
  for (const raw of values) {
    if (typeof raw !== "string") continue;
    const trimmed = raw.trim();
    if (trimmed.length === 0) continue;
    const key = trimmed.toLowerCase();
    if (seen.has(key)) continue;
    seen.add(key);
    out.push(trimmed);
  }
  return out;
}

type ProviderModelSummary = {
  readonly slug: string;
  readonly name: string;
  readonly extraNames?: ReadonlyArray<string> | undefined;
  readonly aliases?: ReadonlyArray<string> | undefined;
  readonly capabilities?: ServerProvider["models"][number]["capabilities"];
};

export type PrelaunchPolicyProviderSummary = {
  readonly driver: ProviderDriverKind;
  readonly models: ReadonlyArray<ProviderModelSummary>;
};

export function findAdvertisedProviderModel<
  T extends {
    readonly slug: string;
    readonly aliases?: ReadonlyArray<string> | undefined;
  },
>(provider: { readonly models: ReadonlyArray<T> } | undefined, model: string): T | undefined {
  if (provider === undefined) return undefined;
  const lowerModel = model.toLowerCase();
  return (
    provider.models.find((candidate) => candidate.slug === model) ??
    provider.models.find((candidate) => candidate.slug.toLowerCase() === lowerModel) ??
    provider.models.find((candidate) =>
      candidate.aliases?.some((alias) => alias.toLowerCase() === lowerModel),
    )
  );
}

export function canonicalizeAdvertisedModelSlug<
  T extends {
    readonly slug: string;
    readonly aliases?: ReadonlyArray<string> | undefined;
  },
>(provider: { readonly models: ReadonlyArray<T> } | undefined, model: string): string {
  const advertised = findAdvertisedProviderModel(provider, model);
  return advertised !== undefined && advertised.slug.toLowerCase() === model.toLowerCase()
    ? advertised.slug
    : model;
}

/**
 * Mirrors AntigravityAcpSupport.ts legacy prefix-family matching: match the
 * longest advertised slug where `model` starts with `${slug}-`, even when no
 * reasoning option descriptor exists or `model` itself is advertised.
 */
function findLegacyAntigravityBaseModel(
  provider: PrelaunchPolicyProviderSummary | undefined,
  model: string,
) {
  if (provider?.driver !== "antigravity") return undefined;
  const lowerModel = model.toLowerCase();
  return provider.models
    .filter((candidate) => lowerModel.startsWith(`${candidate.slug.toLowerCase()}-`))
    .toSorted((left, right) => right.slug.length - left.slug.length)[0];
}

/** Extracts base family slug when a model id carries a reasoning option suffix. */
function findSuffixedBaseModel(
  provider: PrelaunchPolicyProviderSummary | undefined,
  model: string,
) {
  if (provider === undefined) return undefined;
  const separator = model.lastIndexOf("-");
  if (separator <= 0) return undefined;
  const family = model.slice(0, separator);
  const value = model.slice(separator + 1);
  const baseModel =
    provider.models.find((candidate) => candidate.slug === family) ??
    provider.models.find((candidate) => candidate.slug.toLowerCase() === family.toLowerCase());
  if (baseModel === undefined) return undefined;
  const hasMatchingReasoningOption = baseModel.capabilities?.optionDescriptors?.some(
    (descriptor) =>
      descriptor.type === "select" &&
      descriptor.role === "reasoning" &&
      descriptor.options.some((choice) => choice.id === value),
  );
  return hasMatchingReasoningOption ? baseModel : undefined;
}

const GENERIC_REASONING_OPTION_IDS = new Set([
  "effort",
  "reasoningEffort",
  "reasoning_effort",
  "thought_level",
  "thoughtLevel",
  "thinking_level",
  "thinkingLevel",
  "thinking",
]);

export function isGenericReasoningOptionId(optionId: string): boolean {
  return GENERIC_REASONING_OPTION_IDS.has(optionId);
}

/** A folder's own provider config can add models that only its workspace snapshot lists. */
export const withWorkspaceModels = (
  providers: ReadonlyArray<ServerProvider>,
  cwd: string | undefined,
): ReadonlyArray<ServerProvider> =>
  cwd === undefined
    ? providers
    : providers.map((provider) => {
        const models = provider.workspaceSnapshots?.find(
          (snapshot) => snapshot.cwd === cwd,
        )?.models;
        return models === undefined ? provider : { ...provider, models };
      });

/** Resolves a thread's model-catalog folder, falling back to its project root. */
export const resolveThreadWorkspaceCwd = <E>(
  thread: { readonly worktreePath: string | null; readonly projectId: ProjectId },
  getProjectById: (
    projectId: ProjectId,
  ) => Effect.Effect<Option.Option<{ readonly workspaceRoot: string }>, E>,
): Effect.Effect<string | undefined> =>
  thread.worktreePath
    ? Effect.succeed(thread.worktreePath)
    : getProjectById(thread.projectId).pipe(
        Effect.map((project) =>
          Option.getOrUndefined(Option.map(project, ({ workspaceRoot }) => workspaceRoot)),
        ),
        Effect.orElseSucceed(() => undefined),
      );

export function messageRequiresPrelaunchPolicy(input: {
  readonly scheduledTaskId?: unknown;
  readonly creationSource?: string | undefined;
}): boolean {
  return input.scheduledTaskId !== undefined || input.creationSource === "mcp";
}

export function extractPrelaunchPolicyDenialMessage(error: unknown): string | undefined {
  if (typeof error === "string") {
    return error.startsWith("[owner-policy]") ? error : undefined;
  }
  if (typeof error === "object" && error !== null) {
    if (
      "cause" in error &&
      typeof error.cause === "string" &&
      error.cause.startsWith("[owner-policy]")
    ) {
      return error.cause;
    }
    if (
      "message" in error &&
      typeof error.message === "string" &&
      error.message.includes("[owner-policy]")
    ) {
      return error.message.slice(error.message.indexOf("[owner-policy]"));
    }
  }
  return undefined;
}

function collectReasoningOptionSuffixes(
  advertised: ProviderModelSummary | undefined,
  options: ReadonlyArray<ProviderOptionSelection> | undefined,
): ReadonlyArray<string> {
  if (options === undefined || options.length === 0) return [];
  const descriptorReasoningIds =
    advertised?.capabilities?.optionDescriptors
      ?.filter((descriptor) => descriptor.type === "select" && descriptor.role === "reasoning")
      .map((descriptor) => descriptor.id) ?? [];
  const allowedIds =
    descriptorReasoningIds.length > 0
      ? new Set(descriptorReasoningIds)
      : GENERIC_REASONING_OPTION_IDS;
  const suffixes: Array<string> = [];
  for (const option of options) {
    if (!allowedIds.has(option.id)) continue;
    if (typeof option.value !== "string") continue;
    const trimmed = option.value.trim();
    if (trimmed.length === 0) continue;
    suffixes.push(trimmed);
  }
  return suffixes;
}

export function collectProviderModelAliases(input: {
  readonly provider: PrelaunchPolicyProviderSummary | undefined;
  readonly model: string;
  readonly extraValues?: ReadonlyArray<string | undefined>;
  readonly options?: ReadonlyArray<ProviderOptionSelection> | undefined;
}): ReadonlyArray<string> {
  const seeds = collectModelCandidates(input.model, ...(input.extraValues ?? []));
  const extras: Array<string | undefined> = [];
  for (const seed of seeds) {
    const advertised = findAdvertisedProviderModel(input.provider, seed);
    if (advertised !== undefined) {
      extras.push(
        advertised.slug,
        advertised.name,
        ...(advertised.extraNames ?? []),
        ...(advertised.aliases ?? []),
      );
    }
    const legacyAntigravityBase =
      findLegacyAntigravityBaseModel(input.provider, advertised?.slug ?? seed) ??
      (advertised !== undefined && advertised.slug.toLowerCase() !== seed.toLowerCase()
        ? findLegacyAntigravityBaseModel(input.provider, seed)
        : undefined);
    if (legacyAntigravityBase !== undefined) {
      extras.push(
        legacyAntigravityBase.slug,
        legacyAntigravityBase.name,
        ...(legacyAntigravityBase.extraNames ?? []),
        ...(legacyAntigravityBase.aliases ?? []),
      );
    }
    const suffixedBase =
      advertised === undefined ? findSuffixedBaseModel(input.provider, seed) : undefined;
    if (suffixedBase !== undefined) {
      extras.push(
        suffixedBase.slug,
        suffixedBase.name,
        ...(suffixedBase.extraNames ?? []),
        ...(suffixedBase.aliases ?? []),
      );
    }
    const advertisedHasReasoningDescriptor =
      advertised?.capabilities?.optionDescriptors?.some(
        (descriptor) => descriptor.type === "select" && descriptor.role === "reasoning",
      ) === true;
    const descriptorSource = advertisedHasReasoningDescriptor
      ? advertised
      : (legacyAntigravityBase ?? suffixedBase ?? advertised);
    const reasoningSuffixes = collectReasoningOptionSuffixes(descriptorSource, input.options);
    if (reasoningSuffixes.length > 0) {
      const familyEntries = [advertised, legacyAntigravityBase, suffixedBase].filter(
        (family): family is ProviderModelSummary => family !== undefined,
      );
      const bases = [
        seed,
        ...familyEntries.flatMap((family) => [family.slug, ...(family.aliases ?? [])]),
      ];
      for (const suffix of reasoningSuffixes) {
        const lowerSuffix = `-${suffix.toLowerCase()}`;
        for (const base of bases) {
          if (!base.toLowerCase().endsWith(lowerSuffix)) {
            extras.push(`${base}-${suffix}`);
          }
        }
      }
    }
  }
  return collectModelCandidates(...seeds, ...extras);
}

function defaultDriverForInstanceId(
  instanceId: ProviderInstanceId,
): ProviderDriverKind | undefined {
  for (const key of Object.keys(DEFAULT_MODEL_BY_PROVIDER)) {
    const driver = ProviderDriverKind.make(key);
    if (defaultInstanceIdForDriver(driver) === instanceId) {
      return driver;
    }
  }
  return undefined;
}

export function resolveProviderDriverKind(
  provider: Pick<ServerProvider, "driver"> | undefined,
  settings: Pick<ServerSettings, "providerInstances">,
  instanceId: ProviderInstanceId,
): ProviderDriverKind | undefined {
  return (
    provider?.driver ??
    settings.providerInstances[instanceId]?.driver ??
    defaultDriverForInstanceId(instanceId)
  );
}

function matchesNonDriverRuleSubject(
  rule: OrchestrationPrelaunchPolicyRule,
  target: PrelaunchPolicyTarget,
  candidates: ReadonlyArray<string>,
): boolean {
  if (hasItems(rule.providerInstanceIds)) {
    if (!rule.providerInstanceIds!.includes(target.providerInstanceId)) {
      return false;
    }
  }
  if (hasItems(rule.modelPatterns)) {
    if (
      candidates.length === 0 ||
      !candidates.some((candidate) =>
        rule.modelPatterns!.some((pattern) => matchesModelPattern(pattern, candidate)),
      )
    ) {
      return false;
    }
  }
  return true;
}

function matchesRuleProjectScope(
  rule: OrchestrationPrelaunchPolicyRule,
  projectId: ProjectId | undefined,
): boolean {
  return (
    !hasItems(rule.projectIds) || (projectId !== undefined && rule.projectIds!.includes(projectId))
  );
}

function matchesRuleRoleScope(
  rule: OrchestrationPrelaunchPolicyRule,
  role: OrchestrationPrelaunchTaskRole | undefined,
): boolean {
  return !hasItems(rule.roles) || (role !== undefined && rule.roles!.includes(role));
}

function evaluatePrelaunchPolicyCore(
  input: {
    readonly policy: OrchestrationPrelaunchPolicy;
    readonly nowMs: number;
    readonly target: PrelaunchPolicyTarget;
  },
  incompleteModelIdentityDetail: string | undefined,
): PrelaunchPolicyDecision {
  const { policy, nowMs, target } = input;
  const meta = policyMeta(policy);
  if (!policy.enabled) {
    return {
      allowed: true,
      active: false,
      evaluatedRuleCount: 0,
      ...meta,
    };
  }

  let staleWarning = false;
  if (policy.expiresAt !== undefined) {
    const parsedExpiresAt = Date.parse(policy.expiresAt);
    if (!Number.isFinite(parsedExpiresAt) || nowMs > parsedExpiresAt) {
      if (policy.onExpired === "fail_closed") {
        return {
          allowed: false,
          kind: "owner_policy_stale",
          ...meta,
          ...(policy.approvalRef === undefined ? {} : { approvalRef: policy.approvalRef }),
          expiresAt: policy.expiresAt,
          reason: "Owner prelaunch policy snapshot has expired and requires refresh before launch.",
        };
      }
      staleWarning = true;
    }
  }

  const staleMeta = staleWarning
    ? {
        staleWarning: true as const,
        ...(policy.expiresAt === undefined ? {} : { expiresAt: policy.expiresAt }),
      }
    : {};
  const candidates = collectModelCandidates(target.model, ...(target.modelAliases ?? []));
  let evaluatedRuleCount = 0;

  for (const rule of policy.rules) {
    const approvalRef = rule.approvalRef ?? policy.approvalRef;
    if (rule.expiresAt !== undefined) {
      const ruleExpiresAtMs = Date.parse(rule.expiresAt);
      if (!Number.isFinite(ruleExpiresAtMs)) {
        return {
          allowed: false,
          kind: "owner_policy_denied",
          ...meta,
          ...staleMeta,
          ruleId: rule.id,
          effect: rule.effect,
          ...(approvalRef === undefined ? {} : { approvalRef }),
          reason: `Rule ${rule.id} has an unparseable expiresAt timestamp; failing closed.`,
        };
      }
      if (nowMs > ruleExpiresAtMs) {
        continue;
      }
    }

    evaluatedRuleCount += 1;
    const matchesSubject =
      incompleteModelIdentityDetail === undefined
        ? matchesNonDriverRuleSubject(rule, target, candidates)
        : !hasItems(rule.providerInstanceIds) ||
          rule.providerInstanceIds!.includes(target.providerInstanceId);
    if (!matchesSubject) {
      continue;
    }

    const matchesProject = matchesRuleProjectScope(rule, target.projectId);
    const matchesRole = matchesRuleRoleScope(rule, target.role);
    const reason =
      incompleteModelIdentityDetail === undefined
        ? rule.reason
        : `${incompleteModelIdentityDetail}: ${rule.reason}`;

    if (hasItems(rule.drivers) && target.driverKind === undefined) {
      if (rule.effect === "deny") {
        if (matchesProject && matchesRole) {
          return {
            allowed: false,
            kind: "owner_policy_denied",
            ...meta,
            ...staleMeta,
            ruleId: rule.id,
            effect: "deny",
            ...(approvalRef === undefined ? {} : { approvalRef }),
            reason:
              incompleteModelIdentityDetail === undefined
                ? `Driver could not be resolved to verify driver-scoped policy rule: ${rule.reason}`
                : reason,
          };
        }
        continue;
      }
      if (!matchesProject || !matchesRole) {
        return {
          allowed: false,
          kind: "owner_policy_denied",
          ...meta,
          ...staleMeta,
          ruleId: rule.id,
          effect: "allow_only",
          ...(approvalRef === undefined ? {} : { approvalRef }),
          reason:
            incompleteModelIdentityDetail === undefined
              ? `Driver could not be resolved to verify driver-scoped allow_only policy rule: ${rule.reason}`
              : reason,
        };
      }
      continue;
    }

    if (hasItems(rule.drivers) && !rule.drivers!.includes(target.driverKind!)) {
      continue;
    }

    if (rule.effect === "deny") {
      if (matchesProject && matchesRole) {
        return {
          allowed: false,
          kind: "owner_policy_denied",
          ...meta,
          ...staleMeta,
          ruleId: rule.id,
          effect: "deny",
          ...(approvalRef === undefined ? {} : { approvalRef }),
          reason,
        };
      }
      continue;
    }

    if (!matchesProject || !matchesRole) {
      return {
        allowed: false,
        kind: "owner_policy_denied",
        ...meta,
        ...staleMeta,
        ruleId: rule.id,
        effect: "allow_only",
        ...(approvalRef === undefined ? {} : { approvalRef }),
        reason,
      };
    }
  }

  return {
    allowed: true,
    active: true,
    evaluatedRuleCount,
    ...meta,
    ...staleMeta,
  };
}

export function evaluatePrelaunchPolicy(input: {
  readonly policy: OrchestrationPrelaunchPolicy;
  readonly nowMs: number;
  readonly target: PrelaunchPolicyTarget;
}): PrelaunchPolicyDecision {
  return evaluatePrelaunchPolicyCore(input, undefined);
}

/** Fails closed for applicable model-pattern rules when remote model identity is incomplete. */
export function evaluateIncompleteModelIdentityPolicy(input: {
  readonly policy: OrchestrationPrelaunchPolicy;
  readonly nowMs: number;
  readonly target: {
    readonly driverKind?: ProviderDriverKind | undefined;
    readonly providerInstanceId: ProviderInstanceId;
    readonly model: string;
    readonly role?: OrchestrationPrelaunchTaskRole | undefined;
    readonly projectId?: ProjectId | undefined;
  };
  readonly detail: string;
}): PrelaunchPolicyDecision {
  return evaluatePrelaunchPolicyCore(
    {
      policy: {
        ...input.policy,
        rules: input.policy.rules.filter((rule) => hasItems(rule.modelPatterns)),
      },
      nowMs: input.nowMs,
      target: input.target,
    },
    input.detail,
  );
}

/** Evaluates only rules without modelPatterns so a model rule never disables an entire seat. */
export function evaluateSeatPrelaunchPolicy(input: {
  readonly policy: OrchestrationPrelaunchPolicy;
  readonly nowMs: number;
  readonly target: {
    readonly driverKind?: ProviderDriverKind | undefined;
    readonly providerInstanceId: ProviderInstanceId;
    readonly role?: OrchestrationPrelaunchTaskRole | undefined;
    readonly projectId?: ProjectId | undefined;
  };
}): PrelaunchPolicyDecision {
  return evaluatePrelaunchPolicy({
    policy: {
      ...input.policy,
      rules: input.policy.rules.filter((rule) => !hasItems(rule.modelPatterns)),
    },
    nowMs: input.nowMs,
    target: input.target,
  });
}

/** Evaluates only rules without modelPatterns or roles so scoped rules do not hide a seat. */
export function evaluateCatalogSeatPrelaunchPolicy(input: {
  readonly policy: OrchestrationPrelaunchPolicy;
  readonly nowMs: number;
  readonly target: {
    readonly driverKind?: ProviderDriverKind | undefined;
    readonly providerInstanceId: ProviderInstanceId;
    readonly projectId?: ProjectId | undefined;
  };
}): PrelaunchPolicyDecision {
  return evaluatePrelaunchPolicy({
    policy: {
      ...input.policy,
      rules: input.policy.rules.filter(
        (rule) => !hasItems(rule.modelPatterns) && !hasItems(rule.roles),
      ),
    },
    nowMs: input.nowMs,
    target: input.target,
  });
}

export function stalePolicyWarningDecision(
  policy: OrchestrationPrelaunchPolicy,
  nowMs: number,
): PrelaunchPolicyAllowed | undefined {
  if (!policy.enabled || policy.onExpired !== "warn_only" || policy.expiresAt === undefined) {
    return undefined;
  }
  const parsedExpiresAt = Date.parse(policy.expiresAt);
  if (Number.isFinite(parsedExpiresAt) && nowMs <= parsedExpiresAt) {
    return undefined;
  }
  return {
    allowed: true,
    active: true,
    evaluatedRuleCount: 0,
    ...policyMeta(policy),
    staleWarning: true,
    expiresAt: policy.expiresAt,
  };
}

export function logPrelaunchPolicyWarningIfStale(
  decision: PrelaunchPolicyDecision,
  context?: {
    readonly surface?: string | undefined;
    readonly providerInstanceId?: ProviderInstanceId | undefined;
    readonly model?: string | undefined;
    readonly projectId?: ProjectId | undefined;
  },
): Effect.Effect<void> {
  if (
    (!decision.allowed && decision.kind === "owner_policy_stale") ||
    decision.staleWarning !== true
  ) {
    return Effect.void;
  }
  return Effect.logWarning("orchestration-prelaunch-policy.stale", {
    ...(decision.policyId === undefined ? {} : { policyId: decision.policyId }),
    ...(decision.policyVersion === undefined ? {} : { policyVersion: decision.policyVersion }),
    ...(decision.expiresAt === undefined ? {} : { expiresAt: decision.expiresAt }),
    ...(context?.surface === undefined ? {} : { surface: context.surface }),
    ...(context?.providerInstanceId === undefined
      ? {}
      : { providerInstanceId: context.providerInstanceId }),
    ...(context?.model === undefined ? {} : { model: context.model }),
    ...(context?.projectId === undefined ? {} : { projectId: context.projectId }),
  });
}

/** Evaluates only rules without roles so role-scoped rules stay visible in the general catalog. */
export function evaluateCatalogModelPrelaunchPolicy(input: {
  readonly policy: OrchestrationPrelaunchPolicy;
  readonly nowMs: number;
  readonly target: {
    readonly driverKind?: ProviderDriverKind | undefined;
    readonly providerInstanceId: ProviderInstanceId;
    readonly model: string;
    readonly modelAliases?: ReadonlyArray<string> | undefined;
    readonly projectId?: ProjectId | undefined;
  };
}): PrelaunchPolicyDecision {
  return evaluatePrelaunchPolicy({
    policy: {
      ...input.policy,
      rules: input.policy.rules.filter((rule) => !hasItems(rule.roles)),
    },
    nowMs: input.nowMs,
    target: input.target,
  });
}

function formatPolicyMetaFields(decision: PrelaunchPolicyDenial): string {
  const fields: Array<string> = [];
  if (decision.policyId !== undefined) fields.push(`policyId=${decision.policyId}`);
  if (decision.policyVersion !== undefined) fields.push(`version=${decision.policyVersion}`);
  if (decision.kind === "owner_policy_stale") {
    fields.push("ruleId=stale");
    fields.push(`expiresAt=${decision.expiresAt}`);
  } else {
    fields.push(`ruleId=${decision.ruleId}`);
    fields.push(`effect=${decision.effect}`);
  }
  if (decision.approvalRef !== undefined) fields.push(`approvalRef=${decision.approvalRef}`);
  return fields.join(", ");
}

export function formatPrelaunchPolicyDenial(decision: PrelaunchPolicyDenial): string {
  const details = formatPolicyMetaFields(decision);
  return `[owner-policy] Owner prelaunch policy denied launch (${details}): ${decision.reason} (Owner policy refusal, not platform capability unavailability.)`;
}

export function formatAllModelsBlockedConstraint(policy: OrchestrationPrelaunchPolicy): string {
  const fields: Array<string> = [];
  if (policy.policyId !== undefined) fields.push(`policyId=${policy.policyId}`);
  if (policy.version !== undefined) fields.push(`version=${policy.version}`);
  const suffix = fields.length > 0 ? ` (${fields.join(", ")})` : "";
  return `[owner-policy] All advertised models for this provider are blocked by owner prelaunch policy${suffix}. (Owner policy refusal, not platform capability unavailability.)`;
}

export function prelaunchPolicyFailure(decision: PrelaunchPolicyDenial): OrchestratorMcpFailure {
  return new OrchestratorMcpFailure({
    code: "capability_denied",
    message: formatPrelaunchPolicyDenial(decision),
  });
}
