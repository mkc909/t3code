import {
  OrchestratorMcpFailure,
  type OrchestrationPrelaunchPolicy,
  type OrchestrationPrelaunchPolicyRule,
  type OrchestrationPrelaunchRuleEffect,
  type OrchestrationPrelaunchTaskRole,
  type ProjectId,
  type ProviderDriverKind,
  type ProviderInstanceId,
  type ServerProvider,
  type ServerSettings,
} from "@t3tools/contracts";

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

function findAdvertisedProviderModel(provider: ServerProvider | undefined, model: string) {
  if (provider === undefined) return undefined;
  return (
    provider.models.find((candidate) => candidate.slug === model) ??
    provider.models.find((candidate) =>
      candidate.aliases?.some((alias) => alias.toLowerCase() === model.toLowerCase()),
    )
  );
}

/** Extracts base family slug when a model id carries a reasoning option suffix. */
function findSuffixedBaseModel(provider: ServerProvider | undefined, model: string) {
  if (provider === undefined) return undefined;
  const separator = model.lastIndexOf("-");
  if (separator <= 0) return undefined;
  const family = model.slice(0, separator);
  const value = model.slice(separator + 1);
  const baseModel = provider.models.find((candidate) => candidate.slug === family);
  if (baseModel === undefined) return undefined;
  const hasMatchingReasoningOption = baseModel.capabilities?.optionDescriptors?.some(
    (descriptor) =>
      descriptor.type === "select" &&
      descriptor.role === "reasoning" &&
      descriptor.options.some((choice) => choice.id === value),
  );
  return hasMatchingReasoningOption ? baseModel : undefined;
}

export function collectProviderModelAliases(input: {
  readonly provider: ServerProvider | undefined;
  readonly model: string;
  readonly extraValues?: ReadonlyArray<string | undefined>;
}): ReadonlyArray<string> {
  const advertised = findAdvertisedProviderModel(input.provider, input.model);
  const suffixedBase =
    advertised === undefined ? findSuffixedBaseModel(input.provider, input.model) : undefined;
  return collectModelCandidates(
    input.model,
    ...(input.extraValues ?? []),
    advertised?.slug,
    advertised?.name,
    ...(advertised?.aliases ?? []),
    suffixedBase?.slug,
    suffixedBase?.name,
    ...(suffixedBase?.aliases ?? []),
  );
}

export function resolveProviderDriverKind(
  provider: ServerProvider | undefined,
  settings: Pick<ServerSettings, "providerInstances">,
  instanceId: ProviderInstanceId,
): ProviderDriverKind | undefined {
  return provider?.driver ?? settings.providerInstances[instanceId]?.driver;
}

function matchesRuleSubject(
  rule: OrchestrationPrelaunchPolicyRule,
  target: PrelaunchPolicyTarget,
  candidates: ReadonlyArray<string>,
): boolean {
  if (hasItems(rule.drivers)) {
    if (target.driverKind === undefined || !rule.drivers!.includes(target.driverKind)) {
      return false;
    }
  }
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

export function evaluatePrelaunchPolicy(input: {
  readonly policy: OrchestrationPrelaunchPolicy;
  readonly nowMs: number;
  readonly target: PrelaunchPolicyTarget;
}): PrelaunchPolicyDecision {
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
    if (!matchesRuleSubject(rule, target, candidates)) {
      continue;
    }

    const matchesProject = matchesRuleProjectScope(rule, target.projectId);
    const matchesRole = matchesRuleRoleScope(rule, target.role);

    if (rule.effect === "deny") {
      if (matchesProject && matchesRole) {
        return {
          allowed: false,
          kind: "owner_policy_denied",
          ...meta,
          ruleId: rule.id,
          effect: "deny",
          ...(approvalRef === undefined ? {} : { approvalRef }),
          reason: rule.reason,
        };
      }
      continue;
    }

    if (!matchesProject || !matchesRole) {
      return {
        allowed: false,
        kind: "owner_policy_denied",
        ...meta,
        ruleId: rule.id,
        effect: "allow_only",
        ...(approvalRef === undefined ? {} : { approvalRef }),
        reason: rule.reason,
      };
    }
  }

  return {
    allowed: true,
    active: true,
    evaluatedRuleCount,
    ...meta,
    ...(staleWarning ? { staleWarning: true } : {}),
  };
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
