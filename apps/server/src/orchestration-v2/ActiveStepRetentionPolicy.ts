import * as Config from "effect/Config";
import * as Effect from "effect/Effect";
import type * as FileSystem from "effect/FileSystem";
import * as Option from "effect/Option";
import type * as Path from "effect/Path";
import * as PlatformError from "effect/PlatformError";
import * as Schema from "effect/Schema";

// Agents still look up output from just before a compaction for some hours after it.
export const COMPACTED_OUTPUT_DAYS = 2;
const ACTIVE_STEP_RETENTION_POLICY_VERSION = 1 as const;
export const ACTIVE_STEP_RETENTION_POLICY_FILENAME = "active-step-retention-policy.json";

const ACTIVE_THREAD_RETAINED_RUNS_DEFAULT = 50;
const ACTIVE_THREAD_RETAINED_RUNS_MIN = 1;
const ACTIVE_THREAD_RETAINED_RUNS_MAX = 10_000;

const ACTIVE_THREAD_STEP_RETENTION_DAYS_DEFAULT = 2;
const ACTIVE_THREAD_STEP_RETENTION_DAYS_MIN = 1;
const ACTIVE_THREAD_STEP_RETENTION_DAYS_MAX = 3_650;

// Strictly greater than COMPACTED_OUTPUT_DAYS so output shrinks at 48h before steps age out.
const ACTIVE_COMPACTED_STEP_DAYS_DEFAULT = 7;
const ACTIVE_COMPACTED_STEP_DAYS_MIN = COMPACTED_OUTPUT_DAYS + 1;
const ACTIVE_COMPACTED_STEP_DAYS_MAX = 3_650;

export const ACTIVE_STEP_MAX_PROTECTED_IDS = 500;
export const ACTIVE_STEP_MAX_POLICY_FILE_BYTES = 256 * 1024;

const ACTIVE_STEP_RETENTION_ENV_KEYS = {
  pruneActiveThreadSteps: "T3CODE_PRUNE_ACTIVE_THREAD_STEPS",
  policyPath: "T3CODE_ACTIVE_STEP_RETENTION_POLICY_PATH",
  retainedRuns: "T3CODE_ACTIVE_THREAD_RETAINED_RUNS",
  stepRetentionDays: "T3CODE_ACTIVE_THREAD_STEP_RETENTION_DAYS",
  compactedStepDays: "T3CODE_ACTIVE_COMPACTED_STEP_DAYS",
  protectArchivedThreads: "T3CODE_ACTIVE_STEP_PROTECT_ARCHIVED",
  protectPinnedThreads: "T3CODE_ACTIVE_STEP_PROTECT_PINNED",
  protectedThreadIds: "T3CODE_ACTIVE_STEP_PROTECTED_THREAD_IDS",
  protectedProjectIds: "T3CODE_ACTIVE_STEP_PROTECTED_PROJECT_IDS",
} as const;

const RetainedRunsSchema = Schema.Int.check(
  Schema.isBetween({
    minimum: ACTIVE_THREAD_RETAINED_RUNS_MIN,
    maximum: ACTIVE_THREAD_RETAINED_RUNS_MAX,
  }),
);
const StepRetentionDaysSchema = Schema.Int.check(
  Schema.isBetween({
    minimum: ACTIVE_THREAD_STEP_RETENTION_DAYS_MIN,
    maximum: ACTIVE_THREAD_STEP_RETENTION_DAYS_MAX,
  }),
);
const CompactedStepDaysSchema = Schema.Int.check(
  Schema.isBetween({
    minimum: ACTIVE_COMPACTED_STEP_DAYS_MIN,
    maximum: ACTIVE_COMPACTED_STEP_DAYS_MAX,
  }),
);

const ActiveStepRetentionPolicySchema = Schema.Struct({
  schemaVersion: Schema.Literal(ACTIVE_STEP_RETENTION_POLICY_VERSION),
  retainedRuns: RetainedRunsSchema,
  stepRetentionDays: StepRetentionDaysSchema,
  compactedStepDays: CompactedStepDaysSchema,
  protectArchivedThreads: Schema.Boolean,
  protectPinnedThreads: Schema.Boolean,
  protectedThreadIds: Schema.Array(Schema.String),
  protectedProjectIds: Schema.Array(Schema.String),
});
export type ActiveStepRetentionPolicy = typeof ActiveStepRetentionPolicySchema.Type;

const ActiveStepRetentionPolicyDocumentSchema = Schema.Struct({
  schemaVersion: Schema.Literal(ACTIVE_STEP_RETENTION_POLICY_VERSION),
  retainedRuns: Schema.optional(RetainedRunsSchema),
  stepRetentionDays: Schema.optional(StepRetentionDaysSchema),
  compactedStepDays: Schema.optional(CompactedStepDaysSchema),
  protectArchivedThreads: Schema.optional(Schema.Boolean),
  protectPinnedThreads: Schema.optional(Schema.Boolean),
  protectedThreadIds: Schema.optional(Schema.Array(Schema.String)),
  protectedProjectIds: Schema.optional(Schema.Array(Schema.String)),
});

const decodePolicy = Schema.decodeUnknownSync(ActiveStepRetentionPolicySchema, {
  onExcessProperty: "error",
});
const decodePolicyDocument = Schema.decodeUnknownSync(ActiveStepRetentionPolicyDocumentSchema, {
  onExcessProperty: "error",
});

export const DEFAULT_ACTIVE_STEP_RETENTION_POLICY: ActiveStepRetentionPolicy = {
  schemaVersion: ACTIVE_STEP_RETENTION_POLICY_VERSION,
  retainedRuns: ACTIVE_THREAD_RETAINED_RUNS_DEFAULT,
  stepRetentionDays: ACTIVE_THREAD_STEP_RETENTION_DAYS_DEFAULT,
  compactedStepDays: ACTIVE_COMPACTED_STEP_DAYS_DEFAULT,
  protectArchivedThreads: true,
  protectPinnedThreads: true,
  protectedThreadIds: [],
  protectedProjectIds: [],
};

type ActiveStepRetentionEnvOverrides = {
  readonly policyPath?: string;
  readonly retainedRuns?: string;
  readonly stepRetentionDays?: string;
  readonly compactedStepDays?: string;
  readonly protectArchivedThreads?: string;
  readonly protectPinnedThreads?: string;
  readonly protectedThreadIds?: string;
  readonly protectedProjectIds?: string;
};

type ParseResult<T> =
  | { readonly ok: true; readonly value: T }
  | { readonly ok: false; readonly reason: string };

type PolicyValidationResult =
  | { readonly ok: true; readonly policy: ActiveStepRetentionPolicy }
  | { readonly ok: false; readonly reason: string };

type PolicyResolutionResult =
  | {
      readonly ok: true;
      readonly policy: ActiveStepRetentionPolicy;
      readonly policyPath: string | null;
    }
  | {
      readonly ok: false;
      readonly reason: string;
      readonly policyPath: string | null;
    };

function normalizeIdList(field: string, ids: ReadonlyArray<string>): ParseResult<Array<string>> {
  if (ids.length > ACTIVE_STEP_MAX_PROTECTED_IDS) {
    return {
      ok: false,
      reason: `${field} exceeds maximum of ${ACTIVE_STEP_MAX_PROTECTED_IDS} entries`,
    };
  }
  const seen = new Set<string>();
  const normalized: Array<string> = [];
  for (const id of ids) {
    if (id.length === 0 || id !== id.trim()) {
      return {
        ok: false,
        reason: `${field} entries must be non-empty strings without leading or trailing whitespace`,
      };
    }
    if (!seen.has(id)) {
      seen.add(id);
      normalized.push(id);
    }
  }
  return { ok: true, value: normalized };
}

function errorMessage(error: unknown): string {
  return error instanceof Error ? error.message : String(error);
}

export function validateActiveStepRetentionPolicy(input: unknown): PolicyValidationResult {
  let decoded: ActiveStepRetentionPolicy;
  try {
    decoded = decodePolicy(input);
  } catch (error) {
    return { ok: false, reason: `Invalid active step retention policy: ${errorMessage(error)}` };
  }
  if (decoded.compactedStepDays <= COMPACTED_OUTPUT_DAYS) {
    return {
      ok: false,
      reason: `compactedStepDays (${decoded.compactedStepDays}) must be greater than ${COMPACTED_OUTPUT_DAYS}`,
    };
  }
  const threadIds = normalizeIdList("protectedThreadIds", decoded.protectedThreadIds);
  if (!threadIds.ok) return threadIds;
  const projectIds = normalizeIdList("protectedProjectIds", decoded.protectedProjectIds);
  if (!projectIds.ok) return projectIds;
  return {
    ok: true,
    policy: {
      schemaVersion: decoded.schemaVersion,
      retainedRuns: decoded.retainedRuns,
      stepRetentionDays: decoded.stepRetentionDays,
      compactedStepDays: decoded.compactedStepDays,
      protectArchivedThreads: decoded.protectArchivedThreads,
      protectPinnedThreads: decoded.protectPinnedThreads,
      protectedThreadIds: threadIds.value,
      protectedProjectIds: projectIds.value,
    },
  };
}

export function parseOptionalBooleanEnv(
  name: string,
  raw: string | undefined,
): ParseResult<boolean | undefined> {
  if (raw === undefined || raw === "") return { ok: true, value: undefined };
  const trimmed = raw.trim().toLowerCase();
  if (trimmed === "true") return { ok: true, value: true };
  if (trimmed === "false") return { ok: true, value: false };
  return { ok: false, reason: `${name} must be "true" or "false"` };
}

function parseOptionalIntEnv(
  name: string,
  raw: string | undefined,
  minimum: number,
  maximum: number,
): ParseResult<number | undefined> {
  if (raw === undefined || raw === "") return { ok: true, value: undefined };
  if (raw.trim().length === 0) {
    return { ok: false, reason: `${name} must not be whitespace-only` };
  }
  const trimmed = raw.trim();
  if (!/^\d+$/.test(trimmed)) {
    return { ok: false, reason: `${name} must be a positive base-10 integer` };
  }
  const parsed = Number.parseInt(trimmed, 10);
  if (!Number.isSafeInteger(parsed) || parsed < minimum || parsed > maximum) {
    return { ok: false, reason: `${name} must be an integer between ${minimum} and ${maximum}` };
  }
  return { ok: true, value: parsed };
}

function parseOptionalCsvIdListEnv(
  name: string,
  raw: string | undefined,
): ParseResult<ReadonlyArray<string> | undefined> {
  if (raw === undefined || raw === "") return { ok: true, value: undefined };
  if (raw.trim().length === 0) {
    return { ok: false, reason: `${name} must not be whitespace-only` };
  }
  const parts = raw.split(",");
  const trimmedParts: Array<string> = [];
  for (const part of parts) {
    const trimmed = part.trim();
    if (trimmed.length === 0) {
      return { ok: false, reason: `${name} must not contain empty comma-separated entries` };
    }
    trimmedParts.push(trimmed);
  }
  return normalizeIdList(name, trimmedParts);
}

function parseOptionalPolicyPathEnv(
  raw: string | undefined,
  path: Path.Path,
): ParseResult<string | undefined> {
  if (raw === undefined || raw === "") return { ok: true, value: undefined };
  const trimmed = raw.trim();
  if (trimmed.length === 0) {
    return {
      ok: false,
      reason: `${ACTIVE_STEP_RETENTION_ENV_KEYS.policyPath} must not be whitespace-only`,
    };
  }
  return { ok: true, value: path.resolve(trimmed) };
}

const readOptionalEnvString = (name: string) =>
  Config.String(name).pipe(Config.option, Config.map(Option.getOrUndefined), Effect.orDie);

export const readActiveStepRetentionEnv: Effect.Effect<ActiveStepRetentionEnvOverrides> =
  Effect.gen(function* () {
    const policyPath = yield* readOptionalEnvString(ACTIVE_STEP_RETENTION_ENV_KEYS.policyPath);
    const retainedRuns = yield* readOptionalEnvString(ACTIVE_STEP_RETENTION_ENV_KEYS.retainedRuns);
    const stepRetentionDays = yield* readOptionalEnvString(
      ACTIVE_STEP_RETENTION_ENV_KEYS.stepRetentionDays,
    );
    const compactedStepDays = yield* readOptionalEnvString(
      ACTIVE_STEP_RETENTION_ENV_KEYS.compactedStepDays,
    );
    const protectArchivedThreads = yield* readOptionalEnvString(
      ACTIVE_STEP_RETENTION_ENV_KEYS.protectArchivedThreads,
    );
    const protectPinnedThreads = yield* readOptionalEnvString(
      ACTIVE_STEP_RETENTION_ENV_KEYS.protectPinnedThreads,
    );
    const protectedThreadIds = yield* readOptionalEnvString(
      ACTIVE_STEP_RETENTION_ENV_KEYS.protectedThreadIds,
    );
    const protectedProjectIds = yield* readOptionalEnvString(
      ACTIVE_STEP_RETENTION_ENV_KEYS.protectedProjectIds,
    );
    return {
      ...(policyPath === undefined ? {} : { policyPath }),
      ...(retainedRuns === undefined ? {} : { retainedRuns }),
      ...(stepRetentionDays === undefined ? {} : { stepRetentionDays }),
      ...(compactedStepDays === undefined ? {} : { compactedStepDays }),
      ...(protectArchivedThreads === undefined ? {} : { protectArchivedThreads }),
      ...(protectPinnedThreads === undefined ? {} : { protectPinnedThreads }),
      ...(protectedThreadIds === undefined ? {} : { protectedThreadIds }),
      ...(protectedProjectIds === undefined ? {} : { protectedProjectIds }),
    };
  });

function isNotFoundError(error: unknown): boolean {
  return PlatformError.isPlatformError(error) && error.reason._tag === "NotFound";
}

function parsePolicyDocument(
  raw: string,
  policyPath: string,
): ParseResult<typeof ActiveStepRetentionPolicyDocumentSchema.Type> {
  if (Buffer.byteLength(raw, "utf8") > ACTIVE_STEP_MAX_POLICY_FILE_BYTES) {
    return {
      ok: false,
      reason: `Policy file ${policyPath} exceeds maximum size of ${ACTIVE_STEP_MAX_POLICY_FILE_BYTES} bytes`,
    };
  }
  let parsed: unknown;
  try {
    parsed = JSON.parse(raw);
  } catch (error) {
    return {
      ok: false,
      reason: `Policy file ${policyPath} is not valid JSON: ${errorMessage(error)}`,
    };
  }
  if (parsed === null || typeof parsed !== "object" || Array.isArray(parsed)) {
    return { ok: false, reason: `Policy file ${policyPath} must contain a JSON object` };
  }
  let decoded: typeof ActiveStepRetentionPolicyDocumentSchema.Type;
  try {
    decoded = decodePolicyDocument(parsed);
  } catch (error) {
    return {
      ok: false,
      reason: `Policy file ${policyPath} failed schema validation: ${errorMessage(error)}`,
    };
  }
  if (decoded.protectedThreadIds !== undefined) {
    const normalized = normalizeIdList("protectedThreadIds", decoded.protectedThreadIds);
    if (!normalized.ok) return { ok: false, reason: `${policyPath}: ${normalized.reason}` };
    decoded = { ...decoded, protectedThreadIds: normalized.value };
  }
  if (decoded.protectedProjectIds !== undefined) {
    const normalized = normalizeIdList("protectedProjectIds", decoded.protectedProjectIds);
    if (!normalized.ok) return { ok: false, reason: `${policyPath}: ${normalized.reason}` };
    decoded = { ...decoded, protectedProjectIds: normalized.value };
  }
  return { ok: true, value: decoded };
}

export const resolveActiveStepRetentionPolicy = Effect.fn("ActiveStepRetentionPolicy.resolve")(
  function* ({
    dbPath,
    envOverrides,
    fs,
    path,
  }: {
    readonly dbPath: string;
    readonly envOverrides: ActiveStepRetentionEnvOverrides;
    readonly fs: FileSystem.FileSystem;
    readonly path: Path.Path;
  }): Effect.fn.Return<PolicyResolutionResult> {
    const parsedPolicyPath = parseOptionalPolicyPathEnv(envOverrides.policyPath, path);
    if (!parsedPolicyPath.ok) {
      return { ok: false, reason: parsedPolicyPath.reason, policyPath: null };
    }
    const explicitPolicyPath = parsedPolicyPath.value;
    const targetPolicyPath =
      explicitPolicyPath ?? path.join(path.dirname(dbPath), ACTIVE_STEP_RETENTION_POLICY_FILENAME);

    const retainedRunsEnv = parseOptionalIntEnv(
      ACTIVE_STEP_RETENTION_ENV_KEYS.retainedRuns,
      envOverrides.retainedRuns,
      ACTIVE_THREAD_RETAINED_RUNS_MIN,
      ACTIVE_THREAD_RETAINED_RUNS_MAX,
    );
    if (!retainedRunsEnv.ok) {
      return { ok: false, reason: retainedRunsEnv.reason, policyPath: targetPolicyPath };
    }
    const stepRetentionDaysEnv = parseOptionalIntEnv(
      ACTIVE_STEP_RETENTION_ENV_KEYS.stepRetentionDays,
      envOverrides.stepRetentionDays,
      ACTIVE_THREAD_STEP_RETENTION_DAYS_MIN,
      ACTIVE_THREAD_STEP_RETENTION_DAYS_MAX,
    );
    if (!stepRetentionDaysEnv.ok) {
      return { ok: false, reason: stepRetentionDaysEnv.reason, policyPath: targetPolicyPath };
    }
    const compactedStepDaysEnv = parseOptionalIntEnv(
      ACTIVE_STEP_RETENTION_ENV_KEYS.compactedStepDays,
      envOverrides.compactedStepDays,
      ACTIVE_COMPACTED_STEP_DAYS_MIN,
      ACTIVE_COMPACTED_STEP_DAYS_MAX,
    );
    if (!compactedStepDaysEnv.ok) {
      return { ok: false, reason: compactedStepDaysEnv.reason, policyPath: targetPolicyPath };
    }
    const protectArchivedEnv = parseOptionalBooleanEnv(
      ACTIVE_STEP_RETENTION_ENV_KEYS.protectArchivedThreads,
      envOverrides.protectArchivedThreads,
    );
    if (!protectArchivedEnv.ok) {
      return { ok: false, reason: protectArchivedEnv.reason, policyPath: targetPolicyPath };
    }
    const protectPinnedEnv = parseOptionalBooleanEnv(
      ACTIVE_STEP_RETENTION_ENV_KEYS.protectPinnedThreads,
      envOverrides.protectPinnedThreads,
    );
    if (!protectPinnedEnv.ok) {
      return { ok: false, reason: protectPinnedEnv.reason, policyPath: targetPolicyPath };
    }
    const protectedThreadIdsEnv = parseOptionalCsvIdListEnv(
      ACTIVE_STEP_RETENTION_ENV_KEYS.protectedThreadIds,
      envOverrides.protectedThreadIds,
    );
    if (!protectedThreadIdsEnv.ok) {
      return { ok: false, reason: protectedThreadIdsEnv.reason, policyPath: targetPolicyPath };
    }
    const protectedProjectIdsEnv = parseOptionalCsvIdListEnv(
      ACTIVE_STEP_RETENTION_ENV_KEYS.protectedProjectIds,
      envOverrides.protectedProjectIds,
    );
    if (!protectedProjectIdsEnv.ok) {
      return { ok: false, reason: protectedProjectIdsEnv.reason, policyPath: targetPolicyPath };
    }

    let fileDoc: typeof ActiveStepRetentionPolicyDocumentSchema.Type | null = null;
    let loadedPolicyPath: string | null = null;

    const statOutcome = yield* fs.stat(targetPolicyPath).pipe(
      Effect.map((info) => ({ ok: true as const, info })),
      Effect.catch((error) => Effect.succeed({ ok: false as const, error })),
    );
    if (!statOutcome.ok) {
      if (explicitPolicyPath === undefined && isNotFoundError(statOutcome.error)) {
        // Optional default policy file is absent; proceed with defaults and validated env overrides.
      } else {
        return {
          ok: false,
          reason: `Unable to stat policy file ${targetPolicyPath}: ${errorMessage(statOutcome.error)}`,
          policyPath: targetPolicyPath,
        };
      }
    } else if (statOutcome.info.type !== "File") {
      return {
        ok: false,
        reason: `Policy path ${targetPolicyPath} must be a regular file`,
        policyPath: targetPolicyPath,
      };
    } else if (Number(statOutcome.info.size) > ACTIVE_STEP_MAX_POLICY_FILE_BYTES) {
      return {
        ok: false,
        reason: `Policy file ${targetPolicyPath} exceeds maximum size of ${ACTIVE_STEP_MAX_POLICY_FILE_BYTES} bytes`,
        policyPath: targetPolicyPath,
      };
    } else {
      const readOutcome = yield* fs.readFileString(targetPolicyPath).pipe(
        Effect.map((raw) => ({ ok: true as const, raw })),
        Effect.catch((error) => Effect.succeed({ ok: false as const, error })),
      );
      if (!readOutcome.ok) {
        if (explicitPolicyPath === undefined && isNotFoundError(readOutcome.error)) {
          // Default file vanished between stat and read.
        } else {
          return {
            ok: false,
            reason: `Unable to read policy file ${targetPolicyPath}: ${errorMessage(readOutcome.error)}`,
            policyPath: targetPolicyPath,
          };
        }
      } else {
        const parsedDoc = parsePolicyDocument(readOutcome.raw, targetPolicyPath);
        if (!parsedDoc.ok) {
          return { ok: false, reason: parsedDoc.reason, policyPath: targetPolicyPath };
        }
        fileDoc = parsedDoc.value;
        loadedPolicyPath = targetPolicyPath;
      }
    }

    const merged = {
      schemaVersion: ACTIVE_STEP_RETENTION_POLICY_VERSION,
      retainedRuns:
        retainedRunsEnv.value ??
        fileDoc?.retainedRuns ??
        DEFAULT_ACTIVE_STEP_RETENTION_POLICY.retainedRuns,
      stepRetentionDays:
        stepRetentionDaysEnv.value ??
        fileDoc?.stepRetentionDays ??
        DEFAULT_ACTIVE_STEP_RETENTION_POLICY.stepRetentionDays,
      compactedStepDays:
        compactedStepDaysEnv.value ??
        fileDoc?.compactedStepDays ??
        DEFAULT_ACTIVE_STEP_RETENTION_POLICY.compactedStepDays,
      protectArchivedThreads:
        protectArchivedEnv.value ??
        fileDoc?.protectArchivedThreads ??
        DEFAULT_ACTIVE_STEP_RETENTION_POLICY.protectArchivedThreads,
      protectPinnedThreads:
        protectPinnedEnv.value ??
        fileDoc?.protectPinnedThreads ??
        DEFAULT_ACTIVE_STEP_RETENTION_POLICY.protectPinnedThreads,
      protectedThreadIds: [
        ...(fileDoc?.protectedThreadIds ?? []),
        ...(protectedThreadIdsEnv.value ?? []),
      ],
      protectedProjectIds: [
        ...(fileDoc?.protectedProjectIds ?? []),
        ...(protectedProjectIdsEnv.value ?? []),
      ],
    };

    // Deduplicate unioned custody lists while enforcing the raw max cap on the combined policy.
    const mergedThreadIds = Array.from(new Set(merged.protectedThreadIds));
    const mergedProjectIds = Array.from(new Set(merged.protectedProjectIds));
    const validated = validateActiveStepRetentionPolicy({
      ...merged,
      protectedThreadIds: mergedThreadIds,
      protectedProjectIds: mergedProjectIds,
    });
    if (!validated.ok) {
      return {
        ok: false,
        reason: validated.reason,
        policyPath: loadedPolicyPath ?? targetPolicyPath,
      };
    }
    return {
      ok: true,
      policy: validated.policy,
      policyPath: loadedPolicyPath,
    };
  },
);
