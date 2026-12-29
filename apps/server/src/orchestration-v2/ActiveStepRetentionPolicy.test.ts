import * as NodeServices from "@effect/platform-node/NodeServices";
import { assert, it } from "@effect/vitest";
import * as ConfigProvider from "effect/ConfigProvider";
import * as Effect from "effect/Effect";
import * as FileSystem from "effect/FileSystem";
import * as Layer from "effect/Layer";
import * as Path from "effect/Path";

import {
  ACTIVE_STEP_MAX_POLICY_FILE_BYTES,
  ACTIVE_STEP_MAX_PROTECTED_IDS,
  ACTIVE_STEP_RETENTION_POLICY_FILENAME,
  DEFAULT_ACTIVE_STEP_RETENTION_POLICY,
  readActiveStepRetentionEnv,
  resolveActiveStepRetentionPolicy,
  validateActiveStepRetentionPolicy,
} from "./ActiveStepRetentionPolicy.ts";

it("returns safe bounded defaults and rejects malformed policy documents", () => {
  const valid = validateActiveStepRetentionPolicy({
    schemaVersion: 1,
    retainedRuns: 50,
    stepRetentionDays: 2,
    compactedStepDays: 7,
    protectArchivedThreads: true,
    protectPinnedThreads: true,
    protectedThreadIds: ["thread:a", "thread:a", "thread:b"],
    protectedProjectIds: ["project:1", "project:1"],
  });
  assert.isTrue(valid.ok);
  if (valid.ok) {
    assert.deepEqual(valid.policy, {
      ...DEFAULT_ACTIVE_STEP_RETENTION_POLICY,
      protectedThreadIds: ["thread:a", "thread:b"],
      protectedProjectIds: ["project:1"],
    });
  }

  const invalidCases: ReadonlyArray<unknown> = [
    null,
    {},
    { ...DEFAULT_ACTIVE_STEP_RETENTION_POLICY, schemaVersion: 0 },
    { ...DEFAULT_ACTIVE_STEP_RETENTION_POLICY, schemaVersion: 2 },
    { ...DEFAULT_ACTIVE_STEP_RETENTION_POLICY, schemaVersion: "1" },
    { ...DEFAULT_ACTIVE_STEP_RETENTION_POLICY, protectedThreadId: ["thread:typo"] },
    { ...DEFAULT_ACTIVE_STEP_RETENTION_POLICY, retainedRuns: 0 },
    { ...DEFAULT_ACTIVE_STEP_RETENTION_POLICY, retainedRuns: -1 },
    { ...DEFAULT_ACTIVE_STEP_RETENTION_POLICY, retainedRuns: 2.5 },
    { ...DEFAULT_ACTIVE_STEP_RETENTION_POLICY, retainedRuns: 10_001 },
    { ...DEFAULT_ACTIVE_STEP_RETENTION_POLICY, stepRetentionDays: 0 },
    { ...DEFAULT_ACTIVE_STEP_RETENTION_POLICY, stepRetentionDays: 3_651 },
    { ...DEFAULT_ACTIVE_STEP_RETENTION_POLICY, compactedStepDays: 2 },
    { ...DEFAULT_ACTIVE_STEP_RETENTION_POLICY, compactedStepDays: 1 },
    { ...DEFAULT_ACTIVE_STEP_RETENTION_POLICY, compactedStepDays: 3_651 },
    { ...DEFAULT_ACTIVE_STEP_RETENTION_POLICY, protectedThreadIds: [""] },
    { ...DEFAULT_ACTIVE_STEP_RETENTION_POLICY, protectedThreadIds: [" thread:a"] },
    { ...DEFAULT_ACTIVE_STEP_RETENTION_POLICY, protectedProjectIds: ["project:a "] },
    {
      ...DEFAULT_ACTIVE_STEP_RETENTION_POLICY,
      protectedThreadIds: Array.from(
        { length: ACTIVE_STEP_MAX_PROTECTED_IDS + 1 },
        (_, i) => `t:${i}`,
      ),
    },
  ];
  for (const candidate of invalidCases) {
    assert.isFalse(validateActiveStepRetentionPolicy(candidate).ok);
  }
});

it.effect("merges versioned policy file with env overrides and fails closed on errors", () =>
  Effect.gen(function* () {
    const fs = yield* FileSystem.FileSystem;
    const path = yield* Path.Path;
    const dir = yield* fs.makeTempDirectoryScoped({ prefix: "step-retention-policy-" });
    const dbPath = path.join(dir, "statev2.sqlite");
    const defaultPolicyPath = path.join(dir, ACTIVE_STEP_RETENTION_POLICY_FILENAME);

    const absentDefault = yield* resolveActiveStepRetentionPolicy({
      dbPath,
      envOverrides: {},
      fs,
      path,
    });
    assert.isTrue(absentDefault.ok);
    if (absentDefault.ok) {
      assert.deepEqual(absentDefault.policy, DEFAULT_ACTIVE_STEP_RETENTION_POLICY);
      assert.isNull(absentDefault.policyPath);
    }

    yield* fs.writeFileString(
      defaultPolicyPath,
      JSON.stringify({
        schemaVersion: 1,
        retainedRuns: 20,
        stepRetentionDays: 5,
        compactedStepDays: 12,
        protectArchivedThreads: true,
        protectPinnedThreads: true,
        protectedThreadIds: ["thread:file-1", "thread:shared"],
        protectedProjectIds: ["project:file-1"],
      }),
    );

    const envOverrides = yield* readActiveStepRetentionEnv.pipe(
      Effect.provide(
        ConfigProvider.layer(
          ConfigProvider.fromEnv({
            env: {
              T3CODE_ACTIVE_THREAD_RETAINED_RUNS: "15",
              T3CODE_ACTIVE_STEP_PROTECT_PINNED: "false",
              T3CODE_ACTIVE_STEP_PROTECTED_THREAD_IDS: "thread:shared, thread:env-1",
              T3CODE_ACTIVE_STEP_PROTECTED_PROJECT_IDS: "project:env-1",
            },
          }),
        ),
      ),
    );
    const merged = yield* resolveActiveStepRetentionPolicy({
      dbPath,
      envOverrides,
      fs,
      path,
    });
    assert.isTrue(merged.ok);
    if (merged.ok) {
      assert.deepEqual(merged.policy, {
        schemaVersion: 1,
        retainedRuns: 15,
        stepRetentionDays: 5,
        compactedStepDays: 12,
        protectArchivedThreads: true,
        protectPinnedThreads: false,
        protectedThreadIds: ["thread:file-1", "thread:shared", "thread:env-1"],
        protectedProjectIds: ["project:file-1", "project:env-1"],
      });
      assert.equal(merged.policyPath, defaultPolicyPath);
    }

    // Missing explicit policy path fails closed even though the default file exists.
    const missingExplicit = yield* resolveActiveStepRetentionPolicy({
      dbPath,
      envOverrides: { policyPath: path.join(dir, "does-not-exist.json") },
      fs,
      path,
    });
    assert.isFalse(missingExplicit.ok);

    // Invalid env overrides fail closed.
    const badEnvs = [
      { policyPath: "   " },
      { retainedRuns: "0" },
      { retainedRuns: "-1" },
      { retainedRuns: "2.5" },
      { retainedRuns: "50d" },
      { compactedStepDays: "2" },
      { protectArchivedThreads: "maybe" },
      { protectedThreadIds: "t1,,t2" },
      { protectedThreadIds: "," },
      { protectedProjectIds: "   " },
    ];
    for (const badEnv of badEnvs) {
      assert.isFalse(
        (yield* resolveActiveStepRetentionPolicy({ dbPath, envOverrides: badEnv, fs, path })).ok,
      );
    }

    // Corrupt, unknown-key, non-object, wrong-version, and oversized policy files fail closed.
    const badFiles = [
      "{not json",
      "[]",
      JSON.stringify({ schemaVersion: 2 }),
      JSON.stringify({ schemaVersion: 1, protectArchived: true }),
      JSON.stringify({
        schemaVersion: 1,
        protectedThreadIds: Array.from(
          { length: ACTIVE_STEP_MAX_PROTECTED_IDS },
          (_, i) => `file:${i}`,
        ),
      }),
      "x".repeat(ACTIVE_STEP_MAX_POLICY_FILE_BYTES + 1),
    ];
    for (const contents of badFiles) {
      yield* fs.writeFileString(defaultPolicyPath, contents);
      const res = yield* resolveActiveStepRetentionPolicy({
        dbPath,
        envOverrides: { protectedThreadIds: "env:overflow" },
        fs,
        path,
      });
      assert.isFalse(res.ok);
    }

    // Default policy file disappearing between stat and readFileString fails closed.
    yield* fs.writeFileString(
      defaultPolicyPath,
      JSON.stringify({ schemaVersion: 1, protectedThreadIds: ["thread:keep-me"] }),
    );
    const vanishedBetweenStatAndRead = FileSystem.FileSystem.of({
      ...fs,
      readFileString: (target) =>
        target === defaultPolicyPath
          ? fs.readFileString(path.join(dir, "vanished-before-read.json"))
          : fs.readFileString(target),
    });
    const vanishedResult = yield* resolveActiveStepRetentionPolicy({
      dbPath,
      envOverrides: {},
      fs: vanishedBetweenStatAndRead,
      path,
    });
    assert.isFalse(vanishedResult.ok);

    // A directory at the default policy path fails closed.
    const dirPolicyPath = path.join(dir, "dir-policy");
    yield* fs.makeDirectory(dirPolicyPath);
    assert.isFalse(
      (yield* resolveActiveStepRetentionPolicy({
        dbPath,
        envOverrides: { policyPath: dirPolicyPath },
        fs,
        path,
      })).ok,
    );
  }).pipe(Effect.provide(Layer.mergeAll(NodeServices.layer))),
);
