// oxlint-disable-next-line effecttsgo/node-builtin-import -- Spies on node:fs promises.stat for deterministic race fixtures.
import * as NodeFS from "node:fs";
import * as NodeServices from "@effect/platform-node/NodeServices";
import { vi } from "vite-plus/test";
import { assert, describe, it } from "@effect/vitest";
import { ProviderInstanceId } from "@t3tools/contracts/providerInstance";
import { DEFAULT_SERVER_SETTINGS } from "@t3tools/contracts/settings";
import * as ProviderHost from "@t3tools/provider-core/server/ProviderHost";
import * as NodeSqliteClient from "@t3tools/shared/nodeSqliteClient";
import * as ConfigProvider from "effect/ConfigProvider";
import * as Context from "effect/Context";
import * as DateTime from "effect/DateTime";
import * as Deferred from "effect/Deferred";
import * as Effect from "effect/Effect";
import * as Exit from "effect/Exit";
import * as Fiber from "effect/Fiber";
import * as FileSystem from "effect/FileSystem";
import * as Layer from "effect/Layer";
import * as Path from "effect/Path";
import * as Scheduler from "effect/Scheduler";
import * as Scope from "effect/Scope";
import * as NodeCrypto from "@effect/platform-node/NodeCrypto";
import * as Duration from "effect/Duration";
import * as SqlClient from "effect/sql/SqlClient";
import * as Stream from "effect/Stream";
import * as TestClock from "effect/testing/TestClock";
import * as Tracer from "effect/Tracer";

import { parseRateTable, priceUsageWithCacheSavings } from "../../usage/usagePricing.ts";

import * as AntigravityUsage from "./AntigravityUsage.ts";
import {
  ANTIGRAVITY_CACHE_CHANGES_FILE_NAME,
  ANTIGRAVITY_CACHE_FILE_NAME,
  decodeAntigravityUsageCache,
  decodeAntigravityUsageCacheChanges,
  decodeAntigravityUsageCacheDocument,
  encodeAntigravityUsageCache,
  encodeAntigravityUsageCacheChanges,
  makeAntigravityUsageCache,
  readAntigravityUsage,
  readAntigravityUsageFromCache,
} from "./antigravityUsageReader.ts";

const openDatabase = Effect.fn("openDatabase")(function* (filename: string) {
  const context = yield* Layer.build(NodeSqliteClient.layer({ filename }));
  const sql = Context.get(context, SqlClient.SqlClient);
  return {
    exec: (statement: string) => sql.unsafe(statement),
    run: (statement: string, params: ReadonlyArray<unknown>) => sql.unsafe(statement, params),
  };
});

const seedDatabase = <E>(
  filename: string,
  seed: (db: Effect.Success<ReturnType<typeof openDatabase>>) => Effect.Effect<void, E>,
) =>
  Effect.scoped(
    Effect.gen(function* () {
      yield* seed(yield* openDatabase(filename));
    }),
  );

const tempDir = Effect.gen(function* () {
  const fileSystem = yield* FileSystem.FileSystem;
  return yield* fileSystem.makeTempDirectoryScoped({ prefix: "usage-reader-test-" });
});

function protoNumber(field: number, value: number): number[] {
  const varint = (number: number) => {
    const bytes: number[] = [];
    do {
      const byte = number % 128;
      number = Math.floor(number / 128);
      bytes.push(byte + (number > 0 ? 128 : 0));
    } while (number > 0);
    return bytes;
  };
  return [...varint(field * 8), ...varint(value)];
}

function protoBytes(field: number, bytes: readonly number[]): number[] {
  const encoded = protoNumber(field, bytes.length);
  encoded[0] = encoded[0]! + 2;
  return [...encoded, ...bytes];
}

function protoText(field: number, value: string): number[] {
  return protoBytes(field, [...Buffer.from(value)]);
}

const TABLES =
  "CREATE TABLE gen_metadata (idx INTEGER, data BLOB); CREATE TABLE steps (idx INTEGER, metadata BLOB)";

const createTables = (db: Effect.Success<ReturnType<typeof openDatabase>>) =>
  Effect.forEach(TABLES.split("; "), db.exec, { discard: true });

const countResolutions = <A, E, R>(effect: Effect.Effect<A, E, R>) => {
  let count = 0;
  const tracer = Tracer.make({
    span: (options) => {
      if (options.name === "readAntigravityUsage.resolveCandidates") count += 1;
      return new Tracer.NativeSpan(options);
    },
  });
  return effect.pipe(
    Effect.withTracer(tracer),
    Effect.map((result) => ({ result, resolutions: count })),
  );
};

const records = (result: Pick<Effect.Success<ReturnType<typeof readAntigravityUsage>>, "files">) =>
  result.files.flatMap((file) => file.records);

describe("readAntigravityUsage", () => {
  it.effect(
    "deduplicates Antigravity generation and step usage while preserving retry model and token buckets",
    () =>
      Effect.gen(function* () {
        const path = yield* Path.Path;
        const dir = yield* tempDir;
        const stamp = protoNumber(1, 1780000000);
        const usage = [
          ...protoNumber(2, 100),
          ...protoNumber(3, 40),
          ...protoNumber(4, 5),
          ...protoNumber(5, 20),
          ...protoNumber(9, 10),
          ...protoText(11, "response-1"),
        ];
        const retry = [
          ...protoNumber(1, 1026),
          ...protoNumber(2, 12),
          ...protoNumber(3, 3),
          ...protoText(11, "retry-1"),
        ];
        const generation = protoBytes(1, [
          ...protoBytes(4, usage),
          ...protoText(19, "Gemini 3 Pro"),
          ...protoBytes(9, protoBytes(4, stamp)),
        ]);
        const step = [
          ...protoBytes(9, usage),
          ...protoBytes(8, stamp),
          ...protoBytes(28, protoBytes(2, retry)),
        ];
        yield* seedDatabase(path.join(dir, "session-1.db"), (db) =>
          Effect.gen(function* () {
            yield* createTables(db);
            yield* db.run("INSERT INTO gen_metadata VALUES (?, ?)", [
              0,
              new Uint8Array(generation),
            ]);
            yield* db.run("INSERT INTO steps VALUES (?, ?)", [0, new Uint8Array(step)]);
          }),
        );
        const result = yield* readAntigravityUsage(dir, 0);
        assert.deepStrictEqual(result.errors, []);
        const read = records(result);
        assert.strictEqual(read.length, 2);
        const main = read.find((record) => record.model === "gemini-3-pro");
        assert.isDefined(main);
        assert.strictEqual(main?.timestampMs, 1780000000000);
        assert.strictEqual(main?.sessionId, "session-1");
        assert.deepStrictEqual(main?.totals, {
          uncachedInputTokens: 100,
          cachedInputTokens: 20,
          cacheCreationTokens: 5,
          outputTokens: 40,
          reasoningTokens: 10,
        });
        assert.strictEqual(
          read.find((record) => record.model === "claude-opus-4-6")?.totals.uncachedInputTokens,
          12,
        );
        assert.deepStrictEqual(records(yield* readAntigravityUsage(dir, 1780000000001)), []);
      }).pipe(Effect.provide(NodeServices.layer)),
  );

  it.effect("uses the matching Antigravity generation model for each model-less step", () =>
    Effect.gen(function* () {
      const path = yield* Path.Path;
      const dir = yield* tempDir;
      yield* seedDatabase(path.join(dir, "model-switch.db"), (db) =>
        Effect.gen(function* () {
          yield* createTables(db);
          for (const [idx, name] of ["Gemini 3 Pro", "Claude Opus 4.6"].entries()) {
            yield* db.run("INSERT INTO gen_metadata VALUES (?, ?)", [
              idx,
              new Uint8Array(protoBytes(1, protoText(19, name))),
            ]);
            yield* db.run("INSERT INTO steps VALUES (?, ?)", [
              idx,
              new Uint8Array(protoBytes(9, protoNumber(2, 10 + idx))),
            ]);
          }
        }),
      );
      const result = yield* readAntigravityUsage(dir, 0);
      assert.deepStrictEqual(result.errors, []);
      assert.deepStrictEqual(
        records(result).map((record) => record.model),
        ["gemini-3-pro", "claude-opus-4-6"],
      );
    }).pipe(Effect.provide(NodeServices.layer)),
  );

  it.effect("prices Antigravity effort and routing variants at their base model", () =>
    Effect.gen(function* () {
      const path = yield* Path.Path;
      const dir = yield* tempDir;
      yield* seedDatabase(path.join(dir, "variants.db"), (db) =>
        Effect.gen(function* () {
          yield* createTables(db);
          yield* db.run("INSERT INTO gen_metadata VALUES (?, ?)", [
            0,
            new Uint8Array(protoBytes(1, protoText(19, "Gemini 3.7 Flash Control"))),
          ]);
          yield* db.run("INSERT INTO steps VALUES (?, ?)", [
            0,
            new Uint8Array(protoBytes(9, protoNumber(2, 10))),
          ]);
          yield* db.run("INSERT INTO steps VALUES (?, ?)", [
            1,
            new Uint8Array(protoBytes(9, [...protoNumber(1, 1319), ...protoNumber(2, 11)])),
          ]);
          yield* db.run("INSERT INTO steps VALUES (?, ?)", [
            2,
            new Uint8Array(protoBytes(9, [...protoNumber(1, 1132), ...protoNumber(2, 12)])),
          ]);
          // A model-less step that only learns its model by merging with a named generation.
          yield* db.run("INSERT INTO steps VALUES (?, ?)", [
            5,
            new Uint8Array(protoBytes(9, [...protoNumber(2, 100), ...protoText(11, "response")])),
          ]);
          yield* db.run("INSERT INTO gen_metadata VALUES (?, ?)", [
            3,
            new Uint8Array(
              protoBytes(1, [
                ...protoText(19, "Gemini 3.8 Flash High"),
                ...protoBytes(4, [...protoNumber(2, 100), ...protoText(11, "response")]),
              ]),
            ),
          ]);
          yield* db.run("INSERT INTO gen_metadata VALUES (?, ?)", [
            4,
            new Uint8Array(
              protoBytes(1, [
                ...protoText(19, "gemini-4-neon-h"),
                ...protoBytes(4, [...protoNumber(2, 20), ...protoText(11, "response-h")]),
              ]),
            ),
          ]);
        }),
      );
      const result = yield* readAntigravityUsage(dir, 0);
      assert.deepStrictEqual(result.errors, []);
      assert.deepStrictEqual(
        records(result).map((record) => [record.model, record.rateModel]),
        [
          ["gemini-3.7-flash-control", "gemini-3.7-flash"],
          ["gemini-3.8-flash-medium", "gemini-3.8-flash"],
          ["gemini-3.5-flash-high", "gemini-3.5-flash"],
          ["gemini-3.8-flash-high", "gemini-3.8-flash"],
          ["gemini-4-neon-h", "gemini-4-neon"],
        ],
      );
      const table = parseRateTable({
        "gemini-3.7-flash": { input_cost_per_token: 0.75e-6, output_cost_per_token: 3.75e-6 },
        "gemini-3.8-flash": { input_cost_per_token: 0.75e-6, output_cost_per_token: 3.75e-6 },
        "gemini-3.5-flash": { input_cost_per_token: 0.5e-6, output_cost_per_token: 3e-6 },
        "gemini-4-neon": { input_cost_per_token: 2e-6, output_cost_per_token: 12e-6 },
      });
      const priced = records(result).map((record) => priceUsageWithCacheSavings(table, record));
      assert.deepStrictEqual(
        priced.map(({ costSource }) => costSource),
        Array(5).fill("modelPriced"),
      );
      for (const [index, expected] of [7.5e-6, 8.25e-6, 6e-6, 75e-6, 40e-6].entries()) {
        assert.closeTo(priced[index]!.costUsd, expected, 1e-12);
      }
    }).pipe(Effect.provide(NodeServices.layer)),
  );

  it.effect(
    "prices Antigravity Gemini -b variants and their unnamed model id at the base rate",
    () =>
      Effect.gen(function* () {
        const path = yield* Path.Path;
        const dir = yield* tempDir;
        yield* seedDatabase(path.join(dir, "neon-b.db"), (db) =>
          Effect.gen(function* () {
            yield* createTables(db);
            for (const [idx, name] of ["gemini-4-neon", "gemini-4-neon-b"].entries()) {
              yield* db.run("INSERT INTO gen_metadata VALUES (?, ?)", [
                idx,
                new Uint8Array(
                  protoBytes(1, [
                    ...protoText(19, name),
                    ...protoNumber(3, 1532),
                    ...protoBytes(4, [...protoNumber(2, 10), ...protoText(11, `named-${idx}`)]),
                  ]),
                ),
              ]);
            }
            yield* db.run("INSERT INTO steps VALUES (?, ?)", [
              5,
              new Uint8Array(
                protoBytes(9, [
                  ...protoNumber(1, 1532),
                  ...protoNumber(2, 10),
                  ...protoText(11, "unnamed"),
                ]),
              ),
            ]);
          }),
        );
        const result = yield* readAntigravityUsage(dir, 0);
        assert.deepStrictEqual(result.errors, []);
        assert.deepStrictEqual(
          records(result).map((record) => record.rateModel ?? record.model),
          ["gemini-4-neon", "gemini-4-neon", "gemini-4-neon"],
        );
      }).pipe(Effect.provide(NodeServices.layer)),
  );

  it.effect(
    "reads Antigravity step-only stores, skips index files and reports malformed databases",
    () =>
      Effect.gen(function* () {
        const fileSystem = yield* FileSystem.FileSystem;
        const path = yield* Path.Path;
        const dir = yield* tempDir;
        // agy 1.5.x keeps this index beside its conversations; it is not a conversation store.
        yield* seedDatabase(path.join(dir, "conversation_summaries.db"), (db) =>
          db.exec(
            "CREATE TABLE conversation_summaries (conversation_id TEXT PRIMARY KEY, title TEXT, step_count INTEGER)",
          ),
        );
        yield* seedDatabase(path.join(dir, "steps.db"), (db) =>
          Effect.gen(function* () {
            yield* db.exec("CREATE TABLE steps (idx INTEGER, metadata BLOB)");
            const usage = [...protoNumber(1, 246), ...protoNumber(2, 10), ...protoNumber(3, 5)];
            yield* db.run("INSERT INTO steps VALUES (?, ?)", [
              0,
              new Uint8Array([
                ...protoBytes(9, usage),
                ...protoBytes(8, protoNumber(1, 1780000000)),
              ]),
            ]);
          }),
        );
        yield* fileSystem.writeFileString(path.join(dir, "broken.db"), "not a sqlite database");
        // Integer 1 must stay rejected as non-blob rather than colliding with the oversized sentinel.
        yield* seedDatabase(path.join(dir, "non-blob.db"), (db) =>
          Effect.gen(function* () {
            yield* createTables(db);
            yield* db.run("INSERT INTO gen_metadata VALUES (?, ?)", [0, 1]);
          }),
        );
        const result = yield* readAntigravityUsage(dir, 0);
        assert.deepStrictEqual(result.errors, [
          path.join(dir, "broken.db"),
          path.join(dir, "non-blob.db"),
        ]);
        assert.strictEqual(records(result)[0]?.model, "gemini-2.5-pro");
        assert.strictEqual(records(result)[0]?.totals.outputTokens, 5);
      }).pipe(Effect.provide(NodeServices.layer)),
  );

  it.effect(
    "persists and reloads the Antigravity usage cache and serves fromMemory reads without disk I/O",
    () =>
      Effect.gen(function* () {
        const path = yield* Path.Path;
        const fs = yield* FileSystem.FileSystem;
        const dir = yield* fs.realPath(yield* tempDir);
        const stamp1 = [...protoNumber(1, 1780000000), ...protoNumber(2, 0)];
        const stamp2 = [...protoNumber(1, 1780500000), ...protoNumber(2, 0)];
        const usage1 = [...protoNumber(1, 1026), ...protoNumber(2, 50), ...protoText(11, "r-1")];
        const usage2 = [...protoNumber(1, 1026), ...protoNumber(2, 80), ...protoText(11, "r-2")];
        yield* seedDatabase(path.join(dir, "cached-session.db"), (db) =>
          Effect.gen(function* () {
            yield* createTables(db);
            yield* db.run("INSERT INTO gen_metadata VALUES (?, ?)", [
              0,
              new Uint8Array(
                protoBytes(1, [
                  ...protoBytes(4, usage1),
                  ...protoText(19, "Claude Opus 4.6"),
                  ...protoBytes(9, protoBytes(4, stamp1)),
                ]),
              ),
            ]);
            yield* db.run("INSERT INTO steps VALUES (?, ?)", [
              0,
              new Uint8Array([...protoBytes(9, usage2), ...protoBytes(8, stamp2)]),
            ]);
          }),
        );
        yield* seedDatabase(path.join(dir, "empty-session.db"), (db) => createTables(db));

        // Equal-quality cross-file dedupe across nested dir `a/nested.db` vs sibling `a-db.db`:
        // disk walk visits `a/nested.db` before `a-db.db`, and cache reload must assign the same owner.
        const nestedDir = path.join(dir, "a");
        yield* fs.makeDirectory(nestedDir);
        const sharedUsageNested = [
          ...protoNumber(1, 1026),
          ...protoNumber(2, 30),
          ...protoText(11, "r-shared"),
        ];
        const sharedUsageSibling = [
          ...protoNumber(1, 246),
          ...protoNumber(2, 30),
          ...protoText(11, "r-shared"),
        ];
        yield* seedDatabase(path.join(nestedDir, "nested.db"), (db) =>
          Effect.gen(function* () {
            yield* createTables(db);
            yield* db.run("INSERT INTO steps VALUES (?, ?)", [
              0,
              new Uint8Array([...protoBytes(9, sharedUsageNested), ...protoBytes(8, stamp1)]),
            ]);
          }),
        );
        yield* seedDatabase(path.join(dir, "a-db.db"), (db) =>
          Effect.gen(function* () {
            yield* createTables(db);
            yield* db.run("INSERT INTO steps VALUES (?, ?)", [
              0,
              new Uint8Array([...protoBytes(9, sharedUsageSibling), ...protoBytes(8, stamp1)]),
            ]);
          }),
        );

        const firstCache = makeAntigravityUsageCache();
        const first = yield* readAntigravityUsage(dir, 0, firstCache);
        assert.isTrue(firstCache.dirty);
        assert.strictEqual(records(first).length, 3);
        const diskShared = records(first).find(
          (record) => record.dedupeKey === "antigravity:11:r-shared",
        );
        assert.strictEqual(diskShared?.sessionId, "nested");
        assert.strictEqual(diskShared?.model, "claude-opus-4-6");

        const reloadCache = (source: ReturnType<typeof makeAntigravityUsageCache>) => {
          const next = makeAntigravityUsageCache();
          for (const [canonical, entry] of decodeAntigravityUsageCache(
            JSON.parse(encodeAntigravityUsageCache(source)),
          )) {
            next.databases.set(canonical, entry);
          }
          return next;
        };

        const encodedPayload = JSON.parse(encodeAntigravityUsageCache(firstCache)) as {
          readonly databases: Record<string, { readonly c?: unknown[][] }>;
        };
        const reloadedCache = reloadCache(firstCache);

        const { result: fromMemoryFull, resolutions: provisionalFirst } = yield* countResolutions(
          readAntigravityUsageFromCache([dir], 0, reloadedCache),
        );
        assert.strictEqual(provisionalFirst, 1);
        assert.strictEqual(reloadedCache.resolved, undefined);
        assert.strictEqual(reloadedCache.lastScannedAtMs, 0);
        const cachedShared = records(fromMemoryFull).find(
          (record) => record.dedupeKey === "antigravity:11:r-shared",
        );
        assert.strictEqual(cachedShared?.sessionId, diskShared?.sessionId);
        assert.strictEqual(cachedShared?.model, diskShared?.model);
        assert.deepStrictEqual(
          records(fromMemoryFull).map((record) => [
            record.dedupeKey,
            record.totals.uncachedInputTokens,
          ]),
          [
            ["antigravity:11:r-shared", 30],
            ["antigravity:11:r-2", 80],
            ["antigravity:11:r-1", 50],
          ],
        );

        // Negative token counts in persisted cache entries are rejected rather than reused.
        const corruptedKey = path.join(dir, "cached-session.db");
        const corruptedRow = [...(encodedPayload.databases[corruptedKey]?.c?.[0] ?? [])];
        corruptedRow[3] = -50;
        const corruptedDecoded = decodeAntigravityUsageCache({
          ...encodedPayload,
          databases: {
            ...encodedPayload.databases,
            [corruptedKey]: { ...encodedPayload.databases[corruptedKey], c: [corruptedRow] },
          },
        });
        assert.isFalse(corruptedDecoded.has(corruptedKey));

        // Version 2 caches hold model-id maps learned before gemini-*-b priced at its base model.
        const staleModels = {
          ...encodedPayload.databases[corruptedKey],
          m: [[1532, null]],
        };
        assert.strictEqual(
          decodeAntigravityUsageCache({
            ...encodedPayload,
            version: 2,
            databases: { ...encodedPayload.databases, [corruptedKey]: staleModels },
          }).size,
          0,
        );

        const { result: fromMemoryWindowed, resolutions: provisionalSecond } =
          yield* countResolutions(
            readAntigravityUsageFromCache([dir], 1780400000000, reloadedCache),
          );
        assert.strictEqual(provisionalSecond, 0);
        assert.deepStrictEqual(
          records(fromMemoryWindowed).map((record) => record.dedupeKey),
          ["antigravity:11:r-2"],
        );

        // Provisional reads never publish a snapshot; the unchanged exact follow-up reuses their resolution.
        assert.strictEqual(reloadedCache.resolved, undefined);
        const { result: second, resolutions: exactFollowup } = yield* countResolutions(
          readAntigravityUsage(dir, 0, reloadedCache),
        );
        assert.strictEqual(exactFollowup, 0);
        assert.strictEqual(reloadedCache.provisional, undefined);
        assert.isFalse(reloadedCache.dirty);
        assert.deepStrictEqual(second.files, first.files);

        // Symlinked root alias reuses provisional records while reporting the alias root and paths.
        const aliasParent = yield* tempDir;
        const aliasDir = path.join(aliasParent, "alias-root");
        yield* fs.symlink(dir, aliasDir);
        const aliasCache = reloadCache(firstCache);
        yield* readAntigravityUsageFromCache([dir], 0, aliasCache);
        const { result: aliasExact, resolutions: aliasResolutions } = yield* countResolutions(
          readAntigravityUsage(aliasDir, 0, aliasCache),
        );
        assert.strictEqual(aliasResolutions, 0);
        assert.strictEqual(aliasCache.provisional, undefined);
        assert.deepStrictEqual(aliasExact.files, (yield* readAntigravityUsage(aliasDir, 0)).files);

        // Creating or removing an empty configured root updates cache.resolved.existingDirs on hit.
        const emptyRoot = path.join(dir, "extra-root");
        const missingExtra = yield* readAntigravityUsage([dir, emptyRoot], 0, reloadedCache);
        assert.deepStrictEqual([...missingExtra.existingDirs], [dir]);
        yield* fs.makeDirectory(emptyRoot);
        const withExtra = yield* readAntigravityUsage([dir, emptyRoot], 0, reloadedCache);
        assert.deepStrictEqual([...withExtra.existingDirs], [dir, emptyRoot]);
        assert.deepStrictEqual([...(reloadedCache.resolved?.existingDirs ?? [])], [dir, emptyRoot]);
        const cachedWithExtra = yield* readAntigravityUsageFromCache(
          [dir, emptyRoot],
          0,
          reloadedCache,
        );
        assert.deepStrictEqual([...cachedWithExtra.existingDirs], [dir, emptyRoot]);

        // Corrupting a previously cached database evicts its stale entry from cache.databases.
        yield* fs.writeFileString(path.join(dir, "cached-session.db"), "corrupted");
        const afterCorrupt = yield* readAntigravityUsage([dir, emptyRoot], 0, reloadedCache);
        assert.include(afterCorrupt.errors, path.join(dir, "cached-session.db"));
        assert.isFalse(reloadedCache.databases.has(path.join(dir, "cached-session.db")));

        // A database removed past retention between the provisional and exact reads forces a fresh resolution.
        const removedCache = reloadCache(reloadedCache);
        yield* readAntigravityUsageFromCache([dir, emptyRoot], 0, removedCache);
        yield* fs.remove(path.join(nestedDir, "nested.db"));
        const afterRemoval = yield* countResolutions(
          readAntigravityUsage(
            [dir, emptyRoot],
            1780400000000,
            removedCache,
            Number.MAX_SAFE_INTEGER,
          ),
        );
        assert.strictEqual(afterRemoval.resolutions, 1);
        assert.deepStrictEqual(
          afterRemoval.result.files,
          (yield* readAntigravityUsage([dir, emptyRoot], 1780400000000)).files,
        );
      }).pipe(Effect.provide(NodeServices.layer)),
  );

  it.effect(
    "streams metadata in bounded turns with oversized blobs, nulls, reversed idx and mid-scan interruption",
    () =>
      Effect.gen(function* () {
        const path = yield* Path.Path;
        const dir = yield* tempDir;
        const padding = protoBytes(2, Array(200 * 1024).fill(7));
        const usage = (key: string, tokens: number) =>
          protoBytes(4, [...protoNumber(2, tokens), ...protoText(11, key)]);
        const generation = (idx: number, key: string, large: boolean) =>
          new Uint8Array([...protoBytes(1, usage(key, 1000 + idx)), ...(large ? padding : [])]);
        const step = (idx: number, large: boolean) =>
          new Uint8Array([
            ...protoBytes(9, [...protoNumber(2, 10 + idx), ...protoText(11, `s-${idx}`)]),
            ...(large ? padding : []),
          ]);
        yield* seedDatabase(path.join(dir, "large.db"), (db) =>
          Effect.gen(function* () {
            yield* db.exec("PRAGMA journal_mode=WAL");
            yield* createTables(db);
            // Reverse insertion order with two consecutive oversized blobs.
            for (const [position, idx] of Array.from(
              { length: 500 },
              (_, i) => 499 - i,
            ).entries()) {
              yield* db.run("INSERT INTO gen_metadata VALUES (?, ?)", [
                idx,
                generation(idx, `g-${idx}`, position === 40 || position === 41),
              ]);
            }
            for (let idx = 0; idx < 20; idx += 1) {
              yield* db.run("INSERT INTO steps VALUES (?, ?)", [
                idx === 8 ? null : idx,
                idx >= 5 && idx <= 12 ? null : step(idx, idx === 15 || idx === 16),
              ]);
            }
            // Null steps still count toward the row limit even though they consume no blob bytes.
            yield* db.exec(`
              WITH RECURSIVE padding(i) AS (VALUES(1) UNION ALL SELECT i+1 FROM padding WHERE i < 1800)
              INSERT INTO steps SELECT i+20, NULL FROM padding
            `);
          }),
        );
        // Interrupt mid-scan at the first yield and verify the scan stops cleanly without blocking subsequent reads.
        const yielded = yield* Deferred.make<void>();
        const interruptScheduler = new Scheduler.MixedScheduler("async", (task) => {
          Deferred.doneUnsafe(yielded, Effect.void);
          const timer = setImmediate(task);
          return () => clearImmediate(timer);
        });
        const fiber = yield* readAntigravityUsage(dir, 0).pipe(
          Effect.provideService(Scheduler.Scheduler, interruptScheduler),
          Effect.forkChild,
        );
        yield* Deferred.await(yielded);
        yield* Fiber.interrupt(fiber);
        assert.isTrue((yield* Fiber.await(fiber))._tag === "Failure");

        let turns = 0;
        const scheduler = new Scheduler.MixedScheduler("async", (task) => {
          turns += 1;
          const timer = setImmediate(task);
          return () => clearImmediate(timer);
        });
        const result = yield* readAntigravityUsage(dir, 0).pipe(
          Effect.provideService(Scheduler.Scheduler, scheduler),
        );
        assert.deepStrictEqual(result.errors, []);
        const steps = Array.from({ length: 20 }, (_, idx) => idx).filter(
          (idx) => idx < 5 || idx > 12,
        );
        const generations = Array.from({ length: 500 }, (_, idx) => `g-${idx}`);
        assert.deepStrictEqual(
          records(result).map((record) => record.dedupeKey),
          [
            ...steps.map((idx) => `antigravity:11:s-${idx}`),
            ...generations.map((key) => `antigravity:11:${key}`),
          ],
        );
        assert.strictEqual(records(result)[0]?.totals.uncachedInputTokens, 10);
        // Expect 24 yields. Removing either row cap loses seven, and yielding per row adds hundreds.
        assert.isAtLeast(turns, 22);
        assert.isBelow(turns, 32);
      }).pipe(Effect.provide(NodeServices.layer)),
  );

  it.effect("an empty WAL left by the reader's own read-only open keeps the cache valid", () =>
    Effect.gen(function* () {
      const fs = yield* FileSystem.FileSystem;
      const path = yield* Path.Path;
      const dir = yield* tempDir;
      const file = path.join(dir, "wal-session.db");
      yield* seedDatabase(file, (db) =>
        Effect.gen(function* () {
          yield* db.exec("PRAGMA journal_mode=WAL");
          yield* createTables(db);
        }),
      );
      assert.isFalse(yield* fs.exists(`${file}-wal`));

      const cache = makeAntigravityUsageCache();
      yield* readAntigravityUsage(dir, 0, cache);
      assert.strictEqual((yield* fs.stat(`${file}-wal`)).size, 0n);

      cache.dirty = false;
      yield* readAntigravityUsage(dir, 0, cache);
      assert.isFalse(cache.dirty);
    }).pipe(Effect.provide(NodeServices.layer)),
  );

  it.effect("keeps a deleted database's cached usage in later reads", () =>
    Effect.gen(function* () {
      const fs = yield* FileSystem.FileSystem;
      const path = yield* Path.Path;
      const dir = yield* tempDir;
      const file = path.join(dir, "deleted-session.db");
      const stamp = protoNumber(1, 1780000000);
      const usage = [...protoNumber(2, 100), ...protoNumber(3, 40), ...protoText(11, "response-1")];
      const generation = protoBytes(1, [
        ...protoBytes(4, usage),
        ...protoText(19, "Gemini 3 Pro"),
        ...protoBytes(9, protoBytes(4, stamp)),
      ]);
      yield* seedDatabase(file, (db) =>
        Effect.gen(function* () {
          yield* createTables(db);
          yield* db.run("INSERT INTO gen_metadata VALUES (?, ?)", [0, new Uint8Array(generation)]);
        }),
      );

      const cache = makeAntigravityUsageCache();
      const before = records(yield* readAntigravityUsage(dir, 0, cache));
      assert.strictEqual(before.length, 1);

      yield* fs.remove(file);
      const after = yield* readAntigravityUsage(dir, 0, cache);
      assert.deepStrictEqual(after.errors, []);
      assert.deepStrictEqual(records(after), before);
      const reloaded = makeAntigravityUsageCache();
      for (const [canonical, entry] of decodeAntigravityUsageCache(
        JSON.parse(encodeAntigravityUsageCache(cache)),
      )) {
        reloaded.databases.set(canonical, entry);
      }
      assert.deepStrictEqual(
        records(yield* readAntigravityUsageFromCache([dir], 0, reloaded)),
        before,
      );
    }).pipe(Effect.provide(NodeServices.layer)),
  );

  it.effect("prunes expired candidates inside live databases and round-trips delta overlays", () =>
    Effect.gen(function* () {
      const path = yield* Path.Path;
      const dir = yield* tempDir;
      const liveFile = path.join(dir, "live.db");
      const oldSec = 1780000000;
      const newSec = 1780100000;
      const mkGen = (sec: number, id: string) =>
        protoBytes(1, [
          ...protoBytes(4, [...protoNumber(2, 50), ...protoNumber(3, 10), ...protoText(11, id)]),
          ...protoText(19, "Gemini 3 Pro"),
          ...protoBytes(9, protoBytes(4, protoNumber(1, sec))),
        ]);
      yield* seedDatabase(liveFile, (db) =>
        Effect.gen(function* () {
          yield* createTables(db);
          yield* db.run("INSERT INTO gen_metadata VALUES (?, ?)", [
            0,
            new Uint8Array(mkGen(oldSec, "old-1")),
          ]);
          yield* db.run("INSERT INTO gen_metadata VALUES (?, ?)", [
            1,
            new Uint8Array(mkGen(newSec, "new-1")),
          ]);
        }),
      );

      const cache = makeAntigravityUsageCache();
      const first = yield* readAntigravityUsage(dir, 0, cache, 0);
      assert.strictEqual(records(first).length, 2);

      // Re-scanning the unchanged live DB with a newer retention cutoff prunes old-1 in place.
      cache.dirty = false;
      cache.dirtyKeys.clear();
      const pruned = yield* readAntigravityUsage(dir, 0, cache, newSec * 1000 - 1000);
      assert.isTrue(cache.dirty);
      assert.deepStrictEqual(
        records(pruned).map((r) => r.dedupeKey),
        ["antigravity:11:new-1"],
      );
      const encodedBase = encodeAntigravityUsageCache(cache, "base-1");
      assert.notInclude(encodedBase, "old-1");
      const decodedBase = decodeAntigravityUsageCacheDocument(JSON.parse(encodedBase));
      assert.strictEqual(decodedBase.baseId, "base-1");
      assert.strictEqual(decodedBase.databases.size, 1);

      const [liveCanonical] = [...decodedBase.databases.keys()];
      const deltaJson = JSON.parse(
        encodeAntigravityUsageCacheChanges(
          cache,
          "base-1",
          new Set([liveCanonical!]),
          new Set(["gone.db"]),
        ),
      );
      assert.isNull(decodeAntigravityUsageCacheChanges(deltaJson, "wrong-base"));
      const overlay = decodeAntigravityUsageCacheChanges(deltaJson, "base-1");
      assert.isNotNull(overlay);
      assert.deepStrictEqual(overlay!.deleted, ["gone.db"]);
      assert.isTrue(overlay!.updated.has(liveCanonical!));
    }).pipe(Effect.provide(NodeServices.layer)),
  );

  it.effect(
    "debounces persistence for 60s, writes .changes deltas, and reloads across restart",
    () =>
      Effect.gen(function* () {
        const fs = yield* FileSystem.FileSystem;
        const path = yield* Path.Path;
        const dataDir = yield* tempDir;
        const stateDir = yield* tempDir;
        const mkGen = (sec: number, id: string) =>
          protoBytes(1, [
            ...protoBytes(4, [...protoNumber(2, 20), ...protoNumber(3, 5), ...protoText(11, id)]),
            ...protoText(19, "Gemini 3 Pro"),
            ...protoBytes(9, protoBytes(4, protoNumber(1, sec))),
          ]);
        const dbA = path.join(dataDir, "session-a.db");
        const dbB = path.join(dataDir, "session-b.db");
        yield* seedDatabase(dbA, (db) =>
          Effect.gen(function* () {
            yield* createTables(db);
            yield* db.run("INSERT INTO gen_metadata VALUES (?, ?)", [
              0,
              new Uint8Array(mkGen(1780000100, "a-1")),
            ]);
          }),
        );

        const makeHostLayer = (dir: string) =>
          Layer.succeed(
            ProviderHost.ProviderHost,
            ProviderHost.ProviderHost.of({
              paths: {
                cwd: dir,
                baseDir: dir,
                stateDir: dir,
                providerStatusCacheDir: dir,
                attachmentsDir: dir,
              },
              settings: {
                get: Effect.succeed(DEFAULT_SERVER_SETTINGS),
                withSnapshot: (use) => use(DEFAULT_SERVER_SETTINGS),
                changes: Stream.empty,
                subscribe: Effect.succeed(Stream.empty),
              },
              shouldRunBackgroundWork: () => Effect.succeed(true),
              resolveAttachmentPath: () => null,
              credentials: () => Effect.die("unused"),
              compatibility: { minVersion: () => undefined, isSupported: () => true } as never,
            }),
          );

        const basePath = path.join(stateDir, ANTIGRAVITY_CACHE_FILE_NAME);
        const changesPath = path.join(stateDir, ANTIGRAVITY_CACHE_CHANGES_FILE_NAME);
        const instance = {
          instanceId: ProviderInstanceId.make("ag-test"),
          config: undefined,
          environment: { ANTIGRAVITY_DATA_DIR: dataDir },
          configured: true,
        };
        const baseWritten = yield* Deferred.make<void>();
        const observedFs = FileSystem.make({
          ...fs,
          rename: (from, to) =>
            fs
              .rename(from, to)
              .pipe(
                Effect.ensuring(
                  to === basePath
                    ? Deferred.succeed(baseWritten, undefined).pipe(Effect.asVoid)
                    : Effect.void,
                ),
              ),
        });
        const serviceLayer = AntigravityUsage.layer.pipe(
          Layer.provide(makeHostLayer(stateDir)),
          Layer.provide(NodeCrypto.layer),
        );

        // First scan writes nothing until 60s elapses, then the timer itself writes the base snapshot.
        yield* Effect.gen(function* () {
          const svc = yield* AntigravityUsage.AntigravityUsage;
          yield* svc.scan({
            instances: [instance],
            unreadInstanceIds: [],
            windowStartMs: 0,
            retentionCutoffMs: 0,
          });
          yield* TestClock.adjust(Duration.seconds(59));
          assert.isFalse(yield* fs.exists(basePath));
          yield* TestClock.adjust(Duration.seconds(1));
          yield* Deferred.await(baseWritten);
          assert.isTrue(yield* fs.exists(basePath));
          assert.isFalse(yield* fs.exists(changesPath));
        }).pipe(
          Effect.provide(serviceLayer),
          Effect.provideService(FileSystem.FileSystem, observedFs),
        );

        const baseBefore = yield* fs.readFileString(basePath);

        // Second instance reloads base, scans a new DB, and flushes only .changes without touching base.
        yield* seedDatabase(dbB, (db) =>
          Effect.gen(function* () {
            yield* createTables(db);
            yield* db.run("INSERT INTO gen_metadata VALUES (?, ?)", [
              0,
              new Uint8Array(mkGen(1780000200, "b-1")),
            ]);
          }),
        );
        yield* Effect.gen(function* () {
          const svc = yield* AntigravityUsage.AntigravityUsage;
          yield* svc.scan({
            instances: [instance],
            unreadInstanceIds: [],
            windowStartMs: 0,
            retentionCutoffMs: 0,
          });
          yield* svc.awaitPersisted;
          assert.isTrue(yield* fs.exists(changesPath));
          assert.strictEqual(yield* fs.readFileString(basePath), baseBefore);
        }).pipe(Effect.provide(serviceLayer));

        // Third instance restarts cleanly and reads both a-1 (base) and b-1 (.changes) from memory.
        yield* Effect.gen(function* () {
          const svc = yield* AntigravityUsage.AntigravityUsage;
          const loaded = yield* svc.scan({
            instances: [instance],
            unreadInstanceIds: [],
            windowStartMs: 0,
            retentionCutoffMs: 0,
            fromMemory: true,
          });
          const keys = loaded
            .flatMap((source) => source.files ?? [])
            .flatMap((file) => file.records)
            .map((record) => record.dedupeKey)
            .sort();
          assert.deepStrictEqual(keys, ["antigravity:11:a-1", "antigravity:11:b-1"]);
        }).pipe(Effect.provide(serviceLayer));
      }).pipe(Effect.provide(NodeServices.layer)),
  );

  it.effect("flushes a pending 60s debounce once when its scope closes", () =>
    Effect.gen(function* () {
      const fs = yield* FileSystem.FileSystem;
      const path = yield* Path.Path;
      const dataDir = yield* tempDir;
      const stateDir = yield* tempDir;
      const dbPath = path.join(dataDir, "scope-flush.db");
      const basePath = path.join(stateDir, ANTIGRAVITY_CACHE_FILE_NAME);
      const gen = protoBytes(1, [
        ...protoBytes(4, [...protoNumber(2, 10), ...protoNumber(3, 2), ...protoText(11, "s-1")]),
        ...protoText(19, "Gemini 3 Pro"),
        ...protoBytes(9, protoBytes(4, protoNumber(1, 1780000100))),
      ]);
      yield* seedDatabase(dbPath, (db) =>
        Effect.gen(function* () {
          yield* createTables(db);
          yield* db.run("INSERT INTO gen_metadata VALUES (?, ?)", [0, new Uint8Array(gen)]);
        }),
      );
      let baseRenames = 0;
      const observedFs = FileSystem.make({
        ...fs,
        rename: (from, to) =>
          fs.rename(from, to).pipe(
            Effect.ensuring(
              Effect.sync(() => {
                if (to === basePath) baseRenames += 1;
              }),
            ),
          ),
      });
      const hostLayer = Layer.succeed(
        ProviderHost.ProviderHost,
        ProviderHost.ProviderHost.of({
          paths: {
            cwd: stateDir,
            baseDir: stateDir,
            stateDir,
            providerStatusCacheDir: stateDir,
            attachmentsDir: stateDir,
          },
          settings: {
            get: Effect.succeed(DEFAULT_SERVER_SETTINGS),
            withSnapshot: (use) => use(DEFAULT_SERVER_SETTINGS),
            changes: Stream.empty,
            subscribe: Effect.succeed(Stream.empty),
          },
          shouldRunBackgroundWork: () => Effect.succeed(true),
          resolveAttachmentPath: () => null,
          credentials: () => Effect.die("unused"),
          compatibility: { minVersion: () => undefined, isSupported: () => true } as never,
        }),
      );
      const serviceLayer = AntigravityUsage.layer.pipe(
        Layer.provide(hostLayer),
        Layer.provide(NodeCrypto.layer),
        Layer.provide(Layer.succeed(FileSystem.FileSystem, observedFs)),
      );
      const scope = yield* Scope.make();
      const context = yield* Layer.buildWithScope(serviceLayer, scope);
      yield* Effect.gen(function* () {
        const svc = yield* AntigravityUsage.AntigravityUsage;
        yield* svc.scan({
          instances: [
            {
              instanceId: ProviderInstanceId.make("ag-scope"),
              config: undefined,
              environment: { ANTIGRAVITY_DATA_DIR: dataDir },
              configured: true,
            },
          ],
          unreadInstanceIds: [],
          windowStartMs: 0,
          retentionCutoffMs: 0,
        });
        assert.isFalse(yield* fs.exists(basePath));
      }).pipe(Effect.provide(context));
      yield* Scope.close(scope, Exit.void);
      assert.isTrue(yield* fs.exists(basePath));
      assert.strictEqual(baseRenames, 1);
      assert.include(yield* fs.readFileString(basePath), "s-1");
    }).pipe(Effect.provide(NodeServices.layer)),
  );

  it.effect(
    "compaction encodes its captured snapshot and preserves concurrent updates and tombstones",
    () =>
      Effect.gen(function* () {
        const fs = yield* FileSystem.FileSystem;
        const path = yield* Path.Path;
        const dataDir = yield* tempDir;
        const stateDir = yield* tempDir;
        const oldSec = 1780000000;
        const newSec = 1780100000;
        const cutoffMs = oldSec * 1000 + 1000;
        const mkGen = (sec: number, id: string) =>
          protoBytes(1, [
            ...protoBytes(4, [...protoNumber(2, 20), ...protoNumber(3, 5), ...protoText(11, id)]),
            ...protoText(19, "Gemini 3 Pro"),
            ...protoBytes(9, protoBytes(4, protoNumber(1, sec))),
          ]);
        const writeDb = (filePath: string, sec: number, id: string) =>
          seedDatabase(filePath, (db) =>
            Effect.gen(function* () {
              yield* createTables(db);
              yield* db.run("INSERT INTO gen_metadata VALUES (?, ?)", [
                0,
                new Uint8Array(mkGen(sec, id)),
              ]);
            }),
          );
        const dbA = path.join(dataDir, "session-a.db");
        const dbB = path.join(dataDir, "session-b.db");
        const dbC = path.join(dataDir, "session-c.db");
        const dbKeep = path.join(dataDir, "session-keep.db");
        yield* writeDb(dbA, oldSec, "a-1");
        yield* writeDb(dbB, oldSec, "b-1");
        yield* writeDb(dbKeep, newSec, "k-1");

        const basePath = path.join(stateDir, ANTIGRAVITY_CACHE_FILE_NAME);
        const changesPath = path.join(stateDir, ANTIGRAVITY_CACHE_CHANGES_FILE_NAME);
        const writeStarted = yield* Deferred.make<void>();
        const releaseWrite = yield* Deferred.make<void>();
        let pauseNextBase = true;
        const pausedFs = FileSystem.make({
          ...fs,
          rename: (from, to) =>
            to === basePath && pauseNextBase
              ? Effect.gen(function* () {
                  pauseNextBase = false;
                  yield* Deferred.succeed(writeStarted, undefined);
                  yield* Deferred.await(releaseWrite);
                  yield* fs.rename(from, to);
                })
              : fs.rename(from, to),
        });
        const hostLayer = Layer.succeed(
          ProviderHost.ProviderHost,
          ProviderHost.ProviderHost.of({
            paths: {
              cwd: stateDir,
              baseDir: stateDir,
              stateDir,
              providerStatusCacheDir: stateDir,
              attachmentsDir: stateDir,
            },
            settings: {
              get: Effect.succeed(DEFAULT_SERVER_SETTINGS),
              withSnapshot: (use) => use(DEFAULT_SERVER_SETTINGS),
              changes: Stream.empty,
              subscribe: Effect.succeed(Stream.empty),
            },
            shouldRunBackgroundWork: () => Effect.succeed(true),
            resolveAttachmentPath: () => null,
            credentials: () => Effect.die("unused"),
            compatibility: { minVersion: () => undefined, isSupported: () => true } as never,
          }),
        );
        const serviceLayer = AntigravityUsage.layer.pipe(
          Layer.provide(hostLayer),
          Layer.provide(NodeCrypto.layer),
        );
        const instance = {
          instanceId: ProviderInstanceId.make("ag-compact"),
          config: undefined,
          environment: { ANTIGRAVITY_DATA_DIR: dataDir },
          configured: true,
        };

        yield* Effect.gen(function* () {
          const svc = yield* AntigravityUsage.AntigravityUsage;
          yield* svc.scan({
            instances: [instance],
            unreadInstanceIds: [],
            windowStartMs: 0,
            retentionCutoffMs: 0,
          });
          yield* fs.remove(dbA);
          yield* svc.scan({
            instances: [instance],
            unreadInstanceIds: [],
            windowStartMs: 0,
            retentionCutoffMs: cutoffMs,
          });
          const flushFiber = yield* Effect.forkChild(svc.awaitPersisted);
          yield* Deferred.await(writeStarted);

          // Mutate live state while base compaction is paused mid-write.
          yield* writeDb(dbA, newSec, "a-2");
          yield* writeDb(dbC, newSec, "c-1");
          yield* fs.remove(dbB);
          yield* svc.scan({
            instances: [instance],
            unreadInstanceIds: [],
            windowStartMs: 0,
            retentionCutoffMs: cutoffMs,
          });

          yield* Deferred.succeed(releaseWrite, undefined);
          yield* Fiber.join(flushFiber);

          const baseContents = yield* fs.readFileString(basePath);
          assert.include(baseContents, "k-1");
          assert.notInclude(baseContents, "a-2");
          assert.notInclude(baseContents, "c-1");

          yield* svc.awaitPersisted;
          assert.isTrue(yield* fs.exists(changesPath));
          const deltaRaw = JSON.parse(yield* fs.readFileString(changesPath)) as {
            readonly deleted: readonly string[];
          };
          assert.isTrue(deltaRaw.deleted.some((key) => key.endsWith("session-b.db")));
        }).pipe(
          Effect.provide(serviceLayer),
          Effect.provideService(FileSystem.FileSystem, pausedFs),
        );

        yield* Effect.gen(function* () {
          const svc = yield* AntigravityUsage.AntigravityUsage;
          const loaded = yield* svc.scan({
            instances: [instance],
            unreadInstanceIds: [],
            windowStartMs: 0,
            retentionCutoffMs: cutoffMs,
            fromMemory: true,
          });
          const keys = loaded
            .flatMap((source) => source.files ?? [])
            .flatMap((file) => file.records)
            .map((record) => record.dedupeKey)
            .sort();
          assert.deepStrictEqual(keys, [
            "antigravity:11:a-2",
            "antigravity:11:c-1",
            "antigravity:11:k-1",
          ]);
        }).pipe(Effect.provide(serviceLayer));
      }).pipe(Effect.provide(NodeServices.layer)),
  );

  it.effect(
    "sequential compactions under a fixed TestClock emit distinct UUID baseIds and ignore stale journals",
    () =>
      Effect.gen(function* () {
        const fs = yield* FileSystem.FileSystem;
        const path = yield* Path.Path;
        const dataDir = yield* tempDir;
        const stateDir = yield* tempDir;
        const mkGen = (sec: number, id: string) =>
          protoBytes(1, [
            ...protoBytes(4, [...protoNumber(2, 15), ...protoNumber(3, 3), ...protoText(11, id)]),
            ...protoText(19, "Gemini 3 Pro"),
            ...protoBytes(9, protoBytes(4, protoNumber(1, sec))),
          ]);
        const writeDb = (name: string, id: string) =>
          seedDatabase(path.join(dataDir, name), (db) =>
            Effect.gen(function* () {
              yield* createTables(db);
              yield* db.run("INSERT INTO gen_metadata VALUES (?, ?)", [
                0,
                new Uint8Array(mkGen(1780000100, id)),
              ]);
            }),
          );
        yield* writeDb("s-0.db", "id-0");
        const basePath = path.join(stateDir, ANTIGRAVITY_CACHE_FILE_NAME);
        const changesPath = path.join(stateDir, ANTIGRAVITY_CACHE_CHANGES_FILE_NAME);
        const hostLayer = Layer.succeed(
          ProviderHost.ProviderHost,
          ProviderHost.ProviderHost.of({
            paths: {
              cwd: stateDir,
              baseDir: stateDir,
              stateDir,
              providerStatusCacheDir: stateDir,
              attachmentsDir: stateDir,
            },
            settings: {
              get: Effect.succeed(DEFAULT_SERVER_SETTINGS),
              withSnapshot: (use) => use(DEFAULT_SERVER_SETTINGS),
              changes: Stream.empty,
              subscribe: Effect.succeed(Stream.empty),
            },
            shouldRunBackgroundWork: () => Effect.succeed(true),
            resolveAttachmentPath: () => null,
            credentials: () => Effect.die("unused"),
            compatibility: { minVersion: () => undefined, isSupported: () => true } as never,
          }),
        );
        const serviceLayer = AntigravityUsage.layer.pipe(
          Layer.provide(hostLayer),
          Layer.provide(NodeCrypto.layer),
        );
        const instance = {
          instanceId: ProviderInstanceId.make("ag-uuid"),
          config: undefined,
          environment: { ANTIGRAVITY_DATA_DIR: dataDir },
          configured: true,
        };
        const uuidPattern = /^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$/i;

        let baseId1 = "";
        let baseId2 = "";
        let staleJournal = "";
        yield* Effect.gen(function* () {
          const svc = yield* AntigravityUsage.AntigravityUsage;
          yield* svc.scan({
            instances: [instance],
            unreadInstanceIds: [],
            windowStartMs: 0,
            retentionCutoffMs: 0,
          });
          yield* svc.awaitPersisted;
          const doc1 = JSON.parse(yield* fs.readFileString(basePath)) as {
            readonly baseId: string;
            readonly databases: Record<string, unknown>;
          };
          baseId1 = doc1.baseId;
          assert.match(baseId1, uuidPattern);
          staleJournal = encodeAntigravityUsageCacheChanges(
            makeAntigravityUsageCache(),
            baseId1,
            new Set(),
            new Set(Object.keys(doc1.databases)),
          );

          // Add 9 DBs to exceed DELTA_MIN_COMPACTION_ENTRIES (8) and force a second compaction.
          for (let i = 1; i <= 9; i += 1) {
            yield* writeDb(`s-${i}.db`, `id-${i}`);
          }
          yield* svc.scan({
            instances: [instance],
            unreadInstanceIds: [],
            windowStartMs: 0,
            retentionCutoffMs: 0,
          });
          yield* svc.awaitPersisted;
          const doc2 = JSON.parse(yield* fs.readFileString(basePath)) as {
            readonly baseId: string;
          };
          baseId2 = doc2.baseId;
          assert.match(baseId2, uuidPattern);
          assert.notStrictEqual(baseId2, baseId1);
        }).pipe(Effect.provide(serviceLayer));

        // Write the stale journal targeting baseId1 and confirm restart ignores it.
        yield* fs.writeFileString(changesPath, staleJournal);
        yield* Effect.gen(function* () {
          const svc = yield* AntigravityUsage.AntigravityUsage;
          const loaded = yield* svc.scan({
            instances: [instance],
            unreadInstanceIds: [],
            windowStartMs: 0,
            retentionCutoffMs: 0,
            fromMemory: true,
          });
          const keys = loaded
            .flatMap((source) => source.files ?? [])
            .flatMap((file) => file.records)
            .map((record) => record.dedupeKey);
          assert.include(keys, "antigravity:11:id-0");
        }).pipe(Effect.provide(serviceLayer));
      }).pipe(Effect.provide(NodeServices.layer)),
  );

  it.effect(
    "restores live Antigravity history when widening retention in memory and across restart",
    () =>
      Effect.gen(function* () {
        const fs = yield* FileSystem.FileSystem;
        const path = yield* Path.Path;
        const dataDir = yield* tempDir;
        const stateDir = yield* tempDir;
        const oldSec = 1780000000;
        const newSec = 1780100000;
        const cutoffMs = newSec * 1000 - 1000;
        const mkGen = (sec: number, id: string) =>
          protoBytes(1, [
            ...protoBytes(4, [...protoNumber(2, 20), ...protoNumber(3, 5), ...protoText(11, id)]),
            ...protoText(19, "Gemini 3 Pro"),
            ...protoBytes(9, protoBytes(4, protoNumber(1, sec))),
          ]);
        yield* seedDatabase(path.join(dataDir, "live-widen.db"), (db) =>
          Effect.gen(function* () {
            yield* createTables(db);
            yield* db.run("INSERT INTO gen_metadata VALUES (?, ?)", [
              0,
              new Uint8Array(mkGen(oldSec, "old-live")),
            ]);
            yield* db.run("INSERT INTO gen_metadata VALUES (?, ?)", [
              1,
              new Uint8Array(mkGen(newSec, "new-live")),
            ]);
          }),
        );
        const basePath = path.join(stateDir, ANTIGRAVITY_CACHE_FILE_NAME);
        const hostLayer = Layer.succeed(
          ProviderHost.ProviderHost,
          ProviderHost.ProviderHost.of({
            paths: {
              cwd: stateDir,
              baseDir: stateDir,
              stateDir,
              providerStatusCacheDir: stateDir,
              attachmentsDir: stateDir,
            },
            settings: {
              get: Effect.succeed(DEFAULT_SERVER_SETTINGS),
              withSnapshot: (use) => use(DEFAULT_SERVER_SETTINGS),
              changes: Stream.empty,
              subscribe: Effect.succeed(Stream.empty),
            },
            shouldRunBackgroundWork: () => Effect.succeed(true),
            resolveAttachmentPath: () => null,
            credentials: () => Effect.die("unused"),
            compatibility: { minVersion: () => undefined, isSupported: () => true } as never,
          }),
        );
        const serviceLayer = AntigravityUsage.layer.pipe(
          Layer.provide(hostLayer),
          Layer.provide(NodeCrypto.layer),
        );
        const instance = {
          instanceId: ProviderInstanceId.make("ag-widen"),
          config: undefined,
          environment: { ANTIGRAVITY_DATA_DIR: dataDir },
          configured: true,
        };
        const keysOf = (
          scans: readonly {
            readonly files:
              | readonly { readonly records: readonly { readonly dedupeKey: string | null }[] }[]
              | null;
          }[],
        ) =>
          scans
            .flatMap((source) => source.files ?? [])
            .flatMap((file) => file.records)
            .map((record) => record.dedupeKey)
            .sort();

        const countExactScans = <A, E, R>(effect: Effect.Effect<A, E, R>) => {
          let exactScans = 0;
          const tracer = Tracer.make({
            span: (options) => {
              if (options.name === "readAntigravityUsage") exactScans += 1;
              return new Tracer.NativeSpan(options);
            },
          });
          return effect.pipe(
            Effect.withTracer(tracer),
            Effect.withTracerEnabled(true),
            Effect.map((result) => ({ result, exactScans })),
          );
        };

        yield* TestClock.setTime(1_780_200_000_000);
        yield* Effect.gen(function* () {
          const svc = yield* AntigravityUsage.AntigravityUsage;
          const { result: pruned, exactScans: initialScans } = yield* countExactScans(
            svc.scan({
              instances: [instance],
              unreadInstanceIds: [],
              windowStartMs: 0,
              retentionCutoffMs: cutoffMs,
            }),
          );
          assert.strictEqual(initialScans, 1);
          assert.deepStrictEqual(keysOf(pruned), ["antigravity:11:new-live"]);

          const { result: staleHit, exactScans: staleHitScans } = yield* countExactScans(
            svc.scan({
              instances: [instance],
              unreadInstanceIds: [],
              windowStartMs: 0,
              retentionCutoffMs: cutoffMs,
              maxStaleMs: 60_000,
            }),
          );
          assert.strictEqual(staleHitScans, 0);
          assert.deepStrictEqual(keysOf(staleHit), ["antigravity:11:new-live"]);

          const { result: widenedStale, exactScans: widenedStaleScans } = yield* countExactScans(
            svc.scan({
              instances: [instance],
              unreadInstanceIds: [],
              windowStartMs: 0,
              retentionCutoffMs: 0,
              maxStaleMs: 60_000,
            }),
          );
          assert.strictEqual(widenedStaleScans, 1);
          assert.deepStrictEqual(keysOf(widenedStale), [
            "antigravity:11:new-live",
            "antigravity:11:old-live",
          ]);

          yield* svc.scan({
            instances: [instance],
            unreadInstanceIds: [],
            windowStartMs: 0,
            retentionCutoffMs: cutoffMs,
          });
          const widenedMemory = yield* svc.scan({
            instances: [instance],
            unreadInstanceIds: [],
            windowStartMs: 0,
            retentionCutoffMs: 0,
            fromMemory: true,
          });
          assert.deepStrictEqual(keysOf(widenedMemory), [
            "antigravity:11:new-live",
            "antigravity:11:old-live",
          ]);

          yield* svc.scan({
            instances: [instance],
            unreadInstanceIds: [],
            windowStartMs: 0,
            retentionCutoffMs: cutoffMs,
          });
          yield* svc.awaitPersisted;
          const saved = JSON.parse(yield* fs.readFileString(basePath)) as {
            readonly databases: Record<string, { readonly s?: number }>;
          };
          const [entry] = Object.values(saved.databases);
          assert.strictEqual(entry?.s, cutoffMs);
        }).pipe(Effect.provide(serviceLayer));

        // Across restart, cold fromMemory sees coveredSinceMs > 0 and falls through to disk.
        yield* Effect.gen(function* () {
          const svc = yield* AntigravityUsage.AntigravityUsage;
          const loaded = yield* svc.scan({
            instances: [instance],
            unreadInstanceIds: [],
            windowStartMs: 0,
            retentionCutoffMs: 0,
            fromMemory: true,
          });
          assert.deepStrictEqual(keysOf(loaded), [
            "antigravity:11:new-live",
            "antigravity:11:old-live",
          ]);
        }).pipe(Effect.provide(serviceLayer));
      }).pipe(Effect.provide(NodeServices.layer)),
  );

  it.effect(
    "invalidates resolved cache and omits expired retained rows when tightening retention",
    () =>
      Effect.gen(function* () {
        const fs = yield* FileSystem.FileSystem;
        const path = yield* Path.Path;
        const dir = yield* tempDir;
        const file = path.join(dir, "retained-tighten.db");
        const oldSec = 1780000000;
        const newSec = 1780100000;
        const mkGen = (sec: number, id: string) =>
          protoBytes(1, [
            ...protoBytes(4, [...protoNumber(2, 20), ...protoNumber(3, 5), ...protoText(11, id)]),
            ...protoText(19, "Gemini 3 Pro"),
            ...protoBytes(9, protoBytes(4, protoNumber(1, sec))),
          ]);
        yield* seedDatabase(file, (db) =>
          Effect.gen(function* () {
            yield* createTables(db);
            yield* db.run("INSERT INTO gen_metadata VALUES (?, ?)", [
              0,
              new Uint8Array(mkGen(oldSec, "ret-old")),
            ]);
            yield* db.run("INSERT INTO gen_metadata VALUES (?, ?)", [
              1,
              new Uint8Array(mkGen(newSec, "ret-new")),
            ]);
          }),
        );
        const cache = makeAntigravityUsageCache();
        yield* readAntigravityUsage(dir, 0, cache, 0);
        yield* fs.remove(file);
        const beforeTighten = yield* readAntigravityUsage(dir, 0, cache, 0);
        assert.deepStrictEqual(
          records(beforeTighten)
            .map((r) => r.dedupeKey)
            .sort(),
          ["antigravity:11:ret-new", "antigravity:11:ret-old"],
        );
        const afterTighten = yield* readAntigravityUsage(dir, 0, cache, newSec * 1000 - 1000);
        assert.deepStrictEqual(
          records(afterTighten).map((r) => r.dedupeKey),
          ["antigravity:11:ret-new"],
        );
        assert.strictEqual(cache.resolved?.oldestCandidateTimestampMs, newSec * 1000);
      }).pipe(Effect.provide(NodeServices.layer)),
  );

  it.effect(
    "rejects corrupt .changes journals atomically without partially applying tombstones",
    () =>
      Effect.gen(function* () {
        const fs = yield* FileSystem.FileSystem;
        const path = yield* Path.Path;
        const dataDir = yield* tempDir;
        const stateDir = yield* tempDir;
        const mkGen = (sec: number, id: string) =>
          protoBytes(1, [
            ...protoBytes(4, [...protoNumber(2, 10), ...protoNumber(3, 2), ...protoText(11, id)]),
            ...protoText(19, "Gemini 3 Pro"),
            ...protoBytes(9, protoBytes(4, protoNumber(1, sec))),
          ]);
        yield* seedDatabase(path.join(dataDir, "base.db"), (db) =>
          Effect.gen(function* () {
            yield* createTables(db);
            yield* db.run("INSERT INTO gen_metadata VALUES (?, ?)", [
              0,
              new Uint8Array(mkGen(1780000100, "base-1")),
            ]);
          }),
        );
        const basePath = path.join(stateDir, ANTIGRAVITY_CACHE_FILE_NAME);
        const changesPath = path.join(stateDir, ANTIGRAVITY_CACHE_CHANGES_FILE_NAME);
        const hostLayer = Layer.succeed(
          ProviderHost.ProviderHost,
          ProviderHost.ProviderHost.of({
            paths: {
              cwd: stateDir,
              baseDir: stateDir,
              stateDir,
              providerStatusCacheDir: stateDir,
              attachmentsDir: stateDir,
            },
            settings: {
              get: Effect.succeed(DEFAULT_SERVER_SETTINGS),
              withSnapshot: (use) => use(DEFAULT_SERVER_SETTINGS),
              changes: Stream.empty,
              subscribe: Effect.succeed(Stream.empty),
            },
            shouldRunBackgroundWork: () => Effect.succeed(true),
            resolveAttachmentPath: () => null,
            credentials: () => Effect.die("unused"),
            compatibility: { minVersion: () => undefined, isSupported: () => true } as never,
          }),
        );
        const serviceLayer = AntigravityUsage.layer.pipe(
          Layer.provide(hostLayer),
          Layer.provide(NodeCrypto.layer),
        );
        const instance = {
          instanceId: ProviderInstanceId.make("ag-corrupt"),
          config: undefined,
          environment: { ANTIGRAVITY_DATA_DIR: dataDir },
          configured: true,
        };

        let baseId = "";
        let baseKey = "";
        yield* Effect.gen(function* () {
          const svc = yield* AntigravityUsage.AntigravityUsage;
          yield* svc.scan({
            instances: [instance],
            unreadInstanceIds: [],
            windowStartMs: 0,
            retentionCutoffMs: 0,
          });
          yield* svc.awaitPersisted;
          const doc = JSON.parse(yield* fs.readFileString(basePath)) as {
            readonly baseId: string;
            readonly databases: Record<string, unknown>;
          };
          baseId = doc.baseId;
          baseKey = Object.keys(doc.databases)[0]!;
        }).pipe(Effect.provide(serviceLayer));

        const corruptInvalidEntry = {
          version: 3,
          baseId,
          strings: [],
          databases: { "bad.db": { f: "fp", m: [], c: "not-an-array" } },
          deleted: [baseKey],
        };
        assert.isNull(decodeAntigravityUsageCacheChanges(corruptInvalidEntry, baseId));
        assert.isNull(
          decodeAntigravityUsageCacheChanges(
            {
              version: 3,
              baseId,
              strings: [],
              databases: { "bad-s.db": { f: "fp", s: -5, n: true } },
              deleted: [baseKey],
            },
            baseId,
          ),
        );
        const corruptNullEntry = {
          version: 3,
          baseId,
          strings: [],
          databases: { "bad-null.db": { f: "fp", n: true, c: "invalid" } },
          deleted: [baseKey],
        };
        assert.isNull(decodeAntigravityUsageCacheChanges(corruptNullEntry, baseId));

        yield* fs.writeFileString(changesPath, JSON.stringify(corruptNullEntry));
        yield* Effect.gen(function* () {
          const svc = yield* AntigravityUsage.AntigravityUsage;
          const loaded = yield* svc.scan({
            instances: [instance],
            unreadInstanceIds: [],
            windowStartMs: 0,
            retentionCutoffMs: 0,
            fromMemory: true,
          });
          const keys = loaded
            .flatMap((source) => source.files ?? [])
            .flatMap((file) => file.records)
            .map((record) => record.dedupeKey);
          assert.deepStrictEqual(keys, ["antigravity:11:base-1"]);
        }).pipe(Effect.provide(serviceLayer));
      }).pipe(Effect.provide(NodeServices.layer)),
  );
  it.effect("bypasses warm cache when tightening retention past an expired merged candidate", () =>
    Effect.gen(function* () {
      const fs = yield* FileSystem.FileSystem;
      const path = yield* Path.Path;
      const dataDir = yield* tempDir;
      const stateDir = yield* tempDir;
      const oldSec = 1780000000;
      const newSec = 1780100000;
      const cutoffMs = newSec * 1000 - 1000;
      const mkGen = (inputTokens: number, outputTokens: number, id: string, sec?: number) =>
        protoBytes(1, [
          ...protoBytes(4, [
            ...protoNumber(2, inputTokens),
            ...protoNumber(3, outputTokens),
            ...protoText(11, id),
          ]),
          ...protoText(19, "Gemini 3 Pro"),
          ...(sec === undefined ? [] : protoBytes(9, protoBytes(4, protoNumber(1, sec)))),
        ]);
      const oldDb = path.join(dataDir, "older-larger.db");
      const newDb = path.join(dataDir, "newer-smaller.db");
      yield* seedDatabase(oldDb, (db) =>
        Effect.gen(function* () {
          yield* createTables(db);
          yield* db.run("INSERT INTO gen_metadata VALUES (?, ?)", [
            0,
            new Uint8Array(mkGen(500, 100, "merged-id")),
          ]);
        }),
      );
      const oldDate = DateTime.toDateUtc(DateTime.makeUnsafe(oldSec * 1000));
      yield* fs.utimes(oldDb, oldDate, oldDate);
      yield* seedDatabase(newDb, (db) =>
        Effect.gen(function* () {
          yield* createTables(db);
          yield* db.run("INSERT INTO gen_metadata VALUES (?, ?)", [
            0,
            new Uint8Array(mkGen(20, 5, "merged-id", newSec)),
          ]);
        }),
      );
      const hostLayer = Layer.succeed(
        ProviderHost.ProviderHost,
        ProviderHost.ProviderHost.of({
          paths: {
            cwd: stateDir,
            baseDir: stateDir,
            stateDir,
            providerStatusCacheDir: stateDir,
            attachmentsDir: stateDir,
          },
          settings: {
            get: Effect.succeed(DEFAULT_SERVER_SETTINGS),
            withSnapshot: (use) => use(DEFAULT_SERVER_SETTINGS),
            changes: Stream.empty,
            subscribe: Effect.succeed(Stream.empty),
          },
          shouldRunBackgroundWork: () => Effect.succeed(true),
          resolveAttachmentPath: () => null,
          credentials: () => Effect.die("unused"),
          compatibility: { minVersion: () => undefined, isSupported: () => true } as never,
        }),
      );
      const serviceLayer = AntigravityUsage.layer.pipe(
        Layer.provide(hostLayer),
        Layer.provide(NodeCrypto.layer),
      );
      const instance = {
        instanceId: ProviderInstanceId.make("ag-merged-retention"),
        config: undefined,
        environment: { ANTIGRAVITY_DATA_DIR: dataDir },
        configured: true,
      };
      const inputOf = (
        scans: readonly {
          readonly files:
            | readonly {
                readonly records: readonly {
                  readonly timestampMs: number;
                  readonly totals: { readonly uncachedInputTokens: number };
                }[];
              }[]
            | null;
        }[],
      ) =>
        scans
          .flatMap((source) => source.files ?? [])
          .flatMap((file) => file.records)
          .map((record) => ({
            timestampMs: record.timestampMs,
            uncachedInputTokens: record.totals.uncachedInputTokens,
          }));

      yield* TestClock.setTime(1_780_200_000_000);
      yield* Effect.gen(function* () {
        const svc = yield* AntigravityUsage.AntigravityUsage;
        const warm = yield* svc.scan({
          instances: [instance],
          unreadInstanceIds: [],
          windowStartMs: 0,
          retentionCutoffMs: 0,
        });
        assert.deepStrictEqual(inputOf(warm), [
          { timestampMs: newSec * 1000, uncachedInputTokens: 500 },
        ]);

        const staleTightened = yield* svc.scan({
          instances: [instance],
          unreadInstanceIds: [],
          windowStartMs: 0,
          retentionCutoffMs: cutoffMs,
          maxStaleMs: 60_000,
        });
        assert.deepStrictEqual(inputOf(staleTightened), [
          { timestampMs: newSec * 1000, uncachedInputTokens: 20 },
        ]);

        const memoryTightened = yield* svc.scan({
          instances: [instance],
          unreadInstanceIds: [],
          windowStartMs: 0,
          retentionCutoffMs: cutoffMs,
          fromMemory: true,
        });
        assert.deepStrictEqual(inputOf(memoryTightened), [
          { timestampMs: newSec * 1000, uncachedInputTokens: 20 },
        ]);
      }).pipe(Effect.provide(serviceLayer));

      const coldCache = makeAntigravityUsageCache();
      const coldExact = yield* readAntigravityUsage(dataDir, 0, coldCache, cutoffMs);
      assert.deepStrictEqual(
        records(coldExact).map((record) => ({
          timestampMs: record.timestampMs,
          uncachedInputTokens: record.totals.uncachedInputTokens,
        })),
        [{ timestampMs: newSec * 1000, uncachedInputTokens: 20 }],
      );
    }).pipe(Effect.provide(NodeServices.layer)),
  );
  it.effect("reloads base losslessly when .changes is truncated JSON", () =>
    Effect.gen(function* () {
      const fs = yield* FileSystem.FileSystem;
      const path = yield* Path.Path;
      const dataDir = yield* tempDir;
      const stateDir = yield* tempDir;
      const mkGen = (sec: number, id: string) =>
        protoBytes(1, [
          ...protoBytes(4, [...protoNumber(2, 10), ...protoNumber(3, 2), ...protoText(11, id)]),
          ...protoText(19, "Gemini 3 Pro"),
          ...protoBytes(9, protoBytes(4, protoNumber(1, sec))),
        ]);
      yield* seedDatabase(path.join(dataDir, "base.db"), (db) =>
        Effect.gen(function* () {
          yield* createTables(db);
          yield* db.run("INSERT INTO gen_metadata VALUES (?, ?)", [
            0,
            new Uint8Array(mkGen(1780000100, "base-trunc")),
          ]);
        }),
      );
      const basePath = path.join(stateDir, ANTIGRAVITY_CACHE_FILE_NAME);
      const changesPath = path.join(stateDir, ANTIGRAVITY_CACHE_CHANGES_FILE_NAME);
      const hostLayer = Layer.succeed(
        ProviderHost.ProviderHost,
        ProviderHost.ProviderHost.of({
          paths: {
            cwd: stateDir,
            baseDir: stateDir,
            stateDir,
            providerStatusCacheDir: stateDir,
            attachmentsDir: stateDir,
          },
          settings: {
            get: Effect.succeed(DEFAULT_SERVER_SETTINGS),
            withSnapshot: (use) => use(DEFAULT_SERVER_SETTINGS),
            changes: Stream.empty,
            subscribe: Effect.succeed(Stream.empty),
          },
          shouldRunBackgroundWork: () => Effect.succeed(true),
          resolveAttachmentPath: () => null,
          credentials: () => Effect.die("unused"),
          compatibility: { minVersion: () => undefined, isSupported: () => true } as never,
        }),
      );
      const serviceLayer = AntigravityUsage.layer.pipe(
        Layer.provide(hostLayer),
        Layer.provide(NodeCrypto.layer),
      );
      const instance = {
        instanceId: ProviderInstanceId.make("ag-trunc"),
        config: undefined,
        environment: { ANTIGRAVITY_DATA_DIR: dataDir },
        configured: true,
      };

      let baseId = "";
      let baseKey = "";
      yield* Effect.gen(function* () {
        const svc = yield* AntigravityUsage.AntigravityUsage;
        yield* svc.scan({
          instances: [instance],
          unreadInstanceIds: [],
          windowStartMs: 0,
          retentionCutoffMs: 0,
        });
        yield* svc.awaitPersisted;
        const doc = JSON.parse(yield* fs.readFileString(basePath)) as {
          readonly baseId: string;
          readonly databases: Record<string, unknown>;
        };
        baseId = doc.baseId;
        baseKey = Object.keys(doc.databases)[0]!;
      }).pipe(Effect.provide(serviceLayer));

      const fullJournal = JSON.stringify({
        version: 3,
        baseId,
        strings: [],
        databases: {},
        deleted: [baseKey],
      });
      yield* fs.writeFileString(
        changesPath,
        fullJournal.slice(0, Math.floor(fullJournal.length / 2)),
      );

      yield* Effect.gen(function* () {
        const svc = yield* AntigravityUsage.AntigravityUsage;
        const loaded = yield* svc.scan({
          instances: [instance],
          unreadInstanceIds: [],
          windowStartMs: 0,
          retentionCutoffMs: 0,
          fromMemory: true,
        });
        const keys = loaded
          .flatMap((source) => source.files ?? [])
          .flatMap((file) => file.records)
          .map((record) => record.dedupeKey);
        assert.deepStrictEqual(keys, ["antigravity:11:base-trunc"]);
      }).pipe(Effect.provide(serviceLayer));
    }).pipe(Effect.provide(NodeServices.layer)),
  );

  it.effect(
    "writes a compact delta much smaller than the base snapshot without rewriting base",
    () =>
      Effect.gen(function* () {
        const fs = yield* FileSystem.FileSystem;
        const path = yield* Path.Path;
        const dataDir = yield* tempDir;
        const stateDir = yield* tempDir;
        const mkGen = (sec: number, id: string) =>
          protoBytes(1, [
            ...protoBytes(4, [...protoNumber(2, 100), ...protoNumber(3, 25), ...protoText(11, id)]),
            ...protoText(19, "Gemini 3 Pro"),
            ...protoBytes(9, protoBytes(4, protoNumber(1, sec))),
          ]);
        for (let idx = 0; idx < 16; idx += 1) {
          yield* seedDatabase(
            path.join(dataDir, `session-${idx.toString().padStart(2, "0")}.db`),
            (db) =>
              Effect.gen(function* () {
                yield* createTables(db);
                yield* db.run("INSERT INTO gen_metadata VALUES (?, ?)", [
                  0,
                  new Uint8Array(mkGen(1780000100 + idx, `s-${idx}-0`)),
                ]);
                yield* db.run("INSERT INTO gen_metadata VALUES (?, ?)", [
                  1,
                  new Uint8Array(mkGen(1780000200 + idx, `s-${idx}-1`)),
                ]);
              }),
          );
        }
        const basePath = path.join(stateDir, ANTIGRAVITY_CACHE_FILE_NAME);
        const changesPath = path.join(stateDir, ANTIGRAVITY_CACHE_CHANGES_FILE_NAME);
        const hostLayer = Layer.succeed(
          ProviderHost.ProviderHost,
          ProviderHost.ProviderHost.of({
            paths: {
              cwd: stateDir,
              baseDir: stateDir,
              stateDir,
              providerStatusCacheDir: stateDir,
              attachmentsDir: stateDir,
            },
            settings: {
              get: Effect.succeed(DEFAULT_SERVER_SETTINGS),
              withSnapshot: (use) => use(DEFAULT_SERVER_SETTINGS),
              changes: Stream.empty,
              subscribe: Effect.succeed(Stream.empty),
            },
            shouldRunBackgroundWork: () => Effect.succeed(true),
            resolveAttachmentPath: () => null,
            credentials: () => Effect.die("unused"),
            compatibility: { minVersion: () => undefined, isSupported: () => true } as never,
          }),
        );
        const serviceLayer = AntigravityUsage.layer.pipe(
          Layer.provide(hostLayer),
          Layer.provide(NodeCrypto.layer),
        );
        const instance = {
          instanceId: ProviderInstanceId.make("ag-write-ratio"),
          config: undefined,
          environment: { ANTIGRAVITY_DATA_DIR: dataDir },
          configured: true,
        };

        yield* Effect.gen(function* () {
          const svc = yield* AntigravityUsage.AntigravityUsage;
          yield* svc.scan({
            instances: [instance],
            unreadInstanceIds: [],
            windowStartMs: 0,
            retentionCutoffMs: 0,
          });
          yield* svc.awaitPersisted;
          const baseBefore = yield* fs.readFileString(basePath);

          yield* seedDatabase(path.join(dataDir, "session-00.db"), (db) =>
            db.run("INSERT INTO gen_metadata VALUES (?, ?)", [
              2,
              new Uint8Array(mkGen(1780000900, "s-0-new")),
            ]),
          );
          yield* svc.scan({
            instances: [instance],
            unreadInstanceIds: [],
            windowStartMs: 0,
            retentionCutoffMs: 0,
          });
          yield* svc.awaitPersisted;
          const baseAfter = yield* fs.readFileString(basePath);
          const changes = yield* fs.readFileString(changesPath);
          assert.strictEqual(baseAfter, baseBefore);
          assert.isBelow(changes.length * 4, baseBefore.length);
        }).pipe(Effect.provide(serviceLayer));
      }).pipe(Effect.provide(NodeServices.layer)),
  );

  it.effect("flushes immediately when T3CODE_USAGE_CACHE_PERSIST_DEBOUNCE_MS is 0", () =>
    Effect.gen(function* () {
      const fs = yield* FileSystem.FileSystem;
      const path = yield* Path.Path;
      const dataDir = yield* tempDir;
      const stateDir = yield* tempDir;
      const mkGen = (sec: number, id: string) =>
        protoBytes(1, [
          ...protoBytes(4, [...protoNumber(2, 10), ...protoNumber(3, 2), ...protoText(11, id)]),
          ...protoText(19, "Gemini 3 Pro"),
          ...protoBytes(9, protoBytes(4, protoNumber(1, sec))),
        ]);
      yield* seedDatabase(path.join(dataDir, "zero.db"), (db) =>
        Effect.gen(function* () {
          yield* createTables(db);
          yield* db.run("INSERT INTO gen_metadata VALUES (?, ?)", [
            0,
            new Uint8Array(mkGen(1780000100, "zero-1")),
          ]);
        }),
      );
      const basePath = path.join(stateDir, ANTIGRAVITY_CACHE_FILE_NAME);
      const persisted = yield* Deferred.make<void>();
      const watchedFs = FileSystem.make({
        ...fs,
        rename: (from, to) =>
          fs
            .rename(from, to)
            .pipe(
              Effect.tap(() =>
                to === basePath ? Deferred.succeed(persisted, undefined) : Effect.void,
              ),
            ),
      });
      const hostLayer = Layer.succeed(
        ProviderHost.ProviderHost,
        ProviderHost.ProviderHost.of({
          paths: {
            cwd: stateDir,
            baseDir: stateDir,
            stateDir,
            providerStatusCacheDir: stateDir,
            attachmentsDir: stateDir,
          },
          settings: {
            get: Effect.succeed(DEFAULT_SERVER_SETTINGS),
            withSnapshot: (use) => use(DEFAULT_SERVER_SETTINGS),
            changes: Stream.empty,
            subscribe: Effect.succeed(Stream.empty),
          },
          shouldRunBackgroundWork: () => Effect.succeed(true),
          resolveAttachmentPath: () => null,
          credentials: () => Effect.die("unused"),
          compatibility: { minVersion: () => undefined, isSupported: () => true } as never,
        }),
      );
      const serviceLayer = AntigravityUsage.layer.pipe(
        Layer.provide(
          Layer.mergeAll(
            hostLayer,
            Layer.succeed(FileSystem.FileSystem, watchedFs),
            ConfigProvider.layer(
              ConfigProvider.fromEnv({ env: { T3CODE_USAGE_CACHE_PERSIST_DEBOUNCE_MS: "0" } }),
            ),
          ),
        ),
        Layer.provide(NodeCrypto.layer),
      );
      const instance = {
        instanceId: ProviderInstanceId.make("ag-zero-debounce"),
        config: undefined,
        environment: { ANTIGRAVITY_DATA_DIR: dataDir },
        configured: true,
      };

      yield* Effect.gen(function* () {
        const svc = yield* AntigravityUsage.AntigravityUsage;
        yield* svc.scan({
          instances: [instance],
          unreadInstanceIds: [],
          windowStartMs: 0,
          retentionCutoffMs: 0,
        });
        yield* Deferred.await(persisted);
        assert.isTrue(yield* fs.exists(basePath));
      }).pipe(Effect.provide(serviceLayer));
    }).pipe(Effect.provide(NodeServices.layer)),
  );

  it.effect(
    "flushes retained usage immediately before 60s when an unpersisted source DB disappears",
    () =>
      Effect.gen(function* () {
        const fs = yield* FileSystem.FileSystem;
        const path = yield* Path.Path;
        const dataDir = yield* tempDir;
        const stateDir = yield* tempDir;
        const dbA = path.join(dataDir, "ephemeral.db");
        const mkGen = (sec: number, id: string) =>
          protoBytes(1, [
            ...protoBytes(4, [...protoNumber(2, 10), ...protoNumber(3, 2), ...protoText(11, id)]),
            ...protoText(19, "Gemini 3 Pro"),
            ...protoBytes(9, protoBytes(4, protoNumber(1, sec))),
          ]);
        yield* seedDatabase(dbA, (db) =>
          Effect.gen(function* () {
            yield* createTables(db);
            yield* db.run("INSERT INTO gen_metadata VALUES (?, ?)", [
              0,
              new Uint8Array(mkGen(1780000100, "eph-1")),
            ]);
          }),
        );
        const basePath = path.join(stateDir, ANTIGRAVITY_CACHE_FILE_NAME);
        const persisted = yield* Deferred.make<void>();
        const watchedFs = FileSystem.make({
          ...fs,
          rename: (from, to) =>
            fs
              .rename(from, to)
              .pipe(
                Effect.tap(() =>
                  to === basePath ? Deferred.succeed(persisted, undefined) : Effect.void,
                ),
              ),
        });
        const hostLayer = Layer.succeed(
          ProviderHost.ProviderHost,
          ProviderHost.ProviderHost.of({
            paths: {
              cwd: stateDir,
              baseDir: stateDir,
              stateDir,
              providerStatusCacheDir: stateDir,
              attachmentsDir: stateDir,
            },
            settings: {
              get: Effect.succeed(DEFAULT_SERVER_SETTINGS),
              withSnapshot: (use) => use(DEFAULT_SERVER_SETTINGS),
              changes: Stream.empty,
              subscribe: Effect.succeed(Stream.empty),
            },
            shouldRunBackgroundWork: () => Effect.succeed(true),
            resolveAttachmentPath: () => null,
            credentials: () => Effect.die("unused"),
            compatibility: { minVersion: () => undefined, isSupported: () => true } as never,
          }),
        );
        const watchedLayer = AntigravityUsage.layer.pipe(
          Layer.provide(Layer.merge(hostLayer, Layer.succeed(FileSystem.FileSystem, watchedFs))),
          Layer.provide(NodeCrypto.layer),
        );
        const plainLayer = AntigravityUsage.layer.pipe(
          Layer.provide(hostLayer),
          Layer.provide(NodeCrypto.layer),
        );
        const instance = {
          instanceId: ProviderInstanceId.make("ag-urgent"),
          config: undefined,
          environment: { ANTIGRAVITY_DATA_DIR: dataDir },
          configured: true,
        };

        yield* Effect.gen(function* () {
          const svc = yield* AntigravityUsage.AntigravityUsage;
          yield* svc.scan({
            instances: [instance],
            unreadInstanceIds: [],
            windowStartMs: 0,
            retentionCutoffMs: 0,
          });
          assert.isFalse(yield* fs.exists(basePath));
          yield* fs.remove(dbA);
          yield* TestClock.adjust(Duration.seconds(1));
          yield* svc.scan({
            instances: [instance],
            unreadInstanceIds: [],
            windowStartMs: 0,
            retentionCutoffMs: 0,
          });
          yield* Deferred.await(persisted);
          assert.isTrue(yield* fs.exists(basePath));
        }).pipe(Effect.provide(watchedLayer));

        yield* Effect.gen(function* () {
          const svc = yield* AntigravityUsage.AntigravityUsage;
          const loaded = yield* svc.scan({
            instances: [instance],
            unreadInstanceIds: [],
            windowStartMs: 0,
            retentionCutoffMs: 0,
            fromMemory: true,
          });
          const keys = loaded
            .flatMap((source) => source.files ?? [])
            .flatMap((file) => file.records)
            .map((record) => record.dedupeKey);
          assert.deepStrictEqual(keys, ["antigravity:11:eph-1"]);
        }).pipe(Effect.provide(plainLayer));
      }).pipe(Effect.provide(NodeServices.layer)),
  );

  it.effect(
    "preserves retained usage and flushes immediately when a DB vanishes between readdir and stat",
    () =>
      Effect.gen(function* () {
        const fs = yield* FileSystem.FileSystem;
        const path = yield* Path.Path;
        const dataDir = yield* tempDir;
        const stateDir = yield* tempDir;
        const dbA = path.join(dataDir, "ephemeral-stat-race.db");
        const mkGen = (sec: number, id: string) =>
          protoBytes(1, [
            ...protoBytes(4, [...protoNumber(2, 10), ...protoNumber(3, 2), ...protoText(11, id)]),
            ...protoText(19, "Gemini 3 Pro"),
            ...protoBytes(9, protoBytes(4, protoNumber(1, sec))),
          ]);
        yield* seedDatabase(dbA, (db) =>
          Effect.gen(function* () {
            yield* createTables(db);
            yield* db.run("INSERT INTO gen_metadata VALUES (?, ?)", [
              0,
              new Uint8Array(mkGen(1780000100, "eph-stat-race-1")),
            ]);
          }),
        );
        const basePath = path.join(stateDir, ANTIGRAVITY_CACHE_FILE_NAME);
        const persisted = yield* Deferred.make<void>();
        const watchedFs = FileSystem.make({
          ...fs,
          rename: (from, to) =>
            fs
              .rename(from, to)
              .pipe(
                Effect.tap(() =>
                  to === basePath ? Deferred.succeed(persisted, undefined) : Effect.void,
                ),
              ),
        });
        const hostLayer = Layer.succeed(
          ProviderHost.ProviderHost,
          ProviderHost.ProviderHost.of({
            paths: {
              cwd: stateDir,
              baseDir: stateDir,
              stateDir,
              providerStatusCacheDir: stateDir,
              attachmentsDir: stateDir,
            },
            settings: {
              get: Effect.succeed(DEFAULT_SERVER_SETTINGS),
              withSnapshot: (use) => use(DEFAULT_SERVER_SETTINGS),
              changes: Stream.empty,
              subscribe: Effect.succeed(Stream.empty),
            },
            shouldRunBackgroundWork: () => Effect.succeed(true),
            resolveAttachmentPath: () => null,
            credentials: () => Effect.die("unused"),
            compatibility: { minVersion: () => undefined, isSupported: () => true } as never,
          }),
        );
        const watchedLayer = AntigravityUsage.layer.pipe(
          Layer.provide(Layer.merge(hostLayer, Layer.succeed(FileSystem.FileSystem, watchedFs))),
          Layer.provide(NodeCrypto.layer),
        );
        const plainLayer = AntigravityUsage.layer.pipe(
          Layer.provide(hostLayer),
          Layer.provide(NodeCrypto.layer),
        );
        const instance = {
          instanceId: ProviderInstanceId.make("ag-stat-race"),
          config: undefined,
          environment: { ANTIGRAVITY_DATA_DIR: dataDir },
          configured: true,
        };

        yield* Effect.gen(function* () {
          const svc = yield* AntigravityUsage.AntigravityUsage;
          const initial = yield* svc.scan({
            instances: [instance],
            unreadInstanceIds: [],
            windowStartMs: 0,
            retentionCutoffMs: 0,
          });
          assert.isFalse(yield* fs.exists(basePath));

          const realStat = NodeFS.promises.stat.bind(NodeFS.promises);
          let unlinked = false;
          const statSpy = vi
            .spyOn(NodeFS.promises, "stat")
            .mockImplementation((filePath, options) => {
              if (!unlinked && String(filePath) === dbA) {
                unlinked = true;
                NodeFS.unlinkSync(dbA);
              }
              return realStat(filePath, options as never);
            });
          yield* TestClock.adjust(Duration.seconds(1));
          const duringRace = yield* svc
            .scan({
              instances: [instance],
              unreadInstanceIds: [],
              windowStartMs: 0,
              retentionCutoffMs: 0,
            })
            .pipe(Effect.ensuring(Effect.sync(() => statSpy.mockRestore())));

          assert.isTrue(unlinked);
          const raceKeys = duringRace
            .flatMap((source) => source.files ?? [])
            .flatMap((file) => file.records)
            .map((record) => record.dedupeKey);
          assert.deepStrictEqual(raceKeys, ["antigravity:11:eph-stat-race-1"]);
          assert.deepStrictEqual(
            duringRace.map((source) => source.status),
            initial.map((source) => source.status),
          );
          assert.deepStrictEqual(
            duringRace.flatMap((source) => (source.message === undefined ? [] : [source.message])),
            [],
          );
          yield* Deferred.await(persisted);
          assert.isTrue(yield* fs.exists(basePath));
        }).pipe(Effect.provide(watchedLayer));

        yield* Effect.gen(function* () {
          const svc = yield* AntigravityUsage.AntigravityUsage;
          const loaded = yield* svc.scan({
            instances: [instance],
            unreadInstanceIds: [],
            windowStartMs: 0,
            retentionCutoffMs: 0,
            fromMemory: true,
          });
          const keys = loaded
            .flatMap((source) => source.files ?? [])
            .flatMap((file) => file.records)
            .map((record) => record.dedupeKey);
          assert.deepStrictEqual(keys, ["antigravity:11:eph-stat-race-1"]);
        }).pipe(Effect.provide(plainLayer));
      }).pipe(Effect.provide(NodeServices.layer)),
  );

  it.effect(
    "preserves cached entries and unpersisted keys across transient non-ENOENT stat errors",
    () =>
      Effect.gen(function* () {
        const fs = yield* FileSystem.FileSystem;
        const path = yield* Path.Path;
        const dataDir = yield* tempDir;
        const dbPath = path.join(dataDir, "transient-stat.db");
        const canonical = yield* fs
          .realPath(dataDir)
          .pipe(Effect.map((dir) => path.join(dir, "transient-stat.db")));
        const mkGen = (sec: number, id: string) =>
          protoBytes(1, [
            ...protoBytes(4, [...protoNumber(2, 10), ...protoNumber(3, 2), ...protoText(11, id)]),
            ...protoText(19, "Gemini 3 Pro"),
            ...protoBytes(9, protoBytes(4, protoNumber(1, sec))),
          ]);
        yield* seedDatabase(dbPath, (db) =>
          Effect.gen(function* () {
            yield* createTables(db);
            yield* db.run("INSERT INTO gen_metadata VALUES (?, ?)", [
              0,
              new Uint8Array(mkGen(1780000200, "transient-stat-1")),
            ]);
          }),
        );
        const cache = makeAntigravityUsageCache();
        const first = yield* readAntigravityUsage([dataDir], 0, cache);
        assert.deepStrictEqual(first.errors, []);
        assert.isTrue(cache.databases.has(canonical));
        assert.isTrue(cache.unpersistedKeys.has(canonical));

        const realStat = NodeFS.promises.stat.bind(NodeFS.promises);
        let failedOnce = false;
        const statSpy = vi
          .spyOn(NodeFS.promises, "stat")
          .mockImplementation((filePath, options) => {
            if (!failedOnce && String(filePath) === dbPath) {
              failedOnce = true;
              return Promise.reject(
                Object.assign(new Error("permission denied"), { code: "EACCES" }),
              );
            }
            return realStat(filePath, options as never);
          });
        const second = yield* readAntigravityUsage([dataDir], 0, cache).pipe(
          Effect.ensuring(Effect.sync(() => statSpy.mockRestore())),
        );
        assert.isTrue(failedOnce);
        assert.include(second.errors, dbPath);
        assert.isTrue(cache.databases.has(canonical));
        assert.isTrue(cache.unpersistedKeys.has(canonical));
        assert.deepStrictEqual(
          records(second).map((r) => r.dedupeKey),
          ["antigravity:11:transient-stat-1"],
        );

        const third = yield* readAntigravityUsage([dataDir], 0, cache);
        assert.deepStrictEqual(third.errors, []);
        assert.isTrue(cache.databases.has(canonical));
        assert.deepStrictEqual(
          records(third).map((r) => r.dedupeKey),
          ["antigravity:11:transient-stat-1"],
        );
      }).pipe(Effect.provide(NodeServices.layer)),
  );
});
