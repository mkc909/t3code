import * as NodeServices from "@effect/platform-node/NodeServices";
import { assert, it } from "@effect/vitest";
import * as ByteSize from "effect/ByteSize";
import * as Clock from "effect/Clock";
import * as ConfigProvider from "effect/ConfigProvider";
import * as Deferred from "effect/Deferred";
import * as Effect from "effect/Effect";
import * as Fiber from "effect/Fiber";
import * as FileSystem from "effect/FileSystem";
import * as Layer from "effect/Layer";
import * as Logger from "effect/Logger";
import * as Path from "effect/Path";
import * as Option from "effect/Option";
import * as Stream from "effect/Stream";
import * as Tracer from "effect/Tracer";
import * as TestClock from "effect/testing/TestClock";
import * as SqlClient from "effect/sql/SqlClient";

import { DATABASE_COMPACTION_RECOMMENDED_BYTES } from "@t3tools/contracts/settings";

import * as ServerConfig from "../config.ts";
import {
  ACTIVE_STEP_RETENTION_POLICY_FILENAME,
  DEFAULT_ACTIVE_STEP_RETENTION_POLICY,
  type ActiveStepRetentionPolicy,
} from "../orchestration-v2/ActiveStepRetentionPolicy.ts";
import * as ProjectionMaintenance from "../orchestration-v2/ProjectionMaintenance.ts";
import * as ServerSettings from "../serverSettings.ts";
import * as DatabaseMaintenance from "./DatabaseMaintenance.ts";
import * as DatabaseStorage from "./DatabaseStorage.ts";
import * as Sqlite from "./Sqlite.ts";

const freePages = Effect.map(
  Effect.flatMap(
    SqlClient.SqlClient,
    (sql) => sql<{ readonly freelist_count: number }>`PRAGMA freelist_count`,
  ),
  (rows) => rows[0]?.freelist_count ?? 0,
);

const testConfig = ServerConfig.layerTest(process.cwd(), { prefix: "database-storage-" });

const storageLayer = (file: boolean) =>
  DatabaseStorage.layer.pipe(
    Layer.provide(ProjectionMaintenance.layer),
    Layer.provide(ServerSettings.layerTest()),
    Layer.provideMerge(file ? Sqlite.layerConfig : Sqlite.layerMemory),
    Layer.provideMerge(testConfig),
    Layer.provide(NodeServices.layer),
  );

it.effect.each([false, true])("returns freed pages online without losing data (file=%s)", (file) =>
  Effect.gen(function* () {
    const sql = yield* SqlClient.SqlClient;
    const storage = yield* DatabaseStorage.DatabaseStorage;
    assert.deepEqual(yield* sql`PRAGMA auto_vacuum`, [{ auto_vacuum: 2 }]);
    yield* sql`CREATE TABLE retained (value TEXT)`;
    yield* sql`INSERT INTO retained VALUES ('keep')`;
    yield* sql`CREATE TABLE discarded (value BLOB)`;
    yield* sql`INSERT INTO discarded VALUES (zeroblob(6291456))`;
    yield* sql`DROP TABLE discarded`;
    const initial = yield* freePages;
    assert.lengthOf(yield* sql`PRAGMA incremental_vacuum(8)`, 8);
    const before = yield* freePages;
    assert.equal(initial - before, 8);
    assert.isAbove(before, 1024);
    const spans: Array<Tracer.NativeSpan> = [];
    const tracer = Tracer.make({
      span(options) {
        const span = new Tracer.NativeSpan(options);
        spans.push(span);
        return span;
      },
    });
    const reclaim = storage.reclaim.pipe(
      Effect.provideService(Clock.Clock, { ...(yield* Clock.Clock), sleep: () => Effect.yieldNow }),
      Effect.withTracer(tracer),
      Effect.withTracerEnabled(true),
    );
    yield* reclaim;
    assert.equal(before - (yield* freePages), 1024);
    assert.deepEqual(
      spans.map((span) => span.name),
      ["DatabaseStorage.reclaim"],
    );
    assert.equal(spans[0]?.attributes.get("db.reclaimed_pages"), 1024);
    yield* reclaim;
    assert.equal(yield* freePages, 0);
    assert.equal(spans[1]?.attributes.get("db.reclaimed_pages"), before - 1024);
    assert.deepEqual(yield* sql`SELECT value FROM retained`, [{ value: "keep" }]);
  }).pipe(Effect.provide(storageLayer(file))),
);

it.effect("stops shrinking while the WAL is over its limit, then carries on", () =>
  Effect.gen(function* () {
    const fs = yield* FileSystem.FileSystem;
    let walBytes = Sqlite.WAL_SIZE_LIMIT_BYTES + 1;
    const pinned = FileSystem.FileSystem.of({
      ...fs,
      stat: (target) =>
        fs
          .stat(target)
          .pipe(
            Effect.map((info) =>
              target.endsWith("-wal") ? { ...info, size: ByteSize.bytes(walBytes) } : info,
            ),
          ),
    });
    yield* Effect.gen(function* () {
      const sql = yield* SqlClient.SqlClient;
      const storage = yield* DatabaseStorage.DatabaseStorage;
      yield* sql`CREATE TABLE discarded (value BLOB)`;
      yield* sql`INSERT INTO discarded VALUES (zeroblob(1048576))`;
      yield* sql`DROP TABLE discarded`;
      const reclaim = storage.reclaim.pipe(
        Effect.provideService(Clock.Clock, {
          ...(yield* Clock.Clock),
          sleep: () => Effect.yieldNow,
        }),
      );
      const before = yield* freePages;
      yield* reclaim;
      assert.equal(before - (yield* freePages), 4);
      walBytes = Sqlite.WAL_SIZE_LIMIT_BYTES;
      yield* reclaim;
      assert.equal(yield* freePages, 0);
    }).pipe(
      Effect.provide(
        DatabaseStorage.layer.pipe(
          Layer.provide(Layer.succeed(FileSystem.FileSystem, pinned)),
          Layer.provide(ProjectionMaintenance.layer),
          Layer.provide(ServerSettings.layerTest()),
          Layer.provideMerge(Sqlite.layerConfig),
          Layer.provideMerge(testConfig),
        ),
      ),
    );
  }).pipe(Effect.provide(NodeServices.layer)),
);

// NONE is a database from before automatic shrinking, which the repair converts.
const reclaimLayer = (
  restart: Effect.Effect<void> | null,
  autoVacuum: "NONE" | "FULL" | "INCREMENTAL" = "NONE",
) =>
  DatabaseStorage.layer.pipe(
    Layer.provide(ProjectionMaintenance.layer),
    Layer.provide(ServerSettings.layerTest()),
    Layer.provide(Layer.succeed(DatabaseStorage.ServerRestart, restart)),
    Layer.provide(
      Layer.effectDiscard(
        Effect.gen(function* () {
          const sql = yield* SqlClient.SqlClient;
          yield* sql.unsafe(`PRAGMA auto_vacuum = ${autoVacuum}`);
          yield* sql`VACUUM`;
        }),
      ).pipe(Layer.provideMerge(Sqlite.layerConfig)),
    ),
  );

it.effect(
  "a reclaim from Settings saves its request, then restarts the server after replying",
  () =>
    Effect.gen(function* () {
      const fs = yield* FileSystem.FileSystem;
      const path = yield* Path.Path;
      const config = yield* ServerConfig.ServerConfig;
      const failure = DatabaseMaintenance.reclaimFailurePath(path, config.dbPath);
      const restarted = yield* Deferred.make<void>();
      const restart = Deferred.succeed(restarted, undefined).pipe(Effect.asVoid);
      const replied = yield* Deferred.make<void>();

      const server = Effect.gen(function* () {
        const request = Effect.flatMap(
          DatabaseStorage.DatabaseStorage,
          (storage) => storage.requestReclaim,
        );
        const unsupervised = yield* request.pipe(Effect.flip, Effect.provide(reclaimLayer(null)));
        assert.equal(unsupervised._tag, "DatabaseReclaimError");
        for (const autoVacuum of ["FULL", "INCREMENTAL"] as const) {
          const refused = yield* request.pipe(
            Effect.flip,
            Effect.provide(reclaimLayer(restart, autoVacuum)),
          );
          assert.include(refused.reason, "shrinks on its own");
        }
        yield* fs.writeFileString(failure, "an earlier failure");
        return yield* Effect.gen(function* () {
          const storage = yield* DatabaseStorage.DatabaseStorage;
          const shownFailure = storage.status.pipe(
            Stream.filter((status) => status !== null),
            Stream.runHead,
            Effect.map((status) => Option.getOrThrow(status)?.reclaimFailure),
          );
          assert.equal(yield* shownFailure, "an earlier failure");
          yield* storage.requestReclaim;
          assert.isUndefined(yield* shownFailure);
          yield* Deferred.succeed(replied, undefined);
          return yield* Effect.never;
        }).pipe(Effect.provide(reclaimLayer(restart)));
      });
      const run = yield* DatabaseMaintenance.withReclaimOnExit(config, server).pipe(
        Effect.forkChild,
      );
      yield* Effect.raceFirst(Deferred.await(replied), Fiber.join(run));
      assert.isFalse(yield* fs.exists(failure));
      assert.isFalse(yield* Deferred.isDone(restarted), "the reply must go out before the restart");
      yield* TestClock.adjust(500);
      yield* Fiber.join(run);
      assert.isTrue(yield* Deferred.isDone(restarted));
      const maintenance = yield* DatabaseMaintenance.DatabaseMaintenance;
      assert.equal((yield* maintenance.inspect(config.dbPath)).autoVacuum, 2);
    }).pipe(
      Effect.provide(
        Layer.merge(testConfig, DatabaseMaintenance.layer).pipe(
          Layer.provideMerge(NodeServices.layer),
        ),
      ),
    ),
);

it.effect(
  "attempts one passive WAL checkpoint when WAL is over limit and resumes when cleared",
  () =>
    Effect.gen(function* () {
      const fs = yield* FileSystem.FileSystem;
      let walBytes = Sqlite.WAL_SIZE_LIMIT_BYTES + 1;
      let checkpoints = 0;
      const pinned = FileSystem.FileSystem.of({
        ...fs,
        stat: (target) =>
          fs
            .stat(target)
            .pipe(
              Effect.map((info) =>
                target.endsWith("-wal") ? { ...info, size: ByteSize.bytes(walBytes) } : info,
              ),
            ),
      });
      const baseSqlLayer = Layer.provide(Sqlite.layerConfig, testConfig);
      const wrappedSqlLayer = Layer.effect(
        SqlClient.SqlClient,
        Effect.map(
          SqlClient.SqlClient,
          (sql) =>
            new Proxy(sql, {
              get(target, prop, receiver) {
                if (prop === "reserve") {
                  return Effect.map(
                    target.reserve,
                    (conn) =>
                      new Proxy(conn, {
                        get(connTarget, connProp, connReceiver) {
                          if (connProp === "execute") {
                            return (
                              statement: string,
                              params: ReadonlyArray<unknown>,
                              transformRows: undefined,
                            ) => {
                              if (statement === "PRAGMA wal_checkpoint(PASSIVE)") {
                                checkpoints += 1;
                                walBytes = Sqlite.WAL_SIZE_LIMIT_BYTES;
                              }
                              return connTarget.execute(statement, params, transformRows);
                            };
                          }
                          return Reflect.get(connTarget, connProp, connReceiver);
                        },
                      }),
                  );
                }
                return Reflect.get(target, prop, receiver);
              },
            }),
        ),
      ).pipe(Layer.provideMerge(baseSqlLayer));
      yield* Effect.gen(function* () {
        const sql = yield* SqlClient.SqlClient;
        const storage = yield* DatabaseStorage.DatabaseStorage;
        yield* sql`CREATE TABLE discarded (value BLOB)`;
        yield* sql`INSERT INTO discarded VALUES (zeroblob(1048576))`;
        yield* sql`DROP TABLE discarded`;
        const reclaim = storage.reclaim.pipe(
          Effect.provideService(Clock.Clock, {
            ...(yield* Clock.Clock),
            sleep: () => Effect.yieldNow,
          }),
        );
        yield* reclaim;
        assert.equal(checkpoints, 1);
        assert.equal(yield* freePages, 0);
      }).pipe(
        Effect.provide(
          DatabaseStorage.layer.pipe(
            Layer.provide(Layer.succeed(FileSystem.FileSystem, pinned)),
            Layer.provide(ProjectionMaintenance.layer),
            Layer.provide(ServerSettings.layerTest()),
            Layer.provideMerge(wrappedSqlLayer),
            Layer.provideMerge(testConfig),
          ),
        ),
      );
    }).pipe(Effect.provide(NodeServices.layer)),
);

it.effect(
  "legacy auto_vacuum = NONE skips incremental_vacuum and warns once when backlog reaches 1 GiB",
  () =>
    Effect.gen(function* () {
      const warnings: Array<string> = [];
      const logger = Logger.make((options) => {
        if (options.logLevel === "Warn") {
          warnings.push(String(options.message));
        }
      });
      const baseSqlLayer = Layer.provide(
        Layer.effectDiscard(
          Effect.gen(function* () {
            const sql = yield* SqlClient.SqlClient;
            yield* sql.unsafe("PRAGMA auto_vacuum = NONE");
            yield* sql`VACUUM`;
          }),
        ).pipe(Layer.provideMerge(Sqlite.layerConfig)),
        testConfig,
      );
      const fakeFreePages = Math.ceil(DATABASE_COMPACTION_RECOMMENDED_BYTES / 4096);
      const wrappedSqlLayer = Layer.effect(
        SqlClient.SqlClient,
        Effect.map(
          SqlClient.SqlClient,
          (sql) =>
            new Proxy(sql, {
              apply(target, thisArg, argArray) {
                const strings = argArray[0];
                if (Array.isArray(strings) && strings.join("").trim() === "PRAGMA freelist_count") {
                  return Effect.succeed([{ freelist_count: fakeFreePages }]);
                }
                return Reflect.apply(target, thisArg, argArray);
              },
            }),
        ),
      ).pipe(Layer.provideMerge(baseSqlLayer));
      yield* Effect.gen(function* () {
        const sql = yield* SqlClient.SqlClient;
        const storage = yield* DatabaseStorage.DatabaseStorage;
        assert.deepEqual(yield* sql`PRAGMA auto_vacuum`, [{ auto_vacuum: 0 }]);
        yield* storage.reclaim;
        yield* storage.reclaim;
        assert.lengthOf(warnings, 1);
        assert.include(warnings[0]!, "auto_vacuum = NONE");
        assert.include(warnings[0]!, "doctor");
      }).pipe(
        Effect.provide(
          Layer.merge(
            DatabaseStorage.layer.pipe(
              Layer.provide(ProjectionMaintenance.layer),
              Layer.provide(ServerSettings.layerTest()),
              Layer.provideMerge(wrappedSqlLayer),
              Layer.provideMerge(testConfig),
            ),
            Logger.layer([logger], { mergeWithExisting: false }),
          ),
        ),
      );
    }).pipe(Effect.provide(NodeServices.layer)),
);

it.effect.each(["before-loop", "mid-loop"] as const)(
  "resets peak WAL on the follow-up batch after a complete passive checkpoint (%s)",
  (phase) =>
    Effect.gen(function* () {
      const fs = yield* FileSystem.FileSystem;
      let walBytes =
        phase === "before-loop" ? Sqlite.WAL_SIZE_LIMIT_BYTES + 1 : Sqlite.WAL_SIZE_LIMIT_BYTES;
      let checkpoints = 0;
      let checkpointed = false;
      let vacuumBatches = 0;
      let nowNanos = 0n;
      const pinned = FileSystem.FileSystem.of({
        ...fs,
        stat: (target) =>
          fs
            .stat(target)
            .pipe(
              Effect.map((info) =>
                target.endsWith("-wal") ? { ...info, size: ByteSize.bytes(walBytes) } : info,
              ),
            ),
      });
      const baseSqlLayer = Layer.provide(Sqlite.layerConfig, testConfig);
      const wrappedSqlLayer = Layer.effect(
        SqlClient.SqlClient,
        Effect.map(
          SqlClient.SqlClient,
          (sql) =>
            new Proxy(sql, {
              get(target, prop, receiver) {
                if (prop === "reserve") {
                  return Effect.map(
                    target.reserve,
                    (conn) =>
                      new Proxy(conn, {
                        get(connTarget, connProp, connReceiver) {
                          if (connProp === "execute") {
                            return (
                              statement: string,
                              params: ReadonlyArray<unknown>,
                              transformRows: undefined,
                            ) => {
                              if (statement === "PRAGMA wal_checkpoint(PASSIVE)") {
                                checkpoints += 1;
                                checkpointed = true;
                                // Real SQLite keeps peak WAL size until the next commit.
                                return Effect.succeed([{ busy: 0, log: 10, checkpointed: 10 }]);
                              }
                              if (statement.startsWith("PRAGMA incremental_vacuum(")) {
                                vacuumBatches += 1;
                                if (checkpointed) {
                                  walBytes = Sqlite.WAL_SIZE_LIMIT_BYTES;
                                } else if (phase === "mid-loop" && vacuumBatches === 2) {
                                  walBytes = Sqlite.WAL_SIZE_LIMIT_BYTES + 1;
                                }
                              }
                              return connTarget.execute(statement, params, transformRows);
                            };
                          }
                          return Reflect.get(connTarget, connProp, connReceiver);
                        },
                      }),
                  );
                }
                return Reflect.get(target, prop, receiver);
              },
            }),
        ),
      ).pipe(Layer.provideMerge(baseSqlLayer));
      yield* Effect.gen(function* () {
        const sql = yield* SqlClient.SqlClient;
        const storage = yield* DatabaseStorage.DatabaseStorage;
        yield* sql`CREATE TABLE discarded (value BLOB)`;
        yield* sql`INSERT INTO discarded VALUES (zeroblob(1048576))`;
        yield* sql`DROP TABLE discarded`;
        const baseClock = yield* Clock.Clock;
        const fakeClock = {
          ...baseClock,
          sleep: () => Effect.yieldNow,
          monotonicTimeNanos: Effect.sync(() => {
            nowNanos += 1_500_000_000n;
            return nowNanos;
          }),
        };
        yield* storage.reclaim.pipe(Effect.provideService(Clock.Clock, fakeClock));
        assert.equal(checkpoints, 1);
        assert.equal(yield* freePages, 0);
      }).pipe(
        Effect.provide(
          DatabaseStorage.layer.pipe(
            Layer.provide(Layer.succeed(FileSystem.FileSystem, pinned)),
            Layer.provide(ProjectionMaintenance.layer),
            Layer.provide(ServerSettings.layerTest()),
            Layer.provideMerge(wrappedSqlLayer),
            Layer.provideMerge(testConfig),
          ),
        ),
      );
    }).pipe(Effect.provide(NodeServices.layer)),
);

it.effect.each(["busy", "still-over-limit"] as const)(
  "stops early when WAL stays pinned after passive checkpoint (%s)",
  (mode) =>
    Effect.gen(function* () {
      const fs = yield* FileSystem.FileSystem;
      let walBytes = Sqlite.WAL_SIZE_LIMIT_BYTES;
      let checkpoints = 0;
      let vacuumBatches = 0;
      let nowNanos = 0n;
      const pinned = FileSystem.FileSystem.of({
        ...fs,
        stat: (target) =>
          fs
            .stat(target)
            .pipe(
              Effect.map((info) =>
                target.endsWith("-wal") ? { ...info, size: ByteSize.bytes(walBytes) } : info,
              ),
            ),
      });
      const baseSqlLayer = Layer.provide(Sqlite.layerConfig, testConfig);
      const wrappedSqlLayer = Layer.effect(
        SqlClient.SqlClient,
        Effect.map(
          SqlClient.SqlClient,
          (sql) =>
            new Proxy(sql, {
              get(target, prop, receiver) {
                if (prop === "reserve") {
                  return Effect.map(
                    target.reserve,
                    (conn) =>
                      new Proxy(conn, {
                        get(connTarget, connProp, connReceiver) {
                          if (connProp === "execute") {
                            return (
                              statement: string,
                              params: ReadonlyArray<unknown>,
                              transformRows: undefined,
                            ) => {
                              if (statement === "PRAGMA wal_checkpoint(PASSIVE)") {
                                checkpoints += 1;
                                return Effect.succeed([
                                  mode === "busy"
                                    ? { busy: 1, log: 10, checkpointed: 5 }
                                    : { busy: 0, log: 10, checkpointed: 10 },
                                ]);
                              }
                              if (statement.startsWith("PRAGMA incremental_vacuum(")) {
                                vacuumBatches += 1;
                                if (vacuumBatches === 2) {
                                  walBytes = Sqlite.WAL_SIZE_LIMIT_BYTES + 1;
                                }
                              }
                              return connTarget.execute(statement, params, transformRows);
                            };
                          }
                          return Reflect.get(connTarget, connProp, connReceiver);
                        },
                      }),
                  );
                }
                return Reflect.get(target, prop, receiver);
              },
            }),
        ),
      ).pipe(Layer.provideMerge(baseSqlLayer));
      yield* Effect.gen(function* () {
        const sql = yield* SqlClient.SqlClient;
        const storage = yield* DatabaseStorage.DatabaseStorage;
        yield* sql`CREATE TABLE discarded (value BLOB)`;
        yield* sql`INSERT INTO discarded VALUES (zeroblob(1048576))`;
        yield* sql`DROP TABLE discarded`;
        const baseClock = yield* Clock.Clock;
        const fakeClock = {
          ...baseClock,
          sleep: () => Effect.yieldNow,
          monotonicTimeNanos: Effect.sync(() => {
            nowNanos += 1_500_000_000n;
            return nowNanos;
          }),
        };
        yield* storage.reclaim.pipe(Effect.provideService(Clock.Clock, fakeClock));
        assert.equal(checkpoints, 1);
        assert.equal(vacuumBatches, mode === "busy" ? 2 : 3);
        assert.isAbove(yield* freePages, 0);
      }).pipe(
        Effect.provide(
          DatabaseStorage.layer.pipe(
            Layer.provide(Layer.succeed(FileSystem.FileSystem, pinned)),
            Layer.provide(ProjectionMaintenance.layer),
            Layer.provide(ServerSettings.layerTest()),
            Layer.provideMerge(wrappedSqlLayer),
            Layer.provideMerge(testConfig),
          ),
        ),
      );
    }).pipe(Effect.provide(NodeServices.layer)),
);

it.effect(
  "legacy auto_vacuum = NONE names dbPath instead of doctor when dbPath is outside userdata",
  () =>
    Effect.gen(function* () {
      const warnings: Array<string> = [];
      const logger = Logger.make((options) => {
        if (options.logLevel === "Warn") {
          warnings.push(String(options.message));
        }
      });
      const customConfigLayer = Layer.effect(
        ServerConfig.ServerConfig,
        Effect.gen(function* () {
          const base = yield* ServerConfig.ServerConfig;
          const fs = yield* FileSystem.FileSystem;
          const path = yield* Path.Path;
          const customDir = path.join(base.baseDir, "custom");
          yield* fs.makeDirectory(customDir, { recursive: true });
          return ServerConfig.make({
            ...base,
            dbPath: path.join(customDir, "statev2.sqlite"),
          });
        }),
      ).pipe(Layer.provide(testConfig));
      const baseSqlLayer = Layer.provide(
        Layer.effectDiscard(
          Effect.gen(function* () {
            const sql = yield* SqlClient.SqlClient;
            yield* sql.unsafe("PRAGMA auto_vacuum = NONE");
            yield* sql`VACUUM`;
          }),
        ).pipe(Layer.provideMerge(Sqlite.layerConfig)),
        customConfigLayer,
      );
      const fakeFreePages = Math.ceil(DATABASE_COMPACTION_RECOMMENDED_BYTES / 4096);
      const wrappedSqlLayer = Layer.effect(
        SqlClient.SqlClient,
        Effect.map(
          SqlClient.SqlClient,
          (sql) =>
            new Proxy(sql, {
              apply(target, thisArg, argArray) {
                const strings = argArray[0];
                if (Array.isArray(strings) && strings.join("").trim() === "PRAGMA freelist_count") {
                  return Effect.succeed([{ freelist_count: fakeFreePages }]);
                }
                return Reflect.apply(target, thisArg, argArray);
              },
            }),
        ),
      ).pipe(Layer.provideMerge(baseSqlLayer));
      yield* Effect.gen(function* () {
        const config = yield* ServerConfig.ServerConfig;
        const storage = yield* DatabaseStorage.DatabaseStorage;
        yield* storage.reclaim;
        yield* storage.reclaim;
        assert.lengthOf(warnings, 1);
        assert.include(warnings[0]!, "auto_vacuum = NONE");
        assert.include(warnings[0]!, config.dbPath);
        assert.include(warnings[0]!, "PRAGMA auto_vacuum = INCREMENTAL");
        assert.notInclude(warnings[0]!, "doctor");
      }).pipe(
        Effect.provide(
          Layer.merge(
            DatabaseStorage.layer.pipe(
              Layer.provide(ProjectionMaintenance.layer),
              Layer.provide(ServerSettings.layerTest()),
              Layer.provideMerge(wrappedSqlLayer),
              Layer.provideMerge(customConfigLayer),
            ),
            Logger.layer([logger], { mergeWithExisting: false }),
          ),
        ),
      );
    }).pipe(Effect.provide(NodeServices.layer)),
);

const makeFakePageSqlLayer = () => {
  const fakePageCount = Math.ceil(DATABASE_COMPACTION_RECOMMENDED_BYTES / 4096) + 1;
  const baseSqlLayer = Layer.provide(Sqlite.layerMemory, testConfig);
  return Layer.effect(
    SqlClient.SqlClient,
    Effect.map(
      SqlClient.SqlClient,
      (sql) =>
        new Proxy(sql, {
          apply(target, thisArg, argArray) {
            const strings = argArray[0];
            const text = Array.isArray(strings) ? strings.join("").trim() : "";
            if (text === "PRAGMA page_count") {
              return Effect.succeed([{ page_count: fakePageCount }]);
            }
            if (text === "PRAGMA freelist_count") {
              return Effect.succeed([{ freelist_count: 0 }]);
            }
            return Reflect.apply(target, thisArg, argArray);
          },
        }),
    ),
  ).pipe(Layer.provideMerge(baseSqlLayer));
};

it.effect.each([false, true] as const)(
  "forwards includeActiveThreads=%s from T3CODE_PRUNE_ACTIVE_THREAD_STEPS during compaction",
  (enabled) =>
    Effect.gen(function* () {
      const captured = yield* Deferred.make<{
        readonly includeActiveThreads: boolean | undefined;
        readonly activeThreadPolicy: ActiveStepRetentionPolicy | undefined;
      }>();
      let policyStatCalls = 0;
      const fs = yield* FileSystem.FileSystem;
      const spyFs = FileSystem.FileSystem.of({
        ...fs,
        stat: (target) => {
          if (target.endsWith(ACTIVE_STEP_RETENTION_POLICY_FILENAME)) {
            policyStatCalls += 1;
          }
          return fs.stat(target);
        },
      });
      const maintenanceLayer = Layer.succeed(
        ProjectionMaintenance.ProjectionMaintenanceV2,
        ProjectionMaintenance.ProjectionMaintenanceV2.of({
          pruneEventStore: () =>
            Effect.succeed({
              deletedEventCount: 0,
              deletedReceiptCount: 0,
              purgedRowCount: 0,
              reclaimableBytes: 0,
            }),
          purgeDeletedThread: () => Effect.succeed(0),
          pruneSteps: (options) =>
            Deferred.succeed(captured, {
              includeActiveThreads: options?.includeActiveThreads,
              activeThreadPolicy: options?.activeThreadPolicy,
            }).pipe(Effect.as({ deletedStepCount: 0, expiredOutputCount: 0, deletedNodeCount: 0 })),
        }),
      );
      const env = enabled ? { T3CODE_PRUNE_ACTIVE_THREAD_STEPS: "true" } : {};
      yield* Effect.gen(function* () {
        yield* DatabaseStorage.DatabaseStorage;
        yield* TestClock.adjust("2 minutes");
        const received = yield* Deferred.await(captured);
        assert.equal(received.includeActiveThreads, enabled);
        assert.deepEqual(received.activeThreadPolicy, DEFAULT_ACTIVE_STEP_RETENTION_POLICY);
        assert.isAbove(policyStatCalls, 0);
      }).pipe(
        Effect.provide(
          DatabaseStorage.layer.pipe(
            Layer.provide(Layer.succeed(FileSystem.FileSystem, spyFs)),
            Layer.provide(maintenanceLayer),
            Layer.provide(ServerSettings.layerTest({ deleteOldToolCalls: true })),
            Layer.provideMerge(makeFakePageSqlLayer()),
            Layer.provideMerge(testConfig),
            Layer.provide(ConfigProvider.layer(ConfigProvider.fromEnv({ env }))),
          ),
        ),
      );
    }).pipe(Effect.provide(NodeServices.layer)),
);

it.effect("reloads versioned retention policy live and keeps deleteOldToolCalls opt-in", () =>
  Effect.gen(function* () {
    const fs = yield* FileSystem.FileSystem;
    const path = yield* Path.Path;
    const dir = yield* fs.makeTempDirectoryScoped({ prefix: "db-storage-policy-" });
    const policyPath = path.join(dir, "policy.json");
    yield* fs.writeFileString(
      policyPath,
      JSON.stringify({
        schemaVersion: 1,
        retainedRuns: 30,
        stepRetentionDays: 3,
        compactedStepDays: 9,
        protectedThreadIds: ["thread:file-1"],
      }),
    );

    let pass = 0;
    const seen: Array<{
      readonly includeActiveThreads: boolean | undefined;
      readonly activeThreadPolicy: ActiveStepRetentionPolicy | undefined;
    }> = [];
    const pass1Done = yield* Deferred.make<void>();
    const pass2Done = yield* Deferred.make<void>();
    const maintenanceLayer = Layer.succeed(
      ProjectionMaintenance.ProjectionMaintenanceV2,
      ProjectionMaintenance.ProjectionMaintenanceV2.of({
        pruneEventStore: () =>
          Effect.succeed({
            deletedEventCount: 0,
            deletedReceiptCount: 0,
            purgedRowCount: 0,
            reclaimableBytes: 0,
          }),
        purgeDeletedThread: () => Effect.succeed(0),
        pruneSteps: (options) =>
          Effect.gen(function* () {
            pass += 1;
            seen.push({
              includeActiveThreads: options?.includeActiveThreads,
              activeThreadPolicy: options?.activeThreadPolicy,
            });
            if (pass === 1) yield* Deferred.succeed(pass1Done, undefined);
            if (pass === 2) yield* Deferred.succeed(pass2Done, undefined);
            return { deletedStepCount: 0, expiredOutputCount: 0, deletedNodeCount: 0 };
          }),
      }),
    );

    yield* Effect.gen(function* () {
      yield* DatabaseStorage.DatabaseStorage;
      yield* TestClock.adjust("2 minutes");
      yield* Deferred.await(pass1Done);
      assert.equal(seen[0]?.includeActiveThreads, true);
      assert.deepEqual(seen[0]?.activeThreadPolicy, {
        schemaVersion: 1,
        retainedRuns: 30,
        stepRetentionDays: 3,
        compactedStepDays: 9,
        protectArchivedThreads: true,
        protectPinnedThreads: true,
        protectedThreadIds: ["thread:file-1", "thread:env-1"],
        protectedProjectIds: [],
      });

      yield* fs.writeFileString(
        policyPath,
        JSON.stringify({
          schemaVersion: 1,
          retainedRuns: 12,
          stepRetentionDays: 4,
          compactedStepDays: 11,
          protectedThreadIds: ["thread:file-2"],
          protectedProjectIds: ["project:custody"],
        }),
      );
      yield* TestClock.adjust("6 hours");
      yield* Deferred.await(pass2Done);
      assert.equal(seen[1]?.includeActiveThreads, true);
      assert.deepEqual(seen[1]?.activeThreadPolicy, {
        schemaVersion: 1,
        retainedRuns: 12,
        stepRetentionDays: 4,
        compactedStepDays: 11,
        protectArchivedThreads: true,
        protectPinnedThreads: true,
        protectedThreadIds: ["thread:file-2", "thread:env-1"],
        protectedProjectIds: ["project:custody"],
      });
    }).pipe(
      Effect.provide(
        DatabaseStorage.layer.pipe(
          Layer.provide(maintenanceLayer),
          Layer.provide(ServerSettings.layerTest({ deleteOldToolCalls: true })),
          Layer.provideMerge(makeFakePageSqlLayer()),
          Layer.provideMerge(testConfig),
          Layer.provide(
            ConfigProvider.layer(
              ConfigProvider.fromEnv({
                env: {
                  T3CODE_PRUNE_ACTIVE_THREAD_STEPS: "true",
                  T3CODE_ACTIVE_STEP_RETENTION_POLICY_PATH: policyPath,
                  T3CODE_ACTIVE_STEP_PROTECTED_THREAD_IDS: "thread:env-1",
                },
              }),
            ),
          ),
        ),
      ),
    );

    let pruneCallsWhenOff = 0;
    let statCallsWhenOff = 0;
    const offFs = FileSystem.FileSystem.of({
      ...fs,
      stat: (target) => {
        if (target.endsWith(ACTIVE_STEP_RETENTION_POLICY_FILENAME)) {
          statCallsWhenOff += 1;
        }
        return fs.stat(target);
      },
    });
    const offPassDone = yield* Deferred.make<void>();
    const offMaintenance = Layer.succeed(
      ProjectionMaintenance.ProjectionMaintenanceV2,
      ProjectionMaintenance.ProjectionMaintenanceV2.of({
        pruneEventStore: () =>
          Deferred.succeed(offPassDone, undefined).pipe(
            Effect.as({
              deletedEventCount: 0,
              deletedReceiptCount: 0,
              purgedRowCount: 0,
              reclaimableBytes: 0,
            }),
          ),
        purgeDeletedThread: () => Effect.succeed(0),
        pruneSteps: () =>
          Effect.sync(() => {
            pruneCallsWhenOff += 1;
            return { deletedStepCount: 0, expiredOutputCount: 0, deletedNodeCount: 0 };
          }),
      }),
    );
    yield* Effect.gen(function* () {
      yield* DatabaseStorage.DatabaseStorage;
      yield* TestClock.adjust("2 minutes");
      yield* Deferred.await(offPassDone);
      assert.equal(pruneCallsWhenOff, 0);
      assert.equal(statCallsWhenOff, 0);
    }).pipe(
      Effect.provide(
        DatabaseStorage.layer.pipe(
          Layer.provide(Layer.succeed(FileSystem.FileSystem, offFs)),
          Layer.provide(offMaintenance),
          Layer.provide(ServerSettings.layerTest({ deleteOldToolCalls: false })),
          Layer.provideMerge(makeFakePageSqlLayer()),
          Layer.provideMerge(testConfig),
          Layer.provide(
            ConfigProvider.layer(
              ConfigProvider.fromEnv({ env: { T3CODE_PRUNE_ACTIVE_THREAD_STEPS: "true" } }),
            ),
          ),
        ),
      ),
    );
  }).pipe(Effect.provide(NodeServices.layer)),
);

it.effect.each([
  "missing-file",
  "bad-version",
  "unknown-key",
  "bad-env-compacted",
  "bad-opt-in",
  "corrupt-default-with-active-off",
] as const)("fails closed without crashing on invalid active retention config (%s)", (kind) =>
  Effect.gen(function* () {
    const fs = yield* FileSystem.FileSystem;
    const path = yield* Path.Path;
    const dir = yield* fs.makeTempDirectoryScoped({ prefix: "db-storage-fail-closed-" });
    const policyPath = path.join(dir, "policy.json");
    const warnings: Array<string> = [];
    const logger = Logger.make((options) => {
      if (options.logLevel === "Warn") {
        warnings.push(String(options.message));
      }
    });
    let env: Record<string, string> = { T3CODE_PRUNE_ACTIVE_THREAD_STEPS: "true" };
    if (kind === "missing-file") {
      env = {
        ...env,
        T3CODE_ACTIVE_STEP_RETENTION_POLICY_PATH: path.join(dir, "absent.json"),
      };
    } else if (kind === "bad-version") {
      yield* fs.writeFileString(policyPath, JSON.stringify({ schemaVersion: 2 }));
      env = { ...env, T3CODE_ACTIVE_STEP_RETENTION_POLICY_PATH: policyPath };
    } else if (kind === "unknown-key") {
      yield* fs.writeFileString(
        policyPath,
        JSON.stringify({ schemaVersion: 1, protectArchived: true }),
      );
      env = { ...env, T3CODE_ACTIVE_STEP_RETENTION_POLICY_PATH: policyPath };
    } else if (kind === "bad-env-compacted") {
      env = { ...env, T3CODE_ACTIVE_COMPACTED_STEP_DAYS: "2" };
    } else if (kind === "corrupt-default-with-active-off") {
      yield* fs.writeFileString(policyPath, "{not valid json");
      env = { T3CODE_ACTIVE_STEP_RETENTION_POLICY_PATH: policyPath };
    } else {
      env = { T3CODE_PRUNE_ACTIVE_THREAD_STEPS: "maybe" };
    }

    const passDone = yield* Deferred.make<void>();
    let pruneStepsCalls = 0;
    const spyFs = FileSystem.FileSystem.of({
      ...fs,
      writeFileString: (target, data, options) =>
        fs
          .writeFileString(target, data, options)
          .pipe(
            Effect.tap(() =>
              target.endsWith("compacted-at-v2")
                ? Deferred.succeed(passDone, undefined)
                : Effect.void,
            ),
          ),
    });
    const maintenanceLayer = Layer.succeed(
      ProjectionMaintenance.ProjectionMaintenanceV2,
      ProjectionMaintenance.ProjectionMaintenanceV2.of({
        pruneEventStore: () =>
          Effect.succeed({
            deletedEventCount: 0,
            deletedReceiptCount: 0,
            purgedRowCount: 0,
            reclaimableBytes: 0,
          }),
        purgeDeletedThread: () => Effect.succeed(0),
        pruneSteps: () =>
          Effect.sync(() => {
            pruneStepsCalls += 1;
            return { deletedStepCount: 0, expiredOutputCount: 0, deletedNodeCount: 0 };
          }),
      }),
    );

    yield* Effect.gen(function* () {
      yield* DatabaseStorage.DatabaseStorage;
      yield* TestClock.adjust("2 minutes");
      yield* Deferred.await(passDone);
      assert.equal(pruneStepsCalls, 0);
      assert.isAbove(warnings.length, 0);
    }).pipe(
      Effect.provide(
        DatabaseStorage.layer.pipe(
          Layer.provide(Layer.succeed(FileSystem.FileSystem, spyFs)),
          Layer.provide(maintenanceLayer),
          Layer.provide(ServerSettings.layerTest({ deleteOldToolCalls: true })),
          Layer.provideMerge(makeFakePageSqlLayer()),
          Layer.provideMerge(testConfig),
          Layer.provide(ConfigProvider.layer(ConfigProvider.fromEnv({ env }))),
          Layer.provide(Logger.layer([logger], { mergeWithExisting: false })),
        ),
      ),
    );
  }).pipe(Effect.provide(NodeServices.layer)),
);
