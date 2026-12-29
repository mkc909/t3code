import * as NodeCrypto from "@effect/platform-node/NodeCrypto";
import * as NodeServices from "@effect/platform-node/NodeServices";
import { assert, it } from "@effect/vitest";
import {
  ContextTransferId,
  EventId,
  MessageId,
  NodeId,
  PlanId,
  ProjectId,
  ProviderThreadId,
  RunAttemptId,
  RunId,
  ThreadId,
  TurnItemId,
} from "@t3tools/contracts/baseSchemas";
import type {
  OrchestrationV2AppThread,
  OrchestrationV2DomainEvent,
  OrchestrationV2TurnItem,
} from "@t3tools/contracts/orchestrationV2";
import { ProviderDriverKind, ProviderInstanceId } from "@t3tools/contracts/providerInstance";
import { historicalMessage, limitCommandOutput } from "@t3tools/provider-core/server/handoffBudget";
import * as NodeSqliteClient from "@t3tools/shared/nodeSqliteClient";
import * as DateTime from "effect/DateTime";
import * as Deferred from "effect/Deferred";
import * as Effect from "effect/Effect";
import * as Fiber from "effect/Fiber";
import * as FileSystem from "effect/FileSystem";
import * as Layer from "effect/Layer";
import * as Path from "effect/Path";
import * as Stream from "effect/Stream";
import * as TestClock from "effect/testing/TestClock";
import * as SqlClient from "effect/sql/SqlClient";
import * as Statement from "effect/sql/Statement";
import type * as Tracer from "effect/Tracer";

import * as SqlitePersistence from "../persistence/Sqlite.ts";
import * as EventSink from "./EventSink.ts";
import * as EventStore from "./EventStore.ts";
import * as ProjectionMaintenance from "./ProjectionMaintenance.ts";
import * as ProjectionStore from "./ProjectionStore.ts";
import { DEFAULT_ACTIVE_STEP_RETENTION_POLICY } from "./ActiveStepRetentionPolicy.ts";
import * as StepRetention from "./StepRetention.ts";
import * as OrchestrationEventStore from "../persistence/OrchestrationEventStore.ts";
import {
  makeDynamicToolItem,
  makeMessage,
  makeNode,
  makeProviderThread,
  makeRun,
  makeThread as makeFixtureThread,
  messageUpdatedEvent,
  nodeUpdatedEvent,
  providerThreadUpdatedEvent,
  runEvent,
  TEST_MODEL_SELECTION,
  TEST_PROVIDER_DRIVER,
  TEST_PROVIDER_INSTANCE_ID,
  threadCreatedEvent,
  turnItemUpdatedEvent,
} from "../../testkit/PersistenceFixtures.ts";
import { makePersistenceLayers } from "../../testkit/PersistenceLayers.ts";
import * as ProjectionReplay from "../../testkit/ProjectionReplay.ts";

const database = SqlitePersistence.layerMemory;
const eventStoreProvided = EventStore.layer.pipe(Layer.provideMerge(database));
const projectionStoreProvided = ProjectionStore.layer.pipe(
  Layer.provide(NodeCrypto.layerDigest),
  Layer.provideMerge(database),
);
const stores = Layer.mergeAll(database, eventStoreProvided, projectionStoreProvided);
const layerTest = Layer.mergeAll(
  stores,
  OrchestrationEventStore.layer.pipe(Layer.provide(database)),
  EventSink.layer.pipe(Layer.provide(stores)),
  ProjectionMaintenance.layer.pipe(Layer.provide(stores)),
);

const providerInstanceId = ProviderInstanceId.make("codex");
const providerDriver = ProviderDriverKind.make("codex");
const modelSelection = { instanceId: providerInstanceId, model: "gpt-5.4" };

function makeThread(threadId: ThreadId, now: DateTime.Utc): OrchestrationV2AppThread {
  return {
    id: threadId,
    projectId: ProjectId.make(`project:${threadId}`),
    title: "Turn item compaction",
    providerInstanceId,
    modelSelection,
    runtimeMode: "full-access",
    interactionMode: "default",
    branch: null,
    worktreePath: null,
    activeProviderThreadId: null,
    lineage: { rootThreadId: threadId, parentThreadId: null, relationshipToParent: null },
    forkedFrom: null,
    createdBy: "user",
    creationSource: "web",
    createdAt: now,
    updatedAt: now,
    archivedAt: null,
    settledOverride: null,
    settledAt: null,
    lastVisitedAt: null,
    deletedAt: null,
  };
}

function threadCreated(thread: OrchestrationV2AppThread, now: DateTime.Utc) {
  return {
    id: EventId.make("event:turn-item-compaction:thread"),
    type: "thread.created",
    threadId: thread.id,
    providerInstanceId,
    occurredAt: now,
    payload: thread,
  } satisfies OrchestrationV2DomainEvent;
}

const itemSpecs = [
  { key: "command", type: "command_execution", ordinal: 10 },
  { key: "reasoning", type: "reasoning", ordinal: 20 },
  { key: "todo", type: "todo_list", ordinal: 30 },
  { key: "commanded", type: "command_execution", ordinal: 40 },
] as const;

function itemEvent(
  threadId: ThreadId,
  now: DateTime.Utc,
  spec: (typeof itemSpecs)[number],
  revision: number,
  eventId = `event:turn-item-compaction:${spec.key}:${revision}`,
): OrchestrationV2DomainEvent {
  const id = TurnItemId.make(`turn-item:compaction:${spec.key}`);
  const growing = `${spec.key}:${revision}:` + "x".repeat((revision + 1) * 192);
  const completed = revision === 69;
  const base = {
    id,
    threadId,
    runId: null,
    nodeId: null,
    providerThreadId: null,
    providerTurnId: null,
    nativeItemRef: null,
    parentItemId: null,
    ordinal: spec.ordinal,
    status: completed ? ("completed" as const) : ("running" as const),
    title: spec.key,
    startedAt: now,
    completedAt: completed ? now : null,
    updatedAt: now,
  };
  let payload: OrchestrationV2TurnItem;
  switch (spec.type) {
    case "command_execution":
      payload = {
        ...base,
        type: "command_execution",
        input: `run ${spec.key}`,
        output: growing,
      };
      break;
    case "reasoning":
      payload = { ...base, type: "reasoning", text: growing, streaming: !completed };
      break;
    case "todo_list":
      payload = {
        ...base,
        type: "todo_list",
        planId: PlanId.make("plan:turn-item-compaction"),
        steps: [{ id: "step", text: growing, status: completed ? "completed" : "running" }],
        explanation: growing,
      };
      break;
  }
  return {
    id: EventId.make(eventId),
    type: "turn-item.updated",
    threadId,
    occurredAt: now,
    payload,
  };
}

function subagentEvents(
  threadId: ThreadId,
  now: DateTime.Utc,
  revision: number,
  eventSuffix = String(revision),
): ReadonlyArray<OrchestrationV2DomainEvent> {
  const id = NodeId.make("subagent:turn-item-compaction");
  const prompt = revision === 0 ? "Review prompt A. ".repeat(40) : "Review prompt B. ".repeat(40);
  const progress = `Review progress ${revision}`;
  return [
    {
      id: EventId.make(`event:turn-item-compaction:subagent:${eventSuffix}`),
      type: "subagent.updated",
      threadId,
      occurredAt: now,
      payload: {
        id,
        threadId,
        runId: null,
        parentNodeId: NodeId.make("node:turn-item-compaction-parent"),
        origin: "provider_native",
        createdBy: "agent",
        driver: providerDriver,
        providerInstanceId,
        providerThreadId: null,
        childThreadId: null,
        nativeTaskRef: {
          driver: providerDriver,
          nativeId: "compaction-review",
          strength: "strong",
        },
        prompt,
        progress,
        title: "Review",
        model: null,
        status: "running",
        result: null,
        startedAt: now,
        completedAt: null,
        updatedAt: now,
      },
    },
    {
      id: EventId.make(`event:turn-item-compaction:subagent-item:${eventSuffix}`),
      type: "turn-item.updated",
      threadId,
      occurredAt: now,
      payload: {
        id: TurnItemId.make("turn-item:compaction:subagent"),
        threadId,
        runId: null,
        nodeId: null,
        providerThreadId: null,
        providerTurnId: null,
        nativeItemRef: null,
        parentItemId: null,
        ordinal: 50,
        status: "running",
        title: "Review",
        startedAt: now,
        completedAt: null,
        updatedAt: now,
        type: "subagent",
        subagentId: id,
        origin: "provider_native",
        driver: providerDriver,
        providerInstanceId,
        childThreadId: null,
        prompt,
        progress,
        result: null,
      },
    },
  ] satisfies ReadonlyArray<OrchestrationV2DomainEvent>;
}

const insertRunningRunUpdate = (threadId: ThreadId) =>
  Effect.flatMap(
    SqlClient.SqlClient,
    (sql) => sql<{ readonly sequence: number }>`
      INSERT INTO orchestration_events (
        event_id, aggregate_kind, stream_id, stream_version, event_type,
        occurred_at, actor_kind, payload_json, metadata_json, application_event_version
      ) VALUES (
        'event:prune:run-running', 'thread', ${threadId},
        (SELECT MAX(stream_version) + 1 FROM orchestration_events WHERE stream_id = ${threadId}),
        'run.updated', '2026-11-01T00:00:00.000Z', 'server', '{"status":"running"}', '{}', 2
      ) RETURNING sequence
    `,
  );

const remainingEventIds = (threadId: ThreadId) =>
  Effect.flatMap(
    SqlClient.SqlClient,
    (sql) => sql<{ readonly event_id: string }>`
      SELECT event_id FROM orchestration_events WHERE stream_id = ${threadId} ORDER BY sequence
    `,
  ).pipe(Effect.map((rows) => rows.map((row) => row.event_id)));

it.effect.each([false, true])(
  "prunes events the projections cover once the retained day has passed (offline=%s)",
  (offline) =>
    Effect.gen(function* () {
      const sink = yield* EventSink.EventSinkV2;
      const eventStore = yield* EventStore.EventStoreV2;
      const events = yield* OrchestrationEventStore.OrchestrationEventStore;
      const projections = yield* ProjectionStore.ProjectionStoreV2;
      const maintenance = yield* ProjectionMaintenance.ProjectionMaintenanceV2;
      const prune = () => maintenance.pruneEventStore(Effect.void, { offline });
      const now = yield* DateTime.now;
      const threadId = ThreadId.make("thread:prune");
      yield* sink.write({ events: [threadCreated(makeThread(threadId, now), now)] });
      for (const revision of [0, 1, 2]) {
        yield* sink.write({ events: [itemEvent(threadId, now, itemSpecs[0], revision)] });
      }
      yield* sink.write({ events: subagentEvents(threadId, now, 0) });
      yield* insertRunningRunUpdate(threadId);
      yield* sink.write({ events: [itemEvent(threadId, now, itemSpecs[1], 0)] });

      // The first pass only marks the head; nothing is a day old yet.
      assert.equal((yield* prune()).deletedEventCount, 0);
      const markedThrough = yield* eventStore.latestSequence();

      // Repeating prompt A borrows it from the anchors written before the mark.
      yield* sink.write({ events: subagentEvents(threadId, now, 0, "repeat") });
      yield* sink.write({ events: [itemEvent(threadId, now, itemSpecs[0], 3)] });
      const highWater = yield* eventStore.latestSequence();
      const projection = yield* projections.getThreadProjection(threadId);

      yield* TestClock.adjust("23 hours");
      assert.equal((yield* prune()).deletedEventCount, 0);
      yield* TestClock.adjust("1 hour");
      assert.equal((yield* prune()).deletedEventCount, 4);

      assert.deepEqual(yield* remainingEventIds(threadId), [
        "event:turn-item-compaction:thread",
        "event:turn-item-compaction:subagent:0",
        "event:turn-item-compaction:subagent-item:0",
        "event:prune:run-running",
        "event:turn-item-compaction:subagent:repeat",
        "event:turn-item-compaction:subagent-item:repeat",
        "event:turn-item-compaction:command:3",
      ]);
      assert.equal(yield* events.prunedThroughSequence, markedThrough);
      assert.equal(yield* eventStore.latestSequence(), highWater);
      assert.equal(yield* eventStore.latestSequence({ threadId }), highWater);
      assert.deepEqual(yield* projections.getThreadProjection(threadId), projection);
      const repeated = yield* eventStore
        .read({ threadId, eventType: "subagent.updated", afterSequence: markedThrough })
        .pipe(Stream.runCollect);
      assert.deepEqual(
        Array.from(repeated, (stored) =>
          stored.event.type === "subagent.updated" ? stored.event.payload.prompt : null,
        ),
        ["Review prompt A. ".repeat(40)],
      );
    }).pipe(Effect.provide(layerTest)),
);

it.effect.each([
  { offline: false, otherStreams: 0 },
  { offline: true, otherStreams: 0 },
  // Online cleanup reads stream heads a page at a time, newest stream key first.
  { offline: false, otherStreams: 600 },
])(
  "keeps the anchor a retained stream head borrows from (offline=$offline, other streams=$otherStreams)",
  ({ offline, otherStreams }) =>
    Effect.gen(function* () {
      const sink = yield* EventSink.EventSinkV2;
      const eventStore = yield* EventStore.EventStoreV2;
      const maintenance = yield* ProjectionMaintenance.ProjectionMaintenanceV2;
      const sql = yield* SqlClient.SqlClient;
      const prune = () => maintenance.pruneEventStore(Effect.void, { offline });
      const now = yield* DateTime.now;
      const threadId = ThreadId.make("thread:prune-head");
      // Half sort above the thread kind and half above this stream, so the walk crosses both.
      yield* sql`
        WITH RECURSIVE n(i) AS (SELECT 1 UNION ALL SELECT i + 1 FROM n WHERE i < ${otherStreams})
        INSERT INTO orchestration_events (
          event_id, aggregate_kind, stream_id, stream_version, event_type,
          occurred_at, actor_kind, payload_json, metadata_json, application_event_version
        )
        SELECT
          'event:other-stream:' || i, CASE WHEN i % 2 = 0 THEN 'zz-other' ELSE 'thread' END,
          'thread:zz-other-' || i, 1, 'message.updated', ${DateTime.formatIso(now)}, 'server',
          '{}', '{}', 2
        FROM n
        WHERE ${otherStreams} > 0
      `;
      yield* sink.write({ events: [threadCreated(makeThread(threadId, now), now)] });
      yield* sink.write({ events: subagentEvents(threadId, now, 0) });
      // The stream's newest row borrows prompt A, so it is kept below the boundary.
      yield* sink.write({ events: subagentEvents(threadId, now, 0, "repeat") });
      yield* prune();
      yield* TestClock.adjust("1 day");
      assert.isAbove((yield* prune()).deletedEventCount, 0);

      assert.include(
        yield* remainingEventIds(threadId),
        "event:turn-item-compaction:subagent-item:0",
      );
      const stored = yield* eventStore.read({ threadId }).pipe(Stream.runCollect);
      const head = Array.from(stored).at(-1)?.event;
      assert.deepEqual(
        head?.type === "turn-item.updated" && head.payload.type === "subagent"
          ? head.payload.prompt
          : null,
        "Review prompt A. ".repeat(40),
      );
    }).pipe(Effect.provide(layerTest)),
);

function messageUpdated(threadId: ThreadId, now: DateTime.Utc, text: string) {
  return {
    id: EventId.make(`event:purge:${threadId}:message`),
    type: "message.updated",
    threadId,
    occurredAt: now,
    payload: {
      createdBy: "user",
      creationSource: "web",
      id: MessageId.make(`message:${threadId}`),
      threadId,
      runId: null,
      nodeId: null,
      role: "user",
      text,
      attachments: [],
      streaming: false,
      createdAt: now,
      updatedAt: now,
    },
  } satisfies OrchestrationV2DomainEvent;
}

const writeThread = (thread: OrchestrationV2AppThread, now: DateTime.Utc) =>
  Effect.flatMap(EventSink.EventSinkV2, (sink) =>
    Effect.gen(function* () {
      yield* sink.write({
        events: [{ ...threadCreated(thread, now), id: EventId.make(`event:purge:${thread.id}`) }],
      });
      yield* sink.write({ events: [messageUpdated(thread.id, now, `secret in ${thread.id}`)] });
      yield* sink.write({
        events: [itemEvent(thread.id, now, itemSpecs[0], 0, `event:purge:${thread.id}:item`)],
      });
    }),
  );

const deleteThread = (thread: OrchestrationV2AppThread, now: DateTime.Utc) =>
  Effect.flatMap(EventSink.EventSinkV2, (sink) =>
    sink.write({
      events: [
        {
          id: EventId.make(`event:purge:${thread.id}:deleted`),
          type: "thread.deleted",
          threadId: thread.id,
          providerInstanceId,
          occurredAt: now,
          payload: { ...thread, deletedAt: now, updatedAt: now },
        },
      ],
    }),
  );

const contentRowCount = (threadId: ThreadId) =>
  Effect.flatMap(SqlClient.SqlClient, (sql) =>
    Effect.forEach(ProjectionMaintenance.DELETED_THREAD_CONTENT_TABLES, (table) =>
      sql<{ readonly count: number }>`
          SELECT COUNT(*) AS count FROM ${sql(table)} WHERE thread_id = ${threadId}
        `.pipe(Effect.map((rows) => rows[0]?.count ?? 0)),
    ),
  ).pipe(Effect.map((counts) => counts.reduce((sum, count) => sum + count, 0)));

const searchMatches = (text: string) =>
  Effect.flatMap(
    SqlClient.SqlClient,
    (sql) => sql<{ readonly count: number }>`
      SELECT COUNT(*) AS count FROM orchestration_v2_message_search
      WHERE orchestration_v2_message_search MATCH ${`"${text}"`}
    `,
  ).pipe(Effect.map((rows) => rows[0]?.count ?? 0));

const ingest = (events: ReadonlyArray<OrchestrationV2DomainEvent>) =>
  Effect.flatMap(EventSink.EventSinkV2, (sink) => sink.write({ events }));

const pruneSteps = Effect.flatMap(ProjectionMaintenance.ProjectionMaintenanceV2, (maintenance) =>
  maintenance.pruneSteps(),
);
const pruneActiveSteps = Effect.flatMap(
  ProjectionMaintenance.ProjectionMaintenanceV2,
  (maintenance) => maintenance.pruneSteps({ includeActiveThreads: true }),
);

const itemIds = (threadId: ThreadId) =>
  Effect.flatMap(ProjectionStore.ProjectionStoreV2, (projections) =>
    projections.getThreadProjection(threadId),
  ).pipe(Effect.map((projection) => projection.turnItems.map((item) => String(item.id))));

it.effect("steps of idle threads go and everything a person reads stays", () =>
  Effect.gen(function* () {
    const now = yield* DateTime.now;
    const start = (id: string, overrides: Partial<OrchestrationV2AppThread> = {}) => {
      const threadId = ThreadId.make(`thread:${id}`);
      const step = (name: string, ordinal: number, more: object = {}) =>
        turnItemUpdatedEvent(
          `event:${id}:${name}`,
          makeDynamicToolItem(threadId, TurnItemId.make(`${id}/${name}`), now, {
            ordinal,
            ...more,
          }),
        );
      return ingest([
        threadCreatedEvent(`event:${id}`, makeFixtureThread(threadId, now, overrides)),
        step("read", 1),
        step("unnamed", 2, { toolName: null }),
        step("failed", 3, { status: "failed" }),
        step("page", 4, { output: { htmlRender: { attachmentId: "page" } } }),
        step("recording", 5, { toolName: "mcp__t3-code__preview_recording_stop" }),
        turnItemUpdatedEvent(`event:${id}:answer`, {
          ...makeDynamicToolItem(threadId, TurnItemId.make(`${id}/answer`), now, { ordinal: 6 }),
          type: "assistant_message",
          messageId: MessageId.make(`message:${id}`),
          text: "Done",
          attachments: [],
          streaming: false,
        } as OrchestrationV2TurnItem),
      ]);
    };
    const lineage = (sideChat: boolean): OrchestrationV2AppThread["lineage"] => ({
      parentThreadId: ThreadId.make("thread:main"),
      rootThreadId: ThreadId.make("thread:main"),
      relationshipToParent: sideChat ? "fork" : "subagent",
      ...(sideChat ? { sideChat: true } : {}),
    });
    yield* start("main");
    yield* start("child", { lineage: lineage(false) });
    yield* start("side", { lineage: lineage(true) });
    yield* start("working", { lineage: lineage(false) });
    yield* start("forked");
    const forkOf = (source: string, id: string, deletedAt: DateTime.Utc | null) =>
      threadCreatedEvent(
        `event:${id}`,
        makeFixtureThread(ThreadId.make(`thread:${id}`), now, {
          deletedAt,
          forkedFrom: {
            type: "run",
            threadId: ThreadId.make(`thread:${source}`),
            runId: RunId.make(`run:${source}`),
          },
        }),
      );
    yield* ingest([forkOf("forked", "fork", now), forkOf("fork", "fork-of-fork", null)]);
    yield* start("native", { lineage: lineage(false) });
    yield* ingest([
      nodeUpdatedEvent(
        "event:native:root",
        makeNode(ThreadId.make("thread:native"), NodeId.make("node:native"), now, {
          kind: "root_turn",
          status: "running",
        }),
      ),
    ]);
    const working = ThreadId.make("thread:working");
    yield* ingest([
      runEvent(
        "event:working:run",
        "run.created",
        makeRun(working, RunId.make("run:working"), now, { status: "running" }),
      ),
    ]);
    const all = ["read", "unnamed", "failed", "page", "recording", "answer"];
    const kept = all.slice(2);
    const remaining = Effect.forEach(
      ["child", "main", "side", "working", "forked", "native"],
      (id) =>
        Effect.map(itemIds(ThreadId.make(`thread:${id}`)), (ids) =>
          ids.map((itemId) => itemId.slice(id.length + 1)),
        ),
    );

    yield* TestClock.adjust("47 hours");
    yield* pruneSteps;
    assert.deepEqual(yield* remaining, [all, all, all, all, all, all]);
    yield* TestClock.adjust("1 hour");
    assert.equal((yield* pruneSteps).deletedStepCount, 2);
    assert.deepEqual(yield* remaining, [kept, all, all, all, all, all]);
    yield* TestClock.adjust("28 days");
    yield* pruneSteps;
    // A file restore reads a side chat's steps, a running thread is not idle, and a live fork of a
    // deleted fork still shows the first thread's steps.
    assert.deepEqual(yield* remaining, [kept, kept, all, all, all, all]);
  }).pipe(Effect.provide(layerTest)),
);

it.effect("output from before a compaction shrinks two days later, once", () =>
  Effect.gen(function* () {
    const now = yield* DateTime.now;
    const threadId = ThreadId.make("thread:compacted");
    const base = (name: string, ordinal: number) => {
      const {
        toolName: _toolName,
        input: _input,
        output: _output,
        type: _type,
        ...item
      } = makeDynamicToolItem(threadId, TurnItemId.make(name), now, { ordinal });
      return item;
    };
    const log = `${"line\n".repeat(4_000)}exited with exit code 2`;
    const items: ReadonlyArray<OrchestrationV2TurnItem> = [
      { ...base("command", 1), type: "command_execution", input: "make", output: log },
      makeDynamicToolItem(threadId, TurnItemId.make("tool"), now, {
        ordinal: 2,
        input: { path: "a.ts", content: "x".repeat(20_000) },
        output: { threadId: "thread:linked", text: log },
      }),
      makeDynamicToolItem(threadId, TurnItemId.make("recording"), now, {
        ordinal: 3,
        toolName: "mcp__t3-code__preview_recording_stop",
        output: { id: "recording", note: log },
      }),
      makeDynamicToolItem(threadId, TurnItemId.make("other-conversation"), now, {
        ordinal: 4,
        providerThreadId: ProviderThreadId.make("provider-thread:other"),
        output: log,
      }),
      {
        ...base("finished-after", 5),
        type: "command_execution",
        input: "make",
        output: log,
        updatedAt: DateTime.add(now, { minutes: 1 }),
      },
      { ...base("compaction", 6), type: "compaction", driver: TEST_PROVIDER_DRIVER },
      { ...base("later", 7), type: "command_execution", input: "make", output: log },
    ];
    yield* ingest([
      threadCreatedEvent("event:compacted", makeFixtureThread(threadId, now)),
      ...items.map((item) => turnItemUpdatedEvent(`event:${item.id}`, item)),
    ]);
    const projections = yield* ProjectionStore.ProjectionStoreV2;
    const read = Effect.map(
      projections.getThreadProjection(threadId),
      (projection) => projection.turnItems,
    );
    const before = yield* read;
    const side = ThreadId.make("thread:compacted-side");
    yield* ingest([
      threadCreatedEvent(
        "event:compacted-side",
        makeFixtureThread(side, now, {
          lineage: {
            parentThreadId: threadId,
            rootThreadId: threadId,
            relationshipToParent: "fork",
            sideChat: true,
          },
        }),
      ),
      ...items.map((item) =>
        turnItemUpdatedEvent(`event:side:${item.id}`, {
          ...item,
          id: TurnItemId.make(`side:${item.id}`),
          threadId: side,
        }),
      ),
    ]);
    const sideRead = Effect.map(
      projections.getThreadProjection(side),
      (projection) => projection.turnItems,
    );
    const sideBefore = yield* sideRead;
    const handoff = (item: OrchestrationV2TurnItem) => historicalMessage(limitCommandOutput(item));

    yield* TestClock.adjust("47 hours");
    assert.equal((yield* pruneSteps).expiredOutputCount, 0);
    yield* TestClock.adjust("1 hour");
    assert.equal((yield* pruneSteps).expiredOutputCount, 2);
    const [command, tool, ...rest] = yield* read;
    assert.deepEqual(rest, before.slice(2));
    assert.deepEqual(yield* sideRead, sideBefore);
    // Another provider gets the same text, and the red mark outlives the output it was read from.
    assert.deepEqual(handoff(command!), handoff(before[0]!));
    assert.deepInclude(command, { outputIndicatesFailure: true });
    assert.deepInclude(tool, { output: { threadId: "thread:linked" }, outputExpired: true });
    assert.isBelow(JSON.stringify(tool).length, 6_000);
    assert.equal((yield* pruneSteps).expiredOutputCount, 0);
  }).pipe(Effect.provide(layerTest)),
);

it.effect("clients see the same thread after finished step nodes are dropped", () =>
  Effect.gen(function* () {
    const now = yield* DateTime.now;
    const threadId = ThreadId.make("thread:nodes");
    const runId = RunId.make("run:nodes");
    const root = (attempt: number) => NodeId.make(`node:root:${attempt}`);
    const attempts = [1, 2].map((attemptOrdinal): OrchestrationV2DomainEvent => ({
      id: EventId.make(`event:attempt:${attemptOrdinal}`),
      type: "run-attempt.created",
      threadId,
      runId,
      occurredAt: now,
      payload: {
        id: RunAttemptId.make(`attempt:${attemptOrdinal}`),
        runId,
        attemptOrdinal,
        providerInstanceId: TEST_PROVIDER_INSTANCE_ID,
        providerThreadId: ProviderThreadId.make("provider-thread:nodes"),
        providerTurnId: null,
        rootNodeId: root(attemptOrdinal),
        reason: attemptOrdinal === 1 ? "initial" : "steering_restart",
        status: attemptOrdinal === 1 ? "superseded" : "completed",
        startedAt: now,
        completedAt: now,
      },
    }));
    const step = (name: string, attempt: number, ordinal: number) => {
      const nodeId = NodeId.make(`node:${name}`);
      return [
        nodeUpdatedEvent(
          `event:node:${name}`,
          makeNode(threadId, nodeId, now, {
            runId,
            parentNodeId: root(attempt),
            rootNodeId: root(attempt),
            kind: "tool_call",
            status: "completed",
          }),
        ),
        turnItemUpdatedEvent(
          `event:item:${name}`,
          makeDynamicToolItem(threadId, TurnItemId.make(name), now, { runId, nodeId, ordinal }),
        ),
      ];
    };
    yield* ingest([
      threadCreatedEvent("event:nodes", makeFixtureThread(threadId, now)),
      runEvent("event:run", "run.created", makeRun(threadId, runId, now)),
      ...attempts,
      ...[1, 2].map((attempt) =>
        nodeUpdatedEvent(
          `event:root:${attempt}`,
          makeNode(threadId, root(attempt), now, { runId, kind: "root_turn", status: "completed" }),
        ),
      ),
      ...step("superseded", 1, 1),
      ...step("current", 2, 2),
    ]);
    const projections = yield* ProjectionStore.ProjectionStoreV2;
    const read = Effect.map(projections.getThreadProjection(threadId), (projection) => ({
      ...projection,
      nodes: projection.nodes.toSorted((left, right) => left.id.localeCompare(right.id)),
    }));
    const before = yield* read;
    // Only the last attempt can be told from the run alone, so the superseded step keeps its node.
    assert.equal((yield* pruneSteps).deletedNodeCount, 1);
    assert.deepEqual(yield* read, before);
    assert.equal((yield* pruneSteps).deletedNodeCount, 0);
  }).pipe(Effect.provide(layerTest)),
);

it.effect("a subagent that ended without an answer keeps its status", () =>
  Effect.gen(function* () {
    const now = yield* DateTime.now;
    const threadId = ThreadId.make("thread:cancelled-child");
    const root = NodeId.make("node:child-root");
    const nodeId = NodeId.make("node:child-step");
    const node = (id: NodeId, kind: "root_turn" | "tool_call") =>
      nodeUpdatedEvent(
        `event:${id}`,
        makeNode(threadId, id, now, { rootNodeId: root, kind, status: "cancelled" }),
      );
    yield* ingest([
      threadCreatedEvent("event:child", makeFixtureThread(threadId, now)),
      node(root, "root_turn"),
      node(nodeId, "tool_call"),
      // Claude's child tools name neither a run nor a provider turn.
      turnItemUpdatedEvent(
        "event:child-item",
        makeDynamicToolItem(threadId, TurnItemId.make("child-step"), now, {
          nodeId,
          status: "cancelled",
        }),
      ),
    ]);
    const projections = yield* ProjectionStore.ProjectionStoreV2;
    const rootStatus = Effect.map(
      projections.getThreadSnapshotWindow(threadId, { rowLimit: 75 }),
      ({ projection }) => projection.nodes.find((entry) => entry.id === root)?.status,
    );
    assert.equal(yield* rootStatus, "cancelled");
    assert.equal((yield* pruneSteps).deletedNodeCount, 1);
    assert.equal(yield* rootStatus, "cancelled");
  }).pipe(Effect.provide(layerTest)),
);

it.effect("a deleted thread keeps only its tombstone", () =>
  Effect.gen(function* () {
    const maintenance = yield* ProjectionMaintenance.ProjectionMaintenanceV2;
    const projections = yield* ProjectionStore.ProjectionStoreV2;
    const now = yield* DateTime.now;
    const deleted = makeThread(ThreadId.make("thread:purge-deleted"), now);
    const live = makeThread(ThreadId.make("thread:purge-live"), now);
    yield* writeThread(deleted, now);
    yield* writeThread(live, now);
    const liveProjection = yield* projections.getThreadProjection(live.id);
    assert.equal(yield* searchMatches("secret in thread:purge-deleted"), 1);

    yield* deleteThread(deleted, now);
    assert.isAbove(yield* maintenance.purgeDeletedThread(deleted.id), 0);

    assert.equal(yield* contentRowCount(deleted.id), 0);
    assert.equal(yield* searchMatches("secret in thread:purge-deleted"), 0);
    assert.deepEqual(yield* remainingEventIds(deleted.id), [
      "event:purge:thread:purge-deleted",
      "event:purge:thread:purge-deleted:deleted",
    ]);
    const tombstone = yield* Effect.flatMap(
      SqlClient.SqlClient,
      (sql) => sql<{ readonly deleted_at: string | null; readonly title: string }>`
        SELECT deleted_at, title FROM orchestration_v2_projection_threads
        WHERE thread_id = ${deleted.id}
      `,
    );
    assert.isNotNull(tombstone[0]?.deleted_at ?? null);
    assert.equal(tombstone[0]?.title, ProjectionMaintenance.DELETED_THREAD_TITLE);
    const leaked = yield* Effect.flatMap(
      SqlClient.SqlClient,
      (sql) => sql<{ readonly count: number }>`
        SELECT
          (SELECT COUNT(*) FROM orchestration_events
            WHERE stream_id = ${deleted.id} AND payload_json LIKE ${`%${deleted.title}%`})
          + (SELECT COUNT(*) FROM orchestration_v2_projection_threads
            WHERE thread_id = ${deleted.id} AND payload_json LIKE ${`%${deleted.title}%`})
          AS count
      `,
    );
    assert.equal(leaked[0]?.count, 0);
    assert.deepEqual(yield* projections.getThreadProjection(live.id), liveProjection);
    assert.equal(yield* maintenance.purgeDeletedThread(deleted.id), 0);
  }).pipe(Effect.provide(layerTest)),
);

it.effect("a deleted run-fork source stays until its last live fork is deleted", () =>
  Effect.gen(function* () {
    const maintenance = yield* ProjectionMaintenance.ProjectionMaintenanceV2;
    const now = yield* DateTime.now;
    const source = makeThread(ThreadId.make("thread:purge-source"), now);
    const fork: OrchestrationV2AppThread = {
      ...makeThread(ThreadId.make("thread:purge-fork"), now),
      forkedFrom: { type: "run", threadId: source.id, runId: RunId.make("run:purge-source") },
    };
    yield* writeThread(source, now);
    yield* writeThread(fork, now);

    yield* deleteThread(source, now);
    assert.equal(yield* maintenance.purgeDeletedThread(source.id), 0);
    assert.isAbove(yield* contentRowCount(source.id), 0);

    yield* deleteThread(fork, now);
    yield* maintenance.purgeDeletedThread(fork.id);
    assert.equal(yield* contentRowCount(source.id), 0);
    assert.equal(yield* contentRowCount(fork.id), 0);
  }).pipe(Effect.provide(layerTest)),
);

it.effect("a purge finds pending merge-backs without scanning every context transfer", () =>
  Effect.gen(function* () {
    const maintenance = yield* ProjectionMaintenance.ProjectionMaintenanceV2;
    const sql = yield* SqlClient.SqlClient;
    const now = yield* DateTime.now;
    const deleted = makeThread(ThreadId.make("thread:purge-merge-back-plan"), now);
    yield* writeThread(deleted, now);
    yield* deleteThread(deleted, now);

    const queries: Array<readonly [string, ReadonlyArray<unknown>]> = [];
    const capture: Statement.Transformer = (statement) => {
      const [query, params] = statement.compile();
      if (query.includes("WITH RECURSIVE shown")) queries.push([query, params]);
      return Effect.succeed(statement);
    };
    yield* maintenance
      .purgeDeletedThread(deleted.id)
      .pipe(Effect.provideService(Statement.CurrentTransformer, capture));

    const [purgeable] = queries;
    assert.isDefined(purgeable);
    const plan = (yield* sql.unsafe<{ readonly detail: string }>(
      `EXPLAIN QUERY PLAN ${purgeable![0]}`,
      purgeable![1],
    )).map((row) => row.detail);
    // Walking a full index still visits every transfer ever made; only a partial index stays small.
    for (const step of plan.filter((detail) => detail.startsWith("SCAN transfer"))) {
      const index = /USING (?:COVERING )?INDEX (\S+)/.exec(step)?.[1];
      const [info] = yield* sql<{ readonly partial: number }>`
        SELECT partial FROM pragma_index_list('orchestration_v2_projection_context_transfers')
        WHERE name = ${index ?? ""}
      `;
      assert.equal(info?.partial, 1, step);
    }
  }).pipe(Effect.provide(layerTest)),
);

it.effect.each([false, true])(
  "the maintenance pass purges threads deleted before purging existed (offline=%s)",
  (offline) =>
    Effect.gen(function* () {
      const maintenance = yield* ProjectionMaintenance.ProjectionMaintenanceV2;
      const prune = () => maintenance.pruneEventStore(Effect.void, { offline });
      const now = yield* DateTime.now;
      const deleted = makeThread(ThreadId.make("thread:purge-backfill"), now);
      // Renamed to the placeholder before deletion; its first title is still on record.
      const renamed = makeThread(ThreadId.make("thread:purge-renamed"), now);
      yield* Effect.flatMap(EventSink.EventSinkV2, (sink) =>
        sink.write({
          events: [{ ...threadCreated(renamed, now), id: EventId.make("event:purge:renamed") }],
        }),
      );
      yield* deleteThread({ ...renamed, title: ProjectionMaintenance.DELETED_THREAD_TITLE }, now);
      yield* writeThread(deleted, now);
      yield* deleteThread(deleted, now);
      // A late transcript import leaves a content event as the stream head.
      const sink = yield* EventSink.EventSinkV2;
      yield* sink.write({
        events: [itemEvent(deleted.id, now, itemSpecs[1], 0, "event:purge:late-item")],
      });
      const sql = yield* SqlClient.SqlClient;
      yield* sql`
        INSERT INTO orchestration_v2_effect_outbox (
          effect_id, command_id, thread_id, effect_type, payload_json, status,
          available_at, created_at, updated_at
        ) VALUES (
          'effect:purge-backfill', 'command:purge-backfill', ${deleted.id}, 'terminal.cleanup',
          '{"type":"terminal.cleanup"}', 'pending', '2026-11-01T00:00:00.000Z',
          '2026-11-01T00:00:00.000Z', '2026-11-01T00:00:00.000Z'
        )
      `;

      // An earlier effect still reads the thread, so the pass waits for it.
      yield* prune();
      assert.isAbove(yield* contentRowCount(deleted.id), 0);
      yield* sql`UPDATE orchestration_v2_effect_outbox SET status = 'succeeded'`;

      assert.isAbove((yield* prune()).purgedRowCount, 0);
      assert.equal(yield* contentRowCount(deleted.id), 0);
      assert.deepEqual(yield* sql`SELECT effect_id FROM orchestration_v2_effect_outbox`, []);
      const stream = yield* EventStore.EventStoreV2.pipe(
        Effect.flatMap((store) => store.read({ threadId: deleted.id }).pipe(Stream.runCollect)),
      );
      assert.deepEqual(
        Array.from(stream, (stored) => stored.event.type),
        ["thread.created", "thread.deleted", "thread.deleted"],
      );
      const leaked = yield* sql<{ readonly count: number }>`
        SELECT COUNT(*) AS count FROM orchestration_events
        WHERE stream_id = ${deleted.id}
          AND (payload_json LIKE '%reasoning:0%' OR payload_json LIKE ${`%${deleted.title}%`})
      `;
      assert.equal(leaked[0]?.count, 0);
      const renamedLeaks = yield* sql<{ readonly count: number }>`
        SELECT COUNT(*) AS count FROM orchestration_events
        WHERE stream_id = ${renamed.id} AND payload_json LIKE ${`%${renamed.title}%`}
      `;
      assert.equal(renamedLeaks[0]?.count, 0);
      assert.equal((yield* prune()).purgedRowCount, 0);
    }).pipe(Effect.provide(layerTest)),
);

it.effect("an interrupted purge leaves a stream that still decodes", () =>
  Effect.gen(function* () {
    const maintenance = yield* ProjectionMaintenance.ProjectionMaintenanceV2;
    const eventStore = yield* EventStore.EventStoreV2;
    const sink = yield* EventSink.EventSinkV2;
    const now = yield* DateTime.now;
    const thread = makeThread(ThreadId.make("thread:purge-interrupted"), now);
    yield* sink.write({ events: [{ ...threadCreated(thread, now), id: EventId.make("event:i") }] });
    yield* sink.write({ events: subagentEvents(thread.id, now, 0, "anchor") });
    yield* deleteThread(thread, now);
    // A late update borrows the anchor's prompt and becomes the stream head.
    yield* sink.write({ events: subagentEvents(thread.id, now, 0, "borrower") });

    const failAfterEvents: Statement.Transformer = (statement) =>
      statement.compile()[0].includes("DELETE FROM orchestration_v2_effect_outbox")
        ? Effect.die("interrupted")
        : Effect.succeed(statement);
    const exit = yield* maintenance
      .purgeDeletedThread(thread.id)
      .pipe(Effect.provideService(Statement.CurrentTransformer, failAfterEvents), Effect.exit);
    assert.isTrue(exit._tag === "Failure");

    const stream = yield* eventStore.read({ threadId: thread.id }).pipe(Stream.runCollect);
    assert.equal(Array.from(stream).at(-1)?.event.type, "thread.deleted");
  }).pipe(Effect.provide(layerTest)),
);

const { layerAll: compactionReplayLayer } = makePersistenceLayers();

it.layer(compactionReplayLayer)("ProjectionMaintenanceV2 and ProjectionReplay", (it) => {
  it.effect("prunes covered history, imported v1 events, and legacy receipts", () =>
    Effect.gen(function* () {
      const eventSink = yield* EventSink.EventSinkV2;
      const maintenance = yield* ProjectionMaintenance.ProjectionMaintenanceV2;
      const sql = yield* SqlClient.SqlClient;
      const projections = yield* ProjectionStore.ProjectionStoreV2;
      const now = yield* DateTime.now;
      const nowIso = DateTime.formatIso(now);
      const threadId = ThreadId.make("thread:maintenance-compact");
      const thread = makeFixtureThread(threadId, now);
      const messageId = MessageId.make("message:maintenance-compact");
      const nodeId = NodeId.make("node:maintenance-compact");

      const threadStateEvent = (
        suffix: string,
        type: "thread.visited" | "thread.metadata-updated" | "thread.tags-updated",
      ): OrchestrationV2DomainEvent => ({
        id: EventId.make(`event:maintenance-compact:${suffix}`),
        type,
        threadId,
        providerInstanceId: TEST_PROVIDER_INSTANCE_ID,
        occurredAt: now,
        payload: { ...thread, lastVisitedAt: now },
      });
      const userMessageEvent = (suffix: string, text: string) =>
        messageUpdatedEvent(
          `event:maintenance-compact:${suffix}`,
          makeMessage(threadId, messageId, now, { role: "user", text }),
        );
      const nodeStateEvent = (suffix: string, status: "running" | "completed") =>
        nodeUpdatedEvent(
          `event:maintenance-compact:${suffix}`,
          makeNode(threadId, nodeId, now, { status }),
        );
      const itemStateEvent = (suffix: string, text: string) =>
        turnItemUpdatedEvent(`event:maintenance-compact:${suffix}`, {
          id: TurnItemId.make("turn-item:maintenance-compact"),
          threadId,
          runId: null,
          nodeId: null,
          providerThreadId: null,
          providerTurnId: null,
          nativeItemRef: null,
          parentItemId: null,
          ordinal: 1,
          status: "completed",
          title: null,
          startedAt: now,
          completedAt: now,
          updatedAt: now,
          type: "assistant_message",
          messageId,
          text,
          streaming: false,
        });

      yield* eventSink.write({
        events: [
          threadCreatedEvent("event:maintenance-compact:create", thread),
          threadStateEvent("meta", "thread.metadata-updated"),
          threadStateEvent("visit-1", "thread.visited"),
          userMessageEvent("message-1", "streaming"),
          nodeStateEvent("node-1", "running"),
          itemStateEvent("item-1", "streaming"),
          itemStateEvent("item-middle", "still streaming"),
          ...Array.from({ length: 501 }, (_, index) =>
            threadStateEvent(`history-${index}`, "thread.visited"),
          ),
          threadStateEvent("tags-1", "thread.tags-updated"),
          threadStateEvent("visit-2", "thread.visited"),
          userMessageEvent("message-2", "final"),
          nodeStateEvent("node-2", "completed"),
          itemStateEvent("item-2", "final"),
          // Older clients skip tag events, so these must not remove the rename above.
          threadStateEvent("tags-2", "thread.tags-updated"),
        ],
      });
      const beforeCompaction = yield* projections.getThreadProjection(threadId);

      const importedV1ThreadId = "thread:maintenance-compact-v1-imported";
      const pendingV1ThreadId = "thread:maintenance-compact-v1-pending";
      const insertV1Event = (streamId: string, version: number) => sql`
        INSERT INTO orchestration_events (
          event_id, aggregate_kind, stream_id, stream_version, event_type,
          occurred_at, actor_kind, payload_json, metadata_json, application_event_version
        )
        VALUES (
          ${`event:v1:${streamId}:${version}`}, 'thread', ${streamId}, ${version},
          'thread.message-appended', ${nowIso}, 'user', '{}', '{}', 1
        )
      `;
      yield* insertV1Event(importedV1ThreadId, 1);
      yield* insertV1Event(importedV1ThreadId, 2);
      yield* insertV1Event(pendingV1ThreadId, 1);
      yield* sql`
        INSERT INTO orchestration_v2_legacy_imports (
          thread_id, source_updated_at, shell_imported_at, transcript_imported_at,
          imported_message_count, last_error
        )
        VALUES
          (${importedV1ThreadId}, ${nowIso}, ${nowIso}, ${nowIso}, 2, NULL),
          (${pendingV1ThreadId}, ${nowIso}, ${nowIso}, NULL, 0, NULL)
        ON CONFLICT(thread_id) DO NOTHING
      `;
      yield* sql`
        INSERT INTO orchestration_command_receipts (
          command_id, aggregate_kind, aggregate_id, accepted_at, result_sequence, status, command_type
        )
        VALUES
          ('command:maintenance-compact:legacy', 'thread', ${importedV1ThreadId}, ${nowIso}, 1, 'accepted', 'legacy'),
          ('command:maintenance-compact:pending', 'thread', ${pendingV1ThreadId}, ${nowIso}, 1, 'accepted', 'legacy')
        ON CONFLICT(command_id) DO NOTHING
      `;

      const marked = yield* maintenance.pruneEventStore();
      yield* TestClock.adjust("1 day");
      const summary = yield* maintenance.pruneEventStore();
      assert.isAtLeast(summary.deletedEventCount, 504);
      assert.equal(marked.deletedReceiptCount + summary.deletedReceiptCount, 1);

      const remaining = yield* sql<{ readonly event_id: string }>`
        SELECT event_id FROM orchestration_events
        WHERE aggregate_kind = 'thread' AND stream_id = ${threadId}
        ORDER BY sequence ASC
      `;
      assert.deepEqual(
        remaining.map((row) => row.event_id),
        ["event:maintenance-compact:create", "event:maintenance-compact:tags-2"],
      );

      const remainingV1 = yield* sql<{ readonly stream_id: string }>`
        SELECT stream_id FROM orchestration_events
        WHERE application_event_version = 1
          AND stream_id IN (${importedV1ThreadId}, ${pendingV1ThreadId})
      `;
      assert.deepEqual(
        remainingV1.map((row) => row.stream_id),
        [pendingV1ThreadId],
      );

      const remainingReceipts = yield* sql<{ readonly command_id: string }>`
        SELECT command_id FROM orchestration_command_receipts
        WHERE command_id IN ('command:maintenance-compact:legacy', 'command:maintenance-compact:pending')
      `;
      assert.deepEqual(
        remainingReceipts.map((row) => row.command_id),
        ["command:maintenance-compact:pending"],
      );

      yield* sql`
        INSERT INTO orchestration_command_receipts (
          command_id, aggregate_kind, aggregate_id, accepted_at, result_sequence, status, command_type
        )
        VALUES ('command:maintenance-compact:ordinary', 'thread', ${threadId}, ${nowIso}, 1, 'accepted', 'thread.turn.start')
      `;
      yield* sql`
        UPDATE orchestration_v2_legacy_imports SET transcript_imported_at = ${nowIso}
        WHERE thread_id = ${pendingV1ThreadId}
      `;
      const afterImport = yield* maintenance.pruneEventStore();
      assert.equal(afterImport.deletedReceiptCount, 1);
      assert.deepEqual(yield* projections.getThreadProjection(threadId), beforeCompaction);
    }),
  );

  it.effect("verifies and rebuilds projections with cross-thread subagent relations", () =>
    Effect.gen(function* () {
      const eventSink = yield* EventSink.EventSinkV2;
      const projectionStore = yield* ProjectionStore.ProjectionStoreV2;
      const replay = yield* ProjectionReplay.ProjectionReplay;
      const sql = yield* SqlClient.SqlClient;
      const now = yield* DateTime.now;
      const parentThreadId = ThreadId.make("thread:maintenance-cross-thread:parent");
      const childThreadId = ThreadId.make("thread:maintenance-cross-thread:child");
      const childProviderThreadId = ProviderThreadId.make(
        "provider-thread:maintenance-cross-thread:child",
      );
      const subagentId = NodeId.make("subagent:maintenance-cross-thread");
      const spawnTransferId = ContextTransferId.make("transfer:maintenance-cross-thread:spawn");
      const resultTransferId = ContextTransferId.make("transfer:maintenance-cross-thread:result");

      yield* eventSink.write({
        events: [
          threadCreatedEvent(
            "event:maintenance-cross:parent",
            makeFixtureThread(parentThreadId, now),
          ),
          threadCreatedEvent(
            "event:maintenance-cross:child",
            makeFixtureThread(childThreadId, now, {
              createdBy: "agent",
              creationSource: "provider",
              lineage: {
                parentThreadId,
                relationshipToParent: "subagent",
                rootThreadId: parentThreadId,
              },
            }),
          ),
          {
            id: EventId.make("event:maintenance-cross:subagent"),
            type: "subagent.updated",
            threadId: parentThreadId,
            nodeId: subagentId,
            providerInstanceId: TEST_PROVIDER_INSTANCE_ID,
            occurredAt: now,
            payload: {
              id: subagentId,
              threadId: parentThreadId,
              runId: null,
              parentNodeId: NodeId.make("node:maintenance-cross:parent"),
              origin: "app_owned",
              createdBy: "agent",
              driver: TEST_PROVIDER_DRIVER,
              providerInstanceId: TEST_PROVIDER_INSTANCE_ID,
              providerThreadId: childProviderThreadId,
              childThreadId,
              nativeTaskRef: null,
              prompt: "Inspect the child flow",
              title: "Cross-thread child",
              model: TEST_MODEL_SELECTION.model,
              status: "completed",
              result: "done",
              startedAt: now,
              completedAt: now,
              updatedAt: now,
            },
          },
          {
            id: EventId.make("event:maintenance-cross:spawn-transfer"),
            type: "context-transfer.created",
            threadId: childThreadId,
            providerInstanceId: TEST_PROVIDER_INSTANCE_ID,
            occurredAt: now,
            payload: {
              id: spawnTransferId,
              type: "subagent_spawn",
              sourceThreadId: parentThreadId,
              targetThreadId: childThreadId,
              sourcePoint: { threadId: parentThreadId },
              basePoint: null,
              sourceProviderInstanceId: TEST_PROVIDER_INSTANCE_ID,
              targetProviderInstanceId: TEST_PROVIDER_INSTANCE_ID,
              targetRunId: null,
              status: "consumed",
              resolution: null,
              createdBy: "agent",
              error: null,
              createdAt: now,
              updatedAt: now,
              consumedAt: now,
            },
          },
          providerThreadUpdatedEvent(
            "event:maintenance-cross:provider-thread",
            makeProviderThread(childThreadId, childProviderThreadId, now),
            now,
            parentThreadId,
          ),
          {
            id: EventId.make("event:maintenance-cross:result-transfer"),
            type: "context-transfer.created",
            threadId: parentThreadId,
            providerInstanceId: TEST_PROVIDER_INSTANCE_ID,
            occurredAt: now,
            payload: {
              id: resultTransferId,
              type: "subagent_result",
              sourceThreadId: childThreadId,
              targetThreadId: parentThreadId,
              sourcePoint: { threadId: childThreadId },
              basePoint: null,
              sourceProviderInstanceId: TEST_PROVIDER_INSTANCE_ID,
              targetProviderInstanceId: TEST_PROVIDER_INSTANCE_ID,
              targetRunId: null,
              status: "consumed",
              resolution: null,
              createdBy: "system",
              error: null,
              createdAt: now,
              updatedAt: now,
              consumedAt: now,
            },
          },
        ],
      });

      const assertCrossThreadProjection = Effect.gen(function* () {
        const parent = yield* projectionStore.getThreadProjection(parentThreadId);
        const child = yield* projectionStore.getThreadProjection(childThreadId);
        const expectedTransferIds = [spawnTransferId, resultTransferId].toSorted();
        assert.deepEqual(
          parent.contextTransfers.map((transfer) => transfer.id).toSorted(),
          expectedTransferIds,
        );
        assert.deepEqual(
          child.contextTransfers.map((transfer) => transfer.id).toSorted(),
          expectedTransferIds,
        );
        assert.deepEqual(
          parent.providerThreads.map((providerThread) => providerThread.id),
          [childProviderThreadId],
        );
        assert.equal(child.thread.activeProviderThreadId, childProviderThreadId);
      });

      yield* assertCrossThreadProjection;
      assert.isTrue((yield* replay.verify).valid);
      yield* sql`
        UPDATE orchestration_v2_projection_provider_threads SET payload_json = '{}'
        WHERE provider_thread_id = ${childProviderThreadId}
      `;
      assert.deepEqual(
        new Set((yield* replay.verify).unreadableThreadIds),
        new Set([parentThreadId, childThreadId]),
      );
      assert.isTrue((yield* replay.rebuild).valid);
      yield* assertCrossThreadProjection;
    }),
  );

  it.effect(
    "allocates collision-free item positions beyond 100 items and rebuilds equivalently",
    () =>
      Effect.gen(function* () {
        const eventSink = yield* EventSink.EventSinkV2;
        const projectionStore = yield* ProjectionStore.ProjectionStoreV2;
        const replay = yield* ProjectionReplay.ProjectionReplay;
        const sql = yield* SqlClient.SqlClient;
        const now = yield* DateTime.now;
        const threadId = ThreadId.make("thread:maintenance-many-items");
        const runId = RunId.make("run:maintenance-many-items");
        const providerThreadId = ProviderThreadId.make("provider-thread:maintenance-many-items");

        const items = Array.from({ length: 151 }, (_, index) =>
          makeDynamicToolItem(threadId, TurnItemId.make(`turn-item:many:${index}`), now, {
            runId,
            ordinal: index % 3,
            toolName: `tool-${index}`,
            input: { index },
            output: { completed: true },
          }),
        );

        yield* eventSink.write({
          events: [
            threadCreatedEvent("event:maintenance-many:thread", makeFixtureThread(threadId, now)),
            providerThreadUpdatedEvent(
              "event:maintenance-many:provider-thread",
              makeProviderThread(threadId, providerThreadId, now, { status: "active" }),
            ),
            runEvent("event:maintenance-many:run", "run.created", makeRun(threadId, runId, now)),
            ...items.map((item, index) =>
              turnItemUpdatedEvent(`event:maintenance-many:item:${index}`, item),
            ),
          ],
        });

        const beforeUpdate = yield* projectionStore.getThreadProjection(threadId);
        assert.equal(beforeUpdate.thread.activeProviderThreadId, providerThreadId);
        const ordinals = beforeUpdate.turnItems.map((item) => item.ordinal);
        assert.lengthOf(ordinals, 151);
        assert.equal(new Set(ordinals).size, 151);
        assert.isTrue(ordinals.every((ordinal) => ordinal > 1_000_000));
        assert.isTrue(
          ordinals.every((ordinal, index) => index === 0 || ordinal > ordinals[index - 1]!),
        );

        yield* eventSink.write({
          events: [
            turnItemUpdatedEvent("event:maintenance-many:update", {
              ...items[0]!,
              ordinal: 99_999_999,
              title: "Updated",
            }),
          ],
        });
        const afterUpdate = yield* projectionStore.getThreadProjection(threadId);
        assert.equal(afterUpdate.turnItems[0]?.ordinal, ordinals[0]);
        assert.equal((yield* projectionStore.getThreadShell(threadId))?.itemCount, 151);
        assert.isTrue((yield* replay.verify).valid);

        yield* sql`
          UPDATE orchestration_v2_projection_turn_items SET payload_json = '{}'
          WHERE turn_item_id = ${items[75]!.id}
        `;
        const broken = yield* replay.verify;
        assert.isFalse(broken.valid);
        assert.deepEqual(broken.unreadableThreadIds, [threadId]);

        const rebuilt = yield* replay.rebuild;
        assert.isTrue(rebuilt.valid);
        assert.lengthOf((yield* projectionStore.getThreadProjection(threadId)).turnItems, 151);
        assert.equal((yield* projectionStore.getThreadShell(threadId))?.itemCount, 151);
      }),
  );
});

it.effect.each(["events", "receipts"] as const)(
  "allows writes while compaction waits for the reader to discover obsolete %s",
  (kind) =>
    Effect.gen(function* () {
      const fs = yield* FileSystem.FileSystem;
      const path = yield* Path.Path;
      const directory = yield* fs.makeTempDirectoryScoped({ prefix: "compaction-reader-" });
      const database = SqlitePersistence.layerFromPath(path.join(directory, "statev2.sqlite"));
      const maintenanceLayer = ProjectionMaintenance.layer.pipe(Layer.provideMerge(database));

      yield* Effect.gen(function* () {
        const sql = yield* SqlClient.SqlClient;
        const maintenance = yield* ProjectionMaintenance.ProjectionMaintenanceV2;
        const now = DateTime.formatIso(yield* DateTime.now);
        yield* sql`
          INSERT INTO orchestration_v2_legacy_imports (
            thread_id, source_updated_at, shell_imported_at, transcript_imported_at,
            imported_message_count, last_error
          ) VALUES ('imported', ${now}, ${now}, ${now}, 1, NULL)
        `;
        for (const streamId of ["imported", "pending"]) {
          if (kind === "events") {
            yield* sql`
              INSERT INTO orchestration_events (
                event_id, aggregate_kind, stream_id, stream_version, event_type,
                occurred_at, actor_kind, payload_json, metadata_json, application_event_version
              ) VALUES (
                ${streamId}, 'thread', ${streamId}, 1, 'thread.message-appended',
                ${now}, 'user', '{}', '{}', 1
              )
            `;
          } else {
            yield* sql`
              INSERT INTO orchestration_command_receipts (
                command_id, aggregate_kind, aggregate_id, accepted_at, result_sequence,
                status, command_type
              ) VALUES (${streamId}, 'thread', ${streamId}, ${now}, 1, 'accepted', 'legacy')
            `;
          }
        }
        yield* sql`CREATE TABLE concurrent_writes (value TEXT)`;

        const readerHeld = yield* Deferred.make<void>();
        const releaseReader = yield* Deferred.make<void>();
        const discoveryStarted = yield* Deferred.make<Tracer.Span>();
        const observeDiscovery: Statement.Transformer = (statement, _sql, _fiber, span) => {
          const [query] = statement.compile();
          const pageQuery =
            kind === "events" ? /^\s*SELECT\s+event\.sequence/ : /^\s*SELECT\s+receipt\.rowid/;
          return pageQuery.test(query)
            ? Deferred.succeed(discoveryStarted, span).pipe(
                Effect.andThen(Deferred.await(readerHeld)),
                Effect.as(statement),
              )
            : Effect.succeed(statement);
        };

        const compacted = yield* Deferred.make<void>();
        const compaction = yield* maintenance.pruneEventStore().pipe(
          Effect.provideService(Statement.CurrentTransformer, observeDiscovery),
          Effect.provideService(Statement.SpanPropagationEnabled, true),
          Effect.tap(() => Deferred.succeed(compacted, undefined)),
          Effect.forkChild,
        );
        const discoverySpan = yield* Deferred.await(discoveryStarted);

        const reader = yield* sql
          .withTransaction(
            Deferred.succeed(readerHeld, undefined).pipe(
              Effect.andThen(Deferred.await(releaseReader)),
            ),
          )
          .pipe(NodeSqliteClient.readOnly, Effect.forkChild);
        yield* Deferred.await(readerHeld);

        yield* sql`INSERT INTO concurrent_writes VALUES ('committed')`;
        assert.isFalse(yield* Deferred.isDone(compacted));
        assert.deepEqual(yield* sql`SELECT value FROM concurrent_writes`, [{ value: "committed" }]);

        if (kind === "events") {
          yield* sql`
            INSERT INTO orchestration_events (
              event_id, aggregate_kind, stream_id, stream_version, event_type,
              occurred_at, actor_kind, payload_json, metadata_json, application_event_version
            ) VALUES (
              'after-bound', 'thread', 'imported', 2, 'thread.message-appended',
              ${now}, 'user', '{}', '{}', 1
            )
          `;
        } else {
          yield* sql`
            INSERT INTO orchestration_command_receipts (
              command_id, aggregate_kind, aggregate_id, accepted_at, result_sequence,
              status, command_type
            ) VALUES ('after-bound', 'thread', 'imported', ${now}, 1, 'accepted', 'legacy')
          `;
        }

        yield* Deferred.succeed(releaseReader, undefined);
        yield* Fiber.join(reader);
        const result = yield* Fiber.join(compaction);
        assert.equal(discoverySpan.attributes.get("db.connection"), "reader");
        assert.equal(result.deletedEventCount, kind === "events" ? 1 : 0);
        assert.equal(result.deletedReceiptCount, kind === "receipts" ? 1 : 0);
        const retained =
          kind === "events"
            ? yield* sql`SELECT event_id AS id FROM orchestration_events ORDER BY sequence`
            : yield* sql`SELECT command_id AS id FROM orchestration_command_receipts ORDER BY rowid`;
        assert.deepEqual(retained, [{ id: "pending" }, { id: "after-bound" }]);
      }).pipe(Effect.provide(maintenanceLayer));
    }).pipe(Effect.scoped, Effect.provide(NodeServices.layer)),
);

const blankPayload = {
  "recent item event": `UPDATE orchestration_events SET payload_json = '' WHERE event_id = 'event:turn-item-compaction:command:2'`,
  "old run event": `UPDATE orchestration_events SET payload_json = '' WHERE event_id = 'event:prune:run-running'`,
  "event of a thread left to purge": `UPDATE orchestration_events SET payload_json = '' WHERE event_id = 'event:purge:thread:interrupted'`,
  "purged deleted thread": `UPDATE orchestration_v2_projection_threads SET payload_json = '' WHERE thread_id = 'thread:purged'`,
};

it.effect.each(
  Object.entries(blankPayload).flatMap(([damaged, damage]) =>
    [false, true].map((offline) => ({ damaged, damage, offline })),
  ),
)("history cleanup survives a blank $damaged (offline=$offline)", ({ damage, offline }) =>
  Effect.gen(function* () {
    const sql = yield* SqlClient.SqlClient;
    const maintenance = yield* ProjectionMaintenance.ProjectionMaintenanceV2;
    const prune = () => maintenance.pruneEventStore(Effect.void, { offline });
    const now = yield* DateTime.now;
    const threadId = ThreadId.make("thread:prune");
    const purged = makeThread(ThreadId.make("thread:purged"), now);
    const interrupted = makeThread(ThreadId.make("thread:interrupted"), now);
    yield* ingest([threadCreated(makeThread(threadId, now), now)]);
    yield* ingest([itemEvent(threadId, now, itemSpecs[0], 0)]);
    yield* insertRunningRunUpdate(threadId);
    yield* ingest([itemEvent(threadId, now, itemSpecs[0], 1)]);
    yield* writeThread(purged, now);
    yield* deleteThread(purged, now);
    yield* maintenance.purgeDeletedThread(purged.id);
    yield* prune();
    yield* ingest([itemEvent(threadId, now, itemSpecs[0], 2)]);
    // Deleted, but its own purge never ran, so the pass has to remove its content.
    yield* writeThread(interrupted, now);
    yield* deleteThread(interrupted, now);

    yield* sql.unsafe(damage);
    yield* TestClock.adjust("1 day");
    assert.isAbove((yield* prune()).deletedEventCount, 0);
    assert.equal(yield* contentRowCount(interrupted.id), 0);
    assert.equal((yield* prune()).purgedRowCount, 0);
  }).pipe(Effect.provide(layerTest)),
);

it.effect("a live fork keeps its history when the deleted fork between them is damaged", () =>
  Effect.gen(function* () {
    const sql = yield* SqlClient.SqlClient;
    const maintenance = yield* ProjectionMaintenance.ProjectionMaintenanceV2;
    const now = yield* DateTime.now;
    const forkOf = (id: string, source: ThreadId): OrchestrationV2AppThread => ({
      ...makeThread(ThreadId.make(id), now),
      forkedFrom: { type: "run", threadId: source, runId: RunId.make(`run:${source}`) },
    });
    const source = makeThread(ThreadId.make("thread:source"), now);
    const middle = forkOf("thread:middle", source.id);
    yield* writeThread(source, now);
    yield* writeThread(middle, now);
    yield* writeThread(forkOf("thread:leaf", middle.id), now);
    yield* sql`
      INSERT INTO orchestration_v2_projection_context_transfers (
        context_transfer_id, source_thread_id, target_thread_id, type, status, updated_at,
        payload_json
      ) VALUES (
        'transfer:middle', ${source.id}, ${middle.id}, 'fork', 'consumed',
        ${DateTime.formatIso(now)}, '{}'
      )
    `;
    yield* deleteThread(source, now);
    yield* deleteThread(middle, now);
    yield* sql`
      UPDATE orchestration_v2_projection_threads SET payload_json = ''
      WHERE thread_id = ${middle.id}
    `;

    yield* maintenance.pruneEventStore();
    assert.isAbove(yield* contentRowCount(source.id), 0);
  }).pipe(Effect.provide(layerTest)),
);

it.effect(
  "active standing thread prunes terminal steps older than 50 runs and 2 days while keeping protected state",
  () =>
    Effect.gen(function* () {
      const now = yield* DateTime.now;
      const recent = DateTime.add(now, { hours: 12 });
      const sql = yield* SqlClient.SqlClient;
      const seedStanding = (id: string, overrides: Partial<OrchestrationV2AppThread> = {}) => {
        const threadId = ThreadId.make(`thread:${id}`);
        const events: Array<OrchestrationV2DomainEvent> = [
          threadCreatedEvent(`event:${id}:thread`, makeFixtureThread(threadId, now, overrides)),
        ];
        for (let ordinal = 1; ordinal <= 55; ordinal++) {
          const runId = RunId.make(`run:${id}:${ordinal}`);
          const status =
            ordinal === 55 || ordinal === 2 ? ("running" as const) : ("completed" as const);
          events.push(
            runEvent(
              `event:${id}:run:${ordinal}`,
              "run.created",
              makeRun(threadId, runId, now, { ordinal, status }),
            ),
          );
          if (ordinal >= 6) {
            events.push(
              turnItemUpdatedEvent(
                `event:${id}:item:run:${ordinal}`,
                makeDynamicToolItem(threadId, TurnItemId.make(`${id}/run-${ordinal}`), now, {
                  runId,
                  ordinal: ordinal * 10,
                }),
              ),
            );
          }
        }
        const run1 = RunId.make(`run:${id}:1`);
        const run2 = RunId.make(`run:${id}:2`);
        const run3 = RunId.make(`run:${id}:3`);
        const unrefToolNode = NodeId.make(`node:${id}:tool`);
        const unrefReasoningNode = NodeId.make(`node:${id}:reasoning`);
        const sharedNode = NodeId.make(`node:${id}:shared`);
        for (const [nodeId, kind] of [
          [unrefToolNode, "tool_call"],
          [unrefReasoningNode, "reasoning"],
          [sharedNode, "tool_call"],
        ] as const) {
          events.push(
            nodeUpdatedEvent(
              `event:${id}:node:${nodeId}`,
              makeNode(threadId, nodeId, now, { runId: run1, kind, status: "completed" }),
            ),
          );
        }
        const baseItem = (name: string, ordinal: number) => {
          const {
            toolName: _toolName,
            input: _input,
            output: _output,
            type: _type,
            ...item
          } = makeDynamicToolItem(threadId, TurnItemId.make(`${id}/${name}`), now, {
            runId: run1,
            ordinal,
          });
          return item;
        };
        events.push(
          turnItemUpdatedEvent(
            `event:${id}:item:old-tool`,
            makeDynamicToolItem(threadId, TurnItemId.make(`${id}/old-tool`), now, {
              runId: run1,
              nodeId: unrefToolNode,
              ordinal: 1,
            }),
          ),
          turnItemUpdatedEvent(`event:${id}:item:old-reasoning`, {
            ...baseItem("old-reasoning", 2),
            nodeId: unrefReasoningNode,
            type: "reasoning",
            text: "thinking",
            streaming: false,
          } as OrchestrationV2TurnItem),
          turnItemUpdatedEvent(
            `event:${id}:item:old-shared`,
            makeDynamicToolItem(threadId, TurnItemId.make(`${id}/old-shared`), now, {
              runId: run1,
              nodeId: sharedNode,
              ordinal: 3,
            }),
          ),
          turnItemUpdatedEvent(
            `event:${id}:item:failed-shared`,
            makeDynamicToolItem(threadId, TurnItemId.make(`${id}/failed-shared`), now, {
              runId: run1,
              nodeId: sharedNode,
              ordinal: 4,
              status: "failed",
            }),
          ),
          turnItemUpdatedEvent(
            `event:${id}:item:recent-old-run`,
            makeDynamicToolItem(threadId, TurnItemId.make(`${id}/recent-old-run`), recent, {
              runId: run3,
              ordinal: 5,
            }),
          ),
          turnItemUpdatedEvent(
            `event:${id}:item:active-old-run`,
            makeDynamicToolItem(threadId, TurnItemId.make(`${id}/active-old-run`), now, {
              runId: run2,
              ordinal: 6,
            }),
          ),
          turnItemUpdatedEvent(
            `event:${id}:item:recording`,
            makeDynamicToolItem(threadId, TurnItemId.make(`${id}/recording`), now, {
              runId: run1,
              ordinal: 7,
              toolName: "mcp__t3-code__preview_recording_stop",
            }),
          ),
          turnItemUpdatedEvent(
            `event:${id}:item:inline`,
            makeDynamicToolItem(threadId, TurnItemId.make(`${id}/inline`), now, {
              runId: run1,
              ordinal: 8,
              output: { htmlRender: { attachmentId: "page" } },
            }),
          ),
          turnItemUpdatedEvent(`event:${id}:item:compaction`, {
            ...baseItem("compaction", 9),
            type: "compaction",
            driver: TEST_PROVIDER_DRIVER,
          } as OrchestrationV2TurnItem),
          turnItemUpdatedEvent(`event:${id}:item:user`, {
            ...baseItem("user", 10),
            type: "user_message",
            messageId: MessageId.make(`message:${id}:user`),
            createdBy: "user",
            creationSource: "web",
            inputIntent: "turn_start",
            text: "Hello",
            attachments: [],
          } as OrchestrationV2TurnItem),
          turnItemUpdatedEvent(`event:${id}:item:assistant`, {
            ...baseItem("assistant", 11),
            type: "assistant_message",
            messageId: MessageId.make(`message:${id}:assistant`),
            text: "Done",
            attachments: [],
            streaming: false,
          } as OrchestrationV2TurnItem),
        );
        return events;
      };

      const sideId = ThreadId.make("thread:standing-side");
      const forkedSourceId = ThreadId.make("thread:standing-forked");
      yield* ingest([
        ...seedStanding("standing"),
        ...seedStanding("standing-side", {
          lineage: {
            parentThreadId: ThreadId.make("thread:standing"),
            rootThreadId: ThreadId.make("thread:standing"),
            relationshipToParent: "fork",
            sideChat: true,
          },
        }),
        ...seedStanding("standing-forked"),
        threadCreatedEvent(
          "event:standing-live-fork",
          makeFixtureThread(ThreadId.make("thread:standing-live-fork"), now, {
            forkedFrom: {
              type: "run",
              threadId: forkedSourceId,
              runId: RunId.make("run:standing-forked:1"),
            },
          }),
        ),
      ]);

      yield* TestClock.adjust("2 days");
      assert.equal((yield* pruneSteps).deletedStepCount, 0);
      assert.include(yield* itemIds(ThreadId.make("thread:standing")), "standing/old-tool");
      const first = yield* pruneActiveSteps;
      assert.equal(first.deletedStepCount, 3);

      const standingItems = yield* itemIds(ThreadId.make("thread:standing"));
      for (const removed of ["old-tool", "old-reasoning", "old-shared"]) {
        assert.notInclude(standingItems, `standing/${removed}`);
      }
      for (const kept of [
        "failed-shared",
        "recent-old-run",
        "active-old-run",
        "recording",
        "inline",
        "compaction",
        "user",
        "assistant",
        "run-6",
        "run-55",
      ]) {
        assert.include(standingItems, `standing/${kept}`);
      }

      const positions = yield* sql<{ readonly turn_item_id: string }>`
        SELECT turn_item_id FROM orchestration_v2_turn_item_positions
        WHERE thread_id = 'thread:standing'
          AND turn_item_id IN ('standing/old-tool', 'standing/old-reasoning', 'standing/old-shared')
      `;
      assert.lengthOf(positions, 0);

      const nodes = yield* sql<{ readonly node_id: string }>`
        SELECT node_id FROM orchestration_v2_projection_nodes
        WHERE thread_id = 'thread:standing'
          AND node_id IN (
            'node:standing:tool',
            'node:standing:reasoning',
            'node:standing:shared'
          )
      `;
      assert.deepEqual(
        nodes.map((row) => row.node_id),
        ["node:standing:shared"],
      );

      for (const protectedId of [sideId, forkedSourceId]) {
        const prefix = protectedId.slice("thread:".length);
        const ids = yield* itemIds(protectedId);
        assert.include(ids, `${prefix}/old-tool`);
        assert.include(ids, `${prefix}/old-reasoning`);
        assert.include(ids, `${prefix}/old-shared`);
      }

      assert.equal((yield* pruneActiveSteps).deletedStepCount, 0);
    }).pipe(Effect.provide(layerTest)),
);

it.effect(
  "compacted active thread with fewer than 50 runs deletes pre-compaction terminal steps at 7 days",
  () =>
    Effect.gen(function* () {
      const now = yield* DateTime.now;
      const sql = yield* SqlClient.SqlClient;
      const threadId = ThreadId.make("thread:compacted-7d");
      const liveRootThreadId = ThreadId.make("thread:compacted-7d-live-root");
      const doneRun = RunId.make("run:compacted-7d:done");
      const liveRun = RunId.make("run:compacted-7d:live");
      const unrefNode = NodeId.make("node:compacted-7d:unref");
      const sharedNode = NodeId.make("node:compacted-7d:shared");
      const base = (
        targetThreadId: ThreadId,
        prefix: string,
        name: string,
        ordinal: number,
        runId: RunId | null = doneRun,
      ) => {
        const {
          toolName: _toolName,
          input: _input,
          output: _output,
          type: _type,
          ...item
        } = makeDynamicToolItem(targetThreadId, TurnItemId.make(`${prefix}/${name}`), now, {
          runId,
          ordinal,
        });
        return item;
      };
      const log = `${"line\n".repeat(4_000)}done`;
      yield* ingest([
        threadCreatedEvent("event:c7d:thread", makeFixtureThread(threadId, now)),
        runEvent(
          "event:c7d:run:done",
          "run.created",
          makeRun(threadId, doneRun, now, { ordinal: 1 }),
        ),
        runEvent(
          "event:c7d:run:live",
          "run.created",
          makeRun(threadId, liveRun, now, { ordinal: 2, status: "running" }),
        ),
        nodeUpdatedEvent(
          "event:c7d:node:unref",
          makeNode(threadId, unrefNode, now, {
            runId: doneRun,
            kind: "tool_call",
            status: "completed",
          }),
        ),
        nodeUpdatedEvent(
          "event:c7d:node:shared",
          makeNode(threadId, sharedNode, now, {
            runId: doneRun,
            kind: "tool_call",
            status: "completed",
          }),
        ),
        turnItemUpdatedEvent("event:c7d:terminal-cmd", {
          ...base(threadId, "c7d", "terminal-cmd", 1),
          type: "command_execution",
          input: "make",
          output: log,
          nodeId: unrefNode,
        } as OrchestrationV2TurnItem),
        turnItemUpdatedEvent(
          "event:c7d:null-run-tool",
          makeDynamicToolItem(threadId, TurnItemId.make("c7d/null-run-tool"), now, {
            runId: null,
            nodeId: sharedNode,
            ordinal: 2,
          }),
        ),
        turnItemUpdatedEvent(
          "event:c7d:failed-shared",
          makeDynamicToolItem(threadId, TurnItemId.make("c7d/failed-shared"), now, {
            runId: doneRun,
            nodeId: sharedNode,
            ordinal: 3,
            status: "failed",
          }),
        ),
        turnItemUpdatedEvent(
          "event:c7d:other-provider",
          makeDynamicToolItem(threadId, TurnItemId.make("c7d/other-provider"), now, {
            runId: doneRun,
            ordinal: 4,
            providerThreadId: ProviderThreadId.make("provider-thread:other"),
          }),
        ),
        turnItemUpdatedEvent(
          "event:c7d:live-run-step",
          makeDynamicToolItem(threadId, TurnItemId.make("c7d/live-run-step"), now, {
            runId: liveRun,
            ordinal: 5,
          }),
        ),
        turnItemUpdatedEvent("event:c7d:user", {
          ...base(threadId, "c7d", "user", 6),
          type: "user_message",
          messageId: MessageId.make("message:c7d:user"),
          createdBy: "user",
          creationSource: "web",
          inputIntent: "turn_start",
          text: "Prompt",
          attachments: [],
        } as OrchestrationV2TurnItem),
        turnItemUpdatedEvent("event:c7d:compaction", {
          ...base(threadId, "c7d", "compaction", 7),
          type: "compaction",
          driver: TEST_PROVIDER_DRIVER,
        } as OrchestrationV2TurnItem),
        turnItemUpdatedEvent(
          "event:c7d:post",
          makeDynamicToolItem(threadId, TurnItemId.make("c7d/post"), now, {
            runId: doneRun,
            ordinal: 8,
          }),
        ),
        threadCreatedEvent("event:c7d-root:thread", makeFixtureThread(liveRootThreadId, now)),
        nodeUpdatedEvent(
          "event:c7d-root:node",
          makeNode(liveRootThreadId, NodeId.make("node:c7d-root:live"), now, {
            kind: "root_turn",
            status: "running",
          }),
        ),
        turnItemUpdatedEvent(
          "event:c7d-root:null-step",
          makeDynamicToolItem(liveRootThreadId, TurnItemId.make("c7d-root/null-step"), now, {
            runId: null,
            ordinal: 1,
          }),
        ),
        turnItemUpdatedEvent("event:c7d-root:compaction", {
          ...base(liveRootThreadId, "c7d-root", "compaction", 2, null),
          type: "compaction",
          driver: TEST_PROVIDER_DRIVER,
        } as OrchestrationV2TurnItem),
      ]);

      yield* TestClock.adjust("2 days");
      const at48h = yield* pruneSteps;
      assert.equal(at48h.expiredOutputCount, 1);
      assert.equal(at48h.deletedStepCount, 0);

      yield* TestClock.adjust("5 days");
      assert.equal((yield* pruneSteps).deletedStepCount, 0);
      assert.include(yield* itemIds(threadId), "c7d/terminal-cmd");
      const at7d = yield* pruneActiveSteps;
      assert.equal(at7d.deletedStepCount, 2);

      const ids = yield* itemIds(threadId);
      assert.notInclude(ids, "c7d/terminal-cmd");
      assert.notInclude(ids, "c7d/null-run-tool");
      for (const kept of [
        "c7d/failed-shared",
        "c7d/other-provider",
        "c7d/live-run-step",
        "c7d/user",
        "c7d/compaction",
        "c7d/post",
      ]) {
        assert.include(ids, kept);
      }

      const nodes = yield* sql<{ readonly node_id: string }>`
        SELECT node_id FROM orchestration_v2_projection_nodes
        WHERE thread_id = 'thread:compacted-7d'
          AND node_id IN ('node:compacted-7d:unref', 'node:compacted-7d:shared')
      `;
      assert.deepEqual(
        nodes.map((row) => row.node_id),
        ["node:compacted-7d:shared"],
      );

      assert.include(yield* itemIds(liveRootThreadId), "c7d-root/null-step");
      assert.equal((yield* pruneActiveSteps).deletedStepCount, 0);
    }).pipe(Effect.provide(layerTest)),
);

it.effect(
  "surviving child node and subagent preserve their parent node when its step ages out",
  () =>
    Effect.gen(function* () {
      const now = yield* DateTime.now;
      const sql = yield* SqlClient.SqlClient;
      const threadId = ThreadId.make("thread:p23-parents");
      const run1 = RunId.make("run:p23:1");
      const childParent = NodeId.make("node:p23:child-parent");
      const subagentParent = NodeId.make("node:p23:subagent-parent");
      const unrefNode = NodeId.make("node:p23:unref");
      const events: Array<OrchestrationV2DomainEvent> = [
        threadCreatedEvent("event:p23:thread", makeFixtureThread(threadId, now)),
      ];
      for (let ordinal = 1; ordinal <= 55; ordinal++) {
        events.push(
          runEvent(
            `event:p23:run:${ordinal}`,
            "run.created",
            makeRun(threadId, RunId.make(`run:p23:${ordinal}`), now, {
              ordinal,
              status: ordinal === 55 ? "running" : "completed",
            }),
          ),
        );
      }
      events.push(
        nodeUpdatedEvent(
          "event:p23:node:child-parent",
          makeNode(threadId, childParent, now, {
            runId: run1,
            kind: "tool_call",
            status: "completed",
          }),
        ),
        nodeUpdatedEvent(
          "event:p23:node:child",
          makeNode(threadId, NodeId.make("node:p23:child"), now, {
            runId: run1,
            parentNodeId: childParent,
            kind: "root_turn",
            status: "running",
          }),
        ),
        nodeUpdatedEvent(
          "event:p23:node:subagent-parent",
          makeNode(threadId, subagentParent, now, {
            runId: run1,
            kind: "tool_call",
            status: "completed",
          }),
        ),
        nodeUpdatedEvent(
          "event:p23:node:unref",
          makeNode(threadId, unrefNode, now, {
            runId: run1,
            kind: "tool_call",
            status: "completed",
          }),
        ),
        turnItemUpdatedEvent(
          "event:p23:item:child-parent",
          makeDynamicToolItem(threadId, TurnItemId.make("p23/child-parent"), now, {
            runId: run1,
            nodeId: childParent,
            ordinal: 1,
          }),
        ),
        turnItemUpdatedEvent(
          "event:p23:item:subagent-parent",
          makeDynamicToolItem(threadId, TurnItemId.make("p23/subagent-parent"), now, {
            runId: run1,
            nodeId: subagentParent,
            ordinal: 2,
          }),
        ),
        turnItemUpdatedEvent(
          "event:p23:item:unref",
          makeDynamicToolItem(threadId, TurnItemId.make("p23/unref"), now, {
            runId: run1,
            nodeId: unrefNode,
            ordinal: 3,
          }),
        ),
      );
      yield* ingest(events);
      yield* sql`
        INSERT INTO orchestration_v2_projection_subagents (
          subagent_id, thread_id, run_id, parent_node_id, provider, origin, status,
          updated_at, payload_json
        ) VALUES (
          'subagent:p23:surviving', ${threadId}, ${run1}, ${subagentParent},
          'codex', 'spawn', 'completed', ${DateTime.formatIso(now)}, '{}'
        )
      `;

      yield* TestClock.adjust("2 days");
      assert.equal((yield* pruneActiveSteps).deletedStepCount, 3);

      const remainingNodes = yield* sql<{ readonly node_id: string }>`
        SELECT node_id FROM orchestration_v2_projection_nodes
        WHERE thread_id = ${threadId}
          AND node_id IN (${childParent}, ${subagentParent}, ${unrefNode})
        ORDER BY node_id
      `;
      assert.deepEqual(
        remainingNodes.map((row) => row.node_id),
        [childParent, subagentParent],
      );
    }).pipe(Effect.provide(layerTest)),
);

it.effect.each(["recent-update", "live-fork", "rolled-back-compaction", "live-root-turn"] as const)(
  "preserves active step candidate when %s occurs between reader discovery and write",
  (mutation) =>
    Effect.gen(function* () {
      const start = yield* DateTime.now;
      const sql = yield* SqlClient.SqlClient;
      const eventSink = yield* EventSink.EventSinkV2;
      const threadId = ThreadId.make(`thread:p31:${mutation}`);
      const candidateId = TurnItemId.make(`p31/${mutation}/candidate`);
      const events: Array<OrchestrationV2DomainEvent> = [
        threadCreatedEvent(`event:p31:${mutation}:thread`, makeFixtureThread(threadId, start)),
      ];

      if (mutation === "recent-update" || mutation === "live-fork") {
        for (let ordinal = 1; ordinal <= 55; ordinal++) {
          events.push(
            runEvent(
              `event:p31:${mutation}:run:${ordinal}`,
              "run.created",
              makeRun(threadId, RunId.make(`run:p31:${mutation}:${ordinal}`), start, {
                ordinal,
                status: ordinal === 55 ? "running" : "completed",
              }),
            ),
          );
        }
        events.push(
          turnItemUpdatedEvent(
            `event:p31:${mutation}:candidate`,
            makeDynamicToolItem(threadId, candidateId, start, {
              runId: RunId.make(`run:p31:${mutation}:1`),
              ordinal: 1,
            }),
          ),
        );
      } else {
        const runId =
          mutation === "rolled-back-compaction" ? RunId.make(`run:p31:${mutation}:1`) : null;
        if (runId !== null) {
          events.push(
            runEvent(
              `event:p31:${mutation}:run:1`,
              "run.created",
              makeRun(threadId, runId, start, { ordinal: 1, status: "completed" }),
            ),
          );
        }
        const {
          toolName: _toolName,
          input: _input,
          output: _output,
          type: _type,
          ...compactionBase
        } = makeDynamicToolItem(threadId, TurnItemId.make(`p31/${mutation}/compaction`), start, {
          runId,
          ordinal: 2,
        });
        events.push(
          turnItemUpdatedEvent(
            `event:p31:${mutation}:candidate`,
            makeDynamicToolItem(threadId, candidateId, start, { runId, ordinal: 1 }),
          ),
          turnItemUpdatedEvent(`event:p31:${mutation}:compaction`, {
            ...compactionBase,
            type: "compaction",
            driver: TEST_PROVIDER_DRIVER,
          } as OrchestrationV2TurnItem),
        );
      }

      yield* ingest(events);
      yield* TestClock.adjust(
        mutation === "recent-update" || mutation === "live-fork" ? "2 days" : "7 days",
      );
      const now = yield* DateTime.now;
      const nowIso = DateTime.formatIso(now);

      let pageCalls = 0;
      const betweenPages = Effect.gen(function* () {
        pageCalls += 1;
        // Call 1 runs after the outer thread query; call 2 runs after the reader page query,
        // directly before the write transaction.
        if (pageCalls !== 2) return;
        if (mutation === "recent-update") {
          yield* sql`
            UPDATE orchestration_v2_projection_turn_items
            SET updated_at = ${nowIso}
            WHERE turn_item_id = ${candidateId}
          `;
        } else if (mutation === "live-fork") {
          yield* eventSink.write({
            events: [
              threadCreatedEvent(
                `event:p31:${mutation}:fork`,
                makeFixtureThread(ThreadId.make(`thread:p31:${mutation}:fork`), now, {
                  forkedFrom: {
                    type: "run",
                    threadId,
                    runId: RunId.make(`run:p31:${mutation}:1`),
                  },
                }),
              ),
            ],
          });
        } else if (mutation === "rolled-back-compaction") {
          yield* sql`
            UPDATE orchestration_v2_projection_runs
            SET status = 'rolled_back'
            WHERE run_id = ${`run:p31:${mutation}:1`}
          `;
        } else {
          yield* eventSink.write({
            events: [
              nodeUpdatedEvent(
                `event:p31:${mutation}:live-root`,
                makeNode(threadId, NodeId.make(`node:p31:${mutation}:live-root`), now, {
                  kind: "root_turn",
                  status: "running",
                }),
              ),
            ],
          });
        }
      }).pipe(Effect.orDie);

      const deleted = yield* StepRetention.makeStepRetention(sql).deleteActiveThreadSteps(
        now,
        betweenPages,
      );
      assert.isAtLeast(pageCalls, 2);
      assert.equal(deleted, 0);
      assert.include(yield* itemIds(threadId), candidateId);
    }).pipe(Effect.provide(layerTest)),
);

it.effect(
  "step node deletion avoids full-thread parent scans and preserves concurrent or multi-page children",
  () =>
    Effect.gen(function* () {
      const sql = yield* SqlClient.SqlClient;
      const eventSink = yield* EventSink.EventSinkV2;
      const maintenance = yield* ProjectionMaintenance.ProjectionMaintenanceV2;
      const now = yield* DateTime.now;
      const threadId = ThreadId.make("thread:node-plan-race");
      const compactionRunId = RunId.make("run:node-plan-compaction");
      const oldRunId = RunId.make("run:node-plan-old");
      const rootOld = NodeId.make("node:plan-root-old");
      const rootCompaction = NodeId.make("node:plan-root-compaction");
      const orphanNode = NodeId.make("node:plan-orphan");
      const multiPageParent = NodeId.make("node:plan-multipage-parent");
      const raceParent = NodeId.make("node:plan-race-parent");
      const lateChild = NodeId.make("node:plan-late-child");
      const tailNode = NodeId.make("node:plan-tail-recycle");
      const events: Array<OrchestrationV2DomainEvent> = [
        threadCreatedEvent("event:plan:thread", makeFixtureThread(threadId, now)),
        runEvent(
          "event:plan:old-run",
          "run.created",
          makeRun(threadId, oldRunId, now, { ordinal: 1 }),
        ),
        nodeUpdatedEvent(
          "event:plan:root-old",
          makeNode(threadId, rootOld, now, {
            runId: oldRunId,
            kind: "root_turn",
            status: "completed",
          }),
        ),
        nodeUpdatedEvent(
          "event:plan:orphan-node",
          makeNode(threadId, orphanNode, now, {
            runId: oldRunId,
            parentNodeId: rootOld,
            rootNodeId: rootOld,
            kind: "tool_call",
            status: "completed",
          }),
        ),
        turnItemUpdatedEvent(
          "event:plan:orphan-item",
          makeDynamicToolItem(threadId, TurnItemId.make("plan-orphan-item"), now, {
            runId: oldRunId,
            nodeId: orphanNode,
            ordinal: 1,
          }),
        ),
        nodeUpdatedEvent(
          "event:plan:mp-parent",
          makeNode(threadId, multiPageParent, now, {
            runId: oldRunId,
            parentNodeId: rootOld,
            rootNodeId: rootOld,
            kind: "tool_call",
            status: "completed",
          }),
        ),
        turnItemUpdatedEvent(
          "event:plan:mp-item",
          makeDynamicToolItem(threadId, TurnItemId.make("plan-mp-item"), now, {
            runId: oldRunId,
            nodeId: multiPageParent,
            ordinal: 2,
          }),
        ),
        nodeUpdatedEvent(
          "event:plan:race-parent",
          makeNode(threadId, raceParent, now, {
            runId: oldRunId,
            parentNodeId: rootOld,
            rootNodeId: rootOld,
            kind: "tool_call",
            status: "completed",
          }),
        ),
        turnItemUpdatedEvent(
          "event:plan:race-item",
          makeDynamicToolItem(threadId, TurnItemId.make("plan-race-item"), now, {
            runId: oldRunId,
            nodeId: raceParent,
            ordinal: 3,
          }),
        ),
      ];
      // Add > 200 filler nodes (mixing run_id IS NULL and run_id IS NOT NULL) before the page-2 child.
      for (let i = 0; i < 210; i += 1) {
        events.push(
          nodeUpdatedEvent(
            `event:plan:filler:${i}`,
            makeNode(
              threadId,
              NodeId.make(`node:plan-filler-${i.toString().padStart(3, "0")}`),
              now,
              {
                ...(i < 10 ? {} : { runId: oldRunId }),
                parentNodeId: rootOld,
                rootNodeId: rootOld,
                kind: "assistant_message",
                status: "completed",
              },
            ),
          ),
        );
      }
      events.push(
        nodeUpdatedEvent(
          "event:plan:mp-child",
          makeNode(threadId, NodeId.make("node:plan-mp-child"), now, {
            runId: oldRunId,
            parentNodeId: multiPageParent,
            rootNodeId: rootOld,
            kind: "assistant_message",
            status: "completed",
          }),
        ),
        runEvent(
          "event:plan:comp-run",
          "run.created",
          makeRun(threadId, compactionRunId, now, { ordinal: 2 }),
        ),
        nodeUpdatedEvent(
          "event:plan:root-comp",
          makeNode(threadId, rootCompaction, now, {
            runId: compactionRunId,
            kind: "root_turn",
            status: "completed",
          }),
        ),
        turnItemUpdatedEvent("event:plan:compaction", {
          ...makeDynamicToolItem(threadId, TurnItemId.make("plan-compaction"), now, {
            runId: compactionRunId,
            nodeId: rootCompaction,
            ordinal: 10,
          }),
          type: "compaction",
          driver: TEST_PROVIDER_DRIVER,
        } as unknown as OrchestrationV2TurnItem),
        nodeUpdatedEvent(
          "event:plan:tail-recycle",
          makeNode(threadId, tailNode, now, {
            runId: compactionRunId,
            parentNodeId: rootCompaction,
            rootNodeId: rootCompaction,
            kind: "assistant_message",
            status: "completed",
          }),
        ),
      );
      yield* ingest(events);
      const [initialMax] = yield* sql<{ readonly max_rowid: number }>`
        SELECT MAX(rowid) AS max_rowid FROM orchestration_v2_projection_nodes
      `;
      const prePassMaxRowId = initialMax?.max_rowid ?? 0;
      yield* TestClock.adjust("8 days");

      const deleteQueries: Array<readonly [string, ReadonlyArray<unknown>]> = [];
      let nonNullScanPages = 0;
      const capture: Statement.Transformer = (statement) => {
        const [query, params] = statement.compile();
        if (query.includes("AND run_id IS NOT NULL")) {
          nonNullScanPages += 1;
        }
        if (
          query.includes("DELETE FROM orchestration_v2_projection_nodes") &&
          query.includes("NOT EXISTS")
        ) {
          deleteQueries.push([query, params]);
        }
        return Effect.succeed(statement);
      };

      let insertedLateChild = false;
      const betweenPages = Effect.gen(function* () {
        // Trigger after page 2 of the non-null run scan finishes so both reader passes complete first.
        if (!insertedLateChild && nonNullScanPages >= 2 && deleteQueries.length === 0) {
          insertedLateChild = true;
          // Delete the highest-rowid node so SQLite recycles a rowid <= prePassMaxRowId.
          yield* sql`
            DELETE FROM orchestration_v2_projection_nodes WHERE node_id = ${tailNode}
          `;
          yield* eventSink.write({
            events: [
              nodeUpdatedEvent(
                "event:plan:late-child",
                makeNode(threadId, lateChild, now, {
                  runId: oldRunId,
                  parentNodeId: raceParent,
                  rootNodeId: rootOld,
                  kind: "assistant_message",
                  status: "completed",
                }),
              ),
            ],
          });
        }
      }).pipe(Effect.orDie);

      yield* maintenance
        .pruneSteps({ betweenPages, includeActiveThreads: true })
        .pipe(Effect.provideService(Statement.CurrentTransformer, capture));

      assert.isAtLeast(nonNullScanPages, 2);
      assert.isTrue(insertedLateChild);
      const [lateRow] = yield* sql<{ readonly row_id: number }>`
        SELECT rowid AS row_id FROM orchestration_v2_projection_nodes WHERE node_id = ${lateChild}
      `;
      assert.isDefined(lateRow);
      assert.isAtMost(lateRow.row_id, prePassMaxRowId);
      assert.isAbove(deleteQueries.length, 0);
      const deletedBatchParams = deleteQueries.flatMap(([, params]) => params);
      assert.include(deletedBatchParams, raceParent);
      assert.include(deletedBatchParams, orphanNode);
      assert.notInclude(deletedBatchParams, multiPageParent);
      for (const [query, params] of deleteQueries) {
        const plan = (yield* sql.unsafe<{ readonly detail: string }>(
          `EXPLAIN QUERY PLAN ${query}`,
          params,
        )).map((row) => row.detail);
        assert.isFalse(
          plan.some((detail) =>
            detail.includes("orchestration_v2_projection_nodes_thread_run_idx"),
          ),
          plan.join(" | "),
        );
        assert.isTrue(
          plan.some((detail) =>
            detail.includes("orchestration_v2_projection_turn_items_node_ordinal_idx"),
          ),
          plan.join(" | "),
        );
        assert.isTrue(
          plan.some((detail) =>
            detail.includes("orchestration_v2_projection_subagents_parent_node_idx"),
          ),
          plan.join(" | "),
        );
        assert.isTrue(
          plan.some((detail) => detail.includes("idx_orchestration_events_agent_stream_sequence")),
          plan.join(" | "),
        );
      }

      const survivingNodes = (yield* sql<{ readonly node_id: string }>`
        SELECT node_id FROM orchestration_v2_projection_nodes
        WHERE node_id IN (${orphanNode}, ${multiPageParent}, ${raceParent}, ${lateChild})
        ORDER BY node_id
      `).map((row) => row.node_id);
      assert.deepStrictEqual(survivingNodes, [lateChild, multiPageParent, raceParent]);
    }).pipe(Effect.provide(layerTest)),
);

it.effect(
  "honors custom active-thread retention thresholds and fails closed on invalid policy",
  () =>
    Effect.gen(function* () {
      const sql = yield* SqlClient.SqlClient;
      const maintenance = yield* ProjectionMaintenance.ProjectionMaintenanceV2;
      const start = yield* DateTime.now;
      const standingThreadId = ThreadId.make("thread:policy-custom-standing");
      const compactedThreadId = ThreadId.make("thread:policy-custom-compacted");
      const events: Array<OrchestrationV2DomainEvent> = [
        threadCreatedEvent("event:pc:standing:thread", makeFixtureThread(standingThreadId, start)),
        threadCreatedEvent(
          "event:pc:compacted:thread",
          makeFixtureThread(compactedThreadId, start),
        ),
      ];
      for (const ordinal of [1, 2, 3, 4]) {
        const runId = RunId.make(`run:pc:standing:${ordinal}`);
        events.push(
          runEvent(
            `event:pc:standing:run:${ordinal}`,
            "run.created",
            makeRun(standingThreadId, runId, start, { ordinal, status: "completed" }),
          ),
          turnItemUpdatedEvent(
            `event:pc:standing:item:${ordinal}`,
            makeDynamicToolItem(
              standingThreadId,
              TurnItemId.make(`pc/standing/${ordinal}`),
              start,
              {
                runId,
                ordinal,
              },
            ),
          ),
        );
      }
      const compactedRunId = RunId.make("run:pc:compacted:1");
      const {
        toolName: _toolName,
        input: _input,
        output: _output,
        type: _type,
        ...compactionBase
      } = makeDynamicToolItem(compactedThreadId, TurnItemId.make("pc/compacted/mark"), start, {
        runId: compactedRunId,
        ordinal: 2,
      });
      events.push(
        runEvent(
          "event:pc:compacted:run",
          "run.created",
          makeRun(compactedThreadId, compactedRunId, start, { ordinal: 1, status: "completed" }),
        ),
        turnItemUpdatedEvent(
          "event:pc:compacted:item",
          makeDynamicToolItem(compactedThreadId, TurnItemId.make("pc/compacted/step"), start, {
            runId: compactedRunId,
            ordinal: 1,
          }),
        ),
        turnItemUpdatedEvent("event:pc:compacted:mark", {
          ...compactionBase,
          type: "compaction",
          driver: TEST_PROVIDER_DRIVER,
        } as OrchestrationV2TurnItem),
      );
      yield* ingest(events);

      // Invalid programmatic policy fails closed with zero deletions.
      yield* TestClock.adjust("1 day");
      const invalidNow = yield* DateTime.now;
      assert.equal(
        yield* StepRetention.makeStepRetention(sql).deleteActiveThreadSteps(
          invalidNow,
          Effect.void,
          {
            ...DEFAULT_ACTIVE_STEP_RETENTION_POLICY,
            compactedStepDays: 2,
          },
        ),
        0,
      );

      // Longer thresholds keep every step at 1 day.
      const keepAll = yield* maintenance.pruneSteps({
        includeActiveThreads: true,
        activeThreadPolicy: {
          ...DEFAULT_ACTIVE_STEP_RETENTION_POLICY,
          retainedRuns: 3,
          stepRetentionDays: 10,
          compactedStepDays: 14,
        },
      });
      assert.equal(keepAll.deletedStepCount, 0);

      // Shorter standing thresholds (retainedRuns=2, stepRetentionDays=1) prune runs 1 and 2 only.
      const standingPruned = yield* maintenance.pruneSteps({
        includeActiveThreads: true,
        activeThreadPolicy: {
          ...DEFAULT_ACTIVE_STEP_RETENTION_POLICY,
          retainedRuns: 2,
          stepRetentionDays: 1,
          compactedStepDays: 3,
        },
      });
      assert.equal(standingPruned.deletedStepCount, 2);
      assert.deepStrictEqual(yield* itemIds(standingThreadId), ["pc/standing/3", "pc/standing/4"]);
      assert.include(yield* itemIds(compactedThreadId), "pc/compacted/step");

      // At 3 days, compactedStepDays=14 still preserves, while compactedStepDays=3 prunes.
      yield* TestClock.adjust("2 days");
      assert.equal(
        (yield* maintenance.pruneSteps({
          includeActiveThreads: true,
          activeThreadPolicy: {
            ...DEFAULT_ACTIVE_STEP_RETENTION_POLICY,
            retainedRuns: 5,
            stepRetentionDays: 10,
            compactedStepDays: 14,
          },
        })).deletedStepCount,
        0,
      );
      assert.include(yield* itemIds(compactedThreadId), "pc/compacted/step");
      const compactedPruned = yield* maintenance.pruneSteps({
        includeActiveThreads: true,
        activeThreadPolicy: {
          ...DEFAULT_ACTIVE_STEP_RETENTION_POLICY,
          retainedRuns: 5,
          stepRetentionDays: 10,
          compactedStepDays: 3,
        },
      });
      assert.equal(compactedPruned.deletedStepCount, 1);
      assert.notInclude(yield* itemIds(compactedThreadId), "pc/compacted/step");
    }).pipe(Effect.provide(layerTest)),
);

it.effect(
  "preserves archived, pinned, invalid-JSON, and custody-listed threads across active pruning",
  () =>
    Effect.gen(function* () {
      const sql = yield* SqlClient.SqlClient;
      const maintenance = yield* ProjectionMaintenance.ProjectionMaintenanceV2;
      const start = yield* DateTime.now;
      const archivedId = ThreadId.make("thread:custody-archived");
      const pinnedId = ThreadId.make("thread:custody-pinned");
      const damagedId = ThreadId.make("thread:custody-damaged-json");
      const protectedThreadId = ThreadId.make("thread:custody-explicit-thread");
      const protectedProjectThreadId = ThreadId.make("thread:custody-explicit-project");
      const protectedProjectId = ProjectId.make("project:custody-protected");
      const normalId = ThreadId.make("thread:custody-normal");

      const threadConfigs: ReadonlyArray<readonly [ThreadId, Partial<OrchestrationV2AppThread>]> = [
        [archivedId, { archivedAt: start }],
        [pinnedId, { pinnedAt: start }],
        [damagedId, {}],
        [protectedThreadId, {}],
        [protectedProjectThreadId, { projectId: protectedProjectId }],
        [normalId, { projectId: ProjectId.make("project:custody-normal") }],
      ];
      const events: Array<OrchestrationV2DomainEvent> = [];
      for (const [threadId, overrides] of threadConfigs) {
        events.push(
          threadCreatedEvent(
            `event:custody:${threadId}:thread`,
            makeFixtureThread(threadId, start, overrides),
          ),
        );
        for (const ordinal of [1, 2]) {
          const runId = RunId.make(`run:custody:${threadId}:${ordinal}`);
          events.push(
            runEvent(
              `event:custody:${threadId}:run:${ordinal}`,
              "run.created",
              makeRun(threadId, runId, start, { ordinal, status: "completed" }),
            ),
            turnItemUpdatedEvent(
              `event:custody:${threadId}:item:${ordinal}`,
              makeDynamicToolItem(
                threadId,
                TurnItemId.make(`custody/${threadId}/${ordinal}`),
                start,
                {
                  runId,
                  ordinal,
                },
              ),
            ),
          );
        }
        const compactionRunId = RunId.make(`run:custody:${threadId}:compaction`);
        const {
          toolName: _toolName,
          input: _input,
          output: _output,
          type: _type,
          ...compactionBase
        } = makeDynamicToolItem(
          threadId,
          TurnItemId.make(`custody/${threadId}/compaction`),
          start,
          { runId: compactionRunId, ordinal: 3 },
        );
        events.push(
          runEvent(
            `event:custody:${threadId}:run:compaction`,
            "run.created",
            makeRun(threadId, compactionRunId, start, { ordinal: 3, status: "completed" }),
          ),
          turnItemUpdatedEvent(`event:custody:${threadId}:compaction`, {
            ...compactionBase,
            type: "compaction",
            driver: TEST_PROVIDER_DRIVER,
          } as OrchestrationV2TurnItem),
        );
      }
      yield* ingest(events);
      yield* sql`
        UPDATE orchestration_v2_projection_threads
        SET payload_json = '{not valid json'
        WHERE thread_id = ${damagedId}
      `;
      yield* TestClock.adjust("8 days");

      const policy = {
        ...DEFAULT_ACTIVE_STEP_RETENTION_POLICY,
        retainedRuns: 1,
        stepRetentionDays: 1,
        compactedStepDays: 3,
        protectedThreadIds: [protectedThreadId],
        protectedProjectIds: [protectedProjectId],
      };
      const first = yield* maintenance.pruneSteps({
        includeActiveThreads: true,
        activeThreadPolicy: policy,
      });
      assert.equal(first.deletedStepCount, 2);
      assert.notInclude(yield* itemIds(normalId), `custody/${normalId}/1`);
      assert.notInclude(yield* itemIds(normalId), `custody/${normalId}/2`);
      for (const preserved of [
        archivedId,
        pinnedId,
        damagedId,
        protectedThreadId,
        protectedProjectThreadId,
      ]) {
        const ids = yield* itemIds(preserved).pipe(Effect.orElseSucceed(() => null));
        if (ids !== null) {
          assert.include(ids, `custody/${preserved}/1`);
          assert.include(ids, `custody/${preserved}/2`);
        } else {
          const rows = yield* sql<{ readonly count: number }>`
            SELECT COUNT(*) AS count FROM orchestration_v2_projection_turn_items
            WHERE thread_id = ${preserved}
              AND turn_item_id IN (${`custody/${preserved}/1`}, ${`custody/${preserved}/2`})
          `;
          assert.equal(rows[0]?.count, 2);
        }
      }

      // Disabling archived and pinned protection explicitly allows pruning those threads.
      const second = yield* maintenance.pruneSteps({
        includeActiveThreads: true,
        activeThreadPolicy: {
          ...policy,
          protectArchivedThreads: false,
          protectPinnedThreads: false,
        },
      });
      assert.equal(second.deletedStepCount, 4);
      assert.notInclude(yield* itemIds(archivedId), `custody/${archivedId}/1`);
      assert.notInclude(yield* itemIds(pinnedId), `custody/${pinnedId}/1`);
      assert.include(yield* itemIds(protectedThreadId), `custody/${protectedThreadId}/1`);
      assert.include(
        yield* itemIds(protectedProjectThreadId),
        `custody/${protectedProjectThreadId}/1`,
      );
      const damagedAfter = yield* sql<{ readonly count: number }>`
        SELECT COUNT(*) AS count FROM orchestration_v2_projection_turn_items
        WHERE thread_id = ${damagedId}
          AND turn_item_id IN (${`custody/${damagedId}/1`}, ${`custody/${damagedId}/2`})
      `;
      assert.equal(damagedAfter[0]?.count, 2);
    }).pipe(Effect.provide(layerTest)),
);

it.effect.each(["archive", "pin"] as const)(
  "re-checks concurrent %s inside write transaction during active-thread pruning",
  (mutation) =>
    Effect.gen(function* () {
      const sql = yield* SqlClient.SqlClient;
      const start = yield* DateTime.now;
      const threadId = ThreadId.make(`thread:race-${mutation}`);
      const runId = RunId.make(`run:race-${mutation}:1`);
      const candidateId = TurnItemId.make(`race/${mutation}/1`);
      const {
        toolName: _toolName,
        input: _input,
        output: _output,
        type: _type,
        ...compactionBase
      } = makeDynamicToolItem(threadId, TurnItemId.make(`race/${mutation}/compaction`), start, {
        runId,
        ordinal: 2,
      });
      yield* ingest([
        threadCreatedEvent(`event:race:${mutation}:thread`, makeFixtureThread(threadId, start)),
        runEvent(
          `event:race:${mutation}:run`,
          "run.created",
          makeRun(threadId, runId, start, { ordinal: 1, status: "completed" }),
        ),
        turnItemUpdatedEvent(
          `event:race:${mutation}:item`,
          makeDynamicToolItem(threadId, candidateId, start, { runId, ordinal: 1 }),
        ),
        turnItemUpdatedEvent(`event:race:${mutation}:compaction`, {
          ...compactionBase,
          type: "compaction",
          driver: TEST_PROVIDER_DRIVER,
        } as OrchestrationV2TurnItem),
      ]);
      yield* TestClock.adjust("8 days");
      const now = yield* DateTime.now;
      const nowIso = DateTime.formatIso(now);

      let pageCalls = 0;
      const betweenPages = Effect.gen(function* () {
        pageCalls += 1;
        if (pageCalls !== 2) return;
        if (mutation === "archive") {
          yield* sql`
            UPDATE orchestration_v2_projection_threads
            SET archived_at = ${nowIso}
            WHERE thread_id = ${threadId}
          `;
        } else {
          yield* sql`
            UPDATE orchestration_v2_projection_threads
            SET payload_json = json_set(payload_json, '$.pinnedAt', ${nowIso})
            WHERE thread_id = ${threadId}
          `;
        }
      }).pipe(Effect.orDie);

      const deleted = yield* StepRetention.makeStepRetention(sql).deleteActiveThreadSteps(
        now,
        betweenPages,
        DEFAULT_ACTIVE_STEP_RETENTION_POLICY,
      );
      assert.isAtLeast(pageCalls, 2);
      assert.equal(deleted, 0);
      assert.include(yield* itemIds(threadId), candidateId);
    }).pipe(Effect.provide(layerTest)),
);

it.effect(
  "applies custody protections across idle pruning and compacted output expiration and skips all pruning on invalid policy",
  () =>
    Effect.gen(function* () {
      const sql = yield* SqlClient.SqlClient;
      const maintenance = yield* ProjectionMaintenance.ProjectionMaintenanceV2;
      const start = yield* DateTime.now;
      const archivedId = ThreadId.make("thread:idle-custody-archived");
      const pinnedId = ThreadId.make("thread:idle-custody-pinned");
      const damagedId = ThreadId.make("thread:idle-custody-damaged");
      const protectedThreadId = ThreadId.make("thread:idle-custody-thread");
      const protectedProjectThreadId = ThreadId.make("thread:idle-custody-project");
      const protectedProjectId = ProjectId.make("project:idle-custody-protected");
      const normalId = ThreadId.make("thread:idle-custody-normal");
      const bigOutput = "z".repeat(8 * 1024);

      const threadConfigs: ReadonlyArray<readonly [ThreadId, Partial<OrchestrationV2AppThread>]> = [
        [archivedId, { archivedAt: start }],
        [pinnedId, { pinnedAt: start }],
        [damagedId, {}],
        [protectedThreadId, {}],
        [protectedProjectThreadId, { projectId: protectedProjectId }],
        [normalId, { projectId: ProjectId.make("project:idle-custody-normal") }],
      ];
      const events: Array<OrchestrationV2DomainEvent> = [];
      for (const [threadId, overrides] of threadConfigs) {
        const {
          toolName: _toolName,
          input: _input,
          output: _output,
          type: _type,
          ...compactionBase
        } = makeDynamicToolItem(threadId, TurnItemId.make(`idle-custody/${threadId}/c`), start, {
          ordinal: 2,
        });
        events.push(
          threadCreatedEvent(
            `event:idle-custody:${threadId}:thread`,
            makeFixtureThread(threadId, start, overrides),
          ),
          turnItemUpdatedEvent(
            `event:idle-custody:${threadId}:tool`,
            makeDynamicToolItem(threadId, TurnItemId.make(`idle-custody/${threadId}/tool`), start, {
              ordinal: 1,
              output: bigOutput,
            }),
          ),
          turnItemUpdatedEvent(`event:idle-custody:${threadId}:compaction`, {
            ...compactionBase,
            type: "compaction",
            driver: TEST_PROVIDER_DRIVER,
          } as OrchestrationV2TurnItem),
        );
      }
      yield* ingest(events);
      yield* sql`
        UPDATE orchestration_v2_projection_threads
        SET payload_json = '{broken'
        WHERE thread_id = ${damagedId}
      `;
      yield* TestClock.adjust("31 days");

      const policy = {
        ...DEFAULT_ACTIVE_STEP_RETENTION_POLICY,
        protectedThreadIds: [protectedThreadId],
        protectedProjectIds: [protectedProjectId],
      };

      // Invalid policy passed to pruneSteps skips idle, active, output expiration, and node deletion.
      const skipped = yield* maintenance.pruneSteps({
        includeActiveThreads: false,
        activeThreadPolicy: { ...policy, compactedStepDays: 2 },
      });
      assert.deepStrictEqual(skipped, {
        deletedStepCount: 0,
        expiredOutputCount: 0,
        deletedNodeCount: 0,
      });

      const result = yield* maintenance.pruneSteps({
        includeActiveThreads: false,
        activeThreadPolicy: policy,
      });
      assert.equal(result.deletedStepCount, 1);
      assert.equal(result.expiredOutputCount, 0);
      assert.notInclude(yield* itemIds(normalId), `idle-custody/${normalId}/tool`);

      for (const preserved of [
        archivedId,
        pinnedId,
        damagedId,
        protectedThreadId,
        protectedProjectThreadId,
      ]) {
        const rows = yield* sql<{ readonly count: number; readonly bytes: number }>`
          SELECT COUNT(*) AS count, COALESCE(MAX(octet_length(payload_json)), 0) AS bytes
          FROM orchestration_v2_projection_turn_items
          WHERE thread_id = ${preserved}
            AND turn_item_id = ${`idle-custody/${preserved}/tool`}
        `;
        assert.equal(rows[0]?.count, 1);
        assert.isAbove(rows[0]?.bytes ?? 0, 8 * 1024);
        const marks = yield* sql<{ readonly count: number }>`
          SELECT COUNT(*) AS count FROM orchestration_v2_projection_metadata
          WHERE projection_name = ${StepRetention.expiredOutputMark(preserved)}
        `;
        assert.equal(marks[0]?.count, 0);
      }

      // Now verify compacted output expiration obeys custody lists on a non-deleted failed step.
      const expireProtectedId = ThreadId.make("thread:expire-custody-protected");
      const expireNormalId = ThreadId.make("thread:expire-custody-normal");
      const expireStart = yield* DateTime.now;
      const expireEvents: Array<OrchestrationV2DomainEvent> = [];
      for (const threadId of [expireProtectedId, expireNormalId]) {
        const {
          toolName: _toolName,
          input: _input,
          output: _output,
          type: _type,
          ...compactionBase
        } = makeDynamicToolItem(threadId, TurnItemId.make(`exp/${threadId}/c`), expireStart, {
          ordinal: 2,
        });
        expireEvents.push(
          threadCreatedEvent(
            `event:exp:${threadId}:thread`,
            makeFixtureThread(threadId, expireStart),
          ),
          turnItemUpdatedEvent(
            `event:exp:${threadId}:tool`,
            makeDynamicToolItem(threadId, TurnItemId.make(`exp/${threadId}/tool`), expireStart, {
              ordinal: 1,
              output: bigOutput,
            }),
          ),
          turnItemUpdatedEvent(`event:exp:${threadId}:compaction`, {
            ...compactionBase,
            type: "compaction",
            driver: TEST_PROVIDER_DRIVER,
          } as OrchestrationV2TurnItem),
        );
      }
      yield* ingest(expireEvents);
      yield* TestClock.adjust("3 days");

      const expired = yield* maintenance.pruneSteps({
        includeActiveThreads: false,
        activeThreadPolicy: {
          ...DEFAULT_ACTIVE_STEP_RETENTION_POLICY,
          protectedThreadIds: [expireProtectedId],
        },
      });
      assert.equal(expired.expiredOutputCount, 1);
      const protectedRows = yield* sql<{ readonly bytes: number }>`
        SELECT octet_length(payload_json) AS bytes
        FROM orchestration_v2_projection_turn_items
        WHERE turn_item_id = ${`exp/${expireProtectedId}/tool`}
      `;
      assert.isAbove(protectedRows[0]?.bytes ?? 0, 8 * 1024);
      const protectedMarks = yield* sql<{ readonly count: number }>`
        SELECT COUNT(*) AS count FROM orchestration_v2_projection_metadata
        WHERE projection_name = ${StepRetention.expiredOutputMark(expireProtectedId)}
      `;
      assert.equal(protectedMarks[0]?.count, 0);
      const normalMarks = yield* sql<{ readonly count: number }>`
        SELECT COUNT(*) AS count FROM orchestration_v2_projection_metadata
        WHERE projection_name = ${StepRetention.expiredOutputMark(expireNormalId)}
      `;
      assert.equal(normalMarks[0]?.count, 1);
    }).pipe(Effect.provide(layerTest)),
);

it.effect.each(["archive", "pin"] as const)(
  "re-checks concurrent %s inside idle deletion and compacted output expiration write transactions",
  (mutation) =>
    Effect.gen(function* () {
      const sql = yield* SqlClient.SqlClient;
      const start = yield* DateTime.now;
      const idleThreadId = ThreadId.make(`thread:idle-race-${mutation}`);
      const expireThreadId = ThreadId.make(`thread:expire-race-${mutation}`);
      const bigOutput = "q".repeat(8 * 1024);
      const {
        toolName: _toolName,
        input: _input,
        output: _output,
        type: _type,
        ...compactionBase
      } = makeDynamicToolItem(expireThreadId, TurnItemId.make(`exprace/${mutation}/c`), start, {
        ordinal: 2,
      });
      yield* ingest([
        threadCreatedEvent(
          `event:idlerace:${mutation}:thread`,
          makeFixtureThread(idleThreadId, start),
        ),
        turnItemUpdatedEvent(
          `event:idlerace:${mutation}:item`,
          makeDynamicToolItem(idleThreadId, TurnItemId.make(`idlerace/${mutation}/1`), start, {
            ordinal: 1,
          }),
        ),
      ]);
      yield* TestClock.adjust("31 days");
      const now = yield* DateTime.now;
      const nowIso = DateTime.formatIso(now);

      const mutate = (threadId: ThreadId) =>
        mutation === "archive"
          ? sql`
              UPDATE orchestration_v2_projection_threads
              SET archived_at = ${nowIso}
              WHERE thread_id = ${threadId}
            `
          : sql`
              UPDATE orchestration_v2_projection_threads
              SET payload_json = json_set(payload_json, '$.pinnedAt', ${nowIso})
              WHERE thread_id = ${threadId}
            `;

      let idlePages = 0;
      const deleted = yield* StepRetention.makeStepRetention(sql).deleteIdleSteps(
        now,
        Effect.gen(function* () {
          idlePages += 1;
          if (idlePages === 1) yield* mutate(idleThreadId);
        }).pipe(Effect.orDie),
        DEFAULT_ACTIVE_STEP_RETENTION_POLICY,
      );
      assert.equal(deleted, 0);
      assert.include(yield* itemIds(idleThreadId), `idlerace/${mutation}/1`);

      yield* ingest([
        threadCreatedEvent(
          `event:exprace:${mutation}:thread`,
          makeFixtureThread(expireThreadId, start),
        ),
        turnItemUpdatedEvent(
          `event:exprace:${mutation}:item`,
          makeDynamicToolItem(expireThreadId, TurnItemId.make(`exprace/${mutation}/1`), start, {
            ordinal: 1,
            output: bigOutput,
          }),
        ),
        turnItemUpdatedEvent(`event:exprace:${mutation}:compaction`, {
          ...compactionBase,
          type: "compaction",
          driver: TEST_PROVIDER_DRIVER,
        } as OrchestrationV2TurnItem),
      ]);

      let expirePages = 0;
      const expired = yield* StepRetention.makeStepRetention(sql).expireCompactedOutput(
        now,
        Effect.gen(function* () {
          expirePages += 1;
          if (expirePages === 1) yield* mutate(expireThreadId);
        }).pipe(Effect.orDie),
        DEFAULT_ACTIVE_STEP_RETENTION_POLICY,
      );
      assert.equal(expired, 0);
      const rows = yield* sql<{ readonly bytes: number }>`
        SELECT octet_length(payload_json) AS bytes
        FROM orchestration_v2_projection_turn_items
        WHERE turn_item_id = ${`exprace/${mutation}/1`}
      `;
      assert.isAbove(rows[0]?.bytes ?? 0, 8 * 1024);
      const marks = yield* sql<{ readonly count: number }>`
        SELECT COUNT(*) AS count FROM orchestration_v2_projection_metadata
        WHERE projection_name = ${StepRetention.expiredOutputMark(expireThreadId)}
      `;
      assert.equal(marks[0]?.count, 0);
    }).pipe(Effect.provide(layerTest)),
);
