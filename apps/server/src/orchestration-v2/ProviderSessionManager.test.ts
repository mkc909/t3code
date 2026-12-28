import * as NetAddress from "effect/net/NetAddress";
import * as NodeCrypto from "@effect/platform-node/NodeCrypto";
import * as NodeServices from "@effect/platform-node/NodeServices";
import { assert, it } from "@effect/vitest";
import { AgentScope } from "@t3tools/shared/AgentScope";
import {
  EnvironmentId,
  MessageId,
  type ModelSelection,
  type OrchestrationV2AppThread,
  type OrchestrationV2DomainEvent,
  type OrchestrationV2PromptSuggestion,
  type OrchestrationV2ProviderCapabilities,
  type OrchestrationV2ProviderSession,
  type OrchestrationV2ProviderThread,
  type OrchestrationV2RestartCancelledBackgroundWork,
  type OrchestrationV2TurnItem,
  type Project,
  ProjectId,
  ProviderDriverKind,
  ProviderInstanceId,
  type ProviderSessionId,
  RunId,
  ThreadId,
  TurnItemId,
} from "@t3tools/contracts";
import * as Cause from "effect/Cause";
import * as DateTime from "effect/DateTime";
import * as Deferred from "effect/Deferred";
import * as Effect from "effect/Effect";
import * as Exit from "effect/Exit";
import * as Fiber from "effect/Fiber";
import * as FileSystem from "effect/FileSystem";
import * as Layer from "effect/Layer";
import * as Logger from "effect/Logger";
import * as Option from "effect/Option";
import * as Queue from "effect/Queue";
import * as Ref from "effect/Ref";
import * as Stream from "effect/Stream";
import { TestClock } from "effect/testing";
import { HttpServer } from "effect/http";

import { ProviderWorkspaceMissingError } from "../provider/Errors.ts";
import * as ServerEnvironment from "../environment/ServerEnvironment.ts";
import * as ProjectService from "../project/ProjectService.ts";
import * as McpProviderSession from "@t3tools/provider-core/server/mcpSession";
import * as McpProviderSessions from "@t3tools/provider-core/server/McpProviderSessions";
import * as McpSessionRegistry from "../mcp/McpSessionRegistry.ts";
import * as SqlitePersistence from "../persistence/Sqlite.ts";
import * as ServerSettings from "../serverSettings.ts";
import {
  CodexProviderCapabilitiesV2,
  normalizeCodexThreadLoadModelSelection,
} from "./Adapters/CodexAdapterV2.ts";
import * as EffectOutbox from "./EffectOutbox.ts";
import * as EventSink from "./EventSink.ts";
import * as EventStore from "./EventStore.ts";
import * as IdAllocator from "@t3tools/provider-core/server/IdAllocator";
import * as ProjectionStore from "./ProjectionStore.ts";
import * as ProviderAdapterRegistry from "./ProviderAdapterRegistry.ts";
import * as ProviderEventIngestor from "./ProviderEventIngestor.ts";
import * as ProviderInstallationGate from "../provider/ProviderInstallationGate.ts";
import * as ProviderInstanceRegistry from "../provider/ProviderInstanceRegistry.ts";
import * as GitVcsDriver from "../vcs/GitVcsDriver.ts";
import * as ThreadCommandExecutor from "./ThreadCommandExecutor.ts";
import * as ProviderSessionManager from "./ProviderSessionManager.ts";
import * as CommandOutputHub from "./CommandOutputHub.ts";
import * as ProviderAdapter from "@t3tools/provider-core/server/ProviderAdapter";
import {
  makeProviderFailure,
  makeProviderRetryTurnItem,
} from "@t3tools/provider-core/server/failure";

const layerTestDatabase = SqlitePersistence.layerMemory;
const layerTestStores = Layer.merge(EventStore.layer, ProjectionStore.layer).pipe(
  Layer.provide(layerTestDatabase),
);
const layerTestEventSink = EventSink.layer.pipe(
  Layer.provide(Layer.mergeAll(layerTestStores, layerTestDatabase)),
);
const layerFailingReleaseEventSink = Layer.effect(
  EventSink.EventSinkV2,
  Effect.gen(function* () {
    const delegate = yield* EventSink.EventSinkV2;
    return EventSink.EventSinkV2.of({
      ...delegate,
      write: (input) =>
        input.events.some(
          (event) =>
            event.type === "provider-session.updated" &&
            (event.payload.status === "stopped" || event.payload.status === "error"),
        )
          ? Effect.fail(new EventSink.EventSinkWriteError({ eventCount: input.events.length }))
          : delegate.write(input),
    });
  }),
).pipe(Layer.provide(layerTestEventSink));

interface FlakyReleaseWrites {
  readonly failing: Ref.Ref<"none" | "session" | "session-and-requests">;
  readonly failures: Queue.Queue<void>;
  readonly pauseRequestWrites?: {
    readonly paused: Deferred.Deferred<void>;
    readonly resume: Deferred.Deferred<void>;
  };
}

const layerFlakyReleaseEventSink = (flaky: FlakyReleaseWrites) =>
  Layer.effect(
    EventSink.EventSinkV2,
    Effect.gen(function* () {
      const delegate = yield* EventSink.EventSinkV2;
      return EventSink.EventSinkV2.of({
        ...delegate,
        write: (input) =>
          Effect.gen(function* () {
            const failing = yield* Ref.get(flaky.failing);
            const fails = input.events.some(
              (event) =>
                (failing !== "none" &&
                  event.type === "provider-session.updated" &&
                  (event.payload.status === "stopped" || event.payload.status === "error")) ||
                (failing === "session-and-requests" && event.type === "runtime-request.updated"),
            );
            const pause = flaky.pauseRequestWrites;
            if (
              pause !== undefined &&
              input.events.some((event) => event.type === "runtime-request.updated")
            ) {
              yield* Deferred.succeed(pause.paused, undefined);
              yield* Deferred.await(pause.resume);
            }
            if (!fails) return yield* delegate.write(input);
            yield* Queue.offer(flaky.failures, undefined);
            return yield* Effect.die(new Error("simulated commit failure"));
          }),
      });
    }),
  ).pipe(Layer.provide(layerTestEventSink));

const layerPausingAttachEventSink = (pause: {
  readonly armed: Ref.Ref<boolean>;
  readonly paused: Deferred.Deferred<void>;
}) =>
  Layer.effect(
    EventSink.EventSinkV2,
    Effect.gen(function* () {
      const delegate = yield* EventSink.EventSinkV2;
      return EventSink.EventSinkV2.of({
        ...delegate,
        write: (input) =>
          Effect.gen(function* () {
            const attach = input.events.some((event) => event.type === "provider-session.attached");
            if (attach && (yield* Ref.getAndSet(pause.armed, false))) {
              yield* Deferred.succeed(pause.paused, undefined);
              return yield* Effect.never;
            }
            return yield* delegate.write(input);
          }),
      });
    }),
  ).pipe(Layer.provide(layerTestEventSink));

const layerReleaseRecordedEventSink = (recorded: Deferred.Deferred<void>) =>
  Layer.effect(
    EventSink.EventSinkV2,
    Effect.gen(function* () {
      const delegate = yield* EventSink.EventSinkV2;
      return EventSink.EventSinkV2.of({
        ...delegate,
        write: (input) =>
          delegate
            .write(input)
            .pipe(
              Effect.tap(() =>
                input.events.some(
                  (event) =>
                    event.type === "provider-session.updated" &&
                    (event.payload.status === "stopped" || event.payload.status === "error"),
                )
                  ? Deferred.succeed(recorded, undefined)
                  : Effect.void,
              ),
            ),
      });
    }),
  ).pipe(Layer.provide(layerTestEventSink));

const layerBeforeUnchangedWriteEventSink = (
  before: Ref.Ref<Effect.Effect<void>>,
  // One effect runs before each turn-item write, in order.
  beforeTurnItems: Ref.Ref<ReadonlyArray<Effect.Effect<void>>> | undefined,
) =>
  Layer.effect(
    EventSink.EventSinkV2,
    Effect.gen(function* () {
      const delegate = yield* EventSink.EventSinkV2;
      return EventSink.EventSinkV2.of({
        ...delegate,
        writeIfProviderThreadUnchanged: (input) =>
          Ref.getAndSet(before, Effect.void).pipe(
            Effect.flatten,
            Effect.andThen(delegate.writeIfProviderThreadUnchanged(input)),
          ),
        writeIfTurnItemUnchanged: (input) =>
          (beforeTurnItems === undefined
            ? Effect.void
            : Ref.modify(beforeTurnItems, ([next, ...rest]) => [next ?? Effect.void, rest]).pipe(
                Effect.flatten,
              )
          ).pipe(Effect.andThen(delegate.writeIfTurnItemUnchanged(input))),
      });
    }),
  ).pipe(Layer.provide(layerTestEventSink));

const CodexCapabilities: OrchestrationV2ProviderCapabilities = CodexProviderCapabilitiesV2;
const ExclusiveCapabilities: OrchestrationV2ProviderCapabilities = {
  ...CodexCapabilities,
  sessions: {
    ...CodexCapabilities.sessions,
    supportsMultipleProviderThreadsPerSession: false,
  },
};

interface TestProviderRuntimeState {
  readonly openCount: number;
  readonly closeCount: number;
  readonly interruptCount: number;
  readonly resumeCount: number;
  readonly unloadedNativeThreadIds: ReadonlyArray<string>;
  readonly eventQueues: ReadonlyMap<
    string,
    Queue.Queue<ProviderAdapter.ProviderAdapterV2Event, Cause.Done>
  >;
}

const emptyState: TestProviderRuntimeState = {
  openCount: 0,
  closeCount: 0,
  interruptCount: 0,
  resumeCount: 0,
  unloadedNativeThreadIds: [],
  eventQueues: new Map(),
};

const modelSelection = {
  instanceId: ProviderInstanceId.make("codex"),
  model: "gpt-5.4",
} satisfies ModelSelection;
const CODEX_DRIVER = ProviderDriverKind.make("codex");

const runtimePolicy = {
  runtimeMode: "full-access",
  interactionMode: "default",
  cwd: process.cwd(),
} satisfies ProviderAdapter.ProviderAdapterV2RuntimePolicy;

function makeProviderSession(input: {
  readonly providerSessionId: ProviderSessionId;
  readonly now: DateTime.Utc;
  readonly capabilities?: OrchestrationV2ProviderCapabilities;
}): OrchestrationV2ProviderSession {
  return {
    id: input.providerSessionId,
    driver: CODEX_DRIVER,
    providerInstanceId: modelSelection.instanceId,
    status: "ready",
    cwd: process.cwd(),
    model: "gpt-5.4",
    capabilities: input.capabilities ?? CodexCapabilities,
    createdAt: input.now,
    updatedAt: input.now,
    lastError: null,
  };
}

function makeThreadCreatedEvent(input: {
  readonly idAllocator: IdAllocator.IdAllocatorV2["Service"];
  readonly threadId: ThreadId;
  readonly now: DateTime.Utc;
  readonly projectId?: ProjectId;
  readonly delegatedBy?: ThreadId;
}) {
  return Effect.gen(function* () {
    const projectId =
      input.projectId ??
      (yield* input.idAllocator.allocate.project({
        fixtureName: "provider-session-manager",
      }));
    const providerThreadId = input.idAllocator.derive.providerThread({
      driver: CODEX_DRIVER,
      nativeThreadId: "native-thread",
    });
    const thread: OrchestrationV2AppThread = {
      createdBy: "user",
      creationSource: "web",
      id: input.threadId,
      projectId,
      title: "Provider session manager",
      providerInstanceId: modelSelection.instanceId,
      modelSelection,
      runtimeMode: "full-access",
      interactionMode: "default",
      branch: null,
      worktreePath: null,
      activeProviderThreadId: providerThreadId,
      lineage:
        input.delegatedBy === undefined
          ? { parentThreadId: null, relationshipToParent: null, rootThreadId: input.threadId }
          : {
              parentThreadId: input.delegatedBy,
              relationshipToParent: "subagent",
              rootThreadId: input.delegatedBy,
            },
      forkedFrom: null,
      createdAt: input.now,
      updatedAt: input.now,
      archivedAt: null,
      settledOverride: null,
      settledAt: null,
      lastVisitedAt: null,
      deletedAt: null,
    };
    return {
      id: yield* input.idAllocator.allocate.event({ threadId: input.threadId }),
      type: "thread.created" as const,
      threadId: input.threadId,
      occurredAt: input.now,
      payload: thread,
    };
  });
}

function makeProviderThread(input: {
  readonly idAllocator: IdAllocator.IdAllocatorV2["Service"];
  readonly threadId: ThreadId;
  readonly providerSessionId: ProviderSessionId;
  readonly now: DateTime.Utc;
  readonly nativeThreadId?: string;
}): OrchestrationV2ProviderThread {
  const nativeThreadId = input.nativeThreadId ?? "native-thread";
  return {
    id: input.idAllocator.derive.providerThread({
      driver: CODEX_DRIVER,
      nativeThreadId,
    }),
    driver: CODEX_DRIVER,
    providerInstanceId: modelSelection.instanceId,
    providerSessionId: input.providerSessionId,
    appThreadId: input.threadId,
    ownerNodeId: null,
    nativeThreadRef: {
      driver: CODEX_DRIVER,
      nativeId: nativeThreadId,
      strength: "strong",
    },
    nativeConversationHeadRef: null,
    status: "idle",
    firstRunOrdinal: null,
    lastRunOrdinal: null,
    handoffIds: [],
    forkedFrom: null,
    createdAt: input.now,
    updatedAt: input.now,
  };
}

// A Codex native subagent's provider thread is owned by its child app thread
// but reachable from the parent's projection through the subagent record.
const makeNativeChildFixture = Effect.fnUntraced(function* () {
  const idAllocator = yield* IdAllocator.IdAllocatorV2;
  const eventSink = yield* EventSink.EventSinkV2;
  const manager = yield* ProviderSessionManager.ProviderSessionManagerV2;
  const now = yield* DateTime.now;
  const parentThreadId = ThreadId.make("native-parent");
  const childThreadId = ThreadId.make("native-child");
  const providerSessionId = idAllocator.derive.providerSession({
    providerInstanceId: modelSelection.instanceId,
  });
  const childThreadEvent = yield* makeThreadCreatedEvent({
    idAllocator,
    threadId: childThreadId,
    now,
  });
  const childProviderThread = makeProviderThread({
    idAllocator,
    threadId: childThreadId,
    providerSessionId,
    nativeThreadId: "native-child-thread",
    now,
  });
  const parentRunId = idAllocator.derive.run({ threadId: parentThreadId, ordinal: 1 });
  yield* eventSink.write({
    events: [
      yield* makeThreadCreatedEvent({ idAllocator, threadId: parentThreadId, now }),
      {
        ...childThreadEvent,
        payload: {
          ...childThreadEvent.payload,
          createdBy: "agent",
          creationSource: "provider",
          activeProviderThreadId: null,
          lineage: {
            parentThreadId,
            relationshipToParent: "subagent",
            rootThreadId: parentThreadId,
          },
        },
      },
      {
        id: yield* idAllocator.allocate.event({ threadId: childThreadId }),
        type: "provider-thread.updated",
        threadId: childThreadId,
        occurredAt: now,
        payload: childProviderThread,
      },
      {
        id: yield* idAllocator.allocate.event({ threadId: parentThreadId }),
        type: "subagent.updated",
        threadId: parentThreadId,
        occurredAt: now,
        payload: {
          id: idAllocator.derive.nodeFromProviderItem({
            driver: CODEX_DRIVER,
            nativeItemId: "native-child-task",
          }),
          threadId: parentThreadId,
          runId: parentRunId,
          parentNodeId: idAllocator.derive.rootNode({ runId: parentRunId }),
          origin: "provider_native",
          createdBy: "agent",
          driver: CODEX_DRIVER,
          providerInstanceId: modelSelection.instanceId,
          providerThreadId: childProviderThread.id,
          childThreadId,
          nativeTaskRef: {
            driver: CODEX_DRIVER,
            nativeId: "native-child-task",
            strength: "strong",
          },
          prompt: "Reply READY",
          title: "Native child",
          model: null,
          status: "completed",
          result: "READY",
          startedAt: now,
          completedAt: now,
          updatedAt: now,
        },
      },
    ],
  });
  const parent = { threadId: parentThreadId, providerSessionId };
  const runtime = yield* manager.open({ ...parent, modelSelection, runtimePolicy });
  const resumeChild = runtime.resumeThread({
    providerThread: childProviderThread,
    threadId: childThreadId,
    modelSelection,
    runtimePolicy,
  });
  return { manager, parent, resumeChild };
});

function unimplemented(detail: string) {
  return Effect.fail(
    new ProviderAdapter.ProviderAdapterProtocolError({
      driver: CODEX_DRIVER,
      detail,
    }),
  );
}

const makeProviderAdapter = Effect.fnUntraced(function* (
  state: Ref.Ref<TestProviderRuntimeState>,
  options: {
    readonly failEventStream?: boolean;
    readonly normalizeThreadLoadModelSelection?: (selection: ModelSelection) => ModelSelection;
    readonly capabilities?: OrchestrationV2ProviderCapabilities;
    readonly extensionStatuses?: OrchestrationV2ProviderSession["extensionStatuses"];
    readonly mcpConfigs?: Ref.Ref<
      ReadonlyArray<McpProviderSession.McpProviderSessionConfig | undefined>
    >;
    readonly beforeOpen?: (input: {
      readonly providerSessionId: ProviderSessionId;
      readonly initialProviderItemIdentityVersion?: 2;
    }) => Effect.Effect<void>;
    readonly hasPendingBackgroundWork?: Effect.Effect<boolean>;
    readonly hasPendingBackgroundWorkForThread?:
      | Effect.Effect<boolean>
      | ((providerThread: OrchestrationV2ProviderThread) => Effect.Effect<boolean>);
    readonly backgroundTasksEndWithProcess?: boolean;
    readonly hangSessionScopeClose?: boolean;
    readonly startTurn?: Effect.Effect<void, ProviderAdapter.ProviderAdapterProtocolError>;
    readonly interruptTurn?: Effect.Effect<void>;
    readonly beforeUnload?: Effect.Effect<void>;
    readonly beforeClose?: (
      openIndex: number,
      providerSessionId: ProviderSessionId,
    ) => Effect.Effect<void>;
    readonly onEventPulled?: (
      openIndex: number,
      event: ProviderAdapter.ProviderAdapterV2Event,
    ) => Effect.Effect<void>;
    readonly unloads?: Queue.Queue<string>;
    readonly archive?: Effect.Effect<void, ProviderAdapter.ProviderAdapterProtocolError>;
    readonly spawnBeforeOpen?: boolean;
    readonly scopeCloseReached?: Deferred.Deferred<void>;
    readonly eventStreamsEnded?: Queue.Queue<ProviderSessionId>;
  } = {},
) {
  const mcpSessions = yield* McpProviderSessions.McpProviderSessions;
  let nextOpenIndex = 0;
  const countClose = Effect.addFinalizer(() =>
    Ref.update(state, (current) => ({
      ...current,
      closeCount: current.closeCount + 1,
    })).pipe(
      Effect.andThen(
        options.unloads === undefined ? Effect.void : Queue.offer(options.unloads, "close"),
      ),
    ),
  );
  // Register after countClose to wedge teardown before its finalizer, matching a provider stream that never yields.
  const hangClose = Effect.addFinalizer(() =>
    (options.scopeCloseReached === undefined
      ? Effect.void
      : Deferred.succeed(options.scopeCloseReached, undefined)
    ).pipe(Effect.andThen(Effect.never)),
  );
  return ProviderAdapter.ProviderAdapterV2.of({
    instanceId: ProviderInstanceId.make("codex"),
    driver: CODEX_DRIVER,
    getCapabilities: () => Effect.succeed(options.capabilities ?? CodexCapabilities),
    planSelectionTransition: () => Effect.succeed({ type: "apply_on_next_turn" }),
    openSession: (input) =>
      Effect.gen(function* () {
        if (options.spawnBeforeOpen === true) {
          yield* countClose;
          if (options.hangSessionScopeClose === true) yield* hangClose;
        }
        if (options.mcpConfigs !== undefined && options.spawnBeforeOpen === true) {
          const mcpConfig = yield* mcpSessions.read(input.threadId);
          yield* Ref.update(options.mcpConfigs, (configs) => [...configs, mcpConfig]);
        }
        if (options.beforeOpen !== undefined) {
          yield* options.beforeOpen(input);
        }
        if (options.mcpConfigs !== undefined && options.spawnBeforeOpen !== true) {
          const mcpConfig = yield* mcpSessions.read(input.threadId);
          yield* Ref.update(options.mcpConfigs, (configs) => [...configs, mcpConfig]);
        }
        const now = yield* DateTime.now;
        const events = yield* Queue.unbounded<ProviderAdapter.ProviderAdapterV2Event, Cause.Done>();
        let session: OrchestrationV2ProviderSession = {
          ...makeProviderSession({
            providerSessionId: input.providerSessionId,
            now,
            ...(options.capabilities === undefined ? {} : { capabilities: options.capabilities }),
          }),
          ...(options.extensionStatuses === undefined
            ? {}
            : { extensionStatuses: options.extensionStatuses }),
        };
        yield* Ref.update(state, (current) => {
          const eventQueues = new Map(current.eventQueues);
          eventQueues.set(String(input.providerSessionId), events);
          return {
            ...current,
            openCount: current.openCount + 1,
            eventQueues,
          };
        });
        const openIndex = nextOpenIndex++;
        if (options.spawnBeforeOpen !== true) {
          yield* countClose;
          if (options.beforeClose !== undefined) {
            yield* Effect.addFinalizer(() =>
              options.beforeClose!(openIndex, input.providerSessionId),
            );
          }
          if (options.hangSessionScopeClose === true) yield* hangClose;
        }

        return {
          instanceId: ProviderInstanceId.make("codex"),
          driver: CODEX_DRIVER,
          providerSessionId: input.providerSessionId,
          ...(options.normalizeThreadLoadModelSelection === undefined
            ? {}
            : { normalizeThreadLoadModelSelection: options.normalizeThreadLoadModelSelection }),
          get providerSession() {
            return session;
          },
          events: options.failEventStream
            ? Stream.fail(
                new ProviderAdapter.ProviderAdapterEventStreamError({
                  driver: CODEX_DRIVER,
                  providerSessionId: input.providerSessionId,
                  cause: "process exited",
                }),
              )
            : Stream.fromQueue(events).pipe(
                Stream.tap((event) =>
                  Effect.sync(() => {
                    if (event.type === "provider_session.updated") session = event.providerSession;
                  }).pipe(
                    Effect.andThen(
                      options.onEventPulled === undefined
                        ? Effect.void
                        : options.onEventPulled(openIndex, event),
                    ),
                  ),
                ),
                Stream.ensuring(
                  options.eventStreamsEnded === undefined
                    ? Effect.void
                    : Queue.offer(options.eventStreamsEnded, input.providerSessionId),
                ),
              ),
          ...(options.backgroundTasksEndWithProcess === false
            ? {}
            : { backgroundTasksEndWithProcess: true as const }),
          ...(options.hasPendingBackgroundWork === undefined
            ? {}
            : { hasPendingBackgroundWork: options.hasPendingBackgroundWork }),
          ...(options.hasPendingBackgroundWorkForThread === undefined
            ? {}
            : {
                hasPendingBackgroundWorkForThread: (providerThread) =>
                  typeof options.hasPendingBackgroundWorkForThread === "function"
                    ? options.hasPendingBackgroundWorkForThread(providerThread)
                    : options.hasPendingBackgroundWorkForThread!,
              }),
          ensureThread: () => unimplemented("ensureThread unused in test"),
          resumeThread: (threadInput) =>
            Ref.update(state, (current) => ({
              ...current,
              resumeCount: current.resumeCount + 1,
            })).pipe(Effect.as(threadInput.providerThread)),
          startTurn: () => options.startTurn ?? Effect.void,
          resumeTurn: () => options.startTurn ?? Effect.void,
          compactThread: () => options.startTurn ?? Effect.void,
          steerTurn: () => Effect.void,
          interruptTurn: () =>
            Ref.update(state, (current) => ({
              ...current,
              interruptCount: current.interruptCount + 1,
            })).pipe(Effect.andThen(options.interruptTurn ?? Effect.void)),
          unloadThread: ({ providerThread, archive }) =>
            (options.beforeUnload ?? Effect.void).pipe(
              Effect.andThen(
                Ref.update(state, (current) => ({
                  ...current,
                  unloadedNativeThreadIds: [
                    ...current.unloadedNativeThreadIds,
                    providerThread.nativeThreadRef?.nativeId ?? "",
                  ],
                })),
              ),
              Effect.andThen(
                options.unloads === undefined
                  ? Effect.void
                  : Queue.offer(
                      options.unloads,
                      `${archive === true ? "archive" : "unload"}:${providerThread.nativeThreadRef?.nativeId}`,
                    ),
              ),
              Effect.andThen(archive === true ? (options.archive ?? Effect.void) : Effect.void),
            ),
          respondToRuntimeRequest: () => Effect.void,
          readThreadSnapshot: () => unimplemented("readThreadSnapshot unused in test"),
          rollbackThread: () => unimplemented("rollbackThread unused in test"),
          forkThread: () => unimplemented("forkThread unused in test"),
        } satisfies ProviderAdapter.ProviderAdapterV2SessionRuntime;
      }),
  });
});

function layerTest(input: {
  readonly state: Ref.Ref<TestProviderRuntimeState>;
  readonly idleTimeoutMs?: number;
  readonly maxIdlePinMs?: number;
  readonly failEventStream?: boolean;
  readonly normalizeThreadLoadModelSelection?: (selection: ModelSelection) => ModelSelection;
  readonly capabilities?: OrchestrationV2ProviderCapabilities;
  readonly extensionStatuses?: OrchestrationV2ProviderSession["extensionStatuses"];
  readonly mcpConfigs?: Ref.Ref<
    ReadonlyArray<McpProviderSession.McpProviderSessionConfig | undefined>
  >;
  readonly beforeOpen?: (input: {
    readonly providerSessionId: ProviderSessionId;
    readonly initialProviderItemIdentityVersion?: 2;
  }) => Effect.Effect<void>;
  readonly failReleaseEventWrites?: boolean;
  readonly flakyReleaseWrites?: FlakyReleaseWrites;
  readonly pauseAttachWrite?: Parameters<typeof layerPausingAttachEventSink>[0];
  readonly beforeUnchangedWrite?: Ref.Ref<Effect.Effect<void>>;
  readonly beforeTurnItemsWrite?: Ref.Ref<ReadonlyArray<Effect.Effect<void>>>;
  readonly pauseResolve?: {
    readonly armed: Ref.Ref<boolean>;
    readonly paused: Deferred.Deferred<void>;
  };
  readonly hasPendingBackgroundWork?: Effect.Effect<boolean>;
  readonly hasPendingBackgroundWorkForThread?:
    | Effect.Effect<boolean>
    | ((providerThread: OrchestrationV2ProviderThread) => Effect.Effect<boolean>);
  readonly backgroundTasksEndWithProcess?: boolean;
  readonly hangSessionScopeClose?: boolean;
  readonly startTurn?: Effect.Effect<void, ProviderAdapter.ProviderAdapterProtocolError>;
  readonly interruptTurn?: Effect.Effect<void>;
  readonly beforeUnload?: Effect.Effect<void>;
  readonly beforeClose?: (
    openIndex: number,
    providerSessionId: ProviderSessionId,
  ) => Effect.Effect<void>;
  readonly onEventPulled?: (
    openIndex: number,
    event: ProviderAdapter.ProviderAdapterV2Event,
  ) => Effect.Effect<void>;
  readonly unloads?: Queue.Queue<string>;
  readonly archive?: Effect.Effect<void, ProviderAdapter.ProviderAdapterProtocolError>;
  readonly spawnBeforeOpen?: boolean;
  readonly scopeCloseReached?: Deferred.Deferred<void>;
  readonly eventStreamsEnded?: Queue.Queue<ProviderSessionId>;
  readonly releaseRecorded?: Deferred.Deferred<void>;
  readonly serverSettingsLayer?: ReturnType<typeof ServerSettings.layerTest>;
  readonly projectServiceLayer?: Layer.Layer<ProjectService.ProjectService>;
  readonly installationGateLayer?: Layer.Layer<ProviderInstallationGate.ProviderInstallationGate>;
}) {
  const layerConfiguredEventSink =
    input.flakyReleaseWrites !== undefined
      ? layerFlakyReleaseEventSink(input.flakyReleaseWrites)
      : input.pauseAttachWrite !== undefined
        ? layerPausingAttachEventSink(input.pauseAttachWrite)
        : input.beforeUnchangedWrite !== undefined
          ? layerBeforeUnchangedWriteEventSink(
              input.beforeUnchangedWrite,
              input.beforeTurnItemsWrite,
            )
          : input.failReleaseEventWrites
            ? layerFailingReleaseEventSink
            : input.releaseRecorded !== undefined
              ? layerReleaseRecordedEventSink(input.releaseRecorded)
              : layerTestEventSink;
  const layerRegistry = Layer.unwrap(
    makeProviderAdapter(input.state, {
      failEventStream: input.failEventStream ?? false,
      ...(input.normalizeThreadLoadModelSelection === undefined
        ? {}
        : { normalizeThreadLoadModelSelection: input.normalizeThreadLoadModelSelection }),
      ...(input.capabilities === undefined ? {} : { capabilities: input.capabilities }),
      ...(input.extensionStatuses === undefined
        ? {}
        : { extensionStatuses: input.extensionStatuses }),
      ...(input.mcpConfigs === undefined ? {} : { mcpConfigs: input.mcpConfigs }),
      ...(input.beforeOpen === undefined ? {} : { beforeOpen: input.beforeOpen }),
      ...(input.hasPendingBackgroundWork === undefined
        ? {}
        : { hasPendingBackgroundWork: input.hasPendingBackgroundWork }),
      ...(input.hasPendingBackgroundWorkForThread === undefined
        ? {}
        : { hasPendingBackgroundWorkForThread: input.hasPendingBackgroundWorkForThread }),
      ...(input.backgroundTasksEndWithProcess === undefined
        ? {}
        : { backgroundTasksEndWithProcess: input.backgroundTasksEndWithProcess }),
      ...(input.hangSessionScopeClose === undefined
        ? {}
        : { hangSessionScopeClose: input.hangSessionScopeClose }),
      ...(input.startTurn === undefined ? {} : { startTurn: input.startTurn }),
      ...(input.interruptTurn === undefined ? {} : { interruptTurn: input.interruptTurn }),
      ...(input.beforeUnload === undefined ? {} : { beforeUnload: input.beforeUnload }),
      ...(input.beforeClose === undefined ? {} : { beforeClose: input.beforeClose }),
      ...(input.onEventPulled === undefined ? {} : { onEventPulled: input.onEventPulled }),
      ...(input.unloads === undefined ? {} : { unloads: input.unloads }),
      ...(input.archive === undefined ? {} : { archive: input.archive }),
      ...(input.spawnBeforeOpen === undefined ? {} : { spawnBeforeOpen: input.spawnBeforeOpen }),
      ...(input.scopeCloseReached === undefined
        ? {}
        : { scopeCloseReached: input.scopeCloseReached }),
      ...(input.eventStreamsEnded === undefined
        ? {}
        : { eventStreamsEnded: input.eventStreamsEnded }),
    }).pipe(Effect.map(ProviderAdapterRegistry.layerSingle)),
  );
  const layerConfiguredMcpRegistry =
    input.pauseResolve === undefined
      ? layerTestMcpRegistry
      : layerPausingMcpRegistry(input.pauseResolve);
  const layerProviderEventIngestorTest = ProviderEventIngestor.layer.pipe(
    Layer.provide(
      Layer.mergeAll(
        Layer.mock(ProviderInstanceRegistry.ProviderInstanceRegistry)({
          getInstance: () => Effect.undefined,
        }),
        layerConfiguredEventSink,
        IdAllocator.layer,
        layerTestStores,
        ThreadCommandExecutor.layer,
        Layer.mock(GitVcsDriver.GitVcsDriver)({
          resolveBranchName: () => Effect.succeed(null),
        }),
      ),
    ),
  );
  const layerCommandOutputHub = CommandOutputHub.layer.pipe(
    Layer.provide(Layer.merge(layerConfiguredEventSink, layerTestStores)),
  );
  return Layer.mergeAll(
    layerTestStores,
    layerConfiguredEventSink,
    layerCommandOutputHub,
    EffectOutbox.layer.pipe(Layer.provide(layerTestDatabase)),
    IdAllocator.layer,
    layerConfiguredMcpRegistry,
    McpProviderSessions.layer,
    ProviderSessionManager.layerWithOptions({
      ...(input.idleTimeoutMs === undefined ? {} : { idleTimeoutMs: input.idleTimeoutMs }),
      ...(input.maxIdlePinMs === undefined ? {} : { maxIdlePinMs: input.maxIdlePinMs }),
    }).pipe(
      Layer.provide(
        Layer.mergeAll(
          layerRegistry.pipe(Layer.provideMerge(McpProviderSessions.layer)),
          layerCommandOutputHub,
          layerConfiguredEventSink,
          IdAllocator.layer,
          layerProviderEventIngestorTest,
          layerConfiguredMcpRegistry,
          layerTestStores,
          input.installationGateLayer ?? ProviderInstallationGate.layer,
          ...(input.serverSettingsLayer === undefined ? [] : [input.serverSettingsLayer]),
          ...(input.projectServiceLayer === undefined ? [] : [input.projectServiceLayer]),
        ),
      ),
    ),
  ).pipe(Layer.provide(Layer.mergeAll(NodeServices.layer, NodeCrypto.layer)));
}

const fakeHttpServer = HttpServer.HttpServer.of({
  address: NetAddress.inetAddressFromIpStringUnsafe("127.0.0.1", 43123),
  serve: (() => Effect.void) as HttpServer.HttpServer["Service"]["serve"],
});

const fakeEnvironment = ServerEnvironment.ServerEnvironment.of({
  getEnvironmentId: Effect.succeed(EnvironmentId.make("environment-provider-session-manager")),
  getDescriptor: Effect.die("unused"),
});

const layerTestMcpRegistry = Layer.effect(
  McpSessionRegistry.McpSessionRegistry,
  McpSessionRegistry.__testing.make(),
).pipe(
  Layer.provide(Layer.succeed(HttpServer.HttpServer, fakeHttpServer)),
  Layer.provide(Layer.succeed(ServerEnvironment.ServerEnvironment, fakeEnvironment)),
  Layer.provide(Layer.mergeAll(NodeServices.layer, NodeCrypto.layer)),
);

const layerPausingMcpRegistry = (pause: {
  readonly armed: Ref.Ref<boolean>;
  readonly paused: Deferred.Deferred<void>;
}) =>
  Layer.effect(
    McpSessionRegistry.McpSessionRegistry,
    Effect.gen(function* () {
      const delegate = yield* McpSessionRegistry.McpSessionRegistry;
      return McpSessionRegistry.McpSessionRegistry.of({
        ...delegate,
        resolve: (rawToken) =>
          Ref.getAndSet(pause.armed, false).pipe(
            Effect.flatMap((armed) =>
              armed
                ? Deferred.succeed(pause.paused, undefined).pipe(Effect.andThen(Effect.never))
                : delegate.resolve(rawToken),
            ),
          ),
      });
    }),
  ).pipe(Layer.provide(layerTestMcpRegistry));

function makeBrowserAccessProject(projectId: ProjectId): Project {
  return {
    id: projectId,
    title: "Browser access project",
    workspaceRoot: process.cwd(),
    repositoryIdentity: null,
    faviconPath: null,
    projectIcon: null,
    defaultModelSelection: null,
    defaultThreadEnvMode: null,
    autoPull: false,
    scripts: [],
    createdAt: "2026-01-01T00:00:00.000Z",
    updatedAt: "2026-01-01T00:00:00.000Z",
    deletedAt: null,
  };
}

function runBrowserAccessScenario(input: {
  readonly enableAgentBrowserAccess: boolean;
  readonly projectOverride: boolean;
  readonly deviceOverride?: boolean;
  readonly enableAgentDeviceAccess?: boolean;
  readonly enableDeviceSupport?: boolean;
  readonly createThread?: boolean;
  readonly projectExists?: boolean;
  readonly delegatedBy?: ThreadId;
}) {
  return Effect.gen(function* () {
    const state = yield* Ref.make(emptyState);
    const mcpConfigs = yield* Ref.make<
      ReadonlyArray<McpProviderSession.McpProviderSessionConfig | undefined>
    >([]);
    const projectId = ProjectId.make("project-provider-session-manager-browser-access");
    const threadId = ThreadId.make("thread-provider-session-manager-browser-access");
    const layerProjectService = Layer.mock(ProjectService.ProjectService)({
      getById: (requestedProjectId) =>
        Effect.succeed(
          input.projectExists === false
            ? Option.none()
            : Option.some(makeBrowserAccessProject(requestedProjectId)),
        ),
    });

    yield* Effect.gen(function* () {
      const eventSink = yield* EventSink.EventSinkV2;
      const idAllocator = yield* IdAllocator.IdAllocatorV2;
      const manager = yield* ProviderSessionManager.ProviderSessionManagerV2;
      const now = yield* DateTime.now;
      const providerSessionId = yield* idAllocator.allocate.providerSession({
        providerInstanceId: modelSelection.instanceId,
        threadId,
      });
      if (input.createThread !== false) {
        yield* eventSink.write({
          events: [
            yield* makeThreadCreatedEvent({
              idAllocator,
              threadId,
              now,
              projectId,
              ...(input.delegatedBy === undefined ? {} : { delegatedBy: input.delegatedBy }),
            }),
          ],
        });
      }
      yield* manager
        .open({ threadId, providerSessionId, modelSelection, runtimePolicy })
        .pipe(Effect.ignore);
    }).pipe(
      Effect.provide(
        layerTest({
          state,
          idleTimeoutMs: 1_000,
          mcpConfigs,
          projectServiceLayer: layerProjectService,
          serverSettingsLayer: ServerSettings.layerTest({
            enableAgentBrowserAccess: input.enableAgentBrowserAccess,
            ...(input.enableAgentDeviceAccess === undefined
              ? {}
              : { enableAgentDeviceAccess: input.enableAgentDeviceAccess }),
            ...(input.enableDeviceSupport === undefined
              ? {}
              : { enableDeviceSupport: input.enableDeviceSupport }),
            projectSettingsOverrides: {
              [projectId]: {
                enableAgentBrowserAccess: input.projectOverride,
                ...(input.deviceOverride === undefined
                  ? {}
                  : { enableAgentDeviceAccess: input.deviceOverride }),
              },
            },
          }),
        }),
      ),
    );

    return (yield* Ref.get(mcpConfigs))[0];
  });
}

function makePendingRuntimeRequestEvents(input: {
  readonly idAllocator: IdAllocator.IdAllocatorV2["Service"];
  readonly threadId: ThreadId;
  readonly providerSessionId: ProviderSessionId;
  readonly providerThread: OrchestrationV2ProviderThread;
  readonly now: DateTime.Utc;
}) {
  return Effect.gen(function* () {
    const requestId = yield* input.idAllocator.allocate.runtimeRequest({
      driver: CODEX_DRIVER,
      nativeRequestId: "pending-approval",
    });
    const nodeId = input.idAllocator.derive.approvalNode({ requestId });
    const node = {
      id: nodeId,
      threadId: input.threadId,
      runId: null,
      parentNodeId: null,
      rootNodeId: nodeId,
      kind: "approval_request" as const,
      status: "waiting" as const,
      countsForRun: false,
      providerThreadId: input.providerThread.id,
      providerTurnId: null,
      nativeItemRef: null,
      runtimeRequestId: requestId,
      checkpointScopeId: null,
      startedAt: input.now,
      completedAt: null,
    };
    const request = {
      id: requestId,
      nodeId,
      providerTurnId: null,
      nativeRequestRef: {
        driver: CODEX_DRIVER,
        nativeId: "pending-approval",
        strength: "strong" as const,
      },
      kind: "command" as const,
      status: "pending" as const,
      responseCapability: {
        type: "live" as const,
        providerSessionId: input.providerSessionId,
      },
      createdAt: input.now,
      resolvedAt: null,
    };
    const turnItem = {
      id: input.idAllocator.derive.approvalTurnItem({ requestId }),
      threadId: input.threadId,
      runId: null,
      nodeId,
      providerThreadId: input.providerThread.id,
      providerTurnId: null,
      nativeItemRef: null,
      parentItemId: null,
      ordinal: 1,
      status: "waiting" as const,
      title: null,
      startedAt: input.now,
      completedAt: null,
      updatedAt: input.now,
      type: "approval_request" as const,
      requestId,
      requestKind: "command" as const,
    };
    const events = [
      {
        id: yield* input.idAllocator.allocate.event({
          threadId: input.threadId,
          providerSessionId: input.providerSessionId,
        }),
        type: "node.updated" as const,
        threadId: input.threadId,
        nodeId,
        driver: CODEX_DRIVER,
        occurredAt: input.now,
        payload: node,
      },
      {
        id: yield* input.idAllocator.allocate.event({
          threadId: input.threadId,
          providerSessionId: input.providerSessionId,
        }),
        type: "runtime-request.updated" as const,
        threadId: input.threadId,
        nodeId,
        driver: CODEX_DRIVER,
        occurredAt: input.now,
        payload: request,
      },
      {
        id: yield* input.idAllocator.allocate.event({
          threadId: input.threadId,
          providerSessionId: input.providerSessionId,
        }),
        type: "turn-item.updated" as const,
        threadId: input.threadId,
        nodeId,
        driver: CODEX_DRIVER,
        occurredAt: input.now,
        payload: turnItem,
      },
    ] satisfies ReadonlyArray<OrchestrationV2DomainEvent>;
    const providerEvents = [
      {
        type: "runtime_request.updated" as const,
        driver: CODEX_DRIVER,
        threadId: input.threadId,
        runtimeRequest: request,
      },
      {
        type: "node.updated" as const,
        driver: CODEX_DRIVER,
        node,
      },
      {
        type: "turn_item.updated" as const,
        driver: CODEX_DRIVER,
        turnItem,
      },
    ] satisfies ReadonlyArray<ProviderAdapter.ProviderAdapterV2Event>;
    return { events, providerEvents, requestId, nodeId };
  });
}

it.effect("ProviderSessionManagerV2 opens independent sessions concurrently", () =>
  Effect.gen(function* () {
    const state = yield* Ref.make(emptyState);
    const openStartedCount = yield* Ref.make(0);
    const firstOpenStarted = yield* Deferred.make<void>();
    const secondOpenStarted = yield* Deferred.make<void>();
    const releaseOpens = yield* Deferred.make<void>();
    const beforeOpen = () =>
      Effect.gen(function* () {
        const openNumber = yield* Ref.modify(openStartedCount, (count) => [count + 1, count + 1]);
        yield* Deferred.succeed(openNumber === 1 ? firstOpenStarted : secondOpenStarted, undefined);
        yield* Deferred.await(releaseOpens);
      });

    const effect = Effect.gen(function* () {
      const eventSink = yield* EventSink.EventSinkV2;
      const idAllocator = yield* IdAllocator.IdAllocatorV2;
      const manager = yield* ProviderSessionManager.ProviderSessionManagerV2;
      const now = yield* DateTime.now;
      const firstThreadId = ThreadId.make("thread-provider-session-manager-concurrent-a");
      const secondThreadId = ThreadId.make("thread-provider-session-manager-concurrent-b");
      const firstProviderSessionId = yield* idAllocator.allocate.providerSession({
        providerInstanceId: modelSelection.instanceId,
        threadId: firstThreadId,
      });
      const secondProviderSessionId = yield* idAllocator.allocate.providerSession({
        providerInstanceId: modelSelection.instanceId,
        threadId: secondThreadId,
      });

      yield* eventSink.write({
        events: [
          yield* makeThreadCreatedEvent({ idAllocator, threadId: firstThreadId, now }),
          yield* makeThreadCreatedEvent({ idAllocator, threadId: secondThreadId, now }),
        ],
      });
      const firstFiber = yield* manager
        .open({
          threadId: firstThreadId,
          providerSessionId: firstProviderSessionId,
          modelSelection,
          runtimePolicy,
        })
        .pipe(Effect.forkScoped);
      yield* Deferred.await(firstOpenStarted);
      const secondFiber = yield* manager
        .open({
          threadId: secondThreadId,
          providerSessionId: secondProviderSessionId,
          modelSelection,
          runtimePolicy,
        })
        .pipe(Effect.forkScoped);

      yield* Deferred.await(secondOpenStarted);
      assert.equal(yield* Ref.get(openStartedCount), 2);
      yield* Deferred.succeed(releaseOpens, undefined);
      const [firstRuntime, secondRuntime] = yield* Effect.all([
        Fiber.join(firstFiber),
        Fiber.join(secondFiber),
      ]);
      assert.notStrictEqual(firstRuntime, secondRuntime);
      assert.equal((yield* Ref.get(state)).openCount, 2);
    });

    yield* effect.pipe(
      Effect.provide(
        layerTest({
          state,
          idleTimeoutMs: 60_000,
          beforeOpen,
        }),
      ),
    );
  }),
);

it.effect("ProviderSessionManagerV2 closes every live session for a provider instance", () =>
  Effect.gen(function* () {
    const state = yield* Ref.make(emptyState);
    const eventStreamsEnded = yield* Queue.unbounded<ProviderSessionId>();
    const effect = Effect.gen(function* () {
      const eventSink = yield* EventSink.EventSinkV2;
      const idAllocator = yield* IdAllocator.IdAllocatorV2;
      const manager = yield* ProviderSessionManager.ProviderSessionManagerV2;
      const now = yield* DateTime.now;
      const firstThreadId = ThreadId.make("thread-provider-session-manager-logout-a");
      const secondThreadId = ThreadId.make("thread-provider-session-manager-logout-b");
      const firstProviderSessionId = yield* idAllocator.allocate.providerSession({
        providerInstanceId: modelSelection.instanceId,
        threadId: firstThreadId,
      });
      const secondProviderSessionId = yield* idAllocator.allocate.providerSession({
        providerInstanceId: modelSelection.instanceId,
        threadId: secondThreadId,
      });

      yield* eventSink.write({
        events: [
          yield* makeThreadCreatedEvent({ idAllocator, threadId: firstThreadId, now }),
          yield* makeThreadCreatedEvent({ idAllocator, threadId: secondThreadId, now }),
        ],
      });
      yield* manager.open({
        threadId: firstThreadId,
        providerSessionId: firstProviderSessionId,
        modelSelection,
        runtimePolicy,
      });
      yield* manager.open({
        threadId: secondThreadId,
        providerSessionId: secondProviderSessionId,
        modelSelection,
        runtimePolicy,
      });

      yield* manager.closeInstance(modelSelection.instanceId);

      assert.isTrue(Option.isNone(yield* manager.get(firstProviderSessionId)));
      assert.isTrue(Option.isNone(yield* manager.get(secondProviderSessionId)));
      assert.equal((yield* Ref.get(state)).closeCount, 2);
      // Like Codex and Claude, the fake adapter never ends its event queue; release must still stop the pump.
      const ended = [yield* Queue.take(eventStreamsEnded), yield* Queue.take(eventStreamsEnded)];
      assert.sameMembers(ended, [firstProviderSessionId, secondProviderSessionId]);
    });

    yield* effect.pipe(
      Effect.provide(
        layerTest({
          state,
          idleTimeoutMs: 60_000,
          eventStreamsEnded,
        }),
      ),
    );
  }),
);

it.effect("ProviderSessionManagerV2 opens provider sessions inside the installation gate", () =>
  Effect.gen(function* () {
    const state = yield* Ref.make(emptyState);
    const log: Array<string> = [];
    const effect = Effect.gen(function* () {
      const eventSink = yield* EventSink.EventSinkV2;
      const idAllocator = yield* IdAllocator.IdAllocatorV2;
      const manager = yield* ProviderSessionManager.ProviderSessionManagerV2;
      const threadId = ThreadId.make("thread-provider-session-manager-installation-gate");
      const providerSessionId = yield* idAllocator.allocate.providerSession({
        providerInstanceId: modelSelection.instanceId,
        threadId,
      });
      yield* eventSink.write({
        events: [
          yield* makeThreadCreatedEvent({ idAllocator, threadId, now: yield* DateTime.now }),
        ],
      });

      yield* manager.open({ threadId, providerSessionId, modelSelection, runtimePolicy });

      assert.deepStrictEqual(log, [`enter ${modelSelection.instanceId}`, "openSession", "exit"]);
    });

    yield* effect.pipe(
      Effect.provide(
        layerTest({
          state,
          idleTimeoutMs: 60_000,
          beforeOpen: () => Effect.sync(() => log.push("openSession")),
          installationGateLayer: Layer.succeed(
            ProviderInstallationGate.ProviderInstallationGate,
            ProviderInstallationGate.ProviderInstallationGate.of({
              execute: (instanceId, gated) =>
                Effect.sync(() => log.push(`enter ${instanceId}`)).pipe(
                  Effect.andThen(gated),
                  Effect.ensuring(Effect.sync(() => log.push("exit"))),
                ),
              update: () => Effect.die("unused"),
            }),
          ),
        }),
      ),
    );
  }),
);

it.effect("ProviderSessionManagerV2 opens a duplicate session only once", () =>
  Effect.gen(function* () {
    const state = yield* Ref.make(emptyState);
    const openStartedCount = yield* Ref.make(0);
    const firstOpenStarted = yield* Deferred.make<void>();
    const releaseOpen = yield* Deferred.make<void>();
    const beforeOpen = () =>
      Ref.updateAndGet(openStartedCount, (count) => count + 1).pipe(
        Effect.tap(() => Deferred.succeed(firstOpenStarted, undefined)),
        Effect.andThen(Deferred.await(releaseOpen)),
      );

    const effect = Effect.gen(function* () {
      const eventSink = yield* EventSink.EventSinkV2;
      const idAllocator = yield* IdAllocator.IdAllocatorV2;
      const manager = yield* ProviderSessionManager.ProviderSessionManagerV2;
      const now = yield* DateTime.now;
      const threadId = ThreadId.make("thread-provider-session-manager-single-flight");
      const providerSessionId = yield* idAllocator.allocate.providerSession({
        providerInstanceId: modelSelection.instanceId,
        threadId,
      });
      const open = manager.open({
        threadId,
        providerSessionId,
        modelSelection,
        runtimePolicy,
      });

      yield* eventSink.write({
        events: [yield* makeThreadCreatedEvent({ idAllocator, threadId, now })],
      });
      const firstFiber = yield* open.pipe(Effect.forkScoped);
      yield* Deferred.await(firstOpenStarted);
      const secondFiber = yield* open.pipe(Effect.forkScoped);
      yield* Effect.yieldNow;
      yield* Effect.yieldNow;
      assert.equal(yield* Ref.get(openStartedCount), 1);

      yield* Deferred.succeed(releaseOpen, undefined);
      const [firstRuntime, secondRuntime] = yield* Effect.all([
        Fiber.join(firstFiber),
        Fiber.join(secondFiber),
      ]);
      assert.strictEqual(firstRuntime, secondRuntime);
      assert.equal((yield* Ref.get(state)).openCount, 1);
    });

    yield* effect.pipe(
      Effect.provide(
        layerTest({
          state,
          idleTimeoutMs: 60_000,
          beforeOpen,
        }),
      ),
    );
  }),
);

it.effect(
  "ProviderSessionManagerV2 starts a thread's session without its last agent's OOM kill",
  () =>
    Effect.gen(function* () {
      const state = yield* Ref.make(emptyState);
      const owner = ThreadId.make("thread-provider-session-manager-oom-owner");
      const joiner = ThreadId.make("thread-provider-session-manager-oom-joiner");
      const oomKilledThreads = new Set<string>([owner, joiner]);
      const agentScope = {
        ...AgentScope.defaultValue(),
        oomKilled: (id: string) => Effect.sync(() => oomKilledThreads.has(id)),
        clear: (id: string) => Effect.sync(() => void oomKilledThreads.delete(id)),
      };

      const effect = Effect.gen(function* () {
        const eventSink = yield* EventSink.EventSinkV2;
        const idAllocator = yield* IdAllocator.IdAllocatorV2;
        const manager = yield* ProviderSessionManager.ProviderSessionManagerV2;
        const now = yield* DateTime.now;
        const providerSessionId = yield* idAllocator.allocate.providerSession({
          providerInstanceId: modelSelection.instanceId,
          threadId: owner,
        });
        yield* eventSink.write({
          events: [
            yield* makeThreadCreatedEvent({ idAllocator, threadId: owner, now }),
            yield* makeThreadCreatedEvent({ idAllocator, threadId: joiner, now }),
          ],
        });
        yield* manager.open({ threadId: owner, providerSessionId, modelSelection, runtimePolicy });
        assert.isFalse(yield* agentScope.oomKilled(owner));

        yield* manager.open({ threadId: joiner, providerSessionId, modelSelection, runtimePolicy });
        assert.isFalse(yield* agentScope.oomKilled(joiner));

        oomKilledThreads.add(owner);
        yield* manager.open({ threadId: owner, providerSessionId, modelSelection, runtimePolicy });
        assert.isTrue(yield* agentScope.oomKilled(owner));
        assert.equal((yield* Ref.get(state)).openCount, 1);
      });

      yield* effect.pipe(
        Effect.provide(layerTest({ state, idleTimeoutMs: 60_000 })),
        Effect.provideService(AgentScope, agentScope),
      );
    }),
);

it.effect("ProviderSessionManagerV2 cleans up an open interrupted mid-handshake", () =>
  Effect.gen(function* () {
    const state = yield* Ref.make(emptyState);
    const mcpConfigs = yield* Ref.make<
      ReadonlyArray<McpProviderSession.McpProviderSessionConfig | undefined>
    >([]);
    const handshakeStarted = yield* Deferred.make<void>();
    const holdHandshake = yield* Ref.make(true);
    const effect = Effect.gen(function* () {
      const eventSink = yield* EventSink.EventSinkV2;
      const idAllocator = yield* IdAllocator.IdAllocatorV2;
      const manager = yield* ProviderSessionManager.ProviderSessionManagerV2;
      const registry = yield* McpSessionRegistry.McpSessionRegistry;
      const mcpSessions = yield* McpProviderSessions.McpProviderSessions;
      const projectionStore = yield* ProjectionStore.ProjectionStoreV2;
      const now = yield* DateTime.now;
      const threadId = ThreadId.make("thread-provider-session-manager-interrupted-open");
      const providerSessionId = yield* idAllocator.allocate.providerSession({
        providerInstanceId: modelSelection.instanceId,
        threadId,
      });
      yield* eventSink.write({
        events: [yield* makeThreadCreatedEvent({ idAllocator, threadId, now })],
      });

      const opening = yield* manager
        .open({ threadId, providerSessionId, modelSelection, runtimePolicy })
        .pipe(Effect.forkScoped);
      yield* Deferred.await(handshakeStarted);
      const issued = (yield* Ref.get(mcpConfigs)).at(-1);
      const token = issued?.authorizationHeader.replace(/^Bearer\s+/, "");
      assert.isDefined(token);
      assert.isDefined(yield* registry.resolve(token!));

      yield* Fiber.interrupt(opening);

      assert.equal((yield* Ref.get(state)).closeCount, 1);
      assert.isUndefined(yield* registry.resolve(token!));
      assert.isUndefined(yield* mcpSessions.read(threadId));
      assert.isTrue(Option.isNone(yield* manager.get(providerSessionId)));

      yield* Ref.set(holdHandshake, false);
      yield* manager.open({ threadId, providerSessionId, modelSelection, runtimePolicy });
      const replacement = (yield* Ref.get(mcpConfigs)).at(-1);
      const replacementToken = replacement?.authorizationHeader.replace(/^Bearer\s+/, "");
      assert.isDefined(replacementToken);
      assert.notEqual(replacementToken, token);
      const projection = yield* projectionStore.getThreadProjection(threadId);
      assert.equal(projection.providerSessions.at(-1)?.status, "ready");

      yield* manager.close(providerSessionId);
      assert.isUndefined(yield* registry.resolve(replacementToken!));
    });

    yield* effect.pipe(
      Effect.provide(
        layerTest({
          state,
          idleTimeoutMs: 60_000,
          mcpConfigs,
          beforeOpen: () =>
            Ref.get(holdHandshake).pipe(
              Effect.flatMap((hold) =>
                hold
                  ? Deferred.succeed(handshakeStarted, undefined).pipe(Effect.andThen(Effect.never))
                  : Effect.void,
              ),
            ),
          spawnBeforeOpen: true,
        }),
      ),
    );
  }),
);

it.effect(
  "ProviderSessionManagerV2 keeps a shared session busy when another thread's start is stopped early",
  () =>
    Effect.gen(function* () {
      const state = yield* Ref.make(emptyState);
      const projectId = ProjectId.make("project-provider-session-manager-shared-stopped-start");
      const holdProjectRead = yield* Ref.make(false);
      const projectReadHeld = yield* Deferred.make<void>();
      const projectServiceLayer = Layer.mock(ProjectService.ProjectService)({
        getById: (requestedProjectId) =>
          Ref.get(holdProjectRead).pipe(
            Effect.flatMap((hold) =>
              hold
                ? Deferred.succeed(projectReadHeld, undefined).pipe(Effect.andThen(Effect.never))
                : Effect.succeedSome(makeBrowserAccessProject(requestedProjectId)),
            ),
          ),
      });
      yield* Effect.gen(function* () {
        const eventSink = yield* EventSink.EventSinkV2;
        const idAllocator = yield* IdAllocator.IdAllocatorV2;
        const manager = yield* ProviderSessionManager.ProviderSessionManagerV2;
        const projectionStore = yield* ProjectionStore.ProjectionStoreV2;
        const now = yield* DateTime.now;
        const threadA = ThreadId.make("thread-provider-session-manager-shared-stopped-a");
        const threadB = ThreadId.make("thread-provider-session-manager-shared-stopped-b");
        const providerSessionId = idAllocator.derive.providerSession({
          providerInstanceId: modelSelection.instanceId,
        });
        yield* eventSink.write({
          events: [
            yield* makeThreadCreatedEvent({ idAllocator, threadId: threadA, now, projectId }),
            yield* makeThreadCreatedEvent({ idAllocator, threadId: threadB, now, projectId }),
          ],
        });
        const runtime = yield* manager.open({
          threadId: threadA,
          providerSessionId,
          modelSelection,
          runtimePolicy,
        });
        yield* manager.open({
          threadId: threadB,
          providerSessionId,
          modelSelection,
          runtimePolicy,
        });
        const startTurn = (threadId: ThreadId) =>
          Effect.gen(function* () {
            const runId = idAllocator.derive.run({ threadId, ordinal: 1 });
            return yield* runtime.startTurn({
              appThread: (yield* projectionStore.getThreadProjection(threadId)).thread,
              threadId,
              runId,
              runOrdinal: 1,
              providerTurnOrdinal: 1,
              attemptId: idAllocator.derive.runAttempt({ runId, attemptOrdinal: 1 }),
              rootNodeId: idAllocator.derive.rootNode({ runId }),
              providerThread: makeProviderThread({ idAllocator, threadId, providerSessionId, now }),
              message: {
                createdBy: "user",
                creationSource: "web",
                messageId: yield* idAllocator.allocate.message({ threadId, ordinal: 1 }),
                text: "turn",
                attachments: [],
              },
              modelSelection,
              runtimePolicy,
            });
          });

        yield* startTurn(threadB);

        yield* manager.detach({ providerSessionId, threadId: threadA });
        yield* Ref.set(holdProjectRead, true);
        const startingA = yield* startTurn(threadA).pipe(Effect.forkChild);
        yield* Deferred.await(projectReadHeld);
        yield* Fiber.interrupt(startingA);

        yield* TestClock.adjust("2 seconds");
        yield* Effect.yieldNow;
        assert.isTrue(Option.isSome(yield* manager.get(providerSessionId)));
        assert.equal((yield* Ref.get(state)).closeCount, 0);
      }).pipe(
        Effect.provide(
          layerTest({
            state,
            idleTimeoutMs: 1000,
            projectServiceLayer,
            serverSettingsLayer: ServerSettings.layerTest({
              projectSettingsOverrides: { [projectId]: { enableAgentBrowserAccess: true } },
            }),
          }),
        ),
      );
    }),
);

// regression: #15571 an interrupted session start did not clean up
it.effect(
  "ProviderSessionManagerV2 keeps a shared session busy when a stopped start still ends its turn",
  () =>
    Effect.gen(function* () {
      const state = yield* Ref.make(emptyState);
      // Like OpenCode2, a stopped start can still emit turn.terminal later.
      const holdStart = yield* Ref.make(false);
      const startHeld = yield* Deferred.make<void>();
      yield* Effect.gen(function* () {
        const eventSink = yield* EventSink.EventSinkV2;
        const idAllocator = yield* IdAllocator.IdAllocatorV2;
        const manager = yield* ProviderSessionManager.ProviderSessionManagerV2;
        const projectionStore = yield* ProjectionStore.ProjectionStoreV2;
        const now = yield* DateTime.now;
        const threadA = ThreadId.make("thread-provider-session-manager-stopped-ended-a");
        const threadB = ThreadId.make("thread-provider-session-manager-stopped-ended-b");
        const providerSessionId = idAllocator.derive.providerSession({
          providerInstanceId: modelSelection.instanceId,
        });
        yield* eventSink.write({
          events: [
            yield* makeThreadCreatedEvent({ idAllocator, threadId: threadA, now }),
            yield* makeThreadCreatedEvent({ idAllocator, threadId: threadB, now }),
          ],
        });
        const runtime = yield* manager.open({
          threadId: threadA,
          providerSessionId,
          modelSelection,
          runtimePolicy,
        });
        yield* manager.open({
          threadId: threadB,
          providerSessionId,
          modelSelection,
          runtimePolicy,
        });
        const providerThreadOf = (threadId: ThreadId) =>
          makeProviderThread({
            idAllocator,
            threadId,
            providerSessionId,
            now,
            nativeThreadId: `native-${threadId}`,
          });
        const startTurn = (threadId: ThreadId) =>
          Effect.gen(function* () {
            const runId = idAllocator.derive.run({ threadId, ordinal: 1 });
            return yield* runtime.startTurn({
              appThread: (yield* projectionStore.getThreadProjection(threadId)).thread,
              threadId,
              runId,
              runOrdinal: 1,
              providerTurnOrdinal: 1,
              attemptId: idAllocator.derive.runAttempt({ runId, attemptOrdinal: 1 }),
              rootNodeId: idAllocator.derive.rootNode({ runId }),
              providerThread: providerThreadOf(threadId),
              message: {
                createdBy: "user",
                creationSource: "web",
                messageId: yield* idAllocator.allocate.message({ threadId, ordinal: 1 }),
                text: "turn",
                attachments: [],
              },
              modelSelection,
              runtimePolicy,
            });
          });

        yield* startTurn(threadB);

        yield* Ref.set(holdStart, true);
        const startingA = yield* startTurn(threadA).pipe(Effect.forkChild);
        yield* Deferred.await(startHeld);
        yield* Fiber.interrupt(startingA);

        const queue = (yield* Ref.get(state)).eventQueues.get(String(providerSessionId));
        assert.isDefined(queue);
        yield* Queue.offer(queue!, {
          type: "turn.terminal",
          driver: CODEX_DRIVER,
          providerThreadId: providerThreadOf(threadA).id,
          providerTurnId: idAllocator.derive.providerTurn({
            driver: CODEX_DRIVER,
            nativeTurnId: "native-turn-stopped-a",
          }),
          runOrdinal: 1,
          status: "completed",
          failure: null,
          threadDisposition: "reusable",
        });

        yield* TestClock.adjust("2 seconds");
        yield* Effect.yieldNow;
        assert.isTrue(Option.isSome(yield* manager.get(providerSessionId)));
        assert.equal((yield* Ref.get(state)).closeCount, 0);
      }).pipe(
        Effect.provide(
          layerTest({
            state,
            idleTimeoutMs: 1000,
            startTurn: Ref.get(holdStart).pipe(
              Effect.flatMap((hold) =>
                hold
                  ? Deferred.succeed(startHeld, undefined).pipe(Effect.andThen(Effect.never))
                  : Effect.void,
              ),
            ),
          }),
        ),
      );
    }),
);

it.effect("ProviderSessionManagerV2 gives up on a provider that never confirms a Stop", () =>
  Effect.gen(function* () {
    const state = yield* Ref.make(emptyState);
    yield* Effect.gen(function* () {
      const eventSink = yield* EventSink.EventSinkV2;
      const idAllocator = yield* IdAllocator.IdAllocatorV2;
      const manager = yield* ProviderSessionManager.ProviderSessionManagerV2;
      const now = yield* DateTime.now;
      const threadId = ThreadId.make("thread-provider-session-manager-unresponsive-stop");
      const providerSessionId = yield* idAllocator.allocate.providerSession({
        providerInstanceId: modelSelection.instanceId,
        threadId,
      });
      yield* eventSink.write({
        events: [yield* makeThreadCreatedEvent({ idAllocator, threadId, now })],
      });
      const runtime = yield* manager.open({
        threadId,
        providerSessionId,
        modelSelection,
        runtimePolicy,
      });
      const stopping = yield* runtime
        .interruptTurn({
          providerThread: makeProviderThread({ idAllocator, threadId, providerSessionId, now }),
          providerTurnId: idAllocator.derive.providerTurn({
            driver: CODEX_DRIVER,
            nativeTurnId: "native-turn-unresponsive",
          }),
        })
        .pipe(Effect.flip, Effect.forkChild);
      yield* TestClock.adjust(ProviderSessionManager.PROVIDER_INTERRUPT_TIMEOUT_MS);
      assert.equal((yield* Fiber.join(stopping))._tag, "ProviderAdapterInterruptTimeoutError");
    }).pipe(
      Effect.provide(layerTest({ state, idleTimeoutMs: 60_000, interruptTurn: Effect.never })),
    );
  }),
);

// A failed start can leave its native thread gone, as when Claude rejects a resume.
it.effect("ProviderSessionManagerV2 resumes a thread natively again after its start failed", () =>
  Effect.gen(function* () {
    const state = yield* Ref.make(emptyState);
    yield* Effect.gen(function* () {
      const eventSink = yield* EventSink.EventSinkV2;
      const idAllocator = yield* IdAllocator.IdAllocatorV2;
      const manager = yield* ProviderSessionManager.ProviderSessionManagerV2;
      const projectionStore = yield* ProjectionStore.ProjectionStoreV2;
      const now = yield* DateTime.now;
      const threadId = ThreadId.make("thread-provider-session-manager-failed-start-resume");
      const providerSessionId = idAllocator.derive.providerSession({
        providerInstanceId: modelSelection.instanceId,
      });
      yield* eventSink.write({
        events: [yield* makeThreadCreatedEvent({ idAllocator, threadId, now })],
      });
      const runtime = yield* manager.open({
        threadId,
        providerSessionId,
        modelSelection,
        runtimePolicy,
      });
      const providerThread = makeProviderThread({
        idAllocator,
        threadId,
        providerSessionId,
        now,
        nativeThreadId: `native-${threadId}`,
      });
      const resume = runtime.resumeThread({
        providerThread,
        threadId,
        modelSelection,
        runtimePolicy,
      });
      yield* resume;
      yield* resume;
      assert.equal((yield* Ref.get(state)).resumeCount, 1);
      const runId = idAllocator.derive.run({ threadId, ordinal: 1 });
      yield* runtime
        .startTurn({
          appThread: (yield* projectionStore.getThreadProjection(threadId)).thread,
          threadId,
          runId,
          runOrdinal: 1,
          providerTurnOrdinal: 1,
          attemptId: idAllocator.derive.runAttempt({ runId, attemptOrdinal: 1 }),
          rootNodeId: idAllocator.derive.rootNode({ runId }),
          providerThread,
          message: {
            createdBy: "user",
            creationSource: "web",
            messageId: yield* idAllocator.allocate.message({ threadId, ordinal: 1 }),
            text: "turn",
            attachments: [],
          },
          modelSelection,
          runtimePolicy,
        })
        .pipe(Effect.flip);
      yield* resume;
      assert.equal((yield* Ref.get(state)).resumeCount, 2);
    }).pipe(
      Effect.provide(
        layerTest({
          state,
          idleTimeoutMs: 60_000,
          startTurn: Effect.fail(
            new ProviderAdapter.ProviderAdapterProtocolError({
              driver: CODEX_DRIVER,
              detail: "query ended before the turn could start",
            }),
          ),
        }),
      ),
    );
  }),
);

it.effect("ProviderSessionManagerV2 still idles out a session releaseUnlessBusy kept", () =>
  Effect.gen(function* () {
    const state = yield* Ref.make(emptyState);
    yield* Effect.gen(function* () {
      const eventSink = yield* EventSink.EventSinkV2;
      const idAllocator = yield* IdAllocator.IdAllocatorV2;
      const manager = yield* ProviderSessionManager.ProviderSessionManagerV2;
      const projectionStore = yield* ProjectionStore.ProjectionStoreV2;
      const now = yield* DateTime.now;
      const threadId = ThreadId.make("thread-provider-session-manager-kept-idles");
      const providerSessionId = idAllocator.derive.providerSession({
        providerInstanceId: modelSelection.instanceId,
      });
      yield* eventSink.write({
        events: [yield* makeThreadCreatedEvent({ idAllocator, threadId, now })],
      });
      const runtime = yield* manager.open({
        threadId,
        providerSessionId,
        modelSelection,
        runtimePolicy,
      });
      const providerThread = makeProviderThread({
        idAllocator,
        threadId,
        providerSessionId,
        now,
        nativeThreadId: `native-${threadId}`,
      });
      const runId = idAllocator.derive.run({ threadId, ordinal: 1 });
      yield* runtime.startTurn({
        appThread: (yield* projectionStore.getThreadProjection(threadId)).thread,
        threadId,
        runId,
        runOrdinal: 1,
        providerTurnOrdinal: 1,
        attemptId: idAllocator.derive.runAttempt({ runId, attemptOrdinal: 1 }),
        rootNodeId: idAllocator.derive.rootNode({ runId }),
        providerThread,
        message: {
          createdBy: "user",
          creationSource: "web",
          messageId: yield* idAllocator.allocate.message({ threadId, ordinal: 1 }),
          text: "turn",
          attachments: [],
        },
        modelSelection,
        runtimePolicy,
      });

      assert.isFalse(
        yield* manager.releaseUnlessBusy({
          providerSessionId,
          ownProviderThreadIds: [providerThread.id],
          throughRunOrdinal: 1,
          keepIf: Effect.succeed(true),
          reason: "manual_shutdown",
        }),
      );
      assert.isTrue(yield* manager.isLive(providerSessionId));
      // The stopped run 1 never reports its end.
      yield* TestClock.adjust("2 seconds");
      assert.isFalse(yield* manager.isLive(providerSessionId));
    }).pipe(Effect.provide(layerTest({ state, idleTimeoutMs: 1_000 })));
  }),
);

it.effect(
  "ProviderSessionManagerV2 keeps a shared session a sibling is busy on when releasing",
  () =>
    Effect.gen(function* () {
      const state = yield* Ref.make(emptyState);
      yield* Effect.gen(function* () {
        const eventSink = yield* EventSink.EventSinkV2;
        const idAllocator = yield* IdAllocator.IdAllocatorV2;
        const manager = yield* ProviderSessionManager.ProviderSessionManagerV2;
        const projectionStore = yield* ProjectionStore.ProjectionStoreV2;
        const now = yield* DateTime.now;
        const stopping = ThreadId.make("thread-provider-session-manager-release-stopping");
        const sibling = ThreadId.make("thread-provider-session-manager-release-sibling");
        const providerSessionId = idAllocator.derive.providerSession({
          providerInstanceId: modelSelection.instanceId,
        });
        yield* eventSink.write({
          events: [
            yield* makeThreadCreatedEvent({ idAllocator, threadId: stopping, now }),
            yield* makeThreadCreatedEvent({ idAllocator, threadId: sibling, now }),
          ],
        });
        const runtime = yield* manager.open({
          threadId: stopping,
          providerSessionId,
          modelSelection,
          runtimePolicy,
        });
        yield* manager.open({
          threadId: sibling,
          providerSessionId,
          modelSelection,
          runtimePolicy,
        });
        const providerThreadOf = (threadId: ThreadId) =>
          makeProviderThread({
            idAllocator,
            threadId,
            providerSessionId,
            now,
            nativeThreadId: `native-${threadId}`,
          });
        const runId = idAllocator.derive.run({ threadId: sibling, ordinal: 1 });
        yield* runtime.startTurn({
          appThread: (yield* projectionStore.getThreadProjection(sibling)).thread,
          threadId: sibling,
          runId,
          runOrdinal: 1,
          providerTurnOrdinal: 1,
          attemptId: idAllocator.derive.runAttempt({ runId, attemptOrdinal: 1 }),
          rootNodeId: idAllocator.derive.rootNode({ runId }),
          providerThread: providerThreadOf(sibling),
          message: {
            createdBy: "user",
            creationSource: "web",
            messageId: yield* idAllocator.allocate.message({ threadId: sibling, ordinal: 1 }),
            text: "turn",
            attachments: [],
          },
          modelSelection,
          runtimePolicy,
        });
        const release = (own: ThreadId) =>
          manager.releaseUnlessBusy({
            providerSessionId,
            ownProviderThreadIds: [providerThreadOf(own).id],
            throughRunOrdinal: 1,
            reason: "manual_shutdown",
          });

        assert.isFalse(yield* release(stopping));
        assert.isTrue(yield* manager.isLive(providerSessionId));
        assert.isTrue(yield* release(sibling));
        assert.isFalse(yield* manager.isLive(providerSessionId));

        // A turn that starts on a runtime released meanwhile fails instead of running on it.
        const startOnReleasedRuntime = Effect.gen(function* () {
          const lateRunId = idAllocator.derive.run({ threadId: stopping, ordinal: 1 });
          return yield* Effect.flip(
            runtime.startTurn({
              appThread: (yield* projectionStore.getThreadProjection(stopping)).thread,
              threadId: stopping,
              runId: lateRunId,
              runOrdinal: 1,
              providerTurnOrdinal: 1,
              attemptId: idAllocator.derive.runAttempt({ runId: lateRunId, attemptOrdinal: 1 }),
              rootNodeId: idAllocator.derive.rootNode({ runId: lateRunId }),
              providerThread: providerThreadOf(stopping),
              message: {
                createdBy: "user",
                creationSource: "web",
                messageId: yield* idAllocator.allocate.message({ threadId: stopping, ordinal: 1 }),
                text: "turn",
                attachments: [],
              },
              modelSelection,
              runtimePolicy,
            }),
          );
        });
        assert.equal((yield* startOnReleasedRuntime)._tag, "ProviderAdapterTurnStartError");

        // Nor may it leave its turn busy on a replacement opened under the same id.
        yield* manager.open({
          threadId: sibling,
          providerSessionId,
          modelSelection,
          runtimePolicy,
        });
        assert.equal((yield* startOnReleasedRuntime)._tag, "ProviderAdapterTurnStartError");
        assert.isTrue(yield* release(sibling));
      }).pipe(Effect.provide(layerTest({ state, idleTimeoutMs: 60 * 60_000 })));
    }),
);

it.effect("ProviderSessionManagerV2 stops a session still opening when its layer shuts down", () =>
  Effect.gen(function* () {
    const state = yield* Ref.make(emptyState);
    const handshakeStarted = yield* Deferred.make<void>();
    yield* Effect.gen(function* () {
      const eventSink = yield* EventSink.EventSinkV2;
      const idAllocator = yield* IdAllocator.IdAllocatorV2;
      const manager = yield* ProviderSessionManager.ProviderSessionManagerV2;
      const now = yield* DateTime.now;
      const threadId = ThreadId.make("thread-provider-session-manager-shutdown-during-open");
      const providerSessionId = yield* idAllocator.allocate.providerSession({
        providerInstanceId: modelSelection.instanceId,
        threadId,
      });
      yield* eventSink.write({
        events: [yield* makeThreadCreatedEvent({ idAllocator, threadId, now })],
      });
      yield* manager
        .open({ threadId, providerSessionId, modelSelection, runtimePolicy })
        .pipe(Effect.forkDetach);
      yield* Deferred.await(handshakeStarted);
      assert.equal((yield* Ref.get(state)).closeCount, 0);
    }).pipe(
      Effect.provide(
        layerTest({
          state,
          idleTimeoutMs: 60_000,
          beforeOpen: () =>
            Deferred.succeed(handshakeStarted, undefined).pipe(Effect.andThen(Effect.never)),
          spawnBeforeOpen: true,
        }),
      ),
    );

    assert.equal((yield* Ref.get(state)).closeCount, 1);
  }),
);

it.effect(
  "ProviderSessionManagerV2 projects idle extension statuses and rejects a retired runtime's updates",
  () =>
    Effect.gen(function* () {
      const state = yield* Ref.make(emptyState);
      yield* Effect.gen(function* () {
        const eventSink = yield* EventSink.EventSinkV2;
        const idAllocator = yield* IdAllocator.IdAllocatorV2;
        const manager = yield* ProviderSessionManager.ProviderSessionManagerV2;
        const projectionStore = yield* ProjectionStore.ProjectionStoreV2;
        const threadId = ThreadId.make("thread-extension-status");
        const providerSessionId = yield* idAllocator.allocate.providerSession({
          providerInstanceId: modelSelection.instanceId,
          threadId,
        });
        yield* eventSink.write({
          events: [
            yield* makeThreadCreatedEvent({ idAllocator, threadId, now: yield* DateTime.now }),
          ],
        });
        const runtime = yield* manager.open({
          threadId,
          providerSessionId,
          modelSelection,
          runtimePolicy,
        });
        const firstClient = yield* runtime.subscribeEvents!;
        const secondClient = yield* runtime.subscribeEvents!;
        const oldQueue = (yield* Ref.get(state)).eventQueues.get(String(providerSessionId));
        assert.isDefined(oldQueue);
        const statuses = [{ key: "watch", text: "Watching 4 files" }];
        yield* Queue.offer(oldQueue!, {
          type: "provider_session.updated",
          driver: CODEX_DRIVER,
          providerSession: { ...runtime.providerSession, extensionStatuses: statuses },
        });
        yield* Effect.all([
          firstClient.events.pipe(Stream.runHead),
          secondClient.events.pipe(Stream.runHead),
        ]);
        assert.deepEqual(
          (yield* projectionStore.getThreadProjection(threadId)).providerSessions.at(-1)
            ?.extensionStatuses,
          statuses,
        );
        const reused = yield* manager.open({
          threadId,
          providerSessionId,
          modelSelection,
          runtimePolicy,
        });
        assert.deepEqual(reused.providerSession.extensionStatuses, statuses);
        yield* eventSink.write({
          events: [
            {
              id: yield* idAllocator.allocate.event({ threadId, providerSessionId }),
              type: "provider-session.updated",
              threadId,
              driver: CODEX_DRIVER,
              providerInstanceId: modelSelection.instanceId,
              occurredAt: yield* DateTime.now,
              payload: reused.providerSession,
            },
          ],
        });
        assert.deepEqual(
          (yield* projectionStore.getThreadProjection(threadId)).providerSessions.at(-1)
            ?.extensionStatuses,
          statuses,
        );
        yield* manager.close(providerSessionId);
        assert.deepEqual(
          (yield* projectionStore.getThreadProjection(threadId)).providerSessions.at(-1)
            ?.extensionStatuses,
          [],
        );
        const replacement = yield* manager.open({
          threadId,
          providerSessionId,
          modelSelection,
          runtimePolicy,
        });
        const replacementClient = yield* replacement.subscribeEvents!;
        const newQueue = (yield* Ref.get(state)).eventQueues.get(String(providerSessionId));
        assert.isDefined(newQueue);
        yield* Queue.offer(oldQueue!, {
          type: "provider_session.updated",
          driver: CODEX_DRIVER,
          providerSession: {
            ...runtime.providerSession,
            extensionStatuses: [{ key: "stale", text: "Old session" }],
          },
        });
        yield* Queue.offer(newQueue!, {
          type: "provider_session.updated",
          driver: CODEX_DRIVER,
          providerSession: {
            ...replacement.providerSession,
            extensionStatuses: [{ key: "new", text: "New session" }],
          },
        });
        yield* replacementClient.events.pipe(Stream.runHead);
        assert.deepEqual(
          (yield* projectionStore.getThreadProjection(threadId)).providerSessions.at(-1)
            ?.extensionStatuses,
          [{ key: "new", text: "New session" }],
        );
        assert.lengthOf((yield* projectionStore.getThreadProjection(threadId)).messages, 0);
        assert.lengthOf((yield* projectionStore.getThreadProjection(threadId)).turnItems, 0);
      }).pipe(
        Effect.provide(
          layerTest({
            state,
            idleTimeoutMs: 60_000,
            extensionStatuses: [{ key: "initial", text: "Watching" }],
          }),
        ),
      );
    }),
);

it.effect.each([
  { resume: "native resume", supportsNativeResume: true, minutes: 2 },
  { resume: "no native resume", supportsNativeResume: false, minutes: 30 },
])(
  "ProviderSessionManagerV2 releases an idle session with $resume after $minutes minutes",
  ({ supportsNativeResume, minutes }) =>
    Effect.gen(function* () {
      const state = yield* Ref.make(emptyState);
      const capabilities = {
        ...CodexCapabilities,
        turns: { ...CodexCapabilities.turns, supportsNativeResume },
      };
      yield* Effect.gen(function* () {
        const eventSink = yield* EventSink.EventSinkV2;
        const idAllocator = yield* IdAllocator.IdAllocatorV2;
        const manager = yield* ProviderSessionManager.ProviderSessionManagerV2;
        const threadId = ThreadId.make("thread-default-idle-timeout");
        const providerSessionId = yield* idAllocator.allocate.providerSession({
          providerInstanceId: modelSelection.instanceId,
          threadId,
        });
        yield* eventSink.write({
          events: [
            yield* makeThreadCreatedEvent({ idAllocator, threadId, now: yield* DateTime.now }),
          ],
        });
        yield* manager.open({ threadId, providerSessionId, modelSelection, runtimePolicy });
        yield* TestClock.adjust(minutes * 60_000 - 1_000);
        assert.isTrue(yield* manager.isLive(providerSessionId));
        yield* TestClock.adjust("1 second");
        assert.isFalse(yield* manager.isLive(providerSessionId));
      }).pipe(Effect.provide(layerTest({ state, capabilities })));
    }),
);

const idleReleaseAroundRun = (start: "compactThread" | "resumeTurn") =>
  Effect.gen(function* () {
    const state = yield* Ref.make(emptyState);
    yield* Effect.gen(function* () {
      const eventSink = yield* EventSink.EventSinkV2;
      const idAllocator = yield* IdAllocator.IdAllocatorV2;
      const manager = yield* ProviderSessionManager.ProviderSessionManagerV2;
      const projectionStore = yield* ProjectionStore.ProjectionStoreV2;
      const now = yield* DateTime.now;
      const threadId = ThreadId.make(`thread-${start}-outlasts-idle-timeout`);
      const providerSessionId = yield* idAllocator.allocate.providerSession({
        providerInstanceId: modelSelection.instanceId,
        threadId,
      });
      yield* eventSink.write({
        events: [yield* makeThreadCreatedEvent({ idAllocator, threadId, now })],
      });
      const runtime = yield* manager.open({
        threadId,
        providerSessionId,
        modelSelection,
        runtimePolicy,
      });
      const subscriber = yield* runtime.subscribeEvents!;
      const terminal = yield* subscriber.events.pipe(
        Stream.filter((event) => event.type === "turn.terminal"),
        Stream.runHead,
        Effect.forkScoped,
      );
      const providerThread = makeProviderThread({
        idAllocator,
        threadId,
        providerSessionId,
        now,
        nativeThreadId: `native-${threadId}`,
      });
      const runId = idAllocator.derive.run({ threadId, ordinal: 1 });
      const run = {
        appThread: (yield* projectionStore.getThreadProjection(threadId)).thread,
        threadId,
        runId,
        runOrdinal: 1,
        providerTurnOrdinal: 1,
        attemptId: idAllocator.derive.runAttempt({ runId, attemptOrdinal: 1 }),
        rootNodeId: idAllocator.derive.rootNode({ runId }),
        providerThread,
        modelSelection,
        runtimePolicy,
      };
      const messageId = yield* idAllocator.allocate.message({ threadId, ordinal: 1 });
      yield* start === "compactThread"
        ? runtime.compactThread!({
            ...run,
            message: {
              createdBy: "user",
              creationSource: "web",
              messageId,
              text: "/compact",
              attachments: [],
            },
          })
        : runtime.resumeTurn!({ ...run, messageId });

      // A running compaction or continuation can go minutes without a provider event.
      yield* TestClock.adjust("2 seconds");
      assert.isTrue(yield* manager.isLive(providerSessionId));

      const queue = (yield* Ref.get(state)).eventQueues.get(String(providerSessionId));
      assert.isDefined(queue);
      yield* Queue.offer(queue!, {
        type: "turn.terminal",
        driver: CODEX_DRIVER,
        providerThreadId: providerThread.id,
        providerTurnId: idAllocator.derive.providerTurn({
          driver: CODEX_DRIVER,
          nativeTurnId: `native-turn-${start}`,
        }),
        runOrdinal: 1,
        status: "completed",
        failure: null,
        threadDisposition: "reusable",
      });
      // The event pump marks the run idle before it publishes the event.
      yield* Fiber.join(terminal);
      yield* TestClock.adjust("2 seconds");
      assert.isFalse(yield* manager.isLive(providerSessionId));
    }).pipe(Effect.provide(layerTest({ state, idleTimeoutMs: 1_000 })));
  });

it.effect.each([
  { run: "compaction", start: "compactThread" },
  { run: "manual continuation", start: "resumeTurn" },
] as const)(
  "ProviderSessionManagerV2 keeps a session through a $run that outlasts the idle timeout",
  ({ start }) => idleReleaseAroundRun(start),
);

it.effect.each(["session metadata", "session status changes", "provider work"] as const)(
  "ProviderSessionManagerV2 expires idle sessions according to %s",
  (activity) =>
    Effect.gen(function* () {
      const state = yield* Ref.make(emptyState);
      yield* Effect.gen(function* () {
        const eventSink = yield* EventSink.EventSinkV2;
        const idAllocator = yield* IdAllocator.IdAllocatorV2;
        const manager = yield* ProviderSessionManager.ProviderSessionManagerV2;
        const projectionStore = yield* ProjectionStore.ProjectionStoreV2;
        const threadId = ThreadId.make("thread-session-metadata-idle");
        const providerSessionId = yield* idAllocator.allocate.providerSession({
          providerInstanceId: modelSelection.instanceId,
          threadId,
        });
        yield* eventSink.write({
          events: [
            yield* makeThreadCreatedEvent({ idAllocator, threadId, now: yield* DateTime.now }),
          ],
        });
        const runtime = yield* manager.open({
          threadId,
          providerSessionId,
          modelSelection,
          runtimePolicy,
        });
        const subscriber = yield* runtime.subscribeEvents!;
        const observed = yield* Queue.unbounded<ProviderAdapter.ProviderAdapterV2Event>();
        yield* subscriber.events.pipe(
          Stream.runForEach((event) => Queue.offer(observed, event)),
          Effect.ignore,
          Effect.forkScoped,
        );
        const queue = (yield* Ref.get(state)).eventQueues.get(String(providerSessionId));
        assert.isDefined(queue);
        const waitingSession = { ...runtime.providerSession, status: "waiting" as const };
        yield* Queue.offer(queue!, {
          type: "provider_session.updated",
          driver: CODEX_DRIVER,
          providerSession: waitingSession,
        });
        yield* Queue.take(observed);

        for (const text of ["Watching 1 file", "Watching 2 files"]) {
          yield* TestClock.adjust("300 millis");
          yield* Queue.offer(queue!, {
            type: "provider_session.updated",
            driver: CODEX_DRIVER,
            providerSession: {
              ...waitingSession,
              extensionStatuses: [{ key: "watch", text }],
            },
          });
          yield* Queue.take(observed);
        }
        yield* TestClock.adjust("300 millis");
        const statuses = [{ key: "watch", text: "Watching 3 files" }];
        yield* Queue.offer(
          queue!,
          activity === "provider work"
            ? {
                type: "provider_thread.updated",
                driver: CODEX_DRIVER,
                providerThread: makeProviderThread({
                  idAllocator,
                  threadId,
                  providerSessionId,
                  now: yield* DateTime.now,
                }),
              }
            : {
                type: "provider_session.updated",
                driver: CODEX_DRIVER,
                providerSession: {
                  ...waitingSession,
                  status: activity === "session status changes" ? "ready" : "waiting",
                  extensionStatuses: statuses,
                },
              },
        );
        yield* Queue.take(observed);
        if (activity !== "provider work") {
          assert.deepEqual(
            (yield* projectionStore.getThreadProjection(threadId)).providerSessions.at(-1)
              ?.extensionStatuses,
            statuses,
          );
        }
        const afterSequence = yield* eventSink.latestSequence({ threadId });
        yield* TestClock.adjust("100 millis");
        assert.equal(yield* manager.isLive(providerSessionId), activity !== "session metadata");
        if (activity !== "session metadata") {
          yield* TestClock.adjust("900 millis");
        }
        assert.isTrue(Option.isNone(yield* manager.get(providerSessionId)));
        yield* eventSink
          .stream({ threadId, afterSequence, eventType: "provider-session.updated" })
          .pipe(
            Stream.filter(
              (stored) =>
                stored.event.type === "provider-session.updated" &&
                stored.event.payload.status === "stopped",
            ),
            Stream.runHead,
          );
        assert.deepEqual(
          (yield* projectionStore.getThreadProjection(threadId)).providerSessions.at(-1)
            ?.extensionStatuses,
          [],
        );
        assert.equal((yield* Ref.get(state)).closeCount, 1);
      }).pipe(Effect.provide(layerTest({ state, idleTimeoutMs: 1_000 })));
    }),
);

it.effect("ProviderSessionManagerV2 interrupts event subscriptions on server shutdown", () =>
  Effect.gen(function* () {
    const state = yield* Ref.make(emptyState);
    const effect = Effect.gen(function* () {
      const eventSink = yield* EventSink.EventSinkV2;
      const idAllocator = yield* IdAllocator.IdAllocatorV2;
      const manager = yield* ProviderSessionManager.ProviderSessionManagerV2;
      const now = yield* DateTime.now;
      const threadId = ThreadId.make("thread-provider-session-manager-shutdown-subscription");
      const providerSessionId = yield* idAllocator.allocate.providerSession({
        providerInstanceId: modelSelection.instanceId,
        threadId,
      });
      yield* eventSink.write({
        events: [yield* makeThreadCreatedEvent({ idAllocator, threadId, now })],
      });
      const runtime = yield* manager.open({
        threadId,
        providerSessionId,
        modelSelection,
        runtimePolicy,
      });
      const bufferedSubscription = yield* runtime.subscribeEvents!;
      const activeSubscription = yield* runtime.subscribeEvents!;
      const adapterQueue = (yield* Ref.get(state)).eventQueues.get(String(providerSessionId));
      assert.isDefined(adapterQueue);
      yield* Queue.offer(adapterQueue!, {
        type: "provider_session.updated",
        driver: CODEX_DRIVER,
        providerSession: runtime.providerSession,
      });
      assert.isTrue(Option.isSome(yield* activeSubscription.events.pipe(Stream.runHead)));

      yield* manager.shutdown;

      const exit = yield* bufferedSubscription.events.pipe(Stream.runCollect, Effect.exit);
      assert.isTrue(Exit.isFailure(exit) && Cause.hasInterruptsOnly(exit.cause));
    });

    yield* effect.pipe(Effect.provide(layerTest({ state, idleTimeoutMs: 60_000 })));
  }),
);

it.effect("ProviderSessionManagerV2 drains subscribers when the provider stops", () =>
  Effect.gen(function* () {
    const state = yield* Ref.make(emptyState);
    const unloads = yield* Queue.unbounded<string>();
    const effect = Effect.gen(function* () {
      const eventSink = yield* EventSink.EventSinkV2;
      const idAllocator = yield* IdAllocator.IdAllocatorV2;
      const manager = yield* ProviderSessionManager.ProviderSessionManagerV2;
      const now = yield* DateTime.now;
      const threadId = ThreadId.make("thread-provider-session-manager-provider-stop");
      const providerSessionId = yield* idAllocator.allocate.providerSession({
        providerInstanceId: modelSelection.instanceId,
        threadId,
      });
      yield* eventSink.write({
        events: [yield* makeThreadCreatedEvent({ idAllocator, threadId, now })],
      });
      const runtime = yield* manager.open({
        threadId,
        providerSessionId,
        modelSelection,
        runtimePolicy,
      });
      const subscription = yield* runtime.subscribeEvents!;
      const collected = yield* subscription.events.pipe(Stream.runCollect, Effect.forkScoped);
      const adapterQueue = (yield* Ref.get(state)).eventQueues.get(String(providerSessionId));
      assert.isDefined(adapterQueue);
      const providerThreadId = idAllocator.derive.providerThread({
        driver: CODEX_DRIVER,
        nativeThreadId: "provider-stop-thread",
      });
      const providerTurnId = idAllocator.derive.providerTurn({
        driver: CODEX_DRIVER,
        nativeTurnId: "provider-stop-turn",
      });
      yield* Queue.offer(adapterQueue!, {
        type: "turn.terminal",
        driver: CODEX_DRIVER,
        providerThreadId,
        providerTurnId,
        runOrdinal: 1,
        status: "completed",
        failure: null,
        threadDisposition: "reusable",
      });
      yield* Queue.offer(adapterQueue!, {
        type: "provider_session.updated",
        driver: CODEX_DRIVER,
        providerSession: {
          ...runtime.providerSession,
          status: "stopped",
          updatedAt: now,
        },
      });
      yield* Queue.end(adapterQueue!);

      const events = Array.from(yield* Fiber.join(collected));
      assert.deepEqual(
        events.map((event) => event.type),
        ["turn.terminal", "provider_session.updated"],
      );
      assert.equal(yield* Queue.take(unloads), "close");
      assert.isTrue(Option.isNone(yield* manager.get(providerSessionId)));
      assert.equal((yield* Ref.get(state)).closeCount, 1);
    });

    yield* effect.pipe(Effect.provide(layerTest({ state, idleTimeoutMs: 60_000, unloads })));
  }),
);

it.effect("ProviderSessionManagerV2 fails a turn whose provider retry never resumes", () =>
  Effect.gen(function* () {
    const state = yield* Ref.make(emptyState);
    const interrupted = yield* Deferred.make<void>();
    const effect = Effect.gen(function* () {
      const eventSink = yield* EventSink.EventSinkV2;
      const idAllocator = yield* IdAllocator.IdAllocatorV2;
      const manager = yield* ProviderSessionManager.ProviderSessionManagerV2;
      const now = yield* DateTime.now;
      const threadId = ThreadId.make("thread-provider-session-manager-retry-stall");
      const providerSessionId = yield* idAllocator.allocate.providerSession({
        providerInstanceId: modelSelection.instanceId,
        threadId,
      });
      const providerThread = makeProviderThread({ idAllocator, threadId, providerSessionId, now });
      yield* eventSink.write({
        events: [
          yield* makeThreadCreatedEvent({ idAllocator, threadId, now }),
          {
            id: yield* idAllocator.allocate.event({ threadId }),
            type: "provider-thread.updated",
            threadId,
            occurredAt: now,
            payload: providerThread,
          },
        ],
      });
      const runtime = yield* manager.open({
        threadId,
        providerSessionId,
        modelSelection,
        runtimePolicy,
      });
      const subscription = yield* runtime.subscribeEvents!;
      const published = yield* Queue.unbounded<void>();
      // The pump updates the stall watch before it publishes a turn item.
      const collected = yield* subscription.events.pipe(
        Stream.tap((event) =>
          event.type === "turn_item.updated" ? Queue.offer(published, undefined) : Effect.void,
        ),
        Stream.runCollect,
        Effect.forkScoped,
      );
      const adapterQueue = (yield* Ref.get(state)).eventQueues.get(String(providerSessionId));
      assert.isDefined(adapterQueue);
      const providerTurnId = idAllocator.derive.providerTurn({
        driver: CODEX_DRIVER,
        nativeTurnId: "retry-stall-turn",
      });
      const failure = makeProviderFailure({
        message: "Rate limit exceeded",
        code: "rate_limited",
        class: "usage_limit",
        retryable: true,
      });
      const retry = { attempt: 2, maxAttempts: 5, retryDelayMs: 60_000 };
      const retryItem = (status: "running" | "interrupted") =>
        makeProviderRetryTurnItem({
          driver: CODEX_DRIVER,
          threadId,
          runId: null,
          nodeId: null,
          providerThreadId: providerThread.id,
          providerTurnId,
          itemOrdinal: 3,
          failure,
          retry,
          status,
          startedAt: now,
          updatedAt: now,
        });
      yield* Queue.offer(adapterQueue!, {
        type: "turn_item.updated",
        driver: CODEX_DRIVER,
        turnItem: retryItem("running"),
      });
      yield* Queue.take(published);
      const offerOutput = (outputThreadId: ThreadId) =>
        Queue.offer(adapterQueue!, {
          type: "turn_item.updated",
          driver: CODEX_DRIVER,
          turnItem: {
            id: idAllocator.derive.turnItemFromProviderItem({
              driver: CODEX_DRIVER,
              nativeItemId: `retry-stall-output-${outputThreadId}`,
            }),
            threadId: outputThreadId,
            runId: null,
            nodeId: null,
            providerThreadId: providerThread.id,
            providerTurnId,
            nativeItemRef: null,
            parentItemId: null,
            ordinal: 4,
            type: "compaction",
            driver: CODEX_DRIVER,
            status: "running",
            title: "Compacting context",
            startedAt: now,
            completedAt: null,
            updatedAt: now,
          },
        }).pipe(Effect.andThen(Queue.take(published)));
      // The stall window is 15 minutes plus the provider's announced retry delay.
      yield* TestClock.adjust("15 minutes");
      assert.equal((yield* Ref.get(state)).interruptCount, 0);
      // Output on the retry's thread proves the provider is alive, so a new window starts.
      yield* offerOutput(threadId);
      yield* TestClock.adjust("1 minute");
      // Another thread's output lets the timer start its next wait and does not count.
      yield* offerOutput(ThreadId.make("thread-provider-session-manager-retry-stall-other"));
      yield* TestClock.adjust("15 minutes");
      assert.equal((yield* Ref.get(state)).interruptCount, 0);
      yield* TestClock.adjust("1 minute");
      yield* Deferred.await(interrupted);
      yield* Queue.offer(adapterQueue!, {
        type: "turn_item.updated",
        driver: CODEX_DRIVER,
        turnItem: retryItem("interrupted"),
      });
      yield* Queue.offer(adapterQueue!, {
        type: "provider_turn.updated",
        driver: CODEX_DRIVER,
        threadId,
        providerTurn: {
          id: providerTurnId,
          providerThreadId: providerThread.id,
          nodeId: idAllocator.derive.rootNode({
            runId: idAllocator.derive.run({ threadId, ordinal: 1 }),
          }),
          runAttemptId: null,
          nativeTurnRef: null,
          ordinal: 1,
          status: "interrupted",
          startedAt: now,
          completedAt: now,
        },
      });
      yield* Queue.offer(adapterQueue!, {
        type: "turn.terminal",
        driver: CODEX_DRIVER,
        providerThreadId: providerThread.id,
        providerTurnId,
        runOrdinal: 1,
        status: "interrupted",
        failure: null,
        threadDisposition: "reusable",
      });
      yield* Queue.offer(adapterQueue!, {
        type: "provider_session.updated",
        driver: CODEX_DRIVER,
        providerSession: { ...runtime.providerSession, status: "stopped", updatedAt: now },
      });
      yield* Queue.end(adapterQueue!);

      const events = Array.from(yield* Fiber.join(collected));
      const terminal = events.find((event) => event.type === "turn.terminal");
      const providerTurn = events.find((event) => event.type === "provider_turn.updated");
      assert.equal(
        providerTurn?.type === "provider_turn.updated" ? providerTurn.providerTurn.status : null,
        "failed",
      );
      assert.deepEqual(terminal, {
        type: "turn.terminal",
        driver: CODEX_DRIVER,
        providerThreadId: providerThread.id,
        providerTurnId,
        runOrdinal: 1,
        failureItemOrdinal: 3,
        failureItemId: retryItem("running").id,
        status: "failed",
        failure: { ...failure, retryable: false },
        retry,
        retryStartedAt: now,
        threadDisposition: "reusable",
      });
    });

    yield* effect.pipe(
      Effect.provide(
        layerTest({
          state,
          idleTimeoutMs: 60 * 60_000,
          interruptTurn: Deferred.succeed(interrupted, undefined).pipe(Effect.asVoid),
        }),
      ),
    );
  }),
);

it("ProviderSessionManagerV2 counts a delegated task as a wake only while its result can be delivered", () => {
  const runId = RunId.make("run-delegating");
  const thread = { archivedAt: null, deletedAt: null };
  const task = {
    origin: "app_owned" as const,
    status: "running" as const,
    runId,
    completionDelivery: undefined,
  };
  const run = (disposition: "open" | "disposed") => ({
    id: runId,
    delegatedCompletion: { disposition, nextGeneration: 1, delivery: null },
  });
  assert.isTrue(
    ProviderSessionManager.delegatedTaskWillWake({
      thread,
      runs: [run("open")],
      subagents: [task],
    }),
  );
  // An interrupted completion wake disposes the cohort, so the result never wakes the thread.
  assert.isFalse(
    ProviderSessionManager.delegatedTaskWillWake({
      thread,
      runs: [run("disposed")],
      subagents: [task],
    }),
  );
  assert.isFalse(
    ProviderSessionManager.delegatedTaskWillWake({
      thread,
      runs: [run("open")],
      subagents: [{ ...task, origin: "provider_native" }],
    }),
  );
});

it.effect(
  "ProviderSessionManagerV2 issues MCP credentials before opening and revokes them on close",
  () =>
    Effect.gen(function* () {
      const state = yield* Ref.make(emptyState);
      const mcpConfigs = yield* Ref.make<
        ReadonlyArray<McpProviderSession.McpProviderSessionConfig | undefined>
      >([]);
      const effect = Effect.gen(function* () {
        const eventSink = yield* EventSink.EventSinkV2;
        const idAllocator = yield* IdAllocator.IdAllocatorV2;
        const manager = yield* ProviderSessionManager.ProviderSessionManagerV2;
        const registry = yield* McpSessionRegistry.McpSessionRegistry;
        const mcpSessions = yield* McpProviderSessions.McpProviderSessions;
        const now = yield* DateTime.now;
        const threadId = ThreadId.make("thread-provider-session-manager-mcp");
        const providerSessionId = yield* idAllocator.allocate.providerSession({
          providerInstanceId: modelSelection.instanceId,
          threadId,
        });

        yield* eventSink.write({
          events: [yield* makeThreadCreatedEvent({ idAllocator, threadId, now })],
        });
        yield* manager.open({
          threadId,
          providerSessionId,
          modelSelection,
          runtimePolicy,
        });

        const captured = (yield* Ref.get(mcpConfigs))[0];
        assert.isDefined(captured);
        assert.equal(captured?.threadId, threadId);
        assert.equal(captured?.providerInstanceId, modelSelection.instanceId);
        assert.equal(captured?.endpoint, "http://127.0.0.1:43123/mcp");
        const token = captured?.authorizationHeader.replace(/^Bearer\s+/, "");
        assert.isDefined(token);
        const resolved = yield* registry.resolve(token!);
        assert.equal(resolved?.thread.threadId, threadId);
        assert.deepEqual(
          resolved?.capabilities,
          new Set(["preview", "orchestration", "worktree", "pull-requests", "issues"]),
        );

        assert.isFalse(yield* captured!.hasPendingWake!);

        yield* manager.close(providerSessionId);
        assert.isUndefined(yield* mcpSessions.read(threadId));
        assert.isUndefined(yield* registry.resolve(token!));
      });

      yield* effect.pipe(
        Effect.provide(
          layerTest({
            state,
            idleTimeoutMs: 1_000,
            mcpConfigs,
          }),
        ),
      );
    }),
);

it.effect.each([
  { relationshipToParent: null, subagent: false },
  { relationshipToParent: "subagent", subagent: true },
] as const)(
  "ProviderSessionManagerV2 marks MCP credentials of delegated children ($relationshipToParent)",
  ({ relationshipToParent, subagent }) =>
    Effect.gen(function* () {
      const state = yield* Ref.make(emptyState);
      const mcpConfigs = yield* Ref.make<
        ReadonlyArray<McpProviderSession.McpProviderSessionConfig | undefined>
      >([]);
      const effect = Effect.gen(function* () {
        const eventSink = yield* EventSink.EventSinkV2;
        const idAllocator = yield* IdAllocator.IdAllocatorV2;
        const manager = yield* ProviderSessionManager.ProviderSessionManagerV2;
        const registry = yield* McpSessionRegistry.McpSessionRegistry;
        const now = yield* DateTime.now;
        const threadId = ThreadId.make("thread-provider-session-manager-mcp-lineage");
        const providerSessionId = yield* idAllocator.allocate.providerSession({
          providerInstanceId: modelSelection.instanceId,
          threadId,
        });
        const created = yield* makeThreadCreatedEvent({ idAllocator, threadId, now });
        const parentThreadId = ThreadId.make("thread-provider-session-manager-mcp-parent");
        yield* eventSink.write({
          events: [
            {
              ...created,
              payload: {
                ...created.payload,
                lineage:
                  relationshipToParent === null
                    ? created.payload.lineage
                    : { parentThreadId, relationshipToParent, rootThreadId: parentThreadId },
              },
            },
          ],
        });
        yield* manager.open({ threadId, providerSessionId, modelSelection, runtimePolicy });

        const token = (yield* Ref.get(mcpConfigs))[0]?.authorizationHeader.replace(
          /^Bearer\s+/,
          "",
        );
        assert.isDefined(token);
        assert.equal((yield* registry.resolve(token!))?.thread.subagent, subagent);
        yield* manager.close(providerSessionId);
      });

      yield* effect.pipe(Effect.provide(layerTest({ state, idleTimeoutMs: 1_000, mcpConfigs })));
    }),
);

it.effect(
  "ProviderSessionManagerV2 withholds the preview capability when agent browser access is off",
  () =>
    Effect.gen(function* () {
      const state = yield* Ref.make(emptyState);
      const mcpConfigs = yield* Ref.make<
        ReadonlyArray<McpProviderSession.McpProviderSessionConfig | undefined>
      >([]);
      const effect = Effect.gen(function* () {
        const eventSink = yield* EventSink.EventSinkV2;
        const idAllocator = yield* IdAllocator.IdAllocatorV2;
        const manager = yield* ProviderSessionManager.ProviderSessionManagerV2;
        const registry = yield* McpSessionRegistry.McpSessionRegistry;
        const now = yield* DateTime.now;
        const threadId = ThreadId.make("thread-provider-session-manager-no-browser");
        const providerSessionId = yield* idAllocator.allocate.providerSession({
          providerInstanceId: modelSelection.instanceId,
          threadId,
        });

        yield* eventSink.write({
          events: [yield* makeThreadCreatedEvent({ idAllocator, threadId, now })],
        });
        yield* manager.open({
          threadId,
          providerSessionId,
          modelSelection,
          runtimePolicy,
        });

        const captured = (yield* Ref.get(mcpConfigs))[0];
        assert.isDefined(captured);
        assert.equal(captured?.browserToolsAvailable, false);
        const token = captured?.authorizationHeader.replace(/^Bearer\s+/, "");
        const resolved = yield* registry.resolve(token!);
        assert.deepEqual(
          resolved?.capabilities,
          new Set(["orchestration", "worktree", "pull-requests", "issues"]),
        );

        yield* manager.close(providerSessionId);
      });

      yield* effect.pipe(
        Effect.provide(
          layerTest({
            state,
            idleTimeoutMs: 1_000,
            mcpConfigs,
            serverSettingsLayer: ServerSettings.layerTest({
              enableAgentBrowserAccess: false,
            }).pipe(Layer.orDie),
          }),
        ),
      );
    }),
);

it.effect("ProviderSessionManagerV2 honors a project browser-access opt-out", () =>
  Effect.gen(function* () {
    const captured = yield* runBrowserAccessScenario({
      enableAgentBrowserAccess: true,
      projectOverride: false,
    });
    assert.isDefined(captured);
    assert.equal(captured?.browserToolsAvailable, false);
  }),
);

it.effect("ProviderSessionManagerV2 fails browser access closed for a missing project", () =>
  Effect.gen(function* () {
    const captured = yield* runBrowserAccessScenario({
      enableAgentBrowserAccess: true,
      projectOverride: true,
      projectExists: false,
    });
    assert.isDefined(captured);
    assert.equal(captured?.browserToolsAvailable, false);
  }),
);

it.effect("ProviderSessionManagerV2 revokes MCP credentials when release persistence fails", () =>
  Effect.gen(function* () {
    const state = yield* Ref.make(emptyState);
    const mcpConfigs = yield* Ref.make<
      ReadonlyArray<McpProviderSession.McpProviderSessionConfig | undefined>
    >([]);
    const effect = Effect.gen(function* () {
      const eventSink = yield* EventSink.EventSinkV2;
      const idAllocator = yield* IdAllocator.IdAllocatorV2;
      const manager = yield* ProviderSessionManager.ProviderSessionManagerV2;
      const registry = yield* McpSessionRegistry.McpSessionRegistry;
      const mcpSessions = yield* McpProviderSessions.McpProviderSessions;
      const now = yield* DateTime.now;
      const threadId = ThreadId.make("thread-provider-session-manager-mcp-release-failure");
      const providerSessionId = yield* idAllocator.allocate.providerSession({
        providerInstanceId: modelSelection.instanceId,
        threadId,
      });

      yield* eventSink.write({
        events: [yield* makeThreadCreatedEvent({ idAllocator, threadId, now })],
      });
      yield* manager.open({
        threadId,
        providerSessionId,
        modelSelection,
        runtimePolicy,
      });

      const captured = (yield* Ref.get(mcpConfigs))[0];
      const token = captured?.authorizationHeader.replace(/^Bearer\s+/, "");
      assert.isDefined(token);
      assert.isDefined(yield* registry.resolve(token!));

      const closeError = yield* manager.close(providerSessionId).pipe(Effect.flip);
      assert.equal(closeError._tag, "ProviderSessionCloseError");
      assert.isUndefined(yield* mcpSessions.read(threadId));
      assert.isUndefined(yield* registry.resolve(token!));
    });

    yield* effect.pipe(
      Effect.provide(
        layerTest({
          state,
          idleTimeoutMs: 1_000,
          mcpConfigs,
          failReleaseEventWrites: true,
        }),
      ),
    );
  }),
);

it.effect(
  "ProviderSessionManagerV2 keeps a thread attached when an earlier attach of it is interrupted",
  () =>
    Effect.gen(function* () {
      const state = yield* Ref.make(emptyState);
      const armed = yield* Ref.make(false);
      const paused = yield* Deferred.make<void>();
      yield* Effect.gen(function* () {
        const eventSink = yield* EventSink.EventSinkV2;
        const idAllocator = yield* IdAllocator.IdAllocatorV2;
        const manager = yield* ProviderSessionManager.ProviderSessionManagerV2;
        const registry = yield* McpSessionRegistry.McpSessionRegistry;
        const mcpSessions = yield* McpProviderSessions.McpProviderSessions;
        const now = yield* DateTime.now;
        const owner = ThreadId.make("thread-provider-session-manager-attach-race-owner");
        const threadId = ThreadId.make("thread-provider-session-manager-attach-race");
        const providerSessionId = idAllocator.derive.providerSession({
          providerInstanceId: modelSelection.instanceId,
        });
        yield* eventSink.write({
          events: [
            yield* makeThreadCreatedEvent({ idAllocator, threadId: owner, now }),
            yield* makeThreadCreatedEvent({ idAllocator, threadId, now }),
          ],
        });
        const runtime = yield* manager.open({
          threadId: owner,
          providerSessionId,
          modelSelection,
          runtimePolicy,
        });
        const resume = runtime.resumeThread({
          threadId,
          providerThread: makeProviderThread({
            idAllocator,
            threadId,
            providerSessionId,
            now,
            nativeThreadId: "native-attach-race",
          }),
        });

        yield* Ref.set(armed, true);
        const first = yield* resume.pipe(Effect.forkChild({ startImmediately: true }));
        yield* Deferred.await(paused);
        const second = yield* resume.pipe(Effect.forkChild({ startImmediately: true }));
        yield* Fiber.interrupt(first);
        yield* Fiber.join(second);

        const config = yield* mcpSessions.read(threadId);
        assert.isDefined(config);
        const token = config!.authorizationHeader.replace(/^Bearer\s+/, "");
        assert.equal((yield* registry.resolve(token))?.thread.threadId, threadId);
      }).pipe(
        Effect.provide(
          layerTest({ state, idleTimeoutMs: 60_000, pauseAttachWrite: { armed, paused } }),
        ),
      );
    }),
);

// regression: #15571 an interrupted session start did not clean up
it.effect(
  "ProviderSessionManagerV2 keeps a replacement session's attachment when a stale attach is interrupted",
  () =>
    Effect.gen(function* () {
      const state = yield* Ref.make(emptyState);
      const armed = yield* Ref.make(false);
      const paused = yield* Deferred.make<void>();
      yield* Effect.gen(function* () {
        const eventSink = yield* EventSink.EventSinkV2;
        const idAllocator = yield* IdAllocator.IdAllocatorV2;
        const manager = yield* ProviderSessionManager.ProviderSessionManagerV2;
        const registry = yield* McpSessionRegistry.McpSessionRegistry;
        const mcpSessions = yield* McpProviderSessions.McpProviderSessions;
        const eventStore = yield* EventStore.EventStoreV2;
        const now = yield* DateTime.now;
        const owner = ThreadId.make("thread-provider-session-manager-stale-attach-owner");
        const threadId = ThreadId.make("thread-provider-session-manager-stale-attach");
        const providerSessionId = idAllocator.derive.providerSession({
          providerInstanceId: modelSelection.instanceId,
        });
        yield* eventSink.write({
          events: [
            yield* makeThreadCreatedEvent({ idAllocator, threadId: owner, now }),
            yield* makeThreadCreatedEvent({ idAllocator, threadId, now }),
          ],
        });
        const runtime = yield* manager.open({
          threadId: owner,
          providerSessionId,
          modelSelection,
          runtimePolicy,
        });

        yield* Ref.set(armed, true);
        const stale = yield* runtime
          .resumeThread({
            threadId,
            providerThread: makeProviderThread({
              idAllocator,
              threadId,
              providerSessionId,
              now,
              nativeThreadId: "native-stale-attach",
            }),
          })
          .pipe(Effect.forkChild({ startImmediately: true }));
        yield* Deferred.await(paused);

        yield* manager.release({ providerSessionId, reason: "runtime_error" });
        const replacement = yield* manager.open({
          threadId,
          providerSessionId,
          modelSelection,
          runtimePolicy,
        });
        const config = yield* mcpSessions.read(threadId);
        assert.isDefined(config);

        yield* Fiber.interrupt(stale);

        assert.equal(
          (yield* mcpSessions.read(threadId))?.providerSessionId,
          config!.providerSessionId,
        );
        const token = config!.authorizationHeader.replace(/^Bearer\s+/, "");
        assert.equal((yield* registry.resolve(token))?.thread.threadId, threadId);
        const attachedEvents = eventStore
          .read({ threadId, eventType: "provider-session.attached" })
          .pipe(
            Stream.runCollect,
            Effect.map((events) => events.length),
          );
        const attachedBefore = yield* attachedEvents;
        yield* replacement.resumeThread({
          threadId,
          providerThread: makeProviderThread({
            idAllocator,
            threadId,
            providerSessionId,
            now,
            nativeThreadId: "native-stale-attach",
          }),
        });
        assert.equal(yield* attachedEvents, attachedBefore);
      }).pipe(
        Effect.provide(
          layerTest({ state, idleTimeoutMs: 60_000, pauseAttachWrite: { armed, paused } }),
        ),
      );
    }),
);

// regression: #15571 an interrupted session start did not clean up
it.effect(
  "ProviderSessionManagerV2 revokes a reused credential after a resume stopped while checking it",
  () =>
    Effect.gen(function* () {
      const state = yield* Ref.make(emptyState);
      const armed = yield* Ref.make(false);
      const paused = yield* Deferred.make<void>();
      yield* Effect.gen(function* () {
        const eventSink = yield* EventSink.EventSinkV2;
        const idAllocator = yield* IdAllocator.IdAllocatorV2;
        const manager = yield* ProviderSessionManager.ProviderSessionManagerV2;
        const registry = yield* McpSessionRegistry.McpSessionRegistry;
        const mcpSessions = yield* McpProviderSessions.McpProviderSessions;
        const now = yield* DateTime.now;
        const owner = ThreadId.make("thread-provider-session-manager-resolve-stop-owner");
        const threadId = ThreadId.make("thread-provider-session-manager-resolve-stop");
        const providerSessionId = idAllocator.derive.providerSession({
          providerInstanceId: modelSelection.instanceId,
        });
        yield* eventSink.write({
          events: [
            yield* makeThreadCreatedEvent({ idAllocator, threadId: owner, now }),
            yield* makeThreadCreatedEvent({ idAllocator, threadId, now }),
          ],
        });
        const runtime = yield* manager.open({
          threadId: owner,
          providerSessionId,
          modelSelection,
          runtimePolicy,
        });
        const resume = runtime.resumeThread({
          threadId,
          providerThread: makeProviderThread({
            idAllocator,
            threadId,
            providerSessionId,
            now,
            nativeThreadId: "native-resolve-stop",
          }),
        });
        yield* resume;
        yield* manager.detach({ providerSessionId, threadId });
        const config = yield* mcpSessions.read(threadId);
        assert.isDefined(config);
        const token = config!.authorizationHeader.replace(/^Bearer\s+/, "");

        yield* Ref.set(armed, true);
        const stopped = yield* resume.pipe(Effect.forkChild({ startImmediately: true }));
        yield* Deferred.await(paused);
        yield* Fiber.interrupt(stopped);

        yield* manager.release({ providerSessionId, reason: "manual_shutdown" });
        assert.isUndefined(yield* registry.resolve(token));
      }).pipe(
        Effect.provide(
          layerTest({ state, idleTimeoutMs: 60_000, pauseResolve: { armed, paused } }),
        ),
      );
    }),
);

it.effect("ProviderSessionManagerV2 duplicate detach preserves replacement MCP credentials", () =>
  Effect.gen(function* () {
    const state = yield* Ref.make(emptyState);
    const mcpConfigs = yield* Ref.make<
      ReadonlyArray<McpProviderSession.McpProviderSessionConfig | undefined>
    >([]);
    const effect = Effect.gen(function* () {
      const eventSink = yield* EventSink.EventSinkV2;
      const idAllocator = yield* IdAllocator.IdAllocatorV2;
      const manager = yield* ProviderSessionManager.ProviderSessionManagerV2;
      const registry = yield* McpSessionRegistry.McpSessionRegistry;
      const mcpSessions = yield* McpProviderSessions.McpProviderSessions;
      const now = yield* DateTime.now;
      const threadId = ThreadId.make("thread-provider-session-manager-replacement-mcp");
      const oldSessionId = yield* idAllocator.allocate.providerSession({
        providerInstanceId: modelSelection.instanceId,
        threadId,
      });
      const replacementSessionId = yield* idAllocator.allocate.providerSession({
        providerInstanceId: modelSelection.instanceId,
        threadId,
      });

      yield* eventSink.write({
        events: [yield* makeThreadCreatedEvent({ idAllocator, threadId, now })],
      });
      yield* manager.open({
        threadId,
        providerSessionId: oldSessionId,
        modelSelection,
        runtimePolicy,
      });
      yield* manager.detach({ providerSessionId: oldSessionId, threadId });
      yield* manager.open({
        threadId,
        providerSessionId: replacementSessionId,
        modelSelection,
        runtimePolicy,
      });

      const replacement = (yield* Ref.get(mcpConfigs)).at(-1);
      assert.isDefined(replacement);
      const replacementToken = replacement?.authorizationHeader.replace(/^Bearer\s+/, "");
      assert.isDefined(replacementToken);
      assert.equal(
        (yield* mcpSessions.read(threadId))?.providerSessionId,
        replacement?.providerSessionId,
      );

      yield* manager.detach({ providerSessionId: oldSessionId, threadId });

      assert.equal(
        (yield* mcpSessions.read(threadId))?.providerSessionId,
        replacement?.providerSessionId,
      );
      assert.equal((yield* registry.resolve(replacementToken!))?.thread.threadId, threadId);
    });

    yield* effect.pipe(
      Effect.provide(
        layerTest({
          state,
          idleTimeoutMs: 1_000,
          capabilities: ExclusiveCapabilities,
          mcpConfigs,
        }),
      ),
    );
  }),
);

it.effect(
  "ProviderSessionManagerV2 keeps a thread's MCP credential stable across detach and re-attach on a shared session",
  () =>
    Effect.gen(function* () {
      const state = yield* Ref.make(emptyState);
      const mcpConfigs = yield* Ref.make<
        ReadonlyArray<McpProviderSession.McpProviderSessionConfig | undefined>
      >([]);
      const effect = Effect.gen(function* () {
        const eventSink = yield* EventSink.EventSinkV2;
        const idAllocator = yield* IdAllocator.IdAllocatorV2;
        const manager = yield* ProviderSessionManager.ProviderSessionManagerV2;
        const registry = yield* McpSessionRegistry.McpSessionRegistry;
        const mcpSessions = yield* McpProviderSessions.McpProviderSessions;
        const now = yield* DateTime.now;
        const threadId = ThreadId.make("thread-provider-session-manager-stable-mcp");
        const providerSessionId = yield* idAllocator.allocate.providerSession({
          providerInstanceId: modelSelection.instanceId,
          threadId,
        });

        yield* eventSink.write({
          events: [yield* makeThreadCreatedEvent({ idAllocator, threadId, now })],
        });
        yield* manager.open({
          threadId,
          providerSessionId,
          modelSelection,
          runtimePolicy,
        });

        const original = (yield* Ref.get(mcpConfigs)).at(-1);
        assert.isDefined(original);
        const originalToken = original?.authorizationHeader.replace(/^Bearer\s+/, "");
        assert.isDefined(originalToken);

        yield* manager.detach({ providerSessionId, threadId, detail: "Workspace changed." });
        assert.equal(
          (yield* registry.resolve(originalToken!))?.thread.threadId,
          threadId,
          "detach must not revoke the credential the live provider process still holds",
        );

        yield* manager.open({
          threadId,
          providerSessionId,
          modelSelection,
          runtimePolicy,
        });
        assert.equal(
          (yield* mcpSessions.read(threadId))?.providerSessionId,
          original?.providerSessionId,
          "re-attach must reuse the existing credential, not rotate it",
        );
        assert.equal((yield* registry.resolve(originalToken!))?.thread.threadId, threadId);

        yield* manager.close(providerSessionId);
        assert.isUndefined(yield* registry.resolve(originalToken!));
      });

      yield* effect.pipe(
        Effect.provide(
          layerTest({
            state,
            idleTimeoutMs: 1_000,
            mcpConfigs,
          }),
        ),
      );
    }),
);

it.effect(
  "ProviderSessionManagerV2 protects a reused credential from a predecessor release during open",
  () =>
    Effect.gen(function* () {
      const state = yield* Ref.make(emptyState);
      const mcpConfigs = yield* Ref.make<
        ReadonlyArray<McpProviderSession.McpProviderSessionConfig | undefined>
      >([]);
      const duringOpen = yield* Ref.make<Effect.Effect<void>>(Effect.void);
      const effect = Effect.gen(function* () {
        const eventSink = yield* EventSink.EventSinkV2;
        const idAllocator = yield* IdAllocator.IdAllocatorV2;
        const manager = yield* ProviderSessionManager.ProviderSessionManagerV2;
        const registry = yield* McpSessionRegistry.McpSessionRegistry;
        const mcpSessions = yield* McpProviderSessions.McpProviderSessions;
        const now = yield* DateTime.now;
        const threadId = ThreadId.make("thread-provider-session-manager-open-race");
        const s1 = yield* idAllocator.allocate.providerSession({
          providerInstanceId: modelSelection.instanceId,
          threadId,
        });
        const s2 = yield* idAllocator.allocate.providerSession({
          providerInstanceId: modelSelection.instanceId,
          threadId,
        });

        yield* eventSink.write({
          events: [yield* makeThreadCreatedEvent({ idAllocator, threadId, now })],
        });
        yield* manager.open({ threadId, providerSessionId: s1, modelSelection, runtimePolicy });
        const original = (yield* Ref.get(mcpConfigs)).at(-1);
        const originalToken = original?.authorizationHeader.replace(/^Bearer\s+/, "");
        assert.isDefined(originalToken);
        yield* manager.detach({ providerSessionId: s1, threadId });

        // ACP and OpenCode consume credentials during openSession; predecessor release must not revoke them before entry publication.
        yield* Ref.set(duringOpen, manager.close(s1).pipe(Effect.orDie));
        yield* manager.open({ threadId, providerSessionId: s2, modelSelection, runtimePolicy });

        const slot = yield* mcpSessions.read(threadId);
        assert.equal(
          slot?.providerSessionId,
          original?.providerSessionId,
          "the credential the adapter was configured with must remain current",
        );
        assert.equal(
          (yield* registry.resolve(originalToken!))?.thread.threadId,
          threadId,
          "the predecessor release must not revoke a credential reserved by an in-flight open",
        );
        yield* manager.close(s2);
      });

      yield* effect.pipe(
        Effect.provide(
          layerTest({
            state,
            idleTimeoutMs: 1_000,
            mcpConfigs,
            beforeOpen: (input) =>
              input.providerSessionId === undefined
                ? Effect.void
                : Ref.get(duringOpen).pipe(
                    Effect.flatten,
                    Effect.tap(() => Ref.set(duringOpen, Effect.void)),
                  ),
          }),
        ),
      );
    }),
);

it.effect("ProviderSessionManagerV2 terminal detach revokes the thread's MCP credential", () =>
  Effect.gen(function* () {
    const state = yield* Ref.make(emptyState);
    const mcpConfigs = yield* Ref.make<
      ReadonlyArray<McpProviderSession.McpProviderSessionConfig | undefined>
    >([]);
    const effect = Effect.gen(function* () {
      const eventSink = yield* EventSink.EventSinkV2;
      const idAllocator = yield* IdAllocator.IdAllocatorV2;
      const manager = yield* ProviderSessionManager.ProviderSessionManagerV2;
      const registry = yield* McpSessionRegistry.McpSessionRegistry;
      const mcpSessions = yield* McpProviderSessions.McpProviderSessions;
      const now = yield* DateTime.now;
      const threadId = ThreadId.make("thread-provider-session-manager-terminal-detach");
      const providerSessionId = yield* idAllocator.allocate.providerSession({
        providerInstanceId: modelSelection.instanceId,
        threadId,
      });

      yield* eventSink.write({
        events: [yield* makeThreadCreatedEvent({ idAllocator, threadId, now })],
      });
      yield* manager.open({ threadId, providerSessionId, modelSelection, runtimePolicy });
      const issued = (yield* Ref.get(mcpConfigs)).at(-1);
      const token = issued?.authorizationHeader.replace(/^Bearer\s+/, "");
      assert.isDefined(yield* registry.resolve(token!));

      yield* manager.detach({
        providerSessionId,
        threadId,
        detail: "Thread deleted.",
        revokeMcpCredential: true,
      });
      assert.isUndefined(yield* registry.resolve(token!));
      assert.isUndefined(yield* mcpSessions.read(threadId));
    });

    yield* effect.pipe(Effect.provide(layerTest({ state, idleTimeoutMs: 1_000, mcpConfigs })));
  }),
);

it.effect(
  "ProviderSessionManagerV2 stops serving prompt suggestions once a thread is deleted",
  () =>
    Effect.gen(function* () {
      const state = yield* Ref.make(emptyState);
      const effect = Effect.gen(function* () {
        const eventSink = yield* EventSink.EventSinkV2;
        const idAllocator = yield* IdAllocator.IdAllocatorV2;
        const manager = yield* ProviderSessionManager.ProviderSessionManagerV2;
        const now = yield* DateTime.now;
        const threadId = ThreadId.make("thread-provider-session-manager-suggestion");
        const providerSessionId = yield* idAllocator.allocate.providerSession({
          providerInstanceId: modelSelection.instanceId,
          threadId,
        });
        const created = yield* makeThreadCreatedEvent({ idAllocator, threadId, now });
        yield* eventSink.write({ events: [created] });
        yield* manager.open({ threadId, providerSessionId, modelSelection, runtimePolicy });
        const queue = (yield* Ref.get(state)).eventQueues.get(String(providerSessionId));
        const runId = idAllocator.derive.run({ threadId, ordinal: 1 });
        const suggest = (text: string) =>
          Queue.offer(queue!, {
            type: "prompt_suggestion.updated",
            driver: CODEX_DRIVER,
            threadId,
            runId,
            text,
          });
        const received = yield* Queue.unbounded<OrchestrationV2PromptSuggestion>();
        yield* manager.subscribePromptSuggestion(threadId).pipe(
          Stream.runForEach((suggestion) => Queue.offer(received, suggestion)),
          Effect.forkScoped,
        );
        assert.isNull(yield* Queue.take(received));

        yield* suggest("add tests");
        assert.deepEqual(yield* Queue.take(received), { runId, text: "add tests" });

        yield* eventSink.write({
          events: [
            {
              ...created,
              id: yield* idAllocator.allocate.event({ threadId }),
              type: "thread.deleted",
              payload: { ...created.payload, deletedAt: now },
            },
          ],
        });
        // A late Codex sample can land after deletion; the open subscription must drop it.
        yield* suggest("ship it");
        assert.isNull(yield* Queue.take(received));
      });

      yield* effect.pipe(Effect.scoped, Effect.provide(layerTest({ state, idleTimeoutMs: 1_000 })));
    }),
);

const openSessionWithBackgroundCommand = (fixtureName: string) =>
  Effect.gen(function* () {
    const eventSink = yield* EventSink.EventSinkV2;
    const idAllocator = yield* IdAllocator.IdAllocatorV2;
    const manager = yield* ProviderSessionManager.ProviderSessionManagerV2;
    const now = yield* DateTime.now;
    const threadId = yield* idAllocator.allocate.thread({
      fixtureName,
      projectId: yield* idAllocator.allocate.project({ fixtureName }),
    });
    const providerSessionId = yield* idAllocator.allocate.providerSession({
      providerInstanceId: modelSelection.instanceId,
      threadId,
    });
    const otherProviderSessionId = yield* idAllocator.allocate.providerSession({
      providerInstanceId: modelSelection.instanceId,
      threadId,
    });
    const pendingBackgroundTasks = [
      { taskId: "dev-server", kind: "command", description: "python3 -m http.server" },
    ] as const;
    const providerThreads = [
      {
        ...makeProviderThread({ idAllocator, threadId, providerSessionId, now }),
        pendingBackgroundTasks,
      },
      {
        ...makeProviderThread({
          idAllocator,
          threadId,
          providerSessionId: otherProviderSessionId,
          now,
          nativeThreadId: "native-thread-other-session",
        }),
        pendingBackgroundTasks,
      },
    ];
    const writeProviderThread = (payload: OrchestrationV2ProviderThread) =>
      Effect.gen(function* () {
        yield* eventSink.write({
          events: [
            {
              id: yield* idAllocator.allocate.event({ threadId }),
              type: "provider-thread.updated",
              threadId,
              driver: CODEX_DRIVER,
              occurredAt: now,
              payload,
            },
          ],
        });
      });
    yield* eventSink.write({
      events: [yield* makeThreadCreatedEvent({ idAllocator, threadId, now })],
    });
    yield* Effect.forEach(providerThreads, writeProviderThread);
    const toolCall = (
      nativeItemId: string,
      providerThread: OrchestrationV2ProviderThread,
      status: "running" | "completed",
      startedAt: DateTime.Utc,
    ) =>
      ({
        id: idAllocator.derive.turnItemFromProviderItem({ driver: CODEX_DRIVER, nativeItemId }),
        threadId,
        runId: null,
        nodeId: null,
        providerThreadId: providerThread.id,
        providerTurnId: null,
        nativeItemRef: null,
        parentItemId: null,
        ordinal: 1,
        status,
        title: null,
        startedAt,
        completedAt: status === "completed" ? startedAt : null,
        updatedAt: startedAt,
        type: "dynamic_tool",
        toolName: "mcp__t3-code__t3_worktree_handoff",
        input: {},
      }) satisfies OrchestrationV2TurnItem;
    const cutOffNodeId = idAllocator.derive.nodeFromProviderItem({
      driver: CODEX_DRIVER,
      nativeItemId: "cut-off",
    });
    const seededToolCalls = {
      cutOff: { ...toolCall("cut-off", providerThreads[0]!, "running", now), nodeId: cutOffNodeId },
      finished: toolCall("finished", providerThreads[0]!, "completed", now),
      otherSession: toolCall("other-session", providerThreads[1]!, "running", now),
      // Started by a replacement session after the release.
      replacement: toolCall(
        "replacement",
        providerThreads[0]!,
        "running",
        DateTime.add(now, { hours: 1 }),
      ),
    };
    const writeToolCall = (payload: OrchestrationV2TurnItem) =>
      Effect.gen(function* () {
        yield* eventSink.write({
          events: [
            {
              id: yield* idAllocator.allocate.event({ threadId }),
              type: "turn-item.updated",
              threadId,
              driver: CODEX_DRIVER,
              occurredAt: now,
              payload,
            },
          ],
        });
      });
    yield* eventSink.write({
      events: [
        {
          id: yield* idAllocator.allocate.event({ threadId }),
          type: "node.updated",
          threadId,
          nodeId: cutOffNodeId,
          driver: CODEX_DRIVER,
          occurredAt: now,
          payload: {
            id: cutOffNodeId,
            threadId,
            runId: null,
            parentNodeId: null,
            rootNodeId: cutOffNodeId,
            kind: "tool_call",
            status: "running",
            countsForRun: true,
            providerThreadId: providerThreads[0]!.id,
            providerTurnId: null,
            nativeItemRef: null,
            runtimeRequestId: null,
            checkpointScopeId: null,
            startedAt: now,
            completedAt: null,
          },
        },
      ],
    });
    yield* Effect.forEach(Object.values(seededToolCalls), writeToolCall);
    const cutOffNodeStatus = Effect.gen(function* () {
      const projectionStore = yield* ProjectionStore.ProjectionStoreV2;
      const projection = yield* projectionStore.getThreadProjection(threadId);
      return projection.nodes.find((node) => node.id === cutOffNodeId)?.status;
    });
    // A background native subagent that outlived its completed run; Claude records no provider thread on it.
    const nativeSubagentRunId = idAllocator.derive.run({ threadId, ordinal: 1 });
    const nativeSubagentId = idAllocator.derive.nodeFromProviderItem({
      driver: CODEX_DRIVER,
      nativeItemId: "background-agent",
    });
    yield* eventSink.write({
      events: [
        {
          id: yield* idAllocator.allocate.event({ threadId }),
          type: "subagent.updated",
          threadId,
          occurredAt: now,
          payload: {
            id: nativeSubagentId,
            threadId,
            runId: nativeSubagentRunId,
            parentNodeId: idAllocator.derive.rootNode({ runId: nativeSubagentRunId }),
            origin: "provider_native",
            createdBy: "agent",
            driver: CODEX_DRIVER,
            providerInstanceId: modelSelection.instanceId,
            providerThreadId: null,
            childThreadId: null,
            nativeTaskRef: {
              driver: CODEX_DRIVER,
              nativeId: "background-agent",
              strength: "strong",
            },
            prompt: "sleep 150; echo done",
            title: "Background agent",
            model: null,
            status: "running",
            result: null,
            startedAt: now,
            completedAt: null,
            updatedAt: now,
          },
        },
      ],
    });
    yield* manager.open({ threadId, providerSessionId, modelSelection, runtimePolicy });
    const nativeSubagentStatus = Effect.gen(function* () {
      const projectionStore = yield* ProjectionStore.ProjectionStoreV2;
      const projection = yield* projectionStore.getThreadProjection(threadId);
      return projection.subagents.find((subagent) => subagent.id === nativeSubagentId)?.status;
    });
    const toolCallStatus = (id: OrchestrationV2TurnItem["id"]) =>
      Effect.gen(function* () {
        const projectionStore = yield* ProjectionStore.ProjectionStoreV2;
        const projection = yield* projectionStore.getThreadProjection(threadId);
        return projection.turnItems.find((item) => item.id === id)?.status;
      });
    const toolCalls = Effect.gen(function* () {
      const statusOf = (seeded: OrchestrationV2TurnItem) => toolCallStatus(seeded.id);
      return {
        cutOff: yield* statusOf(seededToolCalls.cutOff),
        finished: yield* statusOf(seededToolCalls.finished),
        otherSession: yield* statusOf(seededToolCalls.otherSession),
        replacement: yield* statusOf(seededToolCalls.replacement),
      };
    });
    const rosters = Effect.gen(function* () {
      const projectionStore = yield* ProjectionStore.ProjectionStoreV2;
      const projection = yield* projectionStore.getThreadProjection(threadId);
      return providerThreads.map((seeded) =>
        (
          projection.providerThreads.find((thread) => thread.id === seeded.id)
            ?.pendingBackgroundTasks ?? []
        ).map((task) => task.taskId),
      );
    });
    return {
      threadId,
      providerSessionId,
      providerThreads,
      writeProviderThread,
      rosters,
      seededToolCalls,
      writeToolCall,
      toolCalls,
      toolCallStatus,
      nativeSubagentStatus,
      cutOffNodeStatus,
    };
  });

// regression: #15993 a worktree handoff left its tool call running, so the thread stayed Waiting
it.effect.each(["detach", "stream failure", "provider stop", "early close"] as const)(
  "ProviderSessionManagerV2 clears background work after queued events drain on %s",
  (release) =>
    Effect.gen(function* () {
      const state = yield* Ref.make(emptyState);
      const effect = Effect.gen(function* () {
        const manager = yield* ProviderSessionManager.ProviderSessionManagerV2;
        const {
          threadId,
          providerSessionId,
          rosters,
          toolCalls,
          seededToolCalls,
          writeToolCall,
          nativeSubagentStatus,
          cutOffNodeStatus,
        } = yield* openSessionWithBackgroundCommand("provider-session-manager-detach-roster");
        const runtime = Option.getOrThrow(yield* manager.get(providerSessionId));
        const subscription = yield* runtime.subscribeEvents!;
        const consuming = yield* Deferred.make<void>();
        const resume = yield* Deferred.make<void>();
        const consumer = yield* subscription.events.pipe(
          Stream.tap(() =>
            Deferred.succeed(consuming, undefined).pipe(
              Effect.andThen(Deferred.await(resume)),
              Effect.andThen(writeToolCall(seededToolCalls.cutOff)),
            ),
          ),
          (events) => (release === "early close" ? events.pipe(Stream.take(1)) : events),
          Stream.runDrain,
          Effect.exit,
          Effect.forkScoped,
        );
        const queue = (yield* Ref.get(state)).eventQueues.get(String(providerSessionId))!;
        yield* Queue.offer(queue, {
          type: "provider_session.updated",
          driver: CODEX_DRIVER,
          providerSession: runtime.providerSession,
        });
        yield* Deferred.await(consuming);
        assert.deepStrictEqual(yield* rosters, [["dev-server"], ["dev-server"]]);

        const eventSink = yield* EventSink.EventSinkV2;
        const afterSequence = yield* eventSink.latestSequence({ threadId });
        if (release === "detach" || release === "early close") {
          yield* manager.detach({ providerSessionId, threadId, detail: "Workspace changed." });
        } else {
          if (release === "provider stop") {
            yield* Queue.offer(queue, {
              type: "provider_session.updated",
              driver: CODEX_DRIVER,
              providerSession: { ...runtime.providerSession, status: "stopped" },
            });
          }
          yield* Queue.end(queue);
        }
        const interrupts = (count: number) =>
          eventSink.stream({ threadId, afterSequence }).pipe(
            Stream.filter(
              ({ event }) =>
                event.type === "turn-item.updated" &&
                event.payload.id === seededToolCalls.cutOff.id &&
                event.payload.status === "interrupted",
            ),
            Stream.take(count),
            Stream.runDrain,
          );
        yield* interrupts(1);
        yield* Deferred.succeed(resume, undefined);
        const consumed = yield* Fiber.join(consumer);
        assert.equal(
          Exit.isFailure(consumed),
          release !== "provider stop" && release !== "early close",
        );
        // regression: #22971 only a detach names its thread, so a handoff run can settle on it.
        assert.equal(
          Exit.isFailure(consumed)
            ? (Cause.squash(consumed.cause) as ProviderAdapter.ProviderAdapterEventStreamError)
                .detachedThreadId
            : undefined,
          release === "detach" ? threadId : undefined,
        );
        // A run ends the work it tracks only when the adapter reported its runtime failing.
        assert.equal(
          Exit.isFailure(consumed)
            ? (Cause.squash(consumed.cause) as ProviderAdapter.ProviderAdapterEventStreamError)
                .raisedByT3
            : undefined,
          Exit.isFailure(consumed) ? true : undefined,
        );
        yield* interrupts(2);

        assert.isTrue(Option.isNone(yield* manager.get(providerSessionId)));
        assert.deepStrictEqual(yield* rosters, [[], ["dev-server"]]);
        assert.deepStrictEqual(yield* toolCalls, {
          cutOff: "interrupted",
          finished: "completed",
          otherSession: "running",
          replacement: "running",
        });
        assert.equal(yield* cutOffNodeStatus, "interrupted");
        // regression: #36548 a native subagent the dead process ran stayed running after its run completed
        assert.notInclude(["pending", "running", "waiting"], yield* nativeSubagentStatus);
      });

      yield* effect.pipe(
        Effect.provide(
          layerTest({ state, idleTimeoutMs: 60_000, capabilities: ExclusiveCapabilities }),
        ),
      );
    }),
);

it.effect.each(["a runtime whose tasks can outlive it", "server shutdown"] as const)(
  "ProviderSessionManagerV2 keeps the background work after the release of %s",
  (release) =>
    Effect.gen(function* () {
      const state = yield* Ref.make(emptyState);
      const effect = Effect.gen(function* () {
        const manager = yield* ProviderSessionManager.ProviderSessionManagerV2;
        const { providerSessionId, rosters, toolCalls } = yield* openSessionWithBackgroundCommand(
          "provider-session-manager-outliving-roster",
        );

        yield* release === "server shutdown"
          ? manager.release({ providerSessionId, reason: "server_shutdown" })
          : manager.close(providerSessionId);

        assert.deepStrictEqual(yield* rosters, [["dev-server"], ["dev-server"]]);
        assert.equal((yield* toolCalls).cutOff, "running");
      });

      yield* effect.pipe(
        Effect.provide(
          layerTest({
            state,
            idleTimeoutMs: 60_000,
            ...(release === "server shutdown" ? {} : { backgroundTasksEndWithProcess: false }),
          }),
        ),
      );
    }),
);

// regression: #40147 a provider process exit lost settled runs' background work with no note or wake
it.effect.each(["stream failure", "detach"] as const)(
  "ProviderSessionManagerV2 notes and wakes the run whose background work a %s cancels",
  (release) =>
    Effect.gen(function* () {
      const state = yield* Ref.make(emptyState);
      const effect = Effect.gen(function* () {
        const manager = yield* ProviderSessionManager.ProviderSessionManagerV2;
        const eventSink = yield* EventSink.EventSinkV2;
        const idAllocator = yield* IdAllocator.IdAllocatorV2;
        const projectionStore = yield* ProjectionStore.ProjectionStoreV2;
        const outbox = yield* EffectOutbox.EffectOutboxV2;
        const { threadId, providerSessionId, providerThreads, seededToolCalls } =
          yield* openSessionWithBackgroundCommand("provider-session-manager-exit-note");
        const now = yield* DateTime.now;
        const runId = idAllocator.derive.run({ threadId, ordinal: 1 });
        const rootNodeId = idAllocator.derive.rootNode({ runId });
        yield* eventSink.write({
          events: [
            {
              id: yield* idAllocator.allocate.event({ threadId }),
              type: "run.created",
              threadId,
              runId,
              nodeId: rootNodeId,
              driver: CODEX_DRIVER,
              occurredAt: now,
              payload: {
                id: runId,
                threadId,
                ordinal: 1,
                providerInstanceId: modelSelection.instanceId,
                modelSelection,
                providerThreadId: providerThreads[0]!.id,
                userMessageId: MessageId.make("message:provider-session-manager-exit-note"),
                rootNodeId,
                activeAttemptId: null,
                status: "completed",
                requestedAt: now,
                startedAt: now,
                completedAt: now,
                checkpointId: null,
                contextHandoffId: null,
              },
            },
          ],
        });
        const afterSequence = yield* eventSink.latestSequence({ threadId });
        const expectedWork: ReadonlyArray<OrchestrationV2RestartCancelledBackgroundWork> = [
          {
            kind: "shell",
            label: "python3 -m http.server (id dev-server)",
            id: "dev-server",
          },
          {
            kind: "task",
            label: "mcp__t3-code__t3_worktree_handoff",
            id: seededToolCalls.cutOff.id,
          },
        ];
        const continuation = outbox.get(`effect:restart-continuation:${runId}`);
        if (release === "detach") {
          yield* manager.detach({ providerSessionId, threadId, detail: "Workspace changed." });
          assert.isTrue(Option.isNone(yield* continuation));
        } else {
          yield* Queue.end((yield* Ref.get(state)).eventQueues.get(String(providerSessionId))!);
          yield* eventSink.stream({ threadId, afterSequence }).pipe(
            Stream.filter(
              ({ event }) =>
                event.type === "run.background-work-cancelled" &&
                event.payload.restartCancelledBackgroundWork.length === expectedWork.length,
            ),
            Stream.take(1),
            Stream.runDrain,
          );
          assert.deepStrictEqual(Option.getOrUndefined(yield* continuation)?.request, {
            type: "provider-runtime.continue",
            sourceRunId: runId,
            cause: "provider_exit",
          });
        }
        const { runs } = yield* projectionStore.getThreadRecords(threadId, ["runs"]);
        assert.deepStrictEqual(
          runs.find((run) => run.id === runId)?.restartCancelledBackgroundWork,
          release === "detach" ? undefined : expectedWork,
        );
      });

      yield* effect.pipe(
        Effect.provide(
          layerTest({ state, idleTimeoutMs: 60_000, capabilities: ExclusiveCapabilities }),
        ),
      );
    }),
);

// regression: #19355 settled and idle-released threads stayed Waiting
it.effect("ProviderSessionManagerV2 keeps provider updates that land while release clears", () =>
  Effect.gen(function* () {
    const state = yield* Ref.make(emptyState);
    const beforeUnchangedWrite = yield* Ref.make<Effect.Effect<void>>(Effect.void);
    const beforeTurnItemsWrite = yield* Ref.make<ReadonlyArray<Effect.Effect<void>>>([]);
    const effect = Effect.gen(function* () {
      const manager = yield* ProviderSessionManager.ProviderSessionManagerV2;
      const {
        providerSessionId,
        providerThreads,
        writeProviderThread,
        rosters,
        seededToolCalls,
        writeToolCall,
        toolCallStatus,
      } = yield* openSessionWithBackgroundCommand("provider-session-manager-raced-roster");
      // Before each of the first four cleanup writes, one of these calls completes late. The
      // completion must win, and the conflicts must not stop the open calls from being interrupted.
      const lateCompleted = ["late-1", "late-2", "late-3", "late-4"].map((name) => ({
        ...seededToolCalls.cutOff,
        id: TurnItemId.make(`turn-item:${name}`),
      }));
      // Read after the late calls, so one write for all items would run out of tries first.
      const lastOpen = { ...seededToolCalls.cutOff, id: TurnItemId.make("turn-item:last-open") };
      yield* Effect.forEach([...lateCompleted, lastOpen], writeToolCall);
      const storedLate = {
        ...seededToolCalls.cutOff,
        id: TurnItemId.make("turn-item:stored-late"),
      };
      const storedInCleanPass = {
        ...seededToolCalls.cutOff,
        id: TurnItemId.make("turn-item:stored-in-clean-pass"),
      };
      const complete = (item: OrchestrationV2TurnItem) =>
        writeToolCall({ ...item, status: "completed" });
      // One hook runs before each cleanup write. The first pass writes the cut-off call, the
      // four late calls and the last open call; the second pass writes the cut-off call again
      // and the call stored late; the third pass writes the call stored in the clean pass.
      yield* Ref.set(
        beforeTurnItemsWrite,
        [
          // The cut-off call gets an update that keeps it open, so it needs a second pass, and
          // the dead session stores one more call.
          complete(lateCompleted[0]!).pipe(
            Effect.andThen(writeToolCall({ ...seededToolCalls.cutOff, title: "late output" })),
            Effect.andThen(writeToolCall(storedLate)),
          ),
          complete(lateCompleted[1]!),
          complete(lateCompleted[2]!),
          complete(lateCompleted[3]!),
          Effect.void,
          Effect.void,
          // The second pass has no conflict, but one more call lands during it.
          writeToolCall(storedInCleanPass),
        ].map(Effect.orDie),
      );
      const seeded = providerThreads[0]!;
      yield* Ref.set(
        beforeUnchangedWrite,
        writeProviderThread({
          ...seeded,
          pendingBackgroundTasks: [
            ...seeded.pendingBackgroundTasks,
            { taskId: "replacement-task", kind: "command" },
          ],
        }).pipe(Effect.orDie),
      );

      yield* manager.close(providerSessionId);

      assert.deepStrictEqual(yield* rosters, [["replacement-task"], ["dev-server"]]);
      const statuses = Object.fromEntries(
        yield* Effect.forEach(
          [seededToolCalls.cutOff, ...lateCompleted, lastOpen, storedLate, storedInCleanPass],
          (item) => toolCallStatus(item.id).pipe(Effect.map((status) => [item.id, status])),
        ),
      );
      assert.deepStrictEqual(statuses, {
        [seededToolCalls.cutOff.id]: "interrupted",
        ...Object.fromEntries(lateCompleted.map((item) => [item.id, "completed"])),
        [lastOpen.id]: "interrupted",
        [storedLate.id]: "interrupted",
        [storedInCleanPass.id]: "interrupted",
      });
    });

    yield* effect.pipe(
      Effect.provide(
        layerTest({ state, idleTimeoutMs: 60_000, beforeUnchangedWrite, beforeTurnItemsWrite }),
      ),
    );
  }),
);

it.effect(
  "ProviderSessionManagerV2 does not idle-release a session that turns busy during the pending-work check",
  () =>
    Effect.gen(function* () {
      const state = yield* Ref.make(emptyState);
      const firstCheck = yield* Ref.make(true);
      const checkEntered = yield* Deferred.make<void>();
      const checkGate = yield* Deferred.make<void>();
      const effect = Effect.gen(function* () {
        const eventSink = yield* EventSink.EventSinkV2;
        const idAllocator = yield* IdAllocator.IdAllocatorV2;
        const manager = yield* ProviderSessionManager.ProviderSessionManagerV2;
        const projectionStore = yield* ProjectionStore.ProjectionStoreV2;
        const now = yield* DateTime.now;
        const projectId = yield* idAllocator.allocate.project({
          fixtureName: "provider-session-manager-busy-during-check",
        });
        const threadId = yield* idAllocator.allocate.thread({
          fixtureName: "provider-session-manager-busy-during-check",
          projectId,
        });
        const providerSessionId = yield* idAllocator.allocate.providerSession({
          providerInstanceId: modelSelection.instanceId,
          threadId,
        });
        const providerThread = makeProviderThread({
          idAllocator,
          threadId,
          providerSessionId,
          now,
        });
        const runId = idAllocator.derive.run({ threadId, ordinal: 1 });
        const attemptId = idAllocator.derive.runAttempt({ runId, attemptOrdinal: 1 });
        const rootNodeId = idAllocator.derive.rootNode({ runId });
        const providerTurnId = idAllocator.derive.providerTurn({
          driver: CODEX_DRIVER,
          nativeTurnId: "native-turn-busy-during-check",
        });

        yield* eventSink.write({
          events: [yield* makeThreadCreatedEvent({ idAllocator, threadId, now })],
        });
        const runtime = yield* manager.open({
          threadId,
          providerSessionId,
          modelSelection,
          runtimePolicy,
        });
        yield* runtime.events.pipe(Stream.runDrain, Effect.forkScoped);
        const appThread = (yield* projectionStore.getThreadProjection(threadId)).thread;

        yield* TestClock.adjust("1 second");
        yield* Deferred.await(checkEntered);

        const turnFiber = yield* runtime
          .startTurn({
            appThread,
            threadId,
            runId,
            runOrdinal: 1,
            providerTurnOrdinal: 1,
            attemptId,
            rootNodeId,
            providerThread,
            message: {
              createdBy: "user",
              creationSource: "web",
              messageId: yield* idAllocator.allocate.message({ threadId, ordinal: 1 }),
              text: "hello",
              attachments: [],
            },
            modelSelection,
            runtimePolicy,
          })
          .pipe(Effect.forkDetach);
        for (let i = 0; i < 10; i += 1) {
          yield* Effect.yieldNow;
        }
        yield* Deferred.succeed(checkGate, undefined);
        yield* Fiber.join(turnFiber);
        yield* Effect.yieldNow;

        assert.isTrue(Option.isSome(yield* manager.get(providerSessionId)));
        assert.equal((yield* Ref.get(state)).closeCount, 0);

        const queue = (yield* Ref.get(state)).eventQueues.get(String(providerSessionId));
        assert.isDefined(queue);
        yield* Queue.offer(queue!, {
          type: "turn.terminal",
          driver: CODEX_DRIVER,
          providerThreadId: providerThread.id,
          providerTurnId,
          runOrdinal: 1,
          status: "completed",
          failure: null,
          threadDisposition: "reusable",
        });
        yield* TestClock.adjust("1 second");
        yield* Effect.yieldNow;
        assert.isTrue(Option.isNone(yield* manager.get(providerSessionId)));
        assert.equal((yield* Ref.get(state)).closeCount, 1);
      });

      yield* effect.pipe(
        Effect.provide(
          layerTest({
            state,
            idleTimeoutMs: 1000,
            hasPendingBackgroundWork: Effect.uninterruptible(
              Effect.gen(function* () {
                if (yield* Ref.getAndSet(firstCheck, false)) {
                  yield* Deferred.succeed(checkEntered, undefined);
                  yield* Deferred.await(checkGate);
                }
                return false;
              }),
            ),
          }),
        ),
      );
    }),
);

it.effect("ProviderSessionManagerV2 releases sessions when provider event streams fail", () =>
  Effect.gen(function* () {
    const state = yield* Ref.make(emptyState);
    const releaseRecorded = yield* Deferred.make<void>();
    const effect = Effect.gen(function* () {
      const eventSink = yield* EventSink.EventSinkV2;
      const idAllocator = yield* IdAllocator.IdAllocatorV2;
      const manager = yield* ProviderSessionManager.ProviderSessionManagerV2;
      const projectionStore = yield* ProjectionStore.ProjectionStoreV2;
      const now = yield* DateTime.now;
      const projectId = yield* idAllocator.allocate.project({
        fixtureName: "provider-session-manager-stream-error",
      });
      const threadId = yield* idAllocator.allocate.thread({
        fixtureName: "provider-session-manager-stream-error",
        projectId,
      });
      const providerSessionId = yield* idAllocator.allocate.providerSession({
        providerInstanceId: modelSelection.instanceId,
        threadId,
      });

      yield* eventSink.write({
        events: [yield* makeThreadCreatedEvent({ idAllocator, threadId, now })],
      });
      const runtime = yield* manager.open({
        threadId,
        providerSessionId,
        modelSelection,
        runtimePolicy,
      });
      yield* runtime.events.pipe(Stream.runDrain, Effect.ignore, Effect.forkScoped);
      yield* Deferred.await(releaseRecorded);

      const liveSession = yield* manager.get(providerSessionId);
      const runtimeState = yield* Ref.get(state);
      const projection = yield* projectionStore.getThreadProjection(threadId);

      assert.isTrue(Option.isNone(liveSession));
      assert.equal(runtimeState.closeCount, 1);
      assert.equal(projection.providerSessions.at(-1)?.status, "error");
      assert.equal(
        projection.providerSessions.at(-1)?.lastError,
        "The provider event stream closed unexpectedly. Retry the turn; if it keeps failing, check the provider and server logs.",
      );
    });

    yield* effect.pipe(
      Effect.provide(
        layerTest({
          state,
          idleTimeoutMs: 1000,
          failEventStream: true,
          releaseRecorded,
        }),
      ),
    );
  }),
);

it.effect("ProviderSessionManagerV2 marks pending runtime requests non-live on release", () =>
  Effect.gen(function* () {
    const state = yield* Ref.make(emptyState);
    const effect = Effect.gen(function* () {
      const eventSink = yield* EventSink.EventSinkV2;
      const idAllocator = yield* IdAllocator.IdAllocatorV2;
      const manager = yield* ProviderSessionManager.ProviderSessionManagerV2;
      const projectionStore = yield* ProjectionStore.ProjectionStoreV2;
      const now = yield* DateTime.now;
      const projectId = yield* idAllocator.allocate.project({
        fixtureName: "provider-session-manager-request-expire",
      });
      const threadId = yield* idAllocator.allocate.thread({
        fixtureName: "provider-session-manager-request-expire",
        projectId,
      });
      const providerSessionId = yield* idAllocator.allocate.providerSession({
        providerInstanceId: modelSelection.instanceId,
        threadId,
      });
      const providerThread = makeProviderThread({
        idAllocator,
        threadId,
        providerSessionId,
        now,
      });

      yield* eventSink.write({
        events: [yield* makeThreadCreatedEvent({ idAllocator, threadId, now })],
      });
      const pendingRequest = yield* makePendingRuntimeRequestEvents({
        idAllocator,
        threadId,
        providerSessionId,
        providerThread,
        now,
      });
      yield* eventSink.write({ events: pendingRequest.events });
      const historical = yield* makePendingRuntimeRequestEvents({
        idAllocator,
        threadId,
        providerSessionId,
        providerThread,
        now,
      });
      yield* eventSink.write({
        events: historical.events.map((event) =>
          event.type === "runtime-request.updated"
            ? { ...event, payload: { ...event.payload, status: "resolved", resolvedAt: now } }
            : event,
        ),
      });
      assert.deepEqual(
        (yield* projectionStore.getThreadRecords(threadId, ["nodes", "turnItems"], {
          nodeIds: [pendingRequest.nodeId],
          turnItemRequestIds: [pendingRequest.requestId],
        })).turnItems.map((item) => item.id),
        [pendingRequest.events.find((event) => event.type === "turn-item.updated")!.payload.id],
      );
      yield* manager.open({
        threadId,
        providerSessionId,
        modelSelection,
        runtimePolicy,
      });
      yield* manager.release({
        providerSessionId,
        reason: "runtime_error",
        detail: "process exited",
      });

      const projection = yield* projectionStore.getThreadProjection(threadId);
      const request = projection.runtimeRequests.find(
        (request) => request.id === pendingRequest.requestId,
      );
      assert.equal(
        projection.runtimeRequests.find((request) => request.id === historical.requestId)?.status,
        "resolved",
      );
      const requestNode = projection.nodes.find((node) => node.id === request?.nodeId);
      const requestTurnItem = projection.turnItems.find(
        (item) => item.type === "approval_request" && item.requestId === request?.id,
      );

      assert.equal(request?.status, "expired");
      assert.equal(request?.responseCapability.type, "not_resumable");
      assert.equal(requestNode?.status, "failed");
      assert.equal(requestTurnItem?.status, "failed");
    });

    yield* effect.pipe(Effect.provide(layerTest({ state, idleTimeoutMs: 1000 })));
  }),
);
it.effect("ProviderSessionManagerV2 retries release records that failed to persist", () =>
  Effect.gen(function* () {
    const state = yield* Ref.make(emptyState);
    const flaky: FlakyReleaseWrites = {
      failing: yield* Ref.make<"none" | "session" | "session-and-requests">("session"),
      failures: yield* Queue.unbounded<void>(),
    };
    const effect = Effect.gen(function* () {
      const eventSink = yield* EventSink.EventSinkV2;
      const idAllocator = yield* IdAllocator.IdAllocatorV2;
      const manager = yield* ProviderSessionManager.ProviderSessionManagerV2;
      const projectionStore = yield* ProjectionStore.ProjectionStoreV2;
      const now = yield* DateTime.now;
      const threadId = ThreadId.make("thread-provider-session-manager-release-retry");
      const providerSessionId = yield* idAllocator.allocate.providerSession({
        providerInstanceId: modelSelection.instanceId,
        threadId,
      });
      const providerThread = makeProviderThread({ idAllocator, threadId, providerSessionId, now });
      yield* eventSink.write({
        events: [yield* makeThreadCreatedEvent({ idAllocator, threadId, now })],
      });
      const pendingRequest = yield* makePendingRuntimeRequestEvents({
        idAllocator,
        threadId,
        providerSessionId,
        providerThread,
        now,
      });
      yield* eventSink.write({ events: pendingRequest.events });
      yield* manager.open({ threadId, providerSessionId, modelSelection, runtimePolicy });

      assert.isTrue(Exit.isFailure(yield* Effect.exit(manager.close(providerSessionId))));
      yield* Queue.take(flaky.failures);
      const afterClose = yield* projectionStore.getThreadProjection(threadId);
      assert.equal(afterClose.runtimeRequests.at(-1)?.responseCapability.type, "not_resumable");
      assert.equal(afterClose.providerSessions.at(-1)?.status, "ready");

      yield* TestClock.adjust("1 second");
      yield* Queue.take(flaky.failures);
      yield* Ref.set(flaky.failing, "none");
      const stopped = yield* eventSink
        .stream({
          threadId,
          afterSequence: yield* eventSink.latestSequence({ threadId }),
          eventType: "provider-session.updated",
        })
        .pipe(Stream.runHead, Effect.forkScoped);
      yield* TestClock.adjust("1 second");
      yield* Fiber.join(stopped);

      const afterRetry = yield* projectionStore.getThreadProjection(threadId);
      assert.equal(afterRetry.providerSessions.at(-1)?.status, "stopped");
    });

    yield* effect.pipe(
      Effect.provide(layerTest({ state, idleTimeoutMs: 60_000, flakyReleaseWrites: flaky })),
    );
  }),
);

// regression: #15048 runs got stuck after a failed session release
it.effect("ProviderSessionManagerV2 release retries leave a replacement session alone", () =>
  Effect.gen(function* () {
    const state = yield* Ref.make(emptyState);
    const flaky: FlakyReleaseWrites = {
      failing: yield* Ref.make<"none" | "session" | "session-and-requests">("none"),
      failures: yield* Queue.unbounded<void>(),
    };
    const effect = Effect.gen(function* () {
      const eventSink = yield* EventSink.EventSinkV2;
      const idAllocator = yield* IdAllocator.IdAllocatorV2;
      const manager = yield* ProviderSessionManager.ProviderSessionManagerV2;
      const projectionStore = yield* ProjectionStore.ProjectionStoreV2;
      const threadId = ThreadId.make("thread-provider-session-manager-release-replacement");
      const providerSessionId = yield* idAllocator.allocate.providerSession({
        providerInstanceId: modelSelection.instanceId,
        threadId,
      });
      const writePendingRequest = Effect.gen(function* () {
        const now = yield* DateTime.now;
        const request = yield* makePendingRuntimeRequestEvents({
          idAllocator,
          threadId,
          providerSessionId,
          providerThread: makeProviderThread({ idAllocator, threadId, providerSessionId, now }),
          now,
        });
        yield* eventSink.write({ events: request.events });
        return request.requestId;
      });
      yield* eventSink.write({
        events: [
          yield* makeThreadCreatedEvent({ idAllocator, threadId, now: yield* DateTime.now }),
        ],
      });
      const oldRequestId = yield* writePendingRequest;
      yield* manager.open({ threadId, providerSessionId, modelSelection, runtimePolicy });
      yield* Ref.set(flaky.failing, "session-and-requests");
      assert.isTrue(Exit.isFailure(yield* Effect.exit(manager.close(providerSessionId))));
      yield* Queue.take(flaky.failures);
      yield* Queue.take(flaky.failures);
      yield* Ref.set(flaky.failing, "none");

      yield* TestClock.adjust("500 millis");
      yield* manager.open({ threadId, providerSessionId, modelSelection, runtimePolicy });
      const newRequestId = yield* writePendingRequest;
      const replacementStatus = (yield* projectionStore.getThreadProjection(
        threadId,
      )).providerSessions.at(-1)?.status;
      const settled = yield* eventSink
        .stream({
          threadId,
          afterSequence: yield* eventSink.latestSequence({ threadId }),
          eventType: "runtime-request.updated",
        })
        .pipe(Stream.runHead, Effect.forkScoped);
      yield* TestClock.adjust("500 millis");
      yield* Fiber.join(settled);

      const projection = yield* projectionStore.getThreadProjection(threadId);
      const request = (id: typeof oldRequestId) =>
        projection.runtimeRequests.find((candidate) => candidate.id === id);
      assert.equal(request(oldRequestId)?.responseCapability.type, "not_resumable");
      assert.equal(request(newRequestId)?.responseCapability.type, "live");
      assert.equal(projection.providerSessions.at(-1)?.status, replacementStatus);
    });

    yield* effect.pipe(
      Effect.provide(layerTest({ state, idleTimeoutMs: 60_000, flakyReleaseWrites: flaky })),
    );
  }),
);

// regression: #15048 runs got stuck after a failed session release
it.effect("ProviderSessionManagerV2 keeps each failed release's cleanup", () =>
  Effect.gen(function* () {
    const state = yield* Ref.make(emptyState);
    const flaky: FlakyReleaseWrites = {
      failing: yield* Ref.make<"none" | "session" | "session-and-requests">("none"),
      failures: yield* Queue.unbounded<void>(),
    };
    const effect = Effect.gen(function* () {
      const eventSink = yield* EventSink.EventSinkV2;
      const idAllocator = yield* IdAllocator.IdAllocatorV2;
      const manager = yield* ProviderSessionManager.ProviderSessionManagerV2;
      const projectionStore = yield* ProjectionStore.ProjectionStoreV2;
      const now = yield* DateTime.now;
      const firstThreadId = ThreadId.make("thread-provider-session-manager-release-each-a");
      const secondThreadId = ThreadId.make("thread-provider-session-manager-release-each-b");
      const providerSessionId = yield* idAllocator.allocate.providerSession({
        providerInstanceId: modelSelection.instanceId,
        threadId: firstThreadId,
      });
      yield* eventSink.write({
        events: [
          yield* makeThreadCreatedEvent({ idAllocator, threadId: firstThreadId, now }),
          yield* makeThreadCreatedEvent({ idAllocator, threadId: secondThreadId, now }),
        ],
      });
      const secondThreadRequest = yield* makePendingRuntimeRequestEvents({
        idAllocator,
        threadId: secondThreadId,
        providerSessionId,
        providerThread: makeProviderThread({
          idAllocator,
          threadId: secondThreadId,
          providerSessionId,
          now,
        }),
        now,
      });
      yield* eventSink.write({ events: secondThreadRequest.events });
      const failRelease = (failedWrites: number) =>
        Effect.gen(function* () {
          yield* Ref.set(flaky.failing, "session-and-requests");
          assert.isTrue(Exit.isFailure(yield* Effect.exit(manager.close(providerSessionId))));
          yield* Effect.repeat(Queue.take(flaky.failures), { times: failedWrites - 1 });
          yield* Ref.set(flaky.failing, "none");
        });

      yield* manager.open({
        threadId: firstThreadId,
        providerSessionId,
        modelSelection,
        runtimePolicy,
      });
      yield* manager.open({
        threadId: secondThreadId,
        providerSessionId,
        modelSelection,
        runtimePolicy,
      });
      yield* failRelease(2);
      yield* TestClock.adjust("500 millis");
      yield* manager.open({
        threadId: firstThreadId,
        providerSessionId,
        modelSelection,
        runtimePolicy,
      });
      yield* failRelease(1);

      const settled = yield* eventSink
        .stream({
          threadId: secondThreadId,
          afterSequence: yield* eventSink.latestSequence({ threadId: secondThreadId }),
          eventType: "runtime-request.updated",
        })
        .pipe(Stream.runHead, Effect.forkScoped);
      yield* TestClock.adjust("500 millis");
      yield* Fiber.join(settled);

      const projection = yield* projectionStore.getThreadProjection(secondThreadId);
      assert.equal(projection.runtimeRequests.at(-1)?.responseCapability.type, "not_resumable");
    });

    yield* effect.pipe(
      Effect.provide(layerTest({ state, idleTimeoutMs: 60_000, flakyReleaseWrites: flaky })),
    );
  }),
);

it.effect("ProviderSessionManagerV2 settles a request the event pump persists during release", () =>
  Effect.gen(function* () {
    const state = yield* Ref.make(emptyState);
    const flaky: FlakyReleaseWrites = {
      failing: yield* Ref.make<"none" | "session" | "session-and-requests">("none"),
      failures: yield* Queue.unbounded<void>(),
      pauseRequestWrites: {
        paused: yield* Deferred.make<void>(),
        resume: yield* Deferred.make<void>(),
      },
    };
    const pause = flaky.pauseRequestWrites!;
    const effect = Effect.gen(function* () {
      const eventSink = yield* EventSink.EventSinkV2;
      const idAllocator = yield* IdAllocator.IdAllocatorV2;
      const manager = yield* ProviderSessionManager.ProviderSessionManagerV2;
      const projectionStore = yield* ProjectionStore.ProjectionStoreV2;
      const now = yield* DateTime.now;
      const threadId = ThreadId.make("thread-provider-session-manager-release-pump");
      const providerSessionId = yield* idAllocator.allocate.providerSession({
        providerInstanceId: modelSelection.instanceId,
        threadId,
      });
      yield* eventSink.write({
        events: [yield* makeThreadCreatedEvent({ idAllocator, threadId, now })],
      });
      yield* manager.open({ threadId, providerSessionId, modelSelection, runtimePolicy });
      const createdAt = DateTime.add(now, { seconds: 1 });
      const pendingRequest = yield* makePendingRuntimeRequestEvents({
        idAllocator,
        threadId,
        providerSessionId,
        providerThread: makeProviderThread({
          idAllocator,
          threadId,
          providerSessionId,
          now: createdAt,
        }),
        now: createdAt,
      });
      const adapterEvents = (yield* Ref.get(state)).eventQueues.get(String(providerSessionId));
      assert.isDefined(adapterEvents);
      yield* Queue.offerAll(adapterEvents!, pendingRequest.providerEvents);
      yield* Deferred.await(pause.paused);
      const closed = yield* manager
        .close(providerSessionId)
        .pipe(Effect.forkScoped({ startImmediately: true }));
      yield* TestClock.adjust("1 second");
      yield* Deferred.succeed(pause.resume, undefined);
      yield* Fiber.join(closed);

      const projection = yield* projectionStore.getThreadProjection(threadId);
      const request = projection.runtimeRequests.find(
        (candidate) => candidate.id === pendingRequest.requestId,
      );
      assert.equal(request?.responseCapability.type, "not_resumable");
    });

    yield* effect.pipe(
      Effect.provide(layerTest({ state, idleTimeoutMs: 60_000, flakyReleaseWrites: flaky })),
    );
  }),
);

it.effect.each(["manual_shutdown", "server_shutdown"] as const)(
  "ProviderSessionManagerV2 preserves questions only for server shutdown (%s)",
  (reason) =>
    Effect.gen(function* () {
      const state = yield* Ref.make(emptyState);
      const effect = Effect.gen(function* () {
        const eventSink = yield* EventSink.EventSinkV2;
        const idAllocator = yield* IdAllocator.IdAllocatorV2;
        const manager = yield* ProviderSessionManager.ProviderSessionManagerV2;
        const projectionStore = yield* ProjectionStore.ProjectionStoreV2;
        const now = yield* DateTime.now;
        const projectId = yield* idAllocator.allocate.project({
          fixtureName: "provider-session-manager-request-expire",
        });
        const threadId = yield* idAllocator.allocate.thread({
          fixtureName: "provider-session-manager-request-expire",
          projectId,
        });
        const providerSessionId = yield* idAllocator.allocate.providerSession({
          providerInstanceId: modelSelection.instanceId,
          threadId,
        });
        const providerThread = makeProviderThread({
          idAllocator,
          threadId,
          providerSessionId,
          now,
        });

        yield* eventSink.write({
          events: [yield* makeThreadCreatedEvent({ idAllocator, threadId, now })],
        });
        const pendingRequest = yield* makePendingRuntimeRequestEvents({
          idAllocator,
          threadId,
          providerSessionId,
          providerThread,
          now,
        });
        yield* eventSink.write({
          events: pendingRequest.events.map((event) =>
            event.type === "turn-item.updated"
              ? {
                  ...event,
                  payload: {
                    ...event.payload,
                    type: "user_input_request",
                    questions: [
                      { id: "color", header: "Color", question: "Which color?", options: [] },
                    ],
                  },
                }
              : event.type === "runtime-request.updated"
                ? { ...event, payload: { ...event.payload, kind: "user_input" } }
                : event,
          ),
        });
        yield* manager.open({
          threadId,
          providerSessionId,
          modelSelection,
          runtimePolicy,
        });
        yield* manager.release({
          providerSessionId,
          reason,
        });

        const projection = yield* projectionStore.getThreadProjection(threadId);
        const request = projection.runtimeRequests.at(-1);
        const requestNode = projection.nodes.find((node) => node.id === request?.nodeId);
        const requestTurnItem = projection.turnItems.find(
          (item) => item.type === "user_input_request" && item.requestId === request?.id,
        );

        const preserved = reason === "server_shutdown";
        assert.equal(request?.status, preserved ? "pending" : "cancelled");
        assert.equal(request?.responseCapability.type, preserved ? "live" : "not_resumable");
        assert.equal(requestNode?.status, preserved ? "waiting" : "cancelled");
        assert.equal(requestTurnItem?.status, preserved ? "waiting" : "cancelled");
      });

      yield* effect.pipe(Effect.provide(layerTest({ state, idleTimeoutMs: 1000 })));
    }),
);

it.effect(
  "ProviderSessionManagerV2 cancels a pending approval when a detach releases its session",
  () =>
    Effect.gen(function* () {
      const state = yield* Ref.make(emptyState);
      const effect = Effect.gen(function* () {
        const eventSink = yield* EventSink.EventSinkV2;
        const idAllocator = yield* IdAllocator.IdAllocatorV2;
        const manager = yield* ProviderSessionManager.ProviderSessionManagerV2;
        const projectionStore = yield* ProjectionStore.ProjectionStoreV2;
        const now = yield* DateTime.now;
        const projectId = yield* idAllocator.allocate.project({
          fixtureName: "provider-session-manager-detach-request",
        });
        const threadId = yield* idAllocator.allocate.thread({
          fixtureName: "provider-session-manager-detach-request",
          projectId,
        });
        const providerSessionId = yield* idAllocator.allocate.providerSession({
          providerInstanceId: modelSelection.instanceId,
          threadId,
        });
        const providerThread = makeProviderThread({
          idAllocator,
          threadId,
          providerSessionId,
          now,
        });

        yield* eventSink.write({
          events: [yield* makeThreadCreatedEvent({ idAllocator, threadId, now })],
        });
        const pendingRequest = yield* makePendingRuntimeRequestEvents({
          idAllocator,
          threadId,
          providerSessionId,
          providerThread,
          now,
        });
        yield* eventSink.write({ events: pendingRequest.events });
        yield* manager.open({ threadId, providerSessionId, modelSelection, runtimePolicy });

        yield* manager.detach({ providerSessionId, threadId, detail: "Workspace changed." });

        assert.isTrue(Option.isNone(yield* manager.get(providerSessionId)));
        const projection = yield* projectionStore.getThreadProjection(threadId);
        const request = projection.runtimeRequests.find(
          (candidate) => candidate.id === pendingRequest.requestId,
        );
        assert.equal(request?.status, "cancelled");
        assert.equal(request?.responseCapability.type, "not_resumable");
      });

      yield* effect.pipe(
        Effect.provide(
          layerTest({ state, idleTimeoutMs: 60_000, capabilities: ExclusiveCapabilities }),
        ),
      );
    }),
);

it.effect(
  "ProviderSessionManagerV2 persists session-scoped requests and recovered commands without a run",
  () =>
    Effect.gen(function* () {
      const state = yield* Ref.make(emptyState);
      const effect = Effect.gen(function* () {
        const eventSink = yield* EventSink.EventSinkV2;
        const idAllocator = yield* IdAllocator.IdAllocatorV2;
        const manager = yield* ProviderSessionManager.ProviderSessionManagerV2;
        const projectionStore = yield* ProjectionStore.ProjectionStoreV2;
        const now = yield* DateTime.now;
        const projectId = yield* idAllocator.allocate.project({
          fixtureName: "provider-session-manager-session-request",
        });
        const threadId = yield* idAllocator.allocate.thread({
          fixtureName: "provider-session-manager-session-request",
          projectId,
        });
        const providerSessionId = yield* idAllocator.allocate.providerSession({
          providerInstanceId: modelSelection.instanceId,
          threadId,
        });
        const providerThread = makeProviderThread({
          idAllocator,
          threadId,
          providerSessionId,
          now,
        });

        const otherThreadId = yield* idAllocator.allocate.thread({
          fixtureName: "unattached-shell-owner",
          projectId,
        });
        yield* eventSink.write({
          events: [
            yield* makeThreadCreatedEvent({ idAllocator, threadId, now }),
            yield* makeThreadCreatedEvent({ idAllocator, threadId: otherThreadId, now }),
          ],
        });
        yield* manager.open({
          threadId,
          providerSessionId,
          modelSelection,
          runtimePolicy,
        });
        const pendingRequest = yield* makePendingRuntimeRequestEvents({
          idAllocator,
          threadId,
          providerSessionId,
          providerThread,
          now,
        });
        const shellId = "sh_recovered";
        const command = {
          id: idAllocator.derive.turnItemFromProviderItem({
            driver: CODEX_DRIVER,
            nativeItemId: shellId,
          }),
          threadId,
          runId: null,
          nodeId: null,
          providerThreadId: providerThread.id,
          providerTurnId: null,
          nativeItemRef: { driver: CODEX_DRIVER, nativeId: shellId, strength: "strong" as const },
          parentItemId: null,
          ordinal: 0,
          status: "running" as const,
          title: null,
          startedAt: now,
          completedAt: null,
          updatedAt: now,
          type: "command_execution" as const,
          input: "echo retained",
          output: "retained",
        };
        const anchored = {
          ...command,
          id: idAllocator.derive.turnItemFromProviderItem({
            driver: CODEX_DRIVER,
            nativeItemId: "sh_anchored",
          }),
          runId: idAllocator.derive.run({ threadId, ordinal: 1 }),
        };
        const commandEvents = [
          {
            type: "turn_item.updated" as const,
            driver: CODEX_DRIVER,
            turnItem: anchored,
            sessionScoped: true,
          },
          {
            type: "turn_item.updated" as const,
            driver: CODEX_DRIVER,
            turnItem: command,
            sessionScoped: true,
          },
          {
            type: "provider_thread.updated" as const,
            driver: CODEX_DRIVER,
            providerThread: {
              ...providerThread,
              pendingBackgroundTasks: [{ taskId: shellId, kind: "command" as const }],
            },
            sessionScoped: true,
          },
          {
            type: "turn_item.updated" as const,
            driver: CODEX_DRIVER,
            sessionScoped: true,
            turnItem: {
              ...command,
              status: "completed" as const,
              output: "retained\nfinished",
              completedAt: now,
            },
          },
          {
            type: "provider_thread.updated" as const,
            driver: CODEX_DRIVER,
            providerThread: { ...providerThread, pendingBackgroundTasks: [] },
            sessionScoped: true,
          },
        ];
        const afterSequence = yield* eventSink.latestSequence({ threadId });
        const persistedFiber = yield* eventSink.stream({ threadId, afterSequence }).pipe(
          Stream.filter(
            (stored) =>
              stored.event.type === "runtime-request.updated" ||
              stored.event.type === "node.updated" ||
              (stored.event.type === "turn-item.updated" &&
                stored.event.payload.type === "approval_request"),
          ),
          Stream.take(3),
          Stream.runCollect,
          Effect.forkScoped,
        );
        const adapterEvents = (yield* Ref.get(state)).eventQueues.get(String(providerSessionId));
        assert.isDefined(adapterEvents);
        yield* Queue.offerAll(adapterEvents!, [
          ...commandEvents,
          {
            type: "turn_item.updated",
            driver: CODEX_DRIVER,
            sessionScoped: true,
            turnItem: { ...command, threadId: otherThreadId },
          },
          {
            type: "provider_thread.updated",
            driver: CODEX_DRIVER,
            providerThread: { ...providerThread, appThreadId: otherThreadId },
            sessionScoped: true,
          },
          ...pendingRequest.providerEvents,
        ]);
        const persisted = Array.from(yield* Fiber.join(persistedFiber));

        assert.sameMembers(
          persisted.map((stored) => stored.event.type),
          ["runtime-request.updated", "node.updated", "turn-item.updated"],
        );
        const projection = yield* projectionStore.getThreadProjection(threadId);
        const request = projection.runtimeRequests.find(
          (candidate) => candidate.id === pendingRequest.requestId,
        );
        const node = projection.nodes.find((candidate) => candidate.id === pendingRequest.nodeId);
        const turnItem = projection.turnItems.find(
          (candidate) =>
            candidate.type === "approval_request" &&
            candidate.requestId === pendingRequest.requestId,
        );
        const recovered = projection.turnItems.find((item) => item.id === command.id);
        assert.deepInclude(recovered, {
          runId: null,
          status: "completed",
          output: "retained\nfinished",
        });
        assert.deepEqual(
          projection.providerThreads.find((item) => item.id === providerThread.id)
            ?.pendingBackgroundTasks,
          [],
        );
        assert.deepInclude(
          projection.turnItems.find((item) => item.id === anchored.id),
          { runId: anchored.runId, output: "retained" },
        );
        assert.isEmpty(projection.runs);
        const unrelated = yield* projectionStore.getThreadProjection(otherThreadId);
        assert.isEmpty(unrelated.turnItems);
        assert.isEmpty(unrelated.providerThreads);
        assert.equal(request?.status, "pending");
        assert.equal(request?.providerTurnId, null);
        assert.equal(node?.runId, null);
        assert.equal(node?.status, "waiting");
        assert.equal(turnItem?.runId, null);
        assert.equal(turnItem?.status, "waiting");
      });

      yield* effect.pipe(Effect.provide(layerTest({ state, idleTimeoutMs: 1000 })));
    }),
);

it.effect.each([
  { name: "default load key", normalizeThreadLoadModelSelection: undefined },
  {
    name: "Codex load key",
    normalizeThreadLoadModelSelection: normalizeCodexThreadLoadModelSelection,
  },
])(
  "ProviderSessionManagerV2 opens one shared runtime, broadcasts events, and detaches threads independently ($name)",
  ({ normalizeThreadLoadModelSelection }) =>
    Effect.gen(function* () {
      const state = yield* Ref.make(emptyState);
      const settings = yield* ServerSettings.ServerSettingsService.pipe(
        Effect.provide(ServerSettings.layerTest()),
      );
      const effect = Effect.gen(function* () {
        const eventSink = yield* EventSink.EventSinkV2;
        const idAllocator = yield* IdAllocator.IdAllocatorV2;
        const manager = yield* ProviderSessionManager.ProviderSessionManagerV2;
        const now = yield* DateTime.now;
        const projectId = yield* idAllocator.allocate.project({
          fixtureName: "provider-session-manager-shared-runtime",
        });
        const firstThreadId = yield* idAllocator.allocate.thread({
          fixtureName: "provider-session-manager-shared-runtime-a",
          projectId,
        });
        const secondThreadId = yield* idAllocator.allocate.thread({
          fixtureName: "provider-session-manager-shared-runtime-b",
          projectId,
        });
        const providerSessionId = idAllocator.derive.providerSession({
          providerInstanceId: modelSelection.instanceId,
        });

        yield* eventSink.write({
          events: [
            yield* makeThreadCreatedEvent({ idAllocator, threadId: firstThreadId, now }),
            yield* makeThreadCreatedEvent({ idAllocator, threadId: secondThreadId, now }),
          ],
        });
        const firstProviderThread = makeProviderThread({
          idAllocator,
          threadId: firstThreadId,
          providerSessionId,
          now,
        });
        const secondProviderThread = makeProviderThread({
          idAllocator,
          threadId: secondThreadId,
          providerSessionId,
          now,
          nativeThreadId: "native-thread-second",
        });
        const firstRunId = idAllocator.derive.run({ threadId: firstThreadId, ordinal: 1 });
        yield* eventSink.write({
          events: [
            {
              id: yield* idAllocator.allocate.event({ threadId: firstThreadId }),
              type: "provider-thread.updated",
              threadId: firstThreadId,
              driver: CODEX_DRIVER,
              occurredAt: now,
              payload: firstProviderThread,
            },
            {
              id: yield* idAllocator.allocate.event({ threadId: firstThreadId }),
              type: "provider-turn.updated",
              threadId: firstThreadId,
              runId: firstRunId,
              driver: CODEX_DRIVER,
              occurredAt: now,
              payload: {
                id: idAllocator.derive.providerTurn({
                  driver: CODEX_DRIVER,
                  nativeTurnId: "native-turn-shared-runtime-a",
                }),
                providerThreadId: firstProviderThread.id,
                nodeId: idAllocator.derive.rootNode({ runId: firstRunId }),
                runAttemptId: null,
                nativeTurnRef: null,
                ordinal: 1,
                status: "running",
                startedAt: now,
                completedAt: null,
              },
            },
          ],
        });
        const firstRuntime = yield* manager.open({
          threadId: firstThreadId,
          providerSessionId,
          modelSelection,
          runtimePolicy,
        });
        const secondRuntime = yield* manager.open({
          threadId: secondThreadId,
          providerSessionId,
          modelSelection,
          runtimePolicy,
        });

        assert.strictEqual(firstRuntime, secondRuntime);
        assert.equal((yield* Ref.get(state)).openCount, 1);
        const resumeSecondThread = secondRuntime.resumeThread({
          providerThread: secondProviderThread,
          threadId: secondThreadId,
          modelSelection: {
            ...modelSelection,
            options: [{ id: "reasoningEffort", value: "medium" }],
          },
          runtimePolicy,
        });
        yield* resumeSecondThread;
        yield* resumeSecondThread;
        assert.equal((yield* Ref.get(state)).resumeCount, 1);
        let resumeCount = 1;
        const projectionStore = yield* ProjectionStore.ProjectionStoreV2;
        const appThread = (yield* projectionStore.getThreadProjection(secondThreadId)).thread;
        const turnEvents = (yield* Ref.get(state)).eventQueues.get(String(providerSessionId));
        assert.isDefined(turnEvents);
        for (const [index, effort] of ["medium", "high", "medium"].entries()) {
          const selection = {
            ...modelSelection,
            options: [{ id: "reasoningEffort", value: effort }],
          } satisfies ModelSelection;
          yield* secondRuntime.resumeThread({
            providerThread: secondProviderThread,
            threadId: secondThreadId,
            modelSelection: selection,
            runtimePolicy,
          });
          const ordinal = index + 1;
          const runId = idAllocator.derive.run({ threadId: secondThreadId, ordinal });
          yield* secondRuntime.startTurn({
            appThread,
            threadId: secondThreadId,
            runId,
            runOrdinal: ordinal,
            providerTurnOrdinal: ordinal,
            attemptId: idAllocator.derive.runAttempt({ runId, attemptOrdinal: 1 }),
            rootNodeId: idAllocator.derive.rootNode({ runId }),
            providerThread: secondProviderThread,
            message: {
              createdBy: "user",
              creationSource: "web",
              messageId: yield* idAllocator.allocate.message({
                threadId: secondThreadId,
                ordinal,
              }),
              text: "turn",
              attachments: [],
            },
            modelSelection: selection,
            runtimePolicy,
          });
          const subscription = yield* secondRuntime.subscribeEvents!;
          const terminal = yield* subscription.events.pipe(
            Stream.filter((event) => event.type === "turn.terminal"),
            Stream.runHead,
            Effect.forkScoped,
          );
          yield* Queue.offer(turnEvents!, {
            type: "turn.terminal",
            driver: CODEX_DRIVER,
            providerThreadId: secondProviderThread.id,
            providerTurnId: idAllocator.derive.providerTurn({
              driver: CODEX_DRIVER,
              nativeTurnId: `native-effort-turn-${ordinal}`,
            }),
            runOrdinal: ordinal,
            status: "completed",
            failure: null,
            threadDisposition: "reusable",
          });
          yield* Fiber.join(terminal);
          if (normalizeThreadLoadModelSelection === undefined && index > 0) resumeCount++;
          assert.equal((yield* Ref.get(state)).resumeCount, resumeCount, `${effort} effort reload`);
        }
        yield* secondRuntime.resumeThread({
          providerThread: secondProviderThread,
          threadId: secondThreadId,
          modelSelection: { ...modelSelection, model: "gpt-5.4-mini" },
          runtimePolicy,
        });
        assert.equal((yield* Ref.get(state)).resumeCount, ++resumeCount);
        yield* resumeSecondThread;
        assert.equal((yield* Ref.get(state)).resumeCount, ++resumeCount);
        // regression: #26722 a Linked environments change reloads only the idle thread's tools.
        yield* settings.updateSettings({ linkedEnvironmentsEnabled: true });
        yield* resumeSecondThread;
        assert.equal((yield* Ref.get(state)).resumeCount, ++resumeCount);
        assert.deepEqual((yield* Ref.get(state)).unloadedNativeThreadIds, ["native-thread-second"]);
        const subscribe = firstRuntime.subscribeEvents;
        assert.isDefined(subscribe);
        if (subscribe === undefined) return;
        const firstSubscription = yield* subscribe;
        const secondSubscription = yield* subscribe;
        const queue = (yield* Ref.get(state)).eventQueues.get(String(providerSessionId));
        assert.isDefined(queue);
        yield* Queue.offer(queue!, {
          type: "provider_session.updated",
          driver: CODEX_DRIVER,
          providerSession: firstRuntime.providerSession,
        });
        const received = yield* Effect.all([
          firstSubscription.events.pipe(Stream.runHead),
          secondSubscription.events.pipe(Stream.runHead),
        ]);
        assert.isTrue(received.every(Option.isSome));
        assert.isTrue(
          received.every(
            (event) => Option.isSome(event) && event.value.type === "provider_session.updated",
          ),
        );

        yield* manager.detach({ providerSessionId, threadId: secondThreadId });
        yield* manager.open({
          threadId: secondThreadId,
          providerSessionId,
          modelSelection,
          runtimePolicy,
        });
        yield* resumeSecondThread;
        assert.equal((yield* Ref.get(state)).resumeCount, ++resumeCount);

        assert.deepEqual((yield* Ref.get(state)).unloadedNativeThreadIds, ["native-thread-second"]);

        const reloadCases = [
          {
            name: "other model options",
            providerThread: secondProviderThread,
            selection: {
              ...modelSelection,
              options: [{ id: "serviceTier", value: "priority" }],
            },
            policy: runtimePolicy,
          },
          {
            name: "runtime policy",
            providerThread: secondProviderThread,
            selection: modelSelection,
            policy: { ...runtimePolicy, interactionMode: "plan" },
          },
        ] satisfies ReadonlyArray<{
          name: string;
          providerThread: OrchestrationV2ProviderThread;
          selection: ModelSelection;
          policy: ProviderAdapter.ProviderAdapterV2RuntimePolicy;
        }>;
        for (const { name, providerThread, selection, policy } of reloadCases) {
          const before = (yield* Ref.get(state)).resumeCount;
          yield* secondRuntime.resumeThread({
            providerThread,
            threadId: secondThreadId,
            modelSelection: selection,
            runtimePolicy: policy,
          });
          assert.equal((yield* Ref.get(state)).resumeCount, before + 1, `${name} did not reload`);
        }

        yield* manager.detach({ providerSessionId, threadId: firstThreadId });
        assert.isTrue(Option.isSome(yield* manager.get(providerSessionId)));
        assert.equal((yield* Ref.get(state)).closeCount, 0);
        assert.equal((yield* Ref.get(state)).interruptCount, 1);
        assert.deepEqual((yield* Ref.get(state)).unloadedNativeThreadIds, [
          "native-thread-second",
          "native-thread",
        ]);

        yield* manager.detach({ providerSessionId, threadId: secondThreadId });
        yield* TestClock.adjust("1 second");
        yield* Effect.yieldNow;
        assert.equal((yield* Ref.get(state)).closeCount, 1);
      });

      yield* effect.pipe(
        Effect.provide(
          layerTest({
            state,
            idleTimeoutMs: 1000,
            ...(normalizeThreadLoadModelSelection === undefined
              ? {}
              : { normalizeThreadLoadModelSelection }),
            serverSettingsLayer: Layer.succeed(ServerSettings.ServerSettingsService, settings),
          }),
        ),
      );
    }),
);

it.effect(
  "ProviderSessionManagerV2 detaching a parent keeps an attached delegated child's thread loaded",
  () =>
    Effect.gen(function* () {
      const state = yield* Ref.make(emptyState);
      const effect = Effect.gen(function* () {
        const eventSink = yield* EventSink.EventSinkV2;
        const idAllocator = yield* IdAllocator.IdAllocatorV2;
        const manager = yield* ProviderSessionManager.ProviderSessionManagerV2;
        const now = yield* DateTime.now;
        const projectId = yield* idAllocator.allocate.project({
          fixtureName: "provider-session-manager-delegated-child",
        });
        const parentThreadId = yield* idAllocator.allocate.thread({
          fixtureName: "provider-session-manager-delegated-child-parent",
          projectId,
        });
        const childThreadId = yield* idAllocator.allocate.thread({
          fixtureName: "provider-session-manager-delegated-child-child",
          projectId,
        });
        const providerSessionId = idAllocator.derive.providerSession({
          providerInstanceId: modelSelection.instanceId,
        });
        const parentProviderThread = makeProviderThread({
          idAllocator,
          threadId: parentThreadId,
          providerSessionId,
          now,
          nativeThreadId: "native-parent",
        });
        const childProviderThread = makeProviderThread({
          idAllocator,
          threadId: childThreadId,
          providerSessionId,
          now,
          nativeThreadId: "native-child",
        });
        const childRunId = idAllocator.derive.run({ threadId: childThreadId, ordinal: 2 });
        const parentRunId = idAllocator.derive.run({ threadId: parentThreadId, ordinal: 1 });
        const subagentId = idAllocator.derive.rootNode({ runId: childRunId });

        yield* eventSink.write({
          events: [
            yield* makeThreadCreatedEvent({ idAllocator, threadId: parentThreadId, now }),
            yield* makeThreadCreatedEvent({ idAllocator, threadId: childThreadId, now }),
            {
              id: yield* idAllocator.allocate.event({ threadId: parentThreadId }),
              type: "provider-thread.updated",
              threadId: parentThreadId,
              driver: CODEX_DRIVER,
              occurredAt: now,
              payload: parentProviderThread,
            },
            {
              id: yield* idAllocator.allocate.event({ threadId: childThreadId }),
              type: "provider-thread.updated",
              threadId: childThreadId,
              driver: CODEX_DRIVER,
              occurredAt: now,
              payload: childProviderThread,
            },
            // The delegated task record already finished; the child was then sent a
            // follow-up and is running a later turn of its own.
            {
              id: yield* idAllocator.allocate.event({ threadId: parentThreadId }),
              type: "subagent.updated",
              threadId: parentThreadId,
              nodeId: subagentId,
              providerInstanceId: modelSelection.instanceId,
              occurredAt: now,
              payload: {
                id: subagentId,
                threadId: parentThreadId,
                runId: null,
                parentNodeId: idAllocator.derive.rootNode({ runId: parentRunId }),
                origin: "app_owned",
                createdBy: "agent",
                driver: CODEX_DRIVER,
                providerInstanceId: modelSelection.instanceId,
                providerThreadId: childProviderThread.id,
                childThreadId,
                nativeTaskRef: null,
                prompt: "Delegated work",
                title: "Delegated child",
                model: modelSelection.model,
                status: "completed",
                result: "first result",
                startedAt: now,
                completedAt: now,
                updatedAt: now,
              },
            },
            {
              id: yield* idAllocator.allocate.event({ threadId: childThreadId }),
              type: "provider-turn.updated",
              threadId: childThreadId,
              runId: childRunId,
              driver: CODEX_DRIVER,
              occurredAt: now,
              payload: {
                id: idAllocator.derive.providerTurn({
                  driver: CODEX_DRIVER,
                  nativeTurnId: "native-child-turn",
                }),
                providerThreadId: childProviderThread.id,
                nodeId: idAllocator.derive.rootNode({ runId: childRunId }),
                runAttemptId: null,
                nativeTurnRef: null,
                ordinal: 2,
                status: "running",
                startedAt: now,
                completedAt: null,
              },
            },
          ],
        });
        yield* manager.open({
          threadId: parentThreadId,
          providerSessionId,
          modelSelection,
          runtimePolicy,
        });
        yield* manager.open({
          threadId: childThreadId,
          providerSessionId,
          modelSelection,
          runtimePolicy,
        });

        yield* manager.detach({ providerSessionId, threadId: parentThreadId });

        const afterParentDetach = yield* Ref.get(state);
        assert.equal(afterParentDetach.interruptCount, 0);
        assert.deepEqual(afterParentDetach.unloadedNativeThreadIds, ["native-parent"]);

        yield* manager.detach({ providerSessionId, threadId: childThreadId });
        assert.deepEqual((yield* Ref.get(state)).unloadedNativeThreadIds, [
          "native-parent",
          "native-child",
        ]);
      });

      yield* effect.pipe(Effect.provide(layerTest({ state, idleTimeoutMs: 1000 })));
    }),
);

it.effect(
  "ProviderSessionManagerV2 invalidates only errored threads and keeps reusable session errors cached",
  () =>
    Effect.gen(function* () {
      const state = yield* Ref.make(emptyState);
      const effect = Effect.gen(function* () {
        const eventSink = yield* EventSink.EventSinkV2;
        const idAllocator = yield* IdAllocator.IdAllocatorV2;
        const manager = yield* ProviderSessionManager.ProviderSessionManagerV2;
        const now = yield* DateTime.now;
        const openCachedRuntime = Effect.fnUntraced(function* (
          threadId: ThreadId,
          sharedSessionId?: ProviderSessionId,
        ) {
          const providerSessionId =
            sharedSessionId ??
            (yield* idAllocator.allocate.providerSession({
              providerInstanceId: modelSelection.instanceId,
              threadId,
            }));
          yield* eventSink.write({
            events: [yield* makeThreadCreatedEvent({ idAllocator, threadId, now })],
          });
          const runtime = yield* manager.open({
            threadId,
            providerSessionId,
            modelSelection,
            runtimePolicy,
          });
          const providerThread = makeProviderThread({
            idAllocator,
            threadId,
            providerSessionId,
            now,
            nativeThreadId: String(threadId),
          });
          const resume = runtime.resumeThread({
            providerThread,
            threadId,
            modelSelection,
            runtimePolicy,
          });
          yield* resume;
          yield* resume;
          return { runtime, providerThread, resume };
        });
        const failed = yield* openCachedRuntime(ThreadId.make("idle-failed-runtime"));
        const healthy = yield* openCachedRuntime(ThreadId.make("idle-healthy-runtime"));
        const sibling = yield* openCachedRuntime(
          ThreadId.make("idle-healthy-sibling"),
          failed.runtime.providerSessionId,
        );
        assert.strictEqual(sibling.runtime, failed.runtime);
        assert.equal((yield* Ref.get(state)).openCount, 2);
        assert.equal((yield* Ref.get(state)).resumeCount, 3);

        const queue = (yield* Ref.get(state)).eventQueues.get(
          String(failed.runtime.providerSessionId),
        );
        assert.isDefined(queue);
        const publish = Effect.fnUntraced(function* (
          event: ProviderAdapter.ProviderAdapterV2Event,
        ) {
          const subscription = yield* failed.runtime.subscribeEvents!;
          yield* Queue.offer(queue!, event);
          // Observing the exact event ensures the manager has handled it before resuming.
          assert.deepEqual(yield* subscription.events.pipe(Stream.runHead), Option.some(event));
        });
        const countRawResumes = Effect.fnUntraced(function* (cached: typeof failed) {
          const before = (yield* Ref.get(state)).resumeCount;
          yield* cached.resume;
          return (yield* Ref.get(state)).resumeCount - before;
        });
        yield* publish({
          type: "provider_thread.updated",
          driver: CODEX_DRIVER,
          providerThread: failed.providerThread,
        });
        yield* publish({
          type: "provider_session.updated",
          driver: CODEX_DRIVER,
          providerSession: {
            ...failed.runtime.providerSession,
            status: "error",
            lastError: "Reusable turn failure",
          },
        });
        const afterSessionError = {
          reusableThread: yield* countRawResumes(failed),
          siblingThread: yield* countRawResumes(sibling),
        };

        yield* publish({
          type: "provider_thread.updated",
          driver: CODEX_DRIVER,
          providerThread: { ...failed.providerThread, status: "error" },
        });
        const afterThreadError = {
          healthyRuntime: yield* countRawResumes(healthy),
          siblingThread: yield* countRawResumes(sibling),
          failedThread: yield* countRawResumes(failed),
          failedThreadAgain: yield* countRawResumes(failed),
        };
        assert.deepEqual(
          { afterSessionError, afterThreadError },
          {
            afterSessionError: { reusableThread: 0, siblingThread: 0 },
            afterThreadError: {
              healthyRuntime: 0,
              siblingThread: 0,
              failedThread: 1,
              failedThreadAgain: 0,
            },
          },
        );
      });

      yield* effect.pipe(Effect.provide(layerTest({ state, idleTimeoutMs: 1000 })));
    }),
);

it.effect(
  "ProviderSessionManagerV2 keeps an attached native child loaded when its parent detaches",
  () =>
    Effect.gen(function* () {
      const state = yield* Ref.make(emptyState);
      yield* Effect.gen(function* () {
        const { manager, parent, resumeChild } = yield* makeNativeChildFixture();
        yield* resumeChild;
        yield* manager.detach(parent);

        assert.deepEqual((yield* Ref.get(state)).unloadedNativeThreadIds, []);
        // The child's next turn trusts the manager's loaded cache, so the
        // native thread must still be loaded for that turn to be heard.
        yield* resumeChild;
        assert.equal((yield* Ref.get(state)).resumeCount, 1);
        assert.isTrue(yield* manager.isLive(parent.providerSessionId));
      }).pipe(Effect.provide(layerTest({ state, idleTimeoutMs: 1000 })), Effect.scoped);
    }),
);

it.effect(
  "ProviderSessionManagerV2 unloads an unattached native child when its parent detaches",
  () =>
    Effect.gen(function* () {
      const state = yield* Ref.make(emptyState);
      yield* Effect.gen(function* () {
        const { manager, parent } = yield* makeNativeChildFixture();
        yield* manager.detach(parent);

        assert.deepEqual((yield* Ref.get(state)).unloadedNativeThreadIds, ["native-child-thread"]);
      }).pipe(Effect.provide(layerTest({ state, idleTimeoutMs: 1000 })), Effect.scoped);
    }),
);

it.effect.each([
  { keptOpen: true, archive: "succeeds" },
  { keptOpen: false, archive: "succeeds" },
  { keptOpen: false, archive: "fails" },
  { keptOpen: false, archive: "hangs" },
] as const)(
  "ProviderSessionManagerV2 archives an idle delegated child once its parent has the result (session kept open: $keptOpen, archive $archive)",
  ({ keptOpen, archive }) =>
    Effect.gen(function* () {
      const state = yield* Ref.make(emptyState);
      const unloads = yield* Queue.unbounded<string>();
      const effect = Effect.gen(function* () {
        const eventSink = yield* EventSink.EventSinkV2;
        const idAllocator = yield* IdAllocator.IdAllocatorV2;
        const manager = yield* ProviderSessionManager.ProviderSessionManagerV2;
        const projectionStore = yield* ProjectionStore.ProjectionStoreV2;
        const now = yield* DateTime.now;
        const parentThreadId = ThreadId.make("thread-provider-session-manager-archive-parent");
        const parentRunId = idAllocator.derive.run({ threadId: parentThreadId, ordinal: 1 });
        const providerSessionId = idAllocator.derive.providerSession({
          providerInstanceId: modelSelection.instanceId,
        });
        yield* eventSink.write({
          events: [yield* makeThreadCreatedEvent({ idAllocator, threadId: parentThreadId, now })],
        });
        let deliverPending: OrchestrationV2DomainEvent | undefined;
        for (const delivery of ["pending", "delivered"] as const) {
          const threadId = ThreadId.make(`thread-provider-session-manager-archive-${delivery}`);
          const runId = idAllocator.derive.run({ threadId, ordinal: 1 });
          const taskId = idAllocator.derive.rootNode({ runId });
          const providerThread = makeProviderThread({
            idAllocator,
            threadId,
            providerSessionId,
            now,
            nativeThreadId: `native-${delivery}`,
          });
          const created = yield* makeThreadCreatedEvent({
            idAllocator,
            threadId,
            now,
            delegatedBy: parentThreadId,
          });
          const taskEvent = (state: "pending" | "delivered") =>
            Effect.gen(function* () {
              return {
                id: yield* idAllocator.allocate.event({ threadId: parentThreadId }),
                type: "subagent.updated",
                threadId: parentThreadId,
                nodeId: taskId,
                providerInstanceId: modelSelection.instanceId,
                occurredAt: now,
                payload: {
                  id: taskId,
                  threadId: parentThreadId,
                  runId: parentRunId,
                  parentNodeId: idAllocator.derive.rootNode({ runId: parentRunId }),
                  origin: "app_owned",
                  createdBy: "agent",
                  driver: CODEX_DRIVER,
                  providerInstanceId: modelSelection.instanceId,
                  providerThreadId: null,
                  childThreadId: threadId,
                  nativeTaskRef: null,
                  prompt: "Delegated work",
                  title: null,
                  model: null,
                  completionDelivery: { state, observedByRunId: null },
                  status: "completed",
                  result: "Done.",
                  startedAt: now,
                  completedAt: now,
                  updatedAt: now,
                },
              } satisfies OrchestrationV2DomainEvent;
            });
          if (delivery === "pending") deliverPending = yield* taskEvent("delivered");
          yield* eventSink.write({
            events: [
              {
                ...created,
                payload: { ...created.payload, forkedFrom: { type: "node", nodeId: taskId } },
              },
              yield* taskEvent(delivery),
            ],
          });
          const runtime = yield* manager.open({
            threadId,
            providerSessionId,
            modelSelection,
            runtimePolicy,
          });
          yield* runtime.startTurn({
            appThread: (yield* projectionStore.getThreadProjection(threadId)).thread,
            threadId,
            runId,
            runOrdinal: 1,
            providerTurnOrdinal: 1,
            attemptId: idAllocator.derive.runAttempt({ runId, attemptOrdinal: 1 }),
            rootNodeId: idAllocator.derive.rootNode({ runId }),
            providerThread,
            message: {
              createdBy: "agent",
              creationSource: "server",
              messageId: yield* idAllocator.allocate.message({ threadId, ordinal: 1 }),
              text: "Delegated work",
              attachments: [],
            },
            modelSelection,
            runtimePolicy,
          });
          // The pump marks the thread idle before subscribers see its terminal.
          const subscription = yield* runtime.subscribeEvents!;
          yield* Queue.offer((yield* Ref.get(state)).eventQueues.get(String(providerSessionId))!, {
            type: "turn.terminal",
            driver: CODEX_DRIVER,
            providerThreadId: providerThread.id,
            providerTurnId: idAllocator.derive.providerTurn({
              driver: CODEX_DRIVER,
              nativeTurnId: `native-turn-${delivery}`,
            }),
            runOrdinal: 1,
            status: "completed",
            failure: null,
            threadDisposition: "reusable",
          });
          yield* subscription.events.pipe(Stream.runHead);
        }

        yield* TestClock.adjust("1 second");
        assert.equal(yield* Queue.take(unloads), "archive:native-delivered");
        if (archive !== "succeeds") {
          if (archive === "hangs") yield* TestClock.adjust("10 seconds");
          // An archive that never finished may have left the thread loaded.
          assert.equal(yield* Queue.take(unloads), "unload:native-delivered");
          return;
        }
        // The pending child stays loaded, and keeps the session open, until its parent takes the result.
        yield* eventSink.write({ events: [deliverPending!] });
        yield* TestClock.adjust("1 second");
        assert.equal(yield* Queue.take(unloads), "archive:native-pending");
        if (!keptOpen) assert.equal(yield* Queue.take(unloads), "close");
      });

      yield* effect.pipe(
        Effect.provide(
          layerTest({
            state,
            idleTimeoutMs: 1000,
            unloads,
            ...(archive === "fails"
              ? { archive: unimplemented("archive refused") }
              : archive === "hangs"
                ? { archive: Effect.never }
                : {}),
            // Another thread's work keeps the shared session open past the children's idle unloads.
            hasPendingBackgroundWork: Effect.succeed(keptOpen),
          }),
        ),
      );
    }),
);

it.effect(
  "ProviderSessionManagerV2 unloads each idle native thread a fresh session replaced in the same app thread",
  () =>
    Effect.gen(function* () {
      const state = yield* Ref.make(emptyState);
      const effect = Effect.gen(function* () {
        const eventSink = yield* EventSink.EventSinkV2;
        const idAllocator = yield* IdAllocator.IdAllocatorV2;
        const manager = yield* ProviderSessionManager.ProviderSessionManagerV2;
        const projectionStore = yield* ProjectionStore.ProjectionStoreV2;
        const now = yield* DateTime.now;
        const threadId = ThreadId.make("thread-provider-session-manager-fresh-rounds");
        const providerSessionId = idAllocator.derive.providerSession({
          providerInstanceId: modelSelection.instanceId,
        });
        yield* eventSink.write({
          events: [yield* makeThreadCreatedEvent({ idAllocator, threadId, now })],
        });
        const runtime = yield* manager.open({
          threadId,
          providerSessionId,
          modelSelection,
          runtimePolicy,
        });
        // Each scheduled "fresh session" round opens a new native thread in the same app thread.
        for (const round of [1, 2]) {
          const runId = idAllocator.derive.run({ threadId, ordinal: round });
          const providerThread = makeProviderThread({
            idAllocator,
            threadId,
            providerSessionId,
            now,
            nativeThreadId: `native-round-${round}`,
          });
          yield* runtime.startTurn({
            appThread: (yield* projectionStore.getThreadProjection(threadId)).thread,
            threadId,
            runId,
            runOrdinal: round,
            providerTurnOrdinal: 1,
            attemptId: idAllocator.derive.runAttempt({ runId, attemptOrdinal: 1 }),
            rootNodeId: idAllocator.derive.rootNode({ runId }),
            providerThread,
            message: {
              createdBy: "user",
              creationSource: "server",
              messageId: yield* idAllocator.allocate.message({ threadId, ordinal: round }),
              text: "Reply with OK.",
              attachments: [],
            },
            modelSelection,
            runtimePolicy,
          });
          const subscription = yield* runtime.subscribeEvents!;
          yield* Queue.offer((yield* Ref.get(state)).eventQueues.get(String(providerSessionId))!, {
            type: "turn.terminal",
            driver: CODEX_DRIVER,
            providerThreadId: providerThread.id,
            providerTurnId: idAllocator.derive.providerTurn({
              driver: CODEX_DRIVER,
              nativeTurnId: `native-turn-${round}`,
            }),
            runOrdinal: round,
            status: "completed",
            failure: null,
            threadDisposition: "reusable",
          });
          yield* subscription.events.pipe(Stream.runHead);
        }

        yield* TestClock.adjust("1 second");
        assert.sameMembers(
          [...(yield* Ref.get(state)).unloadedNativeThreadIds],
          ["native-round-1", "native-round-2"],
        );
      });

      yield* effect.pipe(
        Effect.provide(
          layerTest({
            state,
            idleTimeoutMs: 1000,
            // Keep the shared app-server open, as other conversations do.
            hasPendingBackgroundWork: Effect.succeed(true),
          }),
        ),
      );
    }),
);
it.effect(
  "ProviderSessionManagerV2 unloads the handoff thread and keeps its child with background work loaded",
  () =>
    Effect.gen(function* () {
      const state = yield* Ref.make(emptyState);
      yield* Effect.gen(function* () {
        const eventSink = yield* EventSink.EventSinkV2;
        const idAllocator = yield* IdAllocator.IdAllocatorV2;
        const { manager, parent } = yield* makeNativeChildFixture();
        const now = yield* DateTime.now;
        const { threadId, providerSessionId } = parent;
        const providerThread = makeProviderThread({
          idAllocator,
          threadId,
          providerSessionId,
          now,
        });
        yield* eventSink.write({
          events: [
            {
              id: yield* idAllocator.allocate.event({ threadId }),
              type: "provider-thread.updated",
              threadId,
              driver: CODEX_DRIVER,
              occurredAt: now,
              payload: providerThread,
            },
          ],
        });
        const runtime = yield* manager.open({
          threadId,
          providerSessionId,
          modelSelection,
          runtimePolicy,
        });
        yield* runtime.resumeThread({ providerThread, threadId, modelSelection, runtimePolicy });

        // A restart_and_resume switch moves the same row to the other instance's session.
        const otherInstanceId = ProviderInstanceId.make("codex-other");
        yield* eventSink.write({
          events: [
            {
              id: yield* idAllocator.allocate.event({ threadId }),
              type: "provider-thread.updated",
              threadId,
              driver: CODEX_DRIVER,
              occurredAt: now,
              payload: {
                ...providerThread,
                providerInstanceId: otherInstanceId,
                providerSessionId: idAllocator.derive.providerSession({
                  providerInstanceId: otherInstanceId,
                }),
              },
            },
          ],
        });
        yield* manager.detach({ ...parent, handoffProviderThread: providerThread });

        assert.deepEqual((yield* Ref.get(state)).unloadedNativeThreadIds, ["native-thread"]);
      }).pipe(
        Effect.provide(
          layerTest({
            state,
            idleTimeoutMs: 1000,
            hasPendingBackgroundWorkForThread: Effect.succeed(true),
          }),
        ),
        Effect.scoped,
      );
    }),
);

it.effect(
  "ProviderSessionManagerV2 re-attaching a thread waits for its in-flight unload, then reloads it",
  () =>
    Effect.gen(function* () {
      const state = yield* Ref.make(emptyState);
      const unloadStarted = yield* Deferred.make<void>();
      const releaseUnload = yield* Deferred.make<void>();
      let resumesBeforeUnload: number | undefined;
      const beforeUnload = Effect.gen(function* () {
        yield* Deferred.succeed(unloadStarted, undefined);
        yield* Deferred.await(releaseUnload);
        resumesBeforeUnload = (yield* Ref.get(state)).resumeCount;
      });
      const effect = Effect.gen(function* () {
        const eventSink = yield* EventSink.EventSinkV2;
        const idAllocator = yield* IdAllocator.IdAllocatorV2;
        const manager = yield* ProviderSessionManager.ProviderSessionManagerV2;
        const now = yield* DateTime.now;
        const projectId = yield* idAllocator.allocate.project({
          fixtureName: "provider-session-manager-unload-race",
        });
        const threadId = yield* idAllocator.allocate.thread({
          fixtureName: "provider-session-manager-unload-race-a",
          projectId,
        });
        const otherThreadId = yield* idAllocator.allocate.thread({
          fixtureName: "provider-session-manager-unload-race-b",
          projectId,
        });
        const providerSessionId = idAllocator.derive.providerSession({
          providerInstanceId: modelSelection.instanceId,
        });
        const providerThread = makeProviderThread({
          idAllocator,
          threadId,
          providerSessionId,
          now,
        });
        yield* eventSink.write({
          events: [
            yield* makeThreadCreatedEvent({ idAllocator, threadId, now }),
            yield* makeThreadCreatedEvent({ idAllocator, threadId: otherThreadId, now }),
            {
              id: yield* idAllocator.allocate.event({ threadId }),
              type: "provider-thread.updated",
              threadId,
              driver: CODEX_DRIVER,
              occurredAt: now,
              payload: providerThread,
            },
          ],
        });
        const runtime = yield* manager.open({
          threadId,
          providerSessionId,
          modelSelection,
          runtimePolicy,
        });
        yield* manager.open({
          threadId: otherThreadId,
          providerSessionId,
          modelSelection,
          runtimePolicy,
        });
        const resume = runtime.resumeThread({
          providerThread,
          threadId,
          modelSelection,
          runtimePolicy,
        });
        yield* resume;

        const detach = yield* manager
          .detach({ providerSessionId, threadId })
          .pipe(Effect.forkScoped);
        yield* Deferred.await(unloadStarted);
        const reattach = yield* resume.pipe(Effect.forkScoped);
        yield* Effect.yieldNow;
        yield* Effect.yieldNow;
        yield* Deferred.succeed(releaseUnload, undefined);
        yield* Fiber.join(detach);
        yield* Fiber.join(reattach);

        assert.equal(resumesBeforeUnload, 1);
        assert.equal((yield* Ref.get(state)).resumeCount, 2);
        assert.deepEqual((yield* Ref.get(state)).unloadedNativeThreadIds, ["native-thread"]);
        assert.isTrue(Option.isSome(yield* manager.get(providerSessionId)));
      });

      yield* effect.pipe(
        Effect.provide(layerTest({ state, idleTimeoutMs: 1000, beforeUnload })),
        Effect.scoped,
      );
    }),
);

it.effect(
  "ProviderSessionManagerV2 rejects a second thread when the provider runtime is exclusive, and reopens it when Linked environments changes",
  () =>
    Effect.gen(function* () {
      const state = yield* Ref.make(emptyState);
      const settings = yield* ServerSettings.ServerSettingsService.pipe(
        Effect.provide(ServerSettings.layerTest()),
      );
      const effect = Effect.gen(function* () {
        const eventSink = yield* EventSink.EventSinkV2;
        const idAllocator = yield* IdAllocator.IdAllocatorV2;
        const manager = yield* ProviderSessionManager.ProviderSessionManagerV2;
        const now = yield* DateTime.now;
        const projectId = yield* idAllocator.allocate.project({
          fixtureName: "provider-session-manager-exclusive-runtime",
        });
        const firstThreadId = yield* idAllocator.allocate.thread({
          fixtureName: "provider-session-manager-exclusive-runtime-a",
          projectId,
        });
        const secondThreadId = yield* idAllocator.allocate.thread({
          fixtureName: "provider-session-manager-exclusive-runtime-b",
          projectId,
        });
        const providerSessionId = yield* idAllocator.allocate.providerSession({
          providerInstanceId: modelSelection.instanceId,
          threadId: firstThreadId,
        });
        yield* eventSink.write({
          events: [
            yield* makeThreadCreatedEvent({ idAllocator, threadId: firstThreadId, now }),
            yield* makeThreadCreatedEvent({ idAllocator, threadId: secondThreadId, now }),
          ],
        });

        yield* manager.open({
          threadId: firstThreadId,
          providerSessionId,
          modelSelection,
          runtimePolicy,
        });
        const error = yield* manager
          .open({
            threadId: secondThreadId,
            providerSessionId,
            modelSelection,
            runtimePolicy,
          })
          .pipe(Effect.flip);

        assert.equal(error._tag, "ProviderSessionOpenError");
        assert.equal((yield* Ref.get(state)).openCount, 1);

        // regression: #26722 an exclusive runtime configures MCP at open, so it reopens.
        yield* settings.updateSettings({ linkedEnvironmentsEnabled: true });
        yield* manager.open({
          threadId: firstThreadId,
          providerSessionId,
          modelSelection,
          runtimePolicy,
        });
        assert.equal((yield* Ref.get(state)).openCount, 2);
        assert.equal((yield* Ref.get(state)).closeCount, 1);
      });

      yield* effect.pipe(
        Effect.provide(
          layerTest({
            state,
            idleTimeoutMs: 1000,
            capabilities: ExclusiveCapabilities,
            serverSettingsLayer: Layer.succeed(ServerSettings.ServerSettingsService, settings),
          }),
        ),
      );
    }),
);

it.effect.each(["missing", "file"] as const)(
  "rejects a %s workspace before opening a provider session",
  (workspaceState) =>
    Effect.gen(function* () {
      const fileSystem = yield* FileSystem.FileSystem;
      const root = yield* fileSystem.makeTempDirectoryScoped();
      const cwd = `${root}/workspace`;
      if (workspaceState === "file") yield* fileSystem.writeFileString(cwd, "not a directory");
      const state = yield* Ref.make(emptyState);
      yield* Effect.gen(function* () {
        const manager = yield* ProviderSessionManager.ProviderSessionManagerV2;
        const eventSink = yield* EventSink.EventSinkV2;
        const projectionStore = yield* ProjectionStore.ProjectionStoreV2;
        const idAllocator = yield* IdAllocator.IdAllocatorV2;
        const threadId = ThreadId.make(`thread-${workspaceState}-workspace`);
        const providerSessionId = yield* idAllocator.allocate.providerSession({
          providerInstanceId: modelSelection.instanceId,
          threadId,
        });
        yield* eventSink.write({
          events: [
            yield* makeThreadCreatedEvent({
              idAllocator,
              threadId,
              now: yield* DateTime.now,
            }),
          ],
        });
        const error = yield* manager
          .open({
            threadId,
            providerSessionId,
            modelSelection,
            runtimePolicy: { ...runtimePolicy, cwd },
          })
          .pipe(Effect.flip);
        assert.instanceOf(error, ProviderWorkspaceMissingError);
        assert.include(error.message, cwd);
        assert.include(error.message, "Restore the folder at this path before retrying.");
        assert.equal((yield* Ref.get(state)).openCount, 0);
        assert.isTrue(Option.isNone(yield* manager.get(providerSessionId)));
        assert.deepEqual(
          (yield* projectionStore.getThreadProjection(threadId)).providerSessions,
          [],
        );
      }).pipe(Effect.provide(layerTest({ state, idleTimeoutMs: 60_000 })));
    }).pipe(Effect.provide(Layer.mergeAll(NodeServices.layer, NodeCrypto.layer))),
);

it.effect(
  "rejects a deleted workspace before reusing a live session without changing its state",
  () =>
    Effect.gen(function* () {
      const fileSystem = yield* FileSystem.FileSystem;
      const root = yield* fileSystem.makeTempDirectoryScoped();
      const cwd = `${root}/workspace`;
      yield* fileSystem.makeDirectory(cwd);
      const state = yield* Ref.make(emptyState);
      yield* Effect.gen(function* () {
        const manager = yield* ProviderSessionManager.ProviderSessionManagerV2;
        const eventSink = yield* EventSink.EventSinkV2;
        const projectionStore = yield* ProjectionStore.ProjectionStoreV2;
        const idAllocator = yield* IdAllocator.IdAllocatorV2;
        const threadId = ThreadId.make("thread-deleted-live-workspace");
        const providerSessionId = yield* idAllocator.allocate.providerSession({
          providerInstanceId: modelSelection.instanceId,
          threadId,
        });
        yield* eventSink.write({
          events: [
            yield* makeThreadCreatedEvent({
              idAllocator,
              threadId,
              now: yield* DateTime.now,
            }),
          ],
        });
        const input = {
          threadId,
          providerSessionId,
          modelSelection,
          runtimePolicy: { ...runtimePolicy, cwd },
        };
        const runtime = yield* manager.open(input);
        const before = yield* projectionStore.getThreadProjection(threadId);
        yield* fileSystem.remove(cwd, { recursive: true });
        const error = yield* manager.open(input).pipe(Effect.flip);
        assert.instanceOf(error, ProviderWorkspaceMissingError);
        assert.equal((yield* Ref.get(state)).openCount, 1);
        assert.equal((yield* Ref.get(state)).closeCount, 0);
        assert.strictEqual(Option.getOrThrow(yield* manager.get(providerSessionId)), runtime);
        assert.deepEqual(
          (yield* projectionStore.getThreadProjection(threadId)).providerSessions,
          before.providerSessions,
        );
      }).pipe(Effect.provide(layerTest({ state, idleTimeoutMs: 60_000 })));
    }).pipe(Effect.provide(Layer.mergeAll(NodeServices.layer, NodeCrypto.layer))),
);

it.effect(
  "ProviderSessionManagerV2 applies project device access independently of browser access",
  () =>
    Effect.gen(function* () {
      const enabled = yield* runBrowserAccessScenario({
        enableAgentBrowserAccess: false,
        projectOverride: false,
        deviceOverride: true,
        enableDeviceSupport: true,
      });
      assert.isTrue(enabled?.capabilities?.has("device"));
      assert.isFalse(enabled?.browserToolsAvailable);
      const denied = yield* runBrowserAccessScenario({
        enableAgentBrowserAccess: false,
        projectOverride: false,
        deviceOverride: true,
        enableDeviceSupport: true,
        projectExists: false,
      });
      assert.isFalse(denied?.capabilities?.has("device"));
    }),
);

it.effect("ProviderSessionManagerV2 withholds device tools while device support is off", () =>
  Effect.gen(function* () {
    const global = yield* runBrowserAccessScenario({
      enableAgentBrowserAccess: false,
      projectOverride: false,
      enableAgentDeviceAccess: true,
      enableDeviceSupport: false,
    });
    assert.isFalse(
      global?.capabilities?.has("device"),
      "global agent device access granted device tools with device support off",
    );
    const project = yield* runBrowserAccessScenario({
      enableAgentBrowserAccess: false,
      projectOverride: false,
      deviceOverride: true,
      enableDeviceSupport: false,
    });
    assert.isFalse(
      project?.capabilities?.has("device"),
      "project agent device access granted device tools with device support off",
    );
    const missingProject = yield* runBrowserAccessScenario({
      enableAgentBrowserAccess: false,
      projectOverride: false,
      enableAgentDeviceAccess: true,
      enableDeviceSupport: false,
      projectExists: false,
    });
    assert.isFalse(
      missingProject?.capabilities?.has("device"),
      "agent device access granted device tools with device support off for a missing project",
    );
  }),
);

// Device instructions reach delegated children only because their own sessions hold `device`.
it.effect("ProviderSessionManagerV2 gives a delegated child its project's device access", () =>
  Effect.gen(function* () {
    const child = yield* runBrowserAccessScenario({
      enableAgentBrowserAccess: false,
      projectOverride: false,
      deviceOverride: true,
      enableDeviceSupport: true,
      delegatedBy: ThreadId.make("thread-provider-session-manager-parent"),
    });
    assert.isTrue(child?.capabilities?.has("device"));
  }),
);

const startTestTurn = Effect.fnUntraced(function* (input: {
  readonly runtime: ProviderAdapter.ProviderAdapterV2SessionRuntime;
  readonly threadId: ThreadId;
  readonly providerThread: OrchestrationV2ProviderThread;
  readonly runOrdinal?: number;
}) {
  const projectionStore = yield* ProjectionStore.ProjectionStoreV2;
  const idAllocator = yield* IdAllocator.IdAllocatorV2;
  const runOrdinal = input.runOrdinal ?? 1;
  const runId = idAllocator.derive.run({ threadId: input.threadId, ordinal: runOrdinal });
  const attemptId = idAllocator.derive.runAttempt({ runId, attemptOrdinal: 1 });
  const rootNodeId = idAllocator.derive.rootNode({ runId });
  const appThread = (yield* projectionStore.getThreadProjection(input.threadId)).thread;
  yield* input.runtime.startTurn({
    appThread,
    threadId: input.threadId,
    runId,
    runOrdinal,
    providerTurnOrdinal: runOrdinal,
    attemptId,
    rootNodeId,
    providerThread: input.providerThread,
    message: {
      createdBy: "user",
      creationSource: "web",
      messageId: yield* idAllocator.allocate.message({
        threadId: input.threadId,
        ordinal: runOrdinal,
      }),
      text: "hello",
      attachments: [],
    },
    modelSelection,
    runtimePolicy,
  });
});

const makeTerminalEvent = (
  idAllocator: IdAllocator.IdAllocatorV2["Service"],
  providerThread: OrchestrationV2ProviderThread,
  runOrdinal = 1,
): ProviderAdapter.ProviderAdapterV2Event => ({
  type: "turn.terminal",
  driver: CODEX_DRIVER,
  providerThreadId: providerThread.id,
  providerTurnId: idAllocator.derive.providerTurn({
    driver: CODEX_DRIVER,
    nativeTurnId: `native-turn-${providerThread.id}-${runOrdinal}`,
  }),
  runOrdinal,
  status: "completed",
  failure: null,
  threadDisposition: "reusable",
});

const makeThreadActivityMessage = (
  idAllocator: IdAllocator.IdAllocatorV2["Service"],
  input: {
    readonly threadId: ThreadId;
    readonly now: DateTime.Utc;
    readonly ordinal: number;
  },
): Effect.Effect<
  ProviderAdapter.ProviderAdapterV2Event,
  IdAllocator.IdAllocatorV2AllocationError
> =>
  Effect.gen(function* () {
    const runId = idAllocator.derive.run({ threadId: input.threadId, ordinal: 1 });
    return {
      type: "message.updated" as const,
      driver: CODEX_DRIVER,
      message: {
        id: yield* idAllocator.allocate.message({
          threadId: input.threadId,
          ordinal: input.ordinal,
        }),
        threadId: input.threadId,
        runId,
        nodeId: idAllocator.derive.rootNode({ runId }),
        role: "assistant" as const,
        createdBy: "agent" as const,
        creationSource: "provider" as const,
        text: "progress",
        attachments: [],
        streaming: false,
        createdAt: input.now,
        updatedAt: input.now,
      },
    };
  });

const makeMismatchedTurnItemEvent = (
  idAllocator: IdAllocator.IdAllocatorV2["Service"],
  input: {
    readonly threadId: ThreadId;
    readonly providerThreadId: OrchestrationV2ProviderThread["id"];
    readonly now: DateTime.Utc;
    readonly nativeId: string;
  },
): ProviderAdapter.ProviderAdapterV2Event => {
  const runId = idAllocator.derive.run({ threadId: input.threadId, ordinal: 1 });
  return {
    type: "turn_item.updated",
    driver: CODEX_DRIVER,
    turnItem: {
      id: idAllocator.derive.turnItemFromProviderItem({
        driver: CODEX_DRIVER,
        nativeItemId: input.nativeId,
      }),
      threadId: input.threadId,
      runId,
      nodeId: idAllocator.derive.rootNode({ runId }),
      providerThreadId: input.providerThreadId,
      providerTurnId: null,
      nativeItemRef: null,
      parentItemId: null,
      ordinal: 1,
      type: "compaction",
      driver: CODEX_DRIVER,
      status: "running",
      title: "mismatched",
      startedAt: input.now,
      completedAt: null,
      updatedAt: input.now,
    },
  };
};

const setupMultiThreadPinScenario = Effect.fnUntraced(function* (input: {
  readonly fixture: string;
  readonly threadNames: ReadonlyArray<string>;
}) {
  const eventSink = yield* EventSink.EventSinkV2;
  const idAllocator = yield* IdAllocator.IdAllocatorV2;
  const manager = yield* ProviderSessionManager.ProviderSessionManagerV2;
  const now = yield* DateTime.now;
  const projectId = yield* idAllocator.allocate.project({ fixtureName: input.fixture });
  const providerSessionId = idAllocator.derive.providerSession({
    providerInstanceId: modelSelection.instanceId,
  });
  const threads: Array<{
    readonly threadId: ThreadId;
    readonly providerThread: OrchestrationV2ProviderThread;
  }> = [];
  for (const name of input.threadNames) {
    const threadId = yield* idAllocator.allocate.thread({
      fixtureName: `${input.fixture}-${name}`,
      projectId,
    });
    const providerThread = makeProviderThread({
      idAllocator,
      threadId,
      providerSessionId,
      nativeThreadId: `native-${name}`,
      now,
    });
    yield* eventSink.write({
      events: [
        yield* makeThreadCreatedEvent({ idAllocator, threadId, now }),
        {
          id: yield* idAllocator.allocate.event({ threadId }),
          type: "provider-thread.updated",
          threadId,
          driver: CODEX_DRIVER,
          occurredAt: now,
          payload: providerThread,
        },
      ],
    });
    threads.push({ threadId, providerThread });
  }
  const runtime = yield* manager.open({
    threadId: threads[0]!.threadId,
    providerSessionId,
    modelSelection,
    runtimePolicy,
  });
  for (let i = 1; i < threads.length; i += 1) {
    yield* manager.open({
      threadId: threads[i]!.threadId,
      providerSessionId,
      modelSelection,
      runtimePolicy,
    });
  }
  for (const item of threads) {
    yield* runtime.resumeThread({
      threadId: item.threadId,
      providerThread: item.providerThread,
      modelSelection,
      runtimePolicy,
    });
  }
  return { idAllocator, manager, now, providerSessionId, runtime, threads };
});

it.effect(
  "ProviderSessionManagerV2 caps per-thread idle pin, renews by providerThreadId and threadId, and rejects mismatched ids",
  () =>
    Effect.gen(function* () {
      const state = yield* Ref.make(emptyState);
      const probes = yield* Queue.unbounded<string>();
      const deferredLogs = yield* Queue.unbounded<Record<string, unknown>>();
      const expiredLogs = yield* Queue.unbounded<Record<string, unknown>>();
      const unloads = yield* Queue.unbounded<string>();
      const sentinels = yield* Queue.unbounded<string>();
      const captureLogs = Logger.layer([
        Logger.make(({ message }) => {
          if (!Array.isArray(message)) return;
          const payload =
            typeof message[1] === "object" && message[1] !== null
              ? (message[1] as Record<string, unknown>)
              : {};
          if (message[0] === "orchestration-v2.driver-session.idle-thread-unload-deferred") {
            Queue.offerUnsafe(deferredLogs, payload);
          } else if (
            message[0] === "orchestration-v2.driver-session.idle-thread-unload-pin-expired"
          ) {
            Queue.offerUnsafe(expiredLogs, payload);
          }
        }),
      ]);

      yield* Effect.gen(function* () {
        const { idAllocator, now, providerSessionId, runtime, threads } =
          yield* setupMultiThreadPinScenario({
            fixture: "psm-pin-cap",
            threadNames: ["a", "b", "keeper"],
          });
        const [threadA, threadB, keeper] = threads;
        const queue = (yield* Ref.get(state)).eventQueues.get(String(providerSessionId))!;
        const offerAndFence = (event: ProviderAdapter.ProviderAdapterV2Event, label: string) =>
          Queue.offer(queue, event).pipe(
            Effect.andThen(
              Queue.offer(queue, {
                type: "provider_session.updated",
                driver: CODEX_DRIVER,
                providerSession: {
                  ...runtime.providerSession,
                  extensionStatuses: [{ key: "fence", text: label }],
                },
              }),
            ),
            Effect.andThen(
              Stream.fromQueue(sentinels).pipe(
                Stream.filter((seen) => seen === label),
                Stream.runHead,
              ),
            ),
          );

        // Keep the session busy on keeper so only per-thread idle unloads run.
        yield* startTestTurn({ runtime, ...keeper! });
        yield* startTestTurn({ runtime, ...threadA! });
        yield* startTestTurn({ runtime, ...threadB! });
        yield* offerAndFence(makeTerminalEvent(idAllocator, threadA!.providerThread), "term-a");
        yield* offerAndFence(makeTerminalEvent(idAllocator, threadB!.providerThread), "term-b");

        // t=1000: first probe records pinnedSinceMs=1000 for both A and B.
        yield* TestClock.adjust("1 second");
        assert.deepEqual(
          new Set([yield* Queue.take(probes), yield* Queue.take(probes)]),
          new Set(["native-a", "native-b"]),
        );
        yield* Queue.take(deferredLogs);
        yield* Queue.take(deferredLogs);

        // t=2000: renew ONLY A via providerThreadId (no threadId) while keeper turn is busy.
        yield* TestClock.adjust("1 second");
        assert.deepEqual(
          new Set([yield* Queue.take(probes), yield* Queue.take(probes)]),
          new Set(["native-a", "native-b"]),
        );
        yield* Queue.take(deferredLogs);
        yield* Queue.take(deferredLogs);
        yield* offerAndFence(
          {
            type: "provider_turn.updated",
            driver: CODEX_DRIVER,
            providerTurn: {
              id: idAllocator.derive.providerTurn({
                driver: CODEX_DRIVER,
                nativeTurnId: "native-turn-renew-a",
              }),
              providerThreadId: threadA!.providerThread.id,
              nodeId: idAllocator.derive.rootNode({
                runId: idAllocator.derive.run({ threadId: threadA!.threadId, ordinal: 1 }),
              }),
              runAttemptId: null,
              nativeTurnRef: null,
              ordinal: 2,
              status: "running",
              startedAt: now,
              completedAt: null,
            },
          },
          "renew-a-by-provider-thread",
        );

        // Emit mismatched { threadId: A, providerThreadId: B } -> must NOT renew B (or A).
        yield* offerAndFence(
          makeMismatchedTurnItemEvent(idAllocator, {
            threadId: threadA!.threadId,
            providerThreadId: threadB!.providerThread.id,
            now,
            nativeId: "mismatch-item-1",
          }),
          "mismatch-ab",
        );

        // t=3000: B expires at 3000-1000=2000 (>= maxIdlePinMs 2000); A restarts at 3000.
        yield* TestClock.adjust("1 second");
        assert.equal(yield* Queue.take(unloads), "unload:native-b");
        const expiredB = yield* Queue.take(expiredLogs);
        assert.equal(expiredB.providerThreadId, threadB!.providerThread.id);
        assert.deepEqual(
          new Set([yield* Queue.take(probes), yield* Queue.take(probes)]),
          new Set(["native-a", "native-b"]),
        );
        const deferredA = yield* Queue.take(deferredLogs);
        assert.equal(deferredA.providerThreadId, threadA!.providerThread.id);
        assert.equal(deferredA.pinnedForMs, 0);

        // t=4000: renew A again using threadId only (message.updated).
        yield* TestClock.adjust("1 second");
        assert.equal(yield* Queue.take(probes), "native-a");
        yield* Queue.take(deferredLogs);
        yield* offerAndFence(
          yield* makeThreadActivityMessage(idAllocator, {
            threadId: threadA!.threadId,
            now,
            ordinal: 99,
          }),
          "renew-a-by-thread",
        );

        // t=5000: A restarted at 5000 (deferred with pinnedForMs=0).
        yield* TestClock.adjust("1 second");
        assert.equal(yield* Queue.take(probes), "native-a");
        const deferredA2 = yield* Queue.take(deferredLogs);
        assert.equal(deferredA2.pinnedForMs, 0);

        // t=6000: still deferred (pinnedForMs=1000 < 2000).
        yield* TestClock.adjust("1 second");
        assert.equal(yield* Queue.take(probes), "native-a");
        const deferredA3 = yield* Queue.take(deferredLogs);
        assert.equal(deferredA3.pinnedForMs, 1000);

        // t=7000: A expires (pinnedForMs=2000 >= 2000) and unloads.
        yield* TestClock.adjust("1 second");
        assert.equal(yield* Queue.take(unloads), "unload:native-a");
        const expiredA = yield* Queue.take(expiredLogs);
        assert.equal(expiredA.providerThreadId, threadA!.providerThread.id);
        assert.equal(expiredA.pinnedForMs, 2000);
      }).pipe(
        Effect.provide(
          Layer.mergeAll(
            layerTest({
              state,
              idleTimeoutMs: 1_000,
              maxIdlePinMs: 2_000,
              unloads,
              hasPendingBackgroundWorkForThread: (providerThread) =>
                Queue.offer(probes, providerThread.nativeThreadRef?.nativeId ?? "").pipe(
                  Effect.as(true),
                ),
              onEventPulled: (_openIndex, event) =>
                event.type === "provider_session.updated" &&
                (event.providerSession.extensionStatuses?.some((s) => s.key === "fence") ?? false)
                  ? Queue.offer(
                      sentinels,
                      event.providerSession.extensionStatuses!.find((s) => s.key === "fence")!.text,
                    ).pipe(Effect.asVoid)
                  : Effect.void,
            }),
            captureLogs,
          ),
        ),
        Effect.scoped,
      );
    }),
);

it.effect(
  "ProviderSessionManagerV2 renews idle thread pin on command_output.delta while bypassing domain subscribers",
  () =>
    Effect.gen(function* () {
      const state = yield* Ref.make(emptyState);
      const probes = yield* Queue.unbounded<string>();
      const deferredLogs = yield* Queue.unbounded<Record<string, unknown>>();
      const expiredLogs = yield* Queue.unbounded<Record<string, unknown>>();
      const unloads = yield* Queue.unbounded<string>();
      const sentinels = yield* Queue.unbounded<string>();
      const captureLogs = Logger.layer([
        Logger.make(({ message }) => {
          if (!Array.isArray(message)) return;
          const payload =
            typeof message[1] === "object" && message[1] !== null
              ? (message[1] as Record<string, unknown>)
              : {};
          if (message[0] === "orchestration-v2.driver-session.idle-thread-unload-deferred") {
            Queue.offerUnsafe(deferredLogs, payload);
          } else if (
            message[0] === "orchestration-v2.driver-session.idle-thread-unload-pin-expired"
          ) {
            Queue.offerUnsafe(expiredLogs, payload);
          }
        }),
      ]);

      yield* Effect.gen(function* () {
        const commandOutputHub = yield* CommandOutputHub.CommandOutputHub;
        const { idAllocator, providerSessionId, runtime, threads } =
          yield* setupMultiThreadPinScenario({
            fixture: "psm-cmd-output-pin",
            threadNames: ["a", "keeper"],
          });
        const [threadA, keeper] = threads;
        const queue = (yield* Ref.get(state)).eventQueues.get(String(providerSessionId))!;
        const domainSub = yield* runtime.subscribeEvents!;
        const seenDomainEvents = yield* Ref.make<Array<string>>([]);
        const domainFiber = yield* domainSub.events.pipe(
          Stream.runForEach((event) =>
            Ref.update(seenDomainEvents, (list) => [...list, event.type]),
          ),
          Effect.forkScoped,
        );
        const eventSink = yield* EventSink.EventSinkV2;
        const itemId = TurnItemId.make("turn-item:cmd-output-pin");
        const runId = idAllocator.derive.run({ threadId: threadA!.threadId, ordinal: 1 });
        yield* eventSink.write({
          events: [
            {
              id: yield* idAllocator.allocate.event({ threadId: threadA!.threadId }),
              type: "turn-item.updated",
              threadId: threadA!.threadId,
              driver: CODEX_DRIVER,
              occurredAt: yield* DateTime.now,
              payload: {
                id: itemId,
                threadId: threadA!.threadId,
                runId,
                nodeId: idAllocator.derive.rootNode({ runId }),
                providerThreadId: threadA!.providerThread.id,
                providerTurnId: null,
                nativeItemRef: null,
                parentItemId: null,
                ordinal: 1,
                type: "command_execution",
                status: "running",
                title: null,
                input: "echo tick-1",
                output: "",
                startedAt: yield* DateTime.now,
                completedAt: null,
                updatedAt: yield* DateTime.now,
              },
            },
          ],
        });

        yield* startTestTurn({ runtime, ...keeper! });
        yield* startTestTurn({ runtime, ...threadA! });
        yield* Queue.offer(queue, makeTerminalEvent(idAllocator, threadA!.providerThread));

        // t=1000: records pinnedSinceMs=1000.
        yield* TestClock.adjust("1 second");
        assert.equal(yield* Queue.take(probes), "native-a");
        assert.equal((yield* Queue.take(deferredLogs)).pinnedForMs, 0);

        // Stream command_output.delta -> renews pin via fast path and delivers to hub.
        yield* Queue.offer(queue, {
          type: "command_output.delta",
          driver: CODEX_DRIVER,
          threadId: threadA!.threadId,
          itemId,
          chunk: "tick-1",
        });
        yield* Queue.offer(queue, {
          type: "provider_session.updated",
          driver: CODEX_DRIVER,
          providerSession: {
            ...runtime.providerSession,
            extensionStatuses: [{ key: "fence", text: "delta-done" }],
          },
        });
        assert.equal(yield* Queue.take(sentinels), "delta-done");
        const firstFrame = yield* commandOutputHub
          .subscribe({ threadId: threadA!.threadId, itemId })
          .pipe(Stream.runHead);
        assert.isTrue(Option.isSome(firstFrame));
        if (Option.isSome(firstFrame)) {
          assert.isTrue(firstFrame.value.text.includes("tick-1"));
        }
        assert.isFalse((yield* Ref.get(seenDomainEvents)).includes("command_output.delta"));

        // t=2000: pin restarted at 2000 (pinnedForMs=0 instead of 1000).
        yield* TestClock.adjust("1 second");
        assert.equal(yield* Queue.take(probes), "native-a");
        assert.equal((yield* Queue.take(deferredLogs)).pinnedForMs, 0);

        // t=3000: still deferred (pinnedForMs=1000 < 2000).
        yield* TestClock.adjust("1 second");
        assert.equal(yield* Queue.take(probes), "native-a");
        assert.equal((yield* Queue.take(deferredLogs)).pinnedForMs, 1000);

        // t=4000: expires after renewed budget (pinnedForMs=2000 >= 2000).
        yield* TestClock.adjust("1 second");
        assert.equal(yield* Queue.take(unloads), "unload:native-a");
        assert.equal((yield* Queue.take(expiredLogs)).pinnedForMs, 2000);
        yield* Fiber.interrupt(domainFiber);
      }).pipe(
        Effect.provide(
          Layer.mergeAll(
            layerTest({
              state,
              idleTimeoutMs: 1_000,
              maxIdlePinMs: 2_000,
              unloads,
              hasPendingBackgroundWorkForThread: (providerThread) =>
                Queue.offer(probes, providerThread.nativeThreadRef?.nativeId ?? "").pipe(
                  Effect.as(true),
                ),
              onEventPulled: (_openIndex, event) =>
                event.type === "provider_session.updated" &&
                (event.providerSession.extensionStatuses?.some((s) => s.key === "fence") ?? false)
                  ? Queue.offer(
                      sentinels,
                      event.providerSession.extensionStatuses!.find((s) => s.key === "fence")!.text,
                    ).pipe(Effect.asVoid)
                  : Effect.void,
            }),
            captureLogs,
          ),
        ),
        Effect.scoped,
      );
    }),
);

it.effect(
  "ProviderSessionManagerV2 prevents a retiring runtime from renewing a replacement session's pins",
  () =>
    Effect.gen(function* () {
      const state = yield* Ref.make(emptyState);
      const oldCloseEntered = yield* Deferred.make<void>();
      const allowOldClose = yield* Deferred.make<void>();
      const oldSentinels = yield* Queue.unbounded<string>();
      const newSentinels = yield* Queue.unbounded<string>();
      const sessionDeferredLogs = yield* Queue.unbounded<Record<string, unknown>>();
      const sessionExpiredLogs = yield* Queue.unbounded<Record<string, unknown>>();
      const threadDeferredLogs = yield* Queue.unbounded<Record<string, unknown>>();
      const unloads = yield* Queue.unbounded<string>();
      const captureLogs = Logger.layer([
        Logger.make(({ message }) => {
          if (!Array.isArray(message)) return;
          const payload =
            typeof message[1] === "object" && message[1] !== null
              ? (message[1] as Record<string, unknown>)
              : {};
          if (message[0] === "orchestration-v2.driver-session.idle-release-deferred") {
            Queue.offerUnsafe(sessionDeferredLogs, payload);
          } else if (message[0] === "orchestration-v2.driver-session.idle-release-pin-expired") {
            Queue.offerUnsafe(sessionExpiredLogs, payload);
          } else if (message[0] === "orchestration-v2.driver-session.idle-thread-unload-deferred") {
            Queue.offerUnsafe(threadDeferredLogs, payload);
          }
        }),
      ]);

      yield* Effect.gen(function* () {
        const commandOutputHub = yield* CommandOutputHub.CommandOutputHub;
        const { idAllocator, manager, now, providerSessionId, runtime, threads } =
          yield* setupMultiThreadPinScenario({
            fixture: "psm-retiring-runtime",
            threadNames: ["a"],
          });
        const [threadA] = threads;
        const oldQueue = (yield* Ref.get(state)).eventQueues.get(String(providerSessionId))!;

        // Close runtime #1 and hold it in its scope finalizer so its pump remains live.
        const closing = yield* Effect.forkChild(manager.close(providerSessionId));
        yield* Deferred.await(oldCloseEntered);

        // Install replacement runtime #2 under the same providerSessionId.
        const replacement = yield* manager.open({
          threadId: threadA!.threadId,
          providerSessionId,
          modelSelection,
          runtimePolicy,
        });
        const newQueue = (yield* Ref.get(state)).eventQueues.get(String(providerSessionId))!;
        yield* replacement.resumeThread({
          threadId: threadA!.threadId,
          providerThread: threadA!.providerThread,
          modelSelection,
          runtimePolicy,
        });
        yield* startTestTurn({ runtime: replacement, ...threadA! });
        yield* Queue.offer(newQueue, makeTerminalEvent(idAllocator, threadA!.providerThread));
        yield* Queue.offer(newQueue, {
          type: "provider_session.updated",
          driver: CODEX_DRIVER,
          providerSession: {
            ...replacement.providerSession,
            extensionStatuses: [{ key: "fence", text: "new-idle" }],
          },
        });
        assert.equal(yield* Queue.take(newSentinels), "new-idle");

        // t=1000: both session and thread A record pinnedSinceMs=1000 on replacement.
        yield* TestClock.adjust("1 second");
        assert.equal((yield* Queue.take(sessionDeferredLogs)).pinnedForMs, 0);
        assert.equal((yield* Queue.take(threadDeferredLogs)).pinnedForMs, 0);

        // Emit non-terminal activity AND command_output.delta from retiring runtime #1.
        const eventSink = yield* EventSink.EventSinkV2;
        const itemId = TurnItemId.make("turn-item:retiring-delta");
        const retiringRunId = idAllocator.derive.run({ threadId: threadA!.threadId, ordinal: 1 });
        yield* eventSink.write({
          events: [
            {
              id: yield* idAllocator.allocate.event({ threadId: threadA!.threadId }),
              type: "turn-item.updated",
              threadId: threadA!.threadId,
              driver: CODEX_DRIVER,
              occurredAt: now,
              payload: {
                id: itemId,
                threadId: threadA!.threadId,
                runId: retiringRunId,
                nodeId: idAllocator.derive.rootNode({ runId: retiringRunId }),
                providerThreadId: threadA!.providerThread.id,
                providerTurnId: null,
                nativeItemRef: null,
                parentItemId: null,
                ordinal: 1,
                type: "command_execution",
                status: "running",
                title: null,
                input: "echo stale",
                output: "",
                startedAt: now,
                completedAt: null,
                updatedAt: now,
              },
            },
          ],
        });
        yield* Queue.offer(
          oldQueue,
          yield* makeThreadActivityMessage(idAllocator, {
            threadId: threadA!.threadId,
            now,
            ordinal: 42,
          }),
        );
        yield* Queue.offer(oldQueue, {
          type: "command_output.delta",
          driver: CODEX_DRIVER,
          threadId: threadA!.threadId,
          itemId,
          chunk: "stale",
        });
        yield* Queue.offer(oldQueue, {
          type: "provider_session.updated",
          driver: CODEX_DRIVER,
          providerSession: {
            ...runtime.providerSession,
            extensionStatuses: [{ key: "fence", text: "old-done" }],
          },
        });
        assert.equal(yield* Queue.take(oldSentinels), "old-done");
        const oldFrame = yield* commandOutputHub
          .subscribe({ threadId: threadA!.threadId, itemId })
          .pipe(Stream.runHead);
        assert.isTrue(Option.isSome(oldFrame));
        if (Option.isSome(oldFrame)) {
          assert.isTrue(oldFrame.value.text.includes("stale"));
        }

        // t=2000: neither session nor thread A was renewed; replacement expires at pinnedForMs=1000.
        yield* TestClock.adjust("1 second");
        const expiredSession = yield* Queue.take(sessionExpiredLogs);
        assert.equal(expiredSession.pinnedForMs, 1_000);
        assert.equal(yield* Queue.take(unloads), "close");

        yield* Deferred.succeed(allowOldClose, undefined);
        yield* Fiber.join(closing);
      }).pipe(
        Effect.provide(
          Layer.mergeAll(
            layerTest({
              state,
              idleTimeoutMs: 1_000,
              maxIdlePinMs: 1_000,
              unloads,
              hasPendingBackgroundWork: Effect.succeed(true),
              hasPendingBackgroundWorkForThread: Effect.succeed(true),
              beforeClose: (openIndex) =>
                openIndex === 0
                  ? Deferred.succeed(oldCloseEntered, undefined).pipe(
                      Effect.andThen(Deferred.await(allowOldClose)),
                    )
                  : Effect.void,
              onEventPulled: (openIndex, event) =>
                event.type === "provider_session.updated" &&
                (event.providerSession.extensionStatuses?.some((s) => s.key === "fence") ?? false)
                  ? Queue.offer(
                      openIndex === 0 ? oldSentinels : newSentinels,
                      event.providerSession.extensionStatuses!.find((s) => s.key === "fence")!.text,
                    ).pipe(Effect.asVoid)
                  : Effect.void,
            }),
            captureLogs,
          ),
        ),
        Effect.scoped,
      );
    }),
);

it.effect(
  "ProviderSessionManagerV2 guards unexpired and expired unload probes against mid-probe activity",
  () =>
    Effect.gen(function* () {
      const state = yield* Ref.make(emptyState);
      const probeIndex = yield* Ref.make(0);
      const blockFirstProbe = yield* Deferred.make<void>();
      const firstProbeEntered = yield* Deferred.make<void>();
      const blockExpiryProbe = yield* Deferred.make<void>();
      const expiryProbeEntered = yield* Deferred.make<void>();
      const sentinels = yield* Queue.unbounded<string>();
      const deferredLogs = yield* Queue.unbounded<Record<string, unknown>>();
      const expiredLogs = yield* Queue.unbounded<Record<string, unknown>>();
      const unloads = yield* Queue.unbounded<string>();
      const captureLogs = Logger.layer([
        Logger.make(({ message }) => {
          if (!Array.isArray(message)) return;
          const payload =
            typeof message[1] === "object" && message[1] !== null
              ? (message[1] as Record<string, unknown>)
              : {};
          if (message[0] === "orchestration-v2.driver-session.idle-thread-unload-deferred") {
            Queue.offerUnsafe(deferredLogs, payload);
          } else if (
            message[0] === "orchestration-v2.driver-session.idle-thread-unload-pin-expired"
          ) {
            Queue.offerUnsafe(expiredLogs, payload);
          }
        }),
      ]);

      yield* Effect.gen(function* () {
        const { idAllocator, now, providerSessionId, runtime, threads } =
          yield* setupMultiThreadPinScenario({
            fixture: "psm-probe-race",
            threadNames: ["a", "keeper"],
          });
        const [threadA, keeper] = threads;
        const queue = (yield* Ref.get(state)).eventQueues.get(String(providerSessionId))!;
        const offerAndFence = (event: ProviderAdapter.ProviderAdapterV2Event, label: string) =>
          Queue.offer(queue, event).pipe(
            Effect.andThen(
              Queue.offer(queue, {
                type: "provider_session.updated",
                driver: CODEX_DRIVER,
                providerSession: {
                  ...runtime.providerSession,
                  extensionStatuses: [{ key: "fence", text: label }],
                },
              }),
            ),
            Effect.andThen(
              Stream.fromQueue(sentinels).pipe(
                Stream.filter((seen) => seen === label),
                Stream.runHead,
              ),
            ),
          );

        yield* startTestTurn({ runtime, ...keeper! });
        yield* startTestTurn({ runtime, ...threadA! });
        yield* Queue.offer(queue, makeTerminalEvent(idAllocator, threadA!.providerThread));

        // Probe #1 at t=1000 (unexpired): park in probe, renew activity, then release probe.
        yield* TestClock.adjust("1 second");
        yield* Deferred.await(firstProbeEntered);
        yield* offerAndFence(
          yield* makeThreadActivityMessage(idAllocator, {
            threadId: threadA!.threadId,
            now,
            ordinal: 10,
          }),
          "race-unexpired",
        );
        yield* Deferred.succeed(blockFirstProbe, undefined);

        // Probe #2 at t=2000: must start a fresh pin (pinnedForMs=0), proving stale t=1000 was discarded.
        yield* TestClock.adjust("1 second");
        assert.equal((yield* Queue.take(deferredLogs)).pinnedForMs, 0);

        // Probe #3 at t=3000 (expired: 3000-2000=1000 >= maxIdlePinMs 1000): park, renew, release.
        yield* TestClock.adjust("1 second");
        yield* Deferred.await(expiryProbeEntered);
        yield* offerAndFence(
          yield* makeThreadActivityMessage(idAllocator, {
            threadId: threadA!.threadId,
            now,
            ordinal: 11,
          }),
          "race-expired",
        );
        yield* Deferred.succeed(blockExpiryProbe, undefined);

        // Probe #4 at t=4000: must NOT have unloaded or logged expiry; pin restarted at 4000.
        yield* TestClock.adjust("1 second");
        assert.equal((yield* Queue.take(deferredLogs)).pinnedForMs, 0);
        assert.deepEqual((yield* Ref.get(state)).unloadedNativeThreadIds, []);
        assert.equal(yield* Queue.size(expiredLogs), 0);

        // Probe #5 at t=5000: finally expires cleanly with pinnedForMs=1000.
        yield* TestClock.adjust("1 second");
        assert.equal(yield* Queue.take(unloads), "unload:native-a");
        assert.equal((yield* Queue.take(expiredLogs)).pinnedForMs, 1_000);
      }).pipe(
        Effect.provide(
          Layer.mergeAll(
            layerTest({
              state,
              idleTimeoutMs: 1_000,
              maxIdlePinMs: 1_000,
              unloads,
              hasPendingBackgroundWorkForThread: () =>
                Ref.modify(probeIndex, (n) => [n + 1, n + 1] as const).pipe(
                  Effect.flatMap((idx) => {
                    if (idx === 1) {
                      return Deferred.succeed(firstProbeEntered, undefined).pipe(
                        Effect.andThen(Deferred.await(blockFirstProbe)),
                        Effect.as(true),
                      );
                    }
                    if (idx === 3) {
                      return Deferred.succeed(expiryProbeEntered, undefined).pipe(
                        Effect.andThen(Deferred.await(blockExpiryProbe)),
                        Effect.as(true),
                      );
                    }
                    return Effect.succeed(true);
                  }),
                ),
              onEventPulled: (_openIndex, event) =>
                event.type === "provider_session.updated" &&
                (event.providerSession.extensionStatuses?.some((s) => s.key === "fence") ?? false)
                  ? Queue.offer(
                      sentinels,
                      event.providerSession.extensionStatuses!.find((s) => s.key === "fence")!.text,
                    ).pipe(Effect.asVoid)
                  : Effect.void,
            }),
            captureLogs,
          ),
        ),
        Effect.scoped,
      );
    }),
);

it.effect(
  "ProviderSessionManagerV2 completes thread unload and session release even when pin-expiry logging throws",
  () =>
    Effect.gen(function* () {
      const state = yield* Ref.make(emptyState);
      const unloads = yield* Queue.unbounded<string>();
      const releaseRecorded = yield* Deferred.make<void>();
      const throwingLogger = Logger.layer([
        Logger.make(({ message }) => {
          if (
            Array.isArray(message) &&
            (message[0] === "orchestration-v2.driver-session.idle-thread-unload-pin-expired" ||
              message[0] === "orchestration-v2.driver-session.idle-release-pin-expired")
          ) {
            throw new Error("simulated logger defect");
          }
        }),
      ]);

      yield* Effect.gen(function* () {
        const { idAllocator, providerSessionId, runtime, threads } =
          yield* setupMultiThreadPinScenario({
            fixture: "psm-logger-defect",
            threadNames: ["a", "keeper"],
          });
        const [threadA, keeper] = threads;
        const queue = (yield* Ref.get(state)).eventQueues.get(String(providerSessionId))!;

        yield* startTestTurn({ runtime, ...keeper! });
        yield* startTestTurn({ runtime, ...threadA! });
        yield* Queue.offer(queue, makeTerminalEvent(idAllocator, threadA!.providerThread));

        // Thread pin expires immediately (maxIdlePinMs = 0); unload must still run.
        yield* TestClock.adjust("1 second");
        assert.equal(yield* Queue.take(unloads), "unload:native-a");

        // Now finish keeper; session pin expires immediately; close and release records must run.
        yield* Queue.offer(queue, makeTerminalEvent(idAllocator, keeper!.providerThread));
        yield* TestClock.adjust("1 second");
        assert.equal(yield* Queue.take(unloads), "close");
        yield* Deferred.await(releaseRecorded);
        assert.equal((yield* Ref.get(state)).closeCount, 1);
      }).pipe(
        Effect.provide(
          Layer.mergeAll(
            layerTest({
              state,
              idleTimeoutMs: 1_000,
              maxIdlePinMs: 0,
              unloads,
              releaseRecorded,
              hasPendingBackgroundWork: Effect.succeed(true),
              hasPendingBackgroundWorkForThread: Effect.succeed(true),
            }),
            throwingLogger,
          ),
        ),
        Effect.scoped,
      );
    }),
);

it.effect(
  "ProviderSessionManagerV2 guards unexpired and expired session release probes against mid-probe command_output.delta",
  () =>
    Effect.gen(function* () {
      const state = yield* Ref.make(emptyState);
      const probeIndex = yield* Ref.make(0);
      const blockFirstProbe = yield* Deferred.make<void>();
      const firstProbeEntered = yield* Deferred.make<void>();
      const blockExpiryProbe = yield* Deferred.make<void>();
      const expiryProbeEntered = yield* Deferred.make<void>();
      const sentinels = yield* Queue.unbounded<string>();
      const deferredLogs = yield* Queue.unbounded<Record<string, unknown>>();
      const expiredLogs = yield* Queue.unbounded<Record<string, unknown>>();
      const unloads = yield* Queue.unbounded<string>();
      const captureLogs = Logger.layer([
        Logger.make(({ message }) => {
          if (!Array.isArray(message)) return;
          const payload =
            typeof message[1] === "object" && message[1] !== null
              ? (message[1] as Record<string, unknown>)
              : {};
          if (message[0] === "orchestration-v2.driver-session.idle-release-deferred") {
            Queue.offerUnsafe(deferredLogs, payload);
          } else if (message[0] === "orchestration-v2.driver-session.idle-release-pin-expired") {
            Queue.offerUnsafe(expiredLogs, payload);
          }
        }),
      ]);

      yield* Effect.gen(function* () {
        const eventSink = yield* EventSink.EventSinkV2;
        const { idAllocator, now, providerSessionId, runtime, threads } =
          yield* setupMultiThreadPinScenario({
            fixture: "psm-session-probe-delta",
            threadNames: ["a"],
          });
        const [threadA] = threads;
        const queue = (yield* Ref.get(state)).eventQueues.get(String(providerSessionId))!;
        const itemId = TurnItemId.make("turn-item:session-probe-delta");
        const runId = idAllocator.derive.run({ threadId: threadA!.threadId, ordinal: 1 });
        yield* eventSink.write({
          events: [
            {
              id: yield* idAllocator.allocate.event({ threadId: threadA!.threadId }),
              type: "turn-item.updated",
              threadId: threadA!.threadId,
              driver: CODEX_DRIVER,
              occurredAt: now,
              payload: {
                id: itemId,
                threadId: threadA!.threadId,
                runId,
                nodeId: idAllocator.derive.rootNode({ runId }),
                providerThreadId: threadA!.providerThread.id,
                providerTurnId: null,
                nativeItemRef: null,
                parentItemId: null,
                ordinal: 1,
                type: "command_execution",
                status: "running",
                title: null,
                input: "echo probe",
                output: "",
                startedAt: now,
                completedAt: null,
                updatedAt: now,
              },
            },
          ],
        });
        const offerAndFence = (event: ProviderAdapter.ProviderAdapterV2Event, label: string) =>
          Queue.offer(queue, event).pipe(
            Effect.andThen(
              Queue.offer(queue, {
                type: "provider_session.updated",
                driver: CODEX_DRIVER,
                providerSession: {
                  ...runtime.providerSession,
                  extensionStatuses: [{ key: "fence", text: label }],
                },
              }),
            ),
            Effect.andThen(
              Stream.fromQueue(sentinels).pipe(
                Stream.filter((seen) => seen === label),
                Stream.runHead,
              ),
            ),
          );

        yield* startTestTurn({ runtime, ...threadA! });
        yield* offerAndFence(makeTerminalEvent(idAllocator, threadA!.providerThread), "idle");

        // Probe #1 at t=1000 (unexpired): park in probe, send command_output.delta, then release.
        yield* TestClock.adjust("1 second");
        yield* Deferred.await(firstProbeEntered);
        yield* offerAndFence(
          {
            type: "command_output.delta",
            driver: CODEX_DRIVER,
            threadId: threadA!.threadId,
            providerThreadId: threadA!.providerThread.id,
            itemId,
            chunk: "tick-unexpired",
          },
          "session-race-unexpired",
        );
        yield* Deferred.succeed(blockFirstProbe, undefined);

        // Probe #2 at t=2000: must start a fresh pin (pinnedForMs=0), not restore t=1000.
        yield* TestClock.adjust("1 second");
        assert.equal((yield* Queue.take(deferredLogs)).pinnedForMs, 0);
        assert.equal((yield* Ref.get(state)).closeCount, 0);

        // Probe #3 at t=3000 (expired): park in probe, send command_output.delta, then release.
        yield* TestClock.adjust("1 second");
        yield* Deferred.await(expiryProbeEntered);
        yield* offerAndFence(
          {
            type: "command_output.delta",
            driver: CODEX_DRIVER,
            threadId: threadA!.threadId,
            providerThreadId: threadA!.providerThread.id,
            itemId,
            chunk: "tick-expired",
          },
          "session-race-expired",
        );
        yield* Deferred.succeed(blockExpiryProbe, undefined);

        // Probe #4 at t=4000: session stays alive, keeps monitoring, and starts a fresh pin.
        yield* TestClock.adjust("1 second");
        assert.equal((yield* Queue.take(deferredLogs)).pinnedForMs, 0);
        assert.equal((yield* Ref.get(state)).closeCount, 0);
        assert.equal(yield* Queue.size(expiredLogs), 0);

        // Probe #5 at t=5000: finally expires cleanly with pinnedForMs=1000 and closes.
        yield* TestClock.adjust("1 second");
        assert.equal(yield* Queue.take(unloads), "close");
        assert.equal((yield* Queue.take(expiredLogs)).pinnedForMs, 1_000);
        assert.equal((yield* Ref.get(state)).closeCount, 1);
      }).pipe(
        Effect.provide(
          Layer.mergeAll(
            layerTest({
              state,
              capabilities: ExclusiveCapabilities,
              idleTimeoutMs: 1_000,
              maxIdlePinMs: 1_000,
              unloads,
              hasPendingBackgroundWork: Effect.suspend(() =>
                Ref.modify(probeIndex, (n) => [n + 1, n + 1] as const).pipe(
                  Effect.flatMap((idx) => {
                    if (idx === 1) {
                      return Deferred.succeed(firstProbeEntered, undefined).pipe(
                        Effect.andThen(Deferred.await(blockFirstProbe)),
                        Effect.as(true),
                      );
                    }
                    if (idx === 3) {
                      return Deferred.succeed(expiryProbeEntered, undefined).pipe(
                        Effect.andThen(Deferred.await(blockExpiryProbe)),
                        Effect.as(true),
                      );
                    }
                    return Effect.succeed(true);
                  }),
                ),
              ),
              onEventPulled: (_openIndex, event) =>
                event.type === "provider_session.updated" &&
                (event.providerSession.extensionStatuses?.some((s) => s.key === "fence") ?? false)
                  ? Queue.offer(
                      sentinels,
                      event.providerSession.extensionStatuses!.find((s) => s.key === "fence")!.text,
                    ).pipe(Effect.asVoid)
                  : Effect.void,
            }),
            captureLogs,
          ),
        ),
        Effect.scoped,
      );
    }),
);

it.effect(
  "ProviderSessionManagerV2 isolates command_output.delta across replaced native siblings under the same app thread",
  () =>
    Effect.gen(function* () {
      const state = yield* Ref.make(emptyState);
      const sentinels = yield* Queue.unbounded<string>();
      const deferredLogs = yield* Queue.unbounded<Record<string, unknown>>();
      const expiredLogs = yield* Queue.unbounded<Record<string, unknown>>();
      const unloads = yield* Queue.unbounded<string>();
      const captureLogs = Logger.layer([
        Logger.make(({ message }) => {
          if (!Array.isArray(message)) return;
          const payload =
            typeof message[1] === "object" && message[1] !== null
              ? (message[1] as Record<string, unknown>)
              : {};
          if (message[0] === "orchestration-v2.driver-session.idle-thread-unload-deferred") {
            Queue.offerUnsafe(deferredLogs, payload);
          } else if (
            message[0] === "orchestration-v2.driver-session.idle-thread-unload-pin-expired"
          ) {
            Queue.offerUnsafe(expiredLogs, payload);
          }
        }),
      ]);

      yield* Effect.gen(function* () {
        const eventSink = yield* EventSink.EventSinkV2;
        const { idAllocator, now, providerSessionId, runtime, threads } =
          yield* setupMultiThreadPinScenario({
            fixture: "psm-native-sibling-delta",
            threadNames: ["a", "keeper"],
          });
        const [threadA, keeper] = threads;
        const nativeA = threadA!.providerThread;
        const nativeB = makeProviderThread({
          idAllocator,
          threadId: threadA!.threadId,
          providerSessionId,
          nativeThreadId: "native-b",
          now,
        });
        const itemId = TurnItemId.make("turn-item:native-sibling-delta");
        const runId = idAllocator.derive.run({ threadId: threadA!.threadId, ordinal: 1 });
        yield* eventSink.write({
          events: [
            {
              id: yield* idAllocator.allocate.event({ threadId: threadA!.threadId }),
              type: "provider-thread.updated",
              threadId: threadA!.threadId,
              driver: CODEX_DRIVER,
              occurredAt: now,
              payload: nativeB,
            },
            {
              id: yield* idAllocator.allocate.event({ threadId: threadA!.threadId }),
              type: "turn-item.updated",
              threadId: threadA!.threadId,
              driver: CODEX_DRIVER,
              occurredAt: now,
              payload: {
                id: itemId,
                threadId: threadA!.threadId,
                runId,
                nodeId: idAllocator.derive.rootNode({ runId }),
                providerThreadId: nativeB.id,
                providerTurnId: null,
                nativeItemRef: null,
                parentItemId: null,
                ordinal: 1,
                type: "command_execution",
                status: "running",
                title: null,
                input: "echo sibling",
                output: "",
                startedAt: now,
                completedAt: null,
                updatedAt: now,
              },
            },
          ],
        });

        const queue = (yield* Ref.get(state)).eventQueues.get(String(providerSessionId))!;
        const offerAndFence = (event: ProviderAdapter.ProviderAdapterV2Event, label: string) =>
          Queue.offer(queue, event).pipe(
            Effect.andThen(
              Queue.offer(queue, {
                type: "provider_session.updated",
                driver: CODEX_DRIVER,
                providerSession: {
                  ...runtime.providerSession,
                  extensionStatuses: [{ key: "fence", text: label }],
                },
              }),
            ),
            Effect.andThen(
              Stream.fromQueue(sentinels).pipe(
                Stream.filter((seen) => seen === label),
                Stream.runHead,
              ),
            ),
          );
        const resetIdleSiblingPair = (phase: string) =>
          Effect.gen(function* () {
            yield* runtime.resumeThread({
              threadId: threadA!.threadId,
              providerThread: nativeA,
              modelSelection,
              runtimePolicy,
            });
            yield* startTestTurn({ runtime, threadId: threadA!.threadId, providerThread: nativeA });
            yield* offerAndFence(makeTerminalEvent(idAllocator, nativeA), `${phase}-idle-a`);
            yield* runtime.resumeThread({
              threadId: threadA!.threadId,
              providerThread: nativeB,
              modelSelection,
              runtimePolicy,
            });
            yield* startTestTurn({ runtime, threadId: threadA!.threadId, providerThread: nativeB });
            yield* offerAndFence(makeTerminalEvent(idAllocator, nativeB), `${phase}-idle-b`);
          });
        const takeTwo = <T>(q: Queue.Queue<T>) => Effect.all([Queue.take(q), Queue.take(q)]);

        yield* startTestTurn({ runtime, ...keeper! });

        // Phase 1: explicit providerThreadId=native-b renews native-b only; silent native-a expires.
        yield* resetIdleSiblingPair("p1");
        yield* TestClock.adjust("1 second");
        const p1Start = yield* takeTwo(deferredLogs);
        assert.deepEqual(
          p1Start.map((entry) => entry.pinnedForMs),
          [0, 0],
        );
        yield* offerAndFence(
          {
            type: "command_output.delta",
            driver: CODEX_DRIVER,
            threadId: threadA!.threadId,
            providerThreadId: nativeB.id,
            itemId,
            chunk: "b-explicit",
          },
          "p1-delta-b",
        );
        yield* TestClock.adjust("1 second");
        assert.equal(yield* Queue.take(unloads), "unload:native-a");
        const p1Expired = yield* Queue.take(expiredLogs);
        assert.equal(p1Expired.providerThreadId, nativeA.id);
        assert.equal(p1Expired.pinnedForMs, 1_000);
        const p1Renewed = yield* Queue.take(deferredLogs);
        assert.equal(p1Renewed.providerThreadId, nativeB.id);
        assert.equal(p1Renewed.pinnedForMs, 0);

        // Phase 2: app-thread-only delta (no providerThreadId) renews loaded native-b only; silent native-a expires.
        yield* resetIdleSiblingPair("p2");
        yield* TestClock.adjust("1 second");
        const p2Start = yield* takeTwo(deferredLogs);
        assert.deepEqual(
          p2Start.map((entry) => entry.pinnedForMs),
          [0, 0],
        );
        yield* offerAndFence(
          {
            type: "command_output.delta",
            driver: CODEX_DRIVER,
            threadId: threadA!.threadId,
            itemId,
            chunk: "b-implicit",
          },
          "p2-delta-implicit",
        );
        yield* TestClock.adjust("1 second");
        assert.equal(yield* Queue.take(unloads), "unload:native-a");
        const p2Expired = yield* Queue.take(expiredLogs);
        assert.equal(p2Expired.providerThreadId, nativeA.id);
        assert.equal(p2Expired.pinnedForMs, 1_000);
        const p2Renewed = yield* Queue.take(deferredLogs);
        assert.equal(p2Renewed.providerThreadId, nativeB.id);
        assert.equal(p2Renewed.pinnedForMs, 0);

        // Phase 3: explicit providerThreadId=native-a renews native-a only; silent native-b expires.
        yield* resetIdleSiblingPair("p3");
        yield* TestClock.adjust("1 second");
        const p3Start = yield* takeTwo(deferredLogs);
        assert.deepEqual(
          p3Start.map((entry) => entry.pinnedForMs),
          [0, 0],
        );
        yield* offerAndFence(
          {
            type: "command_output.delta",
            driver: CODEX_DRIVER,
            threadId: threadA!.threadId,
            providerThreadId: nativeA.id,
            itemId,
            chunk: "a-explicit",
          },
          "p3-delta-a",
        );
        yield* TestClock.adjust("1 second");
        assert.equal(yield* Queue.take(unloads), "unload:native-b");
        const p3Expired = yield* Queue.take(expiredLogs);
        assert.equal(p3Expired.providerThreadId, nativeB.id);
        assert.equal(p3Expired.pinnedForMs, 1_000);
        const p3Renewed = yield* Queue.take(deferredLogs);
        assert.equal(p3Renewed.providerThreadId, nativeA.id);
        assert.equal(p3Renewed.pinnedForMs, 0);
      }).pipe(
        Effect.provide(
          Layer.mergeAll(
            layerTest({
              state,
              idleTimeoutMs: 1_000,
              maxIdlePinMs: 1_000,
              unloads,
              hasPendingBackgroundWorkForThread: Effect.succeed(true),
              onEventPulled: (_openIndex, event) =>
                event.type === "provider_session.updated" &&
                (event.providerSession.extensionStatuses?.some((s) => s.key === "fence") ?? false)
                  ? Queue.offer(
                      sentinels,
                      event.providerSession.extensionStatuses!.find((s) => s.key === "fence")!.text,
                    ).pipe(Effect.asVoid)
                  : Effect.void,
            }),
            captureLogs,
          ),
        ),
        Effect.scoped,
      );
    }),
);

it.effect(
  "ProviderSessionManagerV2 skips archiveOnly unload when a sibling delta renews the session pin during the child probe",
  () =>
    Effect.gen(function* () {
      const state = yield* Ref.make(emptyState);
      const childProbeIndex = yield* Ref.make(0);
      const sessionProbeIndex = yield* Ref.make(0);
      const archiveProbeEntered = yield* Deferred.make<void>();
      const blockArchiveProbe = yield* Deferred.make<void>();
      const sentinels = yield* Queue.unbounded<string>();
      const threadDeferredLogs = yield* Queue.unbounded<Record<string, unknown>>();
      const sessionDeferredLogs = yield* Queue.unbounded<Record<string, unknown>>();
      const sessionExpiredLogs = yield* Queue.unbounded<Record<string, unknown>>();
      const unloads = yield* Queue.unbounded<string>();
      const parentThreadId = ThreadId.make("thread-psm-archive-only-pin-race-parent");
      const childThreadId = ThreadId.make("thread-psm-archive-only-pin-race-child");
      const captureLogs = Logger.layer([
        Logger.make(({ message }) => {
          if (!Array.isArray(message)) return;
          const payload =
            typeof message[1] === "object" && message[1] !== null
              ? (message[1] as Record<string, unknown>)
              : {};
          if (message[0] === "orchestration-v2.driver-session.idle-thread-unload-deferred") {
            Queue.offerUnsafe(threadDeferredLogs, payload);
          } else if (message[0] === "orchestration-v2.driver-session.idle-release-deferred") {
            Queue.offerUnsafe(sessionDeferredLogs, payload);
          } else if (message[0] === "orchestration-v2.driver-session.idle-release-pin-expired") {
            Queue.offerUnsafe(sessionExpiredLogs, payload);
          }
        }),
      ]);

      yield* Effect.gen(function* () {
        const eventSink = yield* EventSink.EventSinkV2;
        const idAllocator = yield* IdAllocator.IdAllocatorV2;
        const manager = yield* ProviderSessionManager.ProviderSessionManagerV2;
        const projectionStore = yield* ProjectionStore.ProjectionStoreV2;
        const now = yield* DateTime.now;
        const parentRunId = idAllocator.derive.run({ threadId: parentThreadId, ordinal: 1 });
        const childRunId = idAllocator.derive.run({ threadId: childThreadId, ordinal: 1 });
        const taskId = idAllocator.derive.rootNode({ runId: childRunId });
        const providerSessionId = idAllocator.derive.providerSession({
          providerInstanceId: modelSelection.instanceId,
        });
        const parentProviderThread = makeProviderThread({
          idAllocator,
          threadId: parentThreadId,
          providerSessionId,
          now,
          nativeThreadId: "native-parent",
        });
        const childProviderThread = makeProviderThread({
          idAllocator,
          threadId: childThreadId,
          providerSessionId,
          now,
          nativeThreadId: "native-child",
        });
        const itemId = TurnItemId.make("turn-item:archive-only-pin-race");
        const childCreated = yield* makeThreadCreatedEvent({
          idAllocator,
          threadId: childThreadId,
          now,
          delegatedBy: parentThreadId,
        });
        yield* eventSink.write({
          events: [
            yield* makeThreadCreatedEvent({ idAllocator, threadId: parentThreadId, now }),
            {
              ...childCreated,
              payload: { ...childCreated.payload, forkedFrom: { type: "node", nodeId: taskId } },
            },
            {
              id: yield* idAllocator.allocate.event({ threadId: parentThreadId }),
              type: "subagent.updated",
              threadId: parentThreadId,
              nodeId: taskId,
              providerInstanceId: modelSelection.instanceId,
              occurredAt: now,
              payload: {
                id: taskId,
                threadId: parentThreadId,
                runId: parentRunId,
                parentNodeId: idAllocator.derive.rootNode({ runId: parentRunId }),
                origin: "app_owned",
                createdBy: "agent",
                driver: CODEX_DRIVER,
                providerInstanceId: modelSelection.instanceId,
                providerThreadId: null,
                childThreadId,
                nativeTaskRef: null,
                prompt: "Delegated work",
                title: null,
                model: null,
                completionDelivery: { state: "delivered", observedByRunId: null },
                status: "completed",
                result: "Done.",
                startedAt: now,
                completedAt: now,
                updatedAt: now,
              },
            },
            {
              id: yield* idAllocator.allocate.event({ threadId: parentThreadId }),
              type: "turn-item.updated",
              threadId: parentThreadId,
              driver: CODEX_DRIVER,
              occurredAt: now,
              payload: {
                id: itemId,
                threadId: parentThreadId,
                runId: parentRunId,
                nodeId: idAllocator.derive.rootNode({ runId: parentRunId }),
                providerThreadId: parentProviderThread.id,
                providerTurnId: null,
                nativeItemRef: null,
                parentItemId: null,
                ordinal: 1,
                type: "command_execution",
                status: "running",
                title: null,
                input: "echo sibling",
                output: "",
                startedAt: now,
                completedAt: null,
                updatedAt: now,
              },
            },
          ],
        });

        const parentRuntime = yield* manager.open({
          threadId: parentThreadId,
          providerSessionId,
          modelSelection,
          runtimePolicy,
        });
        const childRuntime = yield* manager.open({
          threadId: childThreadId,
          providerSessionId,
          modelSelection,
          runtimePolicy,
        });
        const queue = (yield* Ref.get(state)).eventQueues.get(String(providerSessionId))!;
        const offerAndFence = (event: ProviderAdapter.ProviderAdapterV2Event, label: string) =>
          Queue.offer(queue, event).pipe(
            Effect.andThen(
              Queue.offer(queue, {
                type: "provider_session.updated",
                driver: CODEX_DRIVER,
                providerSession: {
                  ...parentRuntime.providerSession,
                  extensionStatuses: [{ key: "fence", text: label }],
                },
              }),
            ),
            Effect.andThen(
              Stream.fromQueue(sentinels).pipe(
                Stream.filter((seen) => seen === label),
                Stream.runHead,
              ),
            ),
          );

        const startTurn = (
          runtime: typeof parentRuntime,
          threadId: ThreadId,
          runId: typeof parentRunId,
          providerThread: OrchestrationV2ProviderThread,
        ) =>
          Effect.gen(function* () {
            yield* runtime.startTurn({
              appThread: (yield* projectionStore.getThreadProjection(threadId)).thread,
              threadId,
              runId,
              runOrdinal: 1,
              providerTurnOrdinal: 1,
              attemptId: idAllocator.derive.runAttempt({ runId, attemptOrdinal: 1 }),
              rootNodeId: idAllocator.derive.rootNode({ runId }),
              providerThread,
              message: {
                createdBy: "agent",
                creationSource: "server",
                messageId: yield* idAllocator.allocate.message({ threadId, ordinal: 1 }),
                text: "Work",
                attachments: [],
              },
              modelSelection,
              runtimePolicy,
            });
          });

        // Keep parent busy while child finishes at t=0 so their standalone timers are staggered.
        yield* startTurn(parentRuntime, parentThreadId, parentRunId, parentProviderThread);
        yield* startTurn(childRuntime, childThreadId, childRunId, childProviderThread);
        yield* offerAndFence(makeTerminalEvent(idAllocator, childProviderThread), "child-idle");

        // At t=500, finish parent so releaseIfStillIdle fires at t=1500.
        yield* TestClock.adjust("500 millis");
        yield* offerAndFence(makeTerminalEvent(idAllocator, parentProviderThread), "parent-idle");

        // At t=1000, only child's standalone unloadIdleThread fires and defers until t=2000.
        yield* TestClock.adjust("500 millis");
        const childDeferred = yield* Queue.take(threadDeferredLogs);
        assert.equal(childDeferred.providerThreadId, childProviderThread.id);
        assert.equal(childDeferred.pinnedForMs, 0);

        // At t=1500, parent defers until t=2500 and releaseIfStillIdle enters archiveOnly for child.
        yield* TestClock.adjust("500 millis");
        const parentDeferred = yield* Queue.take(threadDeferredLogs);
        assert.equal(parentDeferred.providerThreadId, parentProviderThread.id);
        assert.equal(parentDeferred.pinnedForMs, 0);
        yield* Deferred.await(archiveProbeEntered);

        // Sibling native delta renews session pin while archiveOnly is blocked in the child probe.
        yield* offerAndFence(
          {
            type: "command_output.delta",
            driver: CODEX_DRIVER,
            threadId: parentThreadId,
            providerThreadId: parentProviderThread.id,
            itemId,
            chunk: "sibling-tick",
          },
          "archive-only-sibling-delta",
        );
        assert.equal((yield* Ref.get(state)).closeCount, 0);
        yield* Deferred.succeed(blockArchiveProbe, undefined);

        // Let archiveOnly finish and releaseIfStillIdle re-sleep until t=2500.
        yield* TestClock.adjust("100 millis");
        assert.equal(yield* Queue.size(unloads), 0);
        assert.equal((yield* Ref.get(state)).closeCount, 0);

        // At t=2000, child's own unloadIdleThread still archives it because archiveOnly skipped it.
        yield* TestClock.adjust("400 millis");
        assert.equal(yield* Queue.take(unloads), "archive:native-child");
        assert.equal((yield* Ref.get(state)).closeCount, 0);

        // At t=2500, idle monitoring continues with a fresh session pin budget.
        yield* TestClock.adjust("500 millis");
        assert.equal((yield* Queue.take(sessionDeferredLogs)).pinnedForMs, 0);
        assert.equal((yield* Ref.get(state)).closeCount, 0);

        // At t=3500, session pin expires and closes.
        yield* TestClock.adjust("1 second");
        assert.equal((yield* Queue.take(sessionExpiredLogs)).pinnedForMs, 1_000);
        assert.equal((yield* Ref.get(state)).closeCount, 1);
      }).pipe(
        Effect.provide(
          Layer.mergeAll(
            layerTest({
              state,
              idleTimeoutMs: 1_000,
              maxIdlePinMs: 1_000,
              unloads,
              hasPendingBackgroundWork: Effect.suspend(() =>
                Ref.modify(sessionProbeIndex, (n) => [n + 1, n + 1] as const).pipe(
                  Effect.map((idx) => idx >= 2),
                ),
              ),
              hasPendingBackgroundWorkForThread: (providerThread) =>
                providerThread.nativeThreadRef?.nativeId === "native-child"
                  ? Ref.modify(childProbeIndex, (n) => [n + 1, n + 1] as const).pipe(
                      Effect.flatMap((idx) => {
                        if (idx === 1) return Effect.succeed(true);
                        if (idx === 2) {
                          return Deferred.succeed(archiveProbeEntered, undefined).pipe(
                            Effect.andThen(Deferred.await(blockArchiveProbe)),
                            Effect.as(false),
                          );
                        }
                        return Effect.succeed(false);
                      }),
                    )
                  : Effect.succeed(true),
              onEventPulled: (_openIndex, event) =>
                event.type === "provider_session.updated" &&
                (event.providerSession.extensionStatuses?.some((s) => s.key === "fence") ?? false)
                  ? Queue.offer(
                      sentinels,
                      event.providerSession.extensionStatuses!.find((s) => s.key === "fence")!.text,
                    ).pipe(Effect.asVoid)
                  : Effect.void,
            }),
            captureLogs,
          ),
        ),
        Effect.scoped,
      );
    }),
);
