import * as DocumentText from "../provider/DocumentText.ts";
import { NodeHttpServer } from "@effect/platform-node";
import * as NodeCrypto from "@effect/platform-node/NodeCrypto";
import * as NodeServices from "@effect/platform-node/NodeServices";
import {
  CommandId,
  EventId,
  MessageId,
  type ModelSelection,
  NodeId,
  type OrchestrationV2Run,
  type OrchestratorMcpCapabilitiesResult,
  type OrchestratorMcpFailure,
  type OrchestratorMcpThreadReadInput,
  ProjectId,
  ProviderDriverKind,
  ProviderInstanceId,
  ProviderThreadId,
  type Project,
  type RepositoryIdentity,
  RunId,
  type ServerProvider,
  ThreadId,
  TurnItemId,
} from "@t3tools/contracts";
import { expect, it } from "@effect/vitest";
import * as Context from "effect/Context";
import * as DateTime from "effect/DateTime";
import * as Deferred from "effect/Deferred";
import * as Effect from "effect/Effect";
import * as Fiber from "effect/Fiber";
import * as Layer from "effect/Layer";
import * as Logger from "effect/Logger";
import * as Option from "effect/Option";
import * as Queue from "effect/Queue";
import * as Ref from "effect/Ref";
import * as Schedule from "effect/Schedule";
import * as Stream from "effect/Stream";
import * as SubscriptionRef from "effect/SubscriptionRef";
import * as Tracer from "effect/Tracer";
import * as FetchHttpClient from "effect/http/FetchHttpClient";
import * as TestClock from "effect/testing/TestClock";
import * as SqlClient from "effect/sql/SqlClient";
import { McpSchema, McpServer } from "effect/ai";

import * as ServerConfig from "../config.ts";
import * as McpHttpServer from "../mcp/McpHttpServer.ts";
import * as McpInvocationContext from "../mcp/McpInvocationContext.ts";
import { idleThreadProjection, liveThreadShell } from "../mcp/McpToolAccess.testkit.ts";
import { CodexProviderCapabilitiesV2 } from "../orchestration-v2/Adapters/CodexAdapterV2.ts";
import * as EventSink from "../orchestration-v2/EventSink.ts";
import * as Orchestrator from "../orchestration-v2/Orchestrator.ts";
import * as ProjectionStore from "../orchestration-v2/ProjectionStore.ts";
import type * as ProviderAdapter from "@t3tools/provider-core/server/ProviderAdapter";
import * as ProviderAdapterRegistry from "../orchestration-v2/ProviderAdapterRegistry.ts";
import * as ProviderContinuationRequests from "@t3tools/provider-core/server/ProviderContinuationRequests";
import * as ThreadLaunch from "../orchestration-v2/ThreadLaunchService.ts";
import * as ThreadManagement from "../orchestration-v2/ThreadManagementService.ts";
import * as ProviderReplayHarness from "../orchestration-v2/testkit/ProviderReplayHarness.ts";
import * as SqlitePersistence from "../persistence/Sqlite.ts";
import * as ManagedProjectFolders from "../project/ManagedProjectFolders.ts";
import * as ProjectCloneTracker from "../project/ProjectCloneTracker.ts";
import * as ProjectService from "../project/ProjectService.ts";
import * as RepositoryIdentityResolver from "../project/RepositoryIdentityResolver.ts";
import * as ProviderRegistry from "../provider/ProviderRegistry.ts";
import * as ScheduledTaskService from "../scheduledTasks/ScheduledTaskService.ts";
import * as SecretRequests from "../secrets/SecretRequests.ts";
import * as ServerSettings from "../serverSettings.ts";
import * as CommandReceiptStore from "../orchestration-v2/CommandReceiptStore.ts";
import * as SourceControlRepositoryService from "../sourceControl/SourceControlRepositoryService.ts";
import * as GitVcsDriver from "../vcs/GitVcsDriver.ts";
import * as PeerForwarding from "./PeerForwarding.ts";
import * as PeerLinks from "./PeerLinks.ts";
import { descriptorOf, layerLinkingEnvironment, linkTo, servePeer } from "./PeerLinks.testkit.ts";
import * as RemoteDelegation from "./RemoteDelegation.ts";
import * as PeerLinkRequests from "./PeerLinkRequests.ts";

// The laptop's agent delegates a task to the box through a link. The box is
// its real /mcp behind real OAuth, with one thread the test finishes; the
// laptop is its real orchestrator and toolkits. The parent here wakes as it
// would for a local child.

const laptop = descriptorOf("environment-laptop", "Laptop");
const box = descriptorOf("environment-box", "Box");
const boxProject = ProjectId.make("project:box");
const instanceId = ProviderInstanceId.make("codex");
const driver = ProviderDriverKind.make("codex");
const modelSelection = { instanceId, model: "gpt-5.4" };

type LaunchedWith = Pick<
  ThreadLaunch.ThreadLaunchInput,
  "modelSelection" | "runtimeMode" | "interactionMode"
>;

/** The thread the box launches for the task, which the test finishes. */
interface TimelineEntry {
  readonly id: TurnItemId;
  readonly runId: RunId;
  readonly text: string;
  readonly type: "assistant_message" | "error";
}

interface BoxThread {
  readonly timeline: Ref.Ref<ReadonlyArray<TimelineEntry> | null>;
  readonly pageSize: Ref.Ref<number>;
  readonly holdRefill: Ref.Ref<boolean>;
  readonly beforeTail: Ref.Ref<Effect.Effect<void>>;
  readonly launched: Ref.Ref<ThreadId | null>;
  /** The link session that launched it, as the box stamps it. */
  readonly linkOrigin: Ref.Ref<{ readonly sessionId: string; readonly label: string } | null>;
  /** The parent the launch names, so the thread there can link back to it. */
  readonly delegatedFrom: Ref.Ref<ThreadLaunch.ThreadLaunchInput["delegatedFrom"] | null>;
  readonly delegatedRole: Ref.Ref<string | null>;
  /** The model and modes it was launched with. */
  readonly launchedWith: Ref.Ref<LaunchedWith | null>;
  /** The first message the thread there was launched with. */
  readonly message: Ref.Ref<string | null>;
  readonly status: Ref.Ref<OrchestrationV2Run["status"]>;
  readonly reply: Ref.Ref<string | null>;
  readonly error: Ref.Ref<string | null>;
  readonly laterError: Ref.Ref<string | null>;
  /** A later run's reply, after the task's own, as a follow-up message would leave. */
  readonly laterReply: Ref.Ref<string | null>;
  /** The reply of a run queued there behind the later one; once set, the thread settles on it. */
  readonly queuedReply: Ref.Ref<string | null>;
  /** A run there restarted, which its continuation finished with this reply. */
  readonly restart: Ref.Ref<{ readonly of: RunId; readonly reply: string } | null>;
  /** The model the provider there reported running the task's run. */
  readonly executedModel: Ref.Ref<string | null>;
  /** The run each wait asked for, in order. */
  readonly waitedFor: Ref.Ref<ReadonlyArray<RunId | undefined>>;
  /** The thread's run ends with a task of its own still running, whose result wakes it again. */
  readonly nested: Ref.Ref<boolean>;
  /** Completed once a wait there blocks on that task. */
  readonly nestedWaiting: Deferred.Deferred<void>;
  /** That task settled and the run it woke answered, with `laterReply`. */
  readonly nestedSettled: Deferred.Deferred<void>;
  /** Waiting there fails with this, as a thread deleted there does. */
  readonly gone: Ref.Ref<boolean>;
  readonly interrupted: Ref.Ref<number>;
  /** What each interrupt or stop there did, once per command id. */
  readonly stops: Ref.Ref<ReadonlyArray<"interrupt" | "thread.stop" | "delegated-tasks">>;
  /** The launch starts no run, as one recorded before its run was kept. */
  readonly runless: Ref.Ref<boolean>;
  /** Completed on the first interrupt there. */
  readonly interruptedOnce: Deferred.Deferred<void>;
  readonly finished: Deferred.Deferred<void>;
  /** Ends the later run a message sent there started, for a wait pinned to it. */
  readonly laterFinished: Deferred.Deferred<void>;
  /** While set, reading the thread there waits: completed once a read starts, released by `releaseRead`. */
  readonly holdRead: Ref.Ref<boolean>;
  readonly readStarted: Deferred.Deferred<void>;
  readonly releaseRead: Deferred.Deferred<void>;
  readonly holdFirstStop: Ref.Ref<boolean>;
  readonly stopStarted: Deferred.Deferred<void>;
  readonly releaseStop: Deferred.Deferred<void>;
  /** Messages sent to the thread there after its launch, each starting a later run. */
  readonly sent: Ref.Ref<ReadonlyArray<string>>;
  /** Runs as the launch there is answered, before the laptop hears back. */
  readonly afterLaunch: Ref.Ref<Effect.Effect<void>>;
}

const makeBoxThread = Effect.gen(function* () {
  return {
    timeline: yield* Ref.make<ReadonlyArray<TimelineEntry> | null>(null),
    pageSize: yield* Ref.make(1),
    holdRefill: yield* Ref.make(false),
    beforeTail: yield* Ref.make<Effect.Effect<void>>(Effect.void),
    launched: yield* Ref.make<ThreadId | null>(null),
    linkOrigin: yield* Ref.make<{ readonly sessionId: string; readonly label: string } | null>(
      null,
    ),
    delegatedFrom: yield* Ref.make<ThreadLaunch.ThreadLaunchInput["delegatedFrom"] | null>(null),
    delegatedRole: yield* Ref.make<string | null>(null),
    launchedWith: yield* Ref.make<LaunchedWith | null>(null),
    message: yield* Ref.make<string | null>(null),
    status: yield* Ref.make<OrchestrationV2Run["status"]>("running"),
    reply: yield* Ref.make<string | null>("Working…"),
    error: yield* Ref.make<string | null>(null),
    laterError: yield* Ref.make<string | null>(null),
    laterReply: yield* Ref.make<string | null>(null),
    queuedReply: yield* Ref.make<string | null>(null),
    restart: yield* Ref.make<{ readonly of: RunId; readonly reply: string } | null>(null),
    executedModel: yield* Ref.make<string | null>(null),
    waitedFor: yield* Ref.make<ReadonlyArray<RunId | undefined>>([]),
    nested: yield* Ref.make(false),
    nestedWaiting: yield* Deferred.make<void>(),
    nestedSettled: yield* Deferred.make<void>(),
    gone: yield* Ref.make(false),
    interrupted: yield* Ref.make(0),
    stops: yield* Ref.make<ReadonlyArray<"interrupt" | "thread.stop" | "delegated-tasks">>([]),
    runless: yield* Ref.make(false),
    interruptedOnce: yield* Deferred.make<void>(),
    finished: yield* Deferred.make<void>(),
    laterFinished: yield* Deferred.make<void>(),
    holdRead: yield* Ref.make(false),
    readStarted: yield* Deferred.make<void>(),
    releaseRead: yield* Deferred.make<void>(),
    holdFirstStop: yield* Ref.make(false),
    stopStarted: yield* Deferred.make<void>(),
    releaseStop: yield* Deferred.make<void>(),
    sent: yield* Ref.make<ReadonlyArray<string>>([]),
    afterLaunch: yield* Ref.make<Effect.Effect<void>>(Effect.void),
  } satisfies BoxThread;
});

/** The box's projects: more than a page, with this repository's last. */
const boxProjects: ReadonlyArray<Project> = [
  ...Array.from({ length: 120 }, (_, index) => ({
    id: ProjectId.make(`project:box-other-${index}`),
    title: `other ${index}`,
    workspaceRoot: `/srv/other-${index}`,
    repositoryIdentity: null,
    defaultModelSelection: null,
    scripts: [],
    createdAt: "2026-10-01T00:00:00.000Z",
    updatedAt: "2026-10-01T00:00:00.000Z",
    deletedAt: null,
  })),
  {
    id: boxProject,
    title: "app",
    workspaceRoot: "/srv/app",
    repositoryIdentity: {
      canonicalKey: "github.com/acme/app",
      locator: {
        source: "git-remote",
        remoteName: "origin",
        remoteUrl: "git@github.com:acme/app.git",
      },
    },
    defaultModelSelection: null,
    scripts: [],
    createdAt: "2026-10-01T00:00:00.000Z",
    updatedAt: "2026-10-01T00:00:00.000Z",
    deletedAt: null,
  },
];

const serveBox = (
  thread: BoxThread,
  providers: ReadonlyArray<ServerProvider> = [boxClaude],
  settingsOverride?: Parameters<typeof ServerSettings.layerTest>[0],
) => {
  return servePeer(box, boxToolkitLayer(thread, providers, settingsOverride));
};

const boxRunId = RunId.make("run:box");
const boxLaterRunId = RunId.make("run:box-later");
const boxQueuedRunId = RunId.make("run:box-queued");
const continuationOf = (runId: RunId) => RunId.make(`${runId}:restarted`);

const boxToolkitLayer = (
  thread: BoxThread,
  providers: ReadonlyArray<ServerProvider> = [boxClaude],
  settingsOverride?: Parameters<typeof ServerSettings.layerTest>[0],
) => {
  const runId = boxRunId;
  const interrupts = new Set<string>();
  const shellOf = (threadId: ThreadId) =>
    Effect.gen(function* () {
      if ((yield* Ref.get(thread.launched)) !== threadId) return null;
      const linkOrigin = yield* Ref.get(thread.linkOrigin);
      return {
        ...liveThreadShell(threadId, { runtimeMode: "full-access" }),
        projectId: boxProject,
        ...(linkOrigin === null ? {} : { linkOrigin }),
      };
    });
  const runOf = (status: OrchestrationV2Run["status"]) =>
    ({
      id: runId,
      threadId: ThreadId.make("thread:box"),
      ordinal: 1,
      status,
      modelSelection,
      activeAttemptId: "attempt:box",
      requestedAt: DateTime.makeUnsafe(0),
      startedAt: DateTime.makeUnsafe(0),
      completedAt: null,
    }) as unknown as OrchestrationV2Run;
  const projectionOf = (threadId: ThreadId) =>
    Effect.gen(function* () {
      const shell = yield* shellOf(threadId);
      const status = yield* Ref.get(thread.status);
      const runless = yield* Ref.get(thread.runless);
      const model = yield* Ref.get(thread.executedModel);
      return shell === null
        ? (null as never)
        : {
            ...idleThreadProjection(shell),
            runs: runless ? [] : [runOf(status)],
            providerTurns: (model === null
              ? []
              : [{ runAttemptId: "attempt:box", ordinal: 1, model }]) as never,
          };
    });
  // One record per command id, as its receipt replays a repeat.
  const recordStop = (commandId: string, kind: "interrupt" | "thread.stop" | "delegated-tasks") =>
    Effect.gen(function* () {
      if (interrupts.has(`${kind}:${commandId}`)) return;
      interrupts.add(`${kind}:${commandId}`);
      yield* Ref.update(thread.stops, (seen) => [...seen, kind]);
      if (kind !== "delegated-tasks") {
        yield* Ref.update(thread.interrupted, (count) => count + 1);
        yield* Deferred.succeed(thread.interruptedOnce, undefined);
      }
    });
  const layerBoxThreads = Layer.mock(ThreadManagement.ThreadManagementService)({
    getThreadShell: shellOf,
    hasReceipt: () => Effect.succeed(false),
    hasAcceptedReceipt: () => Effect.succeed(false),
    getProjectThreadRecords: (input) => projectionOf(input.threadId),
    getThreadRecords: (threadId) => projectionOf(threadId),
    getRunCount: (threadId) =>
      projectionOf(threadId).pipe(Effect.map((projection) => projection.runs.length)),
    waitForThread: (input) =>
      Effect.gen(function* () {
        yield* Ref.update(thread.waitedFor, (seen) => [...seen, input.runId]);
        // A thread with no run has nothing to wait for.
        if (yield* Ref.get(thread.runless)) {
          return { threadId: input.threadId, run: null, timedOut: false };
        }
        if (yield* Ref.get(thread.gone)) {
          return yield* new ThreadManagement.ThreadManagementThreadNotFoundError({
            projectId: boxProject,
            threadId: input.threadId,
          });
        }
        // The queued run's own task stays open while the follow-up ahead of it settles.
        if (input.runId === boxQueuedRunId) return yield* Effect.never;
        if (input.runId === boxLaterRunId) {
          const laterDone = yield* Deferred.await(thread.laterFinished).pipe(
            Effect.timeoutOption(input.timeoutMs),
          );
          // Settled, the thread's answer is the run queued behind it, once there is one.
          const queued =
            Option.isSome(laterDone) &&
            input.untilDelegatedWorkSettled === true &&
            (yield* Ref.get(thread.queuedReply)) !== null;
          // A restarted run is reported as its continuation, as the box follows the chain.
          const restarted = (yield* Ref.get(thread.restart))?.of;
          const latest = (runId: RunId) => (runId === restarted ? continuationOf(runId) : runId);
          return {
            threadId: input.threadId,
            run: {
              id: latest(boxLaterRunId),
              status: Option.isSome(laterDone) ? "completed" : "running",
            } as OrchestrationV2Run,
            timedOut: Option.isNone(laterDone),
            ...(queued
              ? {
                  resultRun: {
                    id: latest(boxQueuedRunId),
                    status: "completed",
                  } as OrchestrationV2Run,
                }
              : {}),
          };
        }
        const done = yield* Deferred.await(thread.finished).pipe(
          Effect.timeoutOption(input.timeoutMs),
        );
        // Only a waiter that asks waits past the run for the thread's own task.
        if (
          Option.isSome(done) &&
          input.untilDelegatedWorkSettled === true &&
          (yield* Ref.get(thread.nested))
        ) {
          yield* Deferred.succeed(thread.nestedWaiting, undefined);
          const settled = yield* Deferred.await(thread.nestedSettled).pipe(
            Effect.timeoutOption(input.timeoutMs),
          );
          return {
            threadId: input.threadId,
            run: { id: runId, status: yield* Ref.get(thread.status) } as OrchestrationV2Run,
            timedOut: Option.isNone(settled),
            ...(Option.isSome(settled)
              ? { resultRun: { id: boxLaterRunId, status: "completed" } as OrchestrationV2Run }
              : {}),
          };
        }
        // Unpinned, a wait reports the latest run: a later one once there is one.
        const later = input.runId === undefined && (yield* Ref.get(thread.laterReply)) !== null;
        return {
          threadId: input.threadId,
          run: {
            id: later ? boxLaterRunId : runId,
            status: later ? "completed" : yield* Ref.get(thread.status),
          } as OrchestrationV2Run,
          timedOut: Option.isNone(done),
        };
      }),
    getTimelinePage: (threadId, options) =>
      Effect.gen(function* () {
        if (options.afterPosition === 299 && options.itemId === undefined) {
          yield* Ref.getAndSet(thread.beforeTail, Effect.void).pipe(Effect.flatten);
        }
        if (
          (yield* Ref.get(thread.holdRead)) ||
          (options.itemId !== undefined && (yield* Ref.get(thread.holdRefill)))
        ) {
          yield* Deferred.succeed(thread.readStarted, undefined);
          yield* Deferred.await(thread.releaseRead);
        }
        const reply = yield* Ref.get(thread.reply);
        const later = yield* Ref.get(thread.laterReply);
        const queued = yield* Ref.get(thread.queuedReply);
        const error = yield* Ref.get(thread.error);
        const laterError = yield* Ref.get(thread.laterError);
        const restart = yield* Ref.get(thread.restart);
        // One item per page, with errors available only in the activity view.
        const replies = (
          (yield* Ref.get(thread.timeline)) ?? [
            ...(reply === null
              ? []
              : [
                  {
                    id: TurnItemId.make("item:reply"),
                    runId,
                    text: reply,
                    type: "assistant_message",
                  },
                ]),
            ...(error === null
              ? []
              : [{ id: TurnItemId.make("item:error"), runId, text: error, type: "error" }]),
            ...(later === null
              ? []
              : [
                  {
                    id: TurnItemId.make("item:later-reply"),
                    runId: boxLaterRunId,
                    text: later,
                    type: "assistant_message",
                  },
                ]),
            ...(laterError === null
              ? []
              : [
                  {
                    id: TurnItemId.make("item:later-error"),
                    runId: boxLaterRunId,
                    text: laterError,
                    type: "error",
                  },
                ]),
            ...(queued === null
              ? []
              : [
                  {
                    id: TurnItemId.make("item:queued-reply"),
                    runId: boxQueuedRunId,
                    text: queued,
                    type: "assistant_message",
                  },
                ]),
            ...(restart === null
              ? []
              : [
                  {
                    id: TurnItemId.make("item:restarted-reply"),
                    runId: continuationOf(restart.of),
                    text: restart.reply,
                    type: "assistant_message",
                  },
                ]),
          ]
        )
          // Position 0 is the task's prompt, which the follower reads past.
          .map((entry, index) => ({ ...entry, position: index + 1 }));
        const visible =
          options.itemId === undefined
            ? replies.filter(
                (entry) => options.view === "activity" || entry.type === "assistant_message",
              )
            : replies.filter((entry) => entry.id === options.itemId);
        const matching = visible
          .filter((entry) => entry.position > (options.afterPosition ?? -1))
          .slice(0, yield* Ref.get(thread.pageSize));
        return {
          items: matching.map(({ id, runId: itemRunId, text, position, type }) => ({
            position,
            visibility: "local" as const,
            sourceThreadId: threadId,
            sourceItemId: id,
            item: {
              id,
              threadId,
              runId: itemRunId,
              nodeId: null,
              providerThreadId: null,
              providerTurnId: null,
              nativeItemRef: null,
              parentItemId: null,
              ordinal: 1,
              status: "completed" as const,
              title: null,
              startedAt: DateTime.makeUnsafe(0),
              completedAt: DateTime.makeUnsafe(0),
              updatedAt: DateTime.makeUnsafe(0),
              ...(type === "error"
                ? { type, failure: { message: text } }
                : {
                    type: "assistant_message" as const,
                    messageId: MessageId.make(`message:${id}`),
                    text,
                    streaming: false,
                  }),
            } as never,
          })),
          totalItems: replies.length + 1,
          hasMore:
            options.itemId === undefined &&
            matching.length > 0 &&
            visible.some((entry) => entry.position > matching.at(-1)!.position),
          hasEarlier: false,
        };
      }),
    interruptThread: (input) =>
      recordStop(input.commandId, "interrupt").pipe(
        Effect.as({ type: "interrupt_requested", run: runOf("running") } as never),
      ),
    dispatch: (command) =>
      command.type === "thread.stop"
        ? recordStop(command.commandId, "thread.stop").pipe(
            Effect.tap(() =>
              Effect.gen(function* () {
                if (!(yield* Ref.getAndSet(thread.holdFirstStop, false))) return;
                yield* Deferred.succeed(thread.stopStarted, undefined);
                yield* Deferred.await(thread.releaseStop);
              }),
            ),
            Effect.as({ sequence: 0, storedEvents: [] } as never),
          )
        : Effect.die(`The box does not expect ${command.type}`),
    stopDelegatedTasks: (input) => recordStop(input.commandId, "delegated-tasks"),
    sendToThread: (input) =>
      Ref.update(thread.sent, (seen) => [...seen, input.text]).pipe(
        Effect.as(
          (input.mode === "queue"
            ? { run: { id: boxQueuedRunId, status: "queued" }, delivery: "queued" }
            : { run: { id: boxLaterRunId, status: "running" }, delivery: "started" }) as never,
        ),
      ),
  });
  const layerBoxLaunches = Layer.mock(ThreadLaunch.ThreadLaunchService)({
    launch: (input) =>
      Ref.get(thread.runless).pipe(
        Effect.flatMap((runless) =>
          Ref.set(thread.launched, input.threadId!).pipe(
            Effect.andThen(Ref.set(thread.linkOrigin, input.linkOrigin ?? null)),
            Effect.andThen(Ref.set(thread.delegatedFrom, input.delegatedFrom ?? null)),
            Effect.andThen(Ref.set(thread.message, input.initialMessage?.text ?? null)),
            Effect.andThen(
              Ref.set(thread.launchedWith, {
                modelSelection: input.modelSelection,
                runtimeMode: input.runtimeMode,
                interactionMode: input.interactionMode,
              }),
            ),
            Effect.andThen(Effect.flatten(Ref.get(thread.afterLaunch))),
            Effect.as({
              threadId: input.threadId,
              projection: {
                thread: {
                  id: input.threadId,
                  projectId: input.projectId,
                  title: input.title,
                  modelSelection: input.modelSelection,
                },
                runs:
                  input.initialMessage?.messageId && !runless
                    ? [
                        {
                          id: runId,
                          status: "running",
                          userMessageId: input.initialMessage.messageId,
                        },
                      ]
                    : [],
              },
              resumed: false,
            } as unknown as ThreadLaunch.ThreadLaunchResult),
          ),
        ),
      ),
  });
  return Layer.merge(
    McpHttpServer.layerOrchestratorToolkit,
    McpHttpServer.layerProjectRegistration,
  ).pipe(
    Layer.provide(DocumentText.layer.pipe(Layer.provideMerge(NodeServices.layer))),
    Layer.provide(NodeCrypto.layer),
    Layer.provide(layerBoxThreads),
    Layer.provide(layerBoxLaunches),
    Layer.provide(Layer.mock(RemoteDelegation.RemoteDelegation)({})),
    Layer.provide(Layer.mock(PeerForwarding.PeerForwarding)({})),
    Layer.provide(Layer.mock(PeerLinkRequests.PeerLinkRequests)({})),
    Layer.provide(Layer.mock(PeerLinks.PeerLinks)({})),
    Layer.provide(
      Layer.mock(ManagedProjectFolders.ManagedProjectFolders)({ namedProjectsRoot: "/p" }),
    ),
    Layer.provide(Layer.mock(GitVcsDriver.GitVcsDriver)({})),
    Layer.provide(Layer.mock(SourceControlRepositoryService.SourceControlRepositoryService)({})),
    Layer.provide(
      ServerConfig.layerTest(process.cwd(), { prefix: "t3-remote-delegation-box-" }).pipe(
        Layer.provide(NodeServices.layer),
      ),
    ),
    Layer.provide(
      Layer.mock(ProviderRegistry.ProviderRegistry)({
        getProviders: Effect.succeed(providers),
      }),
    ),
    Layer.provide(
      Layer.mock(ProviderAdapterRegistry.ProviderAdapterRegistryV2)({
        list: () => Effect.succeed(providers.map((provider) => provider.instanceId)),
      }),
    ),
    Layer.provide(Layer.mock(ScheduledTaskService.ScheduledTaskService)({})),
    Layer.provide(
      Layer.mock(ProjectService.ProjectService)({
        getById: (id) =>
          Effect.succeed(Option.fromNullishOr(boxProjects.find((project) => project.id === id))),
        // More than a page, so finding the project with this repository pages.
        listPage: ({ cursor, limit }) =>
          Effect.succeed({
            projects: boxProjects.slice(cursor, cursor + limit),
            nextCursor: cursor + limit < boxProjects.length ? cursor + limit : null,
          }),
      }),
    ),
    Layer.provide(Layer.mock(ProjectCloneTracker.ProjectCloneTracker)({})),
    Layer.provide(Layer.mock(SecretRequests.SecretRequests)({})),
    Layer.provide(ServerSettings.layerTest(settingsOverride)),
    Layer.provide(NodeServices.layer),
  );
};

const mcpClient = McpSchema.McpServerClient.of({
  clientId: 1,
  protocolVersion: "2025-06-18",
  clientCapabilities: {},
  clientInfo: { name: "remote-delegation", version: "1" },
  initializePayload: {
    protocolVersion: "2025-06-18",
    capabilities: {},
    clientInfo: { name: "remote-delegation", version: "1" },
  },
  getClient: Effect.die("unused"),
});

/** The box's only provider: a Claude instance, under its own id. */
const boxClaude: ServerProvider = {
  instanceId: ProviderInstanceId.make("claude-box"),
  driver: ProviderDriverKind.make("claudeAgent"),
  enabled: true,
  installed: true,
  version: "test",
  status: "ready",
  auth: { status: "authenticated" },
  checkedAt: "2026-09-13T00:00:00.000Z",
  models: [
    { slug: "claude-sonnet-4-6", name: "Claude Sonnet", isCustom: false, capabilities: null },
  ],
  slashCommands: [],
  skills: [],
};

const adapter = {
  instanceId,
  driver,
  getCapabilities: () => Effect.succeed(CodexProviderCapabilitiesV2),
  planSelectionTransition: () => Effect.succeed({ type: "apply_on_next_turn" as const }),
  openSession: () => Effect.die("No provider process needed"),
} as ProviderAdapter.ProviderAdapterV2["Service"];

/**
 * The laptop: a real orchestrator (in-memory SQLite) whose parent thread has
 * a live run, the real orchestrator toolkit, and RemoteDelegation. Built in
 * its own scope so a test can tear it down and build it again on the same
 * database, as a restart does.
 */
const makeLaptop = (
  database: Context.Context<SqlClient.SqlClient>,
  offers: SubscriptionRef.SubscriptionRef<
    ReadonlyArray<ProviderContinuationRequests.ProviderContinuationRequest>
  >,
  /** The laptop's links from before a restart, which keep their sessions there. */
  kept?: Context.Context<Layer.Success<ReturnType<typeof layerLinkingEnvironment>>>,
  /** Runs as each follow attempt here starts, on its follower's fiber. */
  beforeFollow: Effect.Effect<void, Orchestrator.OrchestratorV2Error> = Effect.void,
  /** Optionally intercepts remote `orchestrator_capabilities` calls for truncation tests. */
  interceptCapabilities?: (
    input: { readonly search?: string | undefined },
    next: () => Effect.Effect<OrchestratorMcpCapabilitiesResult, OrchestratorMcpFailure>,
  ) => Effect.Effect<OrchestratorMcpCapabilitiesResult, OrchestratorMcpFailure>,
  localProviders: ReadonlyArray<ServerProvider> = [],
) =>
  Effect.gen(function* () {
    const linking = kept ?? (yield* layerLinkingEnvironment(laptop).pipe(Layer.build));
    const layerDatabase = Layer.succeedContext(database);
    const layerOrchestrator = Layer.mergeAll(
      layerDatabase,
      ProjectionStore.layer.pipe(Layer.provide(layerDatabase)),
      ProviderReplayHarness.layerWithRegistry(
        { name: "remote-delegation-laptop" },
        ProviderAdapterRegistry.layerFromAdapters([adapter]),
        { databaseLayer: layerDatabase, runEffectWorker: false },
      ),
    ).pipe(
      Layer.provide(
        Layer.succeed(ProviderContinuationRequests.ProviderContinuationRequests, {
          offer: (request) => SubscriptionRef.update(offers, (seen) => [...seen, request]),
          take: Effect.never,
        }),
      ),
    );
    const layerThreads = ThreadManagement.layer.pipe(
      Layer.provide(CommandReceiptStore.layer.pipe(Layer.provide(layerDatabase))),
      Layer.provideMerge(Layer.merge(layerOrchestrator, ServerSettings.layerTest())),
    );
    const layerHere = McpHttpServer.layerOrchestratorToolkit.pipe(
      Layer.provideMerge(McpHttpServer.layerInProcessMcpServer),
      Layer.provideMerge(
        RemoteDelegation.layer.pipe(
          Layer.provide(
            Layer.succeed(
              ServerSettings.ServerSettingsService,
              Context.get(linking, ServerSettings.ServerSettingsService),
            ),
          ),
          Layer.provide(
            Layer.effect(
              ThreadManagement.ThreadManagementService,
              Effect.gen(function* () {
                const threads = yield* ThreadManagement.ThreadManagementService;
                return {
                  ...threads,
                  getThreadEventSequence: (threadId: ThreadId) =>
                    beforeFollow.pipe(Effect.andThen(threads.getThreadEventSequence(threadId))),
                };
              }),
            ),
          ),
          Layer.provideMerge(
            interceptCapabilities === undefined
              ? PeerForwarding.layer
              : Layer.effect(
                  PeerForwarding.PeerForwarding,
                  Effect.gen(function* () {
                    const forwarding = yield* PeerForwarding.PeerForwarding;
                    const call: typeof forwarding.call = (scope, tool, environmentId, input) =>
                      tool.name === "orchestrator_capabilities"
                        ? (interceptCapabilities(
                            input as { readonly search?: string | undefined },
                            () =>
                              forwarding.call(scope, tool, environmentId, input) as Effect.Effect<
                                OrchestratorMcpCapabilitiesResult,
                                OrchestratorMcpFailure
                              >,
                          ) as never)
                        : forwarding.call(scope, tool, environmentId, input);
                    return { ...forwarding, call };
                  }),
                ).pipe(Layer.provideMerge(PeerForwarding.layer)),
          ),
          Layer.provide(
            Layer.mock(ProjectService.ProjectService)({
              // A cold enrichment cache: the project itself reports no identity yet.
              getById: () =>
                Effect.succeedSome({
                  workspaceRoot: "/home/me/app",
                  repositoryIdentity: null,
                } as never),
            }),
          ),
          Layer.provide(
            Layer.mock(RepositoryIdentityResolver.RepositoryIdentityResolver)({
              resolve: (cwd) =>
                Effect.succeed(
                  cwd === "/home/me/app"
                    ? ({ canonicalKey: "github.com/acme/app" } as RepositoryIdentity)
                    : null,
                ),
            }),
          ),
        ),
      ),
      Layer.provide(Layer.succeedContext(linking)),
      Layer.provide(Layer.mock(PeerLinkRequests.PeerLinkRequests)({})),
      Layer.provide(NodeCrypto.layer),
      Layer.provideMerge(layerThreads),
      Layer.provide(
        Layer.mock(ProviderRegistry.ProviderRegistry)({
          getProviders: Effect.succeed(localProviders),
        }),
      ),
      Layer.provide(Layer.mock(ProviderAdapterRegistry.ProviderAdapterRegistryV2)({})),
      Layer.provide(Layer.mock(ScheduledTaskService.ScheduledTaskService)({})),
      Layer.provide(Layer.mock(ProjectService.ProjectService)({})),
      Layer.provide(Layer.mock(ProjectCloneTracker.ProjectCloneTracker)({})),
      Layer.provide(Layer.mock(SecretRequests.SecretRequests)({})),
      Layer.provide(Layer.mock(ThreadLaunch.ThreadLaunchService)({})),
      Layer.provide(Layer.mock(GitVcsDriver.GitVcsDriver)({})),
      Layer.fresh,
    );
    const here = yield* Layer.build(layerHere);
    const server = Context.get(here, McpServer.McpServer);
    return {
      links: Context.get(linking, PeerLinks.PeerLinks),
      settings: Context.get(linking, ServerSettings.ServerSettingsService),
      orchestrator: Context.get(here, Orchestrator.OrchestratorV2),
      remote: Context.get(here, RemoteDelegation.RemoteDelegation),
      threads: Context.get(here, ThreadManagement.ThreadManagementService),
      projections: Context.get(here, ProjectionStore.ProjectionStoreV2),
      sink: Context.get(here, EventSink.EventSinkV2),
      call: (name: string, args: Record<string, unknown>, scope = parentScope) =>
        server
          .callTool({ name, arguments: args })
          .pipe(
            Effect.provideService(McpInvocationContext.McpInvocationContext, scope),
            Effect.provideService(McpSchema.McpServerClient, mcpClient),
          ),
    };
  });

const parentThreadId = ThreadId.make("thread:laptop-parent");
const parentRunId = RunId.make("run:laptop-parent");
const parentRootNode = NodeId.make("node:laptop-parent:root");
const parentScope: McpInvocationContext.McpInvocationScope = {
  environmentId: laptop.environmentId,
  requestNamespace: "provider-session:laptop-parent",
  thread: {
    threadId: parentThreadId,
    providerSessionId: "provider-session:laptop-parent",
    providerInstanceId: instanceId,
  },
  client: undefined,
  capabilities: new Set(["orchestration"]),
  issuedAt: 1,
};

/** The laptop's parent thread, mid-turn when its agent delegates. */
const seedParent = (
  laptopEnv: Effect.Success<ReturnType<typeof makeLaptop>>,
  parentModelSelection: ModelSelection = modelSelection,
) =>
  Effect.gen(function* () {
    const now = yield* DateTime.now;
    const providerThreadId = ProviderThreadId.make("provider-thread:laptop-parent");
    yield* laptopEnv.orchestrator.dispatch({
      type: "thread.create",
      createdBy: "user",
      creationSource: "web",
      commandId: CommandId.make("command:create:laptop-parent"),
      threadId: parentThreadId,
      projectId: ProjectId.make("project:laptop"),
      title: "Laptop parent",
      modelSelection: parentModelSelection,
      runtimeMode: "full-access",
      interactionMode: "default",
      branch: null,
      worktreePath: null,
    });
    yield* laptopEnv.sink.write({
      commandId: CommandId.make("command:seed:laptop-parent"),
      events: [
        {
          id: EventId.make("event:seed-provider-thread:laptop-parent"),
          type: "provider-thread.updated",
          threadId: parentThreadId,
          driver,
          providerInstanceId: instanceId,
          occurredAt: now,
          payload: {
            id: providerThreadId,
            driver,
            providerInstanceId: instanceId,
            providerSessionId: null,
            appThreadId: parentThreadId,
            ownerNodeId: parentRootNode,
            nativeThreadRef: { driver, nativeId: "native:laptop-parent", strength: "strong" },
            nativeConversationHeadRef: null,
            status: "active",
            firstRunOrdinal: 1,
            lastRunOrdinal: 1,
            handoffIds: [],
            forkedFrom: null,
            createdAt: now,
            updatedAt: now,
          },
        },
        {
          id: EventId.make("event:seed-node:laptop-parent"),
          type: "node.updated",
          threadId: parentThreadId,
          runId: parentRunId,
          nodeId: parentRootNode,
          driver,
          providerInstanceId: instanceId,
          occurredAt: now,
          payload: {
            id: parentRootNode,
            threadId: parentThreadId,
            runId: parentRunId,
            parentNodeId: null,
            rootNodeId: parentRootNode,
            kind: "root_turn",
            status: "running",
            countsForRun: true,
            providerThreadId,
            providerTurnId: null,
            nativeItemRef: null,
            runtimeRequestId: null,
            checkpointScopeId: null,
            startedAt: now,
            completedAt: null,
          },
        },
        {
          id: EventId.make("event:seed-run:laptop-parent"),
          type: "run.updated",
          threadId: parentThreadId,
          runId: parentRunId,
          nodeId: parentRootNode,
          providerInstanceId: instanceId,
          occurredAt: now,
          payload: {
            id: parentRunId,
            threadId: parentThreadId,
            ordinal: 1,
            providerInstanceId: instanceId,
            modelSelection: parentModelSelection,
            providerThreadId,
            userMessageId: MessageId.make("message:seed-user:laptop-parent"),
            rootNodeId: parentRootNode,
            activeAttemptId: null,
            status: "running",
            requestedAt: now,
            startedAt: now,
            completedAt: null,
            checkpointId: null,
            contextHandoffId: null,
          },
        },
      ],
    });
  });

const delegateToBox = (laptopEnv: Effect.Success<ReturnType<typeof makeLaptop>>) =>
  laptopEnv
    .call("delegate_task", {
      task: "Run the full suite on the box.",
      target: {
        environmentId: box.environmentId,
        providerInstanceId: instanceId,
        model: "gpt-5.4",
      },
      mode: "async",
      clientRequestId: "suite-on-box",
    })
    .pipe(
      Effect.map((result) => {
        expect(result.isError, JSON.stringify(result.content)).toBe(false);
        return result.structuredContent as {
          taskId: NodeId;
          status: string;
          childThreadId: null;
          remoteChild: { environmentId: string; threadId: ThreadId; label: string };
          link?: string;
        };
      }),
    );

/** Waits until the task here has the result its thread there ended with. */
const taskResult = (laptopEnv: Effect.Success<ReturnType<typeof makeLaptop>>, taskId: NodeId) =>
  laptopEnv.orchestrator
    .streamStoredEventsFrom({
      threadId: parentThreadId,
      afterSequence: 0,
      eventType: "subagent.updated",
    })
    .pipe(
      Stream.filter(
        (stored) =>
          stored.event.type === "subagent.updated" &&
          stored.event.payload.id === taskId &&
          stored.event.payload.result !== null,
      ),
      Stream.runHead,
      Effect.map((stored) =>
        Option.isSome(stored) && stored.value.event.type === "subagent.updated"
          ? stored.value.event.payload
          : undefined,
      ),
    );

const captureThreadReads = (nativeFetch: typeof globalThis.fetch) => {
  const reads: Array<OrchestratorMcpThreadReadInput> = [];
  const fetch: typeof globalThis.fetch = (input, init) => {
    const body = init?.body instanceof Uint8Array ? new TextDecoder().decode(init.body) : null;
    if (body?.startsWith("{")) {
      const rpc: {
        method?: string;
        params?: { name?: string; arguments?: OrchestratorMcpThreadReadInput };
      } = JSON.parse(body);
      if (
        rpc.method === "tools/call" &&
        rpc.params?.name === "t3_thread_read" &&
        rpc.params.arguments !== undefined
      ) {
        reads.push(rpc.params.arguments);
      }
    }
    return nativeFetch(input, init);
  };
  return { reads, fetch };
};

it.effect("a task delegated to the box wakes the laptop's parent when it ends there", () =>
  Effect.scoped(
    Effect.gen(function* () {
      const thread = yield* makeBoxThread;
      const b = yield* serveBox(thread);
      const offers = yield* SubscriptionRef.make<
        ReadonlyArray<ProviderContinuationRequests.ProviderContinuationRequest>
      >([]);
      const database = yield* SqlitePersistence.layerMemory.pipe(Layer.build);
      const a = yield* makeLaptop(database, offers);
      yield* linkTo(a.links, b, "full-access");
      yield* seedParent(a);

      const delegated = yield* delegateToBox(a);
      expect(delegated).toMatchObject({
        status: "running",
        childThreadId: null,
        remoteChild: { environmentId: box.environmentId, label: "Box" },
      });
      // The box launched it in the project with the same repository.
      expect(yield* Ref.get(thread.launched)).toBe(delegated.remoteChild.threadId);
      // Its link opens the thread there, so the parent can mention it like any other.
      expect(delegated.link).toBe(
        `[Laptop parent](t3-thread://v2/${box.environmentId}/${delegated.remoteChild.threadId})`,
      );
      // ...naming the parent here, so the thread there links back to it.
      expect(yield* Ref.get(thread.delegatedFrom)).toEqual({
        environmentId: laptop.environmentId,
        threadId: parentThreadId,
        title: "Laptop parent",
      });
      // A retry with the same key launches nothing new and records nothing new.
      const retried = yield* delegateToBox(a);
      expect(retried.taskId).toBe(delegated.taskId);
      expect((yield* a.orchestrator.getThreadProjection(parentThreadId)).subagents).toHaveLength(1);

      // Its provider there has not started the turn yet.
      yield* Ref.set(thread.status, "starting");
      const starting = yield* a.call("task_status", { taskId: delegated.taskId });
      expect(starting.structuredContent).toMatchObject({
        status: "starting",
        workState: "working",
      });
      yield* Ref.set(thread.status, "running");

      const historyReads: Array<string> = [];
      const historyTracer = Tracer.make({
        span(options) {
          const span = new Tracer.NativeSpan(options);
          const end = span.end.bind(span);
          span.end = (endTime, exit) => {
            end(endTime, exit);
            const query = span.attributes.get("db.query.text");
            if (
              typeof query === "string" &&
              /\bSELECT\s+payload_json\s+FROM orchestration_v2_projection_(?:runs|context_transfers)\b/i.test(
                query,
              )
            ) {
              historyReads.push(query);
            }
          };
          return span;
        },
      });
      const running = yield* a
        .call("task_status", { taskId: delegated.taskId })
        .pipe(Effect.withTracer(historyTracer));
      expect(running.structuredContent).toMatchObject({
        taskId: delegated.taskId,
        childThreadId: null,
        remoteChild: delegated.remoteChild,
        status: "running",
        workState: "working",
        summary: null,
        hasPendingQuestion: false,
        pendingApproval: null,
      });
      // A running task there needs its local row, not the parent's run or transfer history.
      expect(historyReads).toEqual([]);

      yield* Ref.set(thread.reply, "All 412 tests pass on the box.");
      yield* Ref.set(thread.status, "completed");
      yield* Deferred.succeed(thread.finished, undefined);
      const task = yield* taskResult(a, delegated.taskId);
      expect(task).toMatchObject({ status: "completed", result: "All 412 tests pass on the box." });
      // The parent's live run claims the result, as for a child here.
      const parentRun = (yield* a.orchestrator.getThreadProjection(parentThreadId)).runs.find(
        (run) => run.id === parentRunId,
      );
      expect(parentRun?.delegatedCompletion?.delivery?.taskIds).toEqual([delegated.taskId]);
      // The wake is offered after the result commits, so the result can be seen first.
      const offered = yield* SubscriptionRef.changes(offers).pipe(
        Stream.filter((seen) => seen.some((offer) => offer.threadId === parentThreadId)),
        Stream.runHead,
      );
      expect(Option.isSome(offered)).toBe(true);

      const messageReads: Array<string> = [];
      const tracer = Tracer.make({
        span(options) {
          const span = new Tracer.NativeSpan(options);
          const end = span.end.bind(span);
          span.end = (endTime, exit) => {
            end(endTime, exit);
            const query = span.attributes.get("db.query.text");
            if (
              typeof query === "string" &&
              /SELECT[\s\S]*FROM orchestration_v2_projection_messages/i.test(query)
            ) {
              messageReads.push(query);
            }
          };
          return span;
        },
      });
      const status = yield* a
        .call("task_status", { taskId: delegated.taskId })
        .pipe(Effect.withTracer(tracer));
      expect(status.structuredContent).toMatchObject({
        status: "completed",
        summary: "All 412 tests pass on the box.",
      });
      // Delivery validation still reads messages; choosing the observer does not need another read.
      expect(messageReads).toHaveLength(2);
      expect(messageReads.filter((query) => !/\bmessage_id\s+IN\b/i.test(query))).toHaveLength(1);
      const acknowledged = yield* a.projections.getThreadRecords(parentThreadId, ["subagents"], {
        subagentIds: [delegated.taskId],
      });
      expect(acknowledged.subagents[0]?.completionDelivery).toEqual({
        state: "acknowledged",
        observedByRunId: parentRunId,
      });
    }),
  ).pipe(Effect.provide(NodeHttpServer.layerTest)),
);

it.effect.each(["no active parent run", "a newer run owned by another provider"] as const)(
  "preserves remote observation guards with %s",
  (observer) =>
    Effect.scoped(
      Effect.gen(function* () {
        const thread = yield* makeBoxThread;
        const b = yield* serveBox(thread);
        const offers = yield* SubscriptionRef.make<
          ReadonlyArray<ProviderContinuationRequests.ProviderContinuationRequest>
        >([]);
        const database = yield* SqlitePersistence.layerMemory.pipe(Layer.build);
        const a = yield* makeLaptop(database, offers);
        yield* linkTo(a.links, b, "full-access");
        yield* seedParent(a);
        const delegated = yield* delegateToBox(a);

        yield* Ref.set(thread.reply, "Remote result remains available.");
        yield* Ref.set(thread.status, "completed");
        yield* Deferred.succeed(thread.finished, undefined);
        yield* taskResult(a, delegated.taskId);
        yield* SubscriptionRef.changes(offers).pipe(
          Stream.filter((seen) => seen.some((offer) => offer.threadId === parentThreadId)),
          Stream.runHead,
        );

        const parent = yield* a.projections.getThreadRecords(
          parentThreadId,
          ["runs", "subagents"],
          {
            subagentIds: [delegated.taskId],
          },
        );
        expect(parent.subagents[0]?.completionDelivery?.state).not.toBe("acknowledged");
        const parentRun = parent.runs.find((run) => run.id === parentRunId);
        if (parentRun === undefined) return yield* Effect.die("The parent run was not seeded.");
        const now = yield* DateTime.now;
        const otherInstanceId = ProviderInstanceId.make("codex-other");
        const observingRun: OrchestrationV2Run =
          observer === "no active parent run"
            ? { ...parentRun, status: "completed", completedAt: now }
            : {
                id: RunId.make("run:laptop-other-provider"),
                threadId: parentThreadId,
                ordinal: parentRun.ordinal + 1,
                providerInstanceId: otherInstanceId,
                modelSelection: { instanceId: otherInstanceId, model: "gpt-5.4" },
                providerThreadId: null,
                userMessageId: MessageId.make("message:laptop-other-provider"),
                rootNodeId: null,
                activeAttemptId: null,
                status: "preparing",
                requestedAt: now,
                startedAt: null,
                completedAt: null,
                checkpointId: null,
                contextHandoffId: null,
              };
        yield* a.sink.write({
          commandId: CommandId.make("command:change-remote-result-observer"),
          events: [
            {
              id: EventId.make("event:change-remote-result-observer"),
              type: "run.updated",
              threadId: parentThreadId,
              runId: observingRun.id,
              providerInstanceId: observingRun.providerInstanceId,
              occurredAt: now,
              payload: observingRun,
            },
          ],
        });

        const status = yield* a.call("task_status", { taskId: delegated.taskId });
        if (observer === "no active parent run") {
          expect(status.isError).toBe(true);
          expect(status.content).toEqual([
            {
              type: "text",
              text: JSON.stringify({
                _tag: "OrchestratorMcpFailure",
                code: "parent_not_active",
                message: "The calling provider no longer owns an active thread run.",
              }),
            },
          ]);
          const unacknowledged = yield* a.projections.getThreadRecords(
            parentThreadId,
            ["subagents"],
            { subagentIds: [delegated.taskId] },
          );
          expect(unacknowledged.subagents[0]?.result).toBe("Remote result remains available.");
          expect(unacknowledged.subagents[0]?.completionDelivery?.state).not.toBe("acknowledged");
          return;
        }
        expect(status.isError, JSON.stringify(status.content)).not.toBe(true);
        expect(status.structuredContent).toMatchObject({
          status: "completed",
          summary: "Remote result remains available.",
        });
        const acknowledged = yield* a.projections.getThreadRecords(parentThreadId, ["subagents"], {
          subagentIds: [delegated.taskId],
        });
        expect(acknowledged.subagents[0]?.completionDelivery).toEqual({
          state: "acknowledged",
          observedByRunId: parentRunId,
        });
      }),
    ).pipe(Effect.provide(NodeHttpServer.layerTest)),
);

it.effect(
  "with the beta off here, a task already running there still ends, and no new one starts",
  () =>
    Effect.scoped(
      Effect.gen(function* () {
        const thread = yield* makeBoxThread;
        const b = yield* serveBox(thread);
        const offers = yield* SubscriptionRef.make<
          ReadonlyArray<ProviderContinuationRequests.ProviderContinuationRequest>
        >([]);
        const database = yield* SqlitePersistence.layerMemory.pipe(Layer.build);
        const a = yield* makeLaptop(database, offers);
        yield* linkTo(a.links, b, "full-access");
        yield* seedParent(a);
        const delegated = yield* delegateToBox(a);

        yield* a.settings.updateSettings({ linkedEnvironmentsEnabled: false });
        const refused = yield* a.call("delegate_task", {
          task: "Run the linter on the box.",
          target: {
            environmentId: box.environmentId,
            providerInstanceId: instanceId,
            model: "gpt-5.4",
          },
          mode: "async",
          clientRequestId: "lint-on-box",
        });
        expect(refused.isError).toBe(true);
        expect(JSON.stringify(refused.content)).toContain(
          PeerForwarding.linkedEnvironmentsOff.message,
        );
        expect((yield* a.orchestrator.getThreadProjection(parentThreadId)).subagents).toHaveLength(
          1,
        );

        yield* Ref.set(thread.reply, "All 412 tests pass on the box.");
        yield* Ref.set(thread.status, "completed");
        yield* Deferred.succeed(thread.finished, undefined);
        expect(yield* taskResult(a, delegated.taskId)).toMatchObject({
          status: "completed",
          result: "All 412 tests pass on the box.",
        });
      }),
    ).pipe(Effect.provide(NodeHttpServer.layerTest)),
);

it.effect("a task named only by environment inherits the parent's model, within the link", () =>
  Effect.scoped(
    Effect.gen(function* () {
      const thread = yield* makeBoxThread;
      const b = yield* serveBox(thread);
      const offers = yield* SubscriptionRef.make<
        ReadonlyArray<ProviderContinuationRequests.ProviderContinuationRequest>
      >([]);
      const database = yield* SqlitePersistence.layerMemory.pipe(Layer.build);
      const a = yield* makeLaptop(database, offers);
      // The parent runs with full access; the link allows less.
      yield* linkTo(a.links, b, "auto-accept-edits");
      // An explicit Standard must survive, or a Daybreak default there would replace it.
      const parentModelSelection = {
        ...modelSelection,
        options: [
          { id: "reasoningEffort", value: "high" },
          { id: "cyberAccessProgram", value: "standard" },
        ],
      };
      yield* seedParent(a, parentModelSelection);

      const result = yield* a.call("delegate_task", {
        task: "Run the suite on the box.",
        target: { environmentId: box.environmentId },
      });
      expect(result.isError, JSON.stringify(result.content)).toBe(false);
      // The parent's model and options, and the link's modes rather than the parent's.
      expect(yield* Ref.get(thread.launchedWith)).toEqual({
        modelSelection: parentModelSelection,
        runtimeMode: "auto-accept-edits",
        interactionMode: "default",
      });

      // Asking for more than the link allows is still refused there.
      const broader = yield* a.call("delegate_task", {
        task: "Run the suite on the box.",
        target: { environmentId: box.environmentId },
        runtimeMode: "full-access",
        clientRequestId: "broader",
      });
      expect(broader.isError).toBe(true);
    }),
  ).pipe(Effect.provide(NodeHttpServer.layerTest)),
);

it.effect.each([
  { access: "auto-accept-edits", keepsMode: false },
  { access: "full-access", keepsMode: true },
] as const)(
  "a task inheriting over a $access link carries the parent's agent mode: $keepsMode",
  ({ access, keepsMode }) =>
    Effect.scoped(
      Effect.gen(function* () {
        const thread = yield* makeBoxThread;
        const b = yield* serveBox(thread);
        const offers = yield* SubscriptionRef.make<
          ReadonlyArray<ProviderContinuationRequests.ProviderContinuationRequest>
        >([]);
        const database = yield* SqlitePersistence.layerMemory.pipe(Layer.build);
        const a = yield* makeLaptop(database, offers);
        yield* linkTo(a.links, b, access);
        const effort = { id: "reasoningEffort", value: "high" };
        const mode = { id: "_t3/session-mode", value: "yolo" };
        yield* seedParent(a, { ...modelSelection, options: [effort, mode] });

        const result = yield* a.call("delegate_task", {
          task: "Run the suite on the box.",
          target: { environmentId: box.environmentId },
        });
        expect(result.isError, JSON.stringify(result.content)).toBe(false);
        expect((yield* Ref.get(thread.launchedWith))?.modelSelection.options).toEqual(
          keepsMode ? [effort, mode] : [effort],
        );
      }),
    ).pipe(Effect.provide(NodeHttpServer.layerTest)),
);

it.effect("a task naming another driver there never runs its model on the parent's instance", () =>
  Effect.scoped(
    Effect.gen(function* () {
      const thread = yield* makeBoxThread;
      const b = yield* serveBox(thread);
      const offers = yield* SubscriptionRef.make<
        ReadonlyArray<ProviderContinuationRequests.ProviderContinuationRequest>
      >([]);
      const database = yield* SqlitePersistence.layerMemory.pipe(Layer.build);
      const a = yield* makeLaptop(database, offers);
      yield* linkTo(a.links, b, "full-access");
      yield* seedParent(a);

      const result = yield* a.call("delegate_task", {
        task: "Run the suite on the box.",
        target: {
          environmentId: box.environmentId,
          driverKind: "claudeAgent",
          model: "claude-sonnet-4-6",
        },
      });
      expect(result.isError).toBe(false);
      expect((yield* Ref.get(thread.launchedWith))?.modelSelection.instanceId).toBe(
        boxClaude.instanceId,
      );
    }),
  ).pipe(Effect.provide(NodeHttpServer.layerTest)),
);

it.effect("refuses worktree isolation for a task there before launching anything", () =>
  Effect.scoped(
    Effect.gen(function* () {
      const thread = yield* makeBoxThread;
      const b = yield* serveBox(thread);
      const offers = yield* SubscriptionRef.make<
        ReadonlyArray<ProviderContinuationRequests.ProviderContinuationRequest>
      >([]);
      const database = yield* SqlitePersistence.layerMemory.pipe(Layer.build);
      const a = yield* makeLaptop(database, offers);
      yield* linkTo(a.links, b, "auto");
      yield* seedParent(a);

      const result = yield* a.call("delegate_task", {
        task: "Run the suite on the box.",
        target: { environmentId: box.environmentId },
        isolation: "worktree",
      });
      expect(result.isError).toBe(true);
      expect(JSON.stringify(result.content)).toContain("isolation");
      expect(yield* Ref.get(thread.launched)).toBeNull();
    }),
  ).pipe(Effect.provide(NodeHttpServer.layerTest)),
);

it.effect("follows an open task again after the laptop restarts", () =>
  Effect.scoped(
    Effect.gen(function* () {
      const thread = yield* makeBoxThread;
      const b = yield* serveBox(thread);
      const offers = yield* SubscriptionRef.make<
        ReadonlyArray<ProviderContinuationRequests.ProviderContinuationRequest>
      >([]);
      const database = yield* SqlitePersistence.layerMemory.pipe(Layer.build);
      // The laptop before the restart delegates, then goes away.
      const delegated = yield* Effect.scoped(
        Effect.gen(function* () {
          const before = yield* makeLaptop(database, offers);
          yield* linkTo(before.links, b, "full-access");
          yield* seedParent(before);
          return yield* delegateToBox(before);
        }),
      );
      // The task finishes on the box while the laptop is down.
      yield* Ref.set(thread.reply, "Finished while you were away.");
      yield* Ref.set(thread.status, "completed");
      yield* Deferred.succeed(thread.finished, undefined);

      const after = yield* makeLaptop(database, offers);
      // The link lives in the laptop's own store, so it needs linking again here.
      yield* linkTo(after.links, b, "full-access");
      yield* after.remote.start();
      const task = yield* taskResult(after, delegated.taskId);
      expect(task).toMatchObject({ status: "completed", result: "Finished while you were away." });
    }),
  ).pipe(Effect.provide(NodeHttpServer.layerTest)),
);

it.effect("fails the task when the box revokes the link, and cancel interrupts it there", () =>
  Effect.scoped(
    Effect.gen(function* () {
      const thread = yield* makeBoxThread;
      const b = yield* serveBox(thread);
      const offers = yield* SubscriptionRef.make<
        ReadonlyArray<ProviderContinuationRequests.ProviderContinuationRequest>
      >([]);
      const database = yield* SqlitePersistence.layerMemory.pipe(Layer.build);
      const a = yield* makeLaptop(database, offers);
      yield* linkTo(a.links, b, "full-access");
      yield* seedParent(a);

      const cancelled = yield* delegateToBox(a);
      const cancel = yield* a.call("task_cancel", {
        taskId: cancelled.taskId,
        reason: "Not needed",
      });
      expect(cancel.structuredContent).toEqual({
        taskId: cancelled.taskId,
        status: "cancel_requested",
      });
      // Cancelling stops the thread there as Stop does: its queue and its own tasks too.
      expect(yield* Ref.get(thread.stops)).toEqual(["thread.stop", "delegated-tasks"]);
      expect(yield* taskResult(a, cancelled.taskId)).toMatchObject({ status: "cancelled" });

      // Cancelling again, once the result is in, still stops what came after it there.
      const again = yield* a.call("task_cancel", {
        taskId: cancelled.taskId,
        clientRequestId: "cancel-again",
      });
      expect(again.structuredContent).toEqual({ taskId: cancelled.taskId, status: "cancelled" });
      expect(yield* Ref.get(thread.interrupted)).toBe(2);
      // ...and a retry of that cancel stops nothing new.
      yield* a.call("task_cancel", { taskId: cancelled.taskId, clientRequestId: "cancel-again" });
      expect(yield* Ref.get(thread.interrupted)).toBe(2);

      // A second task, then the box revokes the link before it ends.
      const revoked = yield* a
        .call("delegate_task", {
          task: "Another one.",
          target: {
            environmentId: box.environmentId,
            providerInstanceId: instanceId,
            model: "gpt-5.4",
          },
          clientRequestId: "second",
        })
        .pipe(Effect.map((result) => result.structuredContent as { taskId: NodeId }));
      const [session] = yield* b.linkedSessions;
      yield* b.auth.revokeSession(session!.sessionId);
      yield* Deferred.succeed(thread.finished, undefined);
      const failed = yield* taskResult(a, revoked.taskId);
      expect(failed?.status).toBe("failed");
      expect(failed?.result).toBe(
        "The linked environment no longer accepts this link. It may have been revoked there; link it again.",
      );
    }),
  ).pipe(Effect.provide(NodeHttpServer.layerTest)),
);

it.effect("a task's result is its own run's whole last reply, not a later run's", () =>
  Effect.scoped(
    Effect.gen(function* () {
      const thread = yield* makeBoxThread;
      const b = yield* serveBox(thread);
      const offers = yield* SubscriptionRef.make<
        ReadonlyArray<ProviderContinuationRequests.ProviderContinuationRequest>
      >([]);
      const database = yield* SqlitePersistence.layerMemory.pipe(Layer.build);
      const a = yield* makeLaptop(database, offers);
      yield* linkTo(a.links, b, "full-access");
      yield* seedParent(a);

      const result = yield* a.call("delegate_task", {
        task: "Review the diff.",
        role: "review",
        target: { environmentId: box.environmentId },
        clientRequestId: "review-on-box",
      });
      expect(result.isError, JSON.stringify(result.content)).toBe(false);
      const { taskId } = result.structuredContent as { taskId: NodeId };
      // The role reaches the thread there, as it does a child here.
      expect(yield* Ref.get(thread.message)).toBe(
        "Act as the review sub-agent for this task.\n\nReview the diff.",
      );

      // A reply longer than one read, then a later run's reply on the same thread.
      const long = "x".repeat(45_000);
      yield* Ref.set(thread.reply, long);
      yield* Ref.set(thread.laterReply, "Someone else asked a follow-up.");
      yield* Ref.set(thread.executedModel, "gpt-5.4-mini");
      yield* Ref.set(thread.status, "completed");
      yield* Deferred.succeed(thread.finished, undefined);
      const task = yield* taskResult(a, taskId);
      expect(task?.status).toBe("completed");
      expect(task?.result).toBe(
        `Requested model gpt-5.4; the provider reported running gpt-5.4-mini.\n\n${long}`,
      );
      const status = yield* a.call("task_status", { taskId });
      expect(status.structuredContent).toMatchObject({
        status: "completed",
        executedModel: "gpt-5.4-mini",
      });
      // Every wait was for the run the launch started.
      const waits = yield* Ref.get(thread.waitedFor);
      expect(waits.length).toBeGreaterThan(0);
      expect(waits.every((runId) => runId === boxRunId)).toBe(true);
    }),
  ).pipe(Effect.provide(NodeHttpServer.layerTest)),
);

it.effect("a task whose thread there waits on its own task ends with the answer after it", () =>
  Effect.scoped(
    Effect.gen(function* () {
      const thread = yield* makeBoxThread;
      const b = yield* serveBox(thread);
      const offers = yield* SubscriptionRef.make<
        ReadonlyArray<ProviderContinuationRequests.ProviderContinuationRequest>
      >([]);
      const database = yield* SqlitePersistence.layerMemory.pipe(Layer.build);
      const a = yield* makeLaptop(database, offers);
      yield* linkTo(a.links, b, "full-access");
      yield* seedParent(a);
      const delegated = yield* delegateToBox(a);

      // The task's run there ends after delegating a review of its own.
      yield* Ref.set(thread.executedModel, "gpt-5.4-mini");
      yield* Ref.set(thread.nested, true);
      yield* Ref.set(thread.reply, "Started a review; I will answer when it reports.");
      yield* Ref.set(thread.status, "completed");
      yield* Deferred.succeed(thread.finished, undefined);
      const first = yield* Effect.raceFirst(
        Deferred.await(thread.nestedWaiting).pipe(Effect.as("waiting there" as const)),
        taskResult(a, delegated.taskId).pipe(Effect.as("completed here" as const)),
      );
      expect(first).toBe("waiting there");

      // The review reports and wakes the thread there, whose next run answers.
      yield* Ref.set(thread.laterReply, "The review found two issues; both are fixed.");
      yield* Deferred.succeed(thread.nestedSettled, undefined);
      expect(yield* taskResult(a, delegated.taskId)).toMatchObject({
        status: "completed",
        result: "The review found two issues; both are fixed.",
      });
      const status = yield* a.call("task_status", { taskId: delegated.taskId });
      expect(status.structuredContent).toMatchObject({
        status: "completed",
        executedModel: null,
      });
    }),
  ).pipe(Effect.provide(NodeHttpServer.layerTest)),
);

it.effect("the same key from another provider session is another task", () =>
  Effect.scoped(
    Effect.gen(function* () {
      const thread = yield* makeBoxThread;
      const b = yield* serveBox(thread);
      const offers = yield* SubscriptionRef.make<
        ReadonlyArray<ProviderContinuationRequests.ProviderContinuationRequest>
      >([]);
      const database = yield* SqlitePersistence.layerMemory.pipe(Layer.build);
      const a = yield* makeLaptop(database, offers);
      yield* linkTo(a.links, b, "full-access");
      yield* seedParent(a);

      const first = yield* delegateToBox(a);
      const later = yield* a.call(
        "delegate_task",
        {
          task: "Run the full suite on the box.",
          target: { environmentId: box.environmentId },
          clientRequestId: "suite-on-box",
        },
        { ...parentScope, requestNamespace: "provider-session:laptop-parent-2" },
      );
      expect(later.isError, JSON.stringify(later.content)).toBe(false);
      const second = later.structuredContent as {
        taskId: NodeId;
        remoteChild: { threadId: ThreadId };
      };
      expect(second.taskId).not.toBe(first.taskId);
      expect(second.remoteChild.threadId).not.toBe(first.remoteChild.threadId);
      expect((yield* a.orchestrator.getThreadProjection(parentThreadId)).subagents).toHaveLength(2);
    }),
  ).pipe(Effect.provide(NodeHttpServer.layerTest)),
);

it.effect.each([null, "Working before the provider failed."])(
  "reports the failed remote run's error instead of its earlier reply (%s)",
  (reply) =>
    Effect.scoped(
      Effect.gen(function* () {
        const thread = yield* makeBoxThread;
        const b = yield* serveBox(thread);
        const offers = yield* SubscriptionRef.make<
          ReadonlyArray<ProviderContinuationRequests.ProviderContinuationRequest>
        >([]);
        const database = yield* SqlitePersistence.layerMemory.pipe(Layer.build);
        const a = yield* makeLaptop(database, offers);
        yield* linkTo(a.links, b, "full-access");
        yield* seedParent(a);
        const delegated = yield* delegateToBox(a);
        yield* Ref.set(thread.reply, reply);
        const error = "Provider failed: authentication expired on the destination.";
        yield* Ref.set(thread.error, error);
        yield* Ref.set(thread.status, "failed");
        yield* Deferred.succeed(thread.finished, undefined);
        expect(yield* taskResult(a, delegated.taskId)).toMatchObject({
          status: "failed",
          result: error,
        });
        const status = yield* a.call("task_status", { taskId: delegated.taskId });
        expect(status.structuredContent).toMatchObject({
          status: "failed",
          summary: error,
          latestTerminalSummary: error,
        });
        const offered = yield* SubscriptionRef.changes(offers).pipe(
          Stream.filter((seen) => seen.some((offer) => offer.threadId === parentThreadId)),
          Stream.runHead,
        );
        expect(Option.isSome(offered)).toBe(true);
      }),
    ).pipe(Effect.provide(NodeHttpServer.layerTest)),
);

it.effect.each([false, true])(
  "ignores later-run errors and reads the failed run's full error (ownError=%s)",
  (ownError) =>
    Effect.scoped(
      Effect.gen(function* () {
        const thread = yield* makeBoxThread;
        const b = yield* serveBox(thread);
        const offers = yield* SubscriptionRef.make<
          ReadonlyArray<ProviderContinuationRequests.ProviderContinuationRequest>
        >([]);
        const database = yield* SqlitePersistence.layerMemory.pipe(Layer.build);
        const a = yield* makeLaptop(database, offers);
        yield* linkTo(a.links, b, "full-access");
        yield* seedParent(a);
        const delegated = yield* delegateToBox(a);
        yield* Ref.set(thread.reply, null);
        const error = `Provider failed: ${"detail ".repeat(10_000)}end of error.`;
        if (ownError) yield* Ref.set(thread.error, error);
        yield* Ref.set(thread.laterReply, "A later user run answered.");
        yield* Ref.set(thread.laterError, "Another run's provider error.");
        yield* Ref.set(thread.status, "failed");
        yield* Deferred.succeed(thread.finished, undefined);
        expect(yield* taskResult(a, delegated.taskId)).toMatchObject({
          status: "failed",
          result: ownError
            ? error
            : "(The thread in the linked environment ended without a reply.)",
        });
        expect(yield* Ref.get(thread.waitedFor)).toEqual([boxRunId]);
      }),
    ).pipe(Effect.provide(NodeHttpServer.layerTest)),
);

it.effect.each(["tail-error", "middle-error", "reply-fallback", "cancel-refill"] as const)(
  "reads a failed task through full activity pages (%s)",
  (scenario) =>
    Effect.gen(function* () {
      const { reads, fetch } = captureThreadReads(yield* FetchHttpClient.Fetch);
      return yield* Effect.scoped(
        Effect.gen(function* () {
          const thread = yield* makeBoxThread;
          const b = yield* serveBox(thread);
          const offers = yield* SubscriptionRef.make<
            ReadonlyArray<ProviderContinuationRequests.ProviderContinuationRequest>
          >([]);
          const database = yield* SqlitePersistence.layerMemory.pipe(Layer.build);
          const a = yield* makeLaptop(database, offers);
          yield* linkTo(a.links, b, "full-access");
          yield* seedParent(a);
          const delegated = yield* delegateToBox(a);
          const result = `Provider details: ${"detail ".repeat(8_000)}end.`;
          const middle = scenario !== "tail-error";
          const ownType = scenario === "reply-fallback" ? "assistant_message" : "error";
          const history = (count: number, runId: RunId, prefix: string): Array<TimelineEntry> =>
            Array.from({ length: count }, (_, index) => ({
              id: TurnItemId.make(`${prefix}:${index}`),
              runId,
              text: "discarded history ".repeat(120),
              type: "assistant_message",
            }));
          const timeline: Array<TimelineEntry> = [
            ...history(middle ? 150 : 300, boxRunId, "before"),
            { id: TurnItemId.make("selected"), runId: boxRunId, text: result, type: ownType },
            ...(middle ? history(200, boxLaterRunId, "later") : []),
            {
              id: TurnItemId.make("other-error"),
              runId: boxLaterRunId,
              text: "Wrong run",
              type: "error",
            },
          ];
          yield* Ref.set(thread.timeline, timeline);
          yield* Ref.set(thread.pageSize, 100);
          yield* Ref.set(thread.status, "failed");
          if (scenario === "cancel-refill") yield* Ref.set(thread.holdRefill, true);
          yield* Deferred.succeed(thread.finished, undefined);
          if (scenario === "cancel-refill") {
            yield* Deferred.await(thread.readStarted);
            yield* a.threads.stopDelegatedTasks({
              threadId: parentThreadId,
              commandId: CommandId.make("command:stop:mid-refill"),
            });
            yield* Deferred.succeed(thread.releaseRead, undefined);
            expect(yield* taskResult(a, delegated.taskId)).toMatchObject({ status: "interrupted" });
            yield* Deferred.await(thread.interruptedOnce);
            expect(yield* Ref.get(thread.stops)).toContain("thread.stop");
          } else {
            expect(yield* taskResult(a, delegated.taskId)).toMatchObject({
              status: "failed",
              result,
            });
          }
          const pages = reads.filter((read) => read.itemId === undefined && read.limit === 100);
          // A page moves on by however many items the response budget left it.
          const remaining = (read: OrchestratorMcpThreadReadInput) =>
            timeline.length - (read.afterPosition ?? 0);
          expect(pages[0]).toMatchObject({
            view: "activity",
            limit: 100,
            maxCharsPerItem: 20_000,
          });
          expect(pages.slice(1).some((read) => remaining(read) > 100)).toBe(true);
          for (const read of pages.slice(1))
            expect(read.maxCharsPerItem).toBe(remaining(read) > 100 ? 1 : 20_000);
          const forwards = pages.slice(1).map((read) => read.afterPosition ?? -1);
          expect(forwards).toEqual([...forwards].sort((left, right) => left - right));
          expect(new Set(forwards).size).toBe(forwards.length);
          const refills = reads.filter((read) => read.itemId !== undefined);
          expect(refills[0]).toMatchObject({ itemId: "selected", textOffset: middle ? 1 : 20_000 });
          if (scenario !== "cancel-refill") expect(refills).toHaveLength(middle ? 3 : 2);
        }),
      ).pipe(
        Effect.provide(NodeHttpServer.layerTest),
        Effect.provideService(FetchHttpClient.Fetch, fetch),
      );
    }),
);

it.effect.each([
  "terminal",
  "long",
  "later-run",
  "sparse",
  "growing",
  "shrinking",
  "cancel",
  "no-run",
  "cancelled",
  "interrupted",
] as const)("reads a successful task with an aligned tail probe (%s)", (scenario) =>
  Effect.gen(function* () {
    const { reads, fetch } = captureThreadReads(yield* FetchHttpClient.Fetch);
    return yield* Effect.scoped(
      Effect.gen(function* () {
        const thread = yield* makeBoxThread;
        const b = yield* serveBox(thread);
        const offers = yield* SubscriptionRef.make<
          ReadonlyArray<ProviderContinuationRequests.ProviderContinuationRequest>
        >([]);
        const database = yield* SqlitePersistence.layerMemory.pipe(Layer.build);
        const a = yield* makeLaptop(database, offers);
        yield* linkTo(a.links, b, "full-access");
        yield* seedParent(a);
        const result =
          scenario === "long"
            ? `Complete ${"detail ".repeat(12_000)}end.`
            : "Authoritative result.";
        const middle = scenario === "later-run" || scenario === "shrinking";
        const history = (count: number, runId: RunId, prefix: string): Array<TimelineEntry> =>
          Array.from({ length: count }, (_, index) => ({
            id: TurnItemId.make(`${prefix}:${index}`),
            runId,
            text: "History",
            type: scenario === "sparse" && index % 2 === 0 ? "error" : "assistant_message",
          }));
        const timeline: Array<TimelineEntry> = [
          ...history(middle ? 150 : 300, boxRunId, "before"),
          {
            id: TurnItemId.make("selected"),
            runId: scenario === "no-run" ? boxLaterRunId : boxRunId,
            text: result,
            type: "assistant_message",
          },
          ...(middle ? history(200, boxLaterRunId, "later") : []),
        ];
        yield* Ref.set(thread.timeline, timeline);
        yield* Ref.set(thread.pageSize, 100);
        if (scenario === "growing") {
          yield* Ref.set(
            thread.beforeTail,
            Ref.set(thread.timeline, [...timeline, ...history(101, boxLaterRunId, "growth")]),
          );
        }
        if (scenario === "shrinking") {
          yield* Ref.set(thread.beforeTail, Ref.set(thread.timeline, timeline.slice(0, 151)));
        }
        if (scenario === "cancel") {
          yield* Ref.set(
            thread.beforeTail,
            Effect.gen(function* () {
              yield* Deferred.succeed(thread.readStarted, undefined);
              yield* Deferred.await(thread.releaseRead);
            }),
          );
        }
        if (scenario === "no-run") yield* Ref.set(thread.runless, true);
        const delegated = yield* delegateToBox(a);
        const status =
          scenario === "cancelled" || scenario === "interrupted" ? scenario : "completed";
        const modelNote = scenario === "terminal" || scenario === "long";
        if (modelNote) yield* Ref.set(thread.executedModel, "gpt-5.4-mini");
        yield* Ref.set(thread.status, status);
        yield* Deferred.succeed(thread.finished, undefined);
        if (scenario === "cancel") {
          yield* Deferred.await(thread.readStarted);
          yield* a.threads.stopDelegatedTasks({
            threadId: parentThreadId,
            commandId: CommandId.make("command:stop:tail-probe"),
          });
          yield* Deferred.succeed(thread.releaseRead, undefined);
          expect(yield* taskResult(a, delegated.taskId)).toMatchObject({ status: "interrupted" });
          yield* Deferred.await(thread.interruptedOnce);
          expect(yield* Ref.get(thread.stops)).toContain("thread.stop");
        } else {
          expect(yield* taskResult(a, delegated.taskId)).toMatchObject({
            status,
            result: modelNote
              ? `Requested model gpt-5.4; the provider reported running gpt-5.4-mini.\n\n${result}`
              : result,
          });
        }
        const pages = reads.filter((read) => read.itemId === undefined && read.limit === 100);
        // The thread's final page starts at its canonical 100-item boundary.
        const tailPosition = Math.floor(timeline.length / 100) * 100 - 1;
        // Starts after the prompt, a cursor every peer accepts.
        expect(pages.at(0)?.afterPosition).toBe(0);
        expect(
          pages.every(
            (read) =>
              read.view === "messages" && read.limit === 100 && read.maxCharsPerItem === 20_000,
          ),
        ).toBe(true);
        if (scenario === "cancelled" || scenario === "interrupted") {
          // A run that did not complete keeps the established scan, without the probe.
          expect(pages.map((read) => read.afterPosition)).not.toContain(tailPosition);
          const forwards = pages.slice(1).map((read) => read.afterPosition ?? -1);
          expect(forwards.length).toBeGreaterThan(0);
          expect(forwards).toEqual([...forwards].sort((left, right) => left - right));
        } else {
          expect(pages.at(1)?.afterPosition).toBe(tailPosition);
          const rest = pages.slice(2);
          if (scenario === "later-run" || scenario === "shrinking" || scenario === "growing") {
            // An inconclusive tail falls back to scanning from where the first page ended.
            expect(rest.length).toBeGreaterThan(0);
            const resumed = rest.map((read) => read.afterPosition ?? -1);
            expect(resumed[0]).toBeLessThan(tailPosition);
            expect(resumed).toEqual([...resumed].sort((left, right) => left - right));
          } else {
            // A terminal page holding the run's last reply ends the read there.
            expect(rest).toHaveLength(0);
          }
        }
        const refills = reads.filter((read) => read.itemId !== undefined);
        expect(refills).toHaveLength(scenario === "long" ? 4 : 0);
        if (scenario === "long")
          expect(refills.map((read) => read.textOffset)).toEqual([20_000, 40_000, 60_000, 80_000]);
      }),
    ).pipe(
      Effect.provide(NodeHttpServer.layerTest),
      Effect.provideService(FetchHttpClient.Fetch, fetch),
    );
  }),
);

it.effect("keeps a successful remote reply despite an error item in the run's activity", () =>
  Effect.scoped(
    Effect.gen(function* () {
      const thread = yield* makeBoxThread;
      const b = yield* serveBox(thread);
      const offers = yield* SubscriptionRef.make<
        ReadonlyArray<ProviderContinuationRequests.ProviderContinuationRequest>
      >([]);
      const database = yield* SqlitePersistence.layerMemory.pipe(Layer.build);
      const a = yield* makeLaptop(database, offers);
      yield* linkTo(a.links, b, "full-access");
      yield* seedParent(a);
      const delegated = yield* delegateToBox(a);
      yield* Ref.set(thread.reply, "Recovered and completed the task.");
      yield* Ref.set(thread.error, "A recoverable tool error.");
      yield* Ref.set(thread.status, "completed");
      yield* Deferred.succeed(thread.finished, undefined);
      expect(yield* taskResult(a, delegated.taskId)).toMatchObject({
        status: "completed",
        result: "Recovered and completed the task.",
      });
    }),
  ).pipe(Effect.provide(NodeHttpServer.layerTest)),
);

it.effect("fails the task when its thread there is gone, or the link here is", () =>
  Effect.scoped(
    Effect.gen(function* () {
      const thread = yield* makeBoxThread;
      const b = yield* serveBox(thread);
      const offers = yield* SubscriptionRef.make<
        ReadonlyArray<ProviderContinuationRequests.ProviderContinuationRequest>
      >([]);
      const database = yield* SqlitePersistence.layerMemory.pipe(Layer.build);
      const a = yield* makeLaptop(database, offers);
      yield* linkTo(a.links, b, "full-access");
      yield* seedParent(a);

      yield* Ref.set(thread.gone, true);
      const gone = yield* delegateToBox(a);
      const failed = yield* taskResult(a, gone.taskId);
      expect(failed?.status).toBe("failed");
      expect(failed?.result).toContain("was not found");

      // The link is forgotten here while the task runs there.
      yield* Ref.set(thread.gone, false);
      const forgotten = yield* a
        .call("delegate_task", {
          task: "Another one.",
          target: { environmentId: box.environmentId },
          clientRequestId: "forgotten",
        })
        .pipe(Effect.map((result) => result.structuredContent as { taskId: NodeId }));
      yield* a.links.unlink(box.environmentId);
      yield* Ref.set(thread.status, "completed");
      yield* Deferred.succeed(thread.finished, undefined);
      const unlinked = yield* taskResult(a, forgotten.taskId);
      expect(unlinked?.status).toBe("failed");
      expect(unlinked?.result).toContain("not linked to");
    }),
  ).pipe(Effect.provide(NodeHttpServer.layerTest)),
);

it.effect("cancel ends the task here even when the link is gone", () =>
  Effect.scoped(
    Effect.gen(function* () {
      const thread = yield* makeBoxThread;
      const b = yield* serveBox(thread);
      const offers = yield* SubscriptionRef.make<
        ReadonlyArray<ProviderContinuationRequests.ProviderContinuationRequest>
      >([]);
      const database = yield* SqlitePersistence.layerMemory.pipe(Layer.build);
      const a = yield* makeLaptop(database, offers);
      yield* linkTo(a.links, b, "full-access");
      yield* seedParent(a);

      const delegated = yield* delegateToBox(a);
      yield* a.links.unlink(box.environmentId);
      const cancel = yield* a.call("task_cancel", { taskId: delegated.taskId });
      expect(cancel.structuredContent).toEqual({
        taskId: delegated.taskId,
        status: "cancel_requested",
      });
      const task = yield* taskResult(a, delegated.taskId);
      expect(task?.status).toBe("cancelled");
      expect(task?.result).toContain("could not be stopped in Box");
      expect(yield* Ref.get(thread.interrupted)).toBe(0);
    }),
  ).pipe(Effect.provide(NodeHttpServer.layerTest)),
);

it.effect("a parent stopped while the task's result is read still stops its thread there", () =>
  Effect.scoped(
    Effect.gen(function* () {
      const thread = yield* makeBoxThread;
      const b = yield* serveBox(thread);
      const offers = yield* SubscriptionRef.make<
        ReadonlyArray<ProviderContinuationRequests.ProviderContinuationRequest>
      >([]);
      const database = yield* SqlitePersistence.layerMemory.pipe(Layer.build);
      const a = yield* makeLaptop(database, offers);
      yield* linkTo(a.links, b, "full-access");
      yield* seedParent(a);
      const delegated = yield* delegateToBox(a);

      // The task's run ends there, and while the follower reads its reply,
      // the parent here is stopped: more work may follow that run there.
      yield* Ref.set(thread.holdRead, true);
      yield* Ref.set(thread.reply, "Done there.");
      yield* Ref.set(thread.status, "completed");
      yield* Deferred.succeed(thread.finished, undefined);
      yield* Deferred.await(thread.readStarted);
      yield* a.threads.stopDelegatedTasks({
        threadId: parentThreadId,
        commandId: CommandId.make("command:stop:laptop-parent-mid-read"),
      });
      yield* Deferred.succeed(thread.releaseRead, undefined);

      // The Stop's result stands, and the thread there is still stopped.
      expect(yield* taskResult(a, delegated.taskId)).toMatchObject({ status: "interrupted" });
      yield* Deferred.await(thread.interruptedOnce);
      expect(yield* Ref.get(thread.stops)).toContain("thread.stop");
    }),
  ).pipe(Effect.provide(NodeHttpServer.layerTest)),
);

it.effect("a stop the box refuses because the parent was lowered ends instead of retrying", () =>
  Effect.scoped(
    Effect.gen(function* () {
      const thread = yield* makeBoxThread;
      const b = yield* serveBox(thread);
      const offers = yield* SubscriptionRef.make<
        ReadonlyArray<ProviderContinuationRequests.ProviderContinuationRequest>
      >([]);
      const database = yield* SqlitePersistence.layerMemory.pipe(Layer.build);
      const a = yield* makeLaptop(database, offers);
      yield* linkTo(a.links, b, "full-access");
      yield* seedParent(a);
      const delegated = yield* delegateToBox(a);

      // The parent is lowered below the full-access thread there, then stopped.
      yield* a.orchestrator.dispatch({
        type: "thread.runtime-mode.set",
        commandId: CommandId.make("command:lower:laptop-parent"),
        threadId: parentThreadId,
        runtimeMode: "approval-required",
      });
      yield* a.threads.stopDelegatedTasks({
        threadId: parentThreadId,
        commandId: CommandId.make("command:stop:laptop-parent-lowered"),
      });

      // The box refuses that stop; the follower records it as settled and
      // stops, so nothing retries it, now or after a restart.
      const settled = yield* a.orchestrator
        .streamStoredEventsFrom({
          threadId: parentThreadId,
          afterSequence: 0,
          eventType: "subagent.updated",
        })
        .pipe(
          Stream.filter(
            (stored) =>
              stored.event.type === "subagent.updated" &&
              stored.event.payload.id === delegated.taskId &&
              stored.event.payload.remoteChild?.stoppedThere === true,
          ),
          Stream.runHead,
        );
      expect(Option.isSome(settled)).toBe(true);
      expect(yield* Ref.get(thread.stops)).toEqual([]);
      expect(yield* a.projections.getOpenRemoteDelegatedTasks).toEqual([]);
    }),
  ).pipe(Effect.provide(NodeHttpServer.layerTest)),
);

it.effect("stopping the parent stops its task there", () =>
  Effect.scoped(
    Effect.gen(function* () {
      const thread = yield* makeBoxThread;
      const b = yield* serveBox(thread);
      const offers = yield* SubscriptionRef.make<
        ReadonlyArray<ProviderContinuationRequests.ProviderContinuationRequest>
      >([]);
      const database = yield* SqlitePersistence.layerMemory.pipe(Layer.build);
      const a = yield* makeLaptop(database, offers);
      yield* linkTo(a.links, b, "full-access");
      yield* seedParent(a);

      const delegated = yield* delegateToBox(a);
      // What the delegated-tasks.stop effect runs once the parent's Stop commits.
      yield* a.threads.stopDelegatedTasks({
        threadId: parentThreadId,
        commandId: CommandId.make("command:stop:laptop-parent"),
        reason: "User stopped",
      });
      expect(yield* taskResult(a, delegated.taskId)).toMatchObject({
        status: "interrupted",
        result: "Stopped with its parent: User stopped",
      });
      // The follower sees it ended here and stops it there.
      yield* Deferred.await(thread.interruptedOnce);
      expect(yield* Ref.get(thread.interrupted)).toBe(1);
    }),
  ).pipe(Effect.provide(NodeHttpServer.layerTest)),
);

it.effect("the parent's Stop queues stopping a task that runs only there", () =>
  Effect.scoped(
    Effect.gen(function* () {
      const thread = yield* makeBoxThread;
      const b = yield* serveBox(thread);
      const offers = yield* SubscriptionRef.make<
        ReadonlyArray<ProviderContinuationRequests.ProviderContinuationRequest>
      >([]);
      const database = yield* SqlitePersistence.layerMemory.pipe(Layer.build);
      const a = yield* makeLaptop(database, offers);
      yield* linkTo(a.links, b, "full-access");
      yield* seedParent(a);

      yield* delegateToBox(a);
      yield* a.orchestrator.dispatch({
        type: "thread.stop",
        commandId: CommandId.make("command:thread-stop:remote-only"),
        threadId: parentThreadId,
        reason: "User stopped",
      });
      const sql = Context.get(database, SqlClient.SqlClient);
      const outbox = yield* sql<{ readonly effect_type: string }>`
        SELECT effect_type
        FROM orchestration_v2_effect_outbox
        WHERE thread_id = ${parentThreadId}
      `;
      expect(outbox.some((row) => row.effect_type === "delegated-tasks.stop")).toBe(true);
    }),
  ).pipe(Effect.provide(NodeHttpServer.layerTest)),
);

/** A follower retry schedule the test steps: each failed attempt is offered, then waits for `retry`. */
const steppedRetries = Effect.gen(function* () {
  const failed = yield* Queue.unbounded<void>();
  const retry = yield* Queue.unbounded<void>();
  const schedule = Schedule.forever.pipe(
    Schedule.tap(() => Queue.offer(failed, undefined).pipe(Effect.andThen(Queue.take(retry)))),
  );
  return { failed, retry, schedule };
});

it.effect("a follower that keeps hitting defects fails the task and wakes the parent", () =>
  Effect.scoped(
    Effect.gen(function* () {
      const thread = yield* makeBoxThread;
      const b = yield* serveBox(thread);
      const offers = yield* SubscriptionRef.make<
        ReadonlyArray<ProviderContinuationRequests.ProviderContinuationRequest>
      >([]);
      const database = yield* SqlitePersistence.layerMemory.pipe(Layer.build);
      const retries = yield* steppedRetries;
      const attempts = yield* Ref.make(0);
      // The defect carries internal detail that the task's result must not.
      const beforeFollow = Ref.update(attempts, (count) => count + 1).pipe(
        Effect.andThen(Effect.die(new Error("A follow attempt hit a bug: defect-detail-4f1c9e"))),
      );
      const a = yield* makeLaptop(database, offers, undefined, beforeFollow).pipe(
        Effect.provideService(RemoteDelegation.FollowRetrySchedule, retries.schedule),
      );
      yield* linkTo(a.links, b, "full-access");
      yield* seedParent(a);
      yield* Queue.take(retries.failed).pipe(
        Effect.andThen(Queue.offer(retries.retry, undefined)),
        Effect.forever,
        Effect.forkScoped,
      );

      const delegated = yield* delegateToBox(a);
      const task = yield* taskResult(a, delegated.taskId);
      expect(yield* Ref.get(attempts)).toBe(3);
      expect(task?.status).toBe("failed");
      expect(task?.result).toContain(delegated.remoteChild.threadId);
      expect(task?.result).not.toContain("defect-detail-4f1c9e");
      const offered = yield* SubscriptionRef.changes(offers).pipe(
        Stream.filter((seen) => seen.some((offer) => offer.threadId === parentThreadId)),
        Stream.runHead,
      );
      expect(Option.isSome(offered)).toBe(true);
    }),
  ).pipe(Effect.provide(NodeHttpServer.layerTest)),
);

it.effect.each(["a still-running wait", "a failed attempt"] as const)(
  "defects separated by %s do not add up to giving up",
  (between) =>
    Effect.scoped(
      Effect.gen(function* () {
        const thread = yield* makeBoxThread;
        const b = yield* serveBox(thread);
        const offers = yield* SubscriptionRef.make<
          ReadonlyArray<ProviderContinuationRequests.ProviderContinuationRequest>
        >([]);
        const database = yield* SqlitePersistence.layerMemory.pipe(Layer.build);
        const retries = yield* steppedRetries;
        const attempts = yield* Ref.make(0);
        const defect = Effect.die(new Error("A follow attempt hit a bug."));
        const script = [
          defect,
          between === "a still-running wait"
            ? Effect.void
            : Effect.fail(
                new Orchestrator.OrchestratorProjectionError({ threadId: parentThreadId }),
              ),
          defect,
          between === "a still-running wait"
            ? Effect.void
            : Effect.fail(
                new Orchestrator.OrchestratorProjectionError({ threadId: parentThreadId }),
              ),
          defect,
        ];
        // Past the script, the run there has ended, so the next attempt completes the task.
        const beforeFollow = Ref.getAndUpdate(attempts, (count) => count + 1).pipe(
          Effect.flatMap(
            (count) =>
              script[count] ??
              Ref.set(thread.reply, "All green.").pipe(
                Effect.andThen(Ref.set(thread.status, "completed")),
              ),
          ),
        );
        // Each wait there answers at once that its run is still running.
        yield* Deferred.succeed(thread.finished, undefined);
        const a = yield* makeLaptop(database, offers, undefined, beforeFollow).pipe(
          Effect.provideService(RemoteDelegation.FollowRetrySchedule, retries.schedule),
        );
        yield* linkTo(a.links, b, "full-access");
        yield* seedParent(a);
        yield* Queue.take(retries.failed).pipe(
          Effect.andThen(Queue.offer(retries.retry, undefined)),
          Effect.forever,
          Effect.forkScoped,
        );

        const delegated = yield* delegateToBox(a);
        expect(yield* taskResult(a, delegated.taskId)).toMatchObject({
          status: "completed",
          result: "All green.",
        });
      }),
    ).pipe(Effect.provide(NodeHttpServer.layerTest)),
);

/** Waits until the task here records that the `stopCount`th Stop after its result reached there. */
const stoppedThere = (
  laptopEnv: Effect.Success<ReturnType<typeof makeLaptop>>,
  taskId: NodeId,
  // `null` for a cancel's stop, which carries no count.
  stopCount: number | null = 1,
) =>
  laptopEnv.orchestrator
    .streamStoredEventsFrom({
      threadId: parentThreadId,
      afterSequence: 0,
      eventType: "subagent.updated",
    })
    .pipe(
      Stream.filter(
        (stored) =>
          stored.event.type === "subagent.updated" &&
          stored.event.payload.id === taskId &&
          stored.event.payload.remoteChild?.stoppedThere === true &&
          stored.event.payload.remoteChild.stopCount === (stopCount ?? undefined),
      ),
      Stream.runHead,
      Effect.map((stored) =>
        Option.isSome(stored) && stored.value.event.type === "subagent.updated"
          ? stored.value.event.payload
          : undefined,
      ),
    );

it.effect("a follower that keeps hitting defects leaves a stop it owes owed", () =>
  Effect.scoped(
    Effect.gen(function* () {
      const thread = yield* makeBoxThread;
      const b = yield* serveBox(thread);
      const offers = yield* SubscriptionRef.make<
        ReadonlyArray<ProviderContinuationRequests.ProviderContinuationRequest>
      >([]);
      const database = yield* SqlitePersistence.layerMemory.pipe(Layer.build);
      const retries = yield* steppedRetries;
      // Follow attempts hit a defect only once the task has its result.
      const broken = yield* Ref.make(false);
      const follower = yield* Deferred.make<Fiber.Fiber<unknown, unknown>>();
      const beforeFollow = Ref.get(broken).pipe(
        Effect.flatMap((isBroken) =>
          isBroken
            ? Effect.withFiber((fiber) => Deferred.succeed(follower, fiber)).pipe(
                Effect.andThen(Effect.die(new Error("A follow attempt hit a bug."))),
              )
            : Effect.void,
        ),
      );
      const a = yield* makeLaptop(database, offers, undefined, beforeFollow).pipe(
        Effect.provideService(RemoteDelegation.FollowRetrySchedule, retries.schedule),
      );
      yield* a.remote.start();
      yield* linkTo(a.links, b, "full-access");
      yield* seedParent(a);
      const delegated = yield* delegateToBox(a);
      yield* Ref.set(thread.reply, "All green.");
      yield* Ref.set(thread.status, "completed");
      yield* Deferred.succeed(thread.finished, undefined);
      yield* taskResult(a, delegated.taskId);
      yield* Ref.set(broken, true);
      yield* Queue.take(retries.failed).pipe(
        Effect.andThen(Queue.offer(retries.retry, undefined)),
        Effect.forever,
        Effect.forkScoped,
      );

      // The Stop owes one stop there, which every attempt to send fails on.
      yield* a.threads.stopDelegatedTasks({
        threadId: parentThreadId,
        commandId: CommandId.make("command:stop:laptop-parent-defective-follower"),
      });
      const owedAgain = a.orchestrator
        .streamStoredEventsFrom({
          threadId: parentThreadId,
          afterSequence: 0,
          eventType: "subagent.updated",
        })
        .pipe(
          Stream.filter(
            (stored) =>
              stored.event.type === "subagent.updated" &&
              stored.event.payload.id === delegated.taskId &&
              (stored.event.payload.remoteChild?.stopCount ?? 0) > 1,
          ),
          Stream.runHead,
          Effect.flatMap((owed) =>
            Option.isSome(owed) ? Effect.succeed("owed another stop" as const) : Effect.never,
          ),
        );
      const ended = yield* Deferred.await(follower).pipe(
        Effect.flatMap(Fiber.await),
        Effect.as("follower ended" as const),
        Effect.raceFirst(owedAgain),
      );
      expect(ended).toBe("follower ended");
      const { subagents } = yield* a.threads.getThreadRecords(parentThreadId, ["subagents"], {
        subagentIds: [delegated.taskId],
      });
      expect(subagents[0]).toMatchObject({
        status: "completed",
        result: "All green.",
        remoteChild: { stoppedThere: false, stopCount: 1 },
      });
    }),
  ).pipe(Effect.provide(NodeHttpServer.layerTest)),
);

it.effect("stopping the parent stops follow-up work on a task there that has its result", () =>
  Effect.scoped(
    Effect.gen(function* () {
      const thread = yield* makeBoxThread;
      const b = yield* serveBox(thread);
      const offers = yield* SubscriptionRef.make<
        ReadonlyArray<ProviderContinuationRequests.ProviderContinuationRequest>
      >([]);
      const database = yield* SqlitePersistence.layerMemory.pipe(Layer.build);
      const a = yield* makeLaptop(database, offers);
      yield* a.remote.start();
      yield* linkTo(a.links, b, "full-access");
      yield* seedParent(a);
      const delegated = yield* delegateToBox(a);
      yield* Ref.set(thread.reply, "All green.");
      yield* Ref.set(thread.status, "completed");
      yield* Deferred.succeed(thread.finished, undefined);
      expect(yield* taskResult(a, delegated.taskId)).toMatchObject({
        status: "completed",
        result: "All green.",
      });

      // The parent sends the thread there a follow-up, which starts a run there as a new task.
      const sent = yield* a.call("t3_thread_send", {
        environmentId: box.environmentId,
        threadId: delegated.remoteChild.threadId,
        message: "Now run the slow suite too.",
      });
      expect(sent.isError, JSON.stringify(sent.content)).toBe(false);
      const followUpId = (sent.structuredContent as { taskId: NodeId }).taskId;
      expect(yield* Ref.get(thread.sent)).toEqual(["Now run the slow suite too."]);
      expect(yield* Ref.get(thread.interrupted)).toBe(0);

      yield* a.threads.stopDelegatedTasks({
        threadId: parentThreadId,
        commandId: CommandId.make("command:stop:laptop-parent-after-result"),
      });
      // The thread there is stopped as Stop does, for each task, and the first keeps its result.
      const task = yield* stoppedThere(a, delegated.taskId);
      expect(yield* stoppedThere(a, followUpId, null)).toMatchObject({ status: "interrupted" });
      expect((yield* Ref.get(thread.stops)).toSorted()).toEqual([
        "delegated-tasks",
        "delegated-tasks",
        "thread.stop",
        "thread.stop",
      ]);
      expect(task).toMatchObject({ status: "completed", result: "All green." });
      expect(yield* a.projections.getOpenRemoteDelegatedTasks).toEqual([]);

      // A second Stop owes a second stop there, not a replay of the first.
      yield* a.threads.stopDelegatedTasks({
        threadId: parentThreadId,
        commandId: CommandId.make("command:stop:laptop-parent-again"),
      });
      expect(yield* stoppedThere(a, delegated.taskId, 2)).toMatchObject({ status: "completed" });
      expect(yield* stoppedThere(a, followUpId, 1)).toMatchObject({ status: "interrupted" });
      expect(yield* Ref.get(thread.interrupted)).toBe(4);
    }),
  ).pipe(Effect.provide(NodeHttpServer.layerTest)),
);

it.effect.each([
  { order: "sent", queuedFirst: false },
  // Concurrent sends may be recorded here in the opposite order they run there.
  { order: "recorded out of order", queuedFirst: true },
])(
  "a follow-up there ends with its own reply, not one queued behind it ($order)",
  ({ queuedFirst }) =>
    Effect.scoped(
      Effect.gen(function* () {
        const thread = yield* makeBoxThread;
        const b = yield* serveBox(thread);
        const offers = yield* SubscriptionRef.make<
          ReadonlyArray<ProviderContinuationRequests.ProviderContinuationRequest>
        >([]);
        const database = yield* SqlitePersistence.layerMemory.pipe(Layer.build);
        const a = yield* makeLaptop(database, offers);
        yield* a.remote.start();
        yield* linkTo(a.links, b, "full-access");
        yield* seedParent(a);
        const delegated = yield* delegateToBox(a);
        yield* Ref.set(thread.reply, "All green.");
        yield* Ref.set(thread.status, "completed");
        yield* Deferred.succeed(thread.finished, undefined);
        yield* taskResult(a, delegated.taskId);

        const sendFollowUp = a.call("t3_thread_send", {
          environmentId: box.environmentId,
          threadId: delegated.remoteChild.threadId,
          message: "Now run the slow suite too.",
        });
        const sendQueued = a.call("t3_thread_send", {
          environmentId: box.environmentId,
          threadId: delegated.remoteChild.threadId,
          message: "Then the flaky suite.",
          mode: "queue",
        });
        const [first, second] = queuedFirst
          ? [sendQueued, sendFollowUp]
          : [sendFollowUp, sendQueued];
        const firstSent = yield* first;
        yield* TestClock.adjust("1 second");
        const secondSent = yield* second;
        const [followUp, queued] = queuedFirst ? [secondSent, firstSent] : [firstSent, secondSent];
        const followUpId = (followUp.structuredContent as { taskId: NodeId }).taskId;
        expect((queued.structuredContent as { taskId?: NodeId }).taskId).toBeDefined();

        // The thread there settles on the queued run, after the follow-up's own run ended.
        yield* Ref.set(thread.laterReply, "The slow suite passes too.");
        yield* Ref.set(thread.queuedReply, "The flaky suite passes.");
        yield* Deferred.succeed(thread.laterFinished, undefined);
        expect(yield* taskResult(a, followUpId)).toMatchObject({
          status: "completed",
          result: "The slow suite passes too.",
        });
      }),
    ).pipe(Effect.provide(NodeHttpServer.layerTest)),
);

it.effect.each([
  {
    restarted: "follow-up",
    of: boxLaterRunId,
    laterReply: "Running the slow suite…",
    restartReply: "The slow suite passes too.",
    queuedReply: "The flaky suite passes.",
  },
  {
    restarted: "queued",
    of: boxQueuedRunId,
    laterReply: "The slow suite passes too.",
    restartReply: "The flaky suite passes.",
    queuedReply: "Running the flaky suite…",
  },
])(
  "a follow-up there ends with its own reply when the $restarted run is restarted",
  ({ of, laterReply, restartReply, queuedReply }) =>
    Effect.scoped(
      Effect.gen(function* () {
        const thread = yield* makeBoxThread;
        const b = yield* serveBox(thread);
        const offers = yield* SubscriptionRef.make<
          ReadonlyArray<ProviderContinuationRequests.ProviderContinuationRequest>
        >([]);
        const database = yield* SqlitePersistence.layerMemory.pipe(Layer.build);
        const a = yield* makeLaptop(database, offers);
        yield* a.remote.start();
        yield* linkTo(a.links, b, "full-access");
        yield* seedParent(a);
        const delegated = yield* delegateToBox(a);
        yield* Ref.set(thread.reply, "All green.");
        yield* Ref.set(thread.status, "completed");
        yield* Deferred.succeed(thread.finished, undefined);
        yield* taskResult(a, delegated.taskId);

        const followUp = yield* a.call("t3_thread_send", {
          environmentId: box.environmentId,
          threadId: delegated.remoteChild.threadId,
          message: "Now run the slow suite too.",
        });
        yield* a.call("t3_thread_send", {
          environmentId: box.environmentId,
          threadId: delegated.remoteChild.threadId,
          message: "Then the flaky suite.",
          mode: "queue",
        });
        const followUpId = (followUp.structuredContent as { taskId: NodeId }).taskId;

        // The thread there settles on the queued run, after one of the two was restarted.
        yield* Ref.set(thread.laterReply, laterReply);
        yield* Ref.set(thread.queuedReply, queuedReply);
        yield* Ref.set(thread.restart, { of, reply: restartReply });
        yield* Deferred.succeed(thread.laterFinished, undefined);
        expect(yield* taskResult(a, followUpId)).toMatchObject({
          status: "completed",
          result: "The slow suite passes too.",
        });
      }),
    ).pipe(Effect.provide(NodeHttpServer.layerTest)),
);

it.effect("a follow-up sent after the parent's own run ended is still a task", () =>
  Effect.scoped(
    Effect.gen(function* () {
      const thread = yield* makeBoxThread;
      const b = yield* serveBox(thread);
      const offers = yield* SubscriptionRef.make<
        ReadonlyArray<ProviderContinuationRequests.ProviderContinuationRequest>
      >([]);
      const database = yield* SqlitePersistence.layerMemory.pipe(Layer.build);
      const a = yield* makeLaptop(database, offers);
      yield* a.remote.start();
      yield* linkTo(a.links, b, "full-access");
      yield* seedParent(a);
      const delegated = yield* delegateToBox(a);
      yield* Ref.set(thread.reply, "All green.");
      yield* Ref.set(thread.status, "completed");
      yield* Deferred.succeed(thread.finished, undefined);
      yield* taskResult(a, delegated.taskId);

      // The parent's turn ends, while a background agent of its own still holds its credential.
      const now = yield* DateTime.now;
      const projection = yield* a.orchestrator.getThreadProjection(parentThreadId);
      const run = projection.runs.find((candidate) => candidate.id === parentRunId)!;
      yield* a.sink.write({
        commandId: CommandId.make("command:seed:laptop-parent-ended"),
        events: [
          {
            id: EventId.make("event:seed-background-agent:laptop-parent"),
            type: "provider-thread.updated",
            threadId: parentThreadId,
            driver,
            providerInstanceId: instanceId,
            occurredAt: now,
            payload: {
              ...projection.providerThreads[0]!,
              pendingBackgroundTasks: [{ taskId: "native-agent", kind: "subagent" }],
              updatedAt: now,
            },
          },
          {
            id: EventId.make("event:seed-run-ended:laptop-parent"),
            type: "run.updated",
            threadId: parentThreadId,
            runId: parentRunId,
            nodeId: parentRootNode,
            providerInstanceId: instanceId,
            occurredAt: now,
            payload: { ...run, status: "completed", completedAt: now },
          },
        ],
      });

      const sent = yield* a.call("t3_thread_send", {
        environmentId: box.environmentId,
        threadId: delegated.remoteChild.threadId,
        message: "Now run the slow suite too.",
      });
      expect(sent.isError, JSON.stringify(sent.content)).toBe(false);
      const followUp = sent.structuredContent as { taskId?: NodeId };
      expect(followUp.taskId, JSON.stringify(followUp)).toBeDefined();
      const tasks = (yield* a.orchestrator.getThreadProjection(parentThreadId)).subagents;
      expect(tasks.find((task) => task.id === followUp.taskId)).toMatchObject({
        runId: parentRunId,
        status: "running",
      });

      // Its run there ends with its own reply, and the parent wakes for it.
      const wakes = (
        seen: ReadonlyArray<ProviderContinuationRequests.ProviderContinuationRequest>,
      ) => seen.filter((offer) => offer.threadId === parentThreadId).length;
      const wokenBefore = wakes(yield* SubscriptionRef.get(offers));
      yield* Ref.set(thread.laterReply, "The slow suite passes too.");
      yield* Deferred.succeed(thread.laterFinished, undefined);
      expect(yield* taskResult(a, followUp.taskId!)).toMatchObject({
        status: "completed",
        result: "The slow suite passes too.",
      });
      const offered = yield* SubscriptionRef.changes(offers).pipe(
        Stream.filter((seen) => wakes(seen) > wokenBefore),
        Stream.runHead,
      );
      expect(Option.isSome(offered)).toBe(true);
    }),
  ).pipe(Effect.provide(NodeHttpServer.layerTest)),
);

it.effect("a delayed Stop acknowledgement leaves a newer Stop owed", () =>
  Effect.scoped(
    Effect.gen(function* () {
      const thread = yield* makeBoxThread;
      const b = yield* serveBox(thread);
      const offers = yield* SubscriptionRef.make<
        ReadonlyArray<ProviderContinuationRequests.ProviderContinuationRequest>
      >([]);
      const database = yield* SqlitePersistence.layerMemory.pipe(Layer.build);
      const a = yield* makeLaptop(database, offers);
      yield* a.remote.start();
      yield* linkTo(a.links, b, "full-access");
      yield* seedParent(a);
      const delegated = yield* delegateToBox(a);
      yield* Ref.set(thread.reply, "All green.");
      yield* Ref.set(thread.status, "completed");
      yield* Deferred.succeed(thread.finished, undefined);
      yield* taskResult(a, delegated.taskId);

      yield* Ref.set(thread.holdFirstStop, true);
      yield* a.threads.stopDelegatedTasks({
        threadId: parentThreadId,
        commandId: CommandId.make("command:stop:delayed-first"),
      });
      yield* Deferred.await(thread.stopStarted);
      // Work starts after the first Stop landed there, but before its acknowledgement returns.
      const sent = yield* a.call("t3_thread_send", {
        environmentId: box.environmentId,
        threadId: delegated.remoteChild.threadId,
        message: "Run another check.",
      });
      const followUpId = (sent.structuredContent as { taskId: NodeId }).taskId;
      yield* a.threads.stopDelegatedTasks({
        threadId: parentThreadId,
        commandId: CommandId.make("command:stop:delayed-second"),
      });
      const pending = yield* a.threads.getThreadRecords(parentThreadId, ["subagents"]);
      expect(
        pending.subagents.find((task) => task.id === delegated.taskId)?.remoteChild,
      ).toMatchObject({ stoppedThere: false, stopCount: 2 });
      yield* Deferred.succeed(thread.releaseStop, undefined);
      expect(yield* stoppedThere(a, delegated.taskId, 2)).toMatchObject({
        status: "completed",
        result: "All green.",
      });
      // The follow-up the work became is stopped there too, as its own task.
      expect(yield* stoppedThere(a, followUpId, null)).toMatchObject({ status: "interrupted" });
      expect(yield* Ref.get(thread.interrupted)).toBe(3);
      expect(yield* a.projections.getOpenRemoteDelegatedTasks).toEqual([]);
    }),
  ).pipe(Effect.provide(NodeHttpServer.layerTest)),
);

it.effect("a Stop on a task that has its result reaches there after a restart", () =>
  Effect.scoped(
    Effect.gen(function* () {
      const thread = yield* makeBoxThread;
      const b = yield* serveBox(thread);
      const offers = yield* SubscriptionRef.make<
        ReadonlyArray<ProviderContinuationRequests.ProviderContinuationRequest>
      >([]);
      const database = yield* SqlitePersistence.layerMemory.pipe(Layer.build);
      const linking = yield* layerLinkingEnvironment(laptop).pipe(Layer.build);
      // The laptop records the Stop, then goes away before its follower sends it.
      const delegated = yield* Effect.scoped(
        Effect.gen(function* () {
          const before = yield* makeLaptop(database, offers, linking);
          yield* linkTo(before.links, b, "full-access");
          yield* seedParent(before);
          const task = yield* delegateToBox(before);
          yield* Ref.set(thread.status, "completed");
          yield* Deferred.succeed(thread.finished, undefined);
          yield* taskResult(before, task.taskId);
          yield* before.threads.stopDelegatedTasks({
            threadId: parentThreadId,
            commandId: CommandId.make("command:stop:laptop-parent-before-restart"),
          });
          return task;
        }),
      );
      expect(yield* Ref.get(thread.interrupted)).toBe(0);

      const after = yield* makeLaptop(database, offers, linking);
      expect(yield* after.projections.getOpenRemoteDelegatedTasks).toEqual([
        { parentThreadId, taskId: delegated.taskId },
      ]);
      yield* after.remote.start();
      expect(yield* stoppedThere(after, delegated.taskId)).toMatchObject({ status: "completed" });
      expect(yield* Ref.get(thread.stops)).toEqual(["thread.stop", "delegated-tasks"]);
    }),
  ).pipe(Effect.provide(NodeHttpServer.layerTest)),
);

it.effect("a parent stopped while the box is unreachable still stops its task there", () =>
  Effect.scoped(
    Effect.gen(function* () {
      const thread = yield* makeBoxThread;
      const b = yield* serveBox(thread);
      const offers = yield* SubscriptionRef.make<
        ReadonlyArray<ProviderContinuationRequests.ProviderContinuationRequest>
      >([]);
      const database = yield* SqlitePersistence.layerMemory.pipe(Layer.build);
      const retries = yield* steppedRetries;
      const a = yield* makeLaptop(database, offers).pipe(
        Effect.provideService(RemoteDelegation.FollowRetrySchedule, retries.schedule),
      );
      yield* linkTo(a.links, b, "full-access");
      yield* seedParent(a);
      // The box sleeps as soon as the task is there, so its follower's first attempt fails.
      yield* Ref.set(
        thread.afterLaunch,
        Ref.set(b.descriptor, descriptorOf("environment-elsewhere", "Elsewhere")),
      );
      const delegated = yield* delegateToBox(a);
      yield* Queue.take(retries.failed);
      // The parent is stopped meanwhile.
      yield* a.threads.stopDelegatedTasks({
        threadId: parentThreadId,
        commandId: CommandId.make("command:stop:laptop-parent-offline"),
      });
      expect(yield* taskResult(a, delegated.taskId)).toMatchObject({ status: "interrupted" });

      // Once the box is back, the follower's next attempt stops the task there.
      yield* Ref.set(b.descriptor, box);
      yield* Queue.offer(retries.retry, undefined);
      yield* Deferred.await(thread.interruptedOnce);
      expect(yield* Ref.get(thread.interrupted)).toBe(1);
    }),
  ).pipe(Effect.provide(NodeHttpServer.layerTest)),
);

it.effect("a task cancelled while the box is unreachable is stopped there after a restart", () =>
  Effect.scoped(
    Effect.gen(function* () {
      const thread = yield* makeBoxThread;
      const b = yield* serveBox(thread);
      const offers = yield* SubscriptionRef.make<
        ReadonlyArray<ProviderContinuationRequests.ProviderContinuationRequest>
      >([]);
      const database = yield* SqlitePersistence.layerMemory.pipe(Layer.build);
      // Its links outlive the restart, so the box knows it as the same link session.
      const linking = yield* layerLinkingEnvironment(laptop).pipe(Layer.build);
      // The laptop cancels while the box sleeps, then restarts before it wakes.
      const delegated = yield* Effect.scoped(
        Effect.gen(function* () {
          const before = yield* makeLaptop(database, offers, linking);
          yield* linkTo(before.links, b, "full-access");
          yield* seedParent(before);
          const task = yield* delegateToBox(before);
          yield* Ref.set(b.descriptor, descriptorOf("environment-elsewhere", "Elsewhere"));
          yield* before.call("task_cancel", { taskId: task.taskId });
          expect(yield* taskResult(before, task.taskId)).toMatchObject({ status: "cancelled" });
          return task;
        }),
      );
      expect(yield* Ref.get(thread.interrupted)).toBe(0);

      yield* Ref.set(b.descriptor, box);
      const after = yield* makeLaptop(database, offers, linking);
      yield* after.remote.start();
      yield* Deferred.await(thread.interruptedOnce);
      // Once the stop is recorded, nothing is owed there any more.
      yield* stoppedThere(after, delegated.taskId, null);
      expect(yield* after.projections.getOpenRemoteDelegatedTasks).toEqual([]);
      expect(yield* Ref.get(thread.stops)).toEqual(["thread.stop", "delegated-tasks"]);
      // The result here is still the cancel's.
      expect(yield* taskResult(after, delegated.taskId)).toMatchObject({ status: "cancelled" });
    }),
  ).pipe(Effect.provide(NodeHttpServer.layerTest)),
);

it.effect("a task whose thread there has no run ends with its last reply", () =>
  Effect.scoped(
    Effect.gen(function* () {
      const thread = yield* makeBoxThread;
      const b = yield* serveBox(thread);
      const offers = yield* SubscriptionRef.make<
        ReadonlyArray<ProviderContinuationRequests.ProviderContinuationRequest>
      >([]);
      const database = yield* SqlitePersistence.layerMemory.pipe(Layer.build);
      const a = yield* makeLaptop(database, offers);
      yield* linkTo(a.links, b, "full-access");
      yield* seedParent(a);
      // As a task recorded before its run was kept, whose thread there is idle.
      yield* Ref.set(thread.runless, true);
      yield* Ref.set(thread.reply, "Done before it was followed.");

      const delegated = yield* delegateToBox(a);
      expect(yield* taskResult(a, delegated.taskId)).toMatchObject({
        status: "completed",
        result: "Done before it was followed.",
      });
      // One look, not a loop.
      expect(yield* Ref.get(thread.waitedFor)).toEqual([undefined]);
    }),
  ).pipe(Effect.provide(NodeHttpServer.layerTest)),
);

it.effect("a local task runs in this thread's project", () =>
  Effect.scoped(
    Effect.gen(function* () {
      const offers = yield* SubscriptionRef.make<
        ReadonlyArray<ProviderContinuationRequests.ProviderContinuationRequest>
      >([]);
      const database = yield* SqlitePersistence.layerMemory.pipe(Layer.build);
      const a = yield* makeLaptop(database, offers);
      yield* seedParent(a);

      const result = yield* a.call("delegate_task", {
        task: "Run it here.",
        target: { projectId: "project:elsewhere" },
      });
      expect(result.isError).toBe(true);
      expect(JSON.stringify(result.content)).toContain("invalid_request");
    }),
  ).pipe(Effect.provide(NodeHttpServer.layerTest)),
);

it.effect(
  "remote delegation enforces local prelaunch policy before forwarding and forwards task role to peer",
  () =>
    Effect.scoped(
      Effect.gen(function* () {
        const thread = yield* makeBoxThread;
        const b = yield* serveBox(thread);
        yield* b.settings.updateSettings({
          orchestrationPrelaunchPolicy: {
            enabled: true,
            policyId: "box-role-pol",
            version: "1",
            onExpired: "fail_closed",
            rules: [
              {
                id: "box-review-only",
                effect: "allow_only",
                reason: "Peer requires review role.",
                drivers: [ProviderDriverKind.make("claudeAgent")],
                roles: ["review"],
              },
            ],
          },
        });
        const offers = yield* SubscriptionRef.make<
          ReadonlyArray<ProviderContinuationRequests.ProviderContinuationRequest>
        >([]);
        const database = yield* SqlitePersistence.layerMemory.pipe(Layer.build);
        const a = yield* makeLaptop(database, offers);
        yield* linkTo(a.links, b, "full-access");
        yield* seedParent(a);

        // Local denial stops remote delegation before forwarding to peer.
        yield* a.settings.updateSettings({
          orchestrationPrelaunchPolicy: {
            enabled: true,
            policyId: "local-remote-pol",
            version: "1",
            onExpired: "fail_closed",
            rules: [
              {
                id: "deny-remote-impl",
                effect: "deny",
                reason: "Local policy blocks implementation role.",
                roles: ["implementation"],
              },
            ],
          },
        });
        const locallyDenied = yield* a.call("delegate_task", {
          task: "Blocked locally.",
          role: "implementation",
          mode: "async",
          target: {
            environmentId: box.environmentId,
            providerInstanceId: boxClaude.instanceId,
            model: boxClaude.models[0]!.slug,
          },
        });
        expect(locallyDenied.isError).toBe(true);
        expect(JSON.stringify(locallyDenied.content)).toContain("capability_denied");
        expect(JSON.stringify(locallyDenied.content)).toContain("deny-remote-impl");
        expect(yield* Ref.get(thread.launched)).toBeNull();

        // Allowed locally, peer receives delegatedRole: "review" and permits it.
        const allowed = yield* a.call("delegate_task", {
          task: "Allowed review.",
          role: "review",
          mode: "async",
          target: {
            environmentId: box.environmentId,
            providerInstanceId: boxClaude.instanceId,
            model: boxClaude.models[0]!.slug,
          },
        });
        expect(allowed.isError, JSON.stringify(allowed.content)).toBe(false);
        expect(yield* Ref.get(thread.launched)).not.toBeNull();

        // Locally allowed role ("design") is rejected by peer's role-scoped policy via delegatedRole.
        const peerDenied = yield* a.call("delegate_task", {
          task: "Denied by peer role rule.",
          role: "design",
          mode: "async",
          target: {
            environmentId: box.environmentId,
            providerInstanceId: boxClaude.instanceId,
            model: boxClaude.models[0]!.slug,
          },
        });
        expect(peerDenied.isError, JSON.stringify(peerDenied)).toBe(true);
        expect(JSON.stringify(peerDenied.content)).toContain("capability_denied");
        expect(JSON.stringify(peerDenied.content)).toContain("box-review-only");
      }),
    ).pipe(Effect.provide(NodeHttpServer.layerTest)),
);

it.effect(
  "remote delegation blocks advertised aliases, omitted catalog models, and omitted antigravity base families",
  () =>
    Effect.scoped(
      Effect.gen(function* () {
        const antigravityBoxProvider: ServerProvider = {
          instanceId: ProviderInstanceId.make("ag-box"),
          driver: ProviderDriverKind.make("antigravity"),
          enabled: true,
          installed: true,
          version: "test",
          status: "ready",
          auth: { status: "authenticated" },
          checkedAt: "2026-09-13T00:00:00.000Z",
          models: [
            ...Array.from({ length: 8 }, (_, index) => ({
              slug: `listed-model-${index}`,
              name: `Listed ${index}`,
              isCustom: false,
              capabilities: null,
            })),
            {
              slug: "alias-canonical",
              name: "Alias Canonical",
              aliases: ["legacy-alias-name"],
              isCustom: false,
              capabilities: null,
            },
            {
              slug: "base-family",
              name: "Base Family",
              isCustom: false,
              capabilities: null,
            },
            {
              slug: "base-family-high",
              name: "Base Family High",
              isCustom: false,
              capabilities: null,
            },
          ],
          slashCommands: [],
          skills: [],
        };
        const thread = yield* makeBoxThread;
        const b = yield* serveBox(thread, [antigravityBoxProvider]);
        const offers = yield* SubscriptionRef.make<
          ReadonlyArray<ProviderContinuationRequests.ProviderContinuationRequest>
        >([]);
        const database = yield* SqlitePersistence.layerMemory.pipe(Layer.build);
        const a = yield* makeLaptop(database, offers);
        yield* linkTo(a.links, b, "full-access");
        yield* seedParent(a);

        // Rule targets the advertised alias of an omitted (>8-model capped) remote model.
        yield* a.settings.updateSettings({
          orchestrationPrelaunchPolicy: {
            enabled: true,
            policyId: "remote-alias-omitted-pol",
            version: "1",
            onExpired: "fail_closed",
            rules: [
              {
                id: "deny-remote-alias",
                effect: "deny",
                reason: "Remote alias blocked.",
                modelPatterns: ["legacy-alias-name"],
              },
              {
                id: "deny-remote-base-family",
                effect: "deny",
                reason: "Remote base family blocked.",
                modelPatterns: ["base-family"],
              },
            ],
          },
        });

        const aliasDenied = yield* a.call("delegate_task", {
          task: "Blocked via omitted alias.",
          mode: "async",
          target: {
            environmentId: box.environmentId,
            providerInstanceId: antigravityBoxProvider.instanceId,
            model: "alias-canonical",
          },
        });
        expect(aliasDenied.isError).toBe(true);
        expect(JSON.stringify(aliasDenied.content)).toContain("capability_denied");
        expect(JSON.stringify(aliasDenied.content)).toContain("deny-remote-alias");
        expect(yield* Ref.get(thread.launched)).toBeNull();

        const omittedIdDenied = yield* a.call("delegate_task", {
          task: "Blocked via omitted antigravity base family.",
          mode: "async",
          target: {
            environmentId: box.environmentId,
            providerInstanceId: antigravityBoxProvider.instanceId,
            model: "base-family-high",
          },
        });
        expect(omittedIdDenied.isError).toBe(true);
        expect(JSON.stringify(omittedIdDenied.content)).toContain("capability_denied");
        expect(JSON.stringify(omittedIdDenied.content)).toContain("deny-remote-base-family");
        expect(yield* Ref.get(thread.launched)).toBeNull();

        // Also match when caller requests the omitted alias directly and rule targets canonical slug.
        yield* a.settings.updateSettings({
          orchestrationPrelaunchPolicy: {
            enabled: true,
            policyId: "remote-canonical-from-alias-pol",
            version: "2",
            onExpired: "fail_closed",
            rules: [
              {
                id: "deny-canonical-slug",
                effect: "deny",
                reason: "Canonical slug blocked.",
                modelPatterns: ["alias-canonical"],
              },
            ],
          },
        });
        const canonicalDenied = yield* a.call("delegate_task", {
          task: "Blocked via canonical slug from alias.",
          mode: "async",
          target: {
            environmentId: box.environmentId,
            providerInstanceId: antigravityBoxProvider.instanceId,
            model: "legacy-alias-name",
          },
        });
        expect(canonicalDenied.isError).toBe(true);
        expect(JSON.stringify(canonicalDenied.content)).toContain("capability_denied");
        expect(JSON.stringify(canonicalDenied.content)).toContain("deny-canonical-slug");
        expect(yield* Ref.get(thread.launched)).toBeNull();
      }),
    ).pipe(Effect.provide(NodeHttpServer.layerTest)),
);

it.effect("remote delegation prioritizes exact match beyond >8 competing substring results", () =>
  Effect.scoped(
    Effect.gen(function* () {
      const crowdedProvider: ServerProvider = {
        instanceId: ProviderInstanceId.make("ag-crowded"),
        driver: ProviderDriverKind.make("antigravity"),
        enabled: true,
        installed: true,
        version: "test",
        status: "ready",
        auth: { status: "authenticated" },
        checkedAt: "2026-09-13T00:00:00.000Z",
        models: [
          ...Array.from({ length: 10 }, (_, index) => ({
            slug: `target-variant-${index}`,
            name: `Target Variant ${index}`,
            isCustom: false,
            capabilities: null,
          })),
          {
            slug: "target",
            name: "Target Exact",
            aliases: ["target-blocked-alias"],
            isCustom: false,
            capabilities: null,
          },
        ],
        slashCommands: [],
        skills: [],
      };
      const thread = yield* makeBoxThread;
      const b = yield* serveBox(thread, [crowdedProvider]);
      const offers = yield* SubscriptionRef.make<
        ReadonlyArray<ProviderContinuationRequests.ProviderContinuationRequest>
      >([]);
      const database = yield* SqlitePersistence.layerMemory.pipe(Layer.build);
      const a = yield* makeLaptop(database, offers);
      yield* linkTo(a.links, b, "full-access");
      yield* seedParent(a);
      yield* a.settings.updateSettings({
        orchestrationPrelaunchPolicy: {
          enabled: true,
          policyId: "crowded-exact-rank-pol",
          version: "1",
          onExpired: "fail_closed",
          rules: [
            {
              id: "deny-target-alias",
              effect: "deny",
              reason: "Exact match alias blocked.",
              modelPatterns: ["target-blocked-alias"],
            },
          ],
        },
      });
      const denied = yield* a.call("delegate_task", {
        task: "Should recover target alias ahead of competing substrings.",
        mode: "async",
        target: {
          environmentId: box.environmentId,
          providerInstanceId: crowdedProvider.instanceId,
          model: "target",
        },
      });
      expect(denied.isError).toBe(true);
      expect(JSON.stringify(denied.content)).toContain("capability_denied");
      expect(JSON.stringify(denied.content)).toContain("deny-target-alias");
      expect(yield* Ref.get(thread.launched)).toBeNull();
    }),
  ).pipe(Effect.provide(NodeHttpServer.layerTest)),
);

it.effect(
  "remote delegation fails closed when a truncated peer search omits the target model identity",
  () =>
    Effect.scoped(
      Effect.gen(function* () {
        const truncatedProvider: ServerProvider = {
          instanceId: ProviderInstanceId.make("ag-truncated"),
          driver: ProviderDriverKind.make("antigravity"),
          enabled: true,
          installed: true,
          version: "test",
          status: "ready",
          auth: { status: "authenticated" },
          checkedAt: "2026-09-13T00:00:00.000Z",
          models: Array.from({ length: 10 }, (_, index) => ({
            slug: `filler-${index}`,
            name: `Filler ${index}`,
            isCustom: false,
            capabilities: null,
          })),
          slashCommands: [],
          skills: [],
        };
        const thread = yield* makeBoxThread;
        const b = yield* serveBox(thread, [truncatedProvider]);
        const offers = yield* SubscriptionRef.make<
          ReadonlyArray<ProviderContinuationRequests.ProviderContinuationRequest>
        >([]);
        const database = yield* SqlitePersistence.layerMemory.pipe(Layer.build);
        const a = yield* makeLaptop(database, offers, undefined, Effect.void, (input, next) =>
          next().pipe(
            Effect.map((result) =>
              input.search === undefined
                ? result
                : {
                    ...result,
                    providers: result.providers.map((provider) =>
                      provider.providerInstanceId === truncatedProvider.instanceId
                        ? { ...provider, models: [], omittedModels: 4 }
                        : provider,
                    ),
                  },
            ),
          ),
        );
        yield* linkTo(a.links, b, "full-access");
        yield* seedParent(a);
        yield* a.settings.updateSettings({
          orchestrationPrelaunchPolicy: {
            enabled: true,
            policyId: "truncated-fail-closed-pol",
            version: "1",
            onExpired: "fail_closed",
            rules: [
              {
                id: "deny-blocked-alias",
                effect: "deny",
                reason: "Blocked alias.",
                modelPatterns: ["some-blocked-alias"],
              },
            ],
          },
        });
        const denied = yield* a.call("delegate_task", {
          task: "Should fail closed on truncated peer search.",
          mode: "async",
          target: {
            environmentId: box.environmentId,
            providerInstanceId: truncatedProvider.instanceId,
            model: "unconfirmed-target",
          },
        });
        expect(denied.isError).toBe(true);
        expect(JSON.stringify(denied.content)).toContain("capability_denied");
        expect(JSON.stringify(denied.content)).toContain("deny-blocked-alias");
        expect(JSON.stringify(denied.content)).toContain("truncated");
        expect(yield* Ref.get(thread.launched)).toBeNull();
      }),
    ).pipe(Effect.provide(NodeHttpServer.layerTest)),
);

it.effect(
  "remote delegation resolves longest Antigravity prefix even when a shorter prefix is visible",
  () =>
    Effect.scoped(
      Effect.gen(function* () {
        const antigravityPrefixProvider: ServerProvider = {
          instanceId: ProviderInstanceId.make("ag-prefix"),
          driver: ProviderDriverKind.make("antigravity"),
          enabled: true,
          installed: true,
          version: "test",
          status: "ready",
          auth: { status: "authenticated" },
          checkedAt: "2026-09-13T00:00:00.000Z",
          models: [
            {
              slug: "family",
              name: "Shorter Visible Family",
              isCustom: false,
              capabilities: null,
            },
            ...Array.from({ length: 8 }, (_, index) => ({
              slug: `filler-prefix-${index}`,
              name: `Filler Prefix ${index}`,
              isCustom: false,
              capabilities: null,
            })),
            {
              slug: "family-v2",
              name: "Longer Omitted Family",
              isCustom: false,
              capabilities: null,
            },
            {
              slug: "family-v2-high",
              name: "Longer Variant High",
              isCustom: false,
              capabilities: null,
            },
          ],
          slashCommands: [],
          skills: [],
        };
        const thread = yield* makeBoxThread;
        const b = yield* serveBox(thread, [antigravityPrefixProvider]);
        const offers = yield* SubscriptionRef.make<
          ReadonlyArray<ProviderContinuationRequests.ProviderContinuationRequest>
        >([]);
        const database = yield* SqlitePersistence.layerMemory.pipe(Layer.build);
        const a = yield* makeLaptop(database, offers);
        yield* linkTo(a.links, b, "full-access");
        yield* seedParent(a);
        yield* a.settings.updateSettings({
          orchestrationPrelaunchPolicy: {
            enabled: true,
            policyId: "longest-prefix-pol",
            version: "1",
            onExpired: "fail_closed",
            rules: [
              {
                id: "deny-family-v2",
                effect: "deny",
                reason: "Longer prefix family blocked.",
                modelPatterns: ["family-v2"],
              },
            ],
          },
        });
        const denied = yield* a.call("delegate_task", {
          task: "Should not stop at shorter visible prefix.",
          mode: "async",
          target: {
            environmentId: box.environmentId,
            providerInstanceId: antigravityPrefixProvider.instanceId,
            model: "family-v2-high",
          },
        });
        expect(denied.isError).toBe(true);
        expect(JSON.stringify(denied.content)).toContain("capability_denied");
        expect(JSON.stringify(denied.content)).toContain("deny-family-v2");
        expect(yield* Ref.get(thread.launched)).toBeNull();
      }),
    ).pipe(Effect.provide(NodeHttpServer.layerTest)),
);

it.effect("remote delegation caps Antigravity prefix lookups at 6 queries and fails closed", () =>
  Effect.scoped(
    Effect.gen(function* () {
      const capProvider: ServerProvider = {
        instanceId: ProviderInstanceId.make("ag-cap"),
        driver: ProviderDriverKind.make("antigravity"),
        enabled: true,
        installed: true,
        version: "test",
        status: "ready",
        auth: { status: "authenticated" },
        checkedAt: "2026-09-13T00:00:00.000Z",
        models: Array.from({ length: 10 }, (_, index) => ({
          slug: `cap-filler-${index}`,
          name: `Cap Filler ${index}`,
          isCustom: false,
          capabilities: null,
        })),
        slashCommands: [],
        skills: [],
      };
      const thread = yield* makeBoxThread;
      const b = yield* serveBox(thread, [capProvider]);
      const offers = yield* SubscriptionRef.make<
        ReadonlyArray<ProviderContinuationRequests.ProviderContinuationRequest>
      >([]);
      const database = yield* SqlitePersistence.layerMemory.pipe(Layer.build);
      const searchQueries = yield* Ref.make<ReadonlyArray<string>>([]);
      const targetModel = "p1-p2-p3-p4-p5-p6-p7-high";
      const a = yield* makeLaptop(database, offers, undefined, Effect.void, (input, next) =>
        Effect.gen(function* () {
          if (input.search !== undefined) {
            yield* Ref.update(searchQueries, (seen) => [...seen, input.search!]);
          }
          const result = yield* next();
          if (input.search === undefined) {
            return result;
          }
          return {
            ...result,
            providers: result.providers.map((provider) =>
              provider.providerInstanceId === capProvider.instanceId
                ? {
                    ...provider,
                    models:
                      input.search === targetModel ? [{ id: targetModel, label: targetModel }] : [],
                    omittedModels: input.search === targetModel ? 0 : 2,
                  }
                : provider,
            ),
          };
        }),
      );
      yield* linkTo(a.links, b, "full-access");
      yield* seedParent(a);
      yield* a.settings.updateSettings({
        orchestrationPrelaunchPolicy: {
          enabled: true,
          policyId: "prefix-cap-pol",
          version: "1",
          onExpired: "fail_closed",
          rules: [
            {
              id: "deny-deep-family",
              effect: "deny",
              reason: "Blocked deep family.",
              modelPatterns: ["p1"],
            },
          ],
        },
      });
      const denied = yield* a.call("delegate_task", {
        task: "Should stop prefix queries at cap and fail closed.",
        mode: "async",
        target: {
          environmentId: box.environmentId,
          providerInstanceId: capProvider.instanceId,
          model: targetModel,
        },
      });
      expect(denied.isError).toBe(true);
      expect(JSON.stringify(denied.content)).toContain("capability_denied");
      expect(JSON.stringify(denied.content)).toContain("deny-deep-family");
      expect(JSON.stringify(denied.content)).toContain("query cap");
      const seenSearches = yield* Ref.get(searchQueries);
      expect(seenSearches).toEqual([
        "p1-p2-p3-p4-p5-p6-p7-high",
        "p1-p2-p3-p4-p5-p6-p7",
        "p1-p2-p3-p4-p5-p6",
        "p1-p2-p3-p4-p5",
        "p1-p2-p3-p4",
        "p1-p2-p3",
        "p1-p2",
      ]);
      expect(yield* Ref.get(thread.launched)).toBeNull();
    }),
  ).pipe(Effect.provide(NodeHttpServer.layerTest)),
);

it.effect(
  "remote delegation fails closed when a target model is hidden by destination preferences",
  () =>
    Effect.scoped(
      Effect.gen(function* () {
        const hiddenTargetProvider: ServerProvider = {
          instanceId: ProviderInstanceId.make("ag-hidden-target"),
          driver: ProviderDriverKind.make("antigravity"),
          enabled: true,
          installed: true,
          version: "test",
          status: "ready",
          auth: { status: "authenticated" },
          checkedAt: "2026-09-13T00:00:00.000Z",
          models: [
            {
              slug: "visible-model",
              name: "Visible Model",
              isCustom: false,
              capabilities: null,
            },
            {
              slug: "hidden-canonical",
              name: "Hidden Canonical",
              aliases: ["hidden-alias"],
              isCustom: false,
              capabilities: null,
            },
          ],
          slashCommands: [],
          skills: [],
        };
        const thread = yield* makeBoxThread;
        const b = yield* serveBox(thread, [hiddenTargetProvider], {
          providerModelPreferences: {
            [hiddenTargetProvider.instanceId]: {
              hiddenModels: ["hidden-canonical"],
              modelOrder: [],
            },
          },
        });
        const offers = yield* SubscriptionRef.make<
          ReadonlyArray<ProviderContinuationRequests.ProviderContinuationRequest>
        >([]);
        const database = yield* SqlitePersistence.layerMemory.pipe(Layer.build);
        const a = yield* makeLaptop(database, offers);
        yield* linkTo(a.links, b, "full-access");
        yield* seedParent(a);
        yield* a.settings.updateSettings({
          orchestrationPrelaunchPolicy: {
            enabled: true,
            policyId: "hidden-target-pol",
            version: "1",
            onExpired: "fail_closed",
            rules: [
              {
                id: "deny-hidden-alias",
                effect: "deny",
                reason: "Blocked hidden alias.",
                modelPatterns: ["hidden-alias"],
              },
            ],
          },
        });
        const denied = yield* a.call("delegate_task", {
          task: "Should fail closed when target model is hidden on destination.",
          mode: "async",
          target: {
            environmentId: box.environmentId,
            providerInstanceId: hiddenTargetProvider.instanceId,
            model: "hidden-canonical",
          },
        });
        expect(denied.isError).toBe(true);
        expect(JSON.stringify(denied.content)).toContain("capability_denied");
        expect(JSON.stringify(denied.content)).toContain("deny-hidden-alias");
        expect(JSON.stringify(denied.content)).toContain("filtered");
        expect(yield* Ref.get(thread.launched)).toBeNull();
      }),
    ).pipe(Effect.provide(NodeHttpServer.layerTest)),
);

it.effect(
  "remote delegation fails closed on a hidden Antigravity base family without blocking unrelated hyphenated models",
  () =>
    Effect.scoped(
      Effect.gen(function* () {
        const antigravityHiddenFamilyProvider: ServerProvider = {
          instanceId: ProviderInstanceId.make("ag-hidden-family"),
          driver: ProviderDriverKind.make("antigravity"),
          enabled: true,
          installed: true,
          version: "test",
          status: "ready",
          auth: { status: "authenticated" },
          checkedAt: "2026-09-13T00:00:00.000Z",
          models: [
            {
              slug: "family",
              name: "Shorter Visible Family",
              isCustom: false,
              capabilities: null,
            },
            {
              slug: "family-v2",
              name: "Longer Hidden Family",
              isCustom: false,
              capabilities: null,
            },
            {
              slug: "family-v2-high",
              name: "Longer Variant High",
              isCustom: false,
              capabilities: null,
            },
            {
              slug: "allowed-model",
              name: "Allowed Hyphenated Model",
              isCustom: false,
              capabilities: null,
            },
          ],
          slashCommands: [],
          skills: [],
        };
        const thread = yield* makeBoxThread;
        const b = yield* serveBox(thread, [antigravityHiddenFamilyProvider], {
          providerModelPreferences: {
            [antigravityHiddenFamilyProvider.instanceId]: {
              hiddenModels: ["family-v2"],
              modelOrder: [],
            },
          },
        });
        const offers = yield* SubscriptionRef.make<
          ReadonlyArray<ProviderContinuationRequests.ProviderContinuationRequest>
        >([]);
        const database = yield* SqlitePersistence.layerMemory.pipe(Layer.build);
        const a = yield* makeLaptop(database, offers);
        yield* linkTo(a.links, b, "full-access");
        yield* seedParent(a);
        yield* a.settings.updateSettings({
          orchestrationPrelaunchPolicy: {
            enabled: true,
            policyId: "hidden-family-pol",
            version: "1",
            onExpired: "fail_closed",
            rules: [
              {
                id: "deny-family-v2",
                effect: "deny",
                reason: "Blocked hidden base family.",
                modelPatterns: ["family-v2"],
              },
            ],
          },
        });
        const denied = yield* a.call("delegate_task", {
          task: "Should fail closed when Antigravity base family is hidden.",
          mode: "async",
          target: {
            environmentId: box.environmentId,
            providerInstanceId: antigravityHiddenFamilyProvider.instanceId,
            model: "family-v2-high",
          },
        });
        expect(denied.isError).toBe(true);
        expect(JSON.stringify(denied.content)).toContain("capability_denied");
        expect(JSON.stringify(denied.content)).toContain("deny-family-v2");
        expect(JSON.stringify(denied.content)).toContain("filtered");
        expect(yield* Ref.get(thread.launched)).toBeNull();

        const allowed = yield* a.call("delegate_task", {
          task: "Should succeed for unrelated hyphenated visible model.",
          mode: "async",
          target: {
            environmentId: box.environmentId,
            providerInstanceId: antigravityHiddenFamilyProvider.instanceId,
            model: "allowed-model",
          },
        });
        expect(allowed.isError, JSON.stringify(allowed.content)).toBe(false);
        expect(yield* Ref.get(thread.launched)).not.toBeNull();
      }),
    ).pipe(Effect.provide(NodeHttpServer.layerTest)),
);

it.effect(
  "remote delegation emits a single stale warning for incomplete identity under an expired warn_only policy",
  () =>
    Effect.scoped(
      Effect.gen(function* () {
        const expiresAt = "1969-12-31T00:00:00.000Z";
        const logs: Array<unknown> = [];
        const logger = Logger.make(({ message }) => {
          logs.push(message);
        });
        const staleProvider: ServerProvider = {
          instanceId: ProviderInstanceId.make("ag-stale-incomplete"),
          driver: ProviderDriverKind.make("antigravity"),
          enabled: true,
          installed: true,
          version: "test",
          status: "ready",
          auth: { status: "authenticated" },
          checkedAt: "2026-09-13T00:00:00.000Z",
          models: [
            {
              slug: "visible-model",
              name: "Visible Model",
              isCustom: false,
              capabilities: null,
            },
            {
              slug: "hidden-target",
              name: "Hidden Target",
              isCustom: false,
              capabilities: null,
            },
          ],
          slashCommands: [],
          skills: [],
        };
        const thread = yield* makeBoxThread;
        const b = yield* serveBox(thread, [staleProvider], {
          providerModelPreferences: {
            [staleProvider.instanceId]: {
              hiddenModels: ["hidden-target"],
              modelOrder: [],
            },
          },
        });
        const offers = yield* SubscriptionRef.make<
          ReadonlyArray<ProviderContinuationRequests.ProviderContinuationRequest>
        >([]);
        const database = yield* SqlitePersistence.layerMemory.pipe(Layer.build);
        const a = yield* makeLaptop(database, offers);
        yield* linkTo(a.links, b, "full-access");
        yield* seedParent(a);
        yield* a.settings.updateSettings({
          orchestrationPrelaunchPolicy: {
            enabled: true,
            policyId: "stale-remote-pol",
            version: "2",
            expiresAt,
            onExpired: "warn_only",
            rules: [
              {
                id: "deny-blocked-alias",
                effect: "deny",
                reason: "Blocked under stale warn_only policy.",
                modelPatterns: ["blocked-alias"],
              },
            ],
          },
        });
        const denied = yield* a
          .call("delegate_task", {
            task: "Should emit one stale warning and fail closed.",
            mode: "async",
            target: {
              environmentId: box.environmentId,
              providerInstanceId: staleProvider.instanceId,
              model: "hidden-target",
            },
          })
          .pipe(Effect.provide(Logger.layer([logger])));
        expect(denied.isError).toBe(true);
        expect(JSON.stringify(denied.content)).toContain("capability_denied");
        expect(JSON.stringify(denied.content)).toContain("deny-blocked-alias");
        expect(yield* Ref.get(thread.launched)).toBeNull();
        const staleLogs = logs.filter(
          (entry) => Array.isArray(entry) && entry[0] === "orchestration-prelaunch-policy.stale",
        );
        expect(staleLogs).toHaveLength(1);
        expect((staleLogs[0] as ReadonlyArray<unknown>)[1]).toEqual({
          policyId: "stale-remote-pol",
          policyVersion: "2",
          expiresAt,
          surface: "remote_delegation",
          providerInstanceId: staleProvider.instanceId,
          model: "hidden-target",
          projectId: ProjectId.make("project:laptop"),
        });
      }),
    ).pipe(Effect.provide(NodeHttpServer.layerTest)),
);

it.effect(
  "remote delegation fails closed when a visible alias shadows a hidden canonical model",
  () =>
    Effect.scoped(
      Effect.gen(function* () {
        const shadowedProvider: ServerProvider = {
          instanceId: ProviderInstanceId.make("ag-alias-shadowed"),
          driver: ProviderDriverKind.make("antigravity"),
          enabled: true,
          installed: true,
          version: "test",
          status: "ready",
          auth: { status: "authenticated" },
          checkedAt: "2026-09-13T00:00:00.000Z",
          models: [
            {
              slug: "visible-model",
              name: "Visible Model",
              aliases: ["shared-name"],
              isCustom: false,
              capabilities: null,
            },
            {
              slug: "shared-name",
              name: "Blocked Canonical",
              aliases: ["blocked-alias"],
              isCustom: false,
              capabilities: null,
            },
          ],
          slashCommands: [],
          skills: [],
        };
        const thread = yield* makeBoxThread;
        const b = yield* serveBox(thread, [shadowedProvider], {
          providerModelPreferences: {
            [shadowedProvider.instanceId]: {
              hiddenModels: ["shared-name"],
              modelOrder: [],
            },
          },
        });
        const offers = yield* SubscriptionRef.make<
          ReadonlyArray<ProviderContinuationRequests.ProviderContinuationRequest>
        >([]);
        const database = yield* SqlitePersistence.layerMemory.pipe(Layer.build);
        const a = yield* makeLaptop(database, offers);
        yield* linkTo(a.links, b, "full-access");
        yield* seedParent(a);
        yield* a.settings.updateSettings({
          orchestrationPrelaunchPolicy: {
            enabled: true,
            policyId: "alias-shadow-pol",
            version: "1",
            onExpired: "fail_closed",
            rules: [
              {
                id: "deny-blocked-alias",
                effect: "deny",
                reason: "Blocked canonical alias.",
                modelPatterns: ["blocked-alias"],
              },
            ],
          },
        });
        const denied = yield* a.call("delegate_task", {
          task: "Should fail closed when a visible alias shadows a hidden canonical model.",
          mode: "async",
          target: {
            environmentId: box.environmentId,
            providerInstanceId: shadowedProvider.instanceId,
            model: "shared-name",
          },
        });
        expect(denied.isError).toBe(true);
        expect(JSON.stringify(denied.content)).toContain("capability_denied");
        expect(JSON.stringify(denied.content)).toContain("deny-blocked-alias");
        expect(JSON.stringify(denied.content)).toContain("filtered");
        expect(yield* Ref.get(thread.launched)).toBeNull();
      }),
    ).pipe(Effect.provide(NodeHttpServer.layerTest)),
);

it.effect(
  "remote delegation allows a visible alias when only an unrelated substring model is hidden",
  () =>
    Effect.scoped(
      Effect.gen(function* () {
        const unrelatedProvider: ServerProvider = {
          instanceId: ProviderInstanceId.make("ag-alias-unrelated-hidden"),
          driver: ProviderDriverKind.make("antigravity"),
          enabled: true,
          installed: true,
          version: "test",
          status: "ready",
          auth: { status: "authenticated" },
          checkedAt: "2026-09-13T00:00:00.000Z",
          models: [
            {
              slug: "visible-model",
              name: "Visible Model",
              aliases: ["shared-name"],
              isCustom: false,
              capabilities: null,
            },
            {
              slug: "shared-name-unrelated",
              name: "Unrelated Hidden Model",
              isCustom: false,
              capabilities: null,
            },
          ],
          slashCommands: [],
          skills: [],
        };
        const thread = yield* makeBoxThread;
        const b = yield* serveBox(thread, [unrelatedProvider], {
          providerModelPreferences: {
            [unrelatedProvider.instanceId]: {
              hiddenModels: ["shared-name-unrelated"],
              modelOrder: [],
            },
          },
        });
        const offers = yield* SubscriptionRef.make<
          ReadonlyArray<ProviderContinuationRequests.ProviderContinuationRequest>
        >([]);
        const database = yield* SqlitePersistence.layerMemory.pipe(Layer.build);
        const a = yield* makeLaptop(database, offers);
        yield* linkTo(a.links, b, "full-access");
        yield* seedParent(a);
        yield* a.settings.updateSettings({
          orchestrationPrelaunchPolicy: {
            enabled: true,
            policyId: "alias-unrelated-pol",
            version: "1",
            onExpired: "fail_closed",
            rules: [
              {
                id: "deny-blocked-alias",
                effect: "deny",
                reason: "Blocked canonical alias.",
                modelPatterns: ["blocked-alias"],
              },
            ],
          },
        });
        const allowed = yield* a.call("delegate_task", {
          task: "Should succeed when only an unrelated substring model is hidden.",
          mode: "async",
          target: {
            environmentId: box.environmentId,
            providerInstanceId: unrelatedProvider.instanceId,
            model: "shared-name",
          },
        });
        expect(allowed.isError, JSON.stringify(allowed.content)).toBe(false);
        expect(yield* Ref.get(thread.launched)).not.toBeNull();
      }),
    ).pipe(Effect.provide(NodeHttpServer.layerTest)),
);

it.effect(
  "remote delegation allows an Antigravity model when only a substring-overlapping model is hidden",
  () =>
    Effect.scoped(
      Effect.gen(function* () {
        const prefixOverlapProvider: ServerProvider = {
          instanceId: ProviderInstanceId.make("ag-prefix-overlap"),
          driver: ProviderDriverKind.make("antigravity"),
          enabled: true,
          installed: true,
          version: "test",
          status: "ready",
          auth: { status: "authenticated" },
          checkedAt: "2026-09-13T00:00:00.000Z",
          models: [
            {
              slug: "allowed-model",
              name: "Allowed Model",
              isCustom: false,
              capabilities: null,
            },
            {
              slug: "allowed-secret-legacy",
              name: "Allowed Secret Legacy",
              isCustom: false,
              capabilities: null,
            },
          ],
          slashCommands: [],
          skills: [],
        };
        const thread = yield* makeBoxThread;
        const b = yield* serveBox(thread, [prefixOverlapProvider], {
          providerModelPreferences: {
            [prefixOverlapProvider.instanceId]: {
              hiddenModels: ["allowed-secret-legacy"],
              modelOrder: [],
            },
          },
        });
        const offers = yield* SubscriptionRef.make<
          ReadonlyArray<ProviderContinuationRequests.ProviderContinuationRequest>
        >([]);
        const database = yield* SqlitePersistence.layerMemory.pipe(Layer.build);
        const a = yield* makeLaptop(database, offers);
        yield* linkTo(a.links, b, "full-access");
        yield* seedParent(a);
        yield* a.settings.updateSettings({
          orchestrationPrelaunchPolicy: {
            enabled: true,
            policyId: "prefix-overlap-pol",
            version: "1",
            onExpired: "fail_closed",
            rules: [
              {
                id: "deny-blocked-model",
                effect: "deny",
                reason: "Blocked model.",
                modelPatterns: ["blocked-model"],
              },
            ],
          },
        });
        const allowed = yield* a.call("delegate_task", {
          task: "Should succeed when only a substring-overlapping Antigravity model is hidden.",
          mode: "async",
          target: {
            environmentId: box.environmentId,
            providerInstanceId: prefixOverlapProvider.instanceId,
            model: "allowed-model",
          },
        });
        expect(allowed.isError, JSON.stringify(allowed.content)).toBe(false);
        expect(yield* Ref.get(thread.launched)).not.toBeNull();
      }),
    ).pipe(Effect.provide(NodeHttpServer.layerTest)),
);

it.effect(
  "remote delegation fails closed on older peers omitting model-identity metadata only for model-pattern rules",
  () =>
    Effect.scoped(
      Effect.gen(function* () {
        const legacyPeerProvider: ServerProvider = {
          instanceId: ProviderInstanceId.make("legacy-peer-seat"),
          driver: ProviderDriverKind.make("codex"),
          enabled: true,
          installed: true,
          version: "test",
          status: "ready",
          auth: { status: "authenticated" },
          checkedAt: "2026-09-13T00:00:00.000Z",
          models: [
            {
              slug: "canonical-visible",
              name: "Canonical Visible",
              aliases: ["legacy-alias"],
              isCustom: false,
              capabilities: null,
            },
          ],
          slashCommands: [],
          skills: [],
        };
        const stripIdentityMetadata = (
          capabilities: OrchestratorMcpCapabilitiesResult,
        ): OrchestratorMcpCapabilitiesResult => ({
          ...capabilities,
          providers: capabilities.providers.map((provider) => {
            const { catalogFiltered: _catalogFiltered, ...rest } = provider;
            return {
              ...rest,
              models: provider.models.map(({ aliases: _aliases, ...model }) => model),
            };
          }),
        });
        const thread = yield* makeBoxThread;
        const b = yield* serveBox(thread, [legacyPeerProvider]);
        const offers = yield* SubscriptionRef.make<
          ReadonlyArray<ProviderContinuationRequests.ProviderContinuationRequest>
        >([]);
        const database = yield* SqlitePersistence.layerMemory.pipe(Layer.build);
        const a = yield* makeLaptop(database, offers, undefined, Effect.void, (_input, next) =>
          next().pipe(Effect.map(stripIdentityMetadata)),
        );
        yield* linkTo(a.links, b, "full-access");
        yield* seedParent(a);

        // 1. Model-pattern rule fails closed when older peer omits catalogFiltered and aliases.
        yield* a.settings.updateSettings({
          orchestrationPrelaunchPolicy: {
            enabled: true,
            policyId: "older-peer-model-pol",
            version: "1",
            onExpired: "fail_closed",
            rules: [
              {
                id: "deny-legacy-alias",
                effect: "deny",
                reason: "Legacy alias blocked.",
                modelPatterns: ["legacy-alias"],
              },
            ],
          },
        });
        const denied = yield* a.call("delegate_task", {
          task: "Must fail closed without model-identity metadata.",
          mode: "async",
          target: {
            environmentId: box.environmentId,
            providerInstanceId: legacyPeerProvider.instanceId,
            model: "canonical-visible",
          },
        });
        expect(denied.isError).toBe(true);
        expect(JSON.stringify(denied.content)).toContain("capability_denied");
        expect(JSON.stringify(denied.content)).toContain("model-identity metadata");
        expect(yield* Ref.get(thread.launched)).toBeNull();

        // 2. Role-only rule with zero modelPatterns still succeeds against the older peer.
        yield* a.settings.updateSettings({
          orchestrationPrelaunchPolicy: {
            enabled: true,
            policyId: "older-peer-role-only-pol",
            version: "2",
            onExpired: "fail_closed",
            rules: [
              {
                id: "allow-implementation-only",
                effect: "allow_only",
                reason: "Implementation role permitted.",
                providerInstanceIds: [legacyPeerProvider.instanceId],
                roles: ["implementation"],
              },
            ],
          },
        });
        const allowed = yield* a.call("delegate_task", {
          task: "May proceed when policy has no modelPatterns.",
          role: "implementation",
          mode: "async",
          target: {
            environmentId: box.environmentId,
            providerInstanceId: legacyPeerProvider.instanceId,
            model: "canonical-visible",
          },
        });
        expect(allowed.isError, JSON.stringify(allowed.content)).toBe(false);
        expect(yield* Ref.get(thread.launched)).not.toBeNull();
      }),
    ).pipe(Effect.provide(NodeHttpServer.layerTest)),
);

it.effect(
  "remote delegation fails closed when a mixed-version rolling-upgrade search omits catalogFiltered",
  () =>
    Effect.scoped(
      Effect.gen(function* () {
        const rollingProvider: ServerProvider = {
          instanceId: ProviderInstanceId.make("rolling-search-seat"),
          driver: ProviderDriverKind.make("antigravity"),
          enabled: true,
          installed: true,
          version: "test",
          status: "ready",
          auth: { status: "authenticated" },
          checkedAt: "2026-09-13T00:00:00.000Z",
          models: [
            ...Array.from({ length: 9 }, (_, index) => ({
              slug: `listed-model-${index}`,
              name: `Listed ${index}`,
              isCustom: false,
              capabilities: null,
            })),
            {
              slug: "truncatedcanonical",
              name: "Truncated Canonical",
              aliases: ["rolling-alias"],
              isCustom: false,
              capabilities: null,
            },
          ],
          slashCommands: [],
          skills: [],
        };
        const thread = yield* makeBoxThread;
        const b = yield* serveBox(thread, [rollingProvider]);
        const offers = yield* SubscriptionRef.make<
          ReadonlyArray<ProviderContinuationRequests.ProviderContinuationRequest>
        >([]);
        const database = yield* SqlitePersistence.layerMemory.pipe(Layer.build);
        let sawInitial = false;
        let sawSearch = false;
        const a = yield* makeLaptop(database, offers, undefined, Effect.void, (input, next) =>
          next().pipe(
            Effect.map((capabilities) => {
              if (input.search === undefined) {
                sawInitial = true;
                const entry = capabilities.providers.find(
                  (provider) => provider.providerInstanceId === rollingProvider.instanceId,
                );
                expect(entry?.catalogFiltered).toBe(false);
                expect(entry?.omittedModels ?? 0).toBeGreaterThan(0);
                return capabilities;
              }
              sawSearch = true;
              return {
                ...capabilities,
                providers: capabilities.providers.map((provider) => {
                  const { catalogFiltered: _catalogFiltered, ...rest } = provider;
                  return {
                    ...rest,
                    models: provider.models.map(({ aliases: _aliases, ...model }) => model),
                  };
                }),
              };
            }),
          ),
        );
        yield* linkTo(a.links, b, "full-access");
        yield* seedParent(a);
        yield* a.settings.updateSettings({
          orchestrationPrelaunchPolicy: {
            enabled: true,
            policyId: "rolling-search-pol",
            version: "1",
            onExpired: "fail_closed",
            rules: [
              {
                id: "deny-rolling-alias",
                effect: "deny",
                reason: "Rolling alias blocked.",
                modelPatterns: ["rolling-alias"],
              },
            ],
          },
        });
        const denied = yield* a.call("delegate_task", {
          task: "Must fail closed when follow-up search omits catalogFiltered.",
          mode: "async",
          target: {
            environmentId: box.environmentId,
            providerInstanceId: rollingProvider.instanceId,
            model: "truncatedcanonical",
          },
        });
        expect(sawInitial).toBe(true);
        expect(sawSearch).toBe(true);
        expect(denied.isError).toBe(true);
        expect(JSON.stringify(denied.content)).toContain("capability_denied");
        expect(JSON.stringify(denied.content)).toContain("model-identity metadata");
        expect(yield* Ref.get(thread.launched)).toBeNull();
      }),
    ).pipe(Effect.provide(NodeHttpServer.layerTest)),
);

it.effect(
  "remote delegation fails closed when an Antigravity prefix search matches the slug but omits catalogFiltered",
  () =>
    Effect.scoped(
      Effect.gen(function* () {
        const rollingPrefixProvider: ServerProvider = {
          instanceId: ProviderInstanceId.make("rolling-prefix-seat"),
          driver: ProviderDriverKind.make("antigravity"),
          enabled: true,
          installed: true,
          version: "test",
          status: "ready",
          auth: { status: "authenticated" },
          checkedAt: "2026-09-13T00:00:00.000Z",
          models: [
            {
              slug: "family-v2-high",
              name: "Family V2 High",
              isCustom: false,
              capabilities: null,
            },
            ...Array.from({ length: 9 }, (_, index) => ({
              slug: `listed-model-${index}`,
              name: `Listed ${index}`,
              isCustom: false,
              capabilities: null,
            })),
            {
              slug: "family-v2",
              name: "Family V2",
              aliases: ["family-v2-alias"],
              isCustom: false,
              capabilities: null,
            },
          ],
          slashCommands: [],
          skills: [],
        };
        const thread = yield* makeBoxThread;
        const b = yield* serveBox(thread, [rollingPrefixProvider]);
        const offers = yield* SubscriptionRef.make<
          ReadonlyArray<ProviderContinuationRequests.ProviderContinuationRequest>
        >([]);
        const database = yield* SqlitePersistence.layerMemory.pipe(Layer.build);
        const searchQueries: Array<string> = [];
        const a = yield* makeLaptop(database, offers, undefined, Effect.void, (input, next) =>
          next().pipe(
            Effect.map((capabilities) => {
              if (input.search === undefined) {
                const entry = capabilities.providers.find(
                  (provider) => provider.providerInstanceId === rollingPrefixProvider.instanceId,
                );
                expect(entry?.catalogFiltered).toBe(false);
                expect(entry?.omittedModels ?? 0).toBeGreaterThan(0);
                expect(entry?.models.some((model) => model.id === "family-v2-high")).toBe(true);
                expect(entry?.models.some((model) => model.id === "family-v2")).toBe(false);
                return capabilities;
              }
              searchQueries.push(input.search);
              return {
                ...capabilities,
                providers: capabilities.providers.map((provider) => {
                  const { catalogFiltered: _catalogFiltered, ...rest } = provider;
                  return {
                    ...rest,
                    models: provider.models.map(({ aliases: _aliases, ...model }) => model),
                  };
                }),
              };
            }),
          ),
        );
        yield* linkTo(a.links, b, "full-access");
        yield* seedParent(a);
        yield* a.settings.updateSettings({
          orchestrationPrelaunchPolicy: {
            enabled: true,
            policyId: "rolling-prefix-pol",
            version: "1",
            onExpired: "fail_closed",
            rules: [
              {
                id: "deny-family-v2-alias",
                effect: "deny",
                reason: "Rolling prefix alias blocked.",
                modelPatterns: ["family-v2-alias"],
              },
            ],
          },
        });
        const denied = yield* a.call("delegate_task", {
          task: "Must fail closed when prefix search omits catalogFiltered.",
          mode: "async",
          target: {
            environmentId: box.environmentId,
            providerInstanceId: rollingPrefixProvider.instanceId,
            model: "family-v2-high",
          },
        });
        expect(searchQueries).toEqual(["family-v2"]);
        expect(denied.isError).toBe(true);
        expect(JSON.stringify(denied.content)).toContain("capability_denied");
        expect(JSON.stringify(denied.content)).toContain("model-identity metadata");
        expect(yield* Ref.get(thread.launched)).toBeNull();
      }),
    ).pipe(Effect.provide(NodeHttpServer.layerTest)),
);

it.effect(
  "remote delegation does not use a colliding local provider driver when remote capabilities omit the instance",
  () =>
    Effect.scoped(
      Effect.gen(function* () {
        const collidingInstanceId = ProviderInstanceId.make("shared-custom-seat");
        const localCollidingProvider: ServerProvider = {
          instanceId: collidingInstanceId,
          driver: ProviderDriverKind.make("codex"),
          enabled: true,
          installed: true,
          version: "test",
          status: "ready",
          auth: { status: "authenticated" },
          checkedAt: "2026-09-13T00:00:00.000Z",
          models: [
            {
              slug: "local-codex-model",
              name: "Local Codex Model",
              isCustom: false,
              capabilities: null,
            },
          ],
          slashCommands: [],
          skills: [],
        };
        const thread = yield* makeBoxThread;
        const b = yield* serveBox(thread, []);
        const offers = yield* SubscriptionRef.make<
          ReadonlyArray<ProviderContinuationRequests.ProviderContinuationRequest>
        >([]);
        const database = yield* SqlitePersistence.layerMemory.pipe(Layer.build);
        const a = yield* makeLaptop(database, offers, undefined, Effect.void, undefined, [
          localCollidingProvider,
        ]);
        yield* linkTo(a.links, b, "full-access");
        yield* seedParent(a);
        yield* a.settings.updateSettings({
          orchestrationPrelaunchPolicy: {
            enabled: true,
            policyId: "remote-colliding-seat-pol",
            version: "1",
            onExpired: "fail_closed",
            rules: [
              {
                id: "deny-antigravity-driver",
                effect: "deny",
                reason: "Antigravity driver is blocked.",
                drivers: [ProviderDriverKind.make("antigravity")],
              },
            ],
          },
        });
        const denied = yield* a.call("delegate_task", {
          task: "Must fail closed without using local codex collision.",
          mode: "async",
          target: {
            environmentId: box.environmentId,
            providerInstanceId: collidingInstanceId,
            model: "remote-model",
          },
        });
        expect(denied.isError).toBe(true);
        expect(JSON.stringify(denied.content)).toContain("capability_denied");
        expect(JSON.stringify(denied.content)).toContain("deny-antigravity-driver");
        expect(yield* Ref.get(thread.launched)).toBeNull();
      }),
    ).pipe(Effect.provide(NodeHttpServer.layerTest)),
);

it.effect(
  "remote delegation enforces custom reasoning option descriptors and fails closed when option role metadata is missing",
  () =>
    Effect.scoped(
      Effect.gen(function* () {
        const remoteSeatId = ProviderInstanceId.make("remote-custom-opt-seat");
        const remoteProvider: ServerProvider = {
          instanceId: remoteSeatId,
          driver: ProviderDriverKind.make("codex"),
          enabled: true,
          installed: true,
          version: "test",
          status: "ready",
          auth: { status: "authenticated" },
          checkedAt: "2026-09-13T00:00:00.000Z",
          models: [
            {
              slug: "base-model",
              name: "Base Model",
              isCustom: false,
              capabilities: {
                optionDescriptors: [
                  {
                    id: "depth_mode",
                    label: "Depth",
                    type: "select",
                    role: "reasoning",
                    options: [
                      { id: "low", label: "Low" },
                      { id: "high", label: "High" },
                    ],
                  },
                  {
                    id: "style_preset",
                    label: "Style",
                    type: "select",
                    options: [{ id: "high", label: "High" }],
                  },
                ],
              },
            },
          ],
          slashCommands: [],
          skills: [],
        };
        const thread = yield* makeBoxThread;
        const b = yield* serveBox(thread, [remoteProvider]);
        const offers = yield* SubscriptionRef.make<
          ReadonlyArray<ProviderContinuationRequests.ProviderContinuationRequest>
        >([]);
        const database = yield* SqlitePersistence.layerMemory.pipe(Layer.build);
        let stripOptionRoles = false;
        const a = yield* makeLaptop(database, offers, undefined, Effect.void, (_input, next) =>
          next().pipe(
            Effect.map((capabilities) =>
              stripOptionRoles
                ? {
                    ...capabilities,
                    providers: capabilities.providers.map((provider) => ({
                      ...provider,
                      models: provider.models.map((model) => ({
                        ...model,
                        ...(model.options === undefined
                          ? {}
                          : {
                              options: model.options.map(({ role: _role, ...option }) => option),
                            }),
                      })),
                    })),
                  }
                : capabilities,
            ),
          ),
        );
        yield* linkTo(a.links, b, "full-access");
        yield* seedParent(a);

        // 1. Custom reasoning option role enforces suffixed deny patterns on the source host.
        yield* a.settings.updateSettings({
          orchestrationPrelaunchPolicy: {
            enabled: true,
            policyId: "remote-custom-reasoning-pol",
            version: "1",
            onExpired: "fail_closed",
            rules: [
              {
                id: "deny-high-suffix",
                effect: "deny",
                reason: "High variants are blocked.",
                modelPatterns: ["*-high"],
              },
            ],
          },
        });
        const deniedByReasoningRole = yield* a.call("delegate_task", {
          task: "Must be blocked via custom reasoning option role.",
          mode: "async",
          target: {
            environmentId: box.environmentId,
            providerInstanceId: remoteSeatId,
            model: "base-model",
            options: [{ id: "depth_mode", value: "high" }],
          },
        });
        expect(deniedByReasoningRole.isError).toBe(true);
        expect(JSON.stringify(deniedByReasoningRole.content)).toContain("deny-high-suffix");
        expect(yield* Ref.get(thread.launched)).toBeNull();

        // 2. Known non-reasoning option (role: "none") is not falsely blocked.
        const allowedNonReasoning = yield* a.call("delegate_task", {
          task: "Known non-reasoning option should pass.",
          mode: "async",
          target: {
            environmentId: box.environmentId,
            providerInstanceId: remoteSeatId,
            model: "base-model",
            options: [{ id: "style_preset", value: "high" }],
          },
        });
        expect(allowedNonReasoning.isError).toBe(false);

        // 3. Missing option role metadata fails closed when a modelPatterns rule applies.
        stripOptionRoles = true;
        yield* Ref.set(thread.launched, null);
        const deniedMissingRole = yield* a.call("delegate_task", {
          task: "Missing option role must fail closed under modelPatterns.",
          mode: "async",
          target: {
            environmentId: box.environmentId,
            providerInstanceId: remoteSeatId,
            model: "base-model",
            options: [{ id: "depth_mode", value: "low" }],
          },
        });
        expect(deniedMissingRole.isError).toBe(true);
        expect(JSON.stringify(deniedMissingRole.content)).toContain("capability_denied");
        expect(JSON.stringify(deniedMissingRole.content)).toContain("reasoning-option metadata");
        expect(yield* Ref.get(thread.launched)).toBeNull();

        // 4. Missing option role metadata does not block when no modelPatterns rule applies.
        yield* a.settings.updateSettings({
          orchestrationPrelaunchPolicy: {
            enabled: true,
            policyId: "remote-custom-reasoning-pol",
            version: "2",
            onExpired: "fail_closed",
            rules: [],
          },
        });
        const allowedWithoutModelRules = yield* a.call("delegate_task", {
          task: "Allowed without applicable modelPatterns rules.",
          mode: "async",
          target: {
            environmentId: box.environmentId,
            providerInstanceId: remoteSeatId,
            model: "base-model",
            options: [{ id: "depth_mode", value: "low" }],
          },
        });
        expect(allowedWithoutModelRules.isError).toBe(false);
      }),
    ).pipe(Effect.provide(NodeHttpServer.layerTest)),
);

it.effect(
  "remote delegation fails closed when initial catalog and search report conflicting option roles",
  () =>
    Effect.scoped(
      Effect.gen(function* () {
        const remoteSeatId = ProviderInstanceId.make("remote-role-conflict-seat");
        const remoteProvider: ServerProvider = {
          instanceId: remoteSeatId,
          driver: ProviderDriverKind.make("codex"),
          enabled: true,
          installed: true,
          version: "test",
          status: "ready",
          auth: { status: "authenticated" },
          checkedAt: "2026-09-13T00:00:00.000Z",
          models: [
            {
              slug: "base-family",
              name: "Base Family",
              aliases: ["base-alias"],
              isCustom: false,
              capabilities: {
                optionDescriptors: [
                  {
                    id: "depth_mode",
                    label: "Depth",
                    type: "select",
                    role: "reasoning",
                    options: [{ id: "high", label: "High" }],
                  },
                ],
              },
            },
          ],
          slashCommands: [],
          skills: [],
        };
        const thread = yield* makeBoxThread;
        const b = yield* serveBox(thread, [remoteProvider]);
        const offers = yield* SubscriptionRef.make<
          ReadonlyArray<ProviderContinuationRequests.ProviderContinuationRequest>
        >([]);
        const database = yield* SqlitePersistence.layerMemory.pipe(Layer.build);
        let initialRole: "none" | "reasoning" = "none";
        let searchRole: "none" | "reasoning" = "reasoning";
        const a = yield* makeLaptop(database, offers, undefined, Effect.void, (input, next) =>
          next().pipe(
            Effect.map((capabilities) => {
              const isSearch = typeof input.search === "string" && input.search.length > 0;
              const role = isSearch ? searchRole : initialRole;
              return {
                ...capabilities,
                providers: capabilities.providers.map((provider) =>
                  provider.providerInstanceId !== remoteSeatId
                    ? provider
                    : {
                        ...provider,
                        omittedModels: isSearch ? 0 : 1,
                        catalogFiltered: !isSearch,
                        models: provider.models.map((model) => ({
                          ...model,
                          options: [
                            {
                              id: "depth_mode",
                              values: ["high"],
                              role,
                            },
                          ],
                        })),
                      },
                ),
              };
            }),
          ),
        );
        yield* linkTo(a.links, b, "full-access");
        yield* seedParent(a);
        yield* a.settings.updateSettings({
          orchestrationPrelaunchPolicy: {
            enabled: true,
            policyId: "remote-role-conflict-pol",
            version: "1",
            onExpired: "fail_closed",
            rules: [
              {
                id: "deny-high-suffix",
                effect: "deny",
                reason: "High variants are blocked.",
                modelPatterns: ["*-high"],
              },
            ],
          },
        });

        // Initial reports "none", search reports "reasoning" -> must fail closed.
        const conflictNoneThenReasoning = yield* a.call("delegate_task", {
          task: "Must fail closed on none-vs-reasoning conflict.",
          mode: "async",
          target: {
            environmentId: box.environmentId,
            providerInstanceId: remoteSeatId,
            model: "base-alias",
            options: [{ id: "depth_mode", value: "high" }],
          },
        });
        expect(conflictNoneThenReasoning.isError).toBe(true);
        expect(JSON.stringify(conflictNoneThenReasoning.content)).toContain("capability_denied");
        expect(JSON.stringify(conflictNoneThenReasoning.content)).toContain(
          "conflicting role metadata",
        );
        expect(yield* Ref.get(thread.launched)).toBeNull();

        // Vice versa: initial reports "reasoning", search reports "none" -> must fail closed.
        initialRole = "reasoning";
        searchRole = "none";
        const conflictReasoningThenNone = yield* a.call("delegate_task", {
          task: "Must fail closed on reasoning-vs-none conflict.",
          mode: "async",
          target: {
            environmentId: box.environmentId,
            providerInstanceId: remoteSeatId,
            model: "base-alias",
            options: [{ id: "depth_mode", value: "high" }],
          },
        });
        expect(conflictReasoningThenNone.isError).toBe(true);
        expect(JSON.stringify(conflictReasoningThenNone.content)).toContain("capability_denied");
        expect(JSON.stringify(conflictReasoningThenNone.content)).toContain(
          "conflicting role metadata",
        );
        expect(yield* Ref.get(thread.launched)).toBeNull();
      }),
    ).pipe(Effect.provide(NodeHttpServer.layerTest)),
);

it.effect(
  "remote delegation falls back to base family option descriptors for legacy antigravity variants",
  () =>
    Effect.scoped(
      Effect.gen(function* () {
        const remoteSeatId = ProviderInstanceId.make("remote-legacy-variant-seat");
        const remoteProvider: ServerProvider = {
          instanceId: remoteSeatId,
          driver: ProviderDriverKind.make("antigravity"),
          enabled: true,
          installed: true,
          version: "test",
          status: "ready",
          auth: { status: "authenticated" },
          checkedAt: "2026-09-13T00:00:00.000Z",
          models: [
            {
              slug: "family-base",
              name: "Family Base",
              isCustom: false,
              capabilities: {
                optionDescriptors: [
                  {
                    id: "depth_mode",
                    label: "Depth",
                    type: "select",
                    role: "reasoning",
                    options: [
                      { id: "low", label: "Low" },
                      { id: "high", label: "High" },
                    ],
                  },
                  {
                    id: "style_preset",
                    label: "Style",
                    type: "select",
                    options: [{ id: "high", label: "High" }],
                  },
                ],
              },
            },
            {
              slug: "family-base-legacy",
              name: "Family Base Legacy",
              isCustom: false,
              capabilities: null,
            },
          ],
          slashCommands: [],
          skills: [],
        };
        const thread = yield* makeBoxThread;
        const b = yield* serveBox(thread, [remoteProvider]);
        const offers = yield* SubscriptionRef.make<
          ReadonlyArray<ProviderContinuationRequests.ProviderContinuationRequest>
        >([]);
        const database = yield* SqlitePersistence.layerMemory.pipe(Layer.build);
        const a = yield* makeLaptop(database, offers);
        yield* linkTo(a.links, b, "full-access");
        yield* seedParent(a);
        yield* a.settings.updateSettings({
          orchestrationPrelaunchPolicy: {
            enabled: true,
            policyId: "remote-legacy-variant-pol",
            version: "1",
            onExpired: "fail_closed",
            rules: [
              {
                id: "deny-high-suffix",
                effect: "deny",
                reason: "High variants are blocked.",
                modelPatterns: ["*-high"],
              },
            ],
          },
        });

        // (a) Non-reasoning option role resolved from base family allows legacy variant.
        const allowedNonReasoning = yield* a.call("delegate_task", {
          task: "Allowed legacy variant with non-reasoning option from base family.",
          mode: "async",
          target: {
            environmentId: box.environmentId,
            providerInstanceId: remoteSeatId,
            model: "family-base-legacy",
            options: [{ id: "style_preset", value: "high" }],
          },
        });
        expect(allowedNonReasoning.isError).toBe(false);

        // (a) Reasoning option with non-denied value resolved from base family allows legacy variant.
        const allowedLowReasoning = yield* a.call("delegate_task", {
          task: "Allowed legacy variant with low reasoning option from base family.",
          mode: "async",
          target: {
            environmentId: box.environmentId,
            providerInstanceId: remoteSeatId,
            model: "family-base-legacy",
            options: [{ id: "depth_mode", value: "low" }],
          },
        });
        expect(allowedLowReasoning.isError).toBe(false);

        // (b) Deny rule matching synthesized -<suffix> alias denies legacy variant using base family descriptor.
        yield* Ref.set(thread.launched, null);
        const deniedHighReasoning = yield* a.call("delegate_task", {
          task: "Denied legacy variant with high reasoning option from base family.",
          mode: "async",
          target: {
            environmentId: box.environmentId,
            providerInstanceId: remoteSeatId,
            model: "family-base-legacy",
            options: [{ id: "depth_mode", value: "high" }],
          },
        });
        expect(deniedHighReasoning.isError).toBe(true);
        expect(JSON.stringify(deniedHighReasoning.content)).toContain("deny-high-suffix");
        expect(yield* Ref.get(thread.launched)).toBeNull();
      }),
    ).pipe(Effect.provide(NodeHttpServer.layerTest)),
);

it.effect(
  "remote delegation merges case-equivalent model entries with conflicting option roles regardless of order",
  () =>
    Effect.scoped(
      Effect.gen(function* () {
        const remoteSeatId = ProviderInstanceId.make("remote-case-order-conflict-seat");
        const remoteProvider: ServerProvider = {
          instanceId: remoteSeatId,
          driver: ProviderDriverKind.make("codex"),
          enabled: true,
          installed: true,
          version: "test",
          status: "ready",
          auth: { status: "authenticated" },
          checkedAt: "2026-09-13T00:00:00.000Z",
          models: [
            {
              slug: "Model-X",
              name: "Model X Primary",
              aliases: ["model-x-alias"],
              isCustom: false,
              capabilities: {
                optionDescriptors: [
                  {
                    id: "depth_mode",
                    label: "Depth",
                    type: "select",
                    role: "reasoning",
                    options: [{ id: "high", label: "High" }],
                  },
                ],
              },
            },
          ],
          slashCommands: [],
          skills: [],
        };
        const thread = yield* makeBoxThread;
        const b = yield* serveBox(thread, [remoteProvider]);
        const offers = yield* SubscriptionRef.make<
          ReadonlyArray<ProviderContinuationRequests.ProviderContinuationRequest>
        >([]);
        const database = yield* SqlitePersistence.layerMemory.pipe(Layer.build);
        let entryOrder: "ab" | "ba" = "ab";
        const a = yield* makeLaptop(database, offers, undefined, Effect.void, (input, next) =>
          next().pipe(
            Effect.map((capabilities) => {
              const isSearch = typeof input.search === "string" && input.search.length > 0;
              const entryA = {
                id: "Model-X",
                label: "Label Alpha",
                aliases: ["model-x-alias"],
                options: [{ id: "depth_mode", values: ["high"], role: "reasoning" as const }],
              };
              const entryB = {
                id: "model-x",
                label: "Label Beta",
                aliases: ["model-x-alias"],
                options: [{ id: "depth_mode", values: ["high"], role: "none" as const }],
              };
              const models =
                entryOrder === "ab"
                  ? isSearch
                    ? [entryB]
                    : [entryA]
                  : isSearch
                    ? [entryA]
                    : [entryB];
              return {
                ...capabilities,
                providers: capabilities.providers.map((provider) =>
                  provider.providerInstanceId !== remoteSeatId
                    ? provider
                    : {
                        ...provider,
                        omittedModels: isSearch ? 0 : 1,
                        catalogFiltered: !isSearch,
                        models,
                      },
                ),
              };
            }),
          ),
        );
        yield* linkTo(a.links, b, "full-access");
        yield* seedParent(a);
        yield* a.settings.updateSettings({
          orchestrationPrelaunchPolicy: {
            enabled: true,
            policyId: "remote-case-order-conflict-pol",
            version: "1",
            onExpired: "fail_closed",
            rules: [
              {
                id: "deny-high-suffix",
                effect: "deny",
                reason: "High variants are blocked.",
                modelPatterns: ["*-high"],
              },
            ],
          },
        });
        for (const order of ["ab", "ba"] as const) {
          entryOrder = order;
          const result = yield* a.call("delegate_task", {
            task: `Must fail closed in order ${order}.`,
            mode: "async",
            target: {
              environmentId: box.environmentId,
              providerInstanceId: remoteSeatId,
              model: "model-x-alias",
              options: [{ id: "depth_mode", value: "high" }],
            },
          });
          expect(result.isError).toBe(true);
          expect(JSON.stringify(result.content)).toContain("capability_denied");
          expect(JSON.stringify(result.content)).toContain("conflicting role metadata");
          expect(yield* Ref.get(thread.launched)).toBeNull();
        }
      }),
    ).pipe(Effect.provide(NodeHttpServer.layerTest)),
);

it.effect(
  "remote delegation checks full derived multi-part suffix for legacy antigravity variants and their aliases",
  () =>
    Effect.scoped(
      Effect.gen(function* () {
        const remoteSeatId = ProviderInstanceId.make("remote-multipart-suffix-seat");
        const remoteProvider: ServerProvider = {
          instanceId: remoteSeatId,
          driver: ProviderDriverKind.make("antigravity"),
          enabled: true,
          installed: true,
          version: "test",
          status: "ready",
          auth: { status: "authenticated" },
          checkedAt: "2026-09-13T00:00:00.000Z",
          models: [
            {
              slug: "family-a",
              name: "Family A",
              isCustom: false,
              capabilities: {
                optionDescriptors: [
                  {
                    id: "depth_mode",
                    label: "Depth",
                    type: "select",
                    role: "reasoning",
                    options: [
                      { id: "high", label: "High" },
                      { id: "very-high", label: "Very High" },
                    ],
                  },
                ],
              },
            },
            {
              slug: "family-a-very-high",
              name: "Family A Very High",
              aliases: ["family-a-max-alias"],
              isCustom: false,
              capabilities: null,
            },
          ],
          slashCommands: [],
          skills: [],
        };
        const thread = yield* makeBoxThread;
        const b = yield* serveBox(thread, [remoteProvider]);
        const offers = yield* SubscriptionRef.make<
          ReadonlyArray<ProviderContinuationRequests.ProviderContinuationRequest>
        >([]);
        const database = yield* SqlitePersistence.layerMemory.pipe(Layer.build);
        let conflictedValue: "very-high" | "high" = "very-high";
        const a = yield* makeLaptop(database, offers, undefined, Effect.void, (input, next) =>
          next().pipe(
            Effect.map((capabilities) => {
              const isSearch = typeof input.search === "string" && input.search.length > 0;
              const baseModelEntry = {
                id: "family-a",
                label: "Family A",
                options: [
                  {
                    id: "depth_mode",
                    values: [conflictedValue],
                    role: isSearch ? ("reasoning" as const) : ("none" as const),
                  },
                ],
              };
              const variantModelEntry = {
                id: "family-a-very-high",
                label: "Family A Very High",
                aliases: ["family-a-max-alias"],
              };
              const models =
                isSearch && input.search === "family-a"
                  ? [baseModelEntry]
                  : [baseModelEntry, variantModelEntry];
              return {
                ...capabilities,
                providers: capabilities.providers.map((provider) =>
                  provider.providerInstanceId !== remoteSeatId
                    ? provider
                    : {
                        ...provider,
                        omittedModels: isSearch ? 0 : 1,
                        catalogFiltered: !isSearch,
                        models,
                      },
                ),
              };
            }),
          ),
        );
        yield* linkTo(a.links, b, "full-access");
        yield* seedParent(a);
        yield* a.settings.updateSettings({
          orchestrationPrelaunchPolicy: {
            enabled: true,
            policyId: "remote-multipart-suffix-pol",
            version: "1",
            onExpired: "fail_closed",
            rules: [
              {
                id: "deny-unrelated",
                effect: "deny",
                reason: "Unrelated model is blocked.",
                modelPatterns: ["unrelated-model"],
              },
            ],
          },
        });
        for (const requestedModel of ["family-a-very-high", "family-a-max-alias"]) {
          const denied = yield* a.call("delegate_task", {
            task: `Must fail closed on multi-part suffix conflict for ${requestedModel}.`,
            mode: "async",
            target: {
              environmentId: box.environmentId,
              providerInstanceId: remoteSeatId,
              model: requestedModel,
            },
          });
          expect(denied.isError).toBe(true);
          expect(JSON.stringify(denied.content)).toContain("capability_denied");
          expect(JSON.stringify(denied.content)).toContain("conflicting role metadata");
          expect(yield* Ref.get(thread.launched)).toBeNull();
        }
        conflictedValue = "high";
        const allowedPartialMismatch = yield* a.call("delegate_task", {
          task: "Conflict on partial suffix high must not block family-a-very-high.",
          mode: "async",
          target: {
            environmentId: box.environmentId,
            providerInstanceId: remoteSeatId,
            model: "family-a-max-alias",
          },
        });
        expect(allowedPartialMismatch.isError).toBe(false);
      }),
    ).pipe(Effect.provide(NodeHttpServer.layerTest)),
);

it.effect(
  "remote delegation stops prefix lookup once the canonical legacy antigravity base family is confirmed",
  () =>
    Effect.scoped(
      Effect.gen(function* () {
        const remoteSeatId = ProviderInstanceId.make("remote-prefix-stop-seat");
        const remoteProvider: ServerProvider = {
          instanceId: remoteSeatId,
          driver: ProviderDriverKind.make("antigravity"),
          enabled: true,
          installed: true,
          version: "test",
          status: "ready",
          auth: { status: "authenticated" },
          checkedAt: "2026-09-13T00:00:00.000Z",
          models: [
            {
              slug: "family-a",
              name: "Family A",
              isCustom: false,
              capabilities: null,
            },
            {
              slug: "family-a-very-high",
              name: "Family A Very High",
              aliases: ["family-a-max-alias"],
              isCustom: false,
              capabilities: null,
            },
          ],
          slashCommands: [],
          skills: [],
        };
        const thread = yield* makeBoxThread;
        const b = yield* serveBox(thread, [remoteProvider]);
        const offers = yield* SubscriptionRef.make<
          ReadonlyArray<ProviderContinuationRequests.ProviderContinuationRequest>
        >([]);
        const database = yield* SqlitePersistence.layerMemory.pipe(Layer.build);
        const searches: Array<string> = [];
        const a = yield* makeLaptop(database, offers, undefined, Effect.void, (input, next) =>
          next().pipe(
            Effect.map((capabilities) => {
              const search =
                typeof input.search === "string" && input.search.length > 0
                  ? input.search
                  : undefined;
              if (search !== undefined) {
                searches.push(search);
              }
              const variantEntry = {
                id: "family-a-very-high",
                label: "Family A Very High",
                aliases: ["family-a-max-alias"],
              };
              const baseEntry = {
                id: "family-a",
                label: "Family A",
              };
              const isAliasPrefix = search === "family-a-max";
              const models =
                search === "family-a"
                  ? [baseEntry]
                  : search === "family-a-very"
                    ? []
                    : [variantEntry];
              return {
                ...capabilities,
                providers: capabilities.providers.map((provider) =>
                  provider.providerInstanceId !== remoteSeatId
                    ? provider
                    : {
                        ...provider,
                        omittedModels: search === undefined ? 1 : 0,
                        catalogFiltered: isAliasPrefix,
                        models,
                      },
                ),
              };
            }),
          ),
        );
        yield* linkTo(a.links, b, "full-access");
        yield* seedParent(a);
        yield* a.settings.updateSettings({
          orchestrationPrelaunchPolicy: {
            enabled: true,
            policyId: "remote-prefix-stop-pol",
            version: "1",
            onExpired: "fail_closed",
            rules: [
              {
                id: "deny-unrelated",
                effect: "deny",
                reason: "Unrelated model is blocked.",
                modelPatterns: ["unrelated-model"],
              },
            ],
          },
        });
        const allowed = yield* a.call("delegate_task", {
          task: "Stop prefix search once canonical legacy base family-a is confirmed.",
          mode: "async",
          target: {
            environmentId: box.environmentId,
            providerInstanceId: remoteSeatId,
            model: "family-a-max-alias",
          },
        });
        expect(allowed.isError).toBe(false);
        expect(searches).toContain("family-a-very");
        expect(searches).toContain("family-a");
        expect(searches).not.toContain("family-a-max");
      }),
    ).pipe(Effect.provide(NodeHttpServer.layerTest)),
);

it.effect(
  "remote delegation preserves merged display labels as policy candidates without hijacking advertised aliases in either catalog order",
  () =>
    Effect.scoped(
      Effect.gen(function* () {
        const remoteSeatId = ProviderInstanceId.make("remote-label-order-parity-seat");
        const remoteProvider: ServerProvider = {
          instanceId: remoteSeatId,
          driver: ProviderDriverKind.make("codex"),
          enabled: true,
          installed: true,
          version: "test",
          status: "ready",
          auth: { status: "authenticated" },
          checkedAt: "2026-09-13T00:00:00.000Z",
          models: [
            {
              slug: "Model-X",
              name: "Shared Label",
              aliases: ["x-alias"],
              isCustom: false,
              capabilities: null,
            },
            {
              slug: "model-y",
              name: "Model Y",
              aliases: ["Shared Label"],
              isCustom: false,
              capabilities: null,
            },
          ],
          slashCommands: [],
          skills: [],
        };
        const thread = yield* makeBoxThread;
        const b = yield* serveBox(thread, [remoteProvider]);
        const offers = yield* SubscriptionRef.make<
          ReadonlyArray<ProviderContinuationRequests.ProviderContinuationRequest>
        >([]);
        const database = yield* SqlitePersistence.layerMemory.pipe(Layer.build);
        let entryOrder: "ab" | "ba" = "ab";
        let splitSearch = false;
        let searchCalls = 0;
        const a = yield* makeLaptop(database, offers, undefined, Effect.void, (input, next) =>
          next().pipe(
            Effect.map((capabilities) => {
              const isSearch = typeof input.search === "string" && input.search.length > 0;
              if (isSearch) {
                searchCalls += 1;
              }
              const entryA = {
                id: "Model-X",
                label: "Shared Label",
                aliases: ["x-alias"],
              };
              const entryB = {
                id: "model-x",
                label: "Alt Label",
              };
              const modelY = {
                id: "model-y",
                label: "Model Y",
                aliases: ["Shared Label"],
              };
              const models = splitSearch
                ? entryOrder === "ab"
                  ? isSearch
                    ? [entryB, modelY]
                    : [entryA, modelY]
                  : isSearch
                    ? [entryA, modelY]
                    : [entryB, modelY]
                : entryOrder === "ab"
                  ? [entryA, entryB, modelY]
                  : [entryB, entryA, modelY];
              return {
                ...capabilities,
                providers: capabilities.providers.map((provider) =>
                  provider.providerInstanceId !== remoteSeatId
                    ? provider
                    : {
                        ...provider,
                        omittedModels: splitSearch && !isSearch ? 1 : 0,
                        catalogFiltered: false,
                        models,
                      },
                ),
              };
            }),
          ),
        );
        yield* linkTo(a.links, b, "full-access");
        yield* seedParent(a);

        const setDenyPattern = (ruleId: string, pattern: string) =>
          a.settings.updateSettings({
            orchestrationPrelaunchPolicy: {
              enabled: true,
              policyId: "remote-label-order-parity-pol",
              version: "1",
              onExpired: "fail_closed",
              rules: [
                {
                  id: ruleId,
                  effect: "deny",
                  reason: `Blocked by ${pattern}.`,
                  modelPatterns: [pattern],
                },
              ],
            },
          });

        splitSearch = false;
        for (const order of ["ab", "ba"] as const) {
          entryOrder = order;
          yield* setDenyPattern("deny-model-y", "model-y");
          const sharedDenied = yield* a.call("delegate_task", {
            task: `Shared Label must resolve to model-y in order ${order}.`,
            mode: "async",
            target: {
              environmentId: box.environmentId,
              providerInstanceId: remoteSeatId,
              model: "Shared Label",
            },
          });
          expect(sharedDenied.isError).toBe(true);
          expect(JSON.stringify(sharedDenied.content)).toContain("deny-model-y");
          expect(yield* Ref.get(thread.launched)).toBeNull();

          for (const requestedX of ["model-x", "Model-X"]) {
            for (const labelPattern of ["Alt Label", "Shared Label"]) {
              yield* setDenyPattern("deny-label", labelPattern);
              const xDenied = yield* a.call("delegate_task", {
                task: `${requestedX} must match ${labelPattern} in order ${order}.`,
                mode: "async",
                target: {
                  environmentId: box.environmentId,
                  providerInstanceId: remoteSeatId,
                  model: requestedX,
                },
              });
              expect(xDenied.isError).toBe(true);
              expect(JSON.stringify(xDenied.content)).toContain("deny-label");
              expect(yield* Ref.get(thread.launched)).toBeNull();
            }
          }
        }

        splitSearch = true;
        for (const order of ["ab", "ba"] as const) {
          entryOrder = order;
          const searchOnlyLabel = order === "ab" ? "Alt Label" : "Shared Label";
          searchCalls = 0;
          yield* setDenyPattern("deny-search-label", searchOnlyLabel);
          const searchLabelDenied = yield* a.call("delegate_task", {
            task: `Search-only secondary label ${searchOnlyLabel} must deny x-alias in order ${order}.`,
            mode: "async",
            target: {
              environmentId: box.environmentId,
              providerInstanceId: remoteSeatId,
              model: "x-alias",
            },
          });
          expect(searchCalls).toBeGreaterThan(0);
          expect(searchLabelDenied.isError).toBe(true);
          expect(JSON.stringify(searchLabelDenied.content)).toContain("deny-search-label");
          expect(yield* Ref.get(thread.launched)).toBeNull();

          searchCalls = 0;
          yield* setDenyPattern("deny-model-y", "model-y");
          const sharedSearchDenied = yield* a.call("delegate_task", {
            task: `Shared Label must stay on model-y during split search in order ${order}.`,
            mode: "async",
            target: {
              environmentId: box.environmentId,
              providerInstanceId: remoteSeatId,
              model: "Shared Label",
            },
          });
          expect(searchCalls).toBeGreaterThan(0);
          expect(sharedSearchDenied.isError).toBe(true);
          expect(JSON.stringify(sharedSearchDenied.content)).toContain("deny-model-y");
          expect(yield* Ref.get(thread.launched)).toBeNull();
        }

        splitSearch = false;
        for (const order of ["ab", "ba"] as const) {
          entryOrder = order;
          yield* setDenyPattern("deny-model-y", "model-y");
          const xAllowed = yield* a.call("delegate_task", {
            task: `Model-X must remain allowed when only model-y is denied in order ${order}.`,
            mode: "async",
            target: {
              environmentId: box.environmentId,
              providerInstanceId: remoteSeatId,
              model: "Model-X",
            },
          });
          expect(xAllowed.isError, JSON.stringify(xAllowed.content)).toBe(false);
        }

        splitSearch = true;
        for (const order of ["ab", "ba"] as const) {
          entryOrder = order;
          searchCalls = 0;
          yield* setDenyPattern("deny-model-y", "model-y");
          const xAliasAllowed = yield* a.call("delegate_task", {
            task: `x-alias must remain allowed during split search when only model-y is denied in order ${order}.`,
            mode: "async",
            target: {
              environmentId: box.environmentId,
              providerInstanceId: remoteSeatId,
              model: "x-alias",
            },
          });
          expect(searchCalls).toBeGreaterThan(0);
          expect(xAliasAllowed.isError, JSON.stringify(xAliasAllowed.content)).toBe(false);
        }
      }),
    ).pipe(Effect.provide(NodeHttpServer.layerTest)),
);
