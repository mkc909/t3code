import {
  type AuthSessionId,
  type AuthEnvironmentScope,
  type ModelSelection,
  type OpenAiCompatRolePolicy,
  AuthOpenAiCompatReadScope,
  AuthOpenAiCompatOperateScope,
} from "@t3tools/contracts";
import type {
  ChatCompletionGenerationResult,
  ChatCompletionGenerationInput,
} from "@t3tools/provider-core/server/textGeneration";

import * as Clock from "effect/Clock";
import * as Context from "effect/Context";
import * as Effect from "effect/Effect";
import * as FileSystem from "effect/FileSystem";
import * as Layer from "effect/Layer";
import * as Schema from "effect/Schema";
import * as Ref from "effect/Ref";
import * as SecureRandom from "effect/crypto/SecureRandom";
import { ProviderInstanceRegistry } from "../provider/ProviderInstanceRegistry.ts";
import { ServerSettingsService } from "../serverSettings.ts";
import { TextGeneration, supportsChat, chatQuotaStatus } from "../textGeneration/TextGeneration.ts";
import { TextGenerators } from "../textGeneration/TextGenerators.ts";

const name = Schema.String.check(Schema.isPattern(/^[a-zA-Z0-9_-]{1,64}$/));
const object = Schema.Record(Schema.String, Schema.Unknown);
const fn = Schema.Literal("function");
const content = Schema.Union([
  Schema.String,
  Schema.NonEmptyArray(
    Schema.Union([
      Schema.Struct({ type: Schema.Literal("text"), text: Schema.String }),
      Schema.Struct({
        type: Schema.Literal("image_url"),
        image_url: Schema.Struct({ url: Schema.NonEmptyString }),
      }),
    ]),
  ),
]);
const message = Schema.Struct({
  role: Schema.Literals(["user", "assistant", "system", "developer", "tool"]),
  name: Schema.optional(Schema.String),
  content: Schema.optional(Schema.NullOr(content)),
  tool_call_id: Schema.optional(Schema.NonEmptyString),
  tool_calls: Schema.optional(
    Schema.Array(
      Schema.Struct({
        id: Schema.NonEmptyString,
        type: fn,
        function: Schema.Struct({ name, arguments: Schema.String }),
      }),
    ),
  ),
});
const request = Schema.Struct({
  model: Schema.NonEmptyString,
  messages: Schema.NonEmptyArray(message),
  stream: Schema.optional(Schema.Boolean),
  stream_options: Schema.optional(
    Schema.Struct({ include_usage: Schema.optional(Schema.Boolean) }),
  ),
  tools: Schema.optional(
    Schema.Array(
      Schema.Struct({
        type: fn,
        function: Schema.Struct({
          name,
          description: Schema.optional(Schema.String),
          parameters: Schema.optional(object),
        }),
      }),
    ),
  ),
  tool_choice: Schema.optional(
    Schema.Union([
      Schema.Literals(["auto", "none", "required"]),
      Schema.Struct({ type: fn, function: Schema.Struct({ name }) }),
    ]),
  ),
  response_format: Schema.optional(
    Schema.Union([
      Schema.Struct({ type: Schema.Literals(["text", "json_object"]) }),
      Schema.Struct({
        type: Schema.Literal("json_schema"),
        json_schema: Schema.Struct({
          name,
          schema: object,
          strict: Schema.optional(Schema.Boolean),
        }),
      }),
    ]),
  ),
});
class ApiError extends Schema.TaggedError<ApiError>()("OpenAiCompatError", {
  status: Schema.Literals([400, 403, 404, 429, 502, 503]),
  code: Schema.Literals([
    "model_not_allowed",
    "quota_unknown",
    "endpoint_disabled",
    "insufficient_scope",
    "role_not_authorized",
    "origin_not_allowed",
    "invalid_request_error",
    "model_not_found",
    "rate_limit_exceeded",
    "provider_error",
  ]),
  message: Schema.String,
}) {}
const invalid = () =>
  new ApiError({
    status: 400,
    code: "invalid_request_error",
    message: "Invalid chat completion request.",
  });
const upstream = () =>
  new ApiError({ status: 502, code: "provider_error", message: "Chat provider failed." });
function prompt(messages: typeof request.Type.messages) {
  return JSON.stringify(
    messages.map((m) => ({
      ...m,
      content: Array.isArray(m.content)
        ? m.content
            .map((part) => (part.type === "text" ? part.text : "[Image omitted: text-only model]"))
            .join("\n")
        : m.content,
    })),
  );
}
function completion(model: string, created: number, result: ChatCompletionGenerationResult) {
  const tool_calls = result.toolCalls.map((call) => ({
    id: call.id,
    type: "function",
    function: { name: call.name, arguments: call.argumentsJson },
  }));
  return {
    id: "chatcmpl-" + SecureRandom.uuidV4Unsafe(),
    object: "chat.completion",
    created,
    model,
    choices: [
      {
        index: 0,
        message: {
          role: "assistant",
          content: result.content,
          ...(tool_calls.length ? { tool_calls } : {}),
        },
        finish_reason: result.finishReason,
      },
    ] as const,
    ...(result.usage
      ? {
          usage: {
            prompt_tokens: result.usage.promptTokens,
            completion_tokens: result.usage.completionTokens,
            total_tokens: result.usage.totalTokens,
          },
        }
      : {}),
  };
}
function formatChatCompletionSse(value: ReturnType<typeof completion>, includeUsage: boolean) {
  const {
    id,
    created,
    model,
    choices: [{ message, finish_reason }],
  } = value;
  const base = { id, created, model, object: "chat.completion.chunk" };
  const delta = {
    ...message,
    tool_calls: message.tool_calls?.map((call, index) => ({ ...call, index })),
  };
  return (
    [
      { ...base, choices: [{ index: 0, delta, finish_reason: null }] },
      { ...base, choices: [{ index: 0, delta: {}, finish_reason }] },
      ...(includeUsage && value.usage ? [{ ...base, choices: [], usage: value.usage }] : []),
    ]
      .map((chunk) => "data: " + JSON.stringify(chunk) + "\n\n")
      .join("") + "data: [DONE]\n\n"
  );
}
interface Caller {
  readonly sessionId: AuthSessionId;
  readonly subject: string;
  readonly scopes: ReadonlyArray<AuthEnvironmentScope>;
  readonly origin?: string;
}
const missing = () =>
  new ApiError({ status: 404, code: "model_not_found", message: "Unknown or ambiguous model." });
const limited = () =>
  new ApiError({ status: 429, code: "rate_limit_exceeded", message: "Request limit reached." });
const forbidden = (code: ApiError["code"]) =>
  new ApiError({ status: 403, code, message: "Request is not authorized." });
const allowedModels = (role: OpenAiCompatRolePolicy) =>
  role.allowedProviders.flatMap(({ instanceId, models }) =>
    models.map((model) => ({ instanceId, model })),
  );
interface Candidate {
  selection: ModelSelection;
  owner: string;
  quota: ReturnType<typeof chatQuotaStatus>;
}
const modelId = (selection: ModelSelection) => selection.instanceId + "/" + selection.model;
const make = Effect.gen(function* () {
  const registry = yield* ProviderInstanceRegistry;
  const settings = yield* ServerSettingsService;
  const generators = yield* TextGenerators;
  const generation = yield* TextGeneration;
  const fs = yield* FileSystem.FileSystem;
  const active = yield* Ref.make(0);
  const policy = settings.getSettings.pipe(
    Effect.map((c) => c.openAiCompat),
    Effect.mapError(upstream),
  );
  const authorize = Effect.fn("OpenAiCompatService.authorize")(function* (
    caller: Caller,
    read: boolean,
  ) {
    const config = yield* policy;
    if (!config.enabled) return yield* forbidden("endpoint_disabled");
    if (!caller.scopes.includes(read ? AuthOpenAiCompatReadScope : AuthOpenAiCompatOperateScope))
      return yield* forbidden("insufficient_scope");
    const role = Object.hasOwn(config.roles, caller.subject)
      ? config.roles[caller.subject]
      : undefined;
    if (!role) return yield* forbidden("role_not_authorized");
    if (
      caller.origin !== undefined &&
      (caller.origin === "*" ||
        !(role.allowedOrigins ?? config.allowedOrigins).includes(caller.origin))
    )
      return yield* forbidden("origin_not_allowed");
    return { role, max: config.maxConcurrentRequests };
  });
  const catalog = Effect.fn("OpenAiCompatService.catalog")(function* (
    role: OpenAiCompatRolePolicy,
    allowed: ReadonlyArray<ModelSelection> = allowedModels(role),
  ) {
    const config = yield* settings.getSettings.pipe(Effect.mapError(upstream));
    const models: Candidate[] = [];
    const now = yield* Clock.currentTimeMillis;
    for (const instanceId of new Set(allowed.map((s) => s.instanceId))) {
      const selections = allowed.filter((s) => s.instanceId === instanceId);
      if (Object.hasOwn(config.textGenerators, instanceId)) {
        const entry = config.textGenerators[instanceId];
        if (!role.allowTextGenerators || !entry?.enabled) continue;
        if (role.requireKnownQuota) {
          for (const selection of selections)
            models.push({ selection, owner: entry.kind, quota: "unknown" });
          continue;
        }
        const listing = yield* generators
          .listModels({ id: instanceId })
          .pipe(Effect.orElseSucceed(() => ({ models: [] })));
        for (const selection of selections)
          if (listing.models.some((m) => m.id === selection.model))
            models.push({ selection, owner: entry.kind, quota: "unknown" });
        continue;
      }
      const instance = yield* registry.getInstance(instanceId);
      if (!instance?.textGeneration.generateChatCompletion) continue;
      const snapshot = yield* instance.snapshot.getSnapshot;
      if (snapshot.instanceId !== instanceId || !supportsChat(snapshot)) continue;
      for (const selection of selections)
        if (
          snapshot.models.some(
            (m) => m.slug === selection.model && m.supportsTextGeneration !== false,
          )
        )
          models.push({
            selection,
            owner: snapshot.driver,
            quota: chatQuotaStatus(snapshot, now, selection.model),
          });
    }
    return models;
  });
  const listModels = Effect.fn("OpenAiCompatService.listModels")(function* (caller: Caller) {
    const { role } = yield* authorize(caller, true);
    const models = yield* catalog(role);
    return {
      object: "list",
      data: models
        .filter(
          (m) => m.quota === "available" || (!role.requireKnownQuota && m.quota === "unknown"),
        )
        .map((m) => ({ id: modelId(m.selection), object: "model", created: 0, owned_by: m.owner })),
    };
  });
  const generate = Effect.fn("OpenAiCompatService.generate")(function* (
    role: OpenAiCompatRolePolicy,
    input: unknown,
  ) {
    const body = yield* Schema.decodeUnknownEffect(request)(input).pipe(Effect.mapError(invalid));
    const tools = body.tools?.map((tool) => tool.function) ?? [];
    const choice =
      typeof body.tool_choice === "object"
        ? body.tool_choice.function
        : (body.tool_choice ?? "auto");
    if (
      (choice === "required" && !tools.length) ||
      (typeof choice === "object" && !tools.some((t) => t.name === choice.name)) ||
      new Set(tools.map((t) => t.name)).size !== tools.length ||
      body.messages.some(
        (m) =>
          (m.role === "tool" && !m.tool_call_id) ||
          (m.role !== "assistant" && m.tool_calls !== undefined) ||
          (m.content == null && !m.tool_calls?.length),
      )
    )
      return yield* invalid();
    const allowed = allowedModels(role);
    const isDefault = body.model === "default" || body.model === "t3-default";
    if (isDefault && !role.defaultModelSelection) return yield* missing();
    const candidates =
      isDefault && role.defaultModelSelection
        ? [role.defaultModelSelection, ...role.fallbackModelSelections].filter((s) =>
            allowed.some((a) => a.instanceId === s.instanceId && a.model === s.model),
          )
        : allowed.filter((s) =>
            body.model.includes("/") ? modelId(s) === body.model : s.model === body.model,
          );
    if (!candidates.length) return yield* forbidden("model_not_allowed");
    if (!isDefault && candidates.length !== 1) return yield* missing();
    const models = yield* catalog(role, candidates);
    const matches = candidates.map((s) => ({
      selection: s,
      quota: models.find(
        (m) => m.selection.instanceId === s.instanceId && m.selection.model === s.model,
      )?.quota,
    }));
    const selected = matches.find(
      (m) => m.quota === "available" || (!role.requireKnownQuota && m.quota === "unknown"),
    );
    if (!selected) {
      if (matches.every((m) => m.quota === "exhausted")) return yield* limited();
      if (matches.some((m) => m.quota === "unknown"))
        return yield* new ApiError({
          status: 503,
          code: "quota_unknown",
          message: "Model quota status is unknown.",
        });
      return yield* missing();
    }
    if (!generation.generateChatCompletion) return yield* upstream();
    const cwd = yield* fs
      .makeTempDirectoryScoped({ prefix: "t3-chat-" })
      .pipe(Effect.mapError(upstream));
    const args: ChatCompletionGenerationInput = {
      cwd,
      modelSelection: selected.selection,
      allowTextGenerators: role.allowTextGenerators,
      requireKnownQuota: role.requireKnownQuota,
      prompt: prompt(body.messages),
      tools,
      toolChoice: choice,
      responseFormat: body.response_format,
    };
    const result = yield* generation.generateChatCompletion(args).pipe(Effect.mapError(upstream));
    const value = completion(
      modelId(selected.selection),
      Math.floor((yield* Clock.currentTimeMillis) / 1000),
      result,
    );
    return body.stream
      ? formatChatCompletionSse(value, body.stream_options?.include_usage === true)
      : value;
  }, Effect.scoped);
  const createChatCompletion = Effect.fn("OpenAiCompatService.createChatCompletion")(function* (
    caller: Caller,
    input: unknown,
  ) {
    const { role, max } = yield* authorize(caller, false);
    return yield* Effect.acquireUseRelease(
      Ref.modify(active, (n) => (n >= max ? [false, n] : [true, n + 1])),
      (acquired) => (acquired ? generate(role, input) : Effect.fail(limited())),
      (acquired) => (acquired ? Ref.update(active, (n) => n - 1) : Effect.void),
    );
  });
  return { policy, authorize, listModels, createChatCompletion };
});
export class OpenAiCompatService extends Context.Service<
  OpenAiCompatService,
  Effect.Success<typeof make>
>()("t3/openaiCompat/OpenAiCompatService") {}
export const layer = Layer.effect(OpenAiCompatService, make);
