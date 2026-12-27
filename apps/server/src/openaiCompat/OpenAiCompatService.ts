import { ProviderInstanceId, type ModelSelection } from "@t3tools/contracts";
import type {
  ChatCompletionGenerationResult,
  ChatCompletionGenerationInput,
} from "@t3tools/provider-core/server/textGeneration";
import { exhaustedUsageWindow } from "@t3tools/shared/usageLimits";
import * as Clock from "effect/Clock";
import * as Context from "effect/Context";
import * as Effect from "effect/Effect";
import * as FileSystem from "effect/FileSystem";
import * as Layer from "effect/Layer";
import * as Schema from "effect/Schema";
import * as Semaphore from "effect/Semaphore";
import * as SecureRandom from "effect/crypto/SecureRandom";
import { ProviderInstanceRegistry } from "../provider/ProviderInstanceRegistry.ts";
import { ServerSettingsService } from "../serverSettings.ts";
import { TextGeneration, supportsChat } from "../textGeneration/TextGeneration.ts";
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
  status: Schema.Literals([400, 404, 429, 502]),
  code: Schema.Literals([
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
    // Structured runners do not report token counts.
    usage: { prompt_tokens: 0, completion_tokens: 0, total_tokens: 0 },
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
      ...(includeUsage ? [{ ...base, choices: [], usage: value.usage }] : []),
    ]
      .map((chunk) => "data: " + JSON.stringify(chunk) + "\n\n")
      .join("") + "data: [DONE]\n\n"
  );
}
interface Candidate {
  selection: ModelSelection;
  owner: string;
  exhausted: boolean;
}
const modelId = (selection: ModelSelection) => selection.instanceId + "/" + selection.model;
const make = Effect.gen(function* () {
  const registry = yield* ProviderInstanceRegistry;
  const settings = yield* ServerSettingsService;
  const generators = yield* TextGenerators;
  const generation = yield* TextGeneration;
  const fs = yield* FileSystem.FileSystem;
  const limit = yield* Semaphore.make(4);
  const catalog = Effect.fn("OpenAiCompatService.catalog")(function* () {
    const config = yield* settings.getSettings.pipe(Effect.mapError(upstream));
    const models: Candidate[] = [];
    const now = yield* Clock.currentTimeMillis;
    for (const instance of yield* registry.listInstances) {
      if (
        !instance.textGeneration.generateChatCompletion ||
        Object.hasOwn(config.textGenerators, instance.instanceId)
      )
        continue;
      const snapshot = yield* instance.snapshot.getSnapshot;
      if (!supportsChat(snapshot)) continue;
      for (const { slug, supportsTextGeneration } of snapshot.models) {
        if (supportsTextGeneration !== false)
          models.push({
            selection: { instanceId: snapshot.instanceId, model: slug },
            owner: snapshot.driver,
            exhausted: !!exhaustedUsageWindow(snapshot, now, slug),
          });
      }
    }
    for (const [key, configEntry] of Object.entries(config.textGenerators)) {
      if (!configEntry.enabled) continue;
      const instanceId = ProviderInstanceId.make(key);
      const listing = yield* generators
        .listModels({ id: instanceId })
        .pipe(Effect.orElseSucceed(() => ({ models: [] })));
      for (const { id } of listing.models)
        models.push({
          selection: { instanceId, model: id },
          owner: configEntry.kind,
          exhausted: false,
        });
    }
    return { models, preferred: config.defaultModelSelection };
  });
  const listModels = Effect.fn("OpenAiCompatService.listModels")(function* () {
    const { models } = yield* catalog();
    return {
      object: "list",
      data: models
        .filter((m) => !m.exhausted)
        .map((m) => ({ id: modelId(m.selection), object: "model", created: 0, owned_by: m.owner })),
    };
  });
  const createChatCompletion = Effect.fn("OpenAiCompatService.createChatCompletion")(
    function* (input: unknown) {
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
      const { models, preferred } = yield* catalog();
      const available = models.filter((m) => !m.exhausted);
      const matches = models.filter((m) => m.selection.model === body.model);
      const usable = matches.filter((m) => !m.exhausted);
      const selected =
        body.model === "default" || body.model === "t3-default"
          ? (available.find((m) => preferred && modelId(m.selection) === modelId(preferred)) ??
            available[0] ??
            models[0])
          : (models.find((m) => modelId(m.selection) === body.model) ??
            (usable.length === 1 ? usable[0] : matches.length === 1 ? matches[0] : undefined));
      if (!selected)
        return yield* new ApiError({
          status: 404,
          code: "model_not_found",
          message: "Unknown or ambiguous model.",
        });
      if (selected.exhausted)
        return yield* new ApiError({
          status: 429,
          code: "rate_limit_exceeded",
          message: "Model usage limit reached.",
        });
      if (!generation.generateChatCompletion) return yield* upstream();
      const cwd = yield* fs
        .makeTempDirectoryScoped({ prefix: "t3-chat-" })
        .pipe(Effect.mapError(upstream));
      const args: ChatCompletionGenerationInput = {
        cwd,
        modelSelection: selected.selection,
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
    },
    Effect.scoped,
    limit.withPermits(1),
  );
  return { listModels, createChatCompletion };
});
export class OpenAiCompatService extends Context.Service<
  OpenAiCompatService,
  Effect.Success<typeof make>
>()("t3/openaiCompat/OpenAiCompatService") {}
export const layer = Layer.effect(OpenAiCompatService, make);
