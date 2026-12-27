import * as NodeServices from "@effect/platform-node/NodeServices";
import {
  AuthOpenAiCompatReadScope,
  AuthOpenAiCompatOperateScope,
  type OpenAiCompatRolePolicy,
  requiredScopesForServerSettingsPatch,
  AuthAccessWriteScope,
  AuthProvidersManageScope,
  AuthOrchestrationOperateScope,
  AuthOrchestrationReadScope,
  AuthSessionId,
  DEFAULT_SERVER_SETTINGS,
  ProviderDriverKind,
  ProviderInstanceId,
  type ServerProvider,
} from "@t3tools/contracts";
import type { ProviderInstance } from "@t3tools/provider-core/server/driver";
import {
  fromRunner,
  decodeJsonReply,
} from "@t3tools/provider-core/server/textGenerationOperations";
import * as Effect from "effect/Effect";
import * as Layer from "effect/Layer";
import { HttpRouter } from "effect/http";
import { expect, it } from "vite-plus/test";
import { EnvironmentAuth, ServerAuthInvalidCredentialError } from "../auth/EnvironmentAuth.ts";
import { ProviderInstanceRegistry } from "../provider/ProviderInstanceRegistry.ts";
import * as Gate from "../provider/ProviderInstallationGate.ts";
import { ServerSettingsService } from "../serverSettings.ts";
import { SourceControlProviderRegistry } from "../sourceControl/SourceControlProviderRegistry.ts";
import { TextGenerators } from "../textGeneration/TextGenerators.ts";
import * as Generation from "../textGeneration/TextGeneration.ts";
import * as Http from "./OpenAiCompatHttp.ts";
import * as Service from "./OpenAiCompatService.ts";

const origin = "chrome-extension://imbddededgmcgfhfpcjmijokokekbkal";
const body = { model: "m", messages: [{ role: "user", content: "Hello" }] };
const tool = { type: "function", function: { name: "click" } };
const setup = (
  policy: Partial<OpenAiCompatRolePolicy> = {},
  enabled = true,
  requestOrigin: string | null = origin,
  options: { snapshot?: Partial<ServerProvider>; usage?: boolean; wait?: () => Promise<void> } = {},
) => {
  const instanceId = ProviderInstanceId.make("pi");
  const driver = ProviderDriverKind.make("pi");
  const checkedAt = "1970-01-01T00:00:00Z";
  const snapshot: ServerProvider = {
    instanceId,
    driver,
    enabled: true,
    installed: true,
    status: "ready",
    auth: { status: "authenticated" },
    version: null,
    checkedAt,
    models: ["m", "blocked", "spent"].map((slug) => ({
      slug,
      name: slug,
      isCustom: false,
      capabilities: null,
      supportsTextGeneration: slug !== "blocked",
    })),
    slashCommands: [],
    skills: [],
    usageLimits: {
      checkedAt,
      windows: [
        { id: "live", kind: "session", label: "Live", modelIds: ["m"], usedPercent: 10 },
        { id: "session", kind: "session", label: "Session", modelIds: ["spent"], usedPercent: 100 },
      ],
    },
    ...options.snapshot,
  };
  const fixture = fromRunner("Fixture", (req) => {
    expect(req.prompt).not.toContain("private-image");
    if (req.prompt.includes("broken-reply")) return decodeJsonReply(req, "Fixture", "{}");
    return decodeJsonReply(
      req,
      "Fixture",
      req.prompt.includes('"name":"click"')
        ? '{"content":null,"toolCalls":[{"name":"click","argumentsJson":"{}"}]}'
        : '{"content":"Hello","toolCalls":[]}',
    );
  });
  const instance: ProviderInstance = {
    instanceId,
    driverKind: driver,
    continuationIdentity: { driverKind: driver, continuationKey: instanceId },
    displayName: undefined,
    enabled: true,
    snapshot: { getSnapshot: Effect.succeed(snapshot) } as ProviderInstance["snapshot"],
    orchestrationAdapter: {} as ProviderInstance["orchestrationAdapter"],
    textGeneration: {
      ...fixture,
      generateChatCompletion: (input) =>
        Effect.gen(function* () {
          if (options.wait) yield* Effect.promise(options.wait);
          const result = yield* fixture.generateChatCompletion!(input);
          return options.usage
            ? { ...result, usage: { promptTokens: 2, completionTokens: 3, totalTokens: 5 } }
            : result;
        }),
    },
  };
  const dependencies = Layer.mergeAll(
    NodeServices.layer,
    Gate.layer,
    Layer.mock(SourceControlProviderRegistry)({ resolveLink: () => Effect.die("unused") }),
    Layer.mock(ProviderInstanceRegistry)({
      listInstances: Effect.succeed([instance]),
      getInstance: (id) =>
        Effect.succeed(
          id === "second"
            ? {
                ...instance,
                instanceId: id,
                snapshot: {
                  ...instance.snapshot,
                  getSnapshot: Effect.succeed({
                    ...snapshot,
                    instanceId: id,
                    usageLimits: {
                      checkedAt,
                      windows: [
                        { id: "all", kind: "session" as const, label: "All", usedPercent: 100 },
                      ],
                    },
                  }),
                },
              }
            : instance,
        ),
    }),
    Layer.mock(ServerSettingsService)({
      getSettings: Effect.succeed({
        ...DEFAULT_SERVER_SETTINGS,
        openAiCompat: {
          enabled,
          allowedOrigins: [origin],
          maxConcurrentRequests: 1,
          roles: {
            second: {
              allowedProviders: [{ instanceId, models: ["spent"] as const }],
              defaultModelSelection: null,
              fallbackModelSelections: [],
              allowTextGenerators: false,
              requireKnownQuota: true,
            },
            test: {
              allowedProviders: [
                { instanceId, models: ["m", "blocked", "spent"] as const },
                { instanceId: ProviderInstanceId.make("custom"), models: ["local"] as const },
              ],
              defaultModelSelection: { instanceId, model: "m" },
              fallbackModelSelections: [],
              allowTextGenerators: false,
              requireKnownQuota: true,
              ...policy,
            },
          },
        },
        textGenerators: {
          custom: {
            enabled: true,
            kind: "openaiCompatible" as const,
            apiKey: "",
            baseUrl: "https://example.org",
          },
        },
      }),
    }),
    Layer.mock(TextGenerators)({
      runner: (id) =>
        Effect.succeed(
          id === "custom"
            ? (req) => decodeJsonReply(req, "Fixture", '{"content":"custom","toolCalls":[]}')
            : undefined,
        ),
      listModels: () => Effect.succeed({ models: [{ id: "local", name: "Local" }] }),
    }),
  );
  const routes = Http.layer.pipe(
    Layer.provide(Service.layer),
    Layer.provide(Layer.effect(Generation.TextGeneration, Generation.make)),
    Layer.provide(dependencies),
    Layer.provideMerge(
      Layer.mock(EnvironmentAuth)({
        authenticateHttpRequest: (req) => {
          if (req.cookies.session || req.headers.authorization === "Bearer invalid")
            return Effect.fail(new ServerAuthInvalidCredentialError({}));
          return Effect.succeed({
            sessionId: AuthSessionId.make("fixture"),
            subject: req.headers.authorization?.startsWith("Bearer second")
              ? "second"
              : req.headers.authorization === "Bearer other"
                ? "other"
                : "test",
            method: "bearer-access-token" as const,
            scopes:
              req.headers.authorization === "Bearer broad"
                ? [AuthOrchestrationOperateScope, AuthOrchestrationReadScope]
                : [
                    req.headers.authorization?.endsWith("read")
                      ? AuthOpenAiCompatReadScope
                      : AuthOpenAiCompatOperateScope,
                  ],
          });
        },
      }),
    ),
  );
  const { handler, dispose } = HttpRouter.toWebHandler(routes, { disableLogger: true });
  const send = (
    payload?: unknown,
    token = "operate",
    method = payload === undefined ? "GET" : "POST",
  ) =>
    handler(
      new Request(
        "http://localhost/v1/" + (payload === undefined ? "models" : "chat/completions"),
        {
          method,
          headers: {
            ...(requestOrigin ? { origin: requestOrigin } : {}),
            cookie: "session=ignored",
            "content-type": "application/json",
            ...(token ? { authorization: "Bearer " + token } : {}),
          },
          ...(method === "POST" ? { body: JSON.stringify(payload) } : {}),
        },
      ),
    );
  return { send, [Symbol.asyncDispose]: dispose };
};
it("requires a bearer session and route scope even with cookies", async () => {
  await using app = setup();
  for (const [token, status, code] of [
    ["", 401, "invalid_api_key"],
    ["invalid", 401, "invalid_api_key"],
    ["broad", 403, "insufficient_scope"],
    ["other", 403, "role_not_authorized"],
    ["read", 403, "insufficient_scope"],
  ] as const) {
    const response = await app.send(body, token);
    expect(response.status).toBe(status);
    expect(response.headers.get("access-control-allow-origin")).toBe(origin);
    expect(await response.json()).toMatchObject({ error: { code, param: null } });
  }
});
it("allows extension preflight without credentials", async () => {
  await using app = setup();
  for (const payload of [undefined, body]) {
    const response = await app.send(payload, "", "OPTIONS");
    expect(response.status).toBe(204);
    expect(response.headers.get("access-control-allow-origin")).toBe(origin);
    expect(response.headers.get("vary")).toBe("Origin");
    expect(response.headers.get("access-control-allow-headers")).toContain("authorization");
    expect(response.headers.has("access-control-allow-credentials")).toBe(false);
  }
});
it("lists only available models and distinguishes exhausted and unknown selections", async () => {
  await using app = setup();
  expect(await (await app.send(undefined, "read")).json()).toMatchObject({
    data: [{ id: "pi/m" }],
  });
  for (const [model, status] of [
    ["missing", 403],
    ["blocked", 404],
    ["pi/spent", 429],
  ] as const) {
    const response = await app.send({ ...body, model });
    expect(response.status).toBe(status);
    expect(await response.json()).toMatchObject({
      error: {
        type:
          status === 403
            ? "permission_error"
            : status === 429
              ? "rate_limit_error"
              : "invalid_request_error",
      },
    });
  }
  for (const payload of [
    {},
    { ...body, messages: [] },
    { ...body, tools: [{}] },
    { ...body, tool_choice: tool },
  ])
    expect((await app.send(payload)).status).toBe(400);
});
it("rejects oversized chat requests", async () => {
  await using app = setup();
  const response = await app.send({
    ...body,
    messages: [{ role: "user", content: "x".repeat(4 * 1024 * 1024) }],
  });
  expect(response.status).toBe(413);
  expect(response.headers.get("access-control-allow-origin")).toBe(origin);
  expect(await response.json()).toEqual({
    error: {
      code: "request_too_large",
      type: "invalid_request_error",
      message: "Request body exceeds limit.",
      param: null,
    },
  });
});
it("maps provider failures without exposing the prompt", async () => {
  await using app = setup();
  const response = await app.send({
    ...body,
    messages: [{ role: "user", content: "broken-reply" }],
  });
  expect(response.status).toBe(502);
  expect(await response.json()).toEqual({
    error: {
      type: "server_error",
      code: "provider_error",
      param: null,
      message: "Chat provider failed.",
    },
  });
});
it.each([false, true])("returns JSON and SSE with tool calling = %s", async (useTools) => {
  await using app = setup();
  const payload = {
    ...body,
    model: useTools ? "pi/m" : "default",
    messages: [
      {
        role: "user",
        content: [{ type: "image_url", image_url: { url: "data:image/png;base64,private-image" } }],
      },
    ],
    ...(useTools ? { tools: [tool], tool_choice: tool } : {}),
  };
  const message = useTools
    ? {
        role: "assistant",
        tool_calls: [
          {
            id: expect.stringMatching(/^call_/),
            type: "function",
            function: { name: "click", arguments: "{}" },
          },
        ],
      }
    : { role: "assistant", content: "Hello" };
  const finish_reason = useTools ? "tool_calls" : "stop";
  expect(await (await app.send(payload)).json()).toMatchObject({
    object: "chat.completion",
    model: "pi/m",
    choices: [{ message, finish_reason }],
  });
  for (const include_usage of [true, false]) {
    const response = await app.send({
      ...payload,
      stream: true,
      stream_options: { include_usage },
    });
    expect(response.headers.get("cache-control")).toBe("no-cache");
    expect(response.headers.get("content-type")).toContain("text/event-stream");
    const parts = (await response.text()).split("\n\n");
    expect(parts.splice(-2)).toEqual(["data: [DONE]", ""]);
    const chunks = parts.map((part) => JSON.parse(part.slice(6)));
    expect(chunks).toHaveLength(2);
    expect(chunks[0]).toMatchObject({
      object: "chat.completion.chunk",
      choices: [{ delta: message, finish_reason: null }],
    });
    if (useTools) expect(chunks[0].choices[0].delta.tool_calls[0].index).toBe(0);
    expect(chunks[1]).toMatchObject({ choices: [{ delta: {}, finish_reason }] });
    expect(chunks.every((chunk) => !("usage" in chunk))).toBe(true);
  }
});

it("requires both settings grants", () => {
  expect(
    requiredScopesForServerSettingsPatch({ openAiCompat: DEFAULT_SERVER_SETTINGS.openAiCompat }),
  ).toEqual([AuthProvidersManageScope, AuthAccessWriteScope]);
});
it("checks origin, endpoint and scope independently", async () => {
  await using denied = setup({}, true, "https://denied.example");
  for (const [payload, method] of [
    [undefined, "OPTIONS"],
    [undefined, "GET"],
    [body, "POST"],
  ] as const) {
    const r = await denied.send(payload, payload ? "operate" : "read", method);
    expect(r.status).toBe(403);
    expect(r.headers.has("access-control-allow-origin")).toBe(false);
    expect(await r.json()).toMatchObject({ error: { code: "origin_not_allowed" } });
  }
  await using disabled = setup({}, false);
  expect(await (await disabled.send(body)).json()).toMatchObject({
    error: { code: "endpoint_disabled" },
  });
  await using app = setup({}, true, null);
  expect((await app.send(undefined, "broad")).status).toBe(403);
  const r = await app.send(body);
  expect(r.status).toBe(200);
  expect(r.headers.has("access-control-allow-origin")).toBe(false);
  expect(await r.json()).not.toHaveProperty("usage");
});
it("uses only configured defaults and approved routes", async () => {
  const instanceId = ProviderInstanceId.make("pi");
  await using app = setup({ defaultModelSelection: null });
  expect((await app.send({ ...body, model: "default" })).status).toBe(404);
  expect((await app.send({ ...body, model: "custom/local" })).status).toBe(404);
  await using custom = setup({ allowTextGenerators: true });
  expect((await custom.send({ ...body, model: "custom/local" })).status).toBe(503);
  await using forbidden = setup({ defaultModelSelection: { instanceId, model: "other" } });
  expect((await forbidden.send({ ...body, model: "default" })).status).toBe(403);
  await using fallback = setup({
    defaultModelSelection: { instanceId, model: "spent" },
    fallbackModelSelections: [{ instanceId, model: "m" }],
  });
  expect((await fallback.send({ ...body, model: "t3-default" })).status).toBe(200);
  await using ambiguous = setup({
    allowedProviders: [
      { instanceId, models: ["m"] },
      { instanceId: ProviderInstanceId.make("second"), models: ["m"] },
    ],
  });
  expect((await ambiguous.send(body)).status).toBe(404);
});

it("keeps caller catalogs separate and respects narrower role origins", async () => {
  await using app = setup({ allowedOrigins: [] });
  expect((await app.send(undefined, "read")).status).toBe(403);
  expect(await (await app.send(undefined, "second-read")).json()).toMatchObject({ data: [] });
  expect((await app.send(body, "second")).status).toBe(403);
  await using custom = setup({ allowTextGenerators: true, requireKnownQuota: false });
  expect((await custom.send({ ...body, model: "custom/local" })).status).toBe(200);
  expect(await (await custom.send(undefined, "read")).json()).toMatchObject({
    data: [{ id: "pi/m" }, { id: "custom/local" }],
  });
});
const checkedAt = "1970-01-01T00:00:00Z";
const window = { id: "live", kind: "session", label: "Live", usedPercent: 5 } as const;
it.each([
  undefined,
  { checkedAt, windows: [] },
  { checkedAt, windows: [], zeroSpendCap: true },
  { checkedAt, windows: [window], unavailable: { reason: "probeFailed" as const } },
  { checkedAt, windows: [window], unavailable: { reason: "unsupported" as const } },
  { checkedAt, windows: [window, { ...window, resetsAt: checkedAt }] },
  { checkedAt, windows: [{ ...window, usedPercent: NaN }] },
  { checkedAt, windows: [{ ...window, modelIds: ["other"] }] },
])("rejects unknown quota %#", async (usageLimits) => {
  await using app = setup({}, true, origin, { snapshot: { usageLimits } });
  const r = await app.send(body);
  expect(r.status).toBe(503);
  expect(await r.json()).toMatchObject({ error: { type: "server_error", code: "quota_unknown" } });
});
it.each(["cursor", "grok", "acp-registry", "antigravity", "future"])(
  "rejects nonisolated %s",
  async (name) => {
    await using app = setup({}, true, origin, {
      snapshot: { driver: ProviderDriverKind.make(name) },
    });
    expect((await app.send(body)).status).toBe(404);
  },
);
it("returns reported usage exactly", async () => {
  await using app = setup({}, true, origin, { usage: true });
  const usage = { prompt_tokens: 2, completion_tokens: 3, total_tokens: 5 };
  expect(await (await app.send(body)).json()).toMatchObject({ usage });
  const r = await app.send({ ...body, stream: true, stream_options: { include_usage: true } });
  expect(await r.text()).toContain(JSON.stringify(usage));
});
it("rejects overflow and releases capacity on failure", async () => {
  const started = Promise.withResolvers<void>();
  const release = Promise.withResolvers<void>();
  await using app = setup({}, true, origin, {
    wait: () => {
      started.resolve();
      return release.promise;
    },
  });
  const first = app.send({ ...body, messages: [{ role: "user", content: "broken-reply" }] });
  await started.promise;
  try {
    const r = await app.send(body);
    expect(r.status).toBe(429);
    expect(r.headers.get("retry-after")).toBe("1");
  } finally {
    release.resolve();
  }
  expect((await first).status).toBe(502);
  expect((await app.send(body)).status).toBe(200);
});
