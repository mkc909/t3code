import * as NodeServices from "@effect/platform-node/NodeServices";
import {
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
const setup = () => {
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
        { id: "session", kind: "session", label: "Session", modelIds: ["spent"], usedPercent: 100 },
      ],
    },
  };
  const instance: ProviderInstance = {
    instanceId,
    driverKind: driver,
    continuationIdentity: { driverKind: driver, continuationKey: instanceId },
    displayName: undefined,
    enabled: true,
    snapshot: { getSnapshot: Effect.succeed(snapshot) } as ProviderInstance["snapshot"],
    orchestrationAdapter: {} as ProviderInstance["orchestrationAdapter"],
    textGeneration: fromRunner("Fixture", (req) => {
      expect(req.prompt).not.toContain("private-image");
      if (req.prompt.includes("broken-reply")) return decodeJsonReply(req, "Fixture", "{}");
      return decodeJsonReply(
        req,
        "Fixture",
        req.prompt.includes('"name":"click"')
          ? '{"content":null,"toolCalls":[{"name":"click","argumentsJson":"{}"}]}'
          : '{"content":"Hello","toolCalls":[]}',
      );
    }),
  };
  const dependencies = Layer.mergeAll(
    NodeServices.layer,
    Gate.layer,
    Layer.mock(SourceControlProviderRegistry)({ resolveLink: () => Effect.die("unused") }),
    Layer.mock(ProviderInstanceRegistry)({
      listInstances: Effect.succeed([instance]),
      getInstance: () => Effect.succeed(instance),
    }),
    Layer.mock(ServerSettingsService)({
      getSettings: Effect.succeed({
        ...DEFAULT_SERVER_SETTINGS,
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
      runner: () => Effect.undefined,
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
            subject: "test",
            method: "bearer-access-token" as const,
            scopes: [
              req.headers.authorization === "Bearer read"
                ? AuthOrchestrationReadScope
                : AuthOrchestrationOperateScope,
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
            origin,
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
    ["read", 403, "insufficient_scope"],
  ] as const) {
    const response = await app.send(body, token);
    expect(response.status).toBe(status);
    expect(response.headers.get("access-control-allow-origin")).toBe("*");
    expect(await response.json()).toMatchObject({ error: { code, param: null } });
  }
});
it("allows extension preflight without credentials", async () => {
  await using app = setup();
  for (const payload of [undefined, body]) {
    const response = await app.send(payload, "", "OPTIONS");
    expect(response.status).toBe(204);
    expect(response.headers.get("access-control-allow-headers")).toContain("authorization");
    expect(response.headers.has("access-control-allow-credentials")).toBe(false);
  }
});
it("lists only available models and distinguishes exhausted and unknown selections", async () => {
  await using app = setup();
  expect(await (await app.send(undefined, "read")).json()).toMatchObject({
    data: [{ id: "pi/m" }, { id: "custom/local" }],
  });
  for (const [model, status] of [
    ["missing", 404],
    ["blocked", 404],
    ["pi/spent", 429],
  ] as const)
    expect((await app.send({ ...body, model })).status).toBe(status);
  for (const payload of [
    {},
    { ...body, messages: [] },
    { ...body, tools: [{}] },
    { ...body, tool_choice: tool },
  ])
    expect((await app.send(payload)).status).toBe(400);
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
      type: "provider_error",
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
    expect(response.headers.get("content-type")).toContain("text/event-stream");
    const parts = (await response.text()).split("\n\n");
    expect(parts.splice(-2)).toEqual(["data: [DONE]", ""]);
    const chunks = parts.map((part) => JSON.parse(part.slice(6)));
    expect(chunks).toHaveLength(include_usage ? 3 : 2);
    expect(chunks[0]).toMatchObject({
      object: "chat.completion.chunk",
      choices: [{ delta: message, finish_reason: null }],
    });
    if (useTools) expect(chunks[0].choices[0].delta.tool_calls[0].index).toBe(0);
    expect(chunks[1]).toMatchObject({ choices: [{ delta: {}, finish_reason }] });
    if (include_usage) expect(chunks[2]).toMatchObject({ choices: [], usage: { total_tokens: 0 } });
  }
});
