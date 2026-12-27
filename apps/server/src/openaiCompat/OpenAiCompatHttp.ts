import * as ByteSize from "effect/ByteSize";
import * as Effect from "effect/Effect";
import * as Layer from "effect/Layer";
import {
  Headers,
  HttpIncomingMessage,
  HttpRouter,
  HttpServerRequest,
  HttpServerResponse as Response,
} from "effect/http";
import { EnvironmentAuth } from "../auth/EnvironmentAuth.ts";
import { OpenAiCompatService } from "./OpenAiCompatService.ts";

export const OPENAI_COMPAT_MAX_BODY_BYTES = 4 * 1024 * 1024;

const handle = Effect.gen(function* () {
  const request = yield* HttpServerRequest.HttpServerRequest;
  const service = yield* OpenAiCompatService;
  const origin = request.headers.origin;
  const preflight = request.method === "OPTIONS";
  const auth = yield* EnvironmentAuth;
  const session =
    !preflight && /^Bearer [^\s]+$/i.test(request.headers.authorization ?? "")
      ? yield* auth
          .authenticateHttpRequest(
            request.modify({ headers: Headers.remove(request.headers, "cookie") }),
          )
          .pipe(Effect.orElseSucceed(() => undefined))
      : undefined;
  const config = yield* service.policy.pipe(Effect.orElseSucceed(() => undefined));
  const approved =
    origin !== undefined &&
    origin !== "*" &&
    config?.enabled &&
    (config.allowedOrigins.includes(origin) ||
      Object.values(config.roles).some((r) => r.allowedOrigins?.includes(origin)));
  const headers = {
    vary: "Origin",
    ...(approved ? { "access-control-allow-origin": origin } : {}),
  };
  const error = (status: number, type: string, code: string, message: string) =>
    Response.jsonUnsafe(
      { error: { type, code, message, param: null } },
      {
        status,
        headers: {
          ...(code === "origin_not_allowed" ? { vary: "Origin" } : headers),
          ...(status === 429 ? { "retry-after": "1" } : {}),
        },
      },
    );
  if (preflight)
    return approved
      ? Response.empty({
          status: 204,
          headers: {
            ...headers,
            "access-control-allow-methods": "GET, POST, OPTIONS",
            "access-control-allow-headers": "authorization, content-type",
          },
        })
      : error(403, "permission_error", "origin_not_allowed", "Origin is not allowed.");
  if (session?.method !== "bearer-access-token")
    return error(
      401,
      "authentication_error",
      "invalid_api_key",
      "A valid bearer token is required.",
    );
  const caller = {
    sessionId: session.sessionId,
    subject: session.subject,
    scopes: session.scopes,
    ...(origin === undefined ? {} : { origin }),
  };
  return yield* Effect.gen(function* () {
    if (request.method === "GET")
      return Response.jsonUnsafe(yield* service.listModels(caller), { headers });
    yield* service.authorize(caller, false);
    const input = yield* request.json.pipe(
      Effect.provideService(
        HttpIncomingMessage.MaxBodySize,
        ByteSize.bytes(OPENAI_COMPAT_MAX_BODY_BYTES),
      ),
      Effect.mapError(({ reason }) =>
        reason._tag === "RequestParseError" && reason.reason === "BodyTooLarge"
          ? { status: 413, code: "request_too_large", message: "Request body exceeds limit." }
          : {
              status: 400,
              code: "invalid_request_error",
              message: "Invalid chat completion request.",
            },
      ),
    );
    const result = yield* service.createChatCompletion(caller, input);
    return typeof result === "string"
      ? Response.text(result, {
          headers: { ...headers, "cache-control": "no-cache" },
          contentType: "text/event-stream; charset=utf-8",
        })
      : Response.jsonUnsafe(result, { headers });
  }).pipe(
    Effect.catch((e) =>
      Effect.succeed(
        error(
          e.status,
          e.status === 429
            ? "rate_limit_error"
            : e.status === 403
              ? "permission_error"
              : e.status === 502 || e.status === 503
                ? "server_error"
                : "invalid_request_error",
          e.code,
          e.message,
        ),
      ),
    ),
  );
});
export const layer = Layer.unwrap(
  Effect.gen(function* () {
    const service = yield* OpenAiCompatService;
    const route = Effect.provideService(handle, OpenAiCompatService, service);
    return Layer.mergeAll(
      HttpRouter.add("GET", "/v1/models", route),
      HttpRouter.add("POST", "/v1/chat/completions", route),
      HttpRouter.add("OPTIONS", "/v1/models", route),
      HttpRouter.add("OPTIONS", "/v1/chat/completions", route),
    );
  }),
);
