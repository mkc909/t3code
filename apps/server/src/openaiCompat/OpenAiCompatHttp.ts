import { AuthOrchestrationReadScope, AuthOrchestrationOperateScope } from "@t3tools/contracts";
import * as Effect from "effect/Effect";
import * as Layer from "effect/Layer";
import {
  Headers,
  HttpRouter,
  HttpServerRequest,
  HttpServerResponse as Response,
} from "effect/http";
import { EnvironmentAuth } from "../auth/EnvironmentAuth.ts";
import { OpenAiCompatService } from "./OpenAiCompatService.ts";

const headers = {
  "access-control-allow-origin": "*",
  "access-control-allow-methods": "GET, POST, OPTIONS",
  "access-control-allow-headers": "authorization, content-type",
  vary: "Origin",
};
const error = (status: number, type: string, code: string, message: string) =>
  Response.jsonUnsafe({ error: { type, code, message, param: null } }, { status, headers });
const unauthorized = () =>
  error(401, "authentication_error", "invalid_api_key", "A valid bearer token is required.");
const handle = Effect.gen(function* () {
  const request = yield* HttpServerRequest.HttpServerRequest;
  if (!/^Bearer [^\s]+$/i.test(request.headers.authorization ?? "")) return unauthorized();
  const auth = yield* EnvironmentAuth;
  // EnvironmentAuth normally prefers the session cookie to Authorization.
  const session = yield* auth
    .authenticateHttpRequest(request.modify({ headers: Headers.remove(request.headers, "cookie") }))
    .pipe(Effect.orElseSucceed(() => undefined));
  if (session?.method !== "bearer-access-token") return unauthorized();
  const read = request.method === "GET";
  if (!session.scopes.includes(read ? AuthOrchestrationReadScope : AuthOrchestrationOperateScope))
    return error(403, "permission_error", "insufficient_scope", "Missing orchestration scope.");
  const service = yield* OpenAiCompatService;
  if (read) return Response.jsonUnsafe(yield* service.listModels(), { headers });
  const input = yield* request.json.pipe(Effect.orElseSucceed(() => null));
  const result = yield* service.createChatCompletion(input);
  return typeof result === "string"
    ? Response.text(result, { headers, contentType: "text/event-stream; charset=utf-8" })
    : Response.jsonUnsafe(result, { headers });
}).pipe(
  Effect.catch((e) =>
    Effect.succeed(
      error(e.status, e.status === 404 ? "invalid_request_error" : e.code, e.code, e.message),
    ),
  ),
);
const options = Effect.succeed(Response.empty({ status: 204, headers }));
export const layer = Layer.unwrap(
  Effect.gen(function* () {
    const service = yield* OpenAiCompatService;
    const route = Effect.provideService(handle, OpenAiCompatService, service);
    return Layer.mergeAll(
      HttpRouter.add("GET", "/v1/models", route),
      HttpRouter.add("POST", "/v1/chat/completions", route),
      HttpRouter.add("OPTIONS", "/v1/models", options),
      HttpRouter.add("OPTIONS", "/v1/chat/completions", options),
    );
  }),
);
