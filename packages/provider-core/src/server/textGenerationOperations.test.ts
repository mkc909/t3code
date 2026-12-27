import { assert, it } from "@effect/vitest";
import { ProviderInstanceId, TextGenerationError } from "@t3tools/contracts";
import * as Effect from "effect/Effect";

import { decodeJsonReply, fromRunner } from "./textGenerationOperations.ts";

// regression: #23726 a reply that echoes the schema key replaced the seed title with "title"
it.effect("fails a thread title reply that is only the schema key", () =>
  Effect.gen(function* () {
    const textGeneration = fromRunner("Stub", (request) =>
      decodeJsonReply(request, "Stub", '{"title":"title","needsRefinement":false}'),
    );

    const outcome = yield* textGeneration
      .generateThreadTitle({
        cwd: process.cwd(),
        message: "$implement Issue #140",
        modelSelection: {
          instanceId: ProviderInstanceId.make("pi"),
          model: "anthropic/claude-haiku-4-5",
        },
      })
      .pipe(Effect.match({ onFailure: (error) => error, onSuccess: (result) => result }));

    assert.instanceOf(outcome, TextGenerationError);
    assert.strictEqual(outcome.operation, "generateThreadTitle");
  }),
);

it.effect("normalizes declared calls, suppresses disabled tools and rejects invalid calls", () =>
  Effect.gen(function* () {
    const generate = (name: string, argumentsJson: string, disabled = false) =>
      fromRunner("Stub", (request) =>
        decodeJsonReply(
          request,
          "Stub",
          JSON.stringify({ content: null, toolCalls: [{ name, argumentsJson }] }),
        ),
      ).generateChatCompletion!({
        cwd: process.cwd(),
        prompt: "test",
        modelSelection: { instanceId: ProviderInstanceId.make("pi"), model: "m" },
        tools: [{ name: "click" }, { name: "type" }],
        toolChoice: disabled ? "none" : { name: "click" },
      });
    const result = yield* generate("click", "{ }");
    assert.strictEqual(result.finishReason, "tool_calls");
    assert.match(result.toolCalls[0]!.id, /^call_[a-f0-9]+$/);
    assert.strictEqual(result.toolCalls[0]!.argumentsJson, "{}");
    assert.deepEqual((yield* generate("other", "bad", true)).toolCalls, []);
    for (const [name, args] of [
      ["type", "{}"],
      ["unknown", "{}"],
      ["click", "bad"],
    ] as const) {
      assert.instanceOf(yield* Effect.flip(generate(name, args)), TextGenerationError);
    }
  }),
);
