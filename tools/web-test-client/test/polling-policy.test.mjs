import assert from "node:assert/strict";
import test from "node:test";
import {
  isRetryableFailure,
  isTerminalStatus,
  RequestError,
} from "../src/polling-policy.ts";

test("task succeeded is a terminal status", () => {
  assert.equal(isTerminalStatus("succeeded"), true);
  assert.equal(isTerminalStatus("pending"), false);
  assert.equal(isTerminalStatus("running"), false);
});

test("only explicitly retryable server errors are retried", () => {
  assert.equal(isRetryableFailure(new RequestError("world_store_busy", true)), true);
  assert.equal(isRetryableFailure(new RequestError("march_not_found", false)), false);
  assert.equal(isRetryableFailure(new Error("network failure")), false);
});
