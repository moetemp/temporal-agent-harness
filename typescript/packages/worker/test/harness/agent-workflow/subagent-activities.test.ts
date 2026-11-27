import assert from "node:assert/strict";
import { describe, it } from "node:test";
import { ApplicationFailure, CancelledFailure } from "@temporalio/common";
import { WorkflowUpdateFailedError, type Client } from "@temporalio/client";
import { MockActivityEnvironment } from "@temporalio/testing";
import type {
  MessageResult,
  RunSubagentTurnInput,
} from "@temporalio/agent-harness/harness/agent-protocol";
import { runSubagentTurn } from "../../../src/harness/subagent-activities.ts";

const request: RunSubagentTurnInput = {
  child_workflow_id: "child", dispatch_id: "dispatch", type: "ask", payload: {},
};
const result: MessageResult = {
  turn_id: "child-turn", turn_number: 4, message_id: "our-message",
  output: { text: "our reply" }, error: null, stream_offset: 12,
};

function environment(executeUpdate: (...args: unknown[]) => Promise<MessageResult>) {
  const client = {
    withAbortSignal: (_signal: AbortSignal, fn: () => unknown) => fn(),
    workflow: { getHandle: () => ({ executeUpdate }) },
  } as unknown as Client;
  return new MockActivityEnvironment({ activityId: "activity", heartbeatTimeoutMs: 20_000 },
    { client });
}

describe("run_subagent_turn", () => {
  it("reuses the Update ID across Activity attempts", async () => {
    const calls: unknown[][] = [];
    const execute = async (...args: unknown[]) => {
      calls.push(args);
      return result;
    };
    const first = await environment(execute).run(runSubagentTurn, request);
    const retried = await environment(execute).run(runSubagentTurn, request);
    assert.deepEqual(retried, first);
    assert.deepEqual(calls[0], calls[1]);
    assert.deepEqual(calls[0]?.[0], "send_subagent_message");
    assert.deepEqual(first, {
      output: result.output, turn_id: result.turn_id,
      turn_number: result.turn_number, consumed_offset: result.stream_offset,
    });
  });

  it("reports only the returned message's failure", async () => {
    await assert.rejects(
      environment(async () => ({ ...result, output: null, error: "handler failed" }))
        .run(runSubagentTurn, request),
      (error: unknown) => {
        assert.ok(error instanceof ApplicationFailure);
        assert.equal(error.type, "SubagentTurnError");
        assert.equal(error.nonRetryable, true);
        assert.deepEqual(error.details, [{ subagent_turn: 4 }]);
        return true;
      },
    );
  });

  it("does not retry a rejected message", async () => {
    const rejection = new WorkflowUpdateFailedError(
      "rejected", ApplicationFailure.create({ type: "MidTurnRejected", message: "busy" }),
    );
    await assert.rejects(environment(async () => { throw rejection; }).run(runSubagentTurn,
      request),
      (error: unknown) => {
        assert.ok(error instanceof ApplicationFailure);
        assert.equal(error.type, "MidTurnRejected");
        assert.equal(error.nonRetryable, true);
        return true;
      });
  });

  it("cancels while the child is still running", async () => {
    let started!: () => void;
    const entered = new Promise<void>((resolve) => { started = resolve; });
    const env = environment(async () => {
      started();
      return await new Promise<MessageResult>(() => {});
    });
    const running = env.run(runSubagentTurn, request);
    await entered;
    env.cancel();
    await assert.rejects(running, CancelledFailure);
  });
});
