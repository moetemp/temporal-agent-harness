import { Context, ApplicationFailure } from "@temporalio/activity";
import {
  WorkflowNotFoundError,
  WorkflowUpdateFailedError,
  isGrpcServiceError,
} from "@temporalio/client";
import {
  SEND_SUBAGENT_MESSAGE_UPDATE,
  type MessageResult,
  type RunSubagentTurnInput,
  type SubagentTurnResult,
} from "@temporalio/agent-harness/harness/agent-protocol";

export async function runSubagentTurn(req: RunSubagentTurnInput): Promise<SubagentTurnResult> {
  const ctx = Context.current();
  const info = ctx.info;
  const child = ctx.client.workflow.getHandle(req.child_workflow_id);
  const beat = setInterval(
    () => ctx.heartbeat(), (info.heartbeatTimeoutMs ?? 20_000) / 2,
  );
  ctx.heartbeat();
  try {
    const result = await Promise.race([
      ctx.client.withAbortSignal(ctx.cancellationSignal, () =>
        child.executeUpdate<MessageResult, [unknown]>(
          SEND_SUBAGENT_MESSAGE_UPDATE,
          {
            args: [{ message: { type: req.type, payload: req.payload },
              dispatch_id: req.dispatch_id }],
            // Retries must wait for the original message instead of admitting another one.
            updateId: `subagent-turn:${info.workflowExecution?.runId}:${info.activityId}`,
          },
        ),
      ),
      ctx.cancelled,
    ]);
    if (result.error !== null) {
      throw ApplicationFailure.create({
        type: "SubagentTurnError",
        nonRetryable: true,
        message: result.error,
        details: [{ subagent_turn: result.turn_number }],
      });
    }
    return {
      output: result.output ?? {},
      turn_id: result.turn_id,
      turn_number: result.turn_number,
      consumed_offset: result.stream_offset,
    };
  } catch (error) {
    if (error instanceof WorkflowUpdateFailedError) {
      const cause = error.cause as { type?: string; message?: string } | undefined;
      throw ApplicationFailure.create({
        type: cause?.type === "AcceptedUpdateCompletedWorkflow"
          ? "SubagentNoReply" : cause?.type ?? "SubagentSendRejected",
        nonRetryable: true,
        message: cause?.message ?? "subagent rejected the message",
      });
    }
    if (
      error instanceof WorkflowNotFoundError ||
      (isGrpcServiceError(error) && error.code === 5)
    ) {
      throw ApplicationFailure.create({
        type: "AgentClosed",
        nonRetryable: true,
        message: `subagent workflow '${req.child_workflow_id}' is no longer running`,
      });
    }
    throw error;
  } finally {
    clearInterval(beat);
  }
}
