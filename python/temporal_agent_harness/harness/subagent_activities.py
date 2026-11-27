"""Run a subagent dispatch as one retryable activity."""

from __future__ import annotations

import asyncio
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager, suppress

from temporalio import activity
from temporalio.client import Client, WorkflowUpdateFailedError
from temporalio.exceptions import ApplicationError
from temporalio.service import RPCError, RPCStatusCode

from temporal_agent_harness.harness.agent_protocol import (
    DEFAULT_SUBAGENT_HEARTBEAT_TIMEOUT,
    RUN_SUBAGENT_TURN_ACTIVITY,
    SEND_SUBAGENT_MESSAGE_UPDATE,
    AgentMessage,
    MessageResult,
    RunSubagentTurnInput,
    SubagentMessage,
    SubagentTurnResult,
)


class SubagentActivities:
    """The worker's client sends updates to the subagent named by the parent."""

    def __init__(self, client: Client) -> None:
        self._client = client

    @activity.defn(name=RUN_SUBAGENT_TURN_ACTIVITY)
    async def run_subagent_turn(self, req: RunSubagentTurnInput) -> SubagentTurnResult:
        info = activity.info()
        child = self._client.get_workflow_handle(req.child_workflow_id)
        try:
            async with self._auto_heartbeat():
                # A retry joins the original Update, including after its reply was recorded.
                result = await child.execute_update(
                    SEND_SUBAGENT_MESSAGE_UPDATE,
                    SubagentMessage(
                        message=AgentMessage(type=req.type, payload=req.payload),
                        dispatch_id=req.dispatch_id,
                    ),
                    id=f"subagent-turn:{info.workflow_run_id}:{info.activity_id}",
                    result_type=MessageResult,
                )
        except WorkflowUpdateFailedError as err:
            cause = err.cause
            failure_type = cause.type if isinstance(cause, ApplicationError) else None
            if failure_type == "AcceptedUpdateCompletedWorkflow":
                failure_type = "SubagentNoReply"
            raise ApplicationError(
                str(cause) if cause else "subagent rejected the message",
                type=failure_type or "SubagentNoReply",
                non_retryable=True,
            ) from err
        except RPCError as err:
            if err.status != RPCStatusCode.NOT_FOUND:
                raise
            raise ApplicationError(
                f"subagent workflow {req.child_workflow_id!r} is no longer running",
                type="AgentClosed",
                non_retryable=True,
            ) from err

        if result.error is not None:
            raise ApplicationError(
                result.error,
                {"subagent_turn": result.turn_number, "stream_offset": result.stream_offset},
                type="SubagentTurnError",
                non_retryable=True,
            )
        return SubagentTurnResult(
            output=result.output or {},
            turn_id=result.turn_id,
            turn_number=result.turn_number,
            consumed_offset=result.stream_offset,
        )

    @staticmethod
    @asynccontextmanager
    async def _auto_heartbeat() -> AsyncIterator[None]:
        timeout = activity.info().heartbeat_timeout or DEFAULT_SUBAGENT_HEARTBEAT_TIMEOUT

        async def beat() -> None:
            while True:
                activity.heartbeat()
                await asyncio.sleep(timeout.total_seconds() / 2)

        task = asyncio.create_task(beat())
        try:
            yield
        finally:
            task.cancel()
            with suppress(asyncio.CancelledError):
                await task
