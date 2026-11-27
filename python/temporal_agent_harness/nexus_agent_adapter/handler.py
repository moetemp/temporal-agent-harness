# ABOUTME: The AgentService Nexus handler: one agent type's sessions, reachable from any
# namespace or SDK language through a Nexus endpoint.
#
# Experimental: the AgentService contract (agent.nexusrpc.yaml) may change between releases.
# Every operation but pollMessages and closeSession delegates to AgentClient (see _agent_client).

from __future__ import annotations

import asyncio
import base64
from dataclasses import dataclass
from datetime import timedelta

from nexusrpc import HandlerError, HandlerErrorType
from nexusrpc.handler import StartOperationContext, service_handler, sync_operation
from pydantic import JsonValue, ValidationError
from temporalio import nexus
from temporalio.client import (
    Client,
    WorkflowExecutionStatus,
    WorkflowUpdateStage,
)
from temporalio.contrib.workflow_streams import PollInput, PollResult
from temporalio.exceptions import ApplicationError
from temporalio.service import RPCError, RPCStatusCode

from temporal_agent_harness.harness.agent_client import (
    AgentClient,
    CallbackResultError,
    MidTurnRejectedError,
    ResumePoint,
    ToolApprovalError,
)
from temporal_agent_harness.harness.agent_protocol import (
    TURN_EVENTS_TOPIC,
    AgentConfig,
    AutoApprovalCriteria,
    ContribStreamLocation,
    PendingApproval,
    PendingCallback,
    PendingTurn,
    SubagentInfo,
    ToolApprovalPolicy,
)

# Aliased with a Nexus* prefix where the name collides with an agent_protocol type of the
# same name but a different (wire-friendly) shape.
from temporal_agent_harness.nexus_agent_adapter.generated import (
    AcceptedFunction as NexusAcceptedFunction,
)
from temporal_agent_harness.nexus_agent_adapter.generated import (
    AcceptedFunctionOutput,
    AcceptedFunctionParameters,
    AgentInterfaceOutput,
    AgentStatusOutput,
    ApproveToolCallInput,
    ApproveToolCallOutput,
    CloseSessionOutput,
    PendingApprovalToolInput,
    PendingCallbackOutputSchema,
    PendingCallbackToolInput,
    PollMessagesInput,
    PollMessagesOutput,
    ProvideCallbackResultInput,
    ProvideCallbackResultOutput,
    QuerySessionInput,
    SendAgentMessageInput,
    SendMessageOutput,
    StartConfig,
    StreamItem,
)
from temporal_agent_harness.nexus_agent_adapter.generated import (
    AgentService as AgentServiceDefinition,
)
from temporal_agent_harness.nexus_agent_adapter.generated import (
    ApprovalPolicy as NexusApprovalPolicy,
)
from temporal_agent_harness.nexus_agent_adapter.generated import (
    PendingApproval as NexusPendingApproval,
)
from temporal_agent_harness.nexus_agent_adapter.generated import (
    PendingCallback as NexusPendingCallback,
)
from temporal_agent_harness.nexus_agent_adapter.generated import (
    PendingTurn as NexusPendingTurn,
)
from temporal_agent_harness.nexus_agent_adapter.generated import (
    SubagentInfo as NexusSubagentInfo,
)

# The harness's close signal (AgentWorkflowRunner registers it on every agent).
_CLOSE_SIGNAL = "close"
_WORKFLOW_STREAM_POLL_UPDATE = "__temporal_workflow_stream_poll"

# The ApplicationError type behind sendAgentMessage's BAD_REQUEST when the agent is busy.
_MID_TURN_REJECTED = "MidTurnRejected"

# A poll of a ContribStream agent is answered in the operation's start, so one call
# has to answer well inside the operation's own deadline. A caller wanting to wait longer polls
# again.
_MAX_STREAM_POLL_SECONDS = 8.0
_STREAM_POLL_BATCH_LIMIT = 100
# Once one event has arrived, the poll gathers the events after it within this window and then
# answers, so the caller doesn't wait for the whole timeout.
_STREAM_POLL_BATCH_GRACE_SECONDS = 0.05


def _is_workflow_already_completed(exc: Exception) -> bool:
    """True when the target agent workflow has already finished."""
    return "already completed" in str(exc).lower()


async def _takes_object_result(agent_client: AgentClient, tool_id: str) -> bool:
    """Whether the pending callback ``tool_id`` expects a JSON object as its result.

    An unknown ``tool_id`` counts as an object, so the workflow's own validation reports it.
    """
    for pending in await agent_client.get_pending_callbacks():
        if pending.tool_id == tool_id:
            return pending.output_schema.get("type") == "object"
    return True


def _agent_config(start_config: StartConfig | None) -> AgentConfig:
    """The harness ``AgentConfig`` a caller's ``startConfig`` describes."""
    if start_config is None:
        return AgentConfig()
    policy = start_config.approval_policy
    criteria = start_config.auto_approval_criteria
    idle = start_config.close_after_idle_seconds
    try:
        return AgentConfig(
            approval_policy=None if policy is None else _tool_approval_policy(policy),
            auto_approval_criteria=(
                None
                if criteria is None
                else AutoApprovalCriteria.model_validate(criteria.additional_properties)
            ),
            agent_id=start_config.agent_id,
            close_after_idle=None if idle is None else timedelta(seconds=idle),
        )
    except ValidationError as e:
        raise HandlerError(f"invalid startConfig: {e}", type=HandlerErrorType.BAD_REQUEST) from e


def _tool_approval_policy(policy: NexusApprovalPolicy) -> ToolApprovalPolicy:
    return ToolApprovalPolicy(
        dangerously_skip_all_approvals=policy.dangerously_skip_all_approvals,
        auto_approve_inherently_safe=policy.auto_approve_inherently_safe,
        auto_approve_tools=frozenset(policy.auto_approve_tools),
        auto_mode_enabled=policy.auto_mode_enabled,
    )


def _nexus_approval_policy(policy: ToolApprovalPolicy) -> NexusApprovalPolicy:
    return NexusApprovalPolicy(
        dangerously_skip_all_approvals=policy.dangerously_skip_all_approvals,
        auto_approve_inherently_safe=policy.auto_approve_inherently_safe,
        auto_approve_tools=sorted(policy.auto_approve_tools),
        auto_mode_enabled=policy.auto_mode_enabled,
    )


def _nexus_pending_turn(pt: PendingTurn) -> NexusPendingTurn:
    return NexusPendingTurn(
        turn_number=pt.turn_number,
        turn_id=pt.turn_id,
        message_id=pt.message_id,
        message=pt.message,
    )


def _nexus_pending_approval(pa: PendingApproval) -> NexusPendingApproval:
    return NexusPendingApproval(
        tool_id=pa.tool_id,
        short_id=pa.short_id,
        tool_name=pa.tool_name,
        tool_input=PendingApprovalToolInput(additional_properties=pa.tool_input),
        turn_number=pa.turn_number,
    )


def _nexus_pending_callback(pc: PendingCallback) -> NexusPendingCallback:
    return NexusPendingCallback(
        tool_id=pc.tool_id,
        tool_name=pc.tool_name,
        tool_input=PendingCallbackToolInput(additional_properties=pc.tool_input),
        output_schema=PendingCallbackOutputSchema(additional_properties=pc.output_schema),
        turn_number=pc.turn_number,
    )


def _nexus_subagent_info(info: SubagentInfo) -> NexusSubagentInfo:
    return NexusSubagentInfo(
        subagent_id=info.subagent_id,
        agent_key=info.agent_key,
        workflow_id=info.workflow_id,
    )


@dataclass(frozen=True)
class Config:
    """Which agent an AgentServiceHandler serves, and where its sessions run.

    A session's workflow ID is ``workflow_id_prefix`` plus the caller's session ID.
    """

    agent_task_queue: str
    workflow_name: str
    workflow_id_prefix: str


@service_handler(service=AgentServiceDefinition)
class AgentServiceHandler:
    """Serves the AgentService Nexus contract for one agent type.

    Register it on a worker (``nexus_service_handlers=[...]``) whose client uses the harness's
    data converter, e.g. the agent's own worker with ``AgentHarnessPlugin``. A caller starts a
    session and delivers messages with ``sendAgentMessage`` and reads the agent's events with
    ``pollMessages``.
    """

    def __init__(self, client: Client, config: Config) -> None:
        self._client = client
        self._config = config

    def _workflow_id(self, session_id: str) -> str:
        return self._config.workflow_id_prefix + session_id

    def _agent_client(self, session_id: str) -> AgentClient:
        return AgentClient(self._client, self._workflow_id(session_id))

    @sync_operation
    async def send_agent_message(
        self, ctx: StartOperationContext, input: SendAgentMessageInput
    ) -> SendMessageOutput:
        start_config = _agent_config(input.start_config)
        start_data = None if input.start_data is None else input.start_data.additional_properties
        try:
            # The Nexus request ID is the idempotency key: a retried operation re-issues the
            # same update and gets the original acceptance back rather than a second dispatch.
            reply = await self._agent_client(input.session_id).start_and_submit_message(
                input.msg_type,
                input.payload.additional_properties,
                workflow_name=self._config.workflow_name,
                task_queue=self._config.agent_task_queue,
                start_config=start_config,
                start_data=start_data,
                update_id=f"send-{ctx.request_id}",
            )
        except MidTurnRejectedError as e:
            # The contract promises callers this cause's type, so they can tell a busy agent
            # apart from other bad requests.
            raise HandlerError(str(e), type=HandlerErrorType.BAD_REQUEST) from ApplicationError(
                str(e), type=_MID_TURN_REJECTED, non_retryable=True
            )
        return SendMessageOutput(
            turn_number=reply.turn_number,
            turn_id=reply.turn_id,
            message_id=reply.message_id,
            disposition=reply.disposition.value,
            stream_head_offset=reply.accepted_offset,
            # A caller starts its first poll here, so a turn's poll skips the session's earlier
            # turns on either event stream.
            stream_cursor=(
                ResumePoint("contrib_stream", reply.accepted_cursor or "").encode()
                if reply.stream.transport == "contrib_stream"
                else None
            ),
        )

    @sync_operation
    async def approve_tool_call(
        self, ctx: StartOperationContext, input: ApproveToolCallInput
    ) -> ApproveToolCallOutput:
        try:
            result = await self._agent_client(input.session_id).approve_tool(
                input.tool_id,
                approved=input.approved,
                reason=input.reason,
                remember=input.remember or False,
                update_id=f"approve-{ctx.request_id}",
            )
        except ToolApprovalError as e:
            raise HandlerError(str(e), type=HandlerErrorType.BAD_REQUEST) from e
        return ApproveToolCallOutput(tool_id=result.tool_id, accepted=result.accepted)

    @sync_operation
    async def query_agent_interface(
        self, ctx: StartOperationContext, input: QuerySessionInput
    ) -> AgentInterfaceOutput:
        functions = await self._agent_client(input.session_id).get_agent_interface()
        return AgentInterfaceOutput(
            handlers=[
                NexusAcceptedFunction(
                    name=fn.name,
                    description=fn.description,
                    parameters=AcceptedFunctionParameters(additional_properties=fn.parameters),
                    output=AcceptedFunctionOutput(additional_properties=fn.output),
                    mid_turn=fn.mid_turn.value,
                    model_callable=fn.model_callable,
                )
                for fn in functions
            ]
        )

    @sync_operation
    async def query_agent_status(
        self, ctx: StartOperationContext, input: QuerySessionInput
    ) -> AgentStatusOutput:
        status = await self._agent_client(input.session_id).get_status()
        return AgentStatusOutput(
            agent_id=status.agent_id,
            current_turn=status.current_turn,
            turn_active=status.turn_active,
            turn_participants=status.turn_participants,
            pending_turns=[_nexus_pending_turn(pt) for pt in status.pending_turns],
            pending_approvals=[_nexus_pending_approval(pa) for pa in status.pending_approvals],
            pending_callbacks=[_nexus_pending_callback(pc) for pc in status.pending_callbacks],
            subagents=[_nexus_subagent_info(s) for s in status.subagents],
            approval_policy=_nexus_approval_policy(status.approval_policy),
            has_auto_approval_evaluator=status.has_auto_approval_evaluator,
            close_reason=None if status.close_reason is None else status.close_reason.value,
        )

    @sync_operation
    async def provide_callback_result(
        self, ctx: StartOperationContext, input: ProvideCallbackResultInput
    ) -> ProvideCallbackResultOutput:
        agent_client = self._agent_client(input.session_id)
        callback_result: JsonValue = None
        if input.result is not None:
            callback_result = input.result.additional_properties
            # The contract carries a scalar or list result wrapped as {"value": ...}; unwrap it
            # for a tool whose output isn't an object.
            if not await _takes_object_result(agent_client, input.tool_id):
                callback_result = callback_result.get("value")
        try:
            result = await agent_client.provide_callback_result(
                input.tool_id,
                result=callback_result,
                error=input.error,
                update_id=f"callback-{ctx.request_id}",
            )
        except CallbackResultError as e:
            raise HandlerError(str(e), type=HandlerErrorType.BAD_REQUEST) from e
        return ProvideCallbackResultOutput(tool_id=result.tool_id, accepted=result.accepted)

    @sync_operation
    async def close_session(
        self, ctx: StartOperationContext, input: QuerySessionInput
    ) -> CloseSessionOutput:
        handle = self._client.get_workflow_handle(self._workflow_id(input.session_id))
        try:
            await handle.signal(_CLOSE_SIGNAL)
        except RPCError as e:
            if _is_workflow_already_completed(e):
                return CloseSessionOutput(already_closed=True)
            if e.status == RPCStatusCode.NOT_FOUND:
                raise HandlerError(
                    f"no session {input.session_id!r}", type=HandlerErrorType.NOT_FOUND
                ) from e
            raise
        return CloseSessionOutput(already_closed=False)

    @nexus.temporal_operation
    async def poll_messages(
        self,
        ctx: nexus.TemporalStartOperationContext,
        client: nexus.TemporalNexusClient,
        input: PollMessagesInput,
    ) -> nexus.TemporalOperationResult[PollMessagesOutput]:
        from temporal_agent_harness.harness.stream_reader import TurnCursorError

        workflow_id = self._workflow_id(input.session_id)
        place = await self._agent_client(input.session_id).get_stream_location()
        try:
            point = ResumePoint.decode(input.stream_cursor or "")
            if point.transport is not None and point.transport != place.transport:
                raise TurnCursorError("The resume point uses a different stream transport")
            if place.transport == "contrib_stream":
                if input.cursor:
                    raise TurnCursorError("A Brook poll needs a stream cursor")
                return nexus.TemporalOperationResult.sync(
                    await self._poll_stream(workflow_id, place, input)
                )
            offset = input.cursor
            if point.transport is not None:
                if point.cursor and (not point.cursor.isascii() or not point.cursor.isdigit()):
                    raise TurnCursorError("Invalid Workflow Streams offset")
                offset = int(point.cursor or 0)
            if offset < 0:
                raise TurnCursorError("Invalid Workflow Streams offset")
        except TurnCursorError as error:
            raise HandlerError(str(error), type=HandlerErrorType.BAD_REQUEST) from error
        # A callback keeps an idle poll pending without abandoning an accepted Update.
        try:
            return await client.start_workflow_update(
                workflow_id,
                _WORKFLOW_STREAM_POLL_UPDATE,
                PollInput(from_offset=offset, topics=[TURN_EVENTS_TOPIC]),
                wait_for_stage=WorkflowUpdateStage.ACCEPTED,
                result_type=PollMessagesOutput,
            )
        except RPCError as error:
            if not _is_workflow_already_completed(error):
                raise
            batch = await self._client.get_workflow_handle(workflow_id).query(
                _WORKFLOW_STREAM_POLL_UPDATE,
                PollInput(from_offset=offset, topics=[TURN_EVENTS_TOPIC]),
                result_type=PollResult,
            )
            return nexus.TemporalOperationResult.sync(
                PollMessagesOutput(
                    items=[
                        StreamItem(topic=item.topic, data=item.data, offset=item.offset)
                        for item in batch.items
                    ],
                    more_ready=batch.more_ready,
                    next_offset=batch.next_offset,
                    closed=not batch.items,
                )
            )

    async def _poll_stream(
        self,
        workflow_id: str,
        place: ContribStreamLocation,
        input: PollMessagesInput,
        timeout: float = _MAX_STREAM_POLL_SECONDS,
    ) -> PollMessagesOutput:
        from temporal_agent_harness.harness import contrib_stream
        from temporal_agent_harness.harness.stream_reader import TurnCursorError

        try:
            point = ResumePoint.decode(input.stream_cursor or "")
            if point.transport not in (None, "contrib_stream") or input.cursor:
                raise TurnCursorError("A Brook poll needs a stream cursor")
            await contrib_stream.check_turn_cursor(self._client, place, point.cursor)
        except (TurnCursorError, contrib_stream.TurnCursorError) as error:
            raise HandlerError(str(error), type=HandlerErrorType.BAD_REQUEST) from error
        converter = self._client.data_converter.payload_converter
        items: list[StreamItem] = []
        more_ready = False
        ended = False

        def moved(cursor: str) -> None:
            nonlocal point
            point = ResumePoint("contrib_stream", cursor)

        events = contrib_stream.read_turn_events(
            self._client, place, workflow_id=workflow_id, after=point.cursor, on_cursor=moved
        )
        loop = asyncio.get_running_loop()
        deadline = loop.time() + timeout
        try:
            async with asyncio.timeout_at(deadline) as window:
                async for item in events:
                    payload = converter.to_payloads([item.event])[0]
                    moved(item.cursor)
                    items.append(
                        StreamItem(
                            topic=TURN_EVENTS_TOPIC,
                            data=base64.b64encode(payload.SerializeToString()).decode("ascii"),
                            offset=0,
                        )
                    )
                    if len(items) >= _STREAM_POLL_BATCH_LIMIT:
                        more_ready = True
                        break
                    window.reschedule(min(deadline, loop.time() + _STREAM_POLL_BATCH_GRACE_SECONDS))
                else:
                    ended = True
        except TimeoutError:
            pass
        except contrib_stream.TurnCursorError as error:
            raise HandlerError(str(error), type=HandlerErrorType.BAD_REQUEST) from error
        finally:
            await events.aclose()
        # A reader must receive the final batch before it sees the closed flag.
        closed = not items and (ended or not await self._running(workflow_id))
        return PollMessagesOutput(
            items=items,
            more_ready=more_ready,
            next_offset=0,
            closed=closed,
            next_cursor=ResumePoint("contrib_stream", point.cursor).encode(),
        )

    async def _running(self, workflow_id: str) -> bool:
        try:
            description = await self._client.get_workflow_handle(workflow_id).describe()
        except RPCError as e:
            # Only a workflow that is gone is not running. Another error tells nothing about it.
            if e.status == RPCStatusCode.NOT_FOUND:
                return False
            raise
        return description.status == WorkflowExecutionStatus.RUNNING
