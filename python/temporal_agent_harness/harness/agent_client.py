# Readers use the declared transport so callers need no Store configuration rules.

from __future__ import annotations

import asyncio
import contextlib
from collections.abc import AsyncGenerator, AsyncIterator, Awaitable, Callable
from typing import Any, TypeVar
from datetime import timedelta

from pydantic import BaseModel

from temporalio.client import (
    Client, WithStartWorkflowOperation, WorkflowUpdateFailedError,
    WorkflowQueryFailedError,
)
from temporalio.service import RPCError

from temporalio.common import WorkflowIDConflictPolicy

from temporal_agent_harness.harness.agent_protocol import (
    AGENT_INTERFACE_QUERY,
    AGENT_STATUS_QUERY,
    PROVIDE_CALLBACK_RESULT_UPDATE,
    SEND_AGENT_MESSAGE_UPDATE,
    TOOL_APPROVAL_UPDATE,
    AcceptedFunction,
    AgentConfig,
    AgentEvent,
    AgentEventType,
    AgentMessage,
    AgentStatus,
    AgentStream,
    CallbackResult,
    MessageDisposition,
    CallbackResultAck,
    PendingApproval,
    PendingCallback,
    ToolApprovalDecision,
    ToolApprovalResult,
    AgentMessageReply,
)
from temporal_agent_harness.harness.stream_merge import DEFAULT_STALL_GRACE_SECONDS
from temporal_agent_harness.harness.stream_reader import (
    ResumePoint,
    StreamReader,
    StreamNotReadyError,
    TurnCursorError as TurnCursorError,
    declared_stream,
    stream_reader,
)

# Client default: maximum seconds to wait for a turn to complete.
DEFAULT_TURN_TIMEOUT = 300.0

T = TypeVar("T")

# ---------------------------------------------------------------------------
# Exceptions
# ---------------------------------------------------------------------------


class AgentTurnTimeout(Exception):
    """Turn did not produce a terminal event before the timeout elapsed."""


class AgentTurnError(Exception):
    """Workflow published a terminal error event for the turn."""


class MidTurnRejectedError(Exception):
    """The target handler declares ``mid_turn=MidTurn.REJECT`` and a turn is already open.

    Retrying immediately will not help — the handler's author declared that this message
    must not pile up behind in-flight work. The caller should wait for the agent to go idle
    (``turn_end``, or ``agent_status`` reporting ``turn_active == False``) and send again, or
    send a different message whose handler declares ``ENQUEUE`` or ``ACCEPT``.
    """


class JoinedTurnError(Exception):
    """The message was admitted, but it JOINED an open turn — so it has no turn to stream.

    Raised by :meth:`AgentClient.send_message`, whose whole shape is "one message, one turn,
    one stream". A ``MidTurn.ACCEPT`` message sent to a busy agent joins the turn already
    running: its ``turn_started`` is *behind* its ``accepted_offset``, so the merge's skip
    preamble would never match and the caller would sit in silence until the turn timeout.
    Failing here instead makes that a fast, legible error.

    **The message is running.** This is not a rejection and there is nothing to retry: the
    agent accepted it, the handler is executing, and its reply will be published on the stream
    under :attr:`reply`'s ``message_id``. Only the streaming half is unavailable. A caller that
    needs to observe it uses the documented client contract instead — :meth:`submit_message`
    for every send, one :meth:`attach` stream kept open — which is what an interactive client
    should be doing anyway (see ``stream_merge/README.md``).
    """

    def __init__(self, message: str, *, reply: AgentMessageReply) -> None:
        super().__init__(message)
        self.reply = reply
        """The accepted reply — ``message_id`` / ``turn_number`` / ``turn_id`` for the message
        that is now running, so the caller can find it on a stream it opens itself."""


class ToolApprovalError(Exception):
    """A tool-approval decision was rejected by the workflow.

    Raised by :meth:`AgentClient.approve_tool` when the workflow's update validator
    rejects the decision — the ``tool_id`` is unknown, or the approval was already
    resolved (a double-submit). ``error_type`` carries the workflow-side type
    (``UnknownToolApproval`` / ``ToolApprovalAlreadyResolved``).
    """

    def __init__(self, message: str, *, error_type: str | None = None) -> None:
        super().__init__(message)
        self.error_type = error_type


class CallbackResultError(Exception):
    """A callback tool result was rejected by the workflow.

    Raised by :meth:`AgentClient.provide_callback_result` when the workflow's update validator
    rejects the submission — the ``tool_id`` is unknown, the callback was already resolved (a
    double-submit), or the result payload does not match the tool's declared output type.
    ``error_type`` carries the workflow-side type (``UnknownCallback`` /
    ``CallbackAlreadyResolved`` / ``MalformedCallbackResult``).
    """

    def __init__(self, message: str, *, error_type: str | None = None) -> None:
        super().__init__(message)
        self.error_type = error_type


# Must be defined after the exception classes since it references them at runtime.
AgentStreamOutput = AgentEvent | AgentTurnError | AgentTurnTimeout


# The callback signature: (item, resume) -> T
# ``resume`` is the resume point as of this item. The consumer records ``resume.encode()``
# and passes it back as ``attach(resume=...)`` to resume.
OnItemCallback = Callable[[AgentStreamOutput, ResumePoint], T]

# Decides, after each event, whether a read ends. It gets whether the event is the read
# agent's own (not a subagent's) and the event.
_ShouldStop = Callable[[bool, AgentEvent, ResumePoint], Awaitable[bool]]


# ---------------------------------------------------------------------------
# AgentClient
# ---------------------------------------------------------------------------


class AgentClient:
    """Stateless client for interacting with an agent workflow.

    All durable state lives in the workflow (turn counter, liveness,
    stream log). This client is cheap to construct per-request.

    Args:
        temporal: Connected Temporal client.
        workflow_id: ID of the agent workflow to interact with.
    """

    def __init__(
        self,
        temporal: Client,
        workflow_id: str,
    ) -> None:
        self._temporal = temporal
        self._workflow_id = workflow_id

    @property
    def workflow_id(self) -> str:
        return self._workflow_id

    async def get_status(self) -> AgentStatus:
        """Query the workflow for its current status."""
        handle = self._temporal.get_workflow_handle(self._workflow_id)
        return await handle.query(AGENT_STATUS_QUERY, result_type=AgentStatus)

    async def get_pending_approvals(self) -> list[PendingApproval]:
        """The gated tool calls currently awaiting a human decision.

        A convenience over :meth:`get_status` — lets a client that attached after the
        ``tool_approval_requested`` event was published still discover and act on
        outstanding approvals (the event may have streamed by before it connected).
        """
        status = await self.get_status()
        return status.pending_approvals

    async def approve_tool(
        self,
        tool_id: str,
        *,
        approved: bool,
        reason: str | None = None,
        remember: bool = False,
        update_id: str | None = None,
    ) -> ToolApprovalResult:
        """Resolve a pending tool approval (see :class:`ToolApprovalRequested`).

        ``tool_id`` is the id carried by the ``tool_approval_requested`` event and listed
        under :attr:`AgentStatus.pending_approvals`. On approval the gated call dispatches
        immediately; on denial the model receives ``reason`` as the tool's error result.
        Resolving an unknown id, or one already resolved, raises :class:`ToolApprovalError`
        (the decision is idempotent — a double-submit fails rather than flipping it).

        ``remember=True`` (only meaningful with ``approved=True``) is "approve, and stop
        asking me about this tool": it adds the tool to the agent's live
        :class:`ToolApprovalPolicy` allow-list, so future calls of it skip the gate and any
        other call of that tool currently waiting auto-resolves. Read the updated policy
        back via :meth:`get_status` (``approval_policy``) to persist it for next session.

        ``update_id`` lets a caller supply its own idempotency key (e.g. a retried Nexus
        request) instead of an auto-generated one, so retries resolve the same update
        instead of double-submitting.
        """
        handle = self._temporal.get_workflow_handle(self._workflow_id)
        try:
            return await handle.execute_update(
                TOOL_APPROVAL_UPDATE,
                ToolApprovalDecision(
                    tool_id=tool_id, approved=approved, reason=reason, remember=remember
                ),
                id=update_id,
                result_type=ToolApprovalResult,
            )
        except WorkflowUpdateFailedError as e:
            cause = e.cause
            error_type = getattr(cause, "type", None) if cause else None
            if error_type in ("UnknownToolApproval", "ToolApprovalAlreadyResolved"):
                raise ToolApprovalError(str(cause), error_type=error_type) from e
            raise

    async def get_pending_callbacks(self) -> list[PendingCallback]:
        """The callback tool calls currently awaiting a client-supplied result.

        A convenience over :meth:`get_status` — lets a client that attached after the
        ``callback_requested`` event was published still discover and fulfill outstanding
        callback calls (each carries the ``output_schema`` the result must match).
        """
        status = await self.get_status()
        return status.pending_callbacks

    async def provide_callback_result(
        self,
        tool_id: str,
        *,
        result: Any = None,
        error: str | None = None,
        update_id: str | None = None,
    ) -> CallbackResultAck:
        """Fulfill a pending callback tool call (see :class:`CallbackRequested`).

        A callback tool has no worker-side body — the agent paused in-workflow while THIS client
        executed the tool on its own machine (e.g. read a local file, captured a photo). Submit
        the outcome here, keyed by the ``tool_id`` from the ``callback_requested`` event (also
        listed under :attr:`AgentStatus.pending_callbacks`):

          * ``result`` — the value produced, as JSON-native data (a dict for a pydantic-model
            output, or a scalar/list). It is validated against the tool's declared output type
            and becomes the tool's return value.
          * ``error`` — set instead when the tool could not be fulfilled; the model receives it
            as the tool's error result rather than the turn crashing.

        Resolving an unknown id, one already resolved, or a result that fails output-type
        validation raises :class:`CallbackResultError` (idempotent — a double-submit fails
        rather than overwriting a settled result; a malformed result can be corrected and
        resubmitted, since it does not consume the pending gate).

        ``update_id`` — see :meth:`approve_tool`'s note on caller-supplied idempotency keys.
        """
        handle = self._temporal.get_workflow_handle(self._workflow_id)
        try:
            return await handle.execute_update(
                PROVIDE_CALLBACK_RESULT_UPDATE,
                CallbackResult(tool_id=tool_id, result=result, error=error),
                id=update_id,
                result_type=CallbackResultAck,
            )
        except WorkflowUpdateFailedError as e:
            cause = e.cause
            error_type = getattr(cause, "type", None) if cause else None
            if error_type in (
                "UnknownCallback",
                "CallbackAlreadyResolved",
                "MalformedCallbackResult",
            ):
                raise CallbackResultError(str(cause), error_type=error_type) from e
            raise

    async def get_agent_interface(self) -> list[AcceptedFunction]:
        """Query the workflow for its callable surface — the ``@agent.accepts`` handlers.

        Returns one :class:`AcceptedFunction` per handler (``name`` / ``description`` /
        input ``parameters`` schema / ``output`` schema), Gemini-tool-shaped. Callers
        introspect this to construct a valid :class:`AgentMessage` for any handler (the
        ``name`` is the envelope ``type``), or — for a parent agent — to model each handler
        as a subagent tool, so the contract can evolve without client-side changes.
        """
        handle = self._temporal.get_workflow_handle(self._workflow_id)
        return await handle.query(AGENT_INTERFACE_QUERY, result_type=list[AcceptedFunction])

    async def _submit_message(
        self,
        msg_type: str,
        payload: dict[str, Any],
        *,
        update_id: str | None = None,
    ) -> AgentMessageReply:
        """Keep the caller's Update ID so a retry cannot dispatch another message."""
        handle = self._temporal.get_workflow_handle(self._workflow_id)
        message = AgentMessage(type=msg_type, payload=payload)
        try:
            return await handle.execute_update(
                SEND_AGENT_MESSAGE_UPDATE,
                message,
                id=update_id,
                result_type=AgentMessageReply,
            )
        except WorkflowUpdateFailedError as e:
            cause = e.cause
            error_type = getattr(cause, "type", None) if cause else None
            if error_type == "MidTurnRejected":
                raise MidTurnRejectedError(str(cause)) from e
            raise

    async def submit_message(
        self,
        msg_type: str,
        payload: dict[str, Any],
        *,
        update_id: str | None = None,
    ) -> AgentMessageReply:
        """Submit one message to the agent without streaming the accepted turn.

        This is the send half of the client contract: an interactive client sends EVERY message
        this way and keeps at most one :meth:`attach` stream, ensured live *after* the send
        returns (see ``stream_merge/README.md``, "The client contract"). Doing it the other way
        round — one :meth:`send_message` stream per message — opens a long-lived stream per
        queued message and cannot observe a joined one at all.

        The returned :class:`AgentMessageReply` carries the message's ``message_id`` (which
        every event of its dispatch is stamped with), the ``turn_number`` / ``turn_id`` it
        belongs to, and the ``disposition`` saying whether it opened, joined or queued behind
        a turn.

        ``update_id`` is an idempotency key for a caller whose delivery can be repeated — a
        chat-platform webhook is redelivered routinely — keyed on an identity stable across
        those repeats (the platform's own event id). A re-issued send then gets the original
        acceptance back instead of dispatching the message a second time. Left ``None``,
        Temporal mints one and every delivery is a fresh dispatch.
        """
        return await self._submit_message(msg_type, payload, update_id=update_id)

    async def start_and_submit_message(
        self,
        msg_type: str,
        payload: dict[str, Any],
        *,
        workflow_name: str,
        task_queue: str,
        start_config: AgentConfig,
        start_data: BaseModel | dict[str, Any] | None = None,
        update_id: str | None = None,
    ) -> AgentMessageReply:
        """Like :meth:`_submit_message`, but starts the workflow first if it isn't already
        running — for callers that can't assume it exists (e.g. Nexus's
        ``sendAgentMessage``, which must create-or-reuse a session in one call). Needs
        ``workflow_name``/``task_queue`` since every other method assumes the workflow is
        already running and never needs them.

        ``start_data`` is the agent's init data, passed as its second workflow argument when the
        workflow is started (ignored when it is already running).

        ``update_id`` — see :meth:`approve_tool`'s note.

        Raises:
            MidTurnRejectedError: The handler refuses mid-turn arrival and a turn is open.
        """
        start_op = WithStartWorkflowOperation(
            workflow_name,
            args=[start_config] if start_data is None else [start_config, start_data],
            id=self._workflow_id,
            task_queue=task_queue,
            id_conflict_policy=WorkflowIDConflictPolicy.USE_EXISTING,
        )
        try:
            return await self._temporal.execute_update_with_start_workflow(
                SEND_AGENT_MESSAGE_UPDATE,
                AgentMessage(type=msg_type, payload=payload),
                start_workflow_operation=start_op,
                id=update_id,
                result_type=AgentMessageReply,
            )
        except WorkflowUpdateFailedError as e:
            cause = e.cause
            error_type = getattr(cause, "type", None) if cause else None
            if error_type == "MidTurnRejected":
                raise MidTurnRejectedError(str(cause)) from e
            raise

    async def send_message(
        self,
        msg_type: str,
        payload: dict[str, Any],
        *,
        on_item: OnItemCallback[T],
        timeout: float | None = DEFAULT_TURN_TIMEOUT,
        subagent_stall_grace_seconds: float = DEFAULT_STALL_GRACE_SECONDS,
        update_id: str | None = None,
    ) -> AsyncIterator[T]:
        """Send a message and stream the resulting turn — including any subagents — as ONE stream.

        PRECONDITION — this is for a caller that holds NO stream, sending a message that gets a
        turn OF ITS OWN (a script or connector doing one request/response). It is NOT the mid-turn
        surface. A ``MidTurn.ACCEPT`` message that JOINS an open turn has that turn's
        ``turn_started`` *behind* its ``accepted_offset``, so the merge's skip preamble would
        never match and nothing would ever be emitted. The reply's ``disposition`` says which
        happened, so that case FAILS FAST with :class:`JoinedTurnError` (carrying the accepted
        reply — the message is running regardless) rather than going silent for ``timeout``
        seconds. An interactive client sends every message with :meth:`submit_message` and keeps
        ONE :meth:`attach` stream open instead — see ``stream_merge/README.md``, "The client
        contract".

        Phase 1, :meth:`_submit_message`, runs eagerly here so ``MidTurnRejectedError``
        is raised *before* any streaming begins (and before the merge is
        even constructed — there is no failure path after the agent has accepted). The update returns an
        ``accepted_offset``; phase 2 then drives the client-side stream-merge from there: it skips
        to this turn's ``turn_started`` (a quiescent start) and yields every event of the turn,
        coalescing the agent's own stream with each subagent stream it drives (recursively), in a
        semantically-valid order — through to this turn's ``turn_end``. The caller never tracks or
        passes an offset.

        Args:
            msg_type: Name of the target ``@agent.accepts`` handler.
            payload: JSON of that handler's input model.
            on_item: Callback ``(AgentStreamOutput, resume) -> T`` applied to each output.
                ``resume`` is the :class:`ResumePoint` as of this item (see :meth:`attach`); the
                per-turn path doesn't resume on it (the chat path reattaches via
                :meth:`attach`), but it is passed through uniformly so a caller's bookkeeping is
                consistent across both entry points.
            timeout: Max seconds to wait for the turn to complete (``None`` = no limit).
            subagent_stall_grace_seconds: Liveness backstop (seconds) for the stream merge, on
                Workflow Streams only. It is how long a subagent whose reply the parent is
                already waiting on may stay silent on its OWN stream before the merge presumes
                it unreachable, gives up on its detail, and lets the parent's reply flow. NOT an
                ordering input (ordering is clock-free); it only bounds the wait on a
                close-gate-blocking subagent. Raise it on slow/overloaded workers (a
                healthy-but-laggy subagent is given up only if it exceeds this); lower it for
                snappier degradation. A genuinely idle/slow subagent that ISN'T blocking the
                parent's reply is never affected.
            update_id: Idempotency key for the send, for a caller whose delivery can be
                repeated (a redelivered chat-platform webhook). A repeat gets the original
                acceptance back — and therefore streams the ORIGINAL turn — rather than
                dispatching the message twice. See :meth:`submit_message`.

        Returns:
            An async iterator of ``T``.

        Raises:
            MidTurnRejectedError: The handler refuses mid-turn arrival and a turn is open.
            JoinedTurnError: The message was accepted, but it joined an open turn — it is
                running, and there is no per-turn stream for it (see the precondition above).
        """
        reply = await self._submit_message(msg_type, payload, update_id=update_id)
        if reply.disposition is MessageDisposition.JOINED:
            raise JoinedTurnError(
                f"message {reply.message_id} joined open turn {reply.turn_number} and is "
                f"running; send_message cannot stream a joined turn — submit_message + "
                f"attach is the mid-turn surface",
                reply=reply,
            )
        return self._turn(
            reply,
            on_item=on_item,
            timeout=timeout,
            stall_grace_seconds=subagent_stall_grace_seconds,
        )

    async def _turn(
        self,
        reply: AgentMessageReply,
        *,
        on_item: OnItemCallback[T],
        timeout: float | None,
        stall_grace_seconds: float,
    ) -> AsyncIterator[T]:
        """Phase 2 of :meth:`send_message`: read the stream for one submitted turn.

        Reads from the reply's accepted position and skips to ``reply.turn_id``'s
        ``turn_started``, then reads on until that turn's ``turn_end`` on the ROOT agent. By
        then every subagent turn it triggered has already been emitted, on Workflow Streams
        through the merge's close gate and on a Stream through the shared Stream's one order.
        THIS MESSAGE's ``message_handler_error`` is surfaced as an :class:`AgentTurnError`. A
        sibling participant's is not, since it says nothing about the caller's own message. On
        timeout an :class:`AgentTurnTimeout` is yielded last.

        A repeated ``update_id`` gets the original reply back, and so the original accepted
        position, which is before the original turn's ``turn_started``.
        """
        target_turn_id = reply.turn_id
        target_message_id = reply.message_id

        async def should_stop(own: bool, ev: AgentEvent, point: ResumePoint) -> bool:
            return (
                own and ev.turn_id == target_turn_id and ev.event.type == AgentEventType.TURN_END
            )

        cursor = reply.accepted_cursor or (
            str(reply.accepted_offset) if reply.accepted_offset else ""
        )
        events = self._follow_tree(
            reader=stream_reader(self._temporal, self._workflow_id, reply.stream),
            resume=ResumePoint(transport=reply.stream.transport, cursor=cursor),
            skip_until_turn_id=target_turn_id,
            should_stop=should_stop,
            live=True,
            stall_grace_seconds=stall_grace_seconds,
        )
        try:
            async with contextlib.aclosing(events), asyncio.timeout(timeout):
                async for ev, resume in events:
                    # Match on OUR MESSAGE, not our turn: a ``MidTurn.ACCEPT`` message can join
                    # the turn we opened, and its failure is not ours to raise. ``message_id`` is
                    # a globally-unique uuid, so it alone identifies our message's terminal error
                    # — no need to also match turn_id or agent_id.
                    if (
                        ev.message_id == target_message_id
                        and ev.event.type == AgentEventType.MESSAGE_HANDLER_ERROR
                    ):
                        # Surface OUR message's error as the caller's failure signal in place of
                        # the raw event (the read already streamed the subtree; turn_end still
                        # follows as the real terminal).
                        yield on_item(
                            AgentTurnError(ev.event.message or "agent turn failed"),
                            resume,
                        )
                    else:
                        yield on_item(ev, resume)
        except TimeoutError:
            yield on_item(
                AgentTurnTimeout(f"turn {reply.turn_number} did not complete within {timeout}s"),
                ResumePoint(),
            )

    async def attach(
        self,
        *,
        on_item: OnItemCallback[T],
        resume: str = "",
        subagent_stall_grace_seconds: float = DEFAULT_STALL_GRACE_SECONDS,
    ) -> AsyncIterator[T]:
        """Replay events and stop when the agent is idle.

        Save the callback's encoded resume point to avoid repeating root events.
        Workflow Streams resumes can omit child detail if the dispatch is before the point.
        Brook resumes retain child detail because the tree uses one Stream.
        """
        point = ResumePoint.decode(resume)
        try:
            place = await self.get_stream_location()
        except StreamNotReadyError:
            # A newly started Workflow may not have run its initialization task yet.
            await self._status_for_read()
            place = await self.get_stream_location()
        reader = stream_reader(self._temporal, self._workflow_id, place)
        await reader.check_cursor(point)
        status = await self._status_for_read()
        if (
            status is not None
            and not status.turn_active
            and not status.pending_turns
            and not status.stream_pending
        ):
            if await reader.at_head(point.cursor):
                return self._empty()
        return self._attached(
            on_item=on_item,
            reader=reader,
            resume=point,
            stall_grace_seconds=subagent_stall_grace_seconds,
        )

    async def _empty(self) -> AsyncIterator[T]:
        """An async iterator that yields nothing (the no-history, idle ``attach`` case)."""
        return
        yield  # pragma: no cover — unreachable; makes this an async generator

    async def _attached(
        self,
        *,
        on_item: OnItemCallback[T],
        reader: StreamReader,
        resume: ResumePoint,
        stall_grace_seconds: float,
    ) -> AsyncIterator[T]:
        async def should_stop(own: bool, ev: AgentEvent, point: ResumePoint) -> bool:
            if not own:
                return False
            registration = ev.turn_number == 0 and ev.event.type in (
                AgentEventType.STATE_SNAPSHOT, AgentEventType.STATE_PATCH,
            )
            if ev.event.type != AgentEventType.TURN_END and not registration:
                return False
            status = await self._status_for_read()
            while (
                status is not None
                and status.stream_pending
                and not status.turn_active
                and not status.pending_turns
                and status.close_reason is None
            ):
                # The Store can expose the final record before its append acknowledgment arrives.
                await asyncio.sleep(0.05)
                status = await self._status_for_read()
            if status is None:
                return False
            if status.turn_active or status.pending_turns or status.close_reason is not None:
                return False
            if registration:
                # Setup can publish state patches after the registration snapshots.
                return await reader.at_head(point.cursor)
            return (
                ev.turn_number >= status.current_turn and await reader.at_head(point.cursor)
            )

        events = self._follow_tree(
            reader=reader,
            resume=resume,
            skip_until_turn_id=None,
            should_stop=should_stop,
            live=False,
            stall_grace_seconds=stall_grace_seconds,
        )
        async with contextlib.aclosing(events):
            async for ev, point in events:
                yield on_item(ev, point)

    async def _status_for_read(self) -> AgentStatus | None:
        try:
            return await self._temporal.get_workflow_handle(self._workflow_id).query(
                AGENT_STATUS_QUERY,
                result_type=AgentStatus,
                rpc_timeout=timedelta(seconds=1),
            )
        except (RPCError, WorkflowQueryFailedError):
            # Store reads can continue while the Worker cannot answer queries.
            return None

    async def get_stream_location(self) -> AgentStream:
        return await declared_stream(self._temporal, self._workflow_id)

    async def _follow_tree(
        self,
        *,
        reader: StreamReader,
        resume: ResumePoint,
        skip_until_turn_id: str | None,
        should_stop: _ShouldStop,
        live: bool,
        stall_grace_seconds: float,
    ) -> AsyncGenerator[tuple[AgentEvent, ResumePoint], None]:
        events = reader.events(
            resume=resume,
            skip_until_turn_id=skip_until_turn_id,
            live=live,
            stall_grace_seconds=stall_grace_seconds,
        )
        async with contextlib.aclosing(events):
            async for ev, point, own in events:
                yield ev, point
                if await should_stop(own, ev, point):
                    return
