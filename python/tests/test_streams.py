from __future__ import annotations

import asyncio
import uuid
from concurrent.futures import ThreadPoolExecutor
from contextlib import aclosing
from datetime import timedelta
from types import SimpleNamespace
from unittest.mock import AsyncMock, Mock

from temporalio import workflow

with workflow.unsafe.imports_passed_through():
    import pytest
    import importlib.util

    from temporalio import activity
    from temporalio.client import WorkflowExecutionStatus
    from temporalio.contrib.pydantic import pydantic_data_converter
    from temporalio.service import RPCError, RPCStatusCode
    from temporalio.testing import WorkflowEnvironment
    from temporalio.worker import Replayer, Worker

    _HAS_STREAMS = importlib.util.find_spec("temporalio.streams") is not None
    pytestmark = pytest.mark.skipif(
        not _HAS_STREAMS, reason="Requires Temporal SDK support for Streams"
    )
    if _HAS_STREAMS:
        # gazelle:ignore temporalio.streams
        from temporalio.streams import StreamConfig
        from temporalio.nexus.system.stream_service import StreamRef
        from temporalio.testing import MemoryStreamStore
    else:
        MemoryStreamStore = object

    from temporal_agent_kit import AgentWorkflowRunner, agent
    from temporal_agent_kit.agent_client import AgentClient
    from temporal_agent_kit.agent_protocol import (
        SEND_AGENT_MESSAGE_UPDATE,
        AgentConfig,
        AgentEvent,
        AgentEventType,
        AgentMessage,
        AgentMessageReply,
        ReplyDelta,
        TextMessage,
        TextReply,
        ToolApprovalPolicy,
    )
    from temporal_agent_kit.event_stream import EventStreamClient
    from temporal_agent_kit.streams import STREAM_MEMO, Streams, _Writer
    from temporal_agent_kit.stream_context import (
        StreamsCursor,
        StreamsLocation,
        TurnStreamContext,
    )
    from temporal_agent_kit.subagent_activities import SubagentActivities


@pytest.mark.parametrize("blocked", ["open", "append"])
async def test_cancelled_flush_preserves_pending_write(monkeypatch, blocked):
    started, release = asyncio.Event(), asyncio.Event()
    stored = []

    async def wait_at(step):
        if step == blocked:
            started.set()
            await release.wait()

    async def append(*events):
        await wait_at("append")
        stored.extend(events)
        return SimpleNamespace(last_offset=b"a")

    async def open_stream(self, store):
        await wait_at("open")
        self._location = StreamsLocation(
            transport="streams", store="memory", stream_id="events"
        )
        return SimpleNamespace(append=append)

    monkeypatch.setattr(Streams, "_open", open_stream)
    monkeypatch.setattr(workflow, "upsert_memo", lambda memo: None)
    monkeypatch.setattr(workflow, "set_update_handler", lambda *args: None)
    backend = Streams()
    event = Mock(spec=AgentEvent)
    backend.publisher.publish(event)
    waiter = asyncio.create_task(backend.flush())
    await started.wait()
    waiter.cancel()
    with pytest.raises(asyncio.CancelledError):
        await waiter
    assert not backend.failed
    release.set()
    await backend.flush()
    assert stored == [event]


async def test_cancelled_write_sets_failed():
    writer = _Writer(AsyncMock(side_effect=asyncio.CancelledError()))
    writer.publish(Mock(spec=AgentEvent))
    with pytest.raises(asyncio.CancelledError):
        await writer.flush()
    assert writer.failed


async def test_closed_reader_drains_final_records_after_workflow_id_reuse():
    selected = SimpleNamespace(
        run_id="original",
        memo_value=AsyncMock(
            return_value={
                "transport": "streams", "stream_id": "events", "store": "memory"
            }
        ),
    )
    current = SimpleNamespace(describe=AsyncMock(side_effect=[
        selected, SimpleNamespace(status=WorkflowExecutionStatus.RUNNING)
    ]))
    original = SimpleNamespace(
        describe=AsyncMock(return_value=SimpleNamespace(status=WorkflowExecutionStatus.COMPLETED))
    )
    client = Mock()
    client.get_workflow_handle.side_effect = (
        lambda workflow_id, *, run_id=None: original if run_id == "original" else current
    )
    record = SimpleNamespace(offset=b"b", body=Mock(spec=AgentEvent))
    stream = client.get_stream.return_value
    stream.read_page = AsyncMock(side_effect=[
        SimpleNamespace(records=[]),
        SimpleNamespace(records=[record]),
        SimpleNamespace(records=[]),
    ])
    reader = await EventStreamClient(client, "agent").reader()
    assert [item.offset async for item in reader.subscribe()] == ["62"]
    assert [call.kwargs["after_offset"] for call in stream.read_page.await_args_list] == [
        None, None, b"b"
    ]
    current.describe.assert_awaited_once()
    original.describe.assert_awaited_once()

    assert await reader.is_caught_up(
        StreamsCursor(transport="streams", after_offset="62"),
        StreamsCursor(transport="streams", after_offset="62"),
    )
    assert await reader.is_caught_up(
        StreamsCursor(transport="streams", after_offset="62"),
        StreamsCursor(transport="streams", after_offset="61"),
    )
    assert not await reader.is_caught_up(
        StreamsCursor(transport="streams", after_offset="62"),
        StreamsCursor(transport="streams", after_offset="6200"),
    )
    assert await reader.is_caught_up(None, None)
    assert not await reader.is_caught_up(
        None, StreamsCursor(transport="streams", after_offset="62")
    )


@activity.defn
async def publish_reply(context: TurnStreamContext) -> None:
    async with AgentWorkflowRunner.publisher_from_activity(
        context, batch_interval=timedelta(seconds=30)
    ) as publisher:
        publisher.publish(ReplyDelta(text="activity"))


@activity.defn
async def reopen_publisher(context: TurnStreamContext) -> None:
    await publish_reply(context)
    info = activity.info()
    handle = activity.client().get_workflow_handle(
        info.workflow_id, run_id=info.workflow_run_id
    )
    await handle.execute_update("publish_between")
    await publish_reply(context)


@agent.defn
class StreamsProbe:
    @agent.init
    def __init__(self, config: AgentConfig) -> None:
        self._runner = AgentWorkflowRunner(
            config,
            stream=Streams(),
            approval_policy_default=ToolApprovalPolicy.dangerously_skip_all(),
        )

    @workflow.update
    async def publish_between(self) -> None:
        self._runner.publish(ReplyDelta(text="between acquisitions"))

    @agent.accepts
    async def echo(self, message: TextMessage) -> TextReply:
        """Keep Activity output between the Workflow's own events."""
        self._runner.publish(ReplyDelta(text="workflow before"))
        context = self._runner.current_stream_context
        assert context is not None
        await workflow.execute_activity(
            reopen_publisher if message.text == "reopen" else publish_reply,
            context,
            start_to_close_timeout=timedelta(seconds=10),
        )
        self._runner.publish(ReplyDelta(text="workflow after"))
        return TextReply(text=message.text)

    @agent.accepts
    async def delegate(self, message: TextMessage) -> TextReply:
        """Keep child output inside its parent's dispatch bracket."""
        child = await self._runner.start_subagent(
            "probe", "StreamsProbe", workflow.info().task_queue
        )
        try:
            output = await self._runner.run_subagent_turn(child, "echo", message.model_dump())
        finally:
            await self._runner.stop_subagent(child)
        return TextReply.model_validate(output)


async def test_publishers_preserve_event_order_and_resume():
    store = MemoryStreamStore(name="selected")
    config = StreamConfig(
        stores=[MemoryStreamStore(name="unused"), store], store_selector=lambda _: store
    )
    async with await WorkflowEnvironment.start_local(
        data_converter=pydantic_data_converter, stream_config=config
    ) as env:
        async with Worker(
            env.client,
            task_queue=f"streams-publish-{uuid.uuid4()}",
            workflows=[StreamsProbe],
            activities=[publish_reply],
        ) as worker:
            async with asyncio.timeout(30):
                handle = await env.client.start_workflow(
                    StreamsProbe.run,
                    AgentConfig(),
                    id=f"streams-publish-{uuid.uuid4()}",
                    task_queue=worker.task_queue,
                )
                reply = await handle.execute_update(
                    SEND_AGENT_MESSAGE_UPDATE,
                    AgentMessage(type="echo", payload={"text": "answer"}),
                    result_type=AgentMessageReply,
                )
                place = await (await handle.describe()).memo_value(STREAM_MEMO)
                stream = env.client.get_stream(
                    StreamRef(id=place["stream_id"], store=place["store"]),
                    body_type=AgentEvent,
                )
                events = []
                cursor = None
                async for record in stream.read(wait=timedelta(seconds=1)):
                    events.append(record.body)
                    cursor = record.offset
                    if record.body.event.type == AgentEventType.REPLY_DELTA:
                        break
                async for record in stream.read(after_offset=cursor, wait=timedelta(seconds=1)):
                    events.append(record.body)
                    if record.body.event.type == AgentEventType.TURN_END:
                        break
                assert [event.event.type for event in events] == [
                    AgentEventType.MESSAGE_ACCEPTED,
                    AgentEventType.TURN_STARTED,
                    AgentEventType.MESSAGE_HANDLER_START,
                    AgentEventType.REPLY_DELTA,
                    AgentEventType.REPLY_DELTA,
                    AgentEventType.REPLY_DELTA,
                    AgentEventType.MESSAGE_HANDLER_END,
                    AgentEventType.TURN_END,
                ]
                assert [event.event.text for event in events[3:6]] == [
                    "workflow before",
                    "activity",
                    "workflow after",
                ]
                assert events[6].event.output == {"text": "answer"}
                assert {event.turn_id for event in events} == {reply.turn_id}
                assert {event.message_id for event in events[2:7]} == {reply.message_id}

                await handle.signal("close")
                await handle.result()
                stored = await stream.read_page(max_records=100)
                assert stored.records[-1].body.event.type == AgentEventType.AGENT_CLOSED
                assert [record.body for record in stored.records[:-1]] == events
                with pytest.raises(RPCError) as closed:
                    await handle.execute_update("agent_kit_drain_stream")
                assert closed.value.status == RPCStatusCode.NOT_FOUND
                history = await handle.fetch_history()
        with ThreadPoolExecutor() as executor:
            await Replayer(
                workflows=[StreamsProbe],
                namespace=env.client.namespace,
                data_converter=pydantic_data_converter,
                stream_config=config,
                workflow_task_executor=executor,
            ).replay_workflow(history)
        replayed = await stream.read_page(max_records=100)
        assert replayed.records == stored.records


@pytest.mark.parametrize("msg_type", ["echo", "delegate", "reopen"])
async def test_client_reads_root_and_child_events(msg_type):
    config = StreamConfig(stores=[MemoryStreamStore()])
    async with await WorkflowEnvironment.start_local(
        data_converter=pydantic_data_converter, stream_config=config
    ) as env:
        async with Worker(
            env.client,
            task_queue=f"streams-client-{uuid.uuid4()}",
            workflows=[StreamsProbe],
            activities=[
                publish_reply,
                reopen_publisher,
                SubagentActivities(env.client).run_subagent_turn,
            ],
        ) as worker:
            async with asyncio.timeout(30):
                handle = await env.client.start_workflow(
                    StreamsProbe.run,
                    AgentConfig(),
                    id=f"streams-client-{uuid.uuid4()}",
                    task_queue=worker.task_queue,
                )
                client = AgentClient(env.client, handle.id)
                events = []
                cursors = []
                async with aclosing(
                    await client.send_message(
                        "echo" if msg_type == "reopen" else msg_type,
                        {"text": "reopen" if msg_type == "reopen" else "answer"},
                        on_item=lambda event, cursor: (event, cursor),
                    )
                ) as replies:
                    async for event, cursor in replies:
                        assert isinstance(event, AgentEvent)
                        assert isinstance(cursor, StreamsCursor)
                        events.append(event)
                        cursors.append(cursor)
                root = events[0].agent_id
                assert events[-2].event.output == {
                    "text": "reopen" if msg_type == "reopen" else "answer"
                }
                assert events[-1].event.type == AgentEventType.TURN_END
                if msg_type == "reopen":
                    assert [
                        e.event.text for e in events if isinstance(e.event, ReplyDelta)
                    ] == [
                        "workflow before",
                        "activity",
                        "between acquisitions",
                        "activity",
                        "workflow after",
                    ]
                elif msg_type == "echo":
                    resumed = await client.attach(
                        from_offset=cursors[2], on_item=lambda event, cursor: event
                    )
                    async with aclosing(resumed):
                        assert [event async for event in resumed] == events[3:]
                else:
                    sent = next(
                        i
                        for i, event in enumerate(events)
                        if event.event.type == AgentEventType.SUBAGENT_MESSAGE_SENT
                    )
                    child_end = next(
                        i
                        for i, event in enumerate(events)
                        if event.agent_id != root and event.event.type == AgentEventType.TURN_END
                    )
                    received = next(
                        i
                        for i, event in enumerate(events)
                        if event.event.type == AgentEventType.SUBAGENT_REPLY_RECEIVED
                    )
                    assert sent < child_end < received
                    assert [
                        event.event.text
                        for event in events
                        if event.agent_id != root and event.event.type == AgentEventType.REPLY_DELTA
                    ] == ["workflow before", "activity", "workflow after"]
                await handle.signal("close")
                await handle.result()


@agent.activity_tool_defn()
async def gated_echo(text: str) -> str:
    """Echo the approved input."""
    return text


@agent.defn
class GatedProbe:
    @agent.init
    def __init__(self, config: AgentConfig) -> None:
        self._runner = AgentWorkflowRunner(
            config,
            stream=Streams(),
            approval_policy_default=ToolApprovalPolicy.allow_inherently_safe(),
        )

    @agent.accepts
    async def echo(self, message: TextMessage) -> TextReply:
        """Run the gated tool."""
        return TextReply(
            text=await self._runner.run_tool("echo", gated_echo, message.text)
        )


class ApprovalStore(MemoryStreamStore):
    def __init__(self):
        super().__init__()
        self.requested = asyncio.Event()
        self.resolving = asyncio.Event()
        self.release = asyncio.Event()

    async def append_records(self, request, *, request_id):
        kinds = {
            AgentEvent.model_validate_json(record.body.data).event.type
            for record in request.records
        }
        if AgentEventType.TOOL_APPROVAL_RESOLVED in kinds:
            self.resolving.set()
            await self.release.wait()
        result = await super().append_records(request, request_id=request_id)
        if AgentEventType.TOOL_APPROVAL_REQUESTED in kinds:
            self.requested.set()
        return result


async def test_gated_tool_cannot_overtake_pending_workflow_append():
    store = ApprovalStore()
    async with (
        await WorkflowEnvironment.start_local(
            data_converter=pydantic_data_converter, stream_config=StreamConfig([store])
        ) as env,
        Worker(
            env.client,
            task_queue=f"gated-{uuid.uuid4()}",
            workflows=[GatedProbe],
            activities=[agent.tool_activity(gated_echo)],
        ) as worker,
        asyncio.timeout(30),
    ):
        handle = await env.client.start_workflow(
            GatedProbe.run,
            AgentConfig(),
            id=f"gated-{uuid.uuid4()}",
            task_queue=worker.task_queue,
            task_timeout=timedelta(seconds=1),
        )
        client = AgentClient(env.client, handle.id)
        await client.submit_message("echo", {"text": "approved"})
        await store.requested.wait()
        approval = asyncio.create_task(client.approve_tool("echo", approved=True))
        try:
            await store.resolving.wait()
            scheduled = False
            async for event in handle.fetch_history_events(wait_new_event=True):
                if event.HasField("activity_task_scheduled_event_attributes"):
                    scheduled = True
                accepted = event.workflow_execution_update_accepted_event_attributes
                if scheduled and (
                    accepted.accepted_request.input.name == "agent_kit_drain_stream"
                    or event.HasField("activity_task_completed_event_attributes")
                ):
                    break
            assert scheduled
        finally:
            store.release.set()
        await approval
        await handle.signal("close")
        await handle.result()
        place = await (await handle.describe()).memo_value(STREAM_MEMO)
        stream = env.client.get_stream(
            StreamRef(id=place["stream_id"], store=place["store"]), body_type=AgentEvent
        )
        kinds = [
            record.body.event.type for record in (await stream.read_page()).records
        ]
        assert (
            kinds.index(AgentEventType.TOOL_APPROVAL_REQUESTED)
            < kinds.index(AgentEventType.TOOL_APPROVAL_RESOLVED)
            < kinds.index(AgentEventType.TOOL_START)
        )
