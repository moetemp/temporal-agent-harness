from __future__ import annotations

import asyncio
import uuid
from concurrent.futures import ThreadPoolExecutor
from contextlib import aclosing
from datetime import timedelta

from temporalio import workflow

with workflow.unsafe.imports_passed_through():
    import pytest
    import temporalio.client

    from temporalio import activity
    from temporalio.contrib.pydantic import pydantic_data_converter
    from temporalio.testing import WorkflowEnvironment
    from temporalio.worker import Replayer, Worker

    _HAS_STREAMS = hasattr(temporalio.client, "StreamConfig")
    pytestmark = pytest.mark.skipif(
        not _HAS_STREAMS, reason="Requires Temporal SDK support for Streams"
    )
    if _HAS_STREAMS:
        from temporalio.api.streamservice.v1 import AppendRecordsRequest, AppendRecordsResponse
        from temporalio.client import StreamConfig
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
    from temporal_agent_kit.streams import BROOK_STREAM_MEMO
    from temporal_agent_kit.stream_context import TurnStreamContext
    from temporal_agent_kit.subagent_activities import SubagentActivities


class SlowWorkflowStore(MemoryStreamStore):
    async def append_records(
        self, request: AppendRecordsRequest, *, request_id: str
    ) -> AppendRecordsResponse:
        # Activity writes must not overtake a slow Workflow append.
        if request.producer.HasField("workflow"):
            await asyncio.sleep(0.05)
        return await super().append_records(request, request_id=request_id)


@activity.defn
async def publish_reply(context: TurnStreamContext) -> None:
    async with AgentWorkflowRunner.publisher_from_activity(
        context, batch_interval=timedelta(seconds=30)
    ) as publisher:
        publisher.publish(ReplyDelta(text="activity"))


@agent.defn
class StreamsProbe:
    @agent.init
    def __init__(self, config: AgentConfig) -> None:
        self._runner = AgentWorkflowRunner(
            config,
            approval_policy_default=ToolApprovalPolicy.dangerously_skip_all(),
        )

    @agent.accepts
    async def echo(self, message: TextMessage) -> TextReply:
        """Keep Activity output between the Workflow's own events."""
        self._runner.publish(ReplyDelta(text="workflow before"))
        context = self._runner.current_stream_context
        assert context is not None
        await workflow.execute_activity(
            publish_reply,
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
    store = SlowWorkflowStore(name="selected")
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
                place = await (await handle.describe()).memo_value(BROOK_STREAM_MEMO)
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
                async for record in stream.read(from_offset=cursor, wait=timedelta(seconds=1)):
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


@pytest.mark.parametrize("msg_type", ["echo", "delegate"])
async def test_client_reads_root_and_child_events(msg_type):
    config = StreamConfig(stores=[MemoryStreamStore()])
    async with await WorkflowEnvironment.start_local(
        data_converter=pydantic_data_converter, stream_config=config
    ) as env:
        async with Worker(
            env.client,
            task_queue=f"streams-client-{uuid.uuid4()}",
            workflows=[StreamsProbe],
            activities=[publish_reply, SubagentActivities(env.client).run_subagent_turn],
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
                        msg_type, {"text": "answer"}, on_item=lambda event, cursor: (event, cursor)
                    )
                ) as replies:
                    async for event, cursor in replies:
                        assert isinstance(event, AgentEvent)
                        assert isinstance(cursor, str) and cursor.startswith("brook:")
                        events.append(event)
                        cursors.append(cursor)
                root = events[0].agent_id
                assert events[-2].event.output == {"text": "answer"}
                assert events[-1].event.type == AgentEventType.TURN_END
                if msg_type == "echo":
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
