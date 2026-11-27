"""The failure paths of the two event-stream backends, against a real worker.

Each test runs on the lane's backend (``tests/_streams.py``): ``ContribStream()`` on the memory
and Redis lanes, and ``WorkflowStream()`` without one. A test of something only a
Stream has skips on Workflow Streams.
"""

from __future__ import annotations

import asyncio
import importlib.util
import json
import os
import uuid
from datetime import timedelta
from pathlib import Path
from types import SimpleNamespace
from typing import Any

import pytest
import pytest_asyncio
from temporalio import workflow
from temporalio.client import (
    Client,
    WorkflowFailureError,
    WorkflowHistory,
    WorkflowUpdateStage,
)
from temporalio.contrib.pydantic import pydantic_data_converter
from temporalio.exceptions import ActivityError, ApplicationError
from temporalio.service import RPCError, RPCStatusCode
from temporalio.testing import WorkflowEnvironment
from temporalio.worker import Replayer, UnsandboxedWorkflowRunner, Worker

from temporal_agent_harness.harness import agent
from temporal_agent_harness.harness.agent_client import (
    AgentClient,
    AgentTurnError,
)
from temporal_agent_harness.harness.agent_protocol import (
    AgentConfig,
    AgentEvent,
    AgentEventType,
    AGENT_STREAM_MEMO,
    SEND_SUBAGENT_MESSAGE_UPDATE,
    AgentMessage,
    MessageResult,
    SubagentMessage,
    ContribStreamLocation,
    MidTurn,
    ReplyDelta,
    TextMessage,
    TextReply,
    ToolApprovalPolicy,
)
from temporal_agent_harness.harness.agent_workflow import AgentWorkflowRunner, WorkflowStreams
from temporal_agent_harness.harness.state import HarnessState
from temporal_agent_harness.harness.stream_context import EventSink, StreamBackend
from temporal_agent_harness.plugin import AgentHarnessPlugin
from tests._streams import STORE, agent_stream, turn_events

needs_a_stream = pytest.mark.skipif(STORE is None, reason="only a Stream on a Stream Store")


def _has_streams_api() -> bool:
    # A released SDK has no ``temporalio.nexus.system``, so the parent import fails first.
    try:
        return importlib.util.find_spec("temporalio.nexus.system.stream_service") is not None
    except ImportError:
        return False


has_streams_api = _has_streams_api()

def _runner(config: AgentConfig) -> AgentWorkflowRunner:
    return AgentWorkflowRunner(
        config,
        stream_default=agent_stream(),
        approval_policy_default=ToolApprovalPolicy.dangerously_skip_all(),
    )


@agent.defn
class BackendChild:
    @agent.init
    def __init__(self, config: AgentConfig) -> None:
        self._runner = _runner(config)
        self._joined = False

    @agent.accepts(mid_turn=MidTurn.ENQUEUE)
    async def ask(self, message: TextMessage) -> TextReply:
        """Answer, after a join when asked to wait for one."""
        if message.text == "hang":
            await workflow.wait_condition(lambda: False)
        if message.text == "sleep":
            await workflow.sleep(1)
        if message.text == "wait-for-join":
            await workflow.wait_condition(lambda: self._joined)
        if message.text == "fail":
            raise ValueError("ours blew up")
        return TextReply(text="ours")

    @agent.accepts(mid_turn=MidTurn.ACCEPT)
    async def join(self, message: TextMessage) -> TextReply:
        """Join the open turn."""
        self._joined = True
        if message.text == "fail":
            raise ValueError("theirs blew up")
        return TextReply(text="theirs")


@agent.defn
class BackendParent:
    @agent.init
    def __init__(self, config: AgentConfig) -> None:
        self._runner = _runner(config)
        self._child: str | None = None

    @agent.accepts(mid_turn=MidTurn.ENQUEUE)
    async def delegate(self, message: TextMessage) -> TextReply:
        """Ask a subagent, started on first use."""
        if self._child is None:
            self._child = await self._runner.start_subagent(
                "child", "BackendChild", workflow.info().task_queue
            )
        try:
            out = await self._runner.run_subagent_turn(
                self._child,
                "missing" if message.text == "reject" else "ask",
                {"text": message.text},
            )
        except ActivityError as e:
            return TextReply(text=f"error:{getattr(e.cause, 'type', None)}:{e.cause}")
        return TextReply(text=out["text"])

    @agent.accepts(mid_turn=MidTurn.ENQUEUE)
    async def echo(self, message: TextMessage) -> TextReply:
        """Answer at once."""
        return TextReply(text=message.text)

    @workflow.query
    def child(self) -> str | None:
        """The subagent's workflow id, once it runs."""
        status = self._runner._status.to_agent_status()
        return status.subagents[0].workflow_id if status.subagents else None


class SetupState(HarnessState):
    ready: bool = False


@agent.defn
class SetupStateAgent:
    first = agent.state(SetupState)
    second = agent.state(SetupState)

    @agent.init
    def __init__(self, config: AgentConfig) -> None:
        self._runner = _runner(config)
        self._ready = False

    @agent.setup
    async def initialize(self) -> None:
        with self.first.mutate() as state:
            state.ready = True
        await self._runner._sink.settled()
        self._ready = True

    @workflow.query
    def ready(self) -> bool:
        return self._ready


class _UnusedBackend(StreamBackend):
    """A backend that fails if an agent opens it."""

    def open_sink(self, agent_id: str) -> EventSink:
        raise AssertionError("a subagent publishes where its parent does")


@agent.defn
class OtherBackendChild:
    @agent.init
    def __init__(self, config: AgentConfig) -> None:
        self._runner = AgentWorkflowRunner(
            config,
            stream_default=_UnusedBackend(),
            approval_policy_default=ToolApprovalPolicy.dangerously_skip_all(),
        )

    @agent.accepts(mid_turn=MidTurn.ENQUEUE)
    async def ask(self, message: TextMessage) -> TextReply:
        """Answer."""
        return TextReply(text="child:" + message.text)


@agent.defn
class WorkflowStreamsParent:
    @agent.init
    def __init__(self, config: AgentConfig) -> None:
        self._runner = AgentWorkflowRunner(
            config,
            stream_default=WorkflowStreams(),
            approval_policy_default=ToolApprovalPolicy.dangerously_skip_all(),
        )

    @agent.accepts(mid_turn=MidTurn.ENQUEUE)
    async def delegate(self, message: TextMessage) -> TextReply:
        """Ask a subagent that passes a ``stream=`` of another backend."""
        handle = await self._runner.start_subagent(
            "child", "OtherBackendChild", workflow.info().task_queue
        )
        out = await self._runner.run_subagent_turn(handle, "ask", {"text": message.text})
        return TextReply(text=out["text"])


@workflow.defn
class RefusedWrite:
    """Publishes through a ``ContribSink`` on a Stream that nothing created."""

    @workflow.run
    async def run(self) -> str:
        from temporal_agent_harness.harness import contrib_stream

        place = ContribStreamLocation(
            agent_id="a", ancestor_ids=[], stream_id="missing:run1:agent_events", store=STORE
        )
        sink = contrib_stream.open_place(place)
        event = AgentEvent(
            agent_id="a", turn_id="t", turn_number=1, timestamp=0.0, event=ReplyDelta(text="x")
        )
        sink.publish(event)
        # The refusal costs the event, so the sink settles and the run goes on.
        await sink.settled()
        return "done"


@workflow.defn
class BurstWriter:
    """Publishes two bursts through a ``ContribSink``, the second while the first is written."""

    @workflow.run
    async def run(self, ref: dict[str, Any], first: int, second: int) -> str:
        from temporal_agent_harness.harness import contrib_stream

        place = ContribStreamLocation(
            agent_id="a", ancestor_ids=[], stream_id=ref["id"], store=ref["store"]
        )
        sink = contrib_stream.open_place(place)
        for n in range(first):
            sink.publish(_numbered_event(n))
        # The writer takes the first burst, and its append is in flight during the second.
        await asyncio.sleep(0)
        for n in range(first, first + second):
            sink.publish(_numbered_event(n))
        await sink.settled()
        return sink.accepted_cursor()


def _numbered_event(n: int) -> AgentEvent:
    return AgentEvent(
        agent_id="a", turn_id="t", turn_number=1, timestamp=0.0, event=ReplyDelta(text=str(n))
    )


@pytest_asyncio.fixture
async def client_and_queue():
    env = await WorkflowEnvironment.start_time_skipping(data_converter=pydantic_data_converter)
    task_queue = f"stream-backends-{uuid.uuid4()}"
    async with Worker(
        env.client,
        task_queue=task_queue,
        workflows=[
            BackendParent,
            BackendChild,
            SetupStateAgent,
            WorkflowStreamsParent,
            OtherBackendChild,
            RefusedWrite,
            BurstWriter,
        ],
        plugins=[AgentHarnessPlugin()],
        workflow_runner=UnsandboxedWorkflowRunner(),
    ):
        try:
            yield env.client, task_queue
        finally:
            await env.shutdown()


async def _start(client: Client, task_queue: str) -> AgentClient:
    handle = await client.start_workflow(
        BackendParent.run,
        AgentConfig(),
        id=f"BackendParent-{uuid.uuid4()}",
        task_queue=task_queue,
    )
    return AgentClient(client, handle.id)


async def _turn(agent_client: AgentClient, handler: str, text: str, **kwargs: Any) -> list[Any]:
    stream = await agent_client.send_message(
        handler, {"text": text}, on_item=lambda item, point: (item, point), **kwargs
    )
    async with asyncio.timeout(30):
        return [item async for item in stream]


async def _running_child(client: Client, parent: AgentClient) -> str:
    """The parent's subagent's workflow id, once the subagent is in a turn."""
    handle = client.get_workflow_handle(parent.workflow_id)
    async with asyncio.timeout(30):
        while (child := await handle.query(BackendParent.child)) is None:
            await asyncio.sleep(0.05)
        while not (await AgentClient(client, child).get_status()).turn_active:
            await asyncio.sleep(0.05)
    return child


def _reply(items: list[Any]) -> str:
    return next(
        item.event.output["text"]
        for item, _ in items
        if isinstance(item, AgentEvent) and item.agent_id == items[0][0].agent_id
        and item.event.type == AgentEventType.MESSAGE_HANDLER_END
    )


@needs_a_stream
async def test_a_refused_write_costs_the_event_and_not_the_run(client_and_queue):
    client, task_queue = client_and_queue
    async with asyncio.timeout(30):
        result = await client.execute_workflow(
            RefusedWrite.run, id=f"RefusedWrite-{uuid.uuid4()}", task_queue=task_queue
        )
    assert result == "done"


@needs_a_stream
async def test_a_burst_of_workflow_events_keeps_its_order_in_one_append_at_a_time(
    client_and_queue,
):
    client, task_queue = client_and_queue
    from temporal_agent_harness.harness.contrib_stream import StoredEvent

    stream = await client.create_stream(id=f"burst-{uuid.uuid4()}", body_type=StoredEvent)
    ref = {"id": stream.ref.id, "store": stream.ref.store}
    async with asyncio.timeout(30):
        writer = await client.start_workflow(
            BurstWriter.run,
            args=[ref, 25, 15],
            id=f"BurstWriter-{uuid.uuid4()}",
            task_queue=task_queue,
        )

        cursor = await writer.result()

    records = [record async for record in stream.iter_read_items()]
    assert [record.body.event.event.text for record in records] == [str(n) for n in range(40)]
    # Each of the two bursts should cost one Store call in workflow history.
    assert len(_local_activity_types(await writer.fetch_history())) == 2
    assert cursor == records[-1].offset.hex()


async def test_a_repeated_update_id_streams_the_original_turn(client_and_queue):
    client, task_queue = client_and_queue
    agent_client = await _start(client, task_queue)
    first = await _turn(agent_client, "echo", "one", update_id="send-1")
    await _turn(agent_client, "echo", "two", update_id="send-2")

    repeat = await _turn(agent_client, "echo", "one", update_id="send-1")

    assert _reply(repeat) == _reply(first) == "one"
    assert not any(isinstance(item, AgentTurnError) for item, _ in repeat)


async def test_retried_subagent_update_returns_the_original_result(client_and_queue):
    client, queue = client_and_queue
    handle = await client.start_workflow(
        BackendChild.run, AgentConfig(), id=f"dedup-{uuid.uuid4()}", task_queue=queue
    )
    dispatch = SubagentMessage(
        message=AgentMessage(type="ask", payload={"text": "wait-for-join"}), dispatch_id="dispatch"
    )
    update = await handle.start_update(
        SEND_SUBAGENT_MESSAGE_UPDATE,
        dispatch,
        id="parent-activity",
        result_type=MessageResult,
        wait_for_stage=WorkflowUpdateStage.ACCEPTED,
    )
    child = AgentClient(client, handle.id)
    async with asyncio.timeout(10):
        while not (await child.get_status()).turn_active:
            await asyncio.sleep(0.01)
        await child.submit_message("join", {"text": "fail"})
        first = await update.result()
        retry = await handle.execute_update(
            SEND_SUBAGENT_MESSAGE_UPDATE, dispatch, id="parent-activity", result_type=MessageResult
        )
        assert first == retry and first.output == {"text": "ours"} and first.error is None
        events = turn_events(client, handle.id)
        delivered = []
        try:
            async for event in events:
                if event.event.type == AgentEventType.SUBAGENT_MESSAGE_DELIVERED:
                    delivered.append((event.event.dispatch_id, event.message_id))
                if event.event.type == AgentEventType.TURN_END:
                    break
        finally:
            await events.aclose()
        assert delivered == [("dispatch", first.message_id)]


async def test_a_subagent_answer_is_its_own_message_s_in_a_shared_turn(client_and_queue):
    client, task_queue = client_and_queue
    parent = await _start(client, task_queue)
    pending = asyncio.create_task(_turn(parent, "delegate", "wait-for-join"))
    child = await _running_child(client, parent)
    joined = await AgentClient(client, child).submit_message("join", {"text": "fail"})
    items = await pending

    assert _reply(items) == "ours"
    failures = [
        event for event, _ in items
        if isinstance(event, AgentEvent)
        and event.event.type == AgentEventType.MESSAGE_HANDLER_ERROR
    ]
    assert [(e.message_id, e.event.message) for e in failures] == [
        (joined.message_id, "theirs blew up")
    ]


async def test_a_subagent_s_own_failure_fails_the_parent_s_call(client_and_queue):
    client, task_queue = client_and_queue
    items = await _turn(await _start(client, task_queue), "delegate", "fail")

    reply = _reply(items)
    assert reply.startswith("error:SubagentTurnError:") and "ours blew up" in reply
    # The child ran the turn and failed it, so the parent still closes the turn's bracket.
    parent_id = items[0][0].agent_id
    assert (parent_id, AgentEventType.SUBAGENT_REPLY_RECEIVED) in [
        (item.agent_id, item.event.type) for item, _ in items if isinstance(item, AgentEvent)
    ]


async def test_a_rejected_subagent_message_closes_its_own_dispatch(client_and_queue):
    client, queue = client_and_queue
    parent = await _start(client, queue)
    items = await _turn(parent, "delegate", "reject")
    events = [item.event for item, _ in items if isinstance(item, AgentEvent)]
    sent = next(e for e in events if e.type == AgentEventType.SUBAGENT_MESSAGE_SENT)
    closed = next(e for e in events if e.type == AgentEventType.SUBAGENT_REPLY_RECEIVED)
    assert closed.dispatch_id == sent.dispatch_id
    assert closed.outcome == "error" and closed.subagent_turn is None
    assert all(e.type != AgentEventType.SUBAGENT_MESSAGE_DELIVERED for e in events)
    assert _reply(items).startswith("error:UnknownFunction:")
    assert _reply(await _turn(parent, "delegate", "ok")) == "ours"


async def test_a_terminated_subagent_ends_the_parent_s_call(client_and_queue):
    client, task_queue = client_and_queue
    parent = await _start(client, task_queue)
    reply = asyncio.create_task(_turn(parent, "delegate", "hang"))
    child = await _running_child(client, parent)
    await client.get_workflow_handle(child).terminate()

    assert _reply(await reply).startswith("error:SubagentNoReply:")


async def test_a_subagent_closed_mid_turn_still_answers(client_and_queue):
    client, task_queue = client_and_queue
    parent = await _start(client, task_queue)
    reply = asyncio.create_task(_turn(parent, "delegate", "sleep"))
    child = await _running_child(client, parent)
    await client.get_workflow_handle(child).signal("close")

    assert _reply(await reply) == "ours"


async def test_a_workflow_streams_parent_keeps_a_subagent_of_another_backend_on_its_stream(
    client_and_queue,
):
    client, task_queue = client_and_queue
    handle = await client.start_workflow(
        WorkflowStreamsParent.run,
        AgentConfig(),
        id=f"WorkflowStreamsParent-{uuid.uuid4()}",
        task_queue=task_queue,
    )
    items = await _turn(AgentClient(client, handle.id), "delegate", "hi")

    assert _reply(items) == "child:hi"
    # The client merges a subagent's events only from the subagent's own Workflow Streams log.
    events = [item for item, _ in items if isinstance(item, AgentEvent)]
    assert any(event.agent_id != events[0].agent_id for event in events)


async def test_parent_and_child_publish_matching_dispatch_markers_in_order(
    client_and_queue,
):
    client, task_queue = client_and_queue
    items = await _turn(await _start(client, task_queue), "delegate", "hi")

    kinds = [(item.agent_id, item.event.type) for item, _ in items]
    parent_id = kinds[0][0]
    sent = kinds.index((parent_id, AgentEventType.SUBAGENT_MESSAGE_SENT))
    received = kinds.index((parent_id, AgentEventType.SUBAGENT_REPLY_RECEIVED))
    child = [i for i, (agent_id, _) in enumerate(kinds) if agent_id != parent_id]
    assert child and sent < min(child) and max(child) < received
    assert kinds[max(child)][1] == AgentEventType.TURN_END
    delivered = items[min(child)][0]
    assert delivered.event.type == AgentEventType.SUBAGENT_MESSAGE_DELIVERED
    assert delivered.message_id
    assert delivered.event.dispatch_id == items[sent][0].event.dispatch_id
    assert delivered.event.dispatch_id == items[received][0].event.dispatch_id



def _tree_event(agent_id: str, *ancestors: str) -> Any:
    from temporal_agent_harness.harness.contrib_stream import StoredEvent

    event = AgentEvent(
        agent_id=agent_id, turn_id="t", turn_number=1, timestamp=0.0, event=ReplyDelta(text="x")
    )
    return StoredEvent(event=event, ancestor_ids=list(ancestors))


@needs_a_stream
async def test_a_nexus_poll_gives_a_cursor_past_other_agents_records(client_and_queue):
    """A batch with no item of its agent gives a cursor past the records that it read, so a
    later poll doesn't read them again."""
    from temporal_agent_harness.nexus_agent_adapter.generated import PollMessagesInput

    client, task_queue = client_and_queue
    from temporal_agent_harness.harness.contrib_stream import StoredEvent

    stream = await client.create_stream(id=f"tree-{uuid.uuid4()}", body_type=StoredEvent)
    root = await stream.append(_tree_event("root"))
    head = await stream.append(*[_tree_event("root-child") for _ in range(20)])
    assert root.last_offset and head.last_offset
    place = ContribStreamLocation(
        agent_id="root", ancestor_ids=[], stream_id=stream.ref.id, store=stream.ref.store
    )
    out = await _nexus_handler(client, task_queue)._poll_stream(
        "gone",
        place,
        PollMessagesInput(
            session_id="gone",
            cursor=0,
            stream_cursor=f"contrib_stream@{root.last_offset.hex()}",
        ),
        timeout=1.0,
    )
    assert out.items == [] and out.next_cursor == f"contrib_stream@{head.last_offset.hex()}"


@needs_a_stream
async def test_subtree_read_resumes_by_ancestry_without_a_dispatch_prefix(client_and_queue):
    from temporal_agent_harness.harness.contrib_stream import StoredEvent, at_head, read_turn_events

    client, _ = client_and_queue
    stream = await client.create_stream(id=f"tree-{uuid.uuid4()}", body_type=StoredEvent)
    first = await stream.append(_tree_event("a", "r"))
    cursor = first.last_offset.hex()
    place = ContribStreamLocation(
        agent_id="a", ancestor_ids=["r"], stream_id=stream.ref.id, store=stream.ref.store
    )
    await stream.append(_tree_event("a-unrelated", "r"))
    assert await at_head(client, place, cursor)
    await stream.append(_tree_event("grandchild", "r", "a"))
    assert not await at_head(client, place, cursor)
    events = read_turn_events(client, place, workflow_id="gone", after=cursor, subtree=True)
    try:
        event = await anext(events)
        assert event.event.agent_id == "grandchild" and not event.own
        assert await at_head(client, place, event.cursor)
    finally:
        await events.aclose()


@needs_a_stream
async def test_a_cursor_that_the_retention_passed_is_a_cursor_error(client_and_queue):
    from temporal_agent_harness.harness import contrib_stream

    from temporalio.client import StreamConfig

    lane, _ = client_and_queue
    # The Retention is a setting of the Store, so this client has one of its own.
    client = Client(
        **{**lane.config(), "stream_config": StreamConfig(stores=[_short_retention_store()])}
    )
    from temporal_agent_harness.harness.contrib_stream import StoredEvent

    stream = await client.create_stream(id=f"tree-{uuid.uuid4()}", body_type=StoredEvent)
    first = await stream.append(_tree_event("root"))
    await stream.append(_tree_event("root"))
    assert first.last_offset
    # The Retention counts from the close, so the closed Stream expires a second later.
    await stream.close()
    await asyncio.sleep(1.5)
    place = ContribStreamLocation(
        agent_id="root", ancestor_ids=[], stream_id=stream.ref.id, store=stream.ref.store
    )
    with pytest.raises(contrib_stream.TurnCursorError):
        await contrib_stream.check_turn_cursor(client, place, first.last_offset.hex())
    with pytest.raises(contrib_stream.TurnCursorError):
        async for _ in contrib_stream.read_turn_events(
            client, place, workflow_id="gone", after=first.last_offset.hex()
        ):
            pass


@needs_a_stream
async def test_a_cursor_with_an_offset_of_the_wrong_length_is_a_cursor_error(client_and_queue):
    from temporal_agent_harness.harness import contrib_stream

    client, _ = client_and_queue
    from temporal_agent_harness.harness.contrib_stream import StoredEvent

    stream = await client.create_stream(id=f"tree-{uuid.uuid4()}", body_type=StoredEvent)
    await stream.append(_tree_event("root"))
    place = ContribStreamLocation(
        agent_id="root", ancestor_ids=[], stream_id=stream.ref.id, store=stream.ref.store
    )
    # A Store offset has at most 8 bytes, so a 16 byte one is no position on the Stream.
    cursor = "00" * 16
    with pytest.raises(contrib_stream.TurnCursorError):
        await contrib_stream.check_turn_cursor(client, place, cursor)
    with pytest.raises(contrib_stream.TurnCursorError):
        async for _ in contrib_stream.read_turn_events(
            client, place, workflow_id="gone", after=cursor
        ):
            pass


@needs_a_stream
async def test_a_missing_declared_stream_is_unreadable_even_from_the_beginning(client_and_queue):
    from temporal_agent_harness.harness import contrib_stream

    client, _ = client_and_queue
    place = ContribStreamLocation(
        agent_id="root", ancestor_ids=[], stream_id=f"missing-{uuid.uuid4()}", store=STORE
    )
    with pytest.raises(contrib_stream.TurnCursorError):
        await contrib_stream.check_turn_cursor(client, place, "")
    with pytest.raises(contrib_stream.TurnCursorError):
        await contrib_stream.at_head(client, place, "")
    with pytest.raises(contrib_stream.TurnCursorError):
        await anext(contrib_stream.read_turn_events(client, place, workflow_id="gone"))


def _short_retention_store() -> Any:
    """A Store of the lane's kind whose Streams expire one second after their close."""
    retention = timedelta(seconds=1)
    if STORE == "memory":
        from temporalio.testing import MemoryStreamStore

        return MemoryStreamStore(retention=retention)
    from temporalio.contrib.redis.streams import RedisStreamStore

    from temporal_agent_harness.harness.contrib_stream import (
        DEFAULT_REDIS_URL,
        KEY_PREFIX_ENV,
        REDIS_URL_ENV,
    )

    return RedisStreamStore(
        os.environ.get(REDIS_URL_ENV, DEFAULT_REDIS_URL),
        key_prefix=os.environ.get(KEY_PREFIX_ENV) or None,
        retention=retention,
    )


async def test_attach_to_an_agent_terminated_mid_turn_ends(client_and_queue):
    """A terminated run closes nothing on Redis or memory, so the read has to find out."""
    client, task_queue = client_and_queue
    parent = await _start(client, task_queue)
    reply = asyncio.create_task(_turn(parent, "delegate", "hang"))
    await _running_child(client, parent)
    await client.get_workflow_handle(parent.workflow_id).terminate()
    reply.cancel()

    stream = await parent.attach(on_item=lambda item, point: item)
    async with asyncio.timeout(30):
        replayed = [item async for item in stream]
    assert AgentEventType.TURN_END not in [item.event.type for item in replayed]


async def test_attach_replays_setup_patches_after_all_registration_snapshots(client_and_queue):
    client, queue = client_and_queue
    handle = await client.start_workflow(
        SetupStateAgent.run,
        AgentConfig(),
        id=f"setup-state-{uuid.uuid4()}",
        task_queue=queue,
    )
    agent = AgentClient(client, handle.id)
    async with asyncio.timeout(10):
        while not await handle.query(SetupStateAgent.ready):
            await asyncio.sleep(0.01)
        events = await agent.attach(on_item=lambda item, point: (item, point))
        full = [entry async for entry in events]
        assert [event.event.type for event, _ in full] == [
            AgentEventType.STATE_SNAPSHOT,
            AgentEventType.STATE_SNAPSHOT,
            AgentEventType.STATE_PATCH,
        ]
        resumed = await agent.attach(
            resume=full[1][1].encode(), on_item=lambda item, point: item
        )
        assert [event async for event in resumed] == [full[2][0]]


async def test_attach_at_the_head_of_an_idle_agent_gives_nothing(client_and_queue):
    """An idle agent at the supplied resume point has nothing left to replay."""
    client, task_queue = client_and_queue
    agent_client = await _start(client, task_queue)
    turn = await _turn(agent_client, "echo", "hi")

    stream = await agent_client.attach(
        on_item=lambda item, point: item, resume=turn[-1][1].encode()
    )
    async with asyncio.timeout(10):
        assert [item async for item in stream] == []


def _nexus_handler(client: Client, task_queue: str) -> Any:
    # The Bazel build leaves the Nexus adapter out.
    handler = pytest.importorskip(
        "temporal_agent_harness.nexus_agent_adapter.handler", exc_type=ModuleNotFoundError
    )
    return handler.AgentServiceHandler(
        client,
        handler.Config(
            agent_task_queue=task_queue, workflow_name="BackendParent", workflow_id_prefix=""
        ),
    )


async def _poll(handler: Any, workflow_id: str, cursor: str | None) -> Any:
    from temporal_agent_harness.nexus_agent_adapter.generated import PollMessagesInput

    place = await AgentClient(handler._client, workflow_id).get_stream_location()
    return await handler._poll_stream(
        workflow_id,
        place,
        PollMessagesInput(session_id=workflow_id, cursor=0, stream_cursor=cursor),
        timeout=2.0,
    )


@needs_a_stream
async def test_a_nexus_poll_gives_the_last_batch_before_it_says_closed(client_and_queue):
    client, task_queue = client_and_queue
    agent_client = await _start(client, task_queue)
    await _turn(agent_client, "echo", "bye")
    handle = client.get_workflow_handle(agent_client.workflow_id)
    await handle.signal("close")
    await handle.result()
    handler = _nexus_handler(client, task_queue)

    first = await _poll(handler, agent_client.workflow_id, None)
    then = await _poll(handler, agent_client.workflow_id, first.next_cursor)

    assert first.items and not first.closed
    assert not then.items and then.closed


@needs_a_stream
async def test_a_nexus_send_gives_the_cursor_where_its_turn_starts(client_and_queue):
    from temporal_agent_harness.nexus_agent_adapter.generated import (
        SendAgentMessageInput,
        SendAgentMessageInputPayload,
    )

    client, task_queue = client_and_queue
    handler = _nexus_handler(client, task_queue)
    session = f"BackendParent-{uuid.uuid4()}"

    async def send(text: str) -> Any:
        payload = SendAgentMessageInputPayload(additional_properties={"text": text})
        return await handler.send_agent_message(
            SimpleNamespace(request_id=str(uuid.uuid4())),
            SendAgentMessageInput(session_id=session, msg_type="echo", payload=payload),
        )

    await send("one")
    await _turn(AgentClient(client, session), "echo", "two")
    sent = await send("three")
    out = await _poll(handler, session, sent.stream_cursor)

    events = [_payload_converter_event(item.data) for item in out.items]
    assert sent.stream_cursor
    assert {e.turn_number for e in events} == {sent.turn_number}


def _payload_converter_event(data: str) -> AgentEvent:
    import base64

    from temporalio.api.common.v1 import Payload

    payload = Payload()
    payload.ParseFromString(base64.b64decode(data))
    [event] = pydantic_data_converter.payload_converter.from_payloads([payload], [AgentEvent])
    return event


# Agents used by the Workflow Streams replay fixture.
@agent.defn
class ReplayChild:
    @agent.init
    def __init__(self, config: AgentConfig) -> None:
        self._runner = AgentWorkflowRunner(
            config,
            stream_default=WorkflowStreams(),
            approval_policy_default=ToolApprovalPolicy.dangerously_skip_all(),
        )

    @agent.accepts(mid_turn=MidTurn.ENQUEUE)
    async def ask(self, message: TextMessage) -> TextReply:
        """Answer."""
        return TextReply(text="child:" + message.text)


@agent.defn
class ReplayParent:
    @agent.init
    def __init__(self, config: AgentConfig) -> None:
        self._runner = AgentWorkflowRunner(
            config,
            stream_default=WorkflowStreams(),
            approval_policy_default=ToolApprovalPolicy.dangerously_skip_all(),
        )

    @agent.accepts(mid_turn=MidTurn.ENQUEUE)
    async def delegate(self, message: TextMessage) -> TextReply:
        """Ask a subagent twice."""
        handle = await self._runner.start_subagent(
            "child", "ReplayChild", workflow.info().task_queue
        )
        out = await self._runner.run_subagent_turn(handle, "ask", {"text": message.text})
        out = await self._runner.run_subagent_turn(handle, "ask", {"text": out["text"]})
        await self._runner.stop_subagent(handle)
        return TextReply(text=out["text"])


async def test_a_recorded_workflow_streams_session_replays():
    """Replay a recorded Workflow Streams session."""
    recorded = json.loads(
        (Path(__file__).parent / "histories" / "workflow_streams_subagent.json").read_text()
    )
    replayer = Replayer(
        workflows=[ReplayParent, ReplayChild],
        data_converter=pydantic_data_converter,
        workflow_runner=UnsandboxedWorkflowRunner(),
    )
    for name, history in recorded.items():
        await replayer.replay_workflow(WorkflowHistory.from_json(f"wf-{name}", history))


def _contrib_stream_choice() -> StreamBackend:
    with workflow.unsafe.imports_passed_through():
        from temporal_agent_harness.harness.contrib_stream import ContribStream

    return ContribStream()


# The agents of histories/contrib_stream_subagent.json, a session on a memory Stream. The SDK ran
# each create and append in a Local Activity there, so a change to what they publish breaks the
# replay.
@agent.defn
class ContribReplayChild:
    @agent.init
    def __init__(self, config: AgentConfig) -> None:
        self._runner = AgentWorkflowRunner(
            config,
            stream_default=_contrib_stream_choice(),
            approval_policy_default=ToolApprovalPolicy.dangerously_skip_all(),
        )

    @agent.accepts(mid_turn=MidTurn.ENQUEUE)
    async def ask(self, message: TextMessage) -> TextReply:
        """Answer."""
        return TextReply(text="child:" + message.text)


@agent.defn
class ContribReplayParent:
    @agent.init
    def __init__(self, config: AgentConfig) -> None:
        self._runner = AgentWorkflowRunner(
            config,
            stream_default=_contrib_stream_choice(),
            approval_policy_default=ToolApprovalPolicy.dangerously_skip_all(),
        )

    @agent.accepts(mid_turn=MidTurn.ENQUEUE)
    async def delegate(self, message: TextMessage) -> TextReply:
        """Ask a subagent twice."""
        handle = await self._runner.start_subagent(
            "child", "ContribReplayChild", workflow.info().task_queue
        )
        out = await self._runner.run_subagent_turn(handle, "ask", {"text": message.text})
        out = await self._runner.run_subagent_turn(handle, "ask", {"text": out["text"]})
        await self._runner.stop_subagent(handle)
        return TextReply(text=out["text"])


@needs_a_stream
async def test_sandboxed_child_publishes_to_its_parents_store(client_and_queue):
    client, _ = client_and_queue
    queue = f"sandbox-{uuid.uuid4()}"
    async with Worker(
        client,
        task_queue=queue,
        workflows=[ContribReplayParent, ContribReplayChild],
        plugins=[AgentHarnessPlugin()],
    ):
        handle = await client.start_workflow(
            ContribReplayParent.run, AgentConfig(), id=f"sandbox-{uuid.uuid4()}", task_queue=queue
        )
        items = await _turn(AgentClient(client, handle.id), "delegate", "hi")
        assert _reply(items) == "child:child:hi"
        delivered = [
            e for e, _ in items if e.event.type == AgentEventType.SUBAGENT_MESSAGE_DELIVERED
        ]
        assert len(delivered) == 2 and all(e.agent_id != items[0][0].agent_id for e in delivered)
        await handle.signal("close")
        await handle.result()


@needs_a_stream
async def test_a_recorded_contrib_stream_session_replays():
    """A parent and subagent session on a memory Stream replays on this code. The replay takes
    each Stream call's result from its Local Activity marker. It needs a Stream config, since a
    Stream call with none fails the Workflow Task, but it calls no method of the Store."""
    from temporalio.client import StreamConfig
    from temporalio.testing import MemoryStreamStore

    recorded = json.loads(
        (Path(__file__).parent / "histories" / "contrib_stream_subagent.json").read_text()
    )
    histories = {
        name: WorkflowHistory.from_json(f"wf-{name}", history)
        for name, history in recorded.items()
    }
    # The session wrote through the Local Activity that the SDK registers for the memory Store.
    assert {
        activity_type
        for history in histories.values()
        for activity_type in _local_activity_types(history)
    } == {"__temporal_stream_store_call:memory"}
    replayer = Replayer(
        workflows=[ContribReplayParent, ContribReplayChild],
        data_converter=pydantic_data_converter,
        workflow_runner=UnsandboxedWorkflowRunner(),
        stream_config=StreamConfig(stores=[MemoryStreamStore()]),
    )
    for history in histories.values():
        await replayer.replay_workflow(history)


def _local_activity_types(history: WorkflowHistory) -> list[str]:
    """The Activity type of each Local Activity marker in ``history``."""
    types = []
    for event in history.events:
        marker = event.marker_recorded_event_attributes
        if marker.marker_name == "core_local_activity":
            [data] = marker.details["data"].payloads
            types.append(json.loads(data.data)["activity_type"])
    return types


@needs_a_stream
async def test_idle_attach_waits_for_publication_and_its_acknowledgment(client_and_queue):
    from temporalio.client import StreamConfig
    from temporalio.testing import MemoryStreamStore

    class PausedAppend(MemoryStreamStore):
        async def call_from_workflow(self, operation, request, options):
            if operation != "AppendRecords" or not any(
                json.loads(record.body.data)["event"]["event"]["type"] == "turn_end"
                for record in request.records
            ):
                return await super().call_from_workflow(operation, request, options)

            # Separate Store visibility from the workflow receiving its acknowledgment.
            write = asyncio.Event()
            ack = asyncio.Event()
            workflow.set_signal_handler("write_batch", write.set)
            workflow.set_signal_handler("ack_batch", ack.set)
            await write.wait()
            result = await super().call_from_workflow(operation, request, options)
            await ack.wait()
            return result

    server_client, _ = client_and_queue
    client = Client(**{
        **server_client.config(),
        "stream_config": StreamConfig(stores=[PausedAppend()]),
    })
    queue = f"pending-append-{uuid.uuid4()}"
    async with asyncio.timeout(15), Worker(
        client,
        task_queue=queue,
        workflows=[BackendParent],
        plugins=[AgentHarnessPlugin()],
        workflow_runner=UnsandboxedWorkflowRunner(),
    ):
        agent = await _start(client, queue)
        await agent.submit_message("echo", {"text": "answer"})
        handle = client.get_workflow_handle(agent.workflow_id)
        while (status := await agent.get_status()).turn_active or status.current_turn == 0:
            await asyncio.sleep(0.01)
        assert status.stream_pending

        from temporalio.nexus.system.stream_service import StreamRef
        from temporal_agent_harness.harness.stream_reader import ResumePoint

        place = status.stream
        ref = StreamRef(id=place.stream_id, store=place.store)
        head = await client.get_stream(ref).describe()
        cursor = head.last_offset.hex() if head.last_offset else ""
        resume = ResumePoint("contrib_stream", cursor).encode()
        visible = asyncio.Event()

        def received(event, point):
            if event.event.type == AgentEventType.TURN_END:
                visible.set()
            return event.event.type

        events = await agent.attach(resume=resume, on_item=received)

        async def collect():
            return [kind async for kind in events]

        tail = asyncio.create_task(collect())
        try:
            await handle.signal("write_batch")
            await visible.wait()
            assert (await agent.get_status()).stream_pending
            assert not tail.done()
        finally:
            await handle.signal("ack_batch")
        assert (await tail)[-1] == AgentEventType.TURN_END
        assert not (await agent.get_status()).stream_pending
        await handle.signal("close")
        await handle.result()


@needs_a_stream
async def test_startup_waits_for_the_selected_store_before_admission(client_and_queue):
    from temporalio.client import StreamConfig
    from temporalio.testing import MemoryStreamStore

    from temporal_agent_harness.harness.contrib_stream import read_turn_events

    started = asyncio.Event()
    available = asyncio.Event()

    class PausedStore(MemoryStreamStore):
        async def create_stream(self, request):
            started.set()
            await available.wait()
            return await super().create_stream(request)

    selected = PausedStore(name="selected")
    other = MemoryStreamStore(name="other")
    server_client, _ = client_and_queue
    client = Client(**{
        **server_client.config(),
        "stream_config": StreamConfig(stores=[other, selected], store_selector=lambda _: selected),
    })
    queue = f"store-admission-{uuid.uuid4()}"
    async with asyncio.timeout(15), Worker(
        client,
        task_queue=queue,
        workflows=[BackendParent],
        plugins=[AgentHarnessPlugin()],
        workflow_runner=UnsandboxedWorkflowRunner(),
    ):
        agent = await _start(client, queue)
        handle = client.get_workflow_handle(agent.workflow_id)
        await started.wait()
        pending = asyncio.create_task(agent.submit_message("echo", {"text": "answer"}))
        try:
            description = await handle.describe()
            assert await description.memo_value(AGENT_STREAM_MEMO, default=None) is None
            assert not pending.done()
        finally:
            available.set()
        reply = await pending
        place = reply.stream
        assert place.transport == "contrib_stream" and place.store == "selected"
        assert await (await handle.describe()).memo_value(AGENT_STREAM_MEMO) == place.model_dump()
        # The reader has a different default Store and only the recorded name can route the read.
        reader = Client(**{
            **client.config(),
            "stream_config": StreamConfig(stores=[other, selected], store_selector=lambda _: other),
        })
        events = read_turn_events(reader, place, workflow_id=agent.workflow_id)
        try:
            assert (await anext(events)).event.event.type == AgentEventType.MESSAGE_ACCEPTED
        finally:
            await events.aclose()
            await handle.signal("close")
            await handle.result()


@needs_a_stream
async def test_a_root_on_a_worker_with_no_store_fails_at_once_and_says_why(client_and_queue):
    """The create fails the run as non-retryable, with the SDK's text of what the Worker's
    client lacks."""
    client, _ = client_and_queue
    bare = Client(**{**client.config(), "stream_config": None})
    task_queue = f"no-store-{uuid.uuid4()}"
    async with Worker(
        bare,
        task_queue=task_queue,
        workflows=[BackendParent],
        plugins=[AgentHarnessPlugin()],
        workflow_runner=UnsandboxedWorkflowRunner(),
    ):
        handle = await bare.start_workflow(
            BackendParent.run,
            AgentConfig(),
            id=f"BackendParent-{uuid.uuid4()}",
            task_queue=task_queue,
        )
        with pytest.raises(WorkflowFailureError) as raised:
            async with asyncio.timeout(30):
                await handle.result()

    causes = []
    failure: BaseException | None = raised.value.cause
    while failure is not None:
        causes.append(failure)
        failure = failure.__cause__ or getattr(failure, "cause", None)
    # The first is the harness's non-retryable error. Its cause is the SDK's own error.
    missing = next(
        cause
        for cause in causes
        if isinstance(cause, ApplicationError) and cause.type == "StreamConfigError"
    )
    assert missing.non_retryable
    assert missing.message == (
        "The client of this Worker has no Stream Store. "
        "Give one in stream_config=StreamConfig(stores=[...])."
    )


class _FailingDescribe:
    """A client whose ``describe`` fails with ``status``."""

    def __init__(self, status: RPCStatusCode) -> None:
        self._status = status

    def get_workflow_handle(self, workflow_id: str) -> Any:
        return self

    async def describe(self) -> Any:
        raise RPCError("describe failed", self._status, b"")


async def test_describe_keeps_the_reported_location_after_close(client_and_queue):
    client, queue = client_and_queue
    agent = await _start(client, queue)
    reply = await agent.submit_message("echo", {"text": "one"})
    status = await agent.get_status()
    handle = client.get_workflow_handle(agent.workflow_id)
    await handle.signal("close")
    await handle.result()

    declared = await (await handle.describe()).memo_value(AGENT_STREAM_MEMO)
    assert status.stream == reply.stream
    assert declared == reply.stream.model_dump(mode="json")
    assert declared["agent_id"] == status.agent_id
    assert declared["transport"] == ("contrib_stream" if STORE else "workflow_streams")
    if STORE:
        assert declared["store"] == STORE


async def test_only_a_workflow_that_is_gone_ends_a_read():
    if not has_streams_api:
        pytest.skip("needs the SDK's Streams API")
    from temporal_agent_harness.harness.contrib_stream import _ended

    flaky = _FailingDescribe(RPCStatusCode.UNAVAILABLE)
    gone = _FailingDescribe(RPCStatusCode.NOT_FOUND)
    denied = _FailingDescribe(RPCStatusCode.PERMISSION_DENIED)

    # A transient error doesn't end the read, so it asks again later.
    assert not await _ended(flaky, "wf", (None, None))  # type: ignore[arg-type]
    with pytest.raises(RPCError):
        await _ended(denied, "wf", (None, None))  # type: ignore[arg-type]
    with pytest.raises(RPCError):
        await _nexus_handler(flaky, "q")._running("wf")
    assert await _ended(gone, "wf", (None, None))  # type: ignore[arg-type]
    assert not await _nexus_handler(gone, "q")._running("wf")
