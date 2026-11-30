"""Agent event publishing and reading across stream backends."""

from __future__ import annotations

import asyncio
from collections.abc import AsyncGenerator, AsyncIterator
from contextlib import aclosing, asynccontextmanager
from dataclasses import dataclass
from datetime import timedelta
from typing import cast

from temporalio.client import Client, WorkflowExecutionStatus
from temporalio.contrib.workflow_streams import WorkflowStream
from temporalio.contrib.workflow_streams import WorkflowStreamClient as WorkflowStreams

from temporal_agent_kit.agent_protocol import TURN_EVENTS_TOPIC, AgentEvent
from temporal_agent_kit.stream_backend import (
    STREAM_MEMO,
    EventPublisher,
    StreamBackend,
    StreamItem,
    StreamReadError,
    StreamReader,
)
from temporal_agent_kit.stream_context import StreamLocation


class _WorkflowStreamsBackend(StreamBackend):
    def __init__(self, stream: WorkflowStream) -> None:
        self._stream = stream
        self._topic = stream.topic(TURN_EVENTS_TOPIC, type=AgentEvent)

    @property
    def publisher(self) -> EventPublisher:
        return self._topic

    def accepted_offset(self) -> int:
        return self._stream._on_offset()


def stream_backend(stream: StreamBackend | WorkflowStream | None) -> StreamBackend:
    if stream is None:
        from temporal_agent_kit.streams import Streams

        return Streams()
    if isinstance(stream, StreamBackend):
        return stream
    return _WorkflowStreamsBackend(stream)


@asynccontextmanager
async def activity_publisher(
    location: StreamLocation | None, interval: timedelta
) -> AsyncIterator[EventPublisher]:
    if location is not None:
        from temporal_agent_kit.streams import (
            activity_publisher as streams_publisher,
        )

        async with streams_publisher(location, interval) as publisher:
            yield publisher
    else:
        async with WorkflowStreams.from_within_activity(
            batch_interval=interval
        ) as client:
            yield client.topic(TURN_EVENTS_TOPIC, type=AgentEvent)


def next_offset(offset: int | str) -> int | str:
    return offset + 1 if isinstance(offset, int) else offset


async def stream_location(client: Client, workflow_id: str) -> tuple[StreamLocation, str] | None:
    handle = client.get_workflow_handle(workflow_id)
    while True:
        description = await handle.describe()
        value = await description.memo_value(STREAM_MEMO, None)
        if value is None:
            return None
        if value != "opening":
            return StreamLocation.model_validate(value), description.run_id
        if description.status != WorkflowExecutionStatus.RUNNING:
            raise RuntimeError(
                f"Workflow {workflow_id} ended while opening its event stream"
            )
        await asyncio.sleep(0.1)


class _WorkflowStreamsReader:
    def __init__(self, client: Client, workflow_id: str) -> None:
        self._stream = WorkflowStreams.create(client, workflow_id)

    async def get_offset(self) -> int:
        return await self._stream.get_offset()

    async def is_caught_up(self, cursor: int | str, head: int | str) -> bool:
        self.validate_cursor(cursor)
        assert isinstance(cursor, int) and isinstance(head, int)
        return cursor >= head

    def validate_cursor(self, cursor: int | str) -> None:
        if not isinstance(cursor, int):
            raise StreamReadError("Workflow Streams requires an integer offset")

    def subscribe(
        self, *, from_offset: int | str = 0
    ) -> AsyncGenerator[StreamItem, None]:
        self.validate_cursor(from_offset)
        assert isinstance(from_offset, int)
        events = self._stream.subscribe(
            topics=[TURN_EVENTS_TOPIC],
            from_offset=from_offset,
            result_type=AgentEvent,
            poll_cooldown=timedelta(milliseconds=10),
        )
        # The SDK types its async generator as an iterator. Consumers close it on unmount.
        return cast(AsyncGenerator[StreamItem, None], events)


@dataclass
class EventStreamClient:
    client: Client
    workflow_id: str

    @classmethod
    def create(cls, client: Client, workflow_id: str) -> EventStreamClient:
        return cls(client, workflow_id)

    async def reader(self) -> StreamReader:
        resolved = await stream_location(self.client, self.workflow_id)
        if resolved is None:
            return _WorkflowStreamsReader(self.client, self.workflow_id)
        from temporal_agent_kit.streams import StreamsReader

        location, run_id = resolved
        return StreamsReader(self.client, self.workflow_id, run_id, location)

    async def get_offset(self) -> int | str:
        return await (await self.reader()).get_offset()

    async def subscribe(
        self, *, from_offset: int | str = 0
    ) -> AsyncGenerator[StreamItem, None]:
        try:
            reader = await self.reader()
        except Exception as exc:
            raise StreamReadError(
                f"Could not open the stream for {self.workflow_id}"
            ) from exc
        async with aclosing(reader.subscribe(from_offset=from_offset)) as events:
            async for item in events:
                yield item
