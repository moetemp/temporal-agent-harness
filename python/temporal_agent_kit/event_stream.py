"""Agent event publishing and reading across stream backends."""

from __future__ import annotations

import asyncio
from collections.abc import AsyncGenerator, AsyncIterator
from contextlib import aclosing, asynccontextmanager
from dataclasses import dataclass
from datetime import timedelta
from typing import assert_never, cast

from pydantic import TypeAdapter
from temporalio.client import Client, WorkflowExecutionStatus, WorkflowQueryFailedError
from temporalio.service import RPCError, RPCStatusCode
from temporalio.contrib.workflow_streams import WorkflowStreamClient

from temporal_agent_kit.agent_protocol import TURN_EVENTS_TOPIC, AgentEvent
from temporal_agent_kit.stream_backend import (
    STREAM_MEMO,
    EventPublisher,
    StreamItem,
    StreamReadError,
    StreamReader,
)
from temporal_agent_kit.stream_context import (
    StreamCursor,
    StreamLocation,
    StreamsLocation,
    WorkflowStreamsCursor,
    WorkflowStreamsLocation,
)

_OPEN_TIMEOUT = 30.0


@asynccontextmanager
async def activity_publisher(
    location: StreamLocation, interval: timedelta
) -> AsyncIterator[EventPublisher]:
    match location:
        case StreamsLocation():
            from temporal_agent_kit.streams import (
                activity_publisher as streams_publisher,
            )

            async with streams_publisher(location, interval) as publisher:
                yield publisher
        case WorkflowStreamsLocation():
            async with WorkflowStreamClient.from_within_activity(
                batch_interval=interval
            ) as client:
                yield client.topic(TURN_EVENTS_TOPIC, type=AgentEvent)
        case _:
            assert_never(location)


async def stream_location(
    client: Client, workflow_id: str
) -> tuple[StreamLocation, str]:
    handle = client.get_workflow_handle(workflow_id)
    delay = 0.1
    checked_legacy = False
    try:
        async with asyncio.timeout(_OPEN_TIMEOUT):
            while True:
                description = await handle.describe()
                value = await description.memo_value(STREAM_MEMO, None)
                if value is None and not checked_legacy:
                    # Older agents expose the offset query.
                    try:
                        await WorkflowStreamClient.create(
                            client, workflow_id
                        ).get_offset()
                    except WorkflowQueryFailedError:
                        # A new run may still be committing its memo.
                        checked_legacy = True
                    except RPCError as exc:
                        if exc.status != RPCStatusCode.FAILED_PRECONDITION:
                            raise
                    else:
                        return WorkflowStreamsLocation(
                            transport="workflow_streams"
                        ), description.run_id
                if value is not None and value != "opening":
                    return TypeAdapter(StreamLocation).validate_python(
                        value
                    ), description.run_id
                if description.status != WorkflowExecutionStatus.RUNNING:
                    raise StreamReadError(
                        f"Workflow {workflow_id} ended while opening its event stream"
                    )
                await asyncio.sleep(delay)
                delay = min(2.0, delay * 2)
    except TimeoutError as exc:
        raise StreamReadError(
            f"Timed out opening the event stream for {workflow_id}"
        ) from exc


def _workflow_offset(cursor: StreamCursor | None) -> int:
    match cursor:
        case None:
            return 0
        case WorkflowStreamsCursor(from_offset=offset):
            return offset
        case _:
            raise StreamReadError("Workflow Streams requires an inclusive cursor")


class _WorkflowStreamsReader:
    location = WorkflowStreamsLocation(transport="workflow_streams")

    def __init__(self, client: Client, workflow_id: str) -> None:
        self._stream = WorkflowStreamClient.create(client, workflow_id)

    async def get_offset(self) -> StreamCursor | None:
        offset = await self._stream.get_offset()
        return (
            WorkflowStreamsCursor(transport="workflow_streams", from_offset=offset)
            if offset
            else None
        )

    async def is_caught_up(
        self, cursor: StreamCursor | None, head: StreamCursor | None
    ) -> bool:
        return _workflow_offset(cursor) >= _workflow_offset(head)

    def validate_cursor(self, cursor: StreamCursor | None) -> None:
        _workflow_offset(cursor)

    async def subscribe(
        self, *, from_offset: StreamCursor | None = None
    ) -> AsyncGenerator[StreamItem, None]:
        events = self._stream.subscribe(
            topics=[TURN_EVENTS_TOPIC],
            from_offset=_workflow_offset(from_offset),
            result_type=AgentEvent,
            poll_cooldown=timedelta(milliseconds=10),
        )
        # The SDK types its async generator as an iterator.
        async with aclosing(cast(AsyncGenerator, events)) as records:
            async for item in records:
                yield StreamItem(
                    item.data,
                    item.offset,
                    WorkflowStreamsCursor(
                        transport="workflow_streams", from_offset=item.offset + 1
                    ),
                )


@dataclass
class EventStreamClient:
    client: Client
    workflow_id: str

    @classmethod
    def create(cls, client: Client, workflow_id: str) -> EventStreamClient:
        return cls(client, workflow_id)

    async def reader(self) -> StreamReader:
        location, run_id = await stream_location(self.client, self.workflow_id)
        match location:
            case WorkflowStreamsLocation():
                return _WorkflowStreamsReader(self.client, self.workflow_id)
            case StreamsLocation():
                from temporal_agent_kit.streams import StreamsReader

                return StreamsReader(self.client, self.workflow_id, run_id, location)
            case _:
                assert_never(location)

    async def get_offset(self) -> StreamCursor | None:
        return await (await self.reader()).get_offset()

    async def subscribe(
        self, *, from_offset: StreamCursor | None = None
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
