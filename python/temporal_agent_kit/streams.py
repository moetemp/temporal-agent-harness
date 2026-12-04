"""Publish an agent's events to a Temporal Stream Store."""

from __future__ import annotations

import asyncio
from collections.abc import AsyncGenerator, AsyncIterator, Awaitable, Callable
from contextlib import asynccontextmanager
from datetime import timedelta
from typing import Protocol

from temporalio import activity, workflow
from temporalio.client import Client, WorkflowExecutionStatus
from temporalio.exceptions import ApplicationError

from temporal_agent_kit.agent_protocol import AgentEvent
from temporal_agent_kit.stream_backend import (
    STREAM_MEMO,
    EventPublisher,
    StreamBackend,
    StreamItem,
    StreamReadError,
)
from temporal_agent_kit.stream_context import (
    StreamCursor,
    StreamsCursor,
    StreamsLocation,
)


class _Appended(Protocol):
    @property
    def last_offset(self) -> bytes | None: ...


class _AppendStream(Protocol):
    async def append(self, *records: AgentEvent) -> _Appended: ...


_DRAIN_UPDATE = "agent_kit_drain_stream"


def _failed(task: asyncio.Task) -> bool:
    return task.done() and (task.cancelled() or task.exception() is not None)


class _Writer:
    def __init__(
        self,
        append: Callable[..., Awaitable[object]],
        delay: timedelta = timedelta(0),
    ) -> None:
        self._append = append
        self._delay = delay.total_seconds()
        self._pending: list[AgentEvent] = []
        self._draining = asyncio.Event()
        self._task: asyncio.Task[None] | None = None

    def publish(self, value: AgentEvent) -> None:
        self._pending.append(value)
        if self._task is None or self._task.done():
            if self._task is not None:
                self._task.result()
            self._task = asyncio.create_task(self._write())

    async def _write(self) -> None:
        while self._pending:
            if self._delay > 0:
                try:
                    await asyncio.wait_for(self._draining.wait(), self._delay)
                except TimeoutError:
                    pass
            # The SDK's default append limit is 1000 records.
            batch = self._pending[:1000]
            await self._append(*batch)
            del self._pending[: len(batch)]

    @property
    def failed(self) -> bool:
        return self._task is not None and _failed(self._task)

    async def flush(self) -> None:
        self._draining.set()
        while self._task is not None:
            task = self._task
            await asyncio.shield(task)
            if task is self._task:
                break


class Streams(StreamBackend):
    """Per-agent streams preserve the existing parent and child merge rules."""

    def __init__(self, *, store: str | None = None) -> None:
        self._location: StreamsLocation | None = None
        self._announced = False
        self._accepted_offset: StreamsCursor | None = None
        self._writer = _Writer(self._append)
        workflow.set_update_handler(_DRAIN_UPDATE, self._writer.flush)
        workflow.upsert_memo({STREAM_MEMO: "opening"})
        self._opening = asyncio.create_task(self._open(store))

    async def _open(self, store: str | None) -> _AppendStream:
        try:
            from temporalio.nexus.system.stream_service import StreamIdConflictPolicy
        except ImportError as exc:
            raise ApplicationError(
                "Streams requires the Temporal SDK with Stream Store support",
                non_retryable=True,
            ) from exc

        info = workflow.info()
        stream = await workflow.create_stream(
            id=f"{info.workflow_id}/{info.run_id}/events",
            store=store,
            body_type=AgentEvent,
            id_conflict_policy=StreamIdConflictPolicy.StreamIdConflictPolicyUseExisting,
        )
        if not stream.ref.store:
            raise RuntimeError(
                "The Stream Store returned a reference without a store name"
            )
        self._location = StreamsLocation(
            transport="streams", store=stream.ref.store, stream_id=stream.ref.id
        )
        return stream

    async def _append(self, *events: AgentEvent) -> None:
        stream = await asyncio.shield(self._opening)
        result = await stream.append(*events)
        if result.last_offset:
            self._accepted_offset = StreamsCursor(
                transport="streams", after_offset=result.last_offset.hex()
            )

    @property
    def publisher(self) -> EventPublisher:
        return self._writer

    @property
    def location(self) -> StreamsLocation:
        if self._location is None:
            raise RuntimeError("The event stream is still opening")
        return self._location

    def accepted_offset(self) -> StreamsCursor | None:
        return self._accepted_offset

    @property
    def failed(self) -> bool:
        return self._writer.failed or _failed(self._opening)

    async def flush(self) -> None:
        await asyncio.shield(self._opening)
        await self._writer.flush()
        if not self._announced:
            # A reader attaching to an idle new agent must see its initial state snapshots.
            workflow.upsert_memo({STREAM_MEMO: self.location.model_dump()})
            self._announced = True


@asynccontextmanager
async def activity_publisher(
    location: StreamsLocation, batch_interval: timedelta
) -> AsyncIterator[EventPublisher]:
    from temporalio.nexus.system.stream_service import StreamRef

    info = activity.info()
    if not info.workflow_id or not info.workflow_run_id:
        raise RuntimeError("An event publisher requires a workflow activity")
    client = activity.client()
    # A workflow can publish after it hands a tool its context.
    await client.get_workflow_handle(
        info.workflow_id, run_id=info.workflow_run_id
    ).execute_update(_DRAIN_UPDATE)
    stream = client.get_stream(
        StreamRef(id=location.stream_id, store=location.store), body_type=AgentEvent
    )
    writer = _Writer(stream.append, batch_interval)
    try:
        yield writer
    finally:
        await writer.flush()


def _offset(cursor: StreamCursor | None) -> bytes | None:
    match cursor:
        case None:
            return None
        case StreamsCursor(after_offset=position):
            return bytes.fromhex(position)
        case _:
            raise StreamReadError("Streams requires an exclusive Store cursor")


class StreamsReader:
    def __init__(
        self, client: Client, workflow_id: str, run_id: str, location: StreamsLocation
    ) -> None:
        from temporalio.nexus.system.stream_service import StreamRef

        self.location = location
        self._stream = client.get_stream(
            StreamRef(id=location.stream_id, store=location.store), body_type=AgentEvent
        )
        self._workflow = client.get_workflow_handle(workflow_id, run_id=run_id)

    def validate_cursor(self, cursor: StreamCursor | None) -> None:
        _offset(cursor)

    async def get_offset(self) -> StreamCursor | None:
        head = (await self._stream.describe()).last_offset
        return (
            StreamsCursor(transport="streams", after_offset=head.hex())
            if head
            else None
        )

    async def is_caught_up(
        self, cursor: StreamCursor | None, head: StreamCursor | None
    ) -> bool:
        offset, limit = _offset(cursor), _offset(head)
        return (offset or b"") >= (limit or b"")

    async def subscribe(
        self, *, from_offset: StreamCursor | None = None
    ) -> AsyncGenerator[StreamItem, None]:
        offset = _offset(from_offset)
        closed = False
        while True:
            try:
                page = await self._stream.read_page(
                    after_offset=offset, wait=None if closed else timedelta(seconds=1)
                )
                if not page.records:
                    if closed:
                        return
                    # A final append may land between the empty read and workflow completion.
                    info = await self._workflow.describe()
                    closed = info.status != WorkflowExecutionStatus.RUNNING
            except Exception as exc:
                raise StreamReadError(
                    f"Could not read event stream {self._stream.ref.id}"
                ) from exc
            for record in page.records:
                offset = record.offset
                yield StreamItem(
                    record.body,
                    offset.hex(),
                    StreamsCursor(transport="streams", after_offset=offset.hex()),
                )
