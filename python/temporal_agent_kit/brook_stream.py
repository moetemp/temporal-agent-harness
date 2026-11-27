"""Publish an agent's events to a Temporal Stream Store."""

from __future__ import annotations

import asyncio
from collections.abc import AsyncGenerator, AsyncIterator, Awaitable, Callable
from contextlib import asynccontextmanager
from dataclasses import dataclass
from datetime import timedelta
from typing import Protocol

from temporalio import activity, workflow
from temporalio.client import Client, WorkflowExecutionStatus
from temporalio.exceptions import ApplicationError

from temporal_agent_kit.agent_protocol import AgentEvent
from temporal_agent_kit.stream_backend import (
    BROOK_STREAM_MEMO,
    EventPublisher,
    StreamBackend,
    StreamReadError,
)
from temporal_agent_kit.stream_context import BrookLocation


class _Appended(Protocol):
    @property
    def last_offset(self) -> bytes | None: ...


class _AppendStream(Protocol):
    async def append(self, *records: AgentEvent) -> _Appended: ...


class _Writer:
    def __init__(
        self, append: Callable[..., Awaitable[object]], delay: timedelta = timedelta(0)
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
        return (
            self._task is not None
            and self._task.done()
            and self._task.exception() is not None
        )

    async def flush(self) -> None:
        self._draining.set()
        while self._task is not None:
            task = self._task
            await task
            if task is self._task:
                break


class BrookStream(StreamBackend):
    """Per-agent streams preserve the existing parent and child merge rules."""

    def __init__(self, *, store: str | None = None) -> None:
        self.location: BrookLocation | None = None
        self._announced = False
        self._accepted_offset: int | str = 0
        self._writer = _Writer(self._append)
        workflow.upsert_memo({BROOK_STREAM_MEMO: "opening"})
        self._opening = asyncio.create_task(self._open(store))

    async def _open(self, store: str | None) -> _AppendStream:
        try:
            from temporalio.nexus.system.stream_service import StreamIdConflictPolicy
        except ImportError as exc:
            raise ApplicationError(
                "BrookStream requires the Temporal SDK with Stream Store support",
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
        self.location = BrookLocation(store=stream.ref.store, stream_id=stream.ref.id)
        return stream

    async def _append(self, *events: AgentEvent) -> None:
        stream = await self._opening
        result = await stream.append(*events)
        if result.last_offset:
            self._accepted_offset = _cursor(result.last_offset)

    @property
    def publisher(self) -> EventPublisher:
        return self._writer

    def accepted_offset(self) -> int | str:
        return self._accepted_offset

    @property
    def failed(self) -> bool:
        return self._writer.failed or (
            self._opening.done() and self._opening.exception() is not None
        )

    async def flush(self) -> None:
        await self._opening
        await self._writer.flush()
        if not self._announced:
            # A reader attaching to an idle new agent must see its initial state snapshots.
            assert self.location is not None
            workflow.upsert_memo({BROOK_STREAM_MEMO: self.location.model_dump()})
            self._announced = True


@asynccontextmanager
async def activity_publisher(
    location: BrookLocation, batch_interval: timedelta
) -> AsyncIterator[EventPublisher]:
    from temporalio.nexus.system.stream_service import StreamRef

    stream = activity.client().get_stream(
        StreamRef(id=location.stream_id, store=location.store), body_type=AgentEvent
    )
    writer = _Writer(stream.append, batch_interval)
    try:
        yield writer
    finally:
        await writer.flush()


@dataclass(frozen=True)
class BrookItem:
    offset: str
    data: AgentEvent


def _cursor(offset: bytes) -> str:
    return "brook:" + offset.hex()


def _offset(cursor: int | str) -> bytes | None:
    if cursor == 0:
        return None
    if isinstance(cursor, str) and cursor.startswith("brook:"):
        try:
            offset = bytes.fromhex(cursor.removeprefix("brook:"))
        except ValueError as exc:
            raise StreamReadError("Invalid Brook resume cursor") from exc
        if offset and _cursor(offset) == cursor:
            return offset
    raise StreamReadError("Expected zero or a Brook resume cursor")


class BrookReader:
    def __init__(
        self, client: Client, workflow_id: str, location: BrookLocation
    ) -> None:
        from temporalio.nexus.system.stream_service import StreamRef

        self._stream = client.get_stream(
            StreamRef(id=location.stream_id, store=location.store), body_type=AgentEvent
        )
        self._workflow = client.get_workflow_handle(workflow_id)

    def validate_cursor(self, cursor: int | str) -> None:
        _offset(cursor)

    async def get_offset(self) -> int | str:
        head = (await self._stream.describe()).last_offset
        return _cursor(head) if head else 0

    async def subscribe(
        self, *, from_offset: int | str = 0
    ) -> AsyncGenerator[BrookItem, None]:
        offset = _offset(from_offset)
        closed = False
        while True:
            try:
                page = await self._stream.read_page(
                    from_offset=offset, wait=None if closed else timedelta(seconds=1)
                )
                if not page.records:
                    if closed:
                        return
                    # A final append may land between the empty read and workflow completion.
                    info = await self._workflow.describe()
                    closed = info.status != WorkflowExecutionStatus.RUNNING
            except Exception as exc:
                raise StreamReadError(
                    f"Could not read Brook stream {self._stream.ref.id}"
                ) from exc
            for record in page.records:
                offset = record.offset
                yield BrookItem(_cursor(offset), record.body)
