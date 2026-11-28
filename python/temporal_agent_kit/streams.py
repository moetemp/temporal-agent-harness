"""Publish an agent's events to a Temporal Stream Store."""

from __future__ import annotations

import asyncio
from collections.abc import AsyncGenerator, AsyncIterator, Awaitable, Callable
from contextlib import asynccontextmanager
from dataclasses import dataclass
from datetime import timedelta
from typing import Protocol, TypeVar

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


_T = TypeVar("_T")


def _shared(task: asyncio.Task[_T], shield: bool) -> asyncio.Future[_T]:
    return asyncio.shield(task) if shield else task


def _failed(task: asyncio.Task[_T]) -> bool:
    return task.done() and (task.cancelled() or task.exception() is not None)


class _Writer:
    def __init__(
        self,
        append: Callable[..., Awaitable[object]],
        delay: timedelta = timedelta(0),
        *,
        shield: bool = True,
    ) -> None:
        self._append = append
        self._shield = shield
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
            await _shared(task, self._shield)
            if task is self._task:
                break


class Streams(StreamBackend):
    """Per-agent streams preserve the existing parent and child merge rules."""

    def __init__(self, *, store: str | None = None) -> None:
        self.location: BrookLocation | None = None
        self._announced = False
        self._accepted_offset: int | str = 0
        # Shielding adds a scheduling turn, so replay keeps the recorded wait behavior.
        self._shield = workflow.patched("agent-kit-shield-stream-writes")
        self._writer = _Writer(self._append, shield=self._shield)
        workflow.upsert_memo({BROOK_STREAM_MEMO: "opening"})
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
        self.location = BrookLocation(store=stream.ref.store, stream_id=stream.ref.id)
        return stream

    async def _append(self, *events: AgentEvent) -> None:
        stream = await _shared(self._opening, self._shield)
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
        return self._writer.failed or _failed(self._opening)

    async def flush(self) -> None:
        await _shared(self._opening, self._shield)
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
            raise StreamReadError("Invalid Streams resume cursor") from exc
        if offset and _cursor(offset) == cursor:
            return offset
    raise StreamReadError("Expected zero or a Streams resume cursor")


class BrookReader:
    def __init__(
        self, client: Client, workflow_id: str, run_id: str, location: BrookLocation
    ) -> None:
        from temporalio.nexus.system.stream_service import StreamRef

        self._stream = client.get_stream(
            StreamRef(id=location.stream_id, store=location.store), body_type=AgentEvent
        )
        self._workflow = client.get_workflow_handle(workflow_id, run_id=run_id)

    def validate_cursor(self, cursor: int | str) -> None:
        _offset(cursor)

    async def get_offset(self) -> int | str:
        head = (await self._stream.describe()).last_offset
        return _cursor(head) if head else 0

    async def is_caught_up(self, cursor: int | str, head: int | str) -> bool:
        offset, limit = _offset(cursor), _offset(head)
        if offset == limit:
            return True
        if offset is None:
            return False
        # A described head can be a checkpoint after the last Record.
        while True:
            page = await self._stream.read_page(after_offset=offset, max_records=1)
            if page.records:
                return limit is None or page.records[0].offset > limit
            next_offset = page.last_offset
            if not next_offset or next_offset == offset or limit is None or next_offset >= limit:
                return True
            offset = next_offset

    async def subscribe(
        self, *, from_offset: int | str = 0
    ) -> AsyncGenerator[BrookItem, None]:
        offset = _offset(from_offset)
        closed = False
        while True:
            try:
                page = await self._stream.read_page(
                    after_offset=offset, wait=None if closed else timedelta(seconds=1)
                )
                if not page.records:
                    if closed and (not page.last_offset or page.last_offset == offset):
                        return
                    # A final append may land between the empty read and workflow completion.
                    if not closed:
                        info = await self._workflow.describe()
                        closed = info.status != WorkflowExecutionStatus.RUNNING
            except Exception as exc:
                raise StreamReadError(
                    f"Could not read event stream {self._stream.ref.id}"
                ) from exc
            for record in page.records:
                offset = record.offset
                yield BrookItem(_cursor(offset), record.body)
            offset = page.last_offset or offset
