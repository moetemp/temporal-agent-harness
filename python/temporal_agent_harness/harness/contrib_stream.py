"""Publish and read an agent tree on one Stream Store stream."""

from __future__ import annotations

import asyncio
import os
import re
from collections.abc import AsyncGenerator, AsyncIterator, Callable, Iterator
from contextlib import asynccontextmanager
from dataclasses import dataclass
from datetime import timedelta
from typing import Protocol
from urllib.parse import quote

from temporalio import activity, workflow
from temporalio.api.enums.v1 import StreamErrorReason
from temporalio.client import (
    Client,
    StreamConfig,
    StreamStore,
    StreamStoreCallOptions,
    WorkflowExecutionStatus,
)
from temporalio.common import RetryPolicy
from temporalio.exceptions import ApplicationError, FailureError, StreamConfigError, StreamError
from temporalio.nexus.system.stream_service import (
    AppendRecordsResponse,
    ReadRecordsResponse,
    StreamIdConflictPolicy,
    StreamRef,
)
from temporalio.nexus.system.stream_service.client import Stream
from temporalio.service import RPCError, RPCStatusCode

from temporal_agent_harness.harness._contrib_stream_parts import (
    MAX_APPEND_RECORDS,
    AppendBuffer,
)
from temporal_agent_harness.harness.agent_protocol import (
    AgentEvent,
    ContribStreamLocation,
)
from temporal_agent_harness.harness.stream_context import TurnStreamContext

STORE_ENV = "STREAMS_STORE"
REDIS_URL_ENV = "STREAMS_REDIS_URL"
KEY_PREFIX_ENV = "STREAMS_KEY_PREFIX"
DEFAULT_REDIS_URL = "redis://127.0.0.1:6379"
# A workflow can end without closing its Store stream.
_LIVENESS_CHECK = timedelta(seconds=5)
_BAD_CURSOR = frozenset(
    {
        StreamErrorReason.STREAM_ERROR_REASON_OFFSET_TOO_HIGH,
        StreamErrorReason.STREAM_ERROR_REASON_EXPIRED,
        StreamErrorReason.STREAM_ERROR_REASON_NOT_FOUND,
        StreamErrorReason.STREAM_ERROR_REASON_INVALID,
    }
)
_TRANSIENT = frozenset(
    {
        RPCStatusCode.UNAVAILABLE,
        RPCStatusCode.DEADLINE_EXCEEDED,
        RPCStatusCode.RESOURCE_EXHAUSTED,
        RPCStatusCode.ABORTED,
    }
)
# Every client of this process shares one memory Store, so they all see the same Streams.
_memory: StreamStore | None = None
# A Store outage pauses workflow writes and root admission until the call succeeds.
_HOLD_ON_OUTAGE = StreamStoreCallOptions(
    start_to_close_timeout=timedelta(seconds=60),
    retry_policy=RetryPolicy(maximum_attempts=0),
)


_STREAM_NAME = "agent_events"


class TurnCursorError(ValueError):
    """A turn cursor that is not a position on the agent's Stream."""


def stream_config_from_env() -> StreamConfig | None:
    """Configure the client and its workers from STREAMS_STORE.

    Use memory for one process, or Redis for a Store shared by several processes. Redis reads
    STREAMS_REDIS_URL and STREAMS_KEY_PREFIX. An unset STREAMS_STORE disables this transport.
    """
    global _memory
    kind = os.environ.get(STORE_ENV)
    if not kind:
        return None
    store: StreamStore
    if kind == "memory":
        from temporalio.testing import MemoryStreamStore

        if _memory is None:
            _memory = MemoryStreamStore()
        store = _memory
    elif kind == "redis":
        from temporalio.contrib.redis.streams import RedisStreamStore

        store = RedisStreamStore(
            os.environ.get(REDIS_URL_ENV, DEFAULT_REDIS_URL),
            key_prefix=os.environ.get(KEY_PREFIX_ENV) or None,
        )
    else:
        raise ValueError(f"{STORE_ENV}={kind!r} is not a Stream Store")
    return StreamConfig(stores=[store], workflow_call_options=_HOLD_ON_OUTAGE)


class ContribStream:
    """Use the worker's configured Stream Store for a root agent and its descendants."""

    def open_sink(self, agent_id: str) -> ContribSink:
        info = workflow.info()
        sink = ContribSink(None, None)
        stream_id = _stream_id(info.workflow_id, info.first_execution_run_id)
        sink._opening = asyncio.ensure_future(sink._open(stream_id, agent_id))
        return sink


@dataclass(frozen=True)
class StoredEvent:
    """A resumed subtree read must know the writer's ancestry from its first record."""

    event: AgentEvent
    ancestor_ids: list[str]


def _ref(place: ContribStreamLocation) -> StreamRef[StoredEvent]:
    return StreamRef(id=place.stream_id, store=place.store)


class _WorkflowStream(Protocol):
    """What the sink uses of the Stream that ``workflow.create_stream`` or ``get_stream`` gives."""

    ref: StreamRef[StoredEvent]

    async def append(self, *records: StoredEvent) -> AppendRecordsResponse: ...


class ContribSink:
    """Batch workflow writes through one writer to preserve publication order."""

    def __init__(self, stream: _WorkflowStream | None, place: ContribStreamLocation | None) -> None:
        self._stream = stream
        self.place = place
        self._newest: bytes | None = None
        self._queue: list[AgentEvent] = []
        self._writer: asyncio.Task[None] | None = None
        self._opening: asyncio.Future[None] | None = None

    def publish(self, event: AgentEvent) -> None:
        self._queue.append(event)
        self._wake()

    async def opened(self) -> None:
        if self._opening is not None:
            await self._opening

    @property
    def is_settled(self) -> bool:
        return (
            (self._opening is None or self._opening.done())
            and not self._queue
            and self._writer is None
        )

    async def settled(self) -> None:
        if self._opening is not None:
            await workflow.wait([self._opening])
        while self._writer is not None:
            await workflow.wait([self._writer])

    def accepted_offset(self) -> int:
        return 0

    def accepted_cursor(self) -> str:
        return self._newest.hex() if self._newest is not None else ""

    def child_place(self, agent_id: str) -> ContribStreamLocation:
        assert self.place is not None
        return self.place.model_copy(
            update={
                "agent_id": agent_id,
                "ancestor_ids": [*self.place.ancestor_ids, self.place.agent_id],
            }
        )

    async def _open(self, stream_id: str, agent_id: str) -> None:
        try:
            stream = await workflow.create_stream(
                id=stream_id,
                body_type=StoredEvent,
                id_conflict_policy=StreamIdConflictPolicy.StreamIdConflictPolicyUseExisting,
            )
        except StreamConfigError as err:
            # Invalid worker configuration should fail the run instead of retrying its task.
            raise ApplicationError(str(err), type="StreamConfigError", non_retryable=True) from err
        self._stream = stream
        assert stream.ref.store is not None
        self.place = ContribStreamLocation(
            agent_id=agent_id, ancestor_ids=[], store=stream.ref.store, stream_id=stream.ref.id
        )
        self._wake()

    def _wake(self) -> None:
        if self._stream is not None and self._writer is None and self._queue:
            self._writer = asyncio.create_task(self._write(self._stream))

    async def _write(self, stream: _WorkflowStream) -> None:
        try:
            while self._queue:
                batch = self._queue[:MAX_APPEND_RECORDS]
                del self._queue[:MAX_APPEND_RECORDS]
                try:
                    assert self.place is not None
                    records = [
                        StoredEvent(event=event, ancestor_ids=self.place.ancestor_ids)
                        for event in batch
                    ]
                    written = await stream.append(*records)
                except (FailureError, StreamConfigError) as err:
                    # Keep the agent running after a permanent refusal of the live-view batch.
                    workflow.logger.warning(
                        "%d agent events were not written to their Stream: %s", len(batch), err
                    )
                    continue
                offset = written.last_offset
                if offset and (self._newest is None or offset > self._newest):
                    self._newest = offset
        finally:
            self._writer = None


def open_place(place: ContribStreamLocation) -> ContribSink:
    return ContribSink(workflow.get_stream(_ref(place), body_type=StoredEvent), place)


def _stream_id(workflow_id: str, first_run_id: str) -> str:
    # The first run id isolates a reused workflow id from the previous chain.
    return ":".join(quote(part, safe="") for part in (workflow_id, first_run_id, _STREAM_NAME))


@asynccontextmanager
async def activity_publisher(
    context: TurnStreamContext, *, max_delay: timedelta
) -> AsyncIterator[AppendBuffer[AgentEvent]]:
    """Flush buffered events on exit so a completed activity has published its final event."""
    place = context.stream
    assert place is not None and place.transport == "contrib_stream"
    stream = activity.client().get_stream(_ref(place), body_type=StoredEvent)

    async def append(*batch: AgentEvent) -> None:
        await stream.append(*(StoredEvent(event=e, ancestor_ids=place.ancestor_ids) for e in batch))

    async with AppendBuffer[AgentEvent](append, max_delay=max_delay) as events:
        yield events


@dataclass(frozen=True)
class TurnItem:
    """One event a read gives, with where it is on the Stream."""

    event: AgentEvent
    cursor: str
    own: bool


def parse_cursor(cursor: str) -> bytes | None:
    if not cursor:
        return None
    if re.fullmatch(r"(?:[0-9a-f]{2})+", cursor) is None:
        raise TurnCursorError(f"invalid Store cursor {cursor!r}")
    return bytes.fromhex(cursor)


def _client_stream(client: Client, place: ContribStreamLocation) -> Stream[StoredEvent]:
    return client.get_stream(_ref(place), body_type=StoredEvent)


async def at_head(client: Client, place: ContribStreamLocation, cursor: str) -> bool:
    """True when this subtree has no unread records."""
    records = _client_stream(client, place).iter_read(from_offset=parse_cursor(cursor))
    try:
        async for page in records:
            for record in page.records:
                body = record.body
                if body.event.agent_id == place.agent_id or place.agent_id in body.ancestor_ids:
                    return False
    except StreamError as err:
        if err.reason in _BAD_CURSOR:
            raise TurnCursorError(str(err)) from err
        raise
    finally:
        await records.aclose()
    return True


async def check_turn_cursor(client: Client, place: ContribStreamLocation, after: str) -> None:
    """Validate the cursor before opening a streaming response."""
    offset = parse_cursor(after)
    try:
        await _client_stream(client, place).read(from_offset=offset, max_records=1)
    except StreamError as err:
        if err.reason not in _BAD_CURSOR:
            raise
        raise TurnCursorError(str(err)) from err


async def read_turn_events(
    client: Client,
    place: ContribStreamLocation,
    *,
    workflow_id: str,
    after: str = "",
    subtree: bool = False,
    on_cursor: Callable[[str], None] | None = None,
) -> AsyncGenerator[TurnItem, None]:
    """Read this agent or its subtree, then tail until the stream or workflow closes.

    on_cursor advances past every record, including records excluded by the subtree filter.
    """
    position = parse_cursor(after)
    stream = _client_stream(client, place)
    owner = place.owner()

    def take(page: ReadRecordsResponse[StoredEvent]) -> Iterator[TurnItem]:
        nonlocal position
        for record in page.records:
            position = record.offset
            cursor = record.offset.hex()
            if on_cursor is not None:
                on_cursor(cursor)
            body = record.body
            own = body.event.agent_id == place.agent_id
            if own or (subtree and place.agent_id in body.ancestor_ids):
                yield TurnItem(event=body.event, cursor=cursor, own=own)

    try:
        pages = stream.iter_read(from_offset=position, wait=_LIVENESS_CHECK)
        try:
            async for page in pages:
                for item in take(page):
                    yield item
                if page.done:
                    return
                if not page.records and await _ended(client, workflow_id, owner):
                    break
        finally:
            await pages.aclose()

        # A final append can land between an empty read and the workflow description.
        rest = stream.iter_read(from_offset=position)
        try:
            async for page in rest:
                for item in take(page):
                    yield item
        finally:
            await rest.aclose()
    except StreamError as err:
        if err.reason in _BAD_CURSOR:
            raise TurnCursorError(str(err)) from err
        raise


async def _ended(client: Client, workflow_id: str, owner: tuple[str | None, str | None]) -> bool:
    """Whether the read's agent or the Stream's owner chain is known to have ended."""
    for wid, first_run_id in ((workflow_id, None), owner):
        if not wid:
            continue
        try:
            description = await client.get_workflow_handle(wid).describe()
        except RPCError as err:
            # Only a missing workflow confirms that no more events will arrive.
            if err.status == RPCStatusCode.NOT_FOUND:
                return True
            if err.status in _TRANSIENT:
                continue
            raise
        info = description.raw_description.workflow_execution_info
        if first_run_id and info.first_run_id and info.first_run_id != first_run_id:
            return True
        if description.status != WorkflowExecutionStatus.RUNNING:
            return True
    return False
