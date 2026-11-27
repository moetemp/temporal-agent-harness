from __future__ import annotations

import contextlib
from collections.abc import AsyncGenerator, Callable
from dataclasses import dataclass
from typing import Literal, Protocol

from pydantic import TypeAdapter
from temporalio.client import Client
from temporalio.contrib.workflow_streams import WorkflowStreamClient

from temporal_agent_harness.harness.agent_protocol import (
    AGENT_STREAM_MEMO,
    AgentEvent,
    AgentEventType,
    AgentStream,
    ContribStreamLocation,
)
from temporal_agent_harness.harness.stream_merge import merge_stream, select_live, select_replay
from temporal_agent_harness.harness.stream_merge.cursor import Cursor

Transport = Literal["workflow_streams", "contrib_stream"]


class TurnCursorError(ValueError):
    pass


class StreamNotReadyError(RuntimeError):
    pass


@dataclass(frozen=True)
class ResumePoint:
    transport: Transport | None = None
    cursor: str = ""

    def encode(self) -> str:
        if self.transport is None:
            if self.cursor:
                raise TurnCursorError("A resume cursor needs its transport")
            return ""
        return f"{self.transport}@{self.cursor}"

    @classmethod
    def decode(cls, text: str) -> ResumePoint:
        if not text:
            return cls()
        transport, separator, cursor = text.partition("@")
        if not separator or transport not in ("workflow_streams", "contrib_stream"):
            raise TurnCursorError("Invalid resume point")
        if transport == "workflow_streams":
            return cls(transport="workflow_streams", cursor=cursor)
        return cls(transport="contrib_stream", cursor=cursor)


async def declared_stream(client: Client, workflow_id: str) -> AgentStream:
    description = await client.get_workflow_handle(workflow_id).describe()
    value = await description.memo_value(AGENT_STREAM_MEMO, default=None)
    if value is None:
        raise StreamNotReadyError("The agent has not recorded its stream location yet")
    return TypeAdapter(AgentStream).validate_python(value)


EventItem = tuple[AgentEvent, ResumePoint, bool]


class StreamReader(Protocol):
    async def check_cursor(self, point: ResumePoint) -> None: ...

    async def at_head(self, cursor: str) -> bool: ...

    def events(
        self,
        *,
        resume: ResumePoint,
        skip_until_turn_id: str | None,
        live: bool,
        stall_grace_seconds: float,
        on_cursor: Callable[[ResumePoint], None] | None = None,
    ) -> AsyncGenerator[EventItem, None]: ...


def stream_reader(client: Client, workflow_id: str, location: AgentStream) -> StreamReader:
    if location.transport == "workflow_streams":
        return WorkflowStreamsReader(client, workflow_id)
    if location.transport == "contrib_stream":
        return ContribStreamReader(client, workflow_id, location)
    raise ValueError(f"Unsupported stream transport {location.transport!r}")


def _check_transport(point: ResumePoint, transport: Transport) -> None:
    if point.transport is not None and point.transport != transport:
        raise TurnCursorError("The resume point uses a different stream transport")


@dataclass
class WorkflowStreamsReader:
    client: Client
    workflow_id: str

    async def check_cursor(self, point: ResumePoint) -> None:
        _check_transport(point, "workflow_streams")
        if point.cursor and (not point.cursor.isascii() or not point.cursor.isdigit()):
            raise TurnCursorError("Invalid Workflow Streams offset")
        head = await WorkflowStreamClient.create(self.client, self.workflow_id).get_offset()
        if int(point.cursor or 0) > head:
            raise TurnCursorError("The resume point is past the stream head")

    async def at_head(self, cursor: str) -> bool:
        head = await WorkflowStreamClient.create(self.client, self.workflow_id).get_offset()
        return head <= int(cursor or 0)

    async def events(
        self,
        *,
        resume: ResumePoint,
        skip_until_turn_id: str | None,
        live: bool,
        stall_grace_seconds: float,
        on_cursor: Callable[[ResumePoint], None] | None = None,
    ) -> AsyncGenerator[EventItem, None]:
        policy = select_live if live else select_replay
        picked: list[Cursor] = []

        def select(candidates: list[Cursor]) -> Cursor:
            cursor = policy(candidates)
            picked[:] = [cursor]
            return cursor

        async def never(cursor: Cursor, event: AgentEvent) -> bool:
            return False

        events = merge_stream(
            client=self.client,
            root_workflow_id=self.workflow_id,
            root_from_offset=int(resume.cursor or 0),
            skip_until_turn_id=skip_until_turn_id,
            select=select,
            should_stop=never,
            stall_grace_seconds=stall_grace_seconds,
        )
        async with contextlib.aclosing(events):
            async for event, offset in events:
                own = (
                    bool(picked)
                    and not picked[0].is_child
                    and event.event.type != AgentEventType.SUBAGENT_STREAM_UNAVAILABLE
                )
                point = ResumePoint("workflow_streams", str(offset))
                if on_cursor is not None:
                    on_cursor(point)
                yield event, point, own


@dataclass
class ContribStreamReader:
    client: Client
    workflow_id: str
    location: ContribStreamLocation

    async def check_cursor(self, point: ResumePoint) -> None:
        _check_transport(point, "contrib_stream")
        from temporal_agent_harness.harness import contrib_stream

        try:
            await contrib_stream.check_turn_cursor(self.client, self.location, point.cursor)
        except contrib_stream.TurnCursorError as error:
            raise TurnCursorError(str(error)) from error

    async def at_head(self, cursor: str) -> bool:
        from temporal_agent_harness.harness import contrib_stream

        try:
            return await contrib_stream.at_head(self.client, self.location, cursor)
        except contrib_stream.TurnCursorError as error:
            raise TurnCursorError(str(error)) from error

    async def events(
        self,
        *,
        resume: ResumePoint,
        skip_until_turn_id: str | None,
        live: bool,
        stall_grace_seconds: float,
        on_cursor: Callable[[ResumePoint], None] | None = None,
    ) -> AsyncGenerator[EventItem, None]:
        from temporal_agent_harness.harness import contrib_stream

        events = contrib_stream.read_turn_events(
            self.client,
            self.location,
            workflow_id=self.workflow_id,
            after=resume.cursor,
            subtree=True,
            on_cursor=(
                (lambda cursor: on_cursor(ResumePoint("contrib_stream", cursor)))
                if on_cursor is not None
                else None
            ),
        )
        skipping = skip_until_turn_id is not None
        try:
            async with contextlib.aclosing(events):
                async for item in events:
                    event = item.event
                    if skipping:
                        if not (
                            item.own
                            and event.turn_id == skip_until_turn_id
                            and event.event.type == AgentEventType.TURN_STARTED
                        ):
                            continue
                        skipping = False
                    yield event, ResumePoint("contrib_stream", item.cursor), item.own
        except contrib_stream.TurnCursorError as error:
            raise TurnCursorError(str(error)) from error
